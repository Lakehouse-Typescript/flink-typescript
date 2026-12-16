import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function materialize(changes) {
	const counts = new Map();
	for (const { kind, row } of changes) {
		const key = JSON.stringify(row);
		const count = counts.get(key) ?? 0;
		if (kind === "insert" || kind === "update-after")
			counts.set(key, count + 1);
		else {
			assert.ok(count > 0, `Missing row ${key}`);
			if (count === 1) counts.delete(key);
			else counts.set(key, count - 1);
		}
	}
	return [...counts].flatMap(([row, count]) => Array(count).fill(row)).sort();
}

function sorted(rows) {
	return rows.map((row) => JSON.stringify(row)).sort();
}

test("VALUES produces rows and composes with aliases and set operations", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const cases = [
		[
			"VALUES (1, 'a'), (2, 'b'), (2, 'b')",
			[
				{ EXPR$0: 1, EXPR$1: "a" },
				{ EXPR$0: 2, EXPR$1: "b" },
				{ EXPR$0: 2, EXPR$1: "b" },
			],
		],
		["VALUES 1, 2, NULL", [{ EXPR$0: 1 }, { EXPR$0: 2 }, { EXPR$0: null }]],
		[
			"SELECT t.id, t.label FROM (VALUES (1, 'a'), (2, 'b')) AS t(id, label) WHERE t.id > 1",
			[{ id: 2, label: "b" }],
		],
		[
			"SELECT * FROM (VALUES (TRUE), (FALSE))",
			[{ EXPR$0: true }, { EXPR$0: false }],
		],
		["VALUES (1), (1), (2) INTERSECT ALL VALUES (1), (3)", [{ EXPR$0: 1 }]],
		[
			"(VALUES (1), (2) UNION ALL VALUES (3)) EXCEPT VALUES (2)",
			[{ EXPR$0: 1 }, { EXPR$0: 3 }],
		],
		["SELECT COUNT(*) AS n FROM (VALUES (1), (1), (2)) v(id)", [{ n: 3 }]],
		[
			"SELECT DISTINCT id FROM (VALUES (1), (1), (NULL)) v(id)",
			[{ id: 1 }, { id: null }],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, rows]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(rows),
			sql,
		);
});

test("inline tables join registered and inline views and support subqueries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements({ id: 1 }, { id: 2 }, { id: 3 }),
		{
			columns: ["id"],
		},
	);
	const cases = [
		[
			"SELECT o.id, v.label FROM Orders o LEFT JOIN (VALUES (1, 'a'), (2, 'b')) v(id, label) ON o.id = v.id",
			[
				{ id: 1, label: "a" },
				{ id: 2, label: "b" },
				{ id: 3, label: null },
			],
		],
		[
			"SELECT a.id, b.label FROM (VALUES (1), (2)) a(id) JOIN (VALUES (2, 'b')) b(id, label) ON a.id = b.id",
			[{ id: 2, label: "b" }],
		],
		[
			"SELECT o.id FROM Orders o WHERE o.id IN (VALUES (1), (3), (NULL))",
			[{ id: 1 }, { id: 3 }],
		],
		["SELECT o.id FROM Orders o WHERE o.id NOT IN (VALUES (1), (NULL))", []],
		[
			"SELECT o.id FROM Orders o WHERE EXISTS (SELECT 1 FROM (VALUES (2), (3)) v(id) WHERE v.id = o.id)",
			[{ id: 2 }, { id: 3 }],
		],
		[
			"SELECT o.id FROM Orders o WHERE o.id IN (VALUES (1) UNION ALL SELECT 3)",
			[{ id: 1 }, { id: 3 }],
		],
		[
			"SELECT o.id FROM Orders o WHERE EXISTS (VALUES (1), (2))",
			[{ id: 1 }, { id: 2 }, { id: 3 }],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, rows]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(rows),
			sql,
		);
});

test("VALUES validates rows and aliases", () => {
	const tables = TableEnvironment.create(new StreamExecutionEnvironment());
	for (const sql of [
		"VALUES",
		"VALUES ()",
		"VALUES (1, 2), (3)",
		"VALUES (1),",
		"VALUES (unknown)",
		"VALUES (1) extra",
		"SELECT * FROM (SELECT)",
		"SELECT * FROM (VALUES (1, 2)) t(id)",
		"SELECT * FROM (VALUES (1, 2)) t(id, id)",
		"SELECT 1 WHERE 1 IN (VALUES (1, 2))",
		"SELECT missing FROM (VALUES (1)) t(id)",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});

test("inline values are checked when restoring a savepoint", async () => {
	const directory = await mkdtemp(join(tmpdir(), "inline-values-"));
	try {
		const path = join(directory, "state");
		function build(value, parallelism) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"A",
				env.fromElements({ id: 1 }, { id: 2 }).uid("orders"),
				{
					columns: ["id"],
				},
			);
			const sink = tables
				.sqlQuery(
					`SELECT id FROM A WHERE id IN (SELECT id FROM (VALUES (${value})) v(id))`,
					{ subquery: { uid: "membership", parallelism } },
				)
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const first = build(1, 2);
		const initial = first.sink
			.valueFrom(await first.env.execute())
			.map(({ value }) => value);
		await first.env.createSavepoint(path);
		const restored = build(1, 3);
		restored.env.restoreFromSavepoint(path);
		const later = restored.sink
			.valueFrom(await restored.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(materialize([...initial, ...later]), sorted([{ id: 1 }]));
		const changed = build(2, 3);
		changed.env.restoreFromSavepoint(path);
		await assert.rejects(
			() => changed.env.execute(),
			/graph|signature|topology/iu,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
