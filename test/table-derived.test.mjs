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

test("derived tables compose with projections, joins, sets and subqueries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { id: 1 } },
				{ kind: "insert", row: { id: 2 } },
				{ kind: "delete", row: { id: 1 } },
				{ kind: "insert", row: { id: 3 } },
			),
		),
		{ columns: ["id"] },
	);
	const cases = [
		[
			"SELECT d.id FROM (SELECT id FROM A WHERE id > 1) d",
			[{ id: 2 }, { id: 3 }],
		],
		["SELECT x.n FROM (SELECT id FROM A) AS x(n)", [{ n: 2 }, { n: 3 }]],
		[
			"SELECT * FROM (SELECT x.n FROM (SELECT id FROM A) x(n) WHERE x.n > 2) y",
			[{ n: 3 }],
		],
		[
			"SELECT d.n FROM (SELECT id FROM A UNION ALL SELECT 4 AS id) d(n)",
			[{ n: 2 }, { n: 3 }, { n: 4 }],
		],
		[
			"SELECT a.id, d.n FROM A a JOIN (SELECT id AS n FROM A WHERE id = 2) d ON a.id = d.n",
			[{ id: 2, n: 2 }],
		],
		[
			"SELECT a.id FROM A a WHERE EXISTS (SELECT 1 FROM (SELECT id FROM A WHERE id > 2) d WHERE d.id = a.id)",
			[{ id: 3 }],
		],
		[
			"SELECT id FROM A WHERE id IN (SELECT d.n FROM (SELECT id FROM A WHERE id = 2) d(n))",
			[{ id: 2 }],
		],
		[
			"SELECT d.n FROM (VALUES (1) UNION ALL VALUES (2)) d(n)",
			[{ n: 1 }, { n: 2 }],
		],
		["SELECT * FROM (SELECT COUNT(*) AS n FROM A) d", [{ n: 2 }]],
		[
			"SELECT * FROM ((SELECT 1 AS n UNION ALL SELECT 2)) d",
			[{ n: 1 }, { n: 2 }],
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

test("derived tables validate aliases, scope and nesting", () => {
	const tables = TableEnvironment.create(new StreamExecutionEnvironment());
	for (const sql of [
		"SELECT * FROM ()",
		"SELECT * FROM (SELECT 1",
		"SELECT * FROM (SELECT 1 AS a, 2 AS b) t(x)",
		"SELECT * FROM (SELECT 1 AS a, 2 AS b) t(x, x)",
		"SELECT missing FROM (SELECT 1 AS a) t",
		"SELECT * FROM (SELECT outer_alias.id) t",
		"SELECT * FROM (SELECT 1) t JOIN (SELECT 2) t ON t.id = t.id",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
	const deep = `${"SELECT * FROM (".repeat(105)}SELECT 1${") t".repeat(105)}`;
	assert.throws(() => tables.sqlQuery(deep), TableQueryError);
});

test("derived windows preserve renamed bounds", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ t: 1, v: 2 }, { t: 4, v: 3 }, { t: 11, v: 7 }),
		{ columns: ["t", "v"] },
	);
	const sink = tables
		.sqlQuery(`
		SELECT d.start, d.total
		FROM (
		  SELECT window_start, window_end, SUM(v) AS total
		  FROM TUMBLE(TABLE A, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		  GROUP BY window_start, window_end
		) d(start, finish, total)
	`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted([
			{ start: 0, total: 5 },
			{ start: 10, total: 7 },
		]),
	);
});

test("derived table definitions are checked on restore", async () => {
	const directory = await mkdtemp(join(tmpdir(), "derived-table-"));
	try {
		const path = join(directory, "state");
		function build(threshold) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"A",
				env.fromElements({ id: 1 }, { id: 2 }, { id: 3 }).uid("orders"),
				{
					columns: ["id"],
				},
			);
			const sink = tables
				.sqlQuery(
					`SELECT d.id FROM (SELECT id FROM A WHERE id > ${threshold}) d`,
				)
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const first = build(1);
		const initial = first.sink
			.valueFrom(await first.env.execute())
			.map(({ value }) => value);
		await first.env.createSavepoint(path);
		const restored = build(1);
		restored.env.restoreFromSavepoint(path);
		const later = restored.sink
			.valueFrom(await restored.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(
			materialize([...initial, ...later]),
			sorted([{ id: 2 }, { id: 3 }]),
		);
		const changed = build(2);
		changed.env.restoreFromSavepoint(path);
		await assert.rejects(
			() => changed.env.execute(),
			/graph|signature|topology/iu,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
