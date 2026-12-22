import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	sqlDecimal,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function stringify(value) {
	return JSON.stringify(value, (_key, item) =>
		typeof item === "bigint" ? `bigint:${item}` : item,
	);
}

function materialize(changes) {
	const counts = new Map();
	for (const { kind, row } of changes) {
		const key = stringify(row);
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
	return rows.map(stringify).sort();
}

test("SELECT without FROM produces one row and composes with set operations", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("A", env.fromElements({ id: 2 }, { id: 3 }), {
		columns: ["id"],
	});
	const cases = [
		[
			"SELECT 'Hello World' AS greeting, 1 AS n, NULL AS empty, TRUE AS flag, -2.5 AS value;",
			[
				{
					greeting: "Hello World",
					n: 1,
					empty: null,
					flag: true,
					value: sqlDecimal("-2.5", 2, 1),
				},
			],
		],
		[
			"SELECT COALESCE(NULL, 'fallback') AS value WHERE TRUE",
			[{ value: "fallback" }],
		],
		["SELECT 1 AS n WHERE FALSE", []],
		["SELECT 1 AS n WHERE NULL = 1", []],
		["SELECT COUNT(*) AS n", [{ n: 1 }]],
		["SELECT COUNT(*) AS n WHERE FALSE", [{ n: 0 }]],
		["SELECT DISTINCT 1 AS n", [{ n: 1 }]],
		["SELECT 1 AS n UNION ALL SELECT 2 AS other", [{ n: 1 }, { n: 2 }]],
		["SELECT 1 AS n INTERSECT SELECT 1 AS other", [{ n: 1 }]],
		["SELECT 1 AS n EXCEPT SELECT 1 AS other", []],
		[
			"SELECT 1 AS n UNION ALL SELECT id FROM A EXCEPT SELECT 2 AS other",
			[{ n: 1 }, { n: 3 }],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(expected),
			sql,
		);
});

test("source-less subqueries resolve outer columns and nested predicates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ id: 1 }, { id: 2 }, { id: null }),
		{
			columns: ["id"],
		},
	);
	const cases = [
		["EXISTS (SELECT 1 WHERE a.id > 1)", [2]],
		["EXISTS (SELECT 1 WHERE id > 1)", [2]],
		["a.id IN (SELECT a.id WHERE a.id > 1)", [2]],
		["a.id IN (SELECT id WHERE id > 1)", [2]],
		["EXISTS (SELECT 1 WHERE EXISTS (SELECT 1 WHERE a.id > 1))", [2]],
		["EXISTS (SELECT 1 EXCEPT SELECT 2)", [1, 2, null]],
		["NOT EXISTS (SELECT 1 WHERE FALSE)", [1, 2, null]],
	];
	const sinks = cases.map(([condition]) =>
		tables
			.sqlQuery(`SELECT a.id FROM A a WHERE ${condition}`)
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [condition, ids]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(ids.map((id) => ({ id }))),
			condition,
		);
});

test("source-less queries validate column references", () => {
	const tables = TableEnvironment.create(new StreamExecutionEnvironment());
	assert.throws(() => tables.sqlQuery("SELECT *"), TableQueryError);
	assert.throws(() => tables.sqlQuery("SELECT missing"), TableQueryError);
	assert.throws(
		() => tables.sqlQuery("SELECT 1 WHERE missing = 2"),
		TableQueryError,
	);
	assert.throws(
		() => tables.sqlQuery("SELECT 1 WHERE EXISTS (SELECT x.id)"),
		TableQueryError,
	);
});

test("source-less subqueries restore and rescale with changing outer rows", async () => {
	const directory = await mkdtemp(join(tmpdir(), "singleton-query-"));
	try {
		const path = join(directory, "state");
		function build(rows, parallelism) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView("A", env.fromCollection(rows).uid("orders"), {
				columns: ["id"],
			});
			const sink = tables
				.sqlQuery(
					"SELECT a.id FROM A a WHERE a.id IN (SELECT a.id WHERE a.id > 1)",
					{ subquery: { uid: "membership", parallelism } },
				)
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const first = build([{ id: 1 }, { id: 2 }], 2);
		const initial = first.sink
			.valueFrom(await first.env.execute())
			.map(({ value }) => value);
		await first.env.createSavepoint(path);
		const restored = build([{ id: 1 }, { id: 2 }, { id: 3 }], 3);
		restored.env.restoreFromSavepoint(path);
		const later = restored.sink
			.valueFrom(await restored.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(
			materialize([...initial, ...later]),
			sorted([{ id: 2 }, { id: 3 }]),
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
