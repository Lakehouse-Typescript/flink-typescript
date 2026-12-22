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

function materialize(changes) {
	const counts = new Map();
	const rows = new Map();
	for (const { kind, row } of changes) {
		const key = JSON.stringify(row, (_key, value) =>
			typeof value === "bigint" ? `bigint:${value}` : value,
		);
		const count = counts.get(key) ?? 0;
		const next =
			count + (kind === "insert" || kind === "update-after" ? 1 : -1);
		assert.ok(next >= 0, `Missing row ${key}`);
		counts.set(key, next);
		rows.set(key, row);
	}
	return [...counts].flatMap(([key, count]) =>
		Array(count).fill(rows.get(key)),
	);
}

test("SQL arithmetic follows precedence, nulls and numeric precision", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const cases = [
		[
			"SELECT 1+2*3 AS n, (1+2)*3 AS m, -7/2 AS q, 7/2.0 AS f",
			[{ n: 7, m: 9, q: -3, f: sqlDecimal("3.5", 17, 6) }],
		],
		[
			"SELECT 10-3-2 AS a, 20/2/2 AS b, +.5 * 2 AS c",
			[{ a: 5, b: 5, c: sqlDecimal(1, 13, 1) }],
		],
		[
			"SELECT 9007199254740993 + 1 AS n, 9007199254740993 / 2 AS q",
			[{ n: 9007199254740994n, q: 4503599627370496n }],
		],
		[
			"SELECT NULL + 1 AS a, 1 / NULL AS b, NULL / 0 AS c",
			[{ a: null, b: null, c: null }],
		],
		[
			"SELECT COALESCE(NULL, 2 + 3) * 2 AS n, COALESCE(NULL, 3) + 1 AS m",
			[{ n: 10, m: 4 }],
		],
		[
			"SELECT n FROM (VALUES (1 + 2), (4 * 2), (-3 + 1)) t(n)",
			[{ n: 3 }, { n: 8 }, { n: -2 }],
		],
		[
			"SELECT a + b * 2 AS n FROM (VALUES (1, 2), (3, NULL)) t(a,b)",
			[{ n: 5 }, { n: null }],
		],
		["SELECT -t.a AS n FROM (VALUES (1), (-2)) t(a)", [{ n: -1 }, { n: 2 }]],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			expected,
			sql,
		);
});

test("arithmetic composes with predicates, grouping and subqueries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ id: 1 }, { id: 2 }, { id: 3 }, { id: null }),
		{
			columns: ["id"],
		},
	);
	const cases = [
		["SELECT id FROM A WHERE (id + 1) * 2 > 6", [{ id: 3 }]],
		[
			"SELECT id FROM A WHERE (id + 1 > 2 AND id < 3) OR id IS NULL",
			[{ id: 2 }, { id: null }],
		],
		["SELECT id FROM A WHERE id + 1 IN (2, 4)", [{ id: 1 }, { id: 3 }]],
		["SELECT id FROM A WHERE COALESCE(id, 0) + 1 = 1", [{ id: null }]],
		[
			"SELECT id FROM A WHERE ((id + 1)) > 2 AND (id) IS NOT NULL",
			[{ id: 2 }, { id: 3 }],
		],
		[
			"SELECT id + 1 AS n, COUNT(*) AS c FROM A GROUP BY id",
			[
				{ n: 2, c: 1 },
				{ n: 3, c: 1 },
				{ n: 4, c: 1 },
				{ n: null, c: 1 },
			],
		],
		[
			"SELECT a.id FROM A a WHERE a.id IN (SELECT v.id + 1 FROM (VALUES (1), (2)) v(id))",
			[{ id: 2 }, { id: 3 }],
		],
		[
			"SELECT a.id FROM A a WHERE EXISTS (SELECT 1 FROM (VALUES (1), (2)) v(id) WHERE v.id + 1 = a.id)",
			[{ id: 2 }, { id: 3 }],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	const sort = (rows) => rows.map((row) => JSON.stringify(row)).sort();
	for (const [index, [sql, expected]] of cases.entries())
		assert.deepEqual(
			sort(
				materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			),
			sort(expected),
			sql,
		);
});

test("arithmetic validates operands and bounds nesting", async () => {
	for (const sql of [
		"SELECT 1 / 0",
		"SELECT 1.0 / 0.0",
		"SELECT 0.0 / 0.0",
		"SELECT 1 / -0.0",
		"SELECT 1.5 / 0",
		"SELECT 'x' + 1",
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.sqlQuery(sql).toDataStream().sinkTo(collectSink());
		await assert.rejects(() => env.execute(), TableQueryError, sql);
	}
	const tables = TableEnvironment.create(new StreamExecutionEnvironment());
	for (const sql of [
		"SELECT 1 +",
		"SELECT 1 * / 2",
		"SELECT (1 + 2",
		"SELECT COALESCE(1 + 2)",
		`SELECT ${"(".repeat(105)}1${")".repeat(105)}`,
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});

test("long arithmetic chains evaluate without recursion", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const sql = `SELECT ${Array(5001).fill("1").join("+")} AS n`;
	const sink = tables.sqlQuery(sql).toDataStream().sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		sink.valueFrom(result).map(({ value }) => value),
		[{ n: 5001 }],
	);
});

test("aggregate inputs and results accept arithmetic", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { id: 1, a: 2, b: 3 } },
				{ kind: "insert", row: { id: 1, a: 4, b: 2 } },
				{ kind: "delete", row: { id: 1, a: 2, b: 3 } },
				{ kind: "insert", row: { id: 2, a: null, b: 5 } },
			),
		),
		{ columns: ["id", "a", "b"] },
	);
	const cases = [
		[
			"SELECT SUM(a + b) AS n, COUNT(DISTINCT a + b) AS c FROM A",
			[{ n: 6, c: 1 }],
		],
		[
			"SELECT id, SUM(a * 2) + id AS n FROM A GROUP BY id",
			[
				{ id: 1, n: 9 },
				{ id: 2, n: null },
			],
		],
		["SELECT COALESCE(SUM(a), 0) + COUNT(*) AS n FROM A", [{ n: 6 }]],
		["SELECT SUM(COALESCE(a, 0)) AS n, SUM(1) AS c FROM A", [{ n: 4, c: 2 }]],
		[
			"SELECT id FROM A GROUP BY id HAVING SUM(a + b) + 1 > 6 AND SUM(a + b * 2) > 7",
			[{ id: 1 }],
		],
		[
			"SELECT SUM(v) + __sql_expression_0_0 AS n FROM (VALUES (1, 2)) t(v, __sql_expression_0_0) GROUP BY __sql_expression_0_0",
			[{ n: 3 }],
		],
		[
			"SELECT id FROM A a WHERE EXISTS (SELECT SUM(v.n + a.id) AS n FROM (VALUES (1), (2)) v(n) HAVING SUM(v.n + a.id) > 6)",
			[{ id: 2 }],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	const sort = (rows) => rows.map((row) => JSON.stringify(row)).sort();
	for (const [index, [sql, expected]] of cases.entries())
		assert.deepEqual(
			sort(
				materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			),
			sort(expected),
			sql,
		);
});

test("window aggregates evaluate arithmetic with window metadata", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements(
			{ t: 1, a: 2, b: 3 },
			{ t: 4, a: 4, b: 2 },
			{ t: 11, a: 3, b: 1 },
		),
		{ columns: ["t", "a", "b"] },
	);
	const sink = tables
		.sqlQuery(`
		SELECT window_start AS start, SUM(a + b) + COUNT(*) AS n,
		       SUM(window_end - window_start) AS duration
		FROM TUMBLE(TABLE A, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_start, window_end HAVING SUM(a * b) > 2
	`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		[
			{ start: 0, n: 13, duration: 20 },
			{ start: 10, n: 5, duration: 10 },
		],
	);
});

test("aggregate expression definitions are checked on restore", async () => {
	const directory = await mkdtemp(join(tmpdir(), "aggregate-expression-"));
	try {
		const path = join(directory, "state");
		function build(multiplier, values) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"A",
				env.fromCollection(values.map((a) => ({ a }))).uid("input"),
				{
					columns: ["a"],
				},
			);
			const sink = tables
				.sqlQuery(`SELECT SUM(a * ${multiplier}) + 1 AS n FROM A`, {
					aggregate: { uid: "sum" },
				})
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const first = build(2, [1, 2]);
		const initial = first.sink
			.valueFrom(await first.env.execute())
			.map(({ value }) => value);
		await first.env.createSavepoint(path);
		const restored = build(2, [1, 2, 3]);
		restored.env.restoreFromSavepoint(path);
		const later = restored.sink
			.valueFrom(await restored.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(materialize([...initial, ...later]), [{ n: 13 }]);
		const changed = build(3, [1, 2, 3]);
		changed.env.restoreFromSavepoint(path);
		await assert.rejects(
			() => changed.env.execute(),
			/definition|signature|graph/iu,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
