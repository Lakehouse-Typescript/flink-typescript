import assert from "node:assert/strict";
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
		const next =
			count + (kind === "insert" || kind === "update-after" ? 1 : -1);
		assert.ok(next >= 0);
		if (next) counts.set(key, next);
		else counts.delete(key);
	}
	return [...counts].flatMap(([key, count]) =>
		Array(count).fill(JSON.parse(key)),
	);
}

test("scalar subqueries in predicates follow cardinality and null rules", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ id: 1, v: 4 }, { id: 2, v: 8 }, { id: 3, v: 2 }),
		{ columns: ["id", "v"] },
	);
	tables.createTemporaryView(
		"B",
		env.fromElements({ id: 1, v: 3 }, { id: 2, v: 9 }),
		{ columns: ["id", "v"] },
	);
	const cases = [
		[
			"SELECT id FROM A a WHERE a.v > (SELECT b.v FROM B b WHERE b.id = a.id)",
			[1],
		],
		[
			"SELECT id FROM A a WHERE (SELECT b.v FROM B b WHERE b.id = a.id) IS NULL",
			[3],
		],
		[
			"SELECT id FROM A a WHERE (SELECT MAX(b.v) FROM B b WHERE b.id = a.id) + 1 = a.v",
			[1],
		],
		["SELECT id FROM A WHERE v > (SELECT 3)", [1, 2]],
		["SELECT id FROM A WHERE (SELECT TRUE)", [1, 2, 3]],
		["SELECT id FROM A a WHERE (SELECT a.v) = a.v", [1, 2, 3]],
		["SELECT id FROM A WHERE id = (SELECT 1 UNION ALL SELECT 2 LIMIT 1)", [1]],
		[
			"SELECT id FROM A WHERE (SELECT v FROM B WHERE id = 99) IS NULL",
			[1, 2, 3],
		],
		[
			"SELECT id FROM A a WHERE EXISTS (SELECT 1 FROM B b WHERE b.id = a.id AND b.v > (SELECT a.v - 2))",
			[1, 2],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const rows = materialize(
			sinks[index].valueFrom(result).map(({ value }) => value),
		);
		assert.deepEqual(
			rows.map(({ id }) => id).sort((a, b) => a - b),
			expected,
			sql,
		);
	}
});

test("scalar predicates track changes in correlated aggregates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("A", env.fromElements({ id: 1 }, { id: 2 }), {
		columns: ["id"],
	});
	tables.createTemporaryView(
		"B",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { id: 1, v: 2 } },
				{ kind: "insert", row: { id: 1, v: 5 } },
				{ kind: "delete", row: { id: 1, v: 5 } },
				{ kind: "insert", row: { id: 2, v: 7 } },
			),
		),
		{ columns: ["id", "v"] },
	);
	const sink = tables
		.sqlQuery(
			"SELECT a.id FROM A a WHERE (SELECT MAX(b.v) FROM B b WHERE b.id = a.id) >= 5",
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const changes = sink.valueFrom(await env.execute()).map(({ value }) => value);
	assert.deepEqual(materialize(changes), [{ id: 2 }]);
});

test("scalar projections retract previous correlated values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("A", env.fromElements({ id: 1 }, { id: 2 }), {
		columns: ["id"],
	});
	tables.createTemporaryView(
		"B",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { id: 1, v: 2 } },
				{ kind: "delete", row: { id: 1, v: 2 } },
				{ kind: "insert", row: { id: 1, v: 5 } },
				{ kind: "insert", row: { id: 2, v: 7 } },
			),
		),
		{ columns: ["id", "v"] },
	);
	const sink = tables
		.sqlQuery(
			"SELECT a.id, (SELECT b.v FROM B b WHERE b.id = a.id) AS n FROM A a",
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const changes = sink.valueFrom(await env.execute()).map(({ value }) => value);
	assert.deepEqual(
		materialize(changes).sort((a, b) => a.id - b.id),
		[
			{ id: 1, n: 5 },
			{ id: 2, n: 7 },
		],
	);
});

test("scalar projections and aggregate inputs use the right row scope", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ id: 1, v: 4 }, { id: 2, v: 8 }, { id: 3, v: 2 }),
		{ columns: ["id", "v"] },
	);
	tables.createTemporaryView(
		"B",
		env.fromElements({ id: 1, v: 3 }, { id: 2, v: 9 }),
		{ columns: ["id", "v"] },
	);
	const cases = [
		[
			"SELECT a.id, (SELECT b.v FROM B b WHERE b.id = a.id) AS n FROM A a",
			[
				{ id: 1, n: 3 },
				{ id: 2, n: 9 },
				{ id: 3, n: null },
			],
		],
		["SELECT (SELECT 2) + 3 AS n", [{ n: 5 }]],
		["SELECT (SELECT 1 WHERE FALSE) AS n", [{ n: null }]],
		[
			"SELECT (SELECT a.id) AS x, COUNT(*) AS n FROM A a GROUP BY id",
			[
				{ x: 1, n: 1 },
				{ x: 2, n: 1 },
				{ x: 3, n: 1 },
			],
		],
		[
			"SELECT *, (SELECT id + 1) AS n FROM A",
			[
				{ id: 1, v: 4, n: 2 },
				{ id: 2, v: 8, n: 3 },
				{ id: 3, v: 2, n: 4 },
			],
		],
		[
			"SELECT a.id, (SELECT (SELECT a.v + 1)) AS n FROM A a",
			[
				{ id: 1, n: 5 },
				{ id: 2, n: 9 },
				{ id: 3, n: 3 },
			],
		],
		[
			"SELECT a.id, (SELECT SUM((SELECT a.v + b.v)) FROM B b WHERE b.id = a.id) AS n FROM A a",
			[
				{ id: 1, n: 7 },
				{ id: 2, n: 17 },
				{ id: 3, n: null },
			],
		],
		[
			"SELECT a.id, COALESCE((SELECT b.v FROM B b WHERE b.id = a.id), 0) AS n FROM A a",
			[
				{ id: 1, n: 3 },
				{ id: 2, n: 9 },
				{ id: 3, n: 0 },
			],
		],
		[
			"SELECT SUM((SELECT b.v FROM B b WHERE b.id = a.id)) AS n FROM A a",
			[{ n: 12 }],
		],
		[
			"SELECT a.id, COUNT(*) AS c, (SELECT MAX(b.v) FROM B b WHERE b.id = a.id) AS n FROM A a GROUP BY a.id",
			[
				{ id: 1, c: 1, n: 3 },
				{ id: 2, c: 1, n: 9 },
				{ id: 3, c: 1, n: null },
			],
		],
		[
			"SELECT COUNT(*) AS c, (SELECT 7) AS n FROM A WHERE id = 99",
			[{ c: 0, n: 7 }],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const rows = materialize(
			sinks[index].valueFrom(result).map(({ value }) => value),
		);
		const sorted = (items) => items.map((row) => JSON.stringify(row)).sort();
		assert.deepEqual(sorted(rows), sorted(expected), sql);
	}
});

test("scalar subqueries reject multiple columns and rows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1 }, { id: 2 }), {
		columns: ["id"],
	});
	assert.throws(
		() =>
			tables.sqlQuery(
				"SELECT id FROM T WHERE id = (SELECT id, id AS other FROM T)",
			),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables.sqlQuery(
				"SELECT id FROM T WHERE id = (SELECT * FROM (VALUES (1, 2)) v(a, b))",
			),
		TableQueryError,
	);
	tables
		.sqlQuery("SELECT id FROM T WHERE id = (SELECT id FROM T)")
		.toChangelogStream()
		.sinkTo(collectSink());
	await assert.rejects(
		env.execute(),
		/Scalar subquery returned more than one row/u,
	);
});

test("grouped scalar projections require grouped outer references", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1, k: 2 }), {
		columns: ["id", "k"],
	});
	for (const sql of [
		"SELECT (SELECT a.id) AS x, COUNT(*) AS n FROM T a GROUP BY k",
		"SELECT (SELECT a.id) AS x, COUNT(*) AS n FROM T a",
		"SELECT (SELECT (SELECT a.id)) AS x, COUNT(*) AS n FROM T a GROUP BY k",
	])
		assert.throws(() => tables.sqlQuery(sql), /must appear in GROUP BY/u, sql);
	assert.doesNotThrow(() =>
		tables.sqlQuery(
			"SELECT (SELECT a.id) AS x, COUNT(*) AS n FROM T a GROUP BY id",
		),
	);
	assert.doesNotThrow(() =>
		tables.sqlQuery("SELECT SUM((SELECT a.id)) AS n FROM T a GROUP BY k"),
	);
});

test("scalar projections run after window assignment and ranking", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 1, t: 1 }, { id: 2, t: 2 }),
		{ columns: ["id", "t"] },
	);
	const cases = [
		[
			"SELECT id, (SELECT id + 1) AS s, ROW_NUMBER() OVER (ORDER BY id) AS r FROM T",
			[
				{ id: 1, s: 2, r: 1 },
				{ id: 2, s: 3, r: 2 },
			],
		],
		[
			"SELECT id, (SELECT id + 1) AS s, ROW_NUMBER() OVER (ORDER BY id) AS r FROM T QUALIFY r = 1",
			[{ id: 1, s: 2, r: 1 }],
		],
		[
			"SELECT id, (SELECT id + 1) AS s, ROW_NUMBER() OVER (ORDER BY id) AS r FROM T QUALIFY s > 2",
			[{ id: 2, s: 3, r: 2 }],
		],
		[
			"SELECT id, SUM((SELECT id + 1)) OVER (ORDER BY id) AS s, ROW_NUMBER() OVER (ORDER BY id) AS r FROM T",
			[
				{ id: 1, s: 2, r: 1 },
				{ id: 2, s: 5, r: 2 },
			],
		],
		[
			"SELECT id, (SELECT COUNT(*) FROM T b WHERE b.id = a.id) AS s, ROW_NUMBER() OVER (ORDER BY id) AS r FROM T a",
			[
				{ id: 1, s: 1, r: 1 },
				{ id: 2, s: 1, r: 2 },
			],
		],
		[
			"SELECT id, (SELECT id + 1) AS s FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)",
			[
				{ id: 1, s: 2 },
				{ id: 2, s: 3 },
			],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const rows = materialize(
			sinks[index].valueFrom(result).map(({ value }) => value),
		);
		assert.deepEqual(
			rows.sort((a, b) => a.id - b.id),
			expected,
			sql,
		);
	}
});

test("scalar projections and inputs use the windowed group scope", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 1, t: 1 }, { id: 2, t: 2 }, { id: 3, t: 11 }),
		{ columns: ["id", "t"] },
	);
	const window = "TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)";
	const cases = [
		[
			`SELECT window_start AS s, COUNT(*) AS n, (SELECT window_start + 1) AS x FROM ${window} GROUP BY window_start, window_end`,
			[
				{ s: 0, n: 2, x: 1 },
				{ s: 10, n: 1, x: 11 },
			],
		],
		[
			`SELECT window_start AS s, SUM((SELECT id + 1)) AS n FROM ${window} GROUP BY window_start, window_end`,
			[
				{ s: 0, n: 5 },
				{ s: 10, n: 4 },
			],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const rows = materialize(
			sinks[index].valueFrom(result).map(({ value }) => value),
		);
		assert.deepEqual(
			rows.sort((a, b) => a.s - b.s),
			expected,
			sql,
		);
	}
});
