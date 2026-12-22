import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	sqlDecimal,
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
		else if (count === 1) counts.delete(key);
		else counts.set(key, count - 1);
	}
	return [...counts].flatMap(([key, count]) =>
		Array(count).fill(JSON.parse(key)),
	);
}

test("CASE evaluates searched and simple branches with SQL nulls", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, score: 9, label: "a" },
			{ id: 2, score: 4, label: "b" },
			{ id: 3, score: null, label: null },
		),
		{ columns: ["id", "score", "label"] },
	);
	const cases = [
		[
			"SELECT id, CASE WHEN score >= 8 THEN 'high' WHEN score > 0 THEN 'low' ELSE 'unknown' END AS band FROM T",
			[
				{ id: 1, band: "high" },
				{ id: 2, band: "low" },
				{ id: 3, band: "unknown" },
			],
		],
		[
			"SELECT id, CASE WHEN score >= 8 THEN score > 0 WHEN score > 0 THEN score < 10 ELSE FALSE END AS accepted FROM T",
			[
				{ id: 1, accepted: true },
				{ id: 2, accepted: true },
				{ id: 3, accepted: false },
			],
		],
		[
			"SELECT id, CASE label WHEN 'a', 'c' THEN 1 WHEN 'b' THEN 2 END AS n FROM T",
			[
				{ id: 1, n: 1 },
				{ id: 2, n: 2 },
				{ id: 3, n: null },
			],
		],
		[
			"SELECT id, COALESCE(CASE WHEN score IS NULL THEN NULL ELSE score END, CAST('0' AS INT)) + 1 AS n FROM T",
			[
				{ id: 1, n: 10 },
				{ id: 2, n: 5 },
				{ id: 3, n: 1 },
			],
		],
		[
			"SELECT id FROM T WHERE CASE WHEN score > 5 AND label = 'a' THEN TRUE ELSE FALSE END",
			[{ id: 1 }],
		],
		[
			"SELECT CASE WHEN COUNT(*) > 2 THEN SUM(score) ELSE 0 END AS n FROM T",
			[{ n: 13 }],
		],
		[
			"SELECT SUM(CASE WHEN score > 5 THEN score ELSE 0 END) AS n FROM T",
			[{ n: 9 }],
		],
		[
			"SELECT CASE WHEN TRUE THEN CASE 2 WHEN 2 THEN 7 END ELSE 1 / 0 END AS n",
			[{ n: 7 }],
		],
		[
			"SELECT v.n FROM (VALUES (CASE WHEN TRUE THEN 4 END), (CAST('5' AS INT))) v(n) ORDER BY n",
			[{ n: 4 }, { n: 5 }],
		],
		[
			"SELECT id FROM T ORDER BY CASE WHEN score IS NULL THEN 0 ELSE score END DESC",
			[{ id: 1 }, { id: 2 }, { id: 3 }],
		],
		[
			"SELECT id FROM T WHERE id IN (SELECT CASE WHEN score > 5 THEN id ELSE 0 END FROM T)",
			[{ id: 1 }],
		],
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

test("scalar casts support numeric, string, boolean and temporal values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const cases = [
		["CAST('42' AS INT)", 42],
		["CAST(300 AS TINYINT)", 44],
		["CAST('-9223372036854775808' AS BIGINT)", -9223372036854775808n],
		["CAST(3.9 AS SMALLINT)", 3],
		["CAST(1 AS DECIMAL(5, 2)) / 2", sqlDecimal("0.5", 16, 13)],
		[
			"CASE WHEN TRUE THEN CAST(1 AS DECIMAL(5, 2)) ELSE 0 END / 2",
			sqlDecimal("0.5", 16, 13),
		],
		["CASE WHEN FALSE THEN 0 ELSE CAST(3 AS DOUBLE) END / 2", 1.5],
		["CASE 1 WHEN 1 THEN 3 ELSE 0 END / 2", 1],
		["CAST('12.345' AS DECIMAL(5, 2))", sqlDecimal("12.35", 5, 2)],
		["CAST('-1.235' AS DECIMAL(5, 2))", sqlDecimal("-1.24", 5, 2)],
		["CAST('1.25e2' AS DOUBLE PRECISION)", 125],
		["CAST('1.5' AS FLOAT)", 1.5],
		["CAST(TRUE AS STRING)", "true"],
		["CAST(123 AS VARCHAR(2))", "12"],
		["CAST('é' AS CHAR(3))", "é  "],
		["CAST('true' AS BOOLEAN)", true],
		["CAST(0 AS BOOLEAN)", false],
		["CAST(1 AS BOOLEAN)", true],
		["CAST(NULL AS INT)", null],
		["TRY_CAST('bad' AS INT)", null],
		["TRY_CAST('300' AS TINYINT)", null],
		["TRY_CAST('999.99' AS DECIMAL(3, 1))", null],
		["CAST('2024-02-29' AS DATE)", new Date("2024-02-29T00:00:00Z")],
		[
			"CAST('2024-02-29 12:34:56.123' AS TIMESTAMP)",
			new Date("2024-02-29T12:34:56.123Z"),
		],
		["TRY_CAST('2023-02-29' AS DATE)", null],
		["COALESCE(TRY_CAST('bad' AS INT), CAST('7' AS INTEGER))", 7],
	];
	const sinks = cases.map(([expression]) =>
		tables
			.sqlQuery(`SELECT ${expression} AS result`)
			.toDataStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [expression, expected]] of cases.entries())
		assert.deepEqual(
			sinks[index].valueFrom(result)[0].value.result,
			expected,
			expression,
		);
});

test("casts fail at the right stage and validate type parameters", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const expression of [
		"CAST(1 AS UNKNOWN)",
		"CAST(1 AS INT(2))",
		"CAST(1 AS DECIMAL(0, 0))",
		"CAST(1 AS DECIMAL(39, 0))",
		"CAST(1 AS DECIMAL(3, 4))",
		"CAST(1 AS VARCHAR(0))",
		"CAST(1 AS CHAR(65536))",
		"CAST(1 AS DECIMAL(2.5))",
		"CAST(1 INT)",
		"CAST(1 AS INT",
		"CASE WHEN TRUE 1 END",
		"CASE WHEN TRUE THEN 1",
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT ${expression}`),
			TableQueryError,
			expression,
		);
	tables
		.sqlQuery("SELECT TRY_CAST(1 / 0 AS INT) AS n")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(env.execute(), /Division by zero/u);

	const failed = new StreamExecutionEnvironment();
	TableEnvironment.create(failed)
		.sqlQuery("SELECT CAST('no' AS INT) AS n")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(failed.execute(), /CAST to INT failed/u);
});

test("cast conversion errors and unused branches remain isolated", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ value: {} }), {
		columns: ["value"],
	});
	const cases = [
		["SELECT TRY_CAST(value AS STRING) AS n FROM T", null],
		["SELECT TRY_CAST(value AS BOOLEAN) AS n FROM T", null],
		["SELECT TRY_CAST('bad' AS DOUBLE) AS n FROM T", null],
		["SELECT TRY_CAST('2024-13-01' AS DATE) AS n FROM T", null],
		[
			"SELECT CASE WHEN FALSE THEN CAST(value AS INT) ELSE 5 END AS n FROM T",
			5,
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toDataStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries())
		assert.equal(sinks[index].valueFrom(result)[0].value.n, expected, sql);
});

test("casts handle precision, defaults and invalid runtime values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ value: {}, date: new Date(NaN) }),
		{ columns: ["value", "date"] },
	);
	const cases = [
		["CAST('abc' AS CHAR)", "a"],
		["CAST('abc' AS VARCHAR)", "abc"],
		["CAST('1.5' AS DEC)", sqlDecimal(2, 10)],
		["CAST('-.5' AS NUMERIC(3, 1))", sqlDecimal("-0.5", 3, 1)],
		[
			"CAST('2024-02-29 12:34:56.987' AS TIMESTAMP(2))",
			new Date("2024-02-29T12:34:56.980Z"),
		],
		["CAST('FALSE' AS BOOLEAN)", false],
		["CAST(CAST(0 AS BIGINT) AS BOOLEAN)", false],
		["TRY_CAST('1e1001' AS DECIMAL(3, 1))", null],
		["TRY_CAST('no' AS DECIMAL(3, 1))", null],
		["TRY_CAST('1e999' AS DOUBLE)", null],
		["TRY_CAST(value AS INT)", null],
		["TRY_CAST(value AS DECIMAL)", null],
		["TRY_CAST(value AS FLOAT)", null],
		["TRY_CAST(value AS DATE)", null],
		["TRY_CAST(date AS TIMESTAMP)", null],
		["TRY_CAST(date AS STRING)", null],
	];
	const sinks = cases.map(([expression]) =>
		tables
			.sqlQuery(`SELECT ${expression} AS n FROM T`)
			.toDataStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [expression, expected]] of cases.entries())
		assert.deepEqual(
			sinks[index].valueFrom(result)[0].value.n,
			expected,
			expression,
		);
	for (const expression of [
		"CAST(1 AS TIMESTAMP(4))",
		"CAST(1 AS CHAR(2, 3))",
		"CAST(1 AS DECIMAL(2, 1, 1))",
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT ${expression}`),
			TableQueryError,
		);
});

test("SQL compares dates chronologically in predicates, cases and subqueries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, at: new Date("2024-02-28T00:00:00Z") },
			{ id: 2, at: new Date("2024-02-29T00:00:00Z") },
			{ id: 3, at: null },
		),
		{ columns: ["id", "at"] },
	);
	const cases = [
		["at = CAST('2024-02-29' AS DATE)", [2]],
		["at <> CAST('2024-02-29' AS DATE)", [1]],
		["at < CAST('2024-02-29' AS DATE)", [1]],
		["at <= CAST('2024-02-29' AS DATE)", [1, 2]],
		["at > CAST('2024-02-28' AS DATE)", [2]],
		["at >= CAST('2024-02-28' AS DATE)", [1, 2]],
		["CASE at WHEN CAST('2024-02-29' AS DATE) THEN TRUE ELSE FALSE END", [2]],
		["at IN (SELECT at FROM T WHERE id = 2)", [2]],
	];
	const sinks = cases.map(([predicate]) =>
		tables
			.sqlQuery(`SELECT id FROM T WHERE ${predicate}`)
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [predicate, expected]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)).map(
				({ id }) => id,
			),
			expected,
			predicate,
		);

	const invalid = new StreamExecutionEnvironment();
	const invalidTables = TableEnvironment.create(invalid);
	invalidTables.createTemporaryView(
		"T",
		invalid.fromElements({ at: new Date(NaN) }),
		{ columns: ["at"] },
	);
	invalidTables
		.sqlQuery("SELECT at FROM T WHERE at = at")
		.toChangelogStream()
		.sinkTo(collectSink());
	await assert.rejects(invalid.execute(), TableQueryError);
});
