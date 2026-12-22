import assert from "node:assert/strict";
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
	for (const { kind, row } of changes) {
		const key = JSON.stringify(row);
		const count = counts.get(key) ?? 0;
		const next =
			count + (kind === "insert" || kind === "update-after" ? 1 : -1);
		assert.ok(next >= 0, `Missing row ${key}`);
		if (next) counts.set(key, next);
		else counts.delete(key);
	}
	return [...counts].flatMap(([key, count]) =>
		Array(count).fill(JSON.parse(key)),
	);
}

test("SQL scalar functions evaluate literals, nulls and nested expressions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const cases = [
		["UPPER('Straße')", "STRASSE"],
		["LOWER('ABC')", "abc"],
		["CHAR_LENGTH('a😀é')", 3],
		["CHARACTER_LENGTH('abc') + LENGTH('de')", 5],
		["CONCAT('a', UPPER('b'), 'c')", "aBc"],
		["'a' || UPPER('b') || 'c'", "aBc"],
		["COALESCE(NULL || 'a', 'fallback')", "fallback"],
		["('a' || 'b') || ('c' || 'd')", "abcd"],
		["CONCAT('a', NULL)", null],
		["CONCAT_WS('~', 'a', NULL, '', 'b')", "a~~b"],
		["CONCAT_WS(NULL, 'a')", null],
		["SUBSTRING('a😀bc' FROM 2 FOR 2)", "😀b"],
		["SUBSTRING('abc' FROM -2)", "bc"],
		["SUBSTRING('abc', 2, -1)", null],
		["SUBSTRING('abc', 8, 2)", ""],
		["LEFT('a😀b', 2)", "a😀"],
		["RIGHT('a😀b', 2)", "😀b"],
		["RIGHT('abc', -1)", ""],
		["TRIM('  a  ')", "a"],
		["TRIM(BOTH 'x' FROM 'xxabxx')", "ab"],
		["TRIM(LEADING 'x' FROM 'xxabxx')", "abxx"],
		["TRIM(TRAILING FROM ' ab  ')", " ab"],
		["TRIM(FROM ' a ')", "a"],
		["LTRIM('xyxabcxy', 'xy')", "abcxy"],
		["RTRIM('xyabcxy', 'xy')", "xyabc"],
		["BTRIM('  abc  ')", "abc"],
		["REPLACE('ababab', 'ab', 'x')", "xxx"],
		["REPLACE('abc', '', 'x')", "xaxbxcx"],
		["STARTSWITH('abc', 'ab')", true],
		["ENDSWITH('abc', 'bc')", true],
		["POSITION('b' IN 'x😀abc' FROM 2)", 4],
		["INSTR('abc', 'x')", 0],
		["LOCATE('a', 'banana', 3)", 4],
		["LOCATE('a', 'banana', 0)", 2],
		["TRANSLATE('abc😀', 'a😀c', 'XY')", "XbY"],
		["INITCAP('hELLO, wORLD!')", "Hello, World!"],
		["REPEAT('ab', 3)", "ababab"],
		["REPEAT('a', -1)", ""],
		["NULLIF(2, 2)", null],
		["NULLIF(2, NULL)", 2],
		["GREATEST(2, 5, 3)", 5],
		["LEAST('b', 'a')", "a"],
		["GREATEST(1, NULL)", null],
		["COALESCE(UPPER(NULL), LOWER('ABC'))", "abc"],
		["ABS(-9007199254740993)", 9007199254740993n],
		["CEIL(-1.2)", sqlDecimal(-1, 2)],
		["CEILING(1.2)", sqlDecimal(2, 2)],
		["FLOOR(-1.2)", sqlDecimal(-2, 2)],
		["ROUND(1.005, 2)", sqlDecimal("1.01", 4, 2)],
		["ROUND(-125, -1)", -130],
		["TRUNCATE(-12.345, 2)", sqlDecimal("-12.34", 5, 2)],
		["TRUNCATE(1234, -2)", 1200],
		["MOD(-7, 3)", -1],
		["MOD(9007199254740993, 2)", 1n],
		["GREATEST(3, 2.0) / 2", sqlDecimal("1.5", 22, 12)],
		["SIGN(-2)", -1],
		["POWER(2, 3)", 8],
		["SQRT(9) + ABS(-2)", 5],
		["LOG(2, 8)", 3],
		["LN(1) + LOG(1) + LOG10(1) + LOG2(1)", 0],
		["EXP(0) + SIN(0) + COS(0) + TAN(0)", 2],
		["ASIN(0) + ACOS(1) + ATAN(0) + ATAN2(0, 1)", 0],
		["SINH(0) + COSH(0) + TANH(0)", 1],
		["DEGREES(PI())", 180],
		["RADIANS(0)", 0],
		["E()", Math.E],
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

test("SQL scalar functions compose with filters, aggregates, subqueries and ordering", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ name: "ab", n: -2 },
			{ name: "cd", n: 3 },
			{ name: null, n: null },
		),
		{ columns: ["name", "n"] },
	);
	const queries = [
		["SELECT UPPER(name) AS label FROM T WHERE ABS(n) > 2", [{ label: "CD" }]],
		[
			"SELECT SUM(ABS(n)) AS total, MAX(CHAR_LENGTH(name)) AS size FROM T",
			[{ total: 5, size: 2 }],
		],
		["SELECT ABS(SUM(n)) AS total FROM T", [{ total: 1 }]],
		["SELECT name FROM T WHERE STARTSWITH(UPPER(name), 'A')", [{ name: "ab" }]],
		[
			"SELECT UPPER(name) AS label FROM T ORDER BY UPPER(name) NULLS LAST",
			[{ label: "AB" }, { label: "CD" }, { label: null }],
		],
		["SELECT name FROM T WHERE name IN (SELECT LOWER('AB'))", [{ name: "ab" }]],
	];
	const sinks = queries.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of queries.entries()) {
		const changes = sinks[index].valueFrom(result).map(({ value }) => value);
		assert.deepEqual(materialize(changes), expected, sql);
	}
});

test("SQL scalar functions validate arguments and bound large results", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const expression of [
		"UPPER()",
		"UPPER('a', 'b')",
		"SUBSTRING('a')",
		"TRIM(LEADING 'x')",
		"TRIM('abc', 'ab')",
		"POSITION('a' IN 'abc', 2)",
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT ${expression}`),
			TableQueryError,
			expression,
		);
	for (const expression of [
		"UPPER(1)",
		"'a' || 1",
		"ABS('x')",
		"SUBSTRING('abc', 'x', 1)",
		"MOD(1, 0)",
		"REPEAT('x', 1000000000)",
		"LEFT('a', 1.5)",
		"GREATEST(1, 'a')",
	]) {
		const job = new StreamExecutionEnvironment();
		TableEnvironment.create(job)
			.sqlQuery(`SELECT ${expression}`)
			.toDataStream()
			.sinkTo(collectSink());
		await assert.rejects(job.execute(), TableQueryError, expression);
	}
});
