import assert from "node:assert/strict";
import test from "node:test";
import { evaluateSqlRegex } from "../dist/stream/table-regexp.js";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

test("repeated regex searches handle large simple inputs and bound general work", () => {
	assert.equal(
		evaluateSqlRegex("REGEXP_COUNT", ["a".repeat(100_000), "."]),
		100_000,
	);
	assert.equal(
		evaluateSqlRegex("REGEXP_COUNT", ["a".repeat(100_000), "[a]"]),
		100_000,
	);
	assert.throws(
		() => evaluateSqlRegex("REGEXP_COUNT", ["a".repeat(100_000), "(?:a)(?:a)"]),
		(error) =>
			error instanceof TableQueryError && /work limit/u.test(error.message),
	);
});

test("SQL regex functions handle captures, Unicode and dynamic patterns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, s: "😀ab12 cd34", p: "([a-z]+)(\\d+)", r: "$1\\x" },
			{ id: 2, s: "abc", p: "[", r: "x" },
			{ id: 3, s: null, p: "a", r: "x" },
			{ id: 4, s: "aa", p: "z", r: "x" },
		),
		{ columns: ["id", "s", "p", "r"] },
	);
	const sink = tables
		.sqlQuery(`SELECT id, REGEXP(s, p) AS matched, REGEXP_COUNT(s, p) AS n,
			REGEXP_EXTRACT(s, p) AS full_match, REGEXP_EXTRACT(s, p, 2) AS group2,
			REGEXP_EXTRACT_ALL(s, p) AS groups, REGEXP_EXTRACT_ALL(s, p, 0) AS matches,
			REGEXP_INSTR(s, p) AS pos, REGEXP_SUBSTR(s, p) AS sub,
			REGEXP_REPLACE(s, p, r) AS replaced FROM T`)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[
			{
				id: 1,
				matched: true,
				n: 2,
				full_match: "ab12",
				group2: "12",
				groups: ["ab", "cd"],
				matches: ["ab12", "cd34"],
				pos: 3,
				sub: "ab12",
				replaced: "😀$1\\x $1\\x",
			},
			{
				id: 2,
				matched: false,
				n: null,
				full_match: null,
				group2: null,
				groups: null,
				matches: null,
				pos: null,
				sub: null,
				replaced: null,
			},
			{
				id: 3,
				matched: null,
				n: null,
				full_match: null,
				group2: null,
				groups: null,
				matches: null,
				pos: null,
				sub: null,
				replaced: null,
			},
			{
				id: 4,
				matched: false,
				n: 0,
				full_match: null,
				group2: null,
				groups: null,
				matches: [],
				pos: 0,
				sub: null,
				replaced: "aa",
			},
		],
	);
});

test("SQL regex functions translate Java patterns and validate literal patterns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ s: "AbC", p: "(?i)abc" },
			{ s: "[a]+", p: "\\Q[a]+\\E" },
			{ s: "é中3", p: "\\p{L}+" },
			{ s: "é中3", p: "[\\p{L}]+" },
			{ s: "😀😀x", p: "\\x{1F600}+" },
			{ s: "é!", p: "\\p{L}!" },
			{ s: "ab", p: "(?<=a)b" },
		),
		{ columns: ["s", "p"] },
	);
	const sink = tables
		.sqlQuery("SELECT REGEXP_SUBSTR(s, p) AS m FROM T")
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value.m),
		["AbC", "[a]+", "é中", "é中", "😀😀", "é!", "b"],
	);
	for (const expression of [
		"REGEXP('a', '[')",
		"REGEXP_EXTRACT('a', '[')",
		"REGEXP_REPLACE('a', '[', 'x')",
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT ${expression}`),
			TableQueryError,
		);
});
