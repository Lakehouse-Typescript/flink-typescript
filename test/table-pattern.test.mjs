import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";
import { sqlPatternMatcher } from "../dist/stream/table-pattern.js";

test("LIKE matches whole strings, Unicode, wildcards and explicit escapes", () => {
	const like = sqlPatternMatcher("like");
	for (const [value, pattern, escapeChar, result] of [
		["", "", undefined, true],
		["abc", "", undefined, false],
		["abc", "%", undefined, true],
		["a\nb", "a_b", undefined, false],
		["a😀b", "a_b", undefined, true],
		["ab", "a_b", undefined, false],
		["abc", "b", undefined, false],
		["abc", "%b%", undefined, true],
		["a_%!", "a!_!%!!", "!", true],
		["a_%😀", "a😀_😀%😀😀", "😀", true],
		["a\\b", "a\\b", undefined, true],
		[null, "%", undefined, null],
		["abc", null, undefined, null],
		["abc", "%", null, null],
	])
		assert.equal(
			like(value, pattern, escapeChar),
			result,
			JSON.stringify([value, pattern, escapeChar]),
		);
	for (const args of [
		[12, "%"],
		["a", 12],
		["a", "%", ""],
		["a", "%", "ab"],
		["a", "!x", "!"],
		["a", "!", "!"],
	])
		assert.throws(() => like(...args), TableQueryError);
});

test("SIMILAR TO supports SQL regular expressions without backtracking", () => {
	const similar = sqlPatternMatcher("similar");
	for (const [value, pattern, escapeChar, result] of [
		["AB12", "(AB|CD)[0-9]{2}", undefined, true],
		["CD3", "(AB|CD)[0-9]{2}", undefined, false],
		["abc", "(a*|b)c", undefined, false],
		["aaac", "(a*|b)c", undefined, true],
		["bc", "(a*|b)c", undefined, true],
		["ab", "(ab)+", undefined, true],
		["abab", "(ab)+", undefined, true],
		["", "(ab)?", undefined, true],
		["ababa", "(ab){2,3}a", undefined, true],
		["ababab", "(ab){2,}", undefined, true],
		["a", "[^0-9]", undefined, true],
		["3", "[^0-9]", undefined, false],
		["A3", "[[:ALPHA:]][[:digit:]]", undefined, true],
		[" \n", "[[:space:]][[:WHITESPACE:]]", undefined, true],
		["a%_", "a!%!_", "!", true],
		["a\nb", "a%b", undefined, true],
		["xy", "_%", undefined, true],
		["abc", "a.c", undefined, true],
		["a.c", "a[.]c", undefined, true],
		["a\nc", "a.c", undefined, false],
		["abc", "^abc", undefined, true],
		["abc", "a^bc", undefined, false],
		["^", "[a^]", undefined, true],
		[`${"a".repeat(2000)}!`, "(a+)+", undefined, false],
	])
		assert.equal(
			similar(value, pattern, escapeChar),
			result,
			JSON.stringify([value, pattern, escapeChar]),
		);
	for (const pattern of [
		"(",
		")",
		"[",
		"[]",
		"[z-a]",
		"[[:missing:]]",
		"[a*]",
		"*a",
		"a{2,1}",
		"a{",
		"a{999999999999999999}",
		"a**",
		"a{20000}",
	])
		assert.throws(() => similar("a", pattern), TableQueryError, pattern);
	assert.throws(() => similar("a", "!z", "!"), TableQueryError);
	assert.throws(() => similar("a", "a".repeat(65_537)), TableQueryError);
	assert.throws(
		() => similar("a", `${"(".repeat(101)}a${")".repeat(101)}`),
		TableQueryError,
	);
});

test("SQL patterns work in filters, projections, joins and correlated subqueries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, s: "Alpha", p: "A%" },
			{ id: 2, s: "Beta", p: "%ta" },
			{ id: 3, s: null, p: "%" },
			{ id: 4, s: "A_1", p: "A!_%" },
		),
		{ columns: ["id", "s", "p"] },
	);
	const queries = [
		["SELECT id FROM T WHERE s LIKE p", [1, 2]],
		["SELECT id FROM T WHERE s NOT LIKE 'A%'", [2]],
		["SELECT id FROM T WHERE (s) LIKE 'A!_%' ESCAPE '!'", [4]],
		["SELECT id FROM T WHERE s SIMILAR TO '(Alpha|Beta)'", [1, 2]],
		["SELECT id FROM T WHERE s NOT SIMILAR TO '(Alpha|Beta)'", [4]],
		["SELECT id FROM T WHERE (s LIKE 'A%') IS UNKNOWN", [3]],
		[
			"SELECT id FROM T WHERE EXISTS (SELECT 1 FROM T b WHERE b.id = T.id AND b.s LIKE 'A%')",
			[1, 4],
		],
		["SELECT a.id FROM T a JOIN T b ON a.id = b.id AND b.s LIKE 'A%'", [1, 4]],
		["SELECT id FROM T GROUP BY id, s HAVING s LIKE 'A%'", [1, 4]],
	];
	const sinks = queries.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const projected = tables
		.sqlQuery("SELECT id, s LIKE p AS matched FROM T")
		.toDataStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	for (const [index, [sql, ids]] of queries.entries()) {
		const changes = sinks[index].valueFrom(result).map(({ value }) => value);
		const counts = new Map();
		for (const { kind, row } of changes)
			counts.set(
				row.id,
				(counts.get(row.id) ?? 0) +
					(kind === "insert" || kind === "update-after" ? 1 : -1),
			);
		assert.deepEqual(
			[...counts]
				.filter(([, count]) => count > 0)
				.map(([id]) => id)
				.sort(),
			ids,
			sql,
		);
	}
	assert.deepEqual(
		projected
			.valueFrom(result)
			.map(({ value }) => value)
			.sort((a, b) => a.id - b.id),
		[
			{ id: 1, matched: true },
			{ id: 2, matched: true },
			{ id: 3, matched: null },
			{ id: 4, matched: false },
		],
	);
	for (const predicate of [
		"s SIMILAR 'x'",
		"s NOT SIMILAR TO",
		"s LIKE",
		"s LIKE 'x' ESCAPE",
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT id FROM T WHERE ${predicate}`),
			TableQueryError,
		);
});

test("SQL regular expressions agree with equivalent small regular expressions", () => {
	const similar = sqlPatternMatcher("similar");
	const atoms = [
		["a", "a"],
		["b", "b"],
		["_", "[\\s\\S]"],
		["%", "[\\s\\S]*"],
		["[ab]", "[ab]"],
		["[^a]", "[^a]"],
	];
	const patterns = [];
	for (const [sql, regex] of atoms) {
		for (const quantifier of ["?", "*", "+", "{0,2}", "{2}"])
			patterns.push([`(${sql})${quantifier}`, `(?:${regex})${quantifier}`]);
		for (const [otherSql, otherRegex] of atoms) {
			patterns.push([`${sql}${otherSql}`, `${regex}${otherRegex}`]);
			patterns.push([`(${sql}|${otherSql})+`, `(?:${regex}|${otherRegex})+`]);
		}
	}
	const values = [""];
	for (let length = 1; length <= 4; length++)
		for (let mask = 0; mask < 2 ** length; mask++)
			values.push(
				mask
					.toString(2)
					.padStart(length, "0")
					.replaceAll("0", "a")
					.replaceAll("1", "b"),
			);
	for (const [sql, regex] of patterns) {
		const reference = new RegExp(`^(?:${regex})$`, "u");
		for (const value of values)
			assert.equal(
				similar(value, sql),
				reference.test(value),
				`${sql} against ${value}`,
			);
	}
});
