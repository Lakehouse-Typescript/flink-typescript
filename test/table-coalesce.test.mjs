import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	sqlDecimal,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function sorted(rows) {
	return rows.map((row) => JSON.stringify(row)).sort();
}

test("COALESCE evaluates columns in order and validates its arguments", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ a: null, b: 0, c: 9 },
			{ a: false, b: 2, c: 3 },
			{ a: null, b: null },
		),
		{ columns: ["a", "b", "c"] },
	);
	const sink = tables
		.sqlQuery("SELECT COALESCE(a, b, c) AS value FROM T")
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[{ value: 0 }, { value: false }, { value: null }],
	);
	for (const sql of [
		"SELECT COALESCE() FROM T",
		"SELECT COALESCE(a) FROM T",
		"SELECT COALESCE(a, b FROM T",
		"SELECT COALESCE(a, missing) FROM T",
		"SELECT COALESCE(a, b) FROM T GROUP BY a",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError);
});

test("COALESCE accepts literals and nested expressions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ a: null, b: null }, { a: null, b: 7 }, { a: 0, b: 8 }),
		{ columns: ["a", "b"] },
	);
	const sink = tables
		.sqlQuery(`SELECT COALESCE(a, COALESCE(b, 42)) AS n,
		COALESCE(NULL, 'it''s ready') AS text, COALESCE(NULL, FALSE) AS flag,
		COALESCE(NULL, -1.5) AS decimal, COALESCE(NULL, 9007199254740993) AS large FROM T`)
		.toDataStream()
		.sinkTo(collectSink());
	const ranked = tables
		.sqlQuery(`SELECT COALESCE(NULL, a, b, 99) AS n FROM T
		QUALIFY ROW_NUMBER() OVER (ORDER BY b DESC NULLS LAST) <= 1`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("nested coalesce");
	assert.deepEqual(
		sink.valueFrom(result).map(({ value }) => value),
		[
			{
				n: 42,
				text: "it's ready",
				flag: false,
				decimal: sqlDecimal("-1.5", 2, 1),
				large: 9007199254740993n,
			},
			{
				n: 7,
				text: "it's ready",
				flag: false,
				decimal: sqlDecimal("-1.5", 2, 1),
				large: 9007199254740993n,
			},
			{
				n: 0,
				text: "it's ready",
				flag: false,
				decimal: sqlDecimal("-1.5", 2, 1),
				large: 9007199254740993n,
			},
		],
	);
	assert.deepEqual(ranked.valueFrom(result).at(-1).value.row, { n: 0 });
	const nested = `${"COALESCE(NULL, ".repeat(101)}1${")".repeat(101)}`;
	assert.throws(() => tables.sqlQuery(`SELECT ${nested} FROM T`), /nesting/u);
});

test("coalesced full window bounds support downstream ranking", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, data] of [
		[
			"A",
			[
				{ t: 1, id: 1, k: 1 },
				{ t: 2, id: 2, k: 2 },
				{ t: 11, id: 3, k: 3 },
			],
		],
		[
			"B",
			[
				{ t: 1, id: 4, k: 1 },
				{ t: 2, id: 5, k: 4 },
				{ t: 11, id: 6, k: 4 },
			],
		],
	]) {
		tables.createTemporaryView(name, env.fromCollection(data), {
			columns: ["t", "id", "k"],
		});
		const window = tables.sqlQuery(
			`SELECT * FROM TUMBLE(TABLE ${name}, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`,
		);
		tables.createTemporaryView(`${name}W`, window, {
			columns: ["t", "id", "k", "window_start", "window_end", "window_time"],
		});
	}
	const joined = tables.sqlQuery(`SELECT a.id AS lid, b.id AS rid,
		COALESCE(NULL, COALESCE(a.window_start, b.window_start)) AS s,
		COALESCE(b.window_end, a.window_end) AS e
		FROM AW a FULL JOIN BW b ON a.window_start = b.window_start
		AND a.window_end = b.window_end AND a.k = b.k`);
	assert.equal(joined.isUpdating, false);
	tables.createTemporaryView("J", joined, {
		columns: ["lid", "rid", "s", "e"],
	});
	const all = joined.toDataStream().sinkTo(collectSink());
	const ranked = tables
		.sqlQuery(`SELECT lid, rid, s, e FROM J
		QUALIFY ROW_NUMBER() OVER (PARTITION BY s, e ORDER BY lid NULLS LAST, rid) <= 1`)
		.toDataStream()
		.sinkTo(collectSink());
	const result = await env.execute("full window join");
	assert.deepEqual(
		sorted(all.valueFrom(result).map(({ value }) => value)),
		sorted([
			{ lid: 1, rid: 4, s: 0, e: 10 },
			{ lid: 2, rid: null, s: 0, e: 10 },
			{ lid: null, rid: 5, s: 0, e: 10 },
			{ lid: 3, rid: null, s: 10, e: 20 },
			{ lid: null, rid: 6, s: 10, e: 20 },
		]),
	);
	assert.deepEqual(
		sorted(ranked.valueFrom(result).map(({ value }) => value)),
		sorted([
			{ lid: 1, rid: 4, s: 0, e: 10 },
			{ lid: 3, rid: null, s: 10, e: 20 },
		]),
	);
});

test("COALESCE works in window projections, groups and ranked projections", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ t: 1, a: null, b: 2 }, { t: 2, a: 1, b: 3 }),
		{ columns: ["t", "a", "b"] },
	);
	const queries = [
		`SELECT COALESCE(a, b) AS v FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`,
		"SELECT COALESCE(a, b) AS v, COUNT(*) AS n FROM T GROUP BY a, b",
		"SELECT COALESCE(a, b) AS v FROM T QUALIFY ROW_NUMBER() OVER (ORDER BY b DESC) <= 1",
		`SELECT COALESCE(a, b) AS v, COUNT(*) AS n FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
			GROUP BY window_start, window_end, a, b`,
	];
	const sinks = queries.map((query) => {
		const table = tables.sqlQuery(query);
		return (
			table.isUpdating ? table.toChangelogStream() : table.toDataStream()
		).sinkTo(collectSink());
	});
	const result = await env.execute("coalesce projections");
	assert.deepEqual(
		sorted(sinks[0].valueFrom(result).map(({ value }) => value)),
		sorted([{ v: 2 }, { v: 1 }]),
	);
	assert.deepEqual(
		sorted(sinks[1].valueFrom(result).map(({ value }) => value.row)),
		sorted([
			{ v: 2, n: 1 },
			{ v: 1, n: 1 },
		]),
	);
	assert.deepEqual(sinks[2].valueFrom(result).at(-1).value.row, { v: 1 });
	assert.deepEqual(
		sorted(sinks[3].valueFrom(result).map(({ value }) => value)),
		sorted([
			{ v: 2, n: 1 },
			{ v: 1, n: 1 },
		]),
	);
});

test("full join bounds survive renamed projections before coalescing", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, id] of [
		["A", 1],
		["B", 2],
	]) {
		tables.createTemporaryView(name, env.fromElements({ t: 1, id }), {
			columns: ["t", "id"],
		});
		const window =
			tables.sqlQuery(`SELECT id, window_start AS s, window_end AS e
			FROM TUMBLE(TABLE ${name}, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`);
		tables.createTemporaryView(`${name}W`, window, {
			columns: ["id", "s", "e"],
		});
	}
	const joined =
		tables.sqlQuery(`SELECT a.id AS a, b.id AS b, a.s AS ls, a.e AS le,
		b.s AS rs, b.e AS re FROM AW a FULL JOIN BW b
		ON a.s = b.s AND a.e = b.e AND a.id = b.id`);
	tables.createTemporaryView("J", joined, {
		columns: ["a", "b", "ls", "le", "rs", "re"],
	});
	const coalesced = tables.sqlQuery(
		"SELECT a, b, COALESCE(ls, rs) AS s, COALESCE(le, re) AS e FROM J",
	);
	tables.createTemporaryView("C", coalesced, { columns: ["a", "b", "s", "e"] });
	const ranked = tables.sqlQuery(`SELECT a, b FROM C QUALIFY ROW_NUMBER() OVER (
		PARTITION BY s, e ORDER BY a NULLS LAST) <= 1`);
	const sink = ranked.toDataStream().sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[{ a: 1, b: null }],
	);
});

test("coalesced bounds survive a chained full join with unqualified columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, start, end, id] of [
		["A", "as", "ae", 1],
		["B", "bs", "be", 1],
		["C", "cs", "ce", 2],
	]) {
		tables.createTemporaryView(name, env.fromElements({ t: 1, id }), {
			columns: ["t", "id"],
		});
		const window =
			tables.sqlQuery(`SELECT id, window_start AS ${start}, window_end AS ${end}
			FROM TUMBLE(TABLE ${name}, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`);
		tables.createTemporaryView(`${name}W`, window, {
			columns: ["id", start, end],
		});
	}
	const joined =
		tables.sqlQuery(`SELECT COALESCE(as, cs) AS s, COALESCE(ae, ce) AS e,
		a.id AS a, c.id AS c FROM AW a JOIN BW b ON a.as = b.bs AND a.ae = b.be
		FULL JOIN CW c ON a.as = c.cs AND a.ae = c.ce AND a.id = c.id`);
	tables.createTemporaryView("J", joined, { columns: ["s", "e", "a", "c"] });
	const ranked = tables.sqlQuery(`SELECT a, c FROM J QUALIFY ROW_NUMBER() OVER (
		PARTITION BY s, e ORDER BY a NULLS LAST) <= 1`);
	const sink = ranked.toDataStream().sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[{ a: 1, c: null }],
	);
});
