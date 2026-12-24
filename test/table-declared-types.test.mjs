import assert from "node:assert/strict";
import test from "node:test";
import {
	StreamExecutionEnvironment,
	TableEnvironment,
	collectSink,
	formatSqlDecimal,
	sqlDecimal,
} from "../dist/index.js";

/** Runs a query and returns the rows of its insert and update-after changes. */
async function query(sql, views) {
	const env = new StreamExecutionEnvironment();
	const table = TableEnvironment.create(env);
	for (const [name, { rows, ...options }] of Object.entries(views)) {
		table.createTemporaryView(name, env.fromCollection(rows), options);
	}
	const sink = table.sqlQuery(sql).toChangelogStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute())
		.map(({ value }) => value)
		.filter(({ kind }) => kind === "insert" || kind === "update-after")
		.map(({ row }) => row);
}

const doubles = (columns, rows) => ({
	columns,
	rows,
	columnTypes: { v: "DOUBLE" },
});

test("a declared DOUBLE column divides as a floating-point number in every query shape", async () => {
	const views = {
		A: doubles(["k", "v"], [{ k: 1, v: 5 }]),
		B: doubles(["k", "v"], [{ k: 1, v: 7 }]),
		W: doubles(["ts", "v"], [{ ts: 0, v: 5 }]),
	};
	for (const [sql, expected] of [
		["SELECT v / 2 AS h FROM A", { h: 2.5 }],
		[
			"SELECT A.v / 2 AS a, B.v / 2 AS b FROM A JOIN B ON A.k = B.k",
			{ a: 2.5, b: 3.5 },
		],
		[
			"SELECT v / 2 AS h FROM (SELECT v FROM A UNION ALL SELECT v FROM A) u",
			{ h: 2.5 },
		],
		[
			"SELECT v / 2 AS h FROM (SELECT v FROM A ORDER BY v LIMIT 1) u",
			{ h: 2.5 },
		],
		["WITH c AS (SELECT v FROM A) SELECT v / 2 AS h FROM c", { h: 2.5 }],
		["SELECT SUM(v) OVER (ORDER BY k) / 2 AS h FROM A", { h: 2.5 }],
		["SELECT (SELECT MAX(B.v) FROM B) / 2 AS h FROM A", { h: 3.5 }],
		["SELECT k, SUM(v) / 2 AS h FROM A GROUP BY k", { k: 1, h: 2.5 }],
		["SELECT k FROM A GROUP BY k HAVING SUM(v) / 2 > 2.4", { k: 1 }],
		[
			`SELECT window_start, SUM(v) / 2 AS h
         FROM TUMBLE(TABLE W, DESCRIPTOR(ts), INTERVAL '1' SECOND)
        GROUP BY window_start, window_end`,
			{ window_start: 0, h: 2.5 },
		],
	]) {
		assert.deepEqual((await query(sql, views)).at(-1), expected, sql);
	}
});

test("expressions over a DOUBLE column keep its type in a derived table", async () => {
	const views = { A: doubles(["k", "v"], [{ k: 1, v: 5 }]) };
	for (const [expression, half] of [
		["CAST(k AS DOUBLE)", 0.5],
		["COALESCE(v, 0)", 2.5],
		["CASE WHEN k = 1 THEN v ELSE 0 END", 2.5],
		["IF(k = 1, v, 0)", 2.5],
		["NULLIF(v, 1)", 2.5],
		["v * k", 2.5],
		["-v", -2.5],
		["ABS(v)", 2.5],
		["ROUND(v)", 2.5],
		["GREATEST(v, 1)", 2.5],
		["LAG(v, 0) OVER (ORDER BY k)", 2.5],
	]) {
		const sql = `SELECT h / 2 AS r FROM (SELECT ${expression} AS h FROM A) u`;
		assert.deepEqual(await query(sql, views), [{ r: half }], sql);
	}
	assert.deepEqual(
		await query("SELECT h / 2 AS r FROM (SELECT k + 4 AS h FROM A) u", views),
		[{ r: 2 }],
		"integers still divide as integers",
	);
});

test("ORDER BY compares a DOUBLE quotient by its fraction", async () => {
	assert.deepEqual(
		await query("SELECT k, v FROM O ORDER BY v / 2 DESC, k", {
			O: doubles(
				["k", "v"],
				[
					{ k: 1, v: 4 },
					{ k: 2, v: 5 },
				],
			),
		}),
		[
			{ k: 2, v: 5 },
			{ k: 1, v: 4 },
		],
	);
});

test("SUM accepts a mix of integers and decimals", async () => {
	const views = {
		T: {
			columns: ["id", "a", "p"],
			rows: [
				{ id: 1, a: 1, p: sqlDecimal("12.50", 10, 2) },
				{ id: 2, a: 2, p: null },
			],
		},
	};
	for (const [sql, expected] of [
		["SELECT SUM(CASE WHEN a > 1 THEN 1.5 ELSE 0 END) AS s FROM T", "1.5"],
		["SELECT SUM(COALESCE(p, 0)) AS s FROM T", "12.50"],
		["SELECT SUM(x) AS s FROM (VALUES (1), (2.5)) AS t(x)", "3.5"],
	]) {
		const { s } = (await query(sql, views)).at(-1);
		assert.equal(formatSqlDecimal(s), expected, sql);
	}
});

test("SUM of a DOUBLE column stays floating-point beyond the safe integer range", async () => {
	const views = {
		T: {
			columns: ["id", "x"],
			rows: [5e15, 5e15, 0.5].map((x, id) => ({ id, x })),
			columnTypes: { x: "DOUBLE" },
		},
	};
	for (const sql of [
		"SELECT SUM(x) AS s FROM T",
		"SELECT SUM(x) OVER (ORDER BY id) AS s FROM T",
	]) {
		assert.deepEqual((await query(sql, views)).at(-1), { s: 1e16 }, sql);
	}
});

test("equal Date values match in joins and IN subqueries", async () => {
	const time = Date.UTC(2024, 0, 1);
	const views = {
		A: { columns: ["id", "d"], rows: [{ id: 1, d: new Date(time) }] },
		B: { columns: ["d", "n"], rows: [{ d: new Date(time), n: "x" }] },
	};
	assert.deepEqual(
		await query("SELECT A.id, B.n FROM A JOIN B ON A.d = B.d", views),
		[{ id: 1, n: "x" }],
	);
	assert.deepEqual(
		await query("SELECT A.id FROM A WHERE A.d IN (SELECT B.d FROM B)", views),
		[{ id: 1 }],
	);
});

test("UNNEST expands an array of decimals into scalar rows", async () => {
	for (const [sql, column] of [
		["SELECT x FROM UNNEST(ARRAY[1.5, 2.5]) AS t(x)", "x"],
		["SELECT * FROM UNNEST(ARRAY[1.5, 2.5])", "EXPR$0"],
	]) {
		assert.deepEqual(
			(await query(sql, {})).map((row) => formatSqlDecimal(row[column])),
			["1.5", "2.5"],
			sql,
		);
	}
});

test("IS DISTINCT FROM works next to a scalar subquery", async () => {
	const rows = await query(
		"SELECT id, a IS DISTINCT FROM b AS d, (SELECT MAX(u.c) FROM U u) AS m FROM T t",
		{
			T: { columns: ["id", "a", "b"], rows: [{ id: 1, a: 1, b: 2 }] },
			U: { columns: ["a", "c"], rows: [{ a: 1, c: 9 }] },
		},
	);
	assert.deepEqual(rows.at(-1), { id: 1, d: true, m: 9 });
});
