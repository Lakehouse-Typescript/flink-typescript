import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";
import {
	sqlUnnestNullRow,
	sqlUnnestRows,
} from "../dist/stream/table-unnest.js";

test("UNNEST expands rows, maps and multisets with ordinality", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{
				id: 1,
				rows: [null, { a: 1, b: "x" }, { a: 2, b: "y" }],
				m: new Map([
					["a", 2],
					["b", 1],
				]),
			},
			{ id: 2, rows: [], m: new Map() },
			{ id: 3, rows: null, m: null },
		),
		{ columns: ["id", "rows", "m"] },
	);
	const queries = [
		`SELECT t.id, u.a, u.b FROM T t LEFT JOIN UNNEST(t.rows) AS u(a,b) ON TRUE`,
		`SELECT t.id, u.k, u.v FROM T t LEFT JOIN UNNEST(t.m) AS u(k,v) ON TRUE`,
		`SELECT t.id, u.v, u.n FROM T t CROSS JOIN UNNEST(t.m) WITH ORDINALITY AS u(v,n)`,
		`SELECT t.id, u.k, u.v, u.n FROM T t CROSS JOIN UNNEST(t.m) WITH ORDINALITY AS u(k,v,n)`,
		`SELECT u.a, u.b, u.n FROM UNNEST(ARRAY[ROW(1,'x'),ROW(2,'y')]) WITH ORDINALITY AS u(a,b,n)`,
	];
	const sinks = queries.map((query) =>
		tables.sqlQuery(query).toDataStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	const actual = sinks.map((sink) =>
		sink.valueFrom(result).map(({ value }) => value),
	);
	assert.deepEqual(actual, [
		[
			{ id: 1, a: null, b: null },
			{ id: 1, a: 1, b: "x" },
			{ id: 1, a: 2, b: "y" },
			{ id: 2, a: null, b: null },
			{ id: 3, a: null, b: null },
		],
		[
			{ id: 1, k: "a", v: 2 },
			{ id: 1, k: "b", v: 1 },
			{ id: 2, k: null, v: null },
			{ id: 3, k: null, v: null },
		],
		[
			{ id: 1, v: "a", n: 1 },
			{ id: 1, v: "a", n: 2 },
			{ id: 1, v: "b", n: 3 },
		],
		[
			{ id: 1, k: "a", v: 2, n: 1 },
			{ id: 1, k: "b", v: 1, n: 2 },
		],
		[
			{ a: 1, b: "x", n: 1 },
			{ a: 2, b: "y", n: 2 },
		],
	]);
});

test("UNNEST retracts expanded rows with their original positions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const row = { id: 1, items: ["a", "b"] };
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements({ kind: "insert", row }, { kind: "delete", row }),
		),
		{ columns: ["id", "items"] },
	);
	const sink = tables
		.sqlQuery(`SELECT t.id, u.item, u.n FROM T t
		CROSS JOIN UNNEST(t.items) WITH ORDINALITY AS u(item,n)`)
		.toChangelogStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[
			{ kind: "insert", row: { id: 1, item: "a", n: 1 } },
			{ kind: "insert", row: { id: 1, item: "b", n: 2 } },
			{ kind: "delete", row: { id: 1, item: "a", n: 1 } },
			{ kind: "delete", row: { id: 1, item: "b", n: 2 } },
		],
	);
});

test("UNNEST validates shapes, aliases and multiset counts", () => {
	const expand = (value, options) => [...sqlUnnestRows(value, options)];
	assert.deepEqual(
		expand([{ a: 1, b: 2 }, { a: 3 }], { columnAliases: ["x", "y"] }),
		[
			{ x: 1, y: 2 },
			{ x: 3, y: null },
		],
	);
	assert.deepEqual(sqlUnnestNullRow(new Map(), { withOrdinality: true }), {
		KEY: null,
		VALUE: null,
		ORDINALITY: null,
	});
	assert.deepEqual(
		expand(new Map([[{ a: 1 }, 2n]]), {
			columnAliases: ["x", "n"],
			withOrdinality: true,
		}),
		[
			{ x: 1, n: 1 },
			{ x: 1, n: 2 },
		],
	);
	for (const [value, options] of [
		[42, {}],
		[[1, { a: 2 }], { columnAliases: ["a"] }],
		[[{ a: 1 }, { b: 2 }], { columnAliases: ["a"] }],
		[[{ a: 1 }], { columnAliases: ["a", "b"] }],
		[[1], { columnAliases: ["x", "x"], withOrdinality: true }],
		[new Map([["a", -1]]), { columnAliases: ["x"] }],
		[new Map([["a", 1.5]]), { columnAliases: ["x"] }],
		[new Map([["a", 1n << 60n]]), { columnAliases: ["x"] }],
		[new Map([["a", 1]]), { columnAliases: ["x", "y", "z"], multiset: false }],
	])
		assert.throws(() => expand(value, options), TableQueryError);
});
