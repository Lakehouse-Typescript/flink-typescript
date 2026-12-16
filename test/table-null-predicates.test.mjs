import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";
import { joinKey } from "../dist/stream/table-join.js";

function materialize(changes) {
	const rows = new Map();
	for (const { kind, row } of changes) {
		const key = JSON.stringify(row);
		const count = rows.get(key) ?? 0;
		const next =
			count + (kind === "insert" || kind === "update-after" ? 1 : -1);
		assert.ok(next >= 0, `Missing row ${key}`);
		if (next) rows.set(key, next);
		else rows.delete(key);
	}
	return [...rows].flatMap(([row, count]) => Array(count).fill(row)).sort();
}

function expected(rows) {
	return rows.map((row) => JSON.stringify(row)).sort();
}

function setup() {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, rows] of [
		[
			"L",
			[
				{ id: 1, k: null, n: 1, flag: null },
				{ id: 2, k: 7, n: 1, flag: true },
				{ id: 3, k: null, n: null, flag: false },
				{ id: 4, k: 8, n: 2, flag: null },
			],
		],
		[
			"R",
			[
				{ id: 11, k: null, n: 1, flag: true },
				{ id: 12, k: 7, n: 1, flag: null },
				{ id: 13, k: null, n: null, flag: false },
				{ id: 14, k: 9, n: 2, flag: true },
			],
		],
	]) {
		tables.createTemporaryView(
			name,
			tables.fromChangelogStream(
				env.fromElements(...rows.map((row) => ({ kind: "insert", row }))),
			),
			{ columns: ["id", "k", "n", "flag"] },
		);
	}
	return { env, tables };
}

test("SQL truth predicates and null-safe comparisons retain three-valued logic", async () => {
	const { env, tables } = setup();
	const cases = [
		["flag IS TRUE", [2]],
		["flag IS FALSE", [3]],
		["flag IS UNKNOWN", [1, 4]],
		["flag IS NOT TRUE", [1, 3, 4]],
		["flag IS NOT FALSE", [1, 2, 4]],
		["flag IS NOT UNKNOWN", [2, 3]],
		["k IS NOT DISTINCT FROM NULL", [1, 3]],
		["k IS DISTINCT FROM NULL", [2, 4]],
		["k IS NOT DISTINCT FROM 7", [2]],
		["k IS DISTINCT FROM 7", [1, 3, 4]],
		["(k > 7) IS UNKNOWN", [1, 3]],
		["((k > 7)) IS TRUE", [4]],
		["(k > 7) = TRUE", [4]],
		["(k > 7) IS NOT DISTINCT FROM TRUE", [4]],
		["(k > 7) IS NOT TRUE", [1, 2, 3]],
		["(k) IS NULL", [1, 3]],
		["(k > 7 OR flag) IS FALSE", []],
		["(k IN (7, NULL)) IS UNKNOWN", [1, 3, 4]],
		["(k BETWEEN 6 AND 8) IS TRUE", [2, 4]],
		["NOT (k IS NOT DISTINCT FROM NULL)", [2, 4]],
	];
	const sinks = cases.map(([condition]) =>
		tables
			.sqlQuery(`SELECT id FROM L WHERE ${condition}`)
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("truth predicates");
	for (const [index, [, ids]] of cases.entries()) {
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			expected(ids.map((id) => ({ id }))),
			cases[index][0],
		);
	}
});

test("SQL projects predicates alongside arithmetic and aggregates", async () => {
	const { env, tables } = setup();
	const queries = [
		[
			"SELECT id, k IS NULL AS missing, flag IS TRUE AS active, k IS DISTINCT FROM 7 AS different FROM L",
			[
				{ id: 1, missing: true, active: false, different: true },
				{ id: 2, missing: false, active: true, different: false },
				{ id: 3, missing: true, active: false, different: true },
				{ id: 4, missing: false, active: false, different: true },
			],
		],
		[
			"SELECT id, (k > 7) AS gt, (k > 7) IS NOT FALSE AS maybe, flag OR k = 7 AS either FROM L",
			[
				{ id: 1, gt: null, maybe: true, either: null },
				{ id: 2, gt: false, maybe: false, either: true },
				{ id: 3, gt: null, maybe: true, either: null },
				{ id: 4, gt: true, maybe: true, either: null },
			],
		],
		["SELECT COUNT(*) IS NOT DISTINCT FROM 4 AS four FROM L", [{ four: true }]],
		[
			"SELECT id, CASE WHEN flag IS TRUE THEN 1 ELSE 0 END AS n FROM L",
			[
				{ id: 1, n: 0 },
				{ id: 2, n: 1 },
				{ id: 3, n: 0 },
				{ id: 4, n: 0 },
			],
		],
	];
	const sinks = queries.map(([query]) =>
		tables.sqlQuery(query).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute("predicate projections");
	for (const [index, [, rows]] of queries.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			expected(rows),
			queries[index][0],
		);
});

test("null-safe join keys support outer joins, mixed keys and residual conditions", async () => {
	const { env, tables } = setup();
	const cases = [
		[
			"INNER",
			"l.k IS NOT DISTINCT FROM r.k",
			[
				[1, 11],
				[1, 13],
				[2, 12],
				[3, 11],
				[3, 13],
			],
		],
		[
			"INNER",
			"r.k IS NOT DISTINCT FROM l.k AND l.n = r.n",
			[
				[1, 11],
				[2, 12],
			],
		],
		[
			"INNER",
			"l.k IS NOT DISTINCT FROM r.k AND l.n IS NOT DISTINCT FROM r.n",
			[
				[1, 11],
				[2, 12],
				[3, 13],
			],
		],
		[
			"LEFT",
			"l.k IS NOT DISTINCT FROM r.k AND l.n = r.n AND r.id > 11",
			[
				[1, null],
				[2, 12],
				[3, null],
				[4, null],
			],
		],
		[
			"RIGHT",
			"l.k IS NOT DISTINCT FROM r.k AND l.n = r.n",
			[
				[1, 11],
				[2, 12],
				[null, 13],
				[null, 14],
			],
		],
		[
			"FULL",
			"l.k IS NOT DISTINCT FROM r.k AND l.n = r.n",
			[
				[1, 11],
				[2, 12],
				[3, null],
				[4, null],
				[null, 13],
				[null, 14],
			],
		],
	];
	const sinks = cases.map(([kind, condition]) =>
		tables
			.sqlQuery(
				`SELECT l.id AS lid, r.id AS rid FROM L l ${kind} JOIN R r ON ${condition}`,
			)
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("null-safe joins");
	for (const [index, [, , pairs]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			expected(pairs.map(([lid, rid]) => ({ lid, rid }))),
			cases[index][1],
		);
});

test("correlated null-safe subqueries track matching rows", async () => {
	const { env, tables } = setup();
	const cases = [
		[
			"EXISTS (SELECT 1 FROM R r WHERE r.k IS NOT DISTINCT FROM l.k)",
			[1, 2, 3],
		],
		["NOT EXISTS (SELECT 1 FROM R r WHERE r.k IS NOT DISTINCT FROM l.k)", [4]],
		[
			"EXISTS (SELECT 1 FROM R r WHERE r.k IS NOT DISTINCT FROM l.k AND r.n = l.n)",
			[1, 2],
		],
		[
			"EXISTS (SELECT 1 FROM R r WHERE r.k IS NOT DISTINCT FROM l.k AND r.n IS NOT DISTINCT FROM l.n)",
			[1, 2, 3],
		],
	];
	const sinks = cases.map(([condition], index) =>
		tables
			.sqlQuery(`SELECT l.id FROM L l WHERE ${condition}`, {
				subquery: { uid: `null-safe-${index}` },
			})
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("null-safe subqueries");
	for (const [index, [, ids]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			expected(ids.map((id) => ({ id }))),
			cases[index][0],
		);
});

test("join key masks validate positions and isolate ordinary nulls and NaN", () => {
	assert.deepEqual(joinKey([null, 1n], "left", [true, false]), [1, null, 1n]);
	assert.deepEqual(joinKey([undefined, 1], "right", [true, false]), [
		1,
		null,
		1n,
	]);
	assert.deepEqual(joinKey([null, null], "left", [true, false]), [0, "left"]);
	assert.deepEqual(joinKey([NaN], "right", [true]), [0, "right"]);
	assert.throws(() => joinKey([1, 2], "left", [true]), TableQueryError);
});

test("window and chained joins preserve null-safe keys", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, id] of [
		["A", "a"],
		["B", "b"],
		["C", "c"],
	]) {
		tables.createTemporaryView(
			name,
			env.fromElements({ t: 1, id, k: null }, { t: 11, id: `${id}2`, k: 1 }),
			{ columns: ["t", "id", "k"] },
		);
		const window =
			tables.sqlQuery(`SELECT id, k, window_start AS s, window_end AS e
			FROM TUMBLE(TABLE ${name}, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`);
		tables.createTemporaryView(`${name}W`, window, {
			columns: ["id", "k", "s", "e"],
		});
	}
	const sink = tables
		.sqlQuery(`SELECT a.id AS a, b.id AS b, c.id AS c
		FROM AW a FULL JOIN BW b ON a.s = b.s AND a.e = b.e AND a.k IS NOT DISTINCT FROM b.k
		FULL JOIN CW c ON a.s = c.s AND a.e = c.e AND a.k IS NOT DISTINCT FROM c.k`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("window null-safe joins");
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		expected([
			{ a: "a", b: "b", c: "c" },
			{ a: "a2", b: "b2", c: "c2" },
		]),
	);
});
