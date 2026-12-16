import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function materialize(changes) {
	const rows = new Map();
	for (const { kind, row } of changes) {
		const key = JSON.stringify(row);
		const count = rows.get(key) ?? 0;
		if (kind === "insert" || kind === "update-after") rows.set(key, count + 1);
		else {
			assert.ok(count > 0, `Missing row ${key}`);
			if (count === 1) rows.delete(key);
			else rows.set(key, count - 1);
		}
	}
	return [...rows].flatMap(([key, count]) => Array(count).fill(key)).sort();
}

async function run(sql, rows, updating = false) {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const source = env.fromCollection(rows);
	tables.createTemporaryView(
		"T",
		updating ? tables.fromChangelogStream(source) : source,
		{ columns: ["a", "b", "v", "t", "__sql_grouping_set"] },
	);
	const sink = tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("grouping sets"))
		.map(({ value }) => value);
}

const input = [
	{ a: "x", b: 1, v: 2, t: 1 },
	{ a: "x", b: null, v: 3, t: 2 },
	{ a: "y", b: 1, v: 4, t: 12 },
];

test("cube and rollup match their explicit grouping sets", async () => {
	const select =
		"SELECT a, b, GROUPING(a,b) AS g, COUNT(*) AS n, SUM(v) AS s FROM T GROUP BY ";
	for (const [short, explicit] of [
		["CUBE(a,b)", "GROUPING SETS ((a,b),(a),(b),())"],
		["ROLLUP(a,b)", "GROUPING SETS ((a,b),(a),())"],
	])
		assert.deepEqual(
			materialize(await run(select + short, input)),
			materialize(await run(select + explicit, input)),
		);
});

test("null keys, duplicate sets, and grouping IDs remain distinct", async () => {
	const rows = materialize(
		await run(
			`SELECT a, b, GROUPING_ID(b,a) AS g, GROUP_ID() AS id, COUNT(*) AS n
		 FROM T GROUP BY GROUPING SETS ((a,b),(a),(),(a))`,
			input,
		),
	).map(JSON.parse);
	assert.deepEqual(
		rows.filter(({ a, b }) => a === "x" && b === null),
		[
			{ a: "x", b: null, g: 0, id: 0, n: 1 },
			{ a: "x", b: null, g: 2, id: 0, n: 2 },
			{ a: "x", b: null, g: 2, id: 1, n: 2 },
		],
	);
	const distinct = materialize(
		await run(
			"SELECT a, GROUP_ID() AS id, COUNT(*) AS n FROM T GROUP BY DISTINCT GROUPING SETS ((a),(a),())",
			input,
		),
	).map(JSON.parse);
	assert.equal(distinct.length, 3);
	assert.ok(distinct.every(({ id }) => id === 0));
});

test("empty sets initialize and survive retractions", async () => {
	const sql =
		"SELECT a, GROUPING(a) AS g, COUNT(*) AS n, SUM(v) AS s FROM T GROUP BY ROLLUP(a)";
	assert.deepEqual(materialize(await run(sql, [])), [
		JSON.stringify({ a: null, g: 1, n: 0, s: null }),
	]);
	const row = input[0];
	assert.deepEqual(
		materialize(
			await run(
				sql,
				[
					{ kind: "insert", row },
					{ kind: "delete", row },
				],
				true,
			),
		),
		[JSON.stringify({ a: null, g: 1, n: 0, s: null })],
	);
});

test("grouping expression changelogs match independently grouped rows", async () => {
	let seed = 123456789;
	function random(limit) {
		seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
		return Math.floor((seed / 0x100000000) * limit);
	}
	const sql = `SELECT LOWER(a) AS k, v+1 AS x,
		GROUPING_ID(LOWER(a),v+1) AS g, GROUP_ID() AS id,
		COUNT(*) AS n, SUM(v) AS s FROM T
		GROUP BY GROUPING SETS ((LOWER(a),v+1),(LOWER(a)),(v+1),(),(LOWER(a)))`;
	for (let example = 0; example < 40; example++) {
		const changes = [];
		const live = [];
		for (let step = 0; step < 15; step++) {
			if (live.length && random(4) === 0) {
				const [row] = live.splice(random(live.length), 1);
				changes.push({ kind: "delete", row });
			} else {
				const row = {
					a: [null, "X", "x", "Y"][random(4)],
					v: [null, -1, 0, 2][random(4)],
				};
				live.push(row);
				changes.push({ kind: "insert", row });
			}
		}
		const expected = [];
		for (const [g, id] of [
			[0, 0],
			[1, 0],
			[2, 0],
			[3, 0],
			[1, 1],
		]) {
			const groups = new Map();
			function add(k, x, value) {
				const token = JSON.stringify([k, x]);
				const group = groups.get(token) ?? { k, x, g, id, n: 0, s: null };
				if (value !== undefined) {
					group.n++;
					if (value !== null) group.s = (group.s ?? 0) + value;
				}
				groups.set(token, group);
			}
			if (g === 3) add(null, null);
			for (const { a, v } of live)
				add(
					g & 2 ? null : (a?.toLowerCase() ?? null),
					g & 1 || v === null ? null : v + 1,
					v,
				);
			expected.push(...groups.values());
		}
		assert.deepEqual(
			materialize(await run(sql, changes, true)),
			expected.map((row) => JSON.stringify(row)).sort(),
			`Example ${example}`,
		);
	}
});

test("volatile grouping keys require a single append-only evaluation", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const source = env.fromCollection([
		{ kind: "insert", row: { a: "X" } },
		{ kind: "delete", row: { a: "X" } },
	]);
	tables.createTemporaryView("T", tables.fromChangelogStream(source), {
		columns: ["a"],
	});
	for (const key of [
		"UUID()",
		"LOWER(UUID())",
		"RAND(42)",
		"RAND_INTEGER(10)",
		"CURRENT_TIMESTAMP",
		"CURRENT_ROW_TIMESTAMP()",
		"NOW()",
		"UNIX_TIMESTAMP()",
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT COUNT(*) AS n FROM T GROUP BY ${key}`),
			/requires append-only input/u,
			key,
		);
	const changes = await run(
		"SELECT UUID() AS k, COUNT(*) AS n FROM T GROUP BY UUID()",
		[{ a: "x" }, { a: "y" }],
	);
	const rows = materialize(changes).map(JSON.parse);
	assert.equal(rows.length, 2);
	assert.ok(rows.every(({ k, n }) => /^[\da-f-]{36}$/u.test(k) && n === 1));
	await assert.rejects(
		run(
			"SELECT a FROM T WHERE EXISTS (SELECT COUNT(*) FROM T GROUP BY UUID())",
			[{ a: "x" }],
		),
		/requires append-only input/u,
	);
	assert.doesNotThrow(() =>
		tables.sqlQuery("SELECT COUNT(*) AS n FROM T GROUP BY LOWER('UUID()')"),
	);
});

test("grouping functions work in expressions and HAVING", async () => {
	const rows = materialize(
		await run(
			`SELECT CASE WHEN GROUPING(a) = 1 THEN 'all' ELSE a END AS label,
		 COUNT(*) AS n FROM T GROUP BY ROLLUP(a) HAVING GROUPING(a) = 1`,
			input,
		),
	);
	assert.deepEqual(rows, [JSON.stringify({ label: "all", n: 3 })]);
	const collisions = materialize(
		await run(
			"SELECT __sql_grouping_set, GROUPING(__sql_grouping_set) AS g FROM T GROUP BY ROLLUP(__sql_grouping_set)",
			[{ __sql_grouping_set: 7 }],
		),
	);
	assert.equal(collisions.length, 2);
});

test("grouping functions work in ordering and subqueries", async () => {
	const ordered = await run(
		"SELECT a, COUNT(*) AS n FROM T GROUP BY ROLLUP(a) ORDER BY GROUPING(a) DESC, a",
		input,
	);
	assert.deepEqual(
		ordered.map(({ row }) => row),
		[
			{ a: null, n: 3 },
			{ a: "x", n: 2 },
			{ a: "y", n: 1 },
		],
	);
	for (const condition of [
		"1 IN (SELECT GROUPING(a) FROM T WHERE v < 0 GROUP BY ROLLUP(a))",
		"EXISTS (SELECT GROUP_ID() FROM T WHERE v < 0 GROUP BY GROUPING SETS ((),(a)) HAVING GROUP_ID() = 0 AND COUNT(*) = 0)",
		"1 IN (SELECT GROUPING(a) FROM T GROUP BY ROLLUP(a) ORDER BY GROUPING(a) DESC FETCH FIRST 1 ROW ONLY)",
	])
		assert.equal(
			materialize(await run(`SELECT a FROM T WHERE ${condition}`, input))
				.length,
			3,
		);
});

test("grouping expressions retain their values only in sets that include them", async () => {
	const rows = [
		{ a: "X", v: 2, t: 1 },
		{ a: "x", v: 3, t: 2 },
		{ a: null, v: 4, t: 12 },
	];
	const lower = materialize(
		await run(
			"SELECT LOWER(a) AS k, GROUPING(LOWER(a)) AS g, COUNT(*) AS n FROM T GROUP BY ROLLUP(LOWER(a))",
			rows,
		),
	).map(JSON.parse);
	assert.deepEqual(lower, [
		{ k: "x", g: 0, n: 2 },
		{ k: null, g: 0, n: 1 },
		{ k: null, g: 1, n: 3 },
	]);
	const coalesce = materialize(
		await run(
			"SELECT COALESCE(a, '?') AS k, GROUPING(COALESCE(a, '?')) AS g, COUNT(*) AS n FROM T GROUP BY ROLLUP(COALESCE(a, '?'))",
			rows,
		),
	).map(JSON.parse);
	assert.deepEqual(coalesce, [
		{ k: "?", g: 0, n: 1 },
		{ k: "X", g: 0, n: 1 },
		{ k: "x", g: 0, n: 1 },
		{ k: null, g: 1, n: 3 },
	]);
	for (const expression of ["v+1+2", "(v+1)+2"]) {
		const result = materialize(
			await run(
				`SELECT ${expression} AS k, GROUPING(v+1) AS g, COUNT(*) AS n FROM T GROUP BY ROLLUP(v+1)`,
				rows,
			),
		).map(JSON.parse);
		assert.deepEqual(result, [
			{ k: 5, g: 0, n: 1 },
			{ k: 6, g: 0, n: 1 },
			{ k: 7, g: 0, n: 1 },
			{ k: null, g: 1, n: 3 },
		]);
	}
});

test("grouping expressions work in predicates, ordering, windows and subqueries", async () => {
	const rows = [
		{ a: "X", v: 2, t: 1 },
		{ a: "x", v: 3, t: 2 },
		{ a: null, v: 4, t: 12 },
	];
	const predicate = materialize(
		await run(
			"SELECT v>0 AS k, GROUPING(v>0) AS g, COUNT(*) AS n FROM T GROUP BY ROLLUP(v>0)",
			rows,
		),
	).map(JSON.parse);
	assert.deepEqual(predicate, [
		{ k: null, g: 1, n: 3 },
		{ k: true, g: 0, n: 3 },
	]);
	const ordered = await run(
		"SELECT LOWER(a) AS k, COUNT(*) AS n FROM T GROUP BY ROLLUP(LOWER(a)) HAVING LOWER(a) IS NULL ORDER BY GROUPING(LOWER(a)) DESC",
		rows,
	);
	assert.deepEqual(
		ordered.map(({ row }) => row),
		[
			{ k: null, n: 3 },
			{ k: null, n: 1 },
		],
	);
	const windows = materialize(
		await run(
			`SELECT window_start AS s, LOWER(a) AS k, GROUPING(LOWER(a)) AS g, COUNT(*) AS n
			 FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
			 GROUP BY window_start, window_end, ROLLUP(LOWER(a))`,
			rows,
		),
	).map(JSON.parse);
	assert.deepEqual(windows, [
		{ s: 0, k: "x", g: 0, n: 2 },
		{ s: 0, k: null, g: 1, n: 2 },
		{ s: 10, k: null, g: 0, n: 1 },
		{ s: 10, k: null, g: 1, n: 1 },
	]);
	assert.equal(
		materialize(
			await run(
				"SELECT a FROM T WHERE 1 IN (SELECT GROUPING(LOWER(a)) FROM T GROUP BY ROLLUP(LOWER(a)) ORDER BY GROUPING(LOWER(a)) DESC FETCH FIRST 1 ROW ONLY)",
				rows,
			),
		).length,
		3,
	);
});

test("grouped predicates can be nested or used as a boolean prefix", async () => {
	const rows = [
		{ a: 1, v: 2 },
		{ a: 0, v: -1 },
		{ a: 1, v: -2 },
	];
	for (const [projection, group] of [
		["NOT (v>0)", "v>0"],
		["(v>0) AND TRUE", "v>0"],
		["v>0 AND a>0 AND TRUE", "v>0 AND a>0"],
	]) {
		const result = materialize(
			await run(
				`SELECT ${projection} AS k, GROUPING(${group}) AS g, COUNT(*) AS n FROM T GROUP BY ROLLUP(${group})`,
				rows,
			),
		);
		const expected = [
			{ k: !projection.startsWith("NOT"), g: 0, n: 1 },
			{ k: projection.startsWith("NOT"), g: 0, n: 2 },
			{ k: null, g: 1, n: 3 },
		];
		assert.deepEqual(result, expected.map((row) => JSON.stringify(row)).sort());
	}
});

test("qualified and unqualified grouping references share a key", async () => {
	const rows = [{ a: "X" }, { a: "x" }];
	for (const sql of [
		"SELECT t.a, GROUPING(t.a) AS g, COUNT(*) AS n FROM T AS t GROUP BY ROLLUP(a)",
		"SELECT a, GROUPING(a) AS g, COUNT(*) AS n FROM T AS t GROUP BY ROLLUP(t.a)",
	]) {
		assert.deepEqual(
			materialize(await run(sql, rows)),
			[
				{ a: "X", g: 0, n: 1 },
				{ a: "x", g: 0, n: 1 },
				{ a: null, g: 1, n: 2 },
			]
				.map((row) => JSON.stringify(row))
				.sort(),
		);
	}
	for (const sql of [
		"SELECT t.a, COUNT(*) AS n FROM T AS t GROUP BY a",
		"SELECT a, COUNT(*) AS n FROM T AS t GROUP BY t.a",
	])
		assert.equal(materialize(await run(sql, rows)).length, 2);
	const expression = materialize(
		await run(
			"SELECT LOWER(t.a) AS k, GROUPING(LOWER(t.a)) AS g, COUNT(*) AS n FROM T AS t GROUP BY ROLLUP(LOWER(a)) HAVING LOWER(a) IS NULL ORDER BY GROUPING(LOWER(a)) DESC",
			rows,
		),
	);
	assert.deepEqual(expression, [JSON.stringify({ k: null, g: 1, n: 2 })]);
	const duplicate = materialize(
		await run(
			"SELECT a, GROUP_ID() AS id, COUNT(*) AS n FROM T AS t GROUP BY GROUPING SETS ((a),(t.a),())",
			rows,
		),
	);
	assert.equal(duplicate.length, 5);
	assert.equal(
		materialize(
			await run(
				"SELECT a FROM T WHERE 1 IN (SELECT GROUPING(t.a) FROM T AS t GROUP BY ROLLUP(a) ORDER BY GROUPING(a) DESC FETCH FIRST 1 ROW ONLY)",
				rows,
			),
		).length,
		2,
	);
	const numbers = [{ a: 1 }, { a: 3 }, { a: 2 }];
	for (const [sql, expected] of [
		[
			"SELECT a+1 AS k, COUNT(*) AS n FROM T AS t GROUP BY t.a ORDER BY t.a DESC",
			[4, 3, 2],
		],
		[
			"SELECT a AS k, COUNT(*) AS n FROM T AS t GROUP BY t.a ORDER BY a+1 DESC",
			[3, 2, 1],
		],
	]) {
		const changes = await run(sql, numbers);
		assert.deepEqual(
			changes.map(({ row }) => row.k),
			expected,
		);
	}
	const mixed = await run(
		"SELECT a AS k, COUNT(*) AS n FROM T AS t GROUP BY t.a, t.b ORDER BY k+b DESC",
		[
			{ a: 1, b: 0 },
			{ a: 3, b: 0 },
			{ a: 2, b: 5 },
		],
	);
	assert.deepEqual(
		mixed.map(({ row }) => row.k),
		[2, 3, 1],
	);
	const aggregateAlias = await run(
		"SELECT a AS k, COUNT(*) AS n FROM T AS t GROUP BY t.a ORDER BY n+1 DESC",
		[{ a: 1 }, { a: 2 }, { a: 2 }, { a: 3 }, { a: 3 }, { a: 3 }],
	);
	assert.deepEqual(
		aggregateAlias.map(({ row }) => row.k),
		[3, 2, 1],
	);
});

test("window grouping sets aggregate across keys within each window", async () => {
	const rows = materialize(
		await run(
			`SELECT window_start AS s, a, GROUPING(a) AS g, COUNT(*) AS n
		 FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		 GROUP BY window_start, window_end, ROLLUP(a)`,
			input,
		),
	).map(JSON.parse);
	assert.deepEqual(
		rows,
		[
			{ s: 0, a: "x", g: 0, n: 2 },
			{ s: 0, a: null, g: 1, n: 2 },
			{ s: 10, a: "y", g: 0, n: 1 },
			{ s: 10, a: null, g: 1, n: 1 },
		].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
	);
});

test("grouping state restores and checks its definition", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-grouping-"));
	try {
		const path = join(directory, "grouping.savepoint");
		function build(groupBy, rows) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView("T", env.fromCollection(rows).uid("source"), {
				columns: ["a", "b", "v"],
			});
			const table = tables.sqlQuery(
				`SELECT a, GROUPING(a) AS g, COUNT(*) AS n FROM T GROUP BY ${groupBy}`,
				{ aggregate: { uid: "grouping", parallelism: 2 } },
			);
			const sink = table.toChangelogStream().sinkTo(collectSink());
			return { env, sink };
		}
		const first = build("ROLLUP(a)", input);
		await first.env.execute("grouping");
		await first.env.createSavepoint(path, "grouping");
		const restored = build("ROLLUP(a)", [...input, { a: "z", v: 5 }]);
		restored.env.restoreFromSavepoint(path);
		const result = await restored.env.execute("grouping");
		assert.ok(
			restored.sink.valueFrom(result).some(({ value }) => value.row.n === 4),
		);
		const changed = build("GROUPING SETS ((a),(a),())", input);
		changed.env.restoreFromSavepoint(path);
		await assert.rejects(
			changed.env.execute("grouping"),
			/different definition/u,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("invalid grouping functions and oversized cubes fail during planning", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements(input[0]), {
		columns: ["a", "b", "v"],
	});
	for (const sql of [
		"SELECT GROUPING(v) FROM T GROUP BY a",
		"SELECT GROUP_ID() FROM T",
		"SELECT a FROM T WHERE GROUPING(a) = 0 GROUP BY a",
		"SELECT GROUP_ID(a) FROM T GROUP BY a",
		`SELECT COUNT(*) FROM T GROUP BY CUBE(${Array.from({ length: 13 }, (_, i) => `c${i}`).join(",")})`,
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});
