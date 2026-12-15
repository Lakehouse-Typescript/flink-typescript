import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

async function changes(env, table) {
	const sink = table.toChangelogStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("distinct"))
		.map(({ value }) => value);
}

test("distinct aggregates track duplicate values through retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = { k: "g", x: 2, y: "a" };
	const b = { k: "g", x: 5, y: "b" };
	const c = { k: "g", x: 9, y: "b" };
	const d = { k: "g", x: 7, y: null };
	const stream = env.fromCollection([
		...[a, a, b, c, d].map((row) => ({ kind: "insert", row })),
		...[a, c, a].map((row) => ({ kind: "delete", row })),
	]);
	tables.createTemporaryView("T", tables.fromChangelogStream(stream));
	const result = await changes(
		env,
		tables.sqlQuery(`
		SELECT k, COUNT(DISTINCT x) AS n, COUNT(DISTINCT x, y) AS pairs,
			SUM(DISTINCT x) AS total, AVG(DISTINCT x) AS mean,
			MIN(DISTINCT x) AS low, MAX(DISTINCT x) AS high, COUNT(ALL x) AS all_values
		FROM T GROUP BY k HAVING COUNT(DISTINCT x) > 0
	`),
	);
	assert.deepEqual(result.at(-1), {
		kind: "insert",
		row: {
			k: "g",
			n: 2,
			pairs: 1,
			total: 12,
			mean: 6,
			low: 5,
			high: 7,
			all_values: 2,
		},
	});
});

test("distinct SQL windows honor retractions and window columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = { t: 1, x: 2 };
	const b = { t: 2, x: 3 };
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromCollection([
				{ kind: "insert", row: a },
				{ kind: "insert", row: a },
				{ kind: "insert", row: b },
				{ kind: "delete", row: a },
			]),
		),
	);
	const table = tables.sqlQuery(`
		SELECT window_start AS s, COUNT(DISTINCT x) AS n, SUM(DISTINCT x) AS total,
			COUNT(DISTINCT x, window_end) AS pairs
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_start, window_end
	`);
	assert.deepEqual(await changes(env, table), [
		{ kind: "insert", row: { s: 0, n: 2, total: 5, pairs: 2 } },
	]);
});

test("distinct aggregate options and syntax are validated", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const table = tables.fromDataStream(env.fromElements({ x: 1, y: 2 }));
	tables.createTemporaryView("T", table, { columns: ["x", "y"] });
	for (const aggregate of [
		{ function: "count", distinct: true, as: "n" },
		{ function: "sum", distinct: true, columns: ["x", "y"], as: "n" },
		{ function: "count", distinct: true, columns: ["x"], as: "n" },
		{ function: "count", distinct: true, columns: ["x", ""], as: "n" },
		{
			function: "count",
			distinct: true,
			column: "x",
			columns: ["x", "y"],
			as: "n",
		},
		{ function: "count", distinct: "yes", column: "x", as: "n" },
	])
		assert.throws(
			() => table.aggregate({ groupBy: [], aggregates: [aggregate] }),
			TypeError,
		);
	for (const sql of [
		"SELECT COUNT(DISTINCT *) FROM T",
		"SELECT SUM(DISTINCT x, y) FROM T",
		"SELECT COUNT(DISTINCT missing) FROM T",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError);
});

test("distinct retractions reject missing values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { x: 1 } },
				{ kind: "delete", row: { x: 2 } },
			),
		),
	);
	tables
		.sqlQuery("SELECT COUNT(DISTINCT x) AS n FROM T")
		.toChangelogStream()
		.sinkTo(collectSink());
	await assert.rejects(
		env.execute("invalid distinct"),
		/missing distinct value/u,
	);
});

test("distinct groups restore their value counts after rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return snapshots.get(path);
		},
	};
	const a = { k: "a", x: 2 };
	const b = { k: "a", x: 5 };
	const first = [a, a, b].map((row) => ({ kind: "insert", row }));
	const later = [
		{ kind: "delete", row: a },
		{ kind: "delete", row: a },
	];
	const build = (rows, parallelism) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			tables.fromChangelogStream(env.fromCollection(rows).uid("events")),
		);
		const table = tables.sqlQuery(
			"SELECT k, COUNT(DISTINCT x) AS n, SUM(DISTINCT x) AS total FROM T GROUP BY k",
			{ aggregate: { uid: "distinct", parallelism } },
		);
		return { env, table };
	};
	const initial = build(first, 2);
	await changes(initial.env, initial.table);
	await initial.env.createSavepoint("memory://distinct", "distinct");
	const restored = build([...first, ...later], 3);
	restored.env.restoreFromSavepoint("memory://distinct");
	const output = await changes(restored.env, restored.table);
	assert.deepEqual(output.at(-1), {
		kind: "update-after",
		row: { k: "a", n: 1, total: 5 },
	});
});
