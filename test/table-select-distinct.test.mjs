import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

async function collect(env, stream) {
	const sink = stream.sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("distinct rows"))
		.map(({ value }) => value);
}

test("SELECT DISTINCT normalizes nulls, numeric values, and column order", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromCollection([
			{ x: 1, y: null },
			{ x: 1n },
			{ y: null, x: 2 },
			{ x: 2, y: undefined },
			{},
			{ x: null },
		]),
	);
	const table = tables.sqlQuery("SELECT DISTINCT * FROM T", {
		distinct: { parallelism: 2 },
	});
	assert.equal(table.isUpdating, false);
	const rows = await collect(env, table.toDataStream());
	assert.equal(rows.length, 3);
	assert.deepEqual(
		new Set(rows.map(({ x }) => (x == null ? "null" : String(x)))),
		new Set(["1", "2", "null"]),
	);
});

test("distinct projections retain rows until their last retraction", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = { x: 1, source: "a" };
	const b = { x: 1, source: "b" };
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromCollection([
				{ kind: "insert", row: a },
				{ kind: "insert", row: b },
				{ kind: "delete", row: a },
				{ kind: "delete", row: b },
				{ kind: "update-after", row: { x: 2 } },
			]),
		),
	);
	const table = tables.sqlQuery("SELECT DISTINCT x AS value FROM T");
	assert.equal(table.isUpdating, true);
	assert.deepEqual(await collect(env, table.toChangelogStream()), [
		{ kind: "insert", row: { value: 1 } },
		{ kind: "delete", row: { value: 1 } },
		{ kind: "insert", row: { value: 2 } },
	]);
});

test("DISTINCT applies after grouping and window aggregation", async () => {
	for (const sql of [
		"SELECT DISTINCT k FROM T GROUP BY k, t",
		"SELECT DISTINCT SUM(v) AS total FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS) GROUP BY window_start, window_end",
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			env.fromElements({ k: "a", t: 1, v: 2 }, { k: "a", t: 6, v: 2 }),
		);
		const table = tables.sqlQuery(sql);
		const rows = table.isUpdating
			? await collect(env, table.toChangelogStream())
			: await collect(env, table.toDataStream());
		assert.equal(rows.length, 1, sql);
	}
});

test("distinct validates options and missing retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const table = tables.fromDataStream(env.fromElements({ x: 1 }));
	tables.createTemporaryView("T", table);
	assert.throws(() => table.distinct(null), TypeError);
	assert.throws(
		() => tables.sqlQuery("SELECT x FROM T", { distinct: {} }),
		TableQueryError,
	);
	const invalid = tables.fromChangelogStream(
		env.fromElements({ kind: "delete", row: { x: 2 } }),
	);
	invalid.distinct().toChangelogStream().sinkTo(collectSink());
	await assert.rejects(
		env.execute("missing distinct row"),
		/missing distinct row/u,
	);
});

test("distinct counts restore across rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return snapshots.get(path);
		},
	};
	const first = [
		{ kind: "insert", row: { x: 1 } },
		{ kind: "insert", row: { x: 1 } },
		{ kind: "insert", row: { x: 2 } },
	];
	const later = [
		{ kind: "delete", row: { x: 1 } },
		{ kind: "delete", row: { x: 1 } },
	];
	const build = (rows, parallelism) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			tables.fromChangelogStream(env.fromCollection(rows).uid("events")),
		);
		const table = tables.sqlQuery("SELECT DISTINCT x FROM T", {
			distinct: { uid: "unique", parallelism },
		});
		return { env, table };
	};
	const initial = build(first, 2);
	await collect(initial.env, initial.table.toChangelogStream());
	await initial.env.createSavepoint("memory://unique", "distinct rows");
	const restored = build([...first, ...later], 3);
	restored.env.restoreFromSavepoint("memory://unique");
	assert.deepEqual(
		await collect(restored.env, restored.table.toChangelogStream()),
		[{ kind: "delete", row: { x: 1 } }],
	);
});
