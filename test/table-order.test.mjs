import { tableOrderSpec } from "../dist/stream/table-order-options.js";
import assert from "node:assert/strict";
import test from "node:test";
import { sortTable } from "../dist/stream/table-order.js";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function materialize(changes) {
	const counts = new Map();
	for (const { kind, row } of changes) {
		const key = JSON.stringify(row);
		const count = counts.get(key) ?? 0;
		if (kind === "insert" || kind === "update-after")
			counts.set(key, count + 1);
		else {
			assert.ok(count > 0, `Missing row ${key}`);
			if (count === 1) counts.delete(key);
			else counts.set(key, count - 1);
		}
	}
	return [...counts].flatMap(([key, count]) =>
		Array(count).fill(JSON.parse(key)),
	);
}

test("global ordering resolves aliases, positions, hidden columns and null placement", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: "c", score: 3 },
			{ id: "a", score: null },
			{ id: "b", score: 5 },
			{ id: "d", score: 5 },
		),
		{ columns: ["id", "score"] },
	);
	const cases = [
		["SELECT id FROM T ORDER BY score, id", ["a", "c", "b", "d"]],
		["SELECT id FROM T ORDER BY score DESC, id", ["b", "d", "c", "a"]],
		[
			"SELECT * FROM T ORDER BY score DESC NULLS LAST, id",
			["b", "d", "c", "a"],
		],
		[
			"SELECT id AS name, score FROM T ORDER BY 2 ASC NULLS FIRST, 1 DESC",
			["a", "c", "d", "b"],
		],
		[
			"SELECT id FROM T ORDER BY score DESC NULLS LAST, id",
			["b", "d", "c", "a"],
		],
		["SELECT id AS name FROM T ORDER BY T.id DESC", ["d", "c", "b", "a"]],
		[
			"SELECT id FROM T ORDER BY score DESC NULLS LAST, id OFFSET 1 ROW",
			["d", "c", "a"],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables
			.sqlQuery(sql, { order: { uid: sql } })
			.toDataStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const ids = sinks[index]
			.valueFrom(result)
			.map(({ value }) => value.id ?? value.name);
		assert.deepEqual(ids, expected, sql);
	}
});

test("streaming limits maintain the selected rows through updates and duplicates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = { id: "a", score: 9 };
	const b = { id: "b", score: 7 };
	const c = { id: "c", score: 4 };
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: a },
				{ kind: "insert", row: a },
				{ kind: "insert", row: b },
				{ kind: "insert", row: c },
				{ kind: "delete", row: a },
				{ kind: "update-before", row: a },
				{ kind: "update-after", row: { id: "d", score: 6 } },
			),
		),
		{ columns: ["id", "score"] },
	);
	const cases = [
		[
			"SELECT id FROM T ORDER BY score DESC, id FETCH FIRST 2 ROWS ONLY",
			["b", "d"],
		],
		[
			"SELECT id FROM T ORDER BY score DESC, id OFFSET 1 ROW FETCH NEXT 1 ROW ONLY",
			["d"],
		],
		["SELECT id FROM T ORDER BY score DESC, id LIMIT 0", []],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const rows = materialize(
			sinks[index].valueFrom(result).map(({ value }) => value),
		);
		assert.deepEqual(rows.map(({ id }) => id).sort(), expected, sql);
	}
});

test("ordering composes with sets, derived relations, groups and source-less queries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 2 }, { id: 1 }, { id: 2 }),
		{ columns: ["id"] },
	);
	const cases = [
		["SELECT id FROM T UNION ALL SELECT 3 AS id ORDER BY 1 DESC", [3, 2, 2, 1]],
		["SELECT * FROM (SELECT id FROM T ORDER BY id DESC) d", [2, 2, 1]],
		["SELECT id, COUNT(*) AS n FROM T GROUP BY id ORDER BY id", [1, 2]],
		["SELECT COUNT(*) AS n FROM T GROUP BY id ORDER BY id", [1, 2]],
		["SELECT 2 AS n UNION ALL SELECT 1 ORDER BY n", [1, 2]],
		["SELECT 7 AS n ORDER BY n", [7]],
		["SELECT id FROM T OFFSET 1 ROW FETCH FIRST 1 ROW ONLY", [1]],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const rows = materialize(
			sinks[index].valueFrom(result).map(({ value }) => value),
		);
		assert.deepEqual(
			rows.map((row) => row.id ?? row.n),
			expected,
			sql,
		);
	}
});

test("ordering validates syntax, columns, operator options and scalar values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1 }), {
		columns: ["id"],
	});
	for (const sql of [
		"SELECT id FROM T ORDER BY 0",
		"SELECT id FROM T ORDER BY 2",
		"SELECT id FROM T ORDER BY missing",
		"SELECT * FROM T ORDER BY missing",
		"SELECT id FROM T ORDER BY id NULLS MIDDLE",
		"SELECT id FROM T ORDER BY id,",
		"SELECT DISTINCT id FROM T ORDER BY missing",
		"SELECT id FROM T ORDER BY id LIMIT 1 OFFSET 2 OFFSET 3",
		"SELECT id FROM T ORDER BY id FETCH NEXT 1 ROWS WITH TIES",
		"SELECT id FROM T ORDER BY id LIMIT 9007199254740992",
		"SELECT id FROM T ORDER BY id UNION SELECT id FROM T",
		"SELECT id FROM T UNION SELECT id FROM T ORDER BY missing",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
	assert.throws(
		() => tables.sqlQuery("SELECT id FROM T", { order: {} }),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables.sqlQuery("SELECT id FROM T ORDER BY id", {
				order: { parallelism: 2 },
			}),
		RangeError,
	);
	tables.createTemporaryView("Bad", env.fromElements({ id: {} }), {
		columns: ["id"],
	});
	tables
		.sqlQuery("SELECT id FROM Bad ORDER BY id")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(env.execute(), /Ranking requires/u);
});

test("LIMIT and OFFSET work in either order for queries and sets", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 4 }, { id: 1 }, { id: 3 }, { id: 2 }),
		{ columns: ["id"] },
	);
	const cases = [
		["SELECT id FROM T ORDER BY id LIMIT 2 OFFSET 1", [2, 3]],
		["SELECT id FROM T ORDER BY id OFFSET 1 ROW LIMIT 2", [2, 3]],
		["SELECT id FROM T ORDER BY id LIMIT 0 OFFSET 2", []],
		[
			"SELECT id FROM T UNION ALL SELECT 5 AS id ORDER BY id LIMIT 2 OFFSET 2",
			[3, 4],
		],
		[
			"SELECT id FROM (SELECT id FROM T ORDER BY id LIMIT 2 OFFSET 1) d",
			[2, 3],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const rows = materialize(
			sinks[index].valueFrom(result).map(({ value }) => value),
		);
		assert.deepEqual(
			rows.map(({ id }) => id).sort((a, b) => a - b),
			expected,
			sql,
		);
	}
	for (const suffix of [
		"LIMIT 1 OFFSET 9007199254740992",
		"LIMIT 9007199254740991 OFFSET 1",
		"OFFSET 0 LIMIT 1 OFFSET 0",
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT id FROM T ORDER BY id ${suffix}`),
			TableQueryError,
		);
});

test("global ordering restores buffered changes and checks its definition", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return snapshots.get(path);
		},
	};
	let ready;
	const started = new Promise((resolve) => {
		ready = resolve;
	});
	const source = () => {
		let restored = false;
		return {
			checkpointMode: "request",
			restoreState(state) {
				restored = state?.started === true;
			},
			snapshotState() {
				return { started: true };
			},
			openWithCheckpoints(context) {
				if (restored)
					return [
						{ kind: "record", value: { kind: "delete", row: { id: 2 } } },
						{ kind: "record", value: { kind: "insert", row: { id: 3 } } },
					];
				return (async function* () {
					yield { kind: "record", value: { kind: "insert", row: { id: 2 } } };
					yield { kind: "record", value: { kind: "insert", row: { id: 1 } } };
					ready();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	};
	const build = (order) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			tables.fromChangelogStream(env.fromSource(source()).uid("source")),
			{ columns: ["id"] },
		);
		const sink = tables
			.sqlQuery(`SELECT id FROM T ORDER BY id ${order}`, {
				order: { uid: "order" },
			})
			.toDataStream()
			.sinkTo(collectSink());
		return { env, sink };
	};
	const first = build("ASC");
	const running = first.env.submit("save ordering");
	await started;
	await running.triggerSavepoint("memory://ordering");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build("ASC");
	restored.env.restoreFromSavepoint("memory://ordering");
	const result = await restored.env.execute();
	assert.deepEqual(
		restored.sink.valueFrom(result).map(({ value }) => value.id),
		[1, 3],
	);
	const changed = build("DESC");
	changed.env.restoreFromSavepoint("memory://ordering");
	await assert.rejects(changed.env.execute(), /different definition/u);
});

test("ordering evaluates expressions and aggregates without exposing sort columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: "b", score: 2 },
			{ id: "a", score: 5 },
			{ id: "c", score: null },
		),
		{ columns: ["id", "score"] },
	);
	const cases = [
		["SELECT id FROM T ORDER BY score * -1, id", ["c", "a", "b"]],
		[
			"SELECT id AS name, score FROM T ORDER BY COALESCE(score, 0) DESC, name",
			["a", "b", "c"],
		],
		[
			"SELECT id FROM T ORDER BY T.score + 1 DESC NULLS LAST, id",
			["a", "b", "c"],
		],
		[
			"SELECT id AS name FROM T ORDER BY LENGTH(name) + score DESC NULLS LAST, name",
			["a", "b", "c"],
		],
		[
			"SELECT id FROM T GROUP BY id ORDER BY SUM(score) DESC NULLS LAST",
			["a", "b", "c"],
		],
		[
			"SELECT id, SUM(score) AS s FROM T GROUP BY id ORDER BY SUM(score) * -1, id",
			["c", "a", "b"],
		],
		["SELECT 2 AS n UNION ALL SELECT 1 ORDER BY n + 1 DESC", [2, 1]],
		[
			"SELECT DISTINCT score AS n FROM T ORDER BY COALESCE(n, 0) DESC",
			[5, 2, null],
		],
		["SELECT id FROM T ORDER BY COALESCE(score, 0) DESC LIMIT 2", ["a", "b"]],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const rows = materialize(
			sinks[index].valueFrom(result).map(({ value }) => value),
		);
		const actual = rows.map((row) => row.id ?? row.name ?? row.n ?? null);
		assert.deepEqual(
			sql.includes("LIMIT") ? actual.sort() : actual,
			expected,
			sql,
		);
		for (const row of rows)
			assert.ok(
				!Object.keys(row).some((name) => name.startsWith("__order_by_")),
			);
	}
	assert.throws(
		() => tables.sqlQuery("SELECT id FROM T ORDER BY SUM(score)"),
		TableQueryError,
	);
	assert.throws(
		() => tables.sqlQuery("SELECT DISTINCT id FROM T ORDER BY score + 1"),
		TableQueryError,
	);
});

test("global ordering rejects invalid retractions and parallelism", async () => {
	const env = new StreamExecutionEnvironment();
	const changes = env.fromElements({ kind: "delete", row: { id: 1 } });
	const keys = [{ column: "id", descending: false, nullsFirst: false }];
	assert.throws(
		() => sortTable(changes, keys, 0, false, { parallelism: 2 }),
		RangeError,
	);
	sortTable(changes, keys, 0, false).sinkTo(collectSink());
	await assert.rejects(
		env.execute(),
		/Append-only ordering received a retraction/u,
	);

	const updating = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(updating);
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			updating.fromElements({ kind: "delete", row: { id: 1 } }),
		),
		{ columns: ["id"] },
	);
	tables
		.sqlQuery("SELECT id FROM T ORDER BY id")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(updating.execute(), /missing sorted row/u);
});

test("ordering options use Flink defaults and respect explicit placement", () => {
	const { orderBy } = tableOrderSpec({
		by: [
			{ column: "a" },
			{ column: "b", direction: "desc" },
			{ column: "c", nulls: "last" },
			{ column: "d", direction: "desc", nulls: "first" },
		],
	});
	assert.deepEqual(
		orderBy.map((key) => key.nullsFirst),
		[true, false, false, true],
	);
});
