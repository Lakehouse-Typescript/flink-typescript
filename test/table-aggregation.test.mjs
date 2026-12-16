import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	FileSpillStateBackend,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

async function changes(environment, table) {
	const sink = table.toChangelogStream().sinkTo(collectSink());
	const result = await environment.execute("table changes");
	return sink.valueFrom(result).map(({ value }) => value);
}

test("SQL grouping emits inserts and updates for all aggregate functions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements(
			{ region: "a", amount: 10 },
			{ region: "b", amount: null },
			{ region: "a", amount: 20 },
			{ region: "a", amount: null },
		),
		{ columns: ["region", "amount"] },
	);
	const table = tables.sqlQuery(`SELECT region AS area, COUNT(*) AS n,
		COUNT(amount) AS present, SUM(amount) AS total, AVG(amount) AS mean,
		MIN(amount) AS low, MAX(amount) AS high FROM Orders GROUP BY region`);
	assert.throws(() => table.toDataStream(), /toChangelogStream/u);
	const rows = await changes(env, table);
	assert.deepEqual(rows, [
		{
			kind: "insert",
			row: {
				area: "a",
				n: 1,
				present: 1,
				total: 10,
				mean: 10,
				low: 10,
				high: 10,
			},
		},
		{
			kind: "insert",
			row: {
				area: "b",
				n: 1,
				present: 0,
				total: null,
				mean: null,
				low: null,
				high: null,
			},
		},
		{
			kind: "update-before",
			row: {
				area: "a",
				n: 1,
				present: 1,
				total: 10,
				mean: 10,
				low: 10,
				high: 10,
			},
		},
		{
			kind: "update-after",
			row: {
				area: "a",
				n: 2,
				present: 2,
				total: 30,
				mean: 15,
				low: 10,
				high: 20,
			},
		},
		{
			kind: "update-before",
			row: {
				area: "a",
				n: 2,
				present: 2,
				total: 30,
				mean: 15,
				low: 10,
				high: 20,
			},
		},
		{
			kind: "update-after",
			row: {
				area: "a",
				n: 3,
				present: 2,
				total: 30,
				mean: 15,
				low: 10,
				high: 20,
			},
		},
	]);
});

test("global aggregates initialize on empty input and stay present after retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("Empty", env.fromCollection([]));
	assert.deepEqual(
		await changes(
			env,
			tables.sqlQuery("SELECT COUNT(*) AS n, SUM(x) AS total FROM Empty"),
		),
		[{ kind: "insert", row: { n: 0, total: null } }],
	);

	const second = new StreamExecutionEnvironment();
	const input = TableEnvironment.create(second).fromChangelogStream(
		second.fromElements(
			{ kind: "insert", row: { x: 3n } },
			{ kind: "delete", row: { x: 3n } },
		),
	);
	assert.deepEqual(
		await changes(
			second,
			input.aggregate({
				groupBy: [],
				aggregates: [
					{ function: "count", as: "n" },
					{ function: "sum", column: "x", as: "total" },
				],
			}),
		),
		[
			{ kind: "insert", row: { n: 0, total: null } },
			{ kind: "update-before", row: { n: 0, total: null } },
			{ kind: "update-after", row: { n: 1, total: 3n } },
			{ kind: "update-before", row: { n: 1, total: 3n } },
			{ kind: "update-after", row: { n: 0, total: null } },
		],
	);
});

test("grouped changes retract duplicates, remove groups, and compose with filters", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const input = tables.fromChangelogStream(
		env.fromElements(
			{ kind: "insert", row: { k: "a", x: 2 } },
			{ kind: "insert", row: { k: "a", x: 2 } },
			{ kind: "insert", row: { k: "a", x: 5 } },
			{ kind: "delete", row: { k: "a", x: 2 } },
			{ kind: "update-before", row: { k: "a", x: 2 } },
			{ kind: "update-after", row: { k: "b", x: 7 } },
			{ kind: "delete", row: { k: "a", x: 5 } },
		),
	);
	const grouped = input.aggregate({
		groupBy: ["k"],
		aggregates: [
			{ function: "count", as: "n" },
			{ function: "min", column: "x", as: "low" },
			{ function: "max", column: "x", as: "high" },
		],
		parallelism: 2,
	});
	const rows = await changes(
		env,
		grouped
			.where((row) => row.n >= 2)
			.select((row) => ({ key: row.k, n: row.n })),
	);
	assert.deepEqual(rows, [
		{ kind: "insert", row: { key: "a", n: 2 } },
		{ kind: "delete", row: { key: "a", n: 2 } },
		{ kind: "insert", row: { key: "a", n: 3 } },
		{ kind: "delete", row: { key: "a", n: 3 } },
		{ kind: "insert", row: { key: "a", n: 2 } },
		{ kind: "delete", row: { key: "a", n: 2 } },
	]);
});

test("numeric groups and extrema use SQL numeric equality", async () => {
	const env = new StreamExecutionEnvironment();
	const table = TableEnvironment.create(env).fromChangelogStream(
		env.fromElements(
			{ kind: "insert", row: { k: 1n, x: 2n } },
			{ kind: "insert", row: { k: 1, x: 2 } },
			{ kind: "insert", row: { k: 1, x: 2.5 } },
			{ kind: "delete", row: { k: 1, x: 2 } },
			{ kind: "delete", row: { k: 1n, x: 2n } },
		),
	);
	const output = await changes(
		env,
		table.aggregate({
			groupBy: ["k"],
			aggregates: [
				{ function: "count", as: "n" },
				{ function: "min", column: "x", as: "low" },
				{ function: "max", column: "x", as: "high" },
			],
		}),
	);
	assert.deepEqual(output.at(-1), {
		kind: "update-after",
		row: { k: 1n, n: 1, low: 2.5, high: 2.5 },
	});
	assert.equal(output.filter(({ kind }) => kind === "insert").length, 1);
});

test("HAVING filters changing groups using hidden aggregates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ k: "a", x: 10 },
			{ k: "a", x: 50 },
			{ k: "a", x: -20 },
			{ k: "a", x: 30 },
			{ k: "b", x: null },
		),
		{ columns: ["k", "x"] },
	);
	const table = tables.sqlQuery(`SELECT k FROM T GROUP BY k
		HAVING SUM(x) > 50 AND COUNT(*) >= 2 AND SUM(x) IS NOT NULL`);
	assert.deepEqual(await changes(env, table), [
		{ kind: "insert", row: { k: "a" } },
		{ kind: "delete", row: { k: "a" } },
		{ kind: "insert", row: { k: "a" } },
	]);
});

test("HAVING supports global groups, grouping columns, and alias collisions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ __having_0: "a", x: 1 },
			{ __having_0: "a", x: 3 },
			{ __having_0: "b", x: null },
		),
	);
	const grouped = tables.sqlQuery(`SELECT __having_0, MAX(x) AS high FROM T
		GROUP BY __having_0 HAVING __having_0 = 'a' AND MIN(x) > 0`);
	const global = tables.sqlQuery(
		"SELECT COUNT(*) AS n FROM T HAVING COUNT(*) > 1",
	);
	const a = grouped.toChangelogStream().sinkTo(collectSink());
	const b = global.toChangelogStream().sinkTo(collectSink());
	const result = await env.execute("having groups");
	assert.deepEqual(
		a.valueFrom(result).map(({ value }) => value),
		[
			{ kind: "insert", row: { __having_0: "a", high: 1 } },
			{ kind: "delete", row: { __having_0: "a", high: 1 } },
			{ kind: "insert", row: { __having_0: "a", high: 3 } },
		],
	);
	assert.deepEqual(
		b.valueFrom(result).map(({ value }) => value),
		[
			{ kind: "insert", row: { n: 2 } },
			{ kind: "delete", row: { n: 2 } },
			{ kind: "insert", row: { n: 3 } },
		],
	);
});

test("HAVING validates grouped columns and aggregate arguments", () => {
	const tables = TableEnvironment.create(new StreamExecutionEnvironment());
	tables.createTemporaryView(
		"T",
		tables.executionEnvironment.fromElements({ k: "a", x: 1 }),
		{
			columns: ["k", "x"],
		},
	);
	for (const query of [
		"SELECT * FROM T HAVING COUNT(*) > 0",
		"SELECT k FROM T HAVING COUNT(*) > 0",
		"SELECT k FROM T GROUP BY k HAVING x > 0",
		"SELECT k FROM T GROUP BY k HAVING SUM(missing) > 0",
		"SELECT k FROM T GROUP BY k HAVING SUM(*) > 0",
		"SELECT k FROM T GROUP BY k HAVING UNKNOWN(x) > 0",
		"SELECT k FROM T GROUP BY k HAVING SUM(x > 0",
	])
		assert.throws(() => tables.sqlQuery(query), TableQueryError, query);
});

test("retractable aggregates match a reference across changing groups", async () => {
	let seed = 37;
	const random = (limit) => {
		seed = (seed * 48271) % 2147483647;
		return seed % limit;
	};
	const groups = new Map();
	const input = [];
	const expected = [];
	const snapshot = (k, values) => {
		const present = values.filter((value) => value !== null);
		const sum = present.reduce((total, value) => total + value, 0);
		return {
			k,
			n: values.length,
			present: present.length,
			total: present.length ? sum : null,
			mean: present.length ? sum / present.length : null,
			low: present.length ? Math.min(...present) : null,
			high: present.length ? Math.max(...present) : null,
		};
	};
	for (let index = 0; index < 500; index += 1) {
		const k = `group-${random(5)}`;
		const values = groups.get(k) ?? [];
		const before = values.length ? snapshot(k, values) : undefined;
		let x;
		let kind;
		if (values.length && random(3) === 0) {
			[x] = values.splice(random(values.length), 1);
			kind = "delete";
		} else {
			x = random(5) === 0 ? null : random(21) - 10;
			values.push(x);
			kind = "insert";
		}
		input.push({ kind, row: { k, x } });
		groups.set(k, values);
		if (before) {
			expected.push({
				kind: values.length ? "update-before" : "delete",
				row: before,
			});
		}
		if (values.length) {
			expected.push({
				kind: before ? "update-after" : "insert",
				row: snapshot(k, values),
			});
		}
	}
	const env = new StreamExecutionEnvironment();
	const table = TableEnvironment.create(env).fromChangelogStream(
		env.fromCollection(input),
	);
	const output = await changes(
		env,
		table.aggregate({
			groupBy: ["k"],
			aggregates: [
				{ function: "count", as: "n" },
				{ function: "count", column: "x", as: "present" },
				{ function: "sum", column: "x", as: "total" },
				{ function: "avg", column: "x", as: "mean" },
				{ function: "min", column: "x", as: "low" },
				{ function: "max", column: "x", as: "high" },
			],
		}),
	);
	assert.deepEqual(output, expected);
});

test("grouping without aggregates emits distinct keys and nested aggregates retract", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ k: "a", x: 1 }, { k: "a", x: 2 }, { k: "b", x: 4 }),
	);
	const distinct = tables.sqlQuery("SELECT k FROM T GROUP BY k");
	const grouped = tables.sqlQuery(
		"SELECT k, SUM(x) AS total FROM T WHERE x > 0 GROUP BY k",
	);
	const rolled = grouped.aggregate({
		groupBy: [],
		aggregates: [{ function: "sum", column: "total", as: "total" }],
	});
	const a = distinct.toChangelogStream().sinkTo(collectSink());
	const b = rolled.toChangelogStream().sinkTo(collectSink());
	const result = await env.execute("nested");
	assert.deepEqual(
		a.valueFrom(result).map(({ value }) => value),
		[
			{ kind: "insert", row: { k: "a" } },
			{ kind: "insert", row: { k: "b" } },
		],
	);
	const output = b.valueFrom(result).map(({ value }) => value);
	assert.deepEqual(output.at(-1), { kind: "update-after", row: { total: 7 } });
});

test("aggregate plans validate grouping, aliases, and schemas", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ k: "a", x: 1 }), {
		columns: ["k", "x"],
	});
	for (const query of [
		"SELECT k, COUNT(*) FROM T",
		"SELECT * FROM T GROUP BY k",
		"SELECT k FROM T GROUP BY k, k",
		"SELECT SUM(*) FROM T",
		"SELECT FOO(x) FROM T",
		"SELECT COUNT(x FROM T",
		"SELECT SUM(missing) FROM T",
		"SELECT k FROM T GROUP BY missing",
		"SELECT COUNT(*) AS n, SUM(x) AS n FROM T",
	])
		assert.throws(() => tables.sqlQuery(query), TableQueryError, query);
	const table = tables.from("T");
	for (const options of [
		{ groupBy: [], aggregates: [] },
		{ groupBy: ["k", "k"], aggregates: [] },
		{ groupBy: ["k"], aggregates: [{ function: "sum", as: "x" }] },
		{ groupBy: ["k"], aggregates: [{ function: "count", as: "k" }] },
	])
		assert.throws(() => table.aggregate(options), TypeError);
	assert.throws(
		() =>
			table.aggregate({
				groupBy: [],
				aggregates: [{ function: "count", as: "n" }],
				parallelism: 2,
			}),
		RangeError,
	);
	assert.throws(
		() => tables.sqlQuery("SELECT k FROM T", { aggregate: { uid: "totals" } }),
		TableQueryError,
	);
});

test("SQL aggregate savepoints survive graph edits and rescaling", async () => {
	const directory = await mkdtemp(join(tmpdir(), "table-aggregate-"));
	try {
		const path = join(directory, "totals.savepoint");
		const first = [
			{ k: "a", x: 2 },
			{ k: "b", x: 4 },
			{ k: "a", x: 5 },
		];
		const later = [
			{ k: "a", x: 1 },
			{ k: "b", x: 7 },
		];
		const build = (records, parallelism, edited, functionName = "SUM") => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			let source = env.fromCollection(records).uid("events");
			if (edited) source = source.mapSync((row) => row, "New projection");
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView("T", source);
			const table = tables.sqlQuery(
				`SELECT k, ${functionName}(x) AS total FROM T GROUP BY k`,
				{
					aggregate: { uid: "totals", parallelism },
				},
			);
			return { env, table };
		};
		const initial = build(first, 2, false);
		await changes(initial.env, initial.table);
		await initial.env.createSavepoint(path, "table changes");
		const restored = build([...first, ...later], 3, true);
		restored.env.restoreFromSavepoint(path);
		const output = await changes(restored.env, restored.table);
		assert.equal(output.length, 4);
		assert.deepEqual(
			output
				.filter(({ kind }) => kind === "update-after")
				.map(({ row }) => row)
				.sort((a, b) => a.k.localeCompare(b.k)),
			[
				{ k: "a", total: 8 },
				{ k: "b", total: 11 },
			],
		);
		const changed = build([...first, ...later], 2, false, "COUNT");
		changed.env.restoreFromSavepoint(path);
		changed.table.toChangelogStream().sinkTo(collectSink());
		await assert.rejects(
			changed.env.execute("changed definition"),
			/different definition/u,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("global aggregation resumes without emitting another initial row", async () => {
	const directory = await mkdtemp(join(tmpdir(), "global-aggregate-"));
	try {
		const path = join(directory, "global.savepoint");
		const build = (records) => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const source = env.fromCollection(records).uid("events");
			const table = TableEnvironment.create(env)
				.fromDataStream(source)
				.aggregate({
					groupBy: [],
					aggregates: [{ function: "count", as: "n" }],
					uid: "global-count",
				});
			return { env, table };
		};
		const initial = build([]);
		assert.deepEqual(await changes(initial.env, initial.table), [
			{ kind: "insert", row: { n: 0 } },
		]);
		await initial.env.createSavepoint(path, "table changes");
		const restored = build([{ x: 1 }]);
		restored.env.restoreFromSavepoint(path);
		assert.deepEqual(await changes(restored.env, restored.table), [
			{ kind: "update-before", row: { n: 0 } },
			{ kind: "update-after", row: { n: 1 } },
		]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("spilled extrema retain duplicates through rescaling and retractions", async () => {
	const directory = await mkdtemp(join(tmpdir(), "extrema-aggregate-"));
	try {
		const path = join(directory, "extrema.savepoint");
		const change = (kind, x) => ({ kind, row: { k: "a", x } });
		const first = [2, 2, 5, 9].map((x) => change("insert", x));
		const later = [2, 2, 9].map((x) => change("delete", x));
		const build = (records, parallelism) => {
			const env = new StreamExecutionEnvironment()
				.enableCheckpointing(1000)
				.setStateBackend(new FileSpillStateBackend({ directory }));
			const source = env.fromCollection(records).uid("events");
			const table = TableEnvironment.create(env)
				.fromChangelogStream(source)
				.aggregate({
					groupBy: ["k"],
					aggregates: [
						{ function: "min", column: "x", as: "low" },
						{ function: "max", column: "x", as: "high" },
					],
					parallelism,
					uid: "extrema",
				});
			return { env, table };
		};
		const initial = build(first, 2);
		await changes(initial.env, initial.table);
		await initial.env.createSavepoint(path, "table changes");
		const restored = build([...first, ...later], 3);
		restored.env.restoreFromSavepoint(path);
		const output = await changes(restored.env, restored.table);
		assert.deepEqual(
			output
				.filter(({ kind }) => kind === "update-after")
				.map(({ row }) => row),
			[
				{ k: "a", low: 2, high: 9 },
				{ k: "a", low: 5, high: 9 },
				{ k: "a", low: 5, high: 5 },
			],
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("aggregate input errors fail the job", async () => {
	for (const [fn, rows, message] of [
		["sum", [{ x: "bad" }], /finite numeric/u],
		["sum", [{ x: 1 }, { x: 2n }], /one numeric type/u],
		["min", [{ x: {} }], /ordered scalar/u],
		["max", [{ x: 1 }, { x: "x" }], /one scalar type/u],
	]) {
		const env = new StreamExecutionEnvironment();
		const table = TableEnvironment.create(env).fromDataStream(
			env.fromElements(...rows),
		);
		table
			.aggregate({
				groupBy: [],
				aggregates: [{ function: fn, column: "x", as: "v" }],
			})
			.toChangelogStream()
			.sinkTo(collectSink());
		await assert.rejects(env.execute("invalid aggregate"), message);
	}
	const env = new StreamExecutionEnvironment();
	const table = TableEnvironment.create(env).fromChangelogStream(
		env.fromElements({ kind: "delete", row: { k: "missing" } }),
	);
	table
		.aggregate({ groupBy: ["k"], aggregates: [{ function: "count", as: "n" }] })
		.toChangelogStream()
		.sinkTo(collectSink());
	await assert.rejects(env.execute("invalid retract"), /missing group/u);
});

test("date groups and extrema preserve values across duplicate retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const first = new Date("2024-01-01T00:00:00Z");
	const second = new Date("2024-01-02T00:00:00Z");
	const table = TableEnvironment.create(env).fromChangelogStream(
		env.fromElements(
			{ kind: "insert", row: { at: second } },
			{ kind: "insert", row: { at: first } },
			{ kind: "insert", row: { at: new Date(first) } },
			{ kind: "delete", row: { at: new Date(first) } },
			{ kind: "delete", row: { at: new Date(first) } },
		),
	);
	const grouped = table
		.aggregate({
			groupBy: ["at"],
			aggregates: [{ function: "count", as: "n" }],
		})
		.toChangelogStream()
		.sinkTo(collectSink());
	const extrema = table
		.aggregate({
			groupBy: [],
			aggregates: [
				{ function: "min", column: "at", as: "low" },
				{ function: "max", column: "at", as: "high" },
			],
		})
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(grouped.valueFrom(result).at(-1).value, {
		kind: "delete",
		row: { at: first, n: 1 },
	});
	assert.deepEqual(extrema.valueFrom(result).at(-1).value, {
		kind: "update-after",
		row: { low: second, high: second },
	});
});

test("aggregate state restores after a checkpoint and retry", {
	timeout: 30000,
}, async () => {
	const storage = new MemoryCheckpointStorage();
	const env = new StreamExecutionEnvironment()
		.enableCheckpointing({ intervalMs: 5, storage })
		.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	let failed = false;
	const source = env
		.fromElements(
			...Array.from({ length: 60 }, (_, x) => ({ k: "a", x: x + 1 })),
		)
		.map(async (row) => {
			await new Promise((resolve) => setTimeout(resolve, 2));
			if (row.x === 40 && !failed) {
				failed = true;
				throw new Error("retry");
			}
			return row;
		});
	const table = TableEnvironment.create(env)
		.fromDataStream(source)
		.aggregate({
			groupBy: ["k"],
			aggregates: [{ function: "sum", column: "x", as: "total" }],
		});
	const output = await changes(env, table);
	assert.ok(failed);
	assert.deepEqual(output.at(-1), {
		kind: "update-after",
		row: { k: "a", total: 1830 },
	});
});
