import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
	WatermarkStrategy,
} from "../dist/index.js";

async function collect(env, table) {
	const sink = table.toDataStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("window query"))
		.map(({ value }) => value);
}

const sortWindows = (rows) => rows.sort((a, b) => a.s - b.s || a.e - b.e);

test("tumble, hop, and cumulate SQL windows produce final aggregates", async () => {
	const rows = [1, 4, 9, 10, 14, 20].map((t, index) => ({
		t,
		v: [2, 3, 5, 7, 11, 13][index],
	}));
	const cases = [
		[
			"TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)",
			[
				{ s: 0, e: 10, total: 10 },
				{ s: 10, e: 20, total: 18 },
				{ s: 20, e: 30, total: 13 },
			],
		],
		[
			"HOP(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
			[
				{ s: -5, e: 5, total: 5 },
				{ s: 0, e: 10, total: 10 },
				{ s: 5, e: 15, total: 23 },
				{ s: 10, e: 20, total: 18 },
				{ s: 15, e: 25, total: 13 },
				{ s: 20, e: 30, total: 13 },
			],
		],
		[
			"CUMULATE(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '20' MILLISECONDS)",
			[
				{ s: 0, e: 5, total: 5 },
				{ s: 0, e: 10, total: 10 },
				{ s: 0, e: 15, total: 28 },
				{ s: 0, e: 20, total: 28 },
				{ s: 20, e: 25, total: 13 },
				{ s: 20, e: 30, total: 13 },
				{ s: 20, e: 35, total: 13 },
				{ s: 20, e: 40, total: 13 },
			],
		],
	];
	for (const [tvf, expected] of cases) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView("T", env.fromCollection(rows), {
			columns: ["t", "v"],
		});
		const table = tables.sqlQuery(
			`SELECT window_start AS s, window_end AS e, SUM(v) AS total
			FROM ${tvf} GROUP BY window_start, window_end`,
			{ aggregate: { uid: "windows", parallelism: 2 } },
		);
		assert.deepEqual(sortWindows(await collect(env, table)), expected, tvf);
	}
});

test("session SQL windows group after partitioning and apply WHERE and HAVING", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ p: "a", t: 0, v: 2 },
			{ p: "a", t: 4, v: 3 },
			{ p: "b", t: 0, v: 4 },
			{ p: "b", t: 4, v: 5 },
			{ p: "b", t: 12, v: 1 },
		),
		{ columns: ["p", "t", "v"] },
	);
	const table = tables.sqlQuery(
		`SELECT window_start AS s, window_end AS e, SUM(v) AS total
		FROM SESSION(TABLE T PARTITION BY p, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)
		WHERE v > 2 GROUP BY window_start, window_end HAVING SUM(v) > 5`,
		{ aggregate: { uid: "sessions", parallelism: 2 } },
	);
	assert.deepEqual(await collect(env, table), [{ s: 0, e: 9, total: 12 }]);
});

test("fixed SQL windows retract changes and honor source watermarks", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const events = [
		{ kind: "insert", row: { t: new Date(1), v: 2, wm: 0 } },
		{ kind: "insert", row: { t: new Date(2), v: 5, wm: 1 } },
		{ kind: "delete", row: { t: new Date(1), v: 2, wm: 2 } },
		{ kind: "insert", row: { t: new Date(12), v: 7, wm: 9 } },
		{ kind: "insert", row: { t: new Date(3), v: 100, wm: 20 } },
	];
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(event, _timestamp, output) {
			output.emitWatermark(event.row.wm);
		},
		onPeriodicEmit() {},
	}));
	const source = env
		.fromCollection(events)
		.assignTimestampsAndWatermarks((event) => event.row.wm, strategy);
	tables.createTemporaryView("T", tables.fromChangelogStream(source), {
		columns: ["t", "v", "wm"],
	});
	const table =
		tables.sqlQuery(`SELECT window_start AS s, window_end AS e, window_time AS wt,
		COUNT(*) AS n, MIN(v) AS low, MAX(v) AS high, AVG(v) AS mean
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_start, window_end, window_time`);
	assert.deepEqual(sortWindows(await collect(env, table)), [
		{ s: 0, e: 10, wt: 9, n: 1, low: 5, high: 5, mean: 5 },
		{ s: 10, e: 20, wt: 19, n: 1, low: 7, high: 7, mean: 7 },
	]);
});

test("window offsets align negative timestamps and validate queries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ t: -1, v: 1 }, { t: 2, v: 2 }),
		{ columns: ["t", "v"] },
	);
	const tvf =
		"TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS, INTERVAL '2' MILLISECONDS)";
	assert.deepEqual(
		sortWindows(
			await collect(
				env,
				tables.sqlQuery(`SELECT window_start AS s, window_end AS e,
		SUM(v) AS total FROM ${tvf} GROUP BY window_start, window_end`),
			),
		),
		[
			{ s: -8, e: 2, total: 1 },
			{ s: 2, e: 12, total: 2 },
		],
	);
	for (const query of [
		"SELECT COUNT(*) FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '0' SECONDS) GROUP BY window_start, window_end",
		"SELECT COUNT(*) FROM CUMULATE(TABLE T, DESCRIPTOR(t), INTERVAL '3' SECONDS, INTERVAL '10' SECONDS) GROUP BY window_start, window_end",
		"SELECT COUNT(*) FROM TUMBLE(TABLE T, DESCRIPTOR(missing), INTERVAL '1' SECOND) GROUP BY window_start, window_end",
		"SELECT COUNT(*) FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '1' MONTH) GROUP BY window_start, window_end",
	])
		assert.throws(() => tables.sqlQuery(query), TableQueryError, query);
});

test("open SQL windows restore and rescale from savepoints", async () => {
	const first = [
		{ p: "a", t: 1, v: 2 },
		{ p: "b", t: 2, v: 3 },
		{ p: "a", t: 4, v: 5 },
	];
	const later = [
		{ p: "a", t: 7, v: 11 },
		{ p: "b", t: 8, v: 13 },
	];
	const windows = [
		"TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)",
		"HOP(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
		"CUMULATE(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
		"SESSION(TABLE T PARTITION BY p, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)",
	];
	for (const [tvf, updating] of [
		...windows.map((window) => [window, false]),
		[windows[3], true],
	]) {
		const initialRows = updating
			? first.map((row) => ({ kind: "insert", row }))
			: first;
		const laterRows = updating
			? [
					{ kind: "delete", row: first[2] },
					...later.map((row) => ({ kind: "insert", row })),
				]
			: later;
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
					restored = state?.phase === 1;
				},
				snapshotState() {
					return { phase: 1 };
				},
				openWithCheckpoints(context) {
					if (restored)
						return laterRows.map((value) => ({ kind: "record", value }));
					return (async function* () {
						for (const value of initialRows) yield { kind: "record", value };
						ready();
						await new Promise((resolve) => {
							context.signal.addEventListener("abort", resolve, { once: true });
						});
						context.signal.throwIfAborted();
					})();
				},
			};
		};
		const build = (parallelism) => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			env.setSavepointStorage(storage);
			const tables = TableEnvironment.create(env);
			const stream = env.fromSource(source()).uid("events");
			tables.createTemporaryView(
				"T",
				updating ? tables.fromChangelogStream(stream) : stream,
			);
			const table = tables.sqlQuery(
				`SELECT p, window_start AS s, window_end AS e, SUM(v) AS total
				FROM ${tvf} GROUP BY p, window_start, window_end`,
				{ aggregate: { uid: "windows", parallelism } },
			);
			return { env, table };
		};
		const initial = build(2);
		initial.table.toDataStream().forEach(() => {
			assert.fail("Window fired early");
		});
		const running = initial.env.submit("open windows");
		await started;
		await running.triggerSavepoint("memory://windows");
		running.cancel(new Error("Window savepoint captured"));
		await assert.rejects(running.completion, /Window savepoint captured/u);

		const restored = build(3);
		restored.env.restoreFromSavepoint("memory://windows");
		const actual = await collect(restored.env, restored.table);
		const baseline = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(baseline);
		const baselineStream = baseline.fromCollection([
			...initialRows,
			...laterRows,
		]);
		tables.createTemporaryView(
			"T",
			updating ? tables.fromChangelogStream(baselineStream) : baselineStream,
		);
		const expected = await collect(
			baseline,
			tables.sqlQuery(`SELECT p, window_start AS s, window_end AS e, SUM(v) AS total
			FROM ${tvf} GROUP BY p, window_start, window_end`),
		);
		const ordered = (rows) =>
			rows.sort((a, b) => a.p.localeCompare(b.p) || a.e - b.e);
		assert.deepEqual(ordered(actual), ordered(expected), tvf);
	}
});

test("session retractions split windows and retain duplicate rows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = { p: "a", t: 0, v: 2 };
	const bridge = { p: "a", t: 4, v: 3 };
	const b = { p: "a", t: 8, v: 5 };
	const other = { p: "b", t: 4, v: 7 };
	const changes = [
		{ kind: "insert", row: a },
		{ kind: "insert", row: bridge },
		{ kind: "insert", row: b },
		{ kind: "insert", row: b },
		{ kind: "insert", row: other },
		{ kind: "update-before", row: bridge },
		{ kind: "delete", row: b },
		{ kind: "update-after", row: { p: "a", t: 9, v: 11 } },
	];
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(env.fromCollection(changes)),
	);
	const table = tables.sqlQuery(
		`SELECT p, window_start AS s, window_end AS e, SUM(v) AS total
		FROM SESSION(TABLE T PARTITION BY p, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)
		GROUP BY p, window_start, window_end`,
		{ aggregate: { uid: "updating-sessions", parallelism: 2 } },
	);
	const result = (await collect(env, table)).sort(
		(left, right) => left.p.localeCompare(right.p) || left.s - right.s,
	);
	assert.deepEqual(result, [
		{ p: "a", s: 0, e: 5, total: 2 },
		{ p: "a", s: 8, e: 14, total: 16 },
		{ p: "b", s: 4, e: 9, total: 7 },
	]);
});

test("session retractions reject missing rows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements({ kind: "delete", row: { t: 1 } }),
		),
	);
	const table = tables.sqlQuery(
		`SELECT window_start, window_end, COUNT(*) AS n
		FROM SESSION(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)
		GROUP BY window_start, window_end`,
	);
	table.toDataStream().sinkTo(collectSink());
	await assert.rejects(
		env.execute("missing session row"),
		/missing session row/u,
	);
});

test("session timers close split windows and discard late changes", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = { t: 0, v: 2 };
	const bridge = { t: 4, v: 3 };
	const future = { t: 20, v: 7 };
	const events = [
		{ kind: "insert", row: a, wm: -1 },
		{ kind: "insert", row: bridge, wm: -1 },
		{ kind: "insert", row: future, wm: 6 },
		{ kind: "delete", row: bridge, wm: 6 },
		{ kind: "insert", row: a, wm: 6 },
		{ kind: "delete", row: a, wm: 6 },
		{ kind: "delete", row: future, wm: 6 },
	];
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(event, _timestamp, output) {
			output.emitWatermark(event.wm);
		},
		onPeriodicEmit() {},
	}));
	const stream = env
		.fromCollection(events)
		.assignTimestampsAndWatermarks((event) => event.wm, strategy)
		.mapSync(({ kind, row }) => ({ kind, row }));
	tables.createTemporaryView("T", tables.fromChangelogStream(stream));
	const table =
		tables.sqlQuery(`SELECT window_start AS s, window_end AS e, SUM(v) AS total
		FROM SESSION(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)
		GROUP BY window_start, window_end`);
	assert.deepEqual(await collect(env, table), [{ s: 0, e: 5, total: 2 }]);
});

test("a retraction closes every split session already behind the watermark", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const rows = [0, 4, 8, 12, 16].map((t) => ({ t, v: 1 }));
	const events = [
		...rows.map((row) => ({ kind: "insert", row, wm: -1 })),
		{ kind: "delete", row: rows[1], wm: 14 },
		{ kind: "delete", row: rows[3], wm: 14 },
		{ kind: "delete", row: rows[0], wm: 14 },
		{ kind: "delete", row: rows[2], wm: 14 },
		{ kind: "delete", row: rows[4], wm: 14 },
	];
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(event, _timestamp, output) {
			output.emitWatermark(event.wm);
		},
		onPeriodicEmit() {},
	}));
	const stream = env
		.fromCollection(events)
		.assignTimestampsAndWatermarks((event) => event.wm, strategy)
		.mapSync(({ kind, row }) => ({ kind, row }));
	tables.createTemporaryView("T", tables.fromChangelogStream(stream));
	const table =
		tables.sqlQuery(`SELECT window_start AS s, window_end AS e, SUM(v) AS total
		FROM SESSION(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)
		GROUP BY window_start, window_end`);
	assert.deepEqual(sortWindows(await collect(env, table)), [
		{ s: 0, e: 5, total: 1 },
		{ s: 8, e: 13, total: 1 },
	]);
});

test("named window arguments match positional arguments", async () => {
	const cases = [
		[
			"TUMBLE",
			"SIZE => INTERVAL '10' MILLISECONDS, OFFSET => INTERVAL '2' MILLISECONDS",
		],
		[
			"HOP",
			"SLIDE => INTERVAL '5' MILLISECONDS, SIZE => INTERVAL '10' MILLISECONDS",
		],
		[
			"CUMULATE",
			"STEP => INTERVAL '5' MILLISECONDS, SIZE => INTERVAL '10' MILLISECONDS",
		],
		["SESSION", "GAP => INTERVAL '5' MILLISECONDS"],
	];
	for (const [kind, args] of cases) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			env.fromElements({ p: "a", t: 1 }, { p: "a", t: 4 }),
		);
		const data = kind === "SESSION" ? "TABLE T PARTITION BY (p)" : "TABLE T";
		const table = tables.sqlQuery(
			`SELECT window_start AS s, window_end AS e, COUNT(*) AS n
			FROM ${kind}(DATA => ${data}, ${args}, TIMECOL => DESCRIPTOR(t))
			GROUP BY window_start, window_end`,
		);
		assert.ok((await collect(env, table)).length > 0, kind);
	}
	const tables = TableEnvironment.create(new StreamExecutionEnvironment());
	for (const args of [
		"DATA => TABLE T, TIMECOL => DESCRIPTOR(t)",
		"DATA => TABLE T, SIZE => INTERVAL '1' SECOND, SIZE => INTERVAL '2' SECOND",
		"DATA => TABLE T, UNKNOWN => INTERVAL '1' SECOND",
		"DATA => TABLE T, SIZE => INTERVAL '1' SECOND, DESCRIPTOR(t)",
	]) {
		assert.throws(
			() =>
				tables.sqlQuery(
					`SELECT COUNT(*) FROM TUMBLE(${args}) GROUP BY window_start, window_end`,
				),
			TableQueryError,
		);
	}
});

test("incremental fixed windows match buffered aggregation", async () => {
	const rows = Array.from({ length: 200 }, (_, index) => ({
		p: ["a", "b", "c"][index % 3],
		t: ((index * 17) % 83) - 40,
		v: index % 7 === 0 ? null : (index % 19) - 9,
	}));
	for (const tvf of [
		"TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS, INTERVAL '2' MILLISECONDS)",
		"HOP(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
		"CUMULATE(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '20' MILLISECONDS)",
	]) {
		const run = async (filter) => {
			const env = new StreamExecutionEnvironment();
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView("T", env.fromCollection(rows));
			const table =
				tables.sqlQuery(`SELECT p, window_start AS s, window_end AS e,
				COUNT(*) AS n, COUNT(v) AS present, SUM(v) AS total, AVG(v) AS mean,
				MIN(v) AS low, MAX(v) AS high FROM ${tvf} ${filter}
				GROUP BY p, window_start, window_end HAVING COUNT(*) > 1`);
			return (await collect(env, table)).sort(
				(a, b) => a.p.localeCompare(b.p) || a.s - b.s || a.e - b.e,
			);
		};
		assert.deepEqual(await run(""), await run("WHERE TRUE"), tvf);
	}
});
