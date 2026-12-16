import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
	WatermarkStrategy,
} from "../dist/index.js";

function byId(sink, result) {
	return sink
		.valueFrom(result)
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id);
}

function watermarked(source) {
	return source.assignTimestampsAndWatermarks(
		(row) => row.t,
		WatermarkStrategy.forGenerator(() => ({
			onEvent(row, _timestamp, output) {
				output.emitWatermark(row.wm);
			},
			onPeriodicEmit() {},
		})),
	);
}

test("ordered aggregate frames handle partitions, peers, nulls and distinct values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 4, k: "a", t: 3, x: 30 },
			{ id: 1, k: "a", t: 1, x: 10 },
			{ id: 2, k: "a", t: 2, x: 20 },
			{ id: 3, k: "a", t: 2, x: 20 },
			{ id: 5, k: "a", t: 5, x: null },
			{ id: 6, k: "b", t: 1, x: 7 },
		),
		{ columns: ["id", "k", "t", "x"] },
	);
	const sink = tables
		.sqlQuery(
			`
    SELECT id,
      SUM(x) OVER (PARTITION BY k ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS r,
      COUNT(DISTINCT x) OVER w AS d,
      SUM(x) OVER w AS s, AVG(x) OVER w AS a,
      MIN(x) OVER w AS lo, MAX(x) OVER w AS hi,
      COUNT(*) OVER (PARTITION BY k ORDER BY t) + 1 AS n
    FROM T WINDOW w AS (PARTITION BY k ORDER BY t RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)
  `,
			{ over: { uid: "frames", parallelism: 2 } },
		)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(byId(sink, await env.execute()), [
		{ id: 1, r: 10, d: 1, s: 10, a: 10, lo: 10, hi: 10, n: 2 },
		{ id: 2, r: 30, d: 2, s: 50, a: 50 / 3, lo: 10, hi: 20, n: 4 },
		{ id: 3, r: 40, d: 2, s: 50, a: 50 / 3, lo: 10, hi: 20, n: 4 },
		{ id: 4, r: 50, d: 2, s: 70, a: 70 / 3, lo: 20, hi: 30, n: 5 },
		{ id: 5, r: 30, d: 0, s: null, a: null, lo: null, hi: null, n: 6 },
		{ id: 6, r: 7, d: 1, s: 7, a: 7, lo: 7, hi: 7, n: 2 },
	]);
});

test("bounded frames support descending, dates, null peers and expressions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, t: 1, d: new Date(1000), x: 1 },
			{ id: 2, t: 2, d: new Date(2000), x: 2 },
			{ id: 3, t: 4, d: new Date(4000), x: 3 },
			{ id: 4, t: null, d: null, x: 4 },
			{ id: 5, t: null, d: null, x: 5 },
		),
		{ columns: ["id", "t", "d", "x"] },
	);
	const sink = tables
		.sqlQuery(`
    SELECT *, SUM(x * 2) OVER (ORDER BY t DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS s,
      COUNT(*) OVER (ORDER BY d ASC NULLS FIRST RANGE CURRENT ROW) AS peers,
      SUM(x) OVER (ORDER BY d RANGE BETWEEN INTERVAL '1' SECOND PRECEDING AND CURRENT ROW) AS recent,
      CASE WHEN COUNT(*) OVER (ORDER BY t ROWS CURRENT ROW) > 0 THEN TRUE ELSE FALSE END AS ok
    FROM T
  `)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		byId(sink, await env.execute()).map(
			({ id, s, peers, recent, ok, ...rest }) => ({
				id,
				s,
				peers,
				recent,
				ok,
				extra: Object.keys(rest).sort(),
			}),
		),
		[
			{ id: 1, s: 6, peers: 1, recent: 1, ok: true, extra: ["d", "t", "x"] },
			{ id: 2, s: 4, peers: 1, recent: 3, ok: true, extra: ["d", "t", "x"] },
			{ id: 3, s: 6, peers: 1, recent: 3, ok: true, extra: ["d", "t", "x"] },
			{ id: 4, s: 18, peers: 2, recent: 9, ok: true, extra: ["d", "t", "x"] },
			{ id: 5, s: 18, peers: 2, recent: 9, ok: true, extra: ["d", "t", "x"] },
		],
	);
});

test("event time frames advance on watermarks and discard late rows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let release;
	let finished = false;
	const observed = new Promise((resolve) => {
		release = resolve;
	});
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { id: 4, t: 4, wm: 0, x: 4 };
			yield { id: 1, t: 1, wm: 0, x: 1 };
			yield { id: 2, t: 2, wm: 2, x: 2 };
			await Promise.race([
				observed,
				sleep(5000, undefined, { ref: false }).then(() => {
					throw new Error("OVER did not advance");
				}),
			]);
			yield { id: 99, t: 1, wm: 3, x: 99 };
			yield { id: 5, t: 5, wm: 5, x: 5 };
			yield { id: 9, t: 9, wm: 9, x: 9 };
			finished = true;
		})(),
	);
	tables.createTemporaryView("T", watermarked(source), {
		columns: ["id", "t", "wm", "x"],
		eventTimeColumn: "t",
	});
	const seen = [];
	tables
		.sqlQuery(`SELECT id,
    SUM(x) OVER (ORDER BY t RANGE BETWEEN INTERVAL '2' MILLISECOND PRECEDING AND CURRENT ROW) AS s,
    COUNT(*) OVER (ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n
    FROM T`)
		.toDataStream()
		.forEach((row) => {
			seen.push([row, finished]);
			release();
		});
	await env.execute();
	assert.deepEqual(
		seen.map(([row]) => row),
		[
			{ id: 1, s: 1, n: 1 },
			{ id: 2, s: 3, n: 2 },
			{ id: 4, s: 6, n: 2 },
			{ id: 5, s: 9, n: 2 },
			{ id: 9, s: 9, n: 2 },
		],
	);
	assert.equal(seen[0][1], false);
});

test("processing time frames emit while the source remains open", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let release;
	const observed = new Promise((resolve) => {
		release = resolve;
	});
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { id: 1, x: 2 };
			await Promise.race([
				observed,
				sleep(5000, undefined, { ref: false }).then(() => {
					throw new Error("Processing time did not advance");
				}),
			]);
			yield { id: 2, x: 3 };
		})(),
	);
	tables.createTemporaryView("T", source, {
		columns: ["id", "x"],
		processingTimeColumn: "pt",
	});
	const rows = [];
	tables
		.sqlQuery(
			"SELECT id, SUM(x) OVER (ORDER BY pt ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM T",
		)
		.toDataStream()
		.forEach((row) => {
			rows.push(row);
			release();
		});
	await env.execute();
	assert.deepEqual(rows, [
		{ id: 1, s: 2 },
		{ id: 2, s: 5 },
	]);
});

test("OVER restores pending rows and frame state across rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return structuredClone(snapshots.get(path));
		},
	};
	let ready;
	const started = new Promise((resolve) => {
		ready = resolve;
	});
	function source() {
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
						{ kind: "record", value: { id: 3, k: "a", t: 3, wm: 3, x: 3 } },
						{ kind: "record", value: { id: 6, k: "a", t: 6, wm: 6, x: 6 } },
					];
				return (async function* () {
					yield { kind: "record", value: { id: 1, k: "a", t: 1, wm: 1, x: 1 } };
					yield { kind: "record", value: { id: 5, k: "a", t: 5, wm: 2, x: 5 } };
					ready();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	}
	function build(parallelism, preceding = 2) {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			watermarked(env.fromSource(source()).uid("source")),
			{
				columns: ["id", "k", "t", "wm", "x"],
				eventTimeColumn: "t",
			},
		);
		const sink = tables
			.sqlQuery(
				`SELECT id, SUM(x) OVER (PARTITION BY k ORDER BY t RANGE BETWEEN ${preceding} PRECEDING AND CURRENT ROW) AS s FROM T`,
				{ over: { uid: "over", parallelism } },
			)
			.toDataStream()
			.sinkTo(collectSink());
		return { env, sink };
	}
	const first = build(1);
	const running = first.env.submit();
	await started;
	await running.triggerSavepoint("memory://over");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(2);
	restored.env.restoreFromSavepoint("memory://over");
	assert.deepEqual(byId(restored.sink, await restored.env.execute()), [
		{ id: 3, s: 4 },
		{ id: 5, s: 8 },
		{ id: 6, s: 11 },
	]);
	const changed = build(1, 3);
	changed.env.restoreFromSavepoint("memory://over");
	await assert.rejects(changed.env.execute(), /different definition/u);
});

test("ordered RANGE restores pending peers and history after rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return structuredClone(snapshots.get(path));
		},
	};
	let ready;
	const started = new Promise((resolve) => {
		ready = resolve;
	});
	function source() {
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
						{ kind: "record", value: { id: 3, k: "a", t: 2, x: 3 } },
						{ kind: "record", value: { id: 4, k: "a", t: 3, x: 4 } },
					];
				return (async function* () {
					yield { kind: "record", value: { id: 1, k: "a", t: 1, x: 1 } };
					yield { kind: "record", value: { id: 2, k: "a", t: 2, x: 2 } };
					ready();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	}
	function build(parallelism) {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView("T", env.fromSource(source()).uid("source"), {
			columns: ["id", "k", "t", "x"],
			orderedColumn: "t",
		});
		const sink = tables
			.sqlQuery(
				"SELECT id, SUM(x) OVER (PARTITION BY k ORDER BY t RANGE 1 PRECEDING) AS s FROM T",
				{ over: { uid: "over", parallelism } },
			)
			.toDataStream()
			.sinkTo(collectSink());
		return { env, sink };
	}
	const first = build(1);
	const running = first.env.submit();
	await started;
	await running.triggerSavepoint("memory://ordered-over");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(2);
	restored.env.restoreFromSavepoint("memory://ordered-over");
	assert.deepEqual(byId(restored.sink, await restored.env.execute()), [
		{ id: 2, s: 6 },
		{ id: 3, s: 6 },
		{ id: 4, s: 9 },
	]);
});

test("OVER validates syntax, input modes and frame values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1, t: 1, x: 1 }), {
		columns: ["id", "t", "x"],
	});
	tables.createTemporaryView("E", env.fromElements({ t: 1, x: 1 }), {
		columns: ["t", "x"],
		eventTimeColumn: "t",
	});
	for (const sql of [
		"SELECT SUM(x) OVER (PARTITION BY id) FROM T",
		"SELECT SUM(x) OVER (ORDER BY t ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW) FROM T",
		"SELECT SUM(x) OVER (ORDER BY t ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM T",
		"SELECT SUM(x) OVER (ORDER BY t ROWS 1.5 PRECEDING) FROM T",
		"SELECT SUM(x) OVER missing FROM T",
		"SELECT SUM(x) OVER w FROM T WINDOW w AS (ORDER BY t), w AS (ORDER BY t)",
		"SELECT SUM(x) OVER (ORDER BY absent) FROM T",
		"SELECT SUM(x) OVER (ORDER BY t), COUNT(*) FROM T",
		"SELECT SUM(x) OVER (ORDER BY t) FROM T GROUP BY t",
		"SELECT SUM(x) OVER (ORDER BY t DESC) FROM E",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
	assert.throws(
		() => tables.sqlQuery("SELECT id FROM T", { over: {} }),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables.sqlQuery("SELECT SUM(x) OVER (ORDER BY t) FROM T", {
				over: { parallelism: 2 },
			}),
		RangeError,
	);
	const updating = tables.fromChangelogStream(
		env.fromElements({ kind: "insert", row: { t: 1, x: 1 } }),
	);
	tables.createTemporaryView("U", updating, { columns: ["t", "x"] });
	assert.throws(
		() => tables.sqlQuery("SELECT SUM(x) OVER (ORDER BY t) FROM U"),
		/append-only/u,
	);
	const bad = new StreamExecutionEnvironment();
	const bt = TableEnvironment.create(bad);
	bt.createTemporaryView(
		"T",
		bad.fromElements({ t: 1, x: 2 }, { t: "bad", x: 3 }),
		{ columns: ["t", "x"], eventTimeColumn: "t" },
	);
	bt.sqlQuery("SELECT SUM(x) OVER (ORDER BY t) AS s FROM T")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(bad.execute(), /OVER time/u);
});

test("bounded RANGE preserves large integers and fractional boundaries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, t: 9007199254740992n },
			{ id: 2, t: 9007199254740993n },
			{ id: 3, t: 9007199254740994n },
		),
		{ columns: ["id", "t"] },
	);
	tables.createTemporaryView(
		"M",
		env.fromElements(
			{ id: 4, t: 1n },
			{ id: 5, t: 1.5 },
			{ id: 6, t: 2n },
			{ id: 7, t: 3n },
		),
		{ columns: ["id", "t"] },
	);
	const a = tables
		.sqlQuery(
			"SELECT id, COUNT(*) OVER (ORDER BY t RANGE 1 PRECEDING) AS n FROM T",
		)
		.toDataStream()
		.sinkTo(collectSink());
	const b = tables
		.sqlQuery(
			"SELECT id, COUNT(*) OVER (ORDER BY t RANGE 1.5 PRECEDING) AS n FROM M",
		)
		.toDataStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(byId(a, result), [
		{ id: 1, n: 1 },
		{ id: 2, n: 2 },
		{ id: 3, n: 2 },
	]);
	assert.deepEqual(byId(b, result), [
		{ id: 4, n: 1 },
		{ id: 5, n: 2 },
		{ id: 6, n: 3 },
		{ id: 7, n: 3 },
	]);
});

test("qualified star projections hide internal columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1, t: 1, x: 2 }), {
		columns: ["id", "t", "x"],
	});
	const sink = tables
		.sqlQuery(
			"SELECT *, SUM(t.x) OVER (ORDER BY t.t ROWS CURRENT ROW) AS s FROM T t",
		)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(byId(sink, await env.execute()), [
		{ id: 1, t: 1, x: 2, s: 2 },
	]);
});

test("processing-time RANGE expires idle frame values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let release;
	const observed = new Promise((resolve) => {
		release = resolve;
	});
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { id: 1, x: 2 };
			await Promise.race([
				observed,
				sleep(5000, undefined, { ref: false }).then(() => {
					throw new Error("No output");
				}),
			]);
			await sleep(25);
			yield { id: 2, x: 3 };
		})(),
	);
	tables.createTemporaryView("T", source, {
		columns: ["id", "x"],
		processingTimeColumn: "pt",
	});
	const rows = [];
	tables
		.sqlQuery(
			"SELECT id, SUM(x) OVER (ORDER BY pt RANGE BETWEEN INTERVAL '1' MILLISECOND PRECEDING AND CURRENT ROW) AS s FROM T",
		)
		.toDataStream()
		.forEach((row) => {
			rows.push(row);
			release();
		});
	await env.execute();
	assert.deepEqual(rows, [
		{ id: 1, s: 2 },
		{ id: 2, s: 3 },
	]);
});

test("OVER rejects incompatible ranges and conflicting input columns", async () => {
	for (const [row, frame, message] of [
		[
			{ t: new Date(1) },
			"RANGE 1 PRECEDING",
			/Date RANGE requires an interval/u,
		],
		[{ t: "x" }, "RANGE 1 PRECEDING", /numeric or time/u],
		[
			{ t: "x" },
			"RANGE INTERVAL '1' SECOND PRECEDING",
			/requires time values/u,
		],
		[
			{ t: 1, __sql_over_0: 9 },
			"ROWS CURRENT ROW",
			/conflicts with an input column/u,
		],
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView("T", env.fromElements(row), {
			columns: Object.keys(row),
		});
		tables
			.sqlQuery(`SELECT COUNT(*) OVER (ORDER BY t ${frame}) AS n FROM T`)
			.toDataStream()
			.sinkTo(collectSink());
		await assert.rejects(env.execute(), message);
	}
});

test("event-time OVER matches a seeded reference with late rows and peers", async () => {
	let seed = 7919;
	const random = (limit) => {
		seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
		return seed % limit;
	};
	const rows = Array.from({ length: 300 }, (_, id) => {
		const wm = Math.floor(id / 4) - 4;
		return {
			id,
			k: String(random(4)),
			t: wm + random(10) - 3,
			wm,
			x: random(5) === 0 ? null : random(8),
		};
	});
	let watermark = -Infinity;
	const accepted = [];
	for (const row of rows) {
		if (row.t > watermark) accepted.push(row);
		watermark = Math.max(watermark, row.wm);
	}
	const expected = [];
	for (const key of new Set(accepted.map(({ k }) => k))) {
		const partition = accepted
			.filter(({ k }) => k === key)
			.sort((a, b) => a.t - b.t);
		for (const [index, row] of partition.entries()) {
			const peers = partition.filter(({ t }) => t >= row.t - 3 && t <= row.t);
			const preceding = partition.slice(Math.max(0, index - 2), index + 1);
			const values = peers.map(({ x }) => x).filter((x) => x !== null);
			expected.push({
				id: row.id,
				n: preceding.length,
				d: new Set(values).size,
				lo: values.length ? Math.min(...values) : null,
				hi: values.length ? Math.max(...values) : null,
			});
		}
	}
	expected.sort((a, b) => a.id - b.id);
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", watermarked(env.fromCollection(rows)), {
		columns: ["id", "k", "t", "wm", "x"],
		eventTimeColumn: "t",
	});
	const sink = tables
		.sqlQuery(
			`
    SELECT id, COUNT(*) OVER (PARTITION BY k ORDER BY t ROWS 2 PRECEDING) AS n,
      COUNT(DISTINCT x) OVER w AS d, MIN(x) OVER w AS lo, MAX(x) OVER w AS hi
    FROM T WINDOW w AS (PARTITION BY k ORDER BY t RANGE 3 PRECEDING)
  `,
			{ over: { parallelism: 3 } },
		)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(byId(sink, await env.execute()), expected);
});

test("ordered aggregates preserve event time through derived views and support sorting by alias", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let release;
	const observed = new Promise((resolve) => {
		release = resolve;
	});
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { id: 1, t: 1, wm: 1, x: 2 };
			await Promise.race([
				observed,
				sleep(5000, undefined, { ref: false }).then(() => {
					throw new Error("Derived OVER did not advance");
				}),
			]);
			yield { id: 2, t: 2, wm: 2, x: 3 };
		})(),
	);
	tables.createTemporaryView("T", watermarked(source), {
		columns: ["id", "t", "wm", "x"],
		eventTimeColumn: "t",
	});
	const first = tables.sqlQuery(
		"SELECT id, t, SUM(x) OVER (ORDER BY t ROWS 1 PRECEDING) AS s FROM T",
	);
	tables.createTemporaryView("D", first, { columns: ["id", "t", "s"] });
	const seen = [];
	tables
		.sqlQuery(
			"SELECT id, SUM(s) OVER (ORDER BY t ROWS 1 PRECEDING) AS total FROM D",
		)
		.toDataStream()
		.forEach((row) => {
			seen.push(row);
			release();
		});
	await env.execute();
	assert.deepEqual(seen, [
		{ id: 1, total: 2 },
		{ id: 2, total: 7 },
	]);

	const bounded = new StreamExecutionEnvironment();
	const views = TableEnvironment.create(bounded);
	views.createTemporaryView(
		"T",
		bounded.fromElements({ id: 1, t: 1 }, { id: 2, t: 2 }),
		{ columns: ["id", "t"] },
	);
	const sorted = views
		.sqlQuery(
			"SELECT id, COUNT(*) OVER (ORDER BY t ROWS 1 PRECEDING) AS n FROM T ORDER BY n DESC",
		)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sorted.valueFrom(await bounded.execute()).map(({ value }) => value),
		[
			{ id: 2, n: 2 },
			{ id: 1, n: 1 },
		],
	);
	assert.throws(
		() =>
			views.sqlQuery("SELECT id FROM T ORDER BY COUNT(*) OVER (ORDER BY t)"),
		/Project OVER/u,
	);
});

test("declared ascending columns emit live ROWS and RANGE frames", async () => {
	for (const [frame, expected] of [
		[
			"ROWS 1 PRECEDING",
			[
				{ id: 1, n: 1 },
				{ id: 2, n: 2 },
				{ id: 3, n: 2 },
			],
		],
		[
			"RANGE 1 PRECEDING",
			[
				{ id: 1, n: 2 },
				{ id: 2, n: 2 },
				{ id: 3, n: 3 },
			],
		],
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		let release;
		const observed = new Promise((resolve) => {
			release = resolve;
		});
		const source = env.fromAsyncIterable(
			(async function* () {
				yield { id: 1, k: "a", t: 1 };
				yield { id: 2, k: "a", t: 1 };
				yield { id: 3, k: "a", t: 2 };
				await Promise.race([
					observed,
					sleep(5000, undefined, { ref: false }).then(() => {
						throw new Error("Ordered OVER did not advance");
					}),
				]);
			})(),
		);
		tables.createTemporaryView("T", source, {
			columns: ["id", "k", "t"],
			orderedColumn: "t",
		});
		const rows = [];
		tables
			.sqlQuery(
				`SELECT id, COUNT(*) OVER (PARTITION BY k ORDER BY t ${frame}) AS n FROM T`,
				{ over: { parallelism: 2 } },
			)
			.toDataStream()
			.forEach((row) => {
				rows.push(row);
				release();
			});
		await env.execute();
		assert.deepEqual(rows, expected);
	}
});

test("ascending declarations survive projections and validate their contract", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const source = env.fromElements({ id: 1, t: "a" }, { id: 2, t: "b" });
	assert.throws(
		() =>
			tables.createTemporaryView("Bad", source, {
				columns: ["id"],
				orderedColumn: "t",
			}),
		TypeError,
	);
	assert.throws(
		() =>
			tables.createTemporaryView("Bad", source, { orderedColumn: "bad name" }),
		TypeError,
	);
	tables.createTemporaryView("T", source, {
		columns: ["id", "t"],
		orderedColumn: "t",
	});
	const selected = tables
		.from("T")
		.where(() => true)
		.selectColumns("id", "t");
	tables.createTemporaryView("S", selected, { columns: ["id", "t"] });
	const projected = tables.sqlQuery("SELECT id, t AS pos FROM S");
	tables.createTemporaryView("D", projected, { columns: ["id", "pos"] });
	const sink = tables
		.sqlQuery(
			"SELECT id, COUNT(*) OVER (ORDER BY pos RANGE CURRENT ROW) AS n FROM D",
		)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(byId(sink, await env.execute()), [
		{ id: 1, n: 1 },
		{ id: 2, n: 1 },
	]);

	const invalid = new StreamExecutionEnvironment();
	const other = TableEnvironment.create(invalid);
	other.createTemporaryView("T", invalid.fromElements({ t: 2 }, { t: 1 }), {
		columns: ["t"],
		orderedColumn: "t",
	});
	other
		.sqlQuery("SELECT COUNT(*) OVER (ORDER BY t ROWS 1 PRECEDING) AS n FROM T")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(invalid.execute(), /Declared OVER order decreased/u);
});

test("aggregate ROWS and peer frames support multiple ordering columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, t: 1, x: 2 },
			{ id: 2, t: 1, x: 3 },
			{ id: 3, t: 1, x: 3 },
			{ id: 4, t: 2, x: 1 },
		),
		{ columns: ["id", "t", "x"] },
	);
	const sink = tables
		.sqlQuery(`
		SELECT id, SUM(id) OVER (ORDER BY t, x DESC ROWS 1 PRECEDING) AS r,
		COUNT(*) OVER (ORDER BY t, x DESC RANGE CURRENT ROW) AS peers,
		COUNT(*) OVER (ORDER BY t, x DESC) AS total
		FROM T
	`)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(byId(sink, await env.execute()), [
		{ id: 1, r: 4, peers: 1, total: 3 },
		{ id: 2, r: 2, peers: 2, total: 2 },
		{ id: 3, r: 5, peers: 2, total: 2 },
		{ id: 4, r: 5, peers: 1, total: 4 },
	]);
});
