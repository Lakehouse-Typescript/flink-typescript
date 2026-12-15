import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
	WatermarkStrategy,
} from "../dist/index.js";

test("cumulative windows expose aligned bounds and isolated window state", async () => {
	const env = new StreamExecutionEnvironment();
	const count = new ValueStateDescriptor("count", 0);
	const cleared = [];
	const sink = env
		.fromElements(
			{ t: -9, v: 1 },
			{ t: 1, v: 2 },
			{ t: 5, v: 3 },
			{ t: 10, v: 4 },
		)
		.assignTimestampsSync((row) => row.t)
		.keyBySync(() => "key")
		.windowCumulating(12, 4, 2)
		.process({
			process(_key, context, values, output) {
				const state = context.windowState().getState(count);
				const rows = [...values];
				state.update(rows.length);
				output.collect({
					...context.window(),
					total: rows.reduce((sum, row) => sum + row.v, 0),
				});
			},
			clear(context) {
				const state = context.windowState().getState(count);
				cleared.push([context.window(), state.value()]);
				state.clear();
			},
		})
		.sinkTo(collectSink());
	const rows = sink.valueFrom(await env.execute("cumulative bounds"));
	assert.deepEqual(
		rows.map(({ value }) => value).sort((a, b) => a.end - b.end),
		[
			{ start: -10, end: -6, total: 1 },
			{ start: -10, end: -2, total: 1 },
			{ start: -10, end: 2, total: 3 },
			{ start: 2, end: 6, total: 3 },
			{ start: 2, end: 10, total: 3 },
			{ start: 2, end: 14, total: 7 },
		],
	);
	assert.equal(cleared.length, 6);
	assert.ok(cleared.every(([, value]) => value === 1 || value === 2));
});

test("cumulative windows support asynchronous reducers", async () => {
	const env = new StreamExecutionEnvironment();
	const sink = env
		.fromElements({ t: 1, v: 2 }, { t: 2, v: 3 }, { t: 6, v: 7 })
		.assignTimestampsSync((row) => row.t)
		.keyBySync(() => "key")
		.windowCumulating(12, 4)
		.reduce(async (left, right) => ({ t: left.t, v: left.v + right.v }))
		.sinkTo(collectSink());
	assert.deepEqual(
		sink
			.valueFrom(await env.execute("cumulative async"))
			.map(({ timestamp, value }) => [timestamp, value.v]),
		[
			[3, 5],
			[7, 12],
			[11, 12],
		],
	);
});

test("late cumulative records update live steps and skip closed steps", async () => {
	const env = new StreamExecutionEnvironment();
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(row, _timestamp, output) {
			output.emitWatermark(row.wm);
		},
		onPeriodicEmit() {},
	}));
	const sink = env
		.fromElements(
			{ t: 1, v: 2, wm: 0 },
			{ t: 6, v: 3, wm: 7 },
			{ t: 2, v: 5, wm: 30 },
			{ t: 2, v: 100, wm: 31 },
		)
		.assignTimestampsAndWatermarks((row) => row.t, strategy)
		.keyBySync(() => "key")
		.windowCumulating(12, 4)
		.allowedLateness(3)
		.process({
			process(_key, context, values, output) {
				output.collect({
					...context.window(),
					total: [...values].reduce((sum, row) => sum + row.v, 0),
				});
			},
		})
		.sinkTo(collectSink());
	assert.deepEqual(
		sink
			.valueFrom(await env.execute("late cumulative"))
			.map(({ value }) => value),
		[
			{ start: 0, end: 4, total: 2 },
			{ start: 0, end: 8, total: 5 },
			{ start: 0, end: 8, total: 10 },
			{ start: 0, end: 12, total: 10 },
		],
	);
});

test("open cumulative windows restore across parallelism changes", async () => {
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
	const first = [
		{ key: "a", t: 1, v: 2 },
		{ key: "b", t: 5, v: 3 },
	];
	const later = [
		{ key: "a", t: 7, v: 5 },
		{ key: "b", t: 9, v: 7 },
	];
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
				if (restored) return later.map((value) => ({ kind: "record", value }));
				return (async function* () {
					for (const value of first) yield { kind: "record", value };
					ready();
					await new Promise((resolve) => {
						context.signal.addEventListener("abort", resolve, { once: true });
					});
					context.signal.throwIfAborted();
				})();
			},
		};
	};
	const build = (parallelism, baseline = false) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const stream = baseline
			? env.fromCollection([...first, ...later])
			: env.fromSource(source()).uid("source");
		const sink = stream
			.assignTimestampsSync((row) => row.t)
			.keyBySync((row) => row.key)
			.setParallelism(parallelism)
			.windowCumulating(12, 4)
			.process(() => ({
				process(key, context, values, output) {
					output.collect({
						key,
						...context.window(),
						total: [...values].reduce((sum, row) => sum + row.v, 0),
					});
				},
			}))
			.uid("windows")
			.sinkTo(collectSink());
		return { env, sink };
	};
	const initial = build(2);
	const running = initial.env.submit("save cumulative");
	await started;
	await running.triggerSavepoint("memory://cumulative");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://cumulative");
	const baseline = build(1, true);
	const ordered = (rows) =>
		rows
			.map(({ value }) => value)
			.sort((a, b) => a.key.localeCompare(b.key) || a.end - b.end);
	assert.deepEqual(
		ordered(
			restored.sink.valueFrom(await restored.env.execute("restore cumulative")),
		),
		ordered(
			baseline.sink.valueFrom(
				await baseline.env.execute("baseline cumulative"),
			),
		),
	);
});

test("processing-time cumulative windows drain on completion", async () => {
	const env = new StreamExecutionEnvironment();
	const offset = Date.now();
	const sink = env
		.fromElements(1, 2)
		.keyBySync(() => "key")
		.windowCumulatingProcessingTime(80, 20, offset)
		.process({
			process(_key, context, values, output) {
				output.collect({
					...context.window(),
					total: [...values].reduce((sum, value) => sum + value, 0),
				});
			},
		})
		.sinkTo(collectSink());
	const rows = sink.valueFrom(await env.execute("cumulative processing"));
	assert.ok(rows.length > 0);
	for (const {
		value: { start, end, total },
	} of rows) {
		assert.equal((start - offset) % 80, 0);
		assert.equal((end - start) % 20, 0);
		assert.ok(end > start && end <= start + 80);
		assert.ok(total > 0 && total <= 3);
	}
});

test("cumulative windows validate their dimensions", () => {
	const keyed = new StreamExecutionEnvironment()
		.fromElements(1)
		.keyBySync(() => "key");
	for (const method of ["windowCumulating", "windowCumulatingProcessingTime"]) {
		for (const args of [
			[0, 1],
			[10, 0],
			[10, 3],
			[10, 20],
			[10, 5, 0.5],
		]) {
			assert.throws(() => keyed[method](...args), RangeError);
		}
	}
});
