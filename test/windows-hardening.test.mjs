import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	FileSpillStateBackend,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
	WatermarkStrategy,
} from "../dist/index.js";
import { DataStream } from "../dist/stream/data-stream.js";

function harness(build) {
	const registrations = [];
	const environment = {
		nextNodeId: 2,
		addTransform(_parentNodeId, name, transform, { parallelism = 1 } = {}) {
			registrations.push({ name, transform, parallelism });
			return this.nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
		markNodeKeyedStateful() {},
	};
	build(new DataStream(environment, 1));
	return registrations.at(-1);
}

function context(overrides = {}) {
	return {
		executionId: "windows-hardening",
		jobName: "windows-hardening",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		checkpointIntervalMs: 10,
		...overrides,
	};
}

async function* elements(values) {
	yield* values;
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

const records = (output) => output.filter((element) => !("kind" in element));

test("processing-time windows fail the job when upstream rejects during a busy reducer", async () => {
	let reducerStarted;
	const started = new Promise((resolve) => {
		reducerStarted = resolve;
	});
	const env = new StreamExecutionEnvironment();
	env
		.fromAsyncIterable(
			(async function* () {
				yield 1;
				yield 2;
				await started;
				throw new Error("source failed");
			})(),
		)
		.keyBy(() => "k")
		.windowTumblingProcessingTime(60_000)
		.reduce(async (left, right) => {
			reducerStarted();
			await sleep(50);
			return left + right;
		})
		.forEach(() => {});

	await assert.rejects(env.execute("pt-upstream-failure"), /source failed/u);
});

test("session windows merge sessions that touch at the gap boundary", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowSession(10)
			.process({
				process(_key, context, values, output) {
					output.collect({
						window: context.window(),
						values: [...values].map((value) => value.value),
					});
				},
			}),
	);
	const output = await collect(
		registration.transform(
			elements([
				{ value: { key: "a", value: 1 }, timestamp: 0 },
				{ value: { key: "a", value: 2 }, timestamp: 10 },
				{ value: { key: "a", value: 4 }, timestamp: 30 },
			]),
			context(),
		),
	);
	assert.deepEqual(
		records(output).map(({ value }) => value),
		[
			{ window: { start: 0, end: 20 }, values: [1, 2] },
			{ window: { start: 30, end: 40 }, values: [4] },
		],
	);
});

test("session reductions merge a late-arriving bridge that touches both sessions", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowSession(5)
			.reduce((left, right) => ({
				key: left.key,
				total: left.total + right.total,
			})),
	);
	const output = await collect(
		registration.transform(
			elements([
				{ value: { key: "a", total: 1 }, timestamp: 0 },
				{ value: { key: "a", total: 2 }, timestamp: 10 },
				{ value: { key: "a", total: 4 }, timestamp: 5 },
			]),
			context(),
		),
	);
	assert.deepEqual(records(output), [
		{ value: { key: "a", total: 7 }, timestamp: 14 },
	]);
});

test("a late update fires a session at once when the watermark is at the session's last timestamp", async () => {
	async function sessions(events) {
		const env = new StreamExecutionEnvironment();
		// A watermark at each event's timestamp, as in the lateness guide.
		const watermarks = WatermarkStrategy.forGenerator(() => ({
			onEvent(_event, timestamp, output) {
				output.emitWatermark(timestamp);
			},
			onPeriodicEmit() {},
		}));
		const fired = [];
		env
			.fromElements(...events)
			.assignTimestampsAndWatermarks((event) => event.at, watermarks)
			.keyBy((event) => event.key)
			.windowSession(10)
			.allowedLateness(100)
			.process({
				process(key, context, values, output) {
					const { start, end } = context.window();
					output.collect({
						key,
						window: [start, end],
						ids: [...values].map((value) => value.id),
						watermark: context.currentWatermark(),
					});
				},
			})
			.forEach((value) => {
				fired.push(value);
			});
		await env.execute("late-session-boundary");
		return fired;
	}

	// "b" moves the watermark to 9, the last timestamp of session [0, 10), so
	// it fires. A late record at 0 updates it without changing its bounds.
	assert.deepEqual(
		await sessions([
			{ key: "a", id: "a0", at: 0 },
			{ key: "b", id: "b9", at: 9 },
			{ key: "a", id: "late0", at: 0 },
		]),
		[
			{ key: "a", window: [0, 10], ids: ["a0"], watermark: 9 },
			{ key: "a", window: [0, 10], ids: ["a0", "late0"], watermark: 9 },
			{ key: "b", window: [9, 19], ids: ["b9"], watermark: Infinity },
		],
	);

	// At watermark 21 both sessions of "a" have fired. A late record at 5
	// bridges them into [0, 22), whose last timestamp is the watermark.
	assert.deepEqual(
		await sessions([
			{ key: "a", id: "a0", at: 0 },
			{ key: "a", id: "a12", at: 12 },
			{ key: "b", id: "b21", at: 21 },
			{ key: "a", id: "late5", at: 5 },
		]),
		[
			{ key: "a", window: [0, 10], ids: ["a0"], watermark: 12 },
			{ key: "a", window: [12, 22], ids: ["a12"], watermark: 21 },
			{
				key: "a",
				window: [0, 22],
				ids: ["a0", "late5", "a12"],
				watermark: 21,
			},
			{ key: "b", window: [21, 31], ids: ["b21"], watermark: Infinity },
		],
	);
});

for (const [name, build] of [
	[
		"process",
		(windowed, seen) =>
			windowed.process(() => ({
				process(key, context, values, output) {
					const state = context.globalState().getState(seen);
					state.update((state.value() ?? 0) + [...values].length);
					output.collect(`${key}:${state.value()}`);
				},
			})),
	],
	[
		"reduce with a process function",
		(windowed, seen) =>
			windowed.reduce(
				(left) => left,
				() => ({
					process(key, context, _values, output) {
						const state = context.globalState().getState(seen);
						state.update((state.value() ?? 0) + 1);
						output.collect(`${key}:${state.value()}`);
					},
				}),
			),
	],
	[
		"aggregate with a process function",
		(windowed, seen) =>
			windowed.aggregate(
				{
					createAccumulator: () => 0,
					add: (_value, count) => count + 1,
					getResult: (count) => count,
					merge: (left, right) => left + right,
				},
				() => ({
					process(key, context, _values, output) {
						const state = context.globalState().getState(seen);
						state.update((state.value() ?? 0) + 1);
						output.collect(`${key}:${state.value()}`);
					},
				}),
			),
	],
]) {
	test(`parallel ${name} windows restore spilled state for every subtask`, async () => {
		const keys = ["a", "b", "c", "d", "e", "f", "g", "h"];
		const seen = new ValueStateDescriptor("seen", 0);
		const savepoints = new Map();
		const createSource = () => {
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
					if (restored) {
						return keys.map((key, index) => ({
							kind: "record",
							value: { key },
							timestamp: 100 + index,
						}));
					}
					return (async function* () {
						for (const [index, key] of keys.entries()) {
							yield { kind: "record", value: { key }, timestamp: index };
						}
						yield { kind: "watermark", timestamp: 150 };
						await new Promise((resolve) => {
							context.signal.addEventListener("abort", resolve, { once: true });
						});
						context.signal.throwIfAborted();
					})();
				},
			};
		};
		const configure = (env, directory, outputs, onOutput = () => {}) => {
			env.setStateBackend(new FileSpillStateBackend({ directory }));
			env.setSavepointStorage({
				async save(path, snapshot) {
					savepoints.set(path, snapshot);
				},
				async load(path) {
					return savepoints.get(path);
				},
			});
			const windowed = env
				.fromSource(createSource(), "Spill Window Source")
				.uid("spill-window-source")
				.keyBy((record) => record.key)
				.setParallelism(2)
				.windowTumbling(100);
			build(windowed, seen).forEach((value) => {
				outputs.push(value);
				onOutput();
			});
		};
		const directory = await mkdtemp(join(tmpdir(), "flink-ts-window-spill-"));
		try {
			const firstOutputs = [];
			let firedAll;
			const fired = new Promise((resolve) => {
				firedAll = resolve;
			});
			const first = new StreamExecutionEnvironment().enableCheckpointing(20);
			configure(first, join(directory, "first"), firstOutputs, () => {
				if (firstOutputs.length === keys.length) firedAll();
			});
			const running = first.submit(`spill-window-${name}`);
			await fired;
			await running.triggerSavepoint("memory://spill-window");
			running.cancel(new Error("spill window savepoint captured"));
			await assert.rejects(running.completion, /savepoint captured/u);
			assert.deepEqual(
				firstOutputs.sort(),
				keys.map((key) => `${key}:1`),
			);

			const restoredOutputs = [];
			const restored = new StreamExecutionEnvironment().enableCheckpointing(20);
			restored.restoreFromSavepoint("memory://spill-window");
			configure(restored, join(directory, "restored"), restoredOutputs);
			await restored.execute(`spill-window-${name}`);
			assert.deepEqual(
				restoredOutputs.sort(),
				keys.map((key) => `${key}:2`),
			);
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}

const watermarks = (output) =>
	output
		.filter((element) => element.kind === "watermark")
		.map((element) => element.timestamp);

test("processing-time windows forward upstream watermarks instead of wall-clock ones", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowTumblingProcessingTime(5)
			.reduce((left, right) => ({
				key: left.key,
				total: left.total + right.total,
			})),
	);
	const output = await collect(
		registration.transform(
			(async function* () {
				yield { value: { key: "a", total: 1 }, timestamp: undefined };
				yield { kind: "watermark", timestamp: 5 };
				yield { kind: "watermark", timestamp: 3 };
				await sleep(40);
				yield { kind: "watermark", timestamp: 7 };
			})(),
			context(),
		),
	);
	assert.deepEqual(watermarks(output), [5, 7, Number.POSITIVE_INFINITY]);
	const resultIndex = output.findIndex((element) => !("kind" in element));
	assert.deepEqual(output[resultIndex].value, { key: "a", total: 1 });
	assert.equal(output[resultIndex - 1].timestamp, 5);
	assert.equal(output[resultIndex + 1].timestamp, 7);
});

test("processing-time windows hold the end-of-input watermark until pending windows fire", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowSessionProcessingTime(250)
			.reduce((left, right) => ({
				key: left.key,
				total: left.total + right.total,
			})),
	);
	const output = await collect(
		registration.transform(
			elements([
				{ value: { key: "a", total: 1 }, timestamp: undefined },
				{ value: { key: "a", total: 2 }, timestamp: undefined },
				{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
			]),
			context(),
		),
	);
	assert.deepEqual(
		output.map((element) => element.kind ?? "record"),
		["record", "watermark"],
	);
	assert.deepEqual(output[0].value, { key: "a", total: 3 });
	assert.deepEqual(watermarks(output), [Number.POSITIVE_INFINITY]);
});

test("processing-time window functions observe the upstream event-time watermark", async () => {
	const observed = [];
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowTumblingProcessingTime(5)
			.process({
				process(_key, context, values, output) {
					observed.push(context.currentWatermark());
					output.collect([...values].length);
				},
			}),
	);
	const output = await collect(
		registration.transform(
			elements([
				{ kind: "watermark", timestamp: 42 },
				{ value: { key: "a" }, timestamp: undefined },
			]),
			context(),
		),
	);
	assert.deepEqual(observed, [42]);
	assert.deepEqual(
		records(output).map(({ value }) => value),
		[1],
	);
	assert.deepEqual(watermarks(output), [42, Number.POSITIVE_INFINITY]);
});
