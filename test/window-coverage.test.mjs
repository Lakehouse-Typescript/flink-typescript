import assert from "node:assert/strict";
import test from "node:test";
import { DataStream } from "../dist/stream/data-stream.js";
import { ValueStateDescriptor } from "../dist/stream/managed-state.js";
import { OutputTag } from "../dist/stream/types.js";

function harness(build) {
	const registrations = [];
	const environment = {
		nextNodeId: 2,
		addTransform(
			parentNodeId,
			name,
			transform,
			{
				parallelism = 1,
				parallelizable = false,
				rescaleState,
				inputPartitioner,
			} = {},
		) {
			registrations.push({
				parentNodeId,
				name,
				transform: (input, ...args) =>
					transform(asAsyncIterable(input), ...args),
				parallelism,
				parallelizable,
				rescaleState,
				inputPartitioner,
			});
			return this.nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
		markNodeKeyedStateful() {},
	};
	const input = new DataStream(environment, 1);
	const output = build(input);
	return { input, output, registration: registrations.at(-1) };
}

function asAsyncIterable(input) {
	if (typeof input?.[Symbol.asyncIterator] === "function") return input;
	return (async function* () {
		yield* input;
	})();
}

function context(overrides = {}) {
	return {
		executionId: "window-coverage-test",
		jobName: "window-coverage-test",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		checkpointIntervalMs: 10,
		...overrides,
	};
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

test("count windows checkpoint, restore, rescale, and emit sliding reductions", async () => {
	const windowed = harness((stream) =>
		stream
			.keyBy((value) => value % 2)
			.countWindow(3, 1)
			.reduce((left, right) => left + right),
	);
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const first = await collect(
		windowed.registration.transform(
			[{ value: 2, timestamp: 1 }, { value: 4, timestamp: 2 }, barrier],
			context(),
		),
	);
	assert.deepEqual(
		first.filter((element) => !("kind" in element)),
		[
			{ value: 2, timestamp: 1 },
			{ value: 6, timestamp: 2 },
		],
	);

	const checkpoint = first.find((element) => element.kind === "checkpoint");
	const saved = checkpoint.states.get("operator:2");
	assert.equal(saved.size, 1);
	assert.deepEqual([...saved.values()][0], {
		key: 0,
		count: 2n,
		nextWindowEnd: 3n,
		values: [2, 4],
	});
	const rescaled = windowed.registration.rescaleState({
		states: new Map([[undefined, saved]]),
		oldParallelism: 1,
		newParallelism: 2,
	});
	assert.deepEqual([...rescaled.keys()], [0, 1]);
	assert.equal(
		[...rescaled.values()].reduce((count, state) => count + state.size, 0),
		1,
	);
	assert.throws(
		() =>
			windowed.registration.rescaleState({
				states: new Map(),
				oldParallelism: 1,
				newParallelism: 2,
			}),
		/every saved subtask/u,
	);

	const restored = await collect(
		windowed.registration.transform(
			[
				{ value: 6, timestamp: 3 },
				{ value: 8, timestamp: 4 },
			],
			context({ restoredState: new Map([["operator:2", saved]]) }),
		),
	);
	assert.deepEqual(
		restored.filter((element) => !("kind" in element)),
		[
			{ value: 12, timestamp: 3 },
			{ value: 18, timestamp: 4 },
		],
	);
	assert.throws(
		() => windowed.input.keyBy((value) => value).countWindow(0),
		/positive safe integer/u,
	);
	assert.throws(
		() => windowed.input.keyBy((value) => value).countWindow(2, 0),
		/slide must be a positive safe integer/u,
	);
});

test("count-window aggregates emit at each completed window", async () => {
	const aggregate = {
		createAccumulator: () => 0,
		add: (value, accumulator) => value + accumulator,
		getResult: (accumulator) => `sum:${accumulator}`,
		merge: (previous, current) => previous + current,
	};
	const windowed = harness((stream) =>
		stream
			.keyBy((_value) => "all")
			.countWindow(2, 2)
			.aggregate(aggregate),
	);
	const output = await collect(
		windowed.registration.transform(
			[
				{ value: 1, timestamp: 1 },
				{ value: 2, timestamp: 2 },
				{ value: 3, timestamp: 3 },
				{ value: 4, timestamp: 4 },
			],
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[
			{ value: "sum:3", timestamp: 2 },
			{ value: "sum:7", timestamp: 4 },
		],
	);
});

test("global event-time windows run with a single operator and no key selector", async () => {
	const windowed = harness((stream) =>
		stream.windowTumbling(10).reduce((left, right) => left + right),
	);
	const output = await collect(
		windowed.registration.transform(
			[
				{ value: 2, timestamp: 1 },
				{ kind: "watermark", timestamp: 9 },
			],
			context(),
		),
	);
	assert.ok(output.some((element) => element.value === 2));
});

test("global windows keep aggregate state across checkpoints without firing", async () => {
	const aggregate = {
		createAccumulator: () => 0,
		add: (value, accumulator) => value + accumulator,
		merge: (left, right) => left + right,
		getResult: (accumulator) => accumulator,
	};
	const windowed = harness((stream) =>
		stream.windowGlobal().aggregate(aggregate),
	);
	const first = await collect(
		windowed.registration.transform(
			[
				{ value: 2, timestamp: undefined },
				{ kind: "side-output", tagId: "late", value: "kept", timestamp: 0 },
				{ kind: "watermark", timestamp: 7 },
				{ kind: "watermark-status", status: "idle" },
				{ kind: "checkpoint", checkpointId: 1n, states: new Map() },
			],
			context(),
		),
	);

	const saved = first
		.find((element) => element.kind === "checkpoint")
		.states.get("operator:2");
	const initialAccumulator = [...saved.windows.values()][0].windows.get(
		Number.MIN_SAFE_INTEGER,
	);
	assert.equal(initialAccumulator.value, 2);
	assert.equal(saved.currentWatermark, 7);
	assert.deepEqual(
		first.filter((element) => element.kind === "side-output"),
		[{ kind: "side-output", tagId: "late", value: "kept", timestamp: 0 }],
	);
	assert.deepEqual(
		first.filter((element) => !("kind" in element)),
		[],
	);

	const restored = await collect(
		windowed.registration.transform(
			[
				{ value: 3, timestamp: undefined },
				{ kind: "checkpoint", checkpointId: 2n, states: new Map() },
			],
			context({ restoredState: new Map([["operator:2", saved]]) }),
		),
	);
	const restoredState = restored
		.find((element) => element.kind === "checkpoint")
		.states.get("operator:2");
	const restoredAccumulator = [
		...restoredState.windows.values(),
	][0].windows.get(Number.MIN_SAFE_INTEGER);
	assert.equal(restoredAccumulator.value, 5);
});

test("global window sync reductions update and restore their accumulator", async () => {
	const windowed = harness((stream) =>
		stream.windowGlobal().reduceSync((left, right) => left + right),
	);
	const first = await collect(
		windowed.registration.transform(
			[
				{ value: 2, timestamp: undefined },
				{ value: 3, timestamp: undefined },
				{ kind: "checkpoint", checkpointId: 1n, states: new Map() },
			],
			context(),
		),
	);
	const saved = first
		.find((element) => element.kind === "checkpoint")
		.states.get("operator:2");
	const firstAccumulator = [...saved.windows.values()][0].windows.get(
		Number.MIN_SAFE_INTEGER,
	);
	assert.equal(firstAccumulator.value, 5);

	const restored = await collect(
		windowed.registration.transform(
			[
				{ value: 4, timestamp: undefined },
				{ kind: "checkpoint", checkpointId: 2n, states: new Map() },
			],
			context({ restoredState: new Map([["operator:2", saved]]) }),
		),
	);
	const restoredState = restored
		.find((element) => element.kind === "checkpoint")
		.states.get("operator:2");
	const restoredAccumulator = [
		...restoredState.windows.values(),
	][0].windows.get(Number.MIN_SAFE_INTEGER);
	assert.equal(restoredAccumulator.value, 9);
});

test("sync session reductions extend and merge sessions after a watermark", async () => {
	const windowed = harness((stream) =>
		stream
			.keyBy(() => 0)
			.windowSession(5)
			.reduceSync((left, right) => left + right),
	);
	const output = await collect(
		windowed.registration.transform(
			[
				{ value: 1, timestamp: 0 },
				{ kind: "watermark", timestamp: 2 },
				{ value: 2, timestamp: 4 },
				{ value: 4, timestamp: 10 },
				{ value: 8, timestamp: 9 },
				{ kind: "checkpoint", checkpointId: 1n, states: new Map() },
			],
			context(),
		),
	);
	const saved = output
		.find((element) => element.kind === "checkpoint")
		.states.get("operator:2");
	const sessions = [...saved.windows.values()][0].windows;
	assert.deepEqual(
		[...sessions].map(([start, window]) => ({
			start,
			end: window.end,
			value: window.value,
		})),
		[{ start: 0, end: 15, value: 15 }],
	);
});

test("window processors use window and global state, emit side outputs, and clear state", async () => {
	const windowCount = new ValueStateDescriptor("window-count", 0);
	const globalCount = new ValueStateDescriptor("global-count", 0);
	const tag = new OutputTag("window-summary");
	const lifecycle = [];
	const windowed = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowTumbling(10)
			.allowedLateness(5)
			.process(() => ({
				open(runtime) {
					runtime.getState(globalCount);
					lifecycle.push("open");
				},
				process(key, callback, values, output) {
					const records = [...values];
					const local = callback.windowState().getState(windowCount);
					const count = (local.value() ?? 0) + records.length;
					local.update(count);
					const total = callback.globalState().getState(globalCount);
					total.update((total.value() ?? 0) + count);
					output.collect({
						key,
						window: callback.window(),
						count,
						total: total.value(),
						watermark: callback.currentWatermark(),
						processingTime: callback.currentProcessingTime() >= 0,
					});
					callback.output(tag, { key, count });
				},
				clear(callback) {
					lifecycle.push("clear");
					callback.output(tag, {
						cleared: callback.windowState().getState(windowCount).value(),
					});
				},
				close() {
					lifecycle.push("close");
				},
			})),
	);
	const barrier = { kind: "checkpoint", checkpointId: 2n, states: new Map() };
	const firedBarrier = {
		kind: "checkpoint",
		checkpointId: 3n,
		states: new Map(),
	};
	const output = await collect(
		windowed.registration.transform(
			[
				{ value: { key: "a", value: 1 }, timestamp: 1 },
				barrier,
				{ kind: "watermark", timestamp: 9 },
				firedBarrier,
			],
			context(),
		),
	);

	assert.ok(
		output.some(
			(element) =>
				element.kind === "side-output" &&
				element.tagId === tag.id &&
				element.value.count === 1,
		),
	);
	assert.ok(
		output.some(
			(element) =>
				element.kind === "side-output" &&
				element.tagId === tag.id &&
				element.value.cleared === 1,
		),
	);
	assert.ok(
		output.some(
			(element) => element.value?.total === 1 && element.value.watermark === 9,
		),
	);
	assert.ok(output.some((element) => element.value?.processingTime === true));
	const checkpoints = output.filter((element) => element.kind === "checkpoint");
	assert.equal(checkpoints.length, 2);
	const saved = checkpoints[1].states.get("operator:2");
	assert.ok(saved.globalState.entries.size > 0);
	assert.ok(saved.windowState.entries.size > 0);
	assert.deepEqual(lifecycle, ["open", "clear", "close"]);
});

test("session aggregates add each record once across extensions, bridges and restore", async () => {
	const added = [];
	let created = 0;
	const { registration } = harness((stream) =>
		stream
			.keyBy(() => "a")
			.windowSession(5)
			.aggregate({
				async createAccumulator() {
					created++;
					return [];
				},
				async add(value, accumulator) {
					added.push(value);
					accumulator.push(value);
					return accumulator;
				},
				async merge(left, right) {
					return left.concat(right);
				},
				getResult: (values) => values,
			}),
	);
	const record = (timestamp) => ({ value: timestamp, timestamp });
	const before = await collect(
		registration.transform(
			[
				record(11),
				record(0),
				record(1),
				{ kind: "checkpoint", checkpointId: 1n, states: new Map() },
			],
			context(),
		),
	);
	const saved = before.find((element) => element.kind === "checkpoint");
	const after = await collect(
		registration.transform(
			[record(6), record(-1), record(12)],
			context({ restoredState: saved.states }),
		),
	);
	assert.deepEqual(
		after.filter((element) => !element.kind),
		[{ value: [-1, 0, 1, 6, 11, 12], timestamp: 16 }],
	);
	assert.deepEqual(added, [11, 0, 1, 6, -1, 12]);
	assert.equal(created, 3);
});

test("session aggregate merges overlapping windows and snapshots at checkpoints", async () => {
	const aggregate = {
		createAccumulator: () => 0,
		add: (value, accumulator) => accumulator + value.amount,
		merge: (left, right) => left + right,
		getResult: (accumulator) => accumulator,
	};
	const windowed = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowSession(5)
			.aggregate(aggregate),
	);
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const output = await collect(
		windowed.registration.transform(
			[
				{ value: { key: "a", amount: 2 }, timestamp: 1 },
				{ value: { key: "a", amount: 3 }, timestamp: 9 },
				{ value: { key: "a", amount: 4 }, timestamp: 5 },
				barrier,
				{ kind: "watermark", timestamp: 20 },
			],
			context(),
		),
	);
	const result = output.find((element) => !("kind" in element));
	assert.deepEqual(result, { value: 9, timestamp: 13 });
	assert.ok(output.some((element) => element.kind === "checkpoint"));
});

test("late firings sort overlapping windows before emitting", async () => {
	const windowed = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowSliding(10, 5)
			.allowedLateness(10)
			.reduce((left, right) => left + right),
	);
	const output = await collect(
		windowed.registration.transform(
			[
				{ value: 1, timestamp: 6 },
				{ kind: "watermark", timestamp: 15 },
				{ value: 2, timestamp: 7 },
			],
			context(),
		),
	);
	assert.deepEqual(
		output
			.filter((element) => !("kind" in element))
			.map(({ value, timestamp }) => ({
				value,
				timestamp,
			})),
		[
			{ value: 1, timestamp: 9 },
			{ value: 1, timestamp: 14 },
			{ value: 3, timestamp: 9 },
			{ value: 3, timestamp: 14 },
		],
	);
});

test("aggregate windows can pass their result through a process-window function", async () => {
	const aggregate = {
		createAccumulator: () => 0,
		add: (value, accumulator) => value.amount + accumulator,
		getResult: (accumulator) => accumulator,
		merge: (previous, current) => previous + current,
	};
	const windowed = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowSliding(10, 5)
			.aggregate(aggregate, {
				process(key, callback, values, output) {
					output.collect({
						key,
						sum: [...values][0],
						window: callback.window(),
					});
				},
			}),
	);
	const output = await collect(
		windowed.registration.transform(
			[
				{ value: { key: "a", amount: 2 }, timestamp: 6 },
				{ value: { key: "a", amount: 3 }, timestamp: 7 },
				{ kind: "watermark", timestamp: 14 },
			],
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)).map(({ value }) => value),
		[
			{ key: "a", sum: 5, window: { start: 0, end: 10 } },
			{ key: "a", sum: 5, window: { start: 5, end: 15 } },
		],
	);
});
