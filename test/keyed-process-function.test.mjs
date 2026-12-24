import assert from "node:assert/strict";
import test from "node:test";
import { keyPartitionForToken } from "../dist/stream/local-exchange.js";
import {
	keyedProcessTransform,
	rescaleKeyedProcessState,
} from "../dist/stream/keyed-process-function.js";
import {
	keyedValueToken,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";

function processSnapshot(key, value, options = {}) {
	const token = options.token ?? keyedValueToken(key);
	const state = {
		version: 1,
		entries: new Map([
			[
				token,
				{
					key,
					values: new Map([["count", value]]),
				},
			],
		]),
		descriptorKinds: new Map([["count", options.kind ?? "value"]]),
	};
	const timers = new Map([
		[
			token,
			{
				key: options.timerKey ?? key,
				timestamps: new Set(options.timestamps ?? [20, 40]),
			},
		],
	]);
	return {
		version: 1,
		state,
		timers,
		currentWatermark: options.watermark ?? 10,
	};
}

function keyForPartition(partition, parallelism) {
	for (let index = 0; index < 1_000; index += 1) {
		const key = `key-${index}`;
		if (keyPartitionForToken(keyedValueToken(key), parallelism) === partition) {
			return key;
		}
	}
	throw new Error(`No test key found for partition ${partition}`);
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

function transformContext(overrides = {}) {
	return {
		executionId: "keyed-process-direct",
		jobName: "keyed-process-direct",
		signal: new AbortController().signal,
		restoredState: new Map(),
		...overrides,
	};
}

test("keyed process forwards controls and drains timers at the final watermark", async () => {
	const sideOutput = {
		kind: "side-output",
		tagId: "late",
		value: 1,
		timestamp: 0,
	};
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(value, context, output) {
				context.timerService().registerEventTimeTimer(7);
				output.collect({ key: context.key, value: value.value });
			},
			onTimer(timestamp, context, output) {
				output.collect({
					kind: "timer",
					key: context.key,
					timestamp,
					watermark: context.currentWatermark,
				});
			},
		},
		() => 3,
	);
	const output = await collect(
		transform(
			(async function* () {
				yield sideOutput;
				yield { kind: "watermark", timestamp: 5 };
				yield { kind: "watermark", timestamp: 4 };
				yield barrier;
				yield { value: { key: "a", value: 2 }, timestamp: 1 };
			})(),
			transformContext(),
		),
	);

	assert.deepEqual(output.slice(0, 4), [
		sideOutput,
		{ kind: "watermark", timestamp: 5 },
		{
			...barrier,
			states: new Map([
				[
					"operator:3",
					{
						version: 1,
						state: {
							version: 1,
							entries: new Map(),
							descriptorKinds: new Map(),
						},
						timers: new Map(),
						processingTimers: new Map(),
						currentWatermark: 5,
					},
				],
			]),
		},
		{ value: { key: "a", value: 2 }, timestamp: 1 },
	]);
	assert.deepEqual(output.slice(4), [
		{
			value: {
				kind: "timer",
				key: "a",
				timestamp: 7,
				watermark: Number.POSITIVE_INFINITY,
			},
			timestamp: 7,
		},
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);
});

test("keyed process forwards watermark status controls", async () => {
	const statuses = [
		{ kind: "watermark-status", status: "idle" },
		{ kind: "watermark-status", status: "active" },
	];
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement() {},
		},
		() => 1,
	);
	const output = await collect(
		transform(
			(async function* () {
				yield* statuses;
			})(),
			transformContext(),
		),
	);
	assert.deepEqual(output.slice(0, 2), statuses);
	assert.deepEqual(output[2], {
		kind: "watermark",
		timestamp: Number.POSITIVE_INFINITY,
	});
});

test("keyed checkpoints isolate state, timers, and extension values from later updates", async () => {
	let valueState;
	const extensionState = { counts: [0] };
	const processingTime = Date.now() + 60_000;
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			open(runtime) {
				valueState = runtime.getState(new ValueStateDescriptor("value"));
			},
			processElement(value, context) {
				valueState.update({ count: value.count });
				extensionState.counts[0] = value.count;
				const timers = context.timerService();
				if (value.count === 1) {
					timers.registerEventTimeTimer(20);
					timers.registerProcessingTimeTimer(processingTime);
				} else {
					timers.deleteEventTimeTimer(20);
					timers.deleteProcessingTimeTimer(processingTime);
				}
			},
		},
		() => 9,
		undefined,
		{ restore: () => extensionState, snapshot: (state) => state },
	);
	const checkpoint = (checkpointId) => ({
		kind: "checkpoint",
		checkpointId,
		states: new Map(),
	});
	const output = await collect(
		transform(
			(async function* () {
				yield { value: { key: "a", count: 1 } };
				yield checkpoint(1n);
				yield { value: { key: "a", count: 2 } };
				yield checkpoint(2n);
			})(),
			transformContext(),
		),
	);
	const [first, second] = output
		.filter((element) => element.kind === "checkpoint")
		.map((element) => element.states.get("operator:9"));
	const token = keyedValueToken("a");
	assert.deepEqual(first.state.entries.get(token).values.get("value"), {
		count: 1,
	});
	assert.deepEqual(second.state.entries.get(token).values.get("value"), {
		count: 2,
	});
	assert.deepEqual(first.timers.get(token).timestamps, new Set([20]));
	assert.deepEqual(
		first.processingTimers.get(token).timestamps,
		new Set([processingTime]),
	);
	assert.equal(second.timers.size, 0);
	assert.equal(second.processingTimers.size, 0);
	assert.deepEqual(first.additionalState, { counts: [1] });
	assert.deepEqual(second.additionalState, { counts: [2] });
});

test("keyed process restores and snapshots additional function state", async () => {
	const restoredValues = [];
	const extension = {
		restore(value) {
			restoredValues.push(value);
			return value ?? { count: 0 };
		},
		snapshot(value) {
			return value;
		},
	};
	const transform = keyedProcessTransform(
		({ key }) => key,
		{ processElement() {} },
		() => 9,
		undefined,
		extension,
	);
	const barrier = { kind: "checkpoint", checkpointId: 2n, states: new Map() };
	const saved = {
		version: 1,
		state: { version: 1, entries: new Map(), descriptorKinds: new Map() },
		timers: new Map(),
		processingTimers: new Map(),
		currentWatermark: 7,
		additionalState: { count: 4 },
	};
	const emptyRestore = await collect(
		transform(
			(async function* () {
				yield barrier;
			})(),
			transformContext(),
		),
	);
	const populatedRestore = await collect(
		transform(
			(async function* () {
				yield barrier;
			})(),
			transformContext({ restoredState: new Map([["operator:9", saved]]) }),
		),
	);

	assert.deepEqual(restoredValues, [undefined, { count: 4 }]);
	assert.deepEqual(emptyRestore[0]?.states.get("operator:9").additionalState, {
		count: 0,
	});
	assert.deepEqual(
		populatedRestore[0]?.states.get("operator:9").additionalState,
		{ count: 4 },
	);
	assert.equal(
		populatedRestore[0]?.states.get("operator:9").currentWatermark,
		7,
	);
});

test("keyed process fires overdue timers on the next watermark", async () => {
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(value, context, output) {
				context.timerService().registerEventTimeTimer(3);
				output.collect(value.value);
			},
			onTimer(timestamp, context, output) {
				output.collect({ timestamp, watermark: context.currentWatermark });
			},
		},
		() => 21,
	);
	const output = await collect(
		transform(
			(async function* () {
				yield { kind: "watermark", timestamp: 5 };
				yield { value: { key: "late", value: "record" }, timestamp: 1 };
				yield { kind: "watermark", timestamp: 6 };
			})(),
			transformContext(),
		),
	);
	assert.deepEqual(output.slice(0, 4), [
		{ kind: "watermark", timestamp: 5 },
		{ value: "record", timestamp: 1 },
		{ value: { timestamp: 3, watermark: 6 }, timestamp: 3 },
		{ kind: "watermark", timestamp: 6 },
	]);
});

test("keyed process state and timers rescale to new subtasks", () => {
	const key0 = keyForPartition(0, 2);
	const key1 = keyForPartition(1, 2);
	const saved = new Map([
		[0, processSnapshot(key0, 2)],
		[1, processSnapshot(key1, 7)],
	]);

	const restored = rescaleKeyedProcessState(saved, 2, 3);
	assert.deepEqual([...restored.keys()], [0, 1, 2]);
	const restoredEntries = new Map();
	const restoredTimers = new Map();
	for (const [subtaskIndex, value] of restored) {
		assert.equal(value.currentWatermark, 10);
		assert.deepEqual(
			value.state.descriptorKinds,
			new Map([["count", "value"]]),
		);
		for (const [token, entry] of value.state.entries) {
			assert.equal(keyPartitionForToken(token, 3), subtaskIndex);
			restoredEntries.set(entry.key, entry.values.get("count"));
		}
		for (const [token, bucket] of value.timers) {
			assert.equal(keyPartitionForToken(token, 3), subtaskIndex);
			restoredTimers.set(bucket.key, [...bucket.timestamps]);
		}
	}
	assert.deepEqual(
		restoredEntries,
		new Map([
			[key0, 2],
			[key1, 7],
		]),
	);
	assert.deepEqual(
		restoredTimers,
		new Map([
			[key0, [20, 40]],
			[key1, [20, 40]],
		]),
	);
});

test("keyed process state supports single-subtask rescaling", () => {
	const state = rescaleKeyedProcessState(
		new Map([[undefined, processSnapshot("solo", 3)]]),
		1,
		1,
	);
	assert.equal(state.size, 1);
	assert.equal(state.get(undefined).currentWatermark, 10);
	assert.equal(
		[...state.get(undefined).state.entries.values()][0]?.values.get("count"),
		3,
	);
});

test("keyed process rescaling validates parallelism and saved state shape", () => {
	assert.throws(
		() => rescaleKeyedProcessState(new Map(), 0, 1),
		/parallelism/u,
	);
	assert.throws(
		() => rescaleKeyedProcessState(new Map(), 2, 1),
		/every saved subtask/u,
	);
	assert.throws(
		() =>
			rescaleKeyedProcessState(
				new Map([
					[0, processSnapshot(keyForPartition(0, 2), 1)],
					[undefined, processSnapshot("b", 1)],
				]),
				2,
				1,
			),
		/invalid saved subtask index/u,
	);
	assert.throws(
		() =>
			rescaleKeyedProcessState(
				new Map([
					[0, undefined],
					[1, undefined],
				]),
				2,
				1,
			),
		/requires a state snapshot/u,
	);

	const key0 = keyForPartition(0, 2);
	const key1 = keyForPartition(1, 2);
	assert.throws(
		() =>
			rescaleKeyedProcessState(
				new Map([
					[0, processSnapshot(key0, 1)],
					[1, processSnapshot(key1, 2, { watermark: 11 })],
				]),
				2,
				1,
			),
		/different saved watermarks/u,
	);
	assert.throws(
		() =>
			rescaleKeyedProcessState(
				new Map([
					[0, processSnapshot(key0, 1)],
					[1, processSnapshot(key1, 2, { kind: "map" })],
				]),
				2,
				1,
			),
		/inconsistent descriptor kinds/u,
	);
	assert.throws(
		() =>
			rescaleKeyedProcessState(
				new Map([
					[0, processSnapshot(key0, 1, { watermark: Number.NaN })],
					[1, processSnapshot(key1, 2)],
				]),
				2,
				1,
			),
		/Invalid restored keyed process snapshot/u,
	);
	assert.throws(
		() =>
			rescaleKeyedProcessState(
				new Map([
					[1, processSnapshot(key0, 1)],
					[0, processSnapshot(key1, 2)],
				]),
				2,
				1,
			),
		/wrong subtask/u,
	);
	assert.throws(
		() =>
			rescaleKeyedProcessState(
				new Map([
					[0, processSnapshot(key0, 1, { timerKey: key1 })],
					[1, processSnapshot(key1, 2)],
				]),
				2,
				1,
			),
		/timer key does not match/u,
	);
	assert.throws(
		() =>
			rescaleKeyedProcessState(
				new Map([
					[0, processSnapshot(key0, 1, { timestamps: [Number.NaN] })],
					[1, processSnapshot(key1, 2)],
				]),
				2,
				1,
			),
		/safe integer millisecond timestamps/u,
	);

	const first = processSnapshot(key0, 1);
	const second = processSnapshot(key1, 2);
	first.processingTimers = new Map([
		[
			keyedValueToken(key0),
			{
				key: key0,
				timestamps: new Set([12]),
			},
		],
	]);
	second.processingTimers = new Map([
		[
			keyedValueToken(key1),
			{
				key: key1,
				timestamps: new Set([14]),
			},
		],
	]);
	const rescaled = rescaleKeyedProcessState(
		new Map([
			[0, first],
			[1, second],
		]),
		2,
		3,
	);
	assert.equal(
		[...rescaled.values()].reduce(
			(count, state) => count + state.processingTimers.size,
			0,
		),
		2,
	);

	const withExtension = {
		...processSnapshot("solo", 1),
		additionalState: { count: 1 },
	};
	assert.throws(
		() => rescaleKeyedProcessState(new Map([[undefined, withExtension]]), 1, 2),
		/additional state requires a rescaler/u,
	);
	assert.throws(
		() =>
			rescaleKeyedProcessState(
				new Map([[undefined, withExtension]]),
				1,
				2,
				() => new Map([[0, { count: 1 }]]),
			),
		/rescaler omitted a subtask/u,
	);
});

test("keyed process orders and deduplicates timers after deleting the heap root", async () => {
	const fired = [];
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(_value, context) {
				const timers = context.timerService();
				for (const timestamp of [40, 20, 30, 10, 10]) {
					timers.registerEventTimeTimer(timestamp);
				}
				timers.deleteEventTimeTimer(10);
			},
			onTimer(timestamp) {
				fired.push(timestamp);
			},
		},
		() => 1,
	);

	await collect(
		transform(
			(async function* () {
				yield { value: { key: "user" }, timestamp: 1 };
				yield { kind: "watermark", timestamp: Number.POSITIVE_INFINITY };
			})(),
			transformContext(),
		),
	);

	assert.deepEqual(fired, [20, 30, 40]);
});

test("keyed process removes empty timer buckets from checkpoint state", async () => {
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const fired = [];
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(_value, context) {
				const timers = context.timerService();
				timers.deleteEventTimeTimer(99);
				timers.registerEventTimeTimer(10);
				timers.deleteEventTimeTimer(10);
			},
			onTimer(timestamp) {
				fired.push(timestamp);
			},
		},
		() => 1,
	);

	const output = await collect(
		transform(
			(async function* () {
				yield { value: { key: "user" }, timestamp: 1 };
				yield barrier;
			})(),
			transformContext(),
		),
	);

	assert.deepEqual(output[0]?.states.get("operator:1"), {
		version: 1,
		state: { version: 1, entries: new Map(), descriptorKinds: new Map() },
		timers: new Map(),
		processingTimers: new Map(),
		currentWatermark: Number.NEGATIVE_INFINITY,
	});
	assert.deepEqual(fired, []);
});

test("keyed process fires equal-time timers in stable key order", async () => {
	const fired = [];
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(_value, context) {
				context.timerService().registerEventTimeTimer(10);
			},
			onTimer(_timestamp, context) {
				fired.push(context.key);
			},
		},
		() => 1,
	);

	await collect(
		transform(
			(async function* () {
				yield { value: { key: "zeta" }, timestamp: 1 };
				yield { value: { key: "alpha" }, timestamp: 2 };
				yield { kind: "watermark", timestamp: 10 };
			})(),
			transformContext(),
		),
	);

	assert.deepEqual(fired, ["alpha", "zeta"]);
});

test("keyed process closes after record failures and partial open failures", async () => {
	const lifecycle = [];
	const recordFailure = keyedProcessTransform(
		({ key }) => key,
		{
			open() {
				lifecycle.push("open");
			},
			processElement() {
				throw new Error("record failed");
			},
			close() {
				lifecycle.push("close");
			},
		},
		() => 1,
	);
	await assert.rejects(
		collect(
			recordFailure(
				(async function* () {
					yield { value: { key: "user" }, timestamp: 1 };
				})(),
				transformContext(),
			),
		),
		/record failed/u,
	);
	assert.deepEqual(lifecycle, ["open", "close"]);

	lifecycle.length = 0;
	const openFailure = keyedProcessTransform(
		({ key }) => key,
		{
			open() {
				lifecycle.push("open");
				throw new Error("open failed");
			},
			processElement() {},
			close() {
				lifecycle.push("close");
			},
		},
		() => 2,
	);
	await assert.rejects(
		collect(openFailure((async function* () {})(), transformContext())),
		/open failed/u,
	);
	assert.deepEqual(lifecycle, ["open", "close"]);
});

test("keyed process keeps timer order after deleting pending timers", async () => {
	const fired = [];
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(_value, context) {
				const timers = context.timerService();
				for (const timestamp of [10, 20, 30, 40, 50]) {
					timers.registerEventTimeTimer(timestamp);
				}
				timers.registerEventTimeTimer(30);
				timers.deleteEventTimeTimer(99);
				timers.deleteEventTimeTimer(20);
				timers.deleteEventTimeTimer(40);
			},
			onTimer(timestamp) {
				fired.push(timestamp);
			},
		},
		() => 1,
	);

	await collect(
		transform(
			(async function* () {
				yield { value: { key: "user" }, timestamp: 1 };
				yield { kind: "watermark", timestamp: Number.POSITIVE_INFINITY };
			})(),
			transformContext(),
		),
	);

	assert.deepEqual(fired, [10, 30, 50]);
});

test("keyed process restores timer order after an out-of-order deletion", async () => {
	const fired = [];
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(_value, context) {
				const timers = context.timerService();
				for (const timestamp of [49, 39, 69, 72, 85, 80, 30, 36, 67, 27]) {
					timers.registerEventTimeTimer(timestamp);
				}
				timers.deleteEventTimeTimer(39);
				timers.deleteEventTimeTimer(80);
			},
			onTimer(timestamp) {
				fired.push(timestamp);
			},
		},
		() => 1,
	);

	await collect(
		transform(
			(async function* () {
				yield { value: { key: "user" }, timestamp: 1 };
				yield { kind: "watermark", timestamp: Number.POSITIVE_INFINITY };
			})(),
			transformContext(),
		),
	);

	assert.deepEqual(fired, [27, 30, 36, 49, 67, 69, 72, 85]);
});

test("keyed process deduplicates timer registrations and repairs the timer heap", async () => {
	const fired = [];
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(_value, context) {
				const timers = context.timerService();
				for (const timestamp of [1, 5, 2, 8, 9, 3]) {
					timers.registerEventTimeTimer(timestamp);
				}
				timers.registerEventTimeTimer(3);
				timers.deleteEventTimeTimer(5);
			},
			onTimer(timestamp) {
				fired.push(timestamp);
			},
		},
		() => 1,
	);
	await collect(
		transform(
			(async function* () {
				yield { value: { key: "user" }, timestamp: 1 };
				yield { kind: "watermark", timestamp: Number.POSITIVE_INFINITY };
			})(),
			transformContext(),
		),
	);
	assert.deepEqual(fired, [1, 2, 3, 8, 9]);
});

test("keyed process rejects malformed saved processing timers", async () => {
	const transform = keyedProcessTransform(
		({ key }) => key,
		{ processElement() {} },
		() => 3,
	);
	await assert.rejects(
		collect(
			transform(
				(async function* () {})(),
				transformContext({
					restoredState: new Map([
						[
							"operator:3",
							{
								version: 1,
								state: {
									version: 1,
									entries: new Map(),
									descriptorKinds: new Map(),
								},
								timers: new Map(),
								processingTimers: [],
								currentWatermark: Number.NEGATIVE_INFINITY,
							},
						],
					]),
				}),
			),
		),
		/Invalid restored keyed process snapshot/u,
	);
});

test("keyed process defers a timer re-registered while it fires to the next watermark", async () => {
	const fired = [];
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(_value, context) {
				context.timerService().registerEventTimeTimer(5);
			},
			onTimer(timestamp, context) {
				fired.push([timestamp, context.currentWatermark]);
				context.timerService().registerEventTimeTimer(timestamp);
			},
		},
		() => 1,
	);

	await collect(
		transform(
			(async function* () {
				yield { value: { key: "user" }, timestamp: 1 };
				yield { kind: "watermark", timestamp: 5 };
				yield { kind: "watermark", timestamp: 6 };
			})(),
			transformContext(),
		),
	);
	assert.deepEqual(fired, [
		[5, 5],
		[5, 6],
		[5, Number.POSITIVE_INFINITY],
	]);
});

test("keyed process fires a timer again when another timer registers it in the same advance", async () => {
	const fired = [];
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement(value, context) {
				context.timerService().registerEventTimeTimer(value.t);
			},
			onTimer(timestamp, context) {
				fired.push(timestamp);
				if (timestamp === 20 && fired.length === 2)
					context.timerService().registerEventTimeTimer(10);
			},
		},
		() => 1,
	);

	await collect(
		transform(
			(async function* () {
				yield { value: { key: "a", t: 10 }, timestamp: 1 };
				yield { value: { key: "a", t: 20 }, timestamp: 2 };
				yield { kind: "watermark", timestamp: 100 };
			})(),
			transformContext(),
		),
	);
	assert.deepEqual(fired, [10, 20, 10]);
});
