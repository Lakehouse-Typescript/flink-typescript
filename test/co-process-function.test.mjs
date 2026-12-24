import assert from "node:assert/strict";
import test from "node:test";
import {
	coFlatMapTransform,
	coMapTransform,
	coProcessTransform,
	keyedCoProcessTransform,
	rescaleCoProcessState,
} from "../dist/stream/co-process-function.js";
import {
	ListStateDescriptor,
	OperatorStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";
import { OutputTag } from "../dist/stream/types.js";
import { keyedShuffle } from "../dist/stream/local-exchange.js";

function context(overrides = {}) {
	return {
		executionId: "co-process-test",
		jobName: "co-process-test",
		signal: new AbortController().signal,
		restoredState: new Map(),
		...overrides,
	};
}

async function collect(input) {
	const output = [];
	for await (const value of input) output.push(value);
	return output;
}

async function* from(values) {
	yield* values;
}

test("co-map and co-flat-map transform both inputs and forward controls", async () => {
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const first = from([{ value: "a", timestamp: 1 }, barrier]);
	const second = from([{ value: 2, timestamp: 2 }, barrier]);
	const mapper = coMapTransform(
		() => ({
			map1: (value) => `left:${value}`,
			map2: (value) => `right:${value}`,
		}),
		"co-map",
	);
	const mapped = await collect(mapper([first, second], context()));
	assert.deepEqual(
		mapped.filter((element) => !("kind" in element)).map(({ value }) => value),
		["left:a", "right:2"],
	);
	assert.equal(
		mapped.filter((element) => element.kind === "checkpoint").length,
		1,
	);

	const flatMapper = coFlatMapTransform(
		() => ({
			flatMap1(value, output) {
				output.collect(value);
				output.collect(value.toUpperCase());
			},
			flatMap2(value, output) {
				output.collect(value * 2);
			},
		}),
		"co-flat-map",
	);
	const flattened = await collect(
		flatMapper(
			[
				from([{ value: "x", timestamp: 4 }, barrier]),
				from([{ value: 3, timestamp: 5 }, barrier]),
			],
			context(),
		),
	);
	assert.deepEqual(
		flattened.filter((element) => !("kind" in element)),
		[
			{ value: "x", timestamp: 4 },
			{ value: "X", timestamp: 4 },
			{ value: 6, timestamp: 5 },
		],
	);
	assert.equal(
		flattened.filter((element) => element.kind === "checkpoint").length,
		1,
	);
	await assert.rejects(
		collect(mapper([from([])], context())),
		/requires two input streams/u,
	);
	await assert.rejects(
		collect(
			coMapTransform(
				() => ({ map1: (value) => value, map2: (value) => value }),
				"shared-co-map",
				true,
			)([from([]), from([])], context({ subtaskIndex: 0 })),
		),
		/Parallel co-map functions must be created by a factory/u,
	);

	const sharedFlatMapper = coFlatMapTransform(
		() => ({
			flatMap1(value, output) {
				output.collect(value);
			},
			flatMap2(value, output) {
				output.collect(value);
			},
		}),
		"shared-co-flat-map",
		true,
	);
	await assert.rejects(
		collect(sharedFlatMapper([from([])], context())),
		/requires two input streams/u,
	);
	await assert.rejects(
		collect(
			sharedFlatMapper([from([]), from([])], context({ subtaskIndex: 0 })),
		),
		/Parallel co-flat-map functions must be created by a factory/u,
	);

	const abort = new AbortController();
	abort.abort(new Error("cancelled co-map"));
	await assert.rejects(
		collect(mapper([from([]), from([])], context({ signal: abort.signal }))),
		/cancelled co-map/u,
	);
});

test("co-process handles callbacks, timers, side outputs, and checkpoint state", async () => {
	const side = new OutputTag("co-side");
	const barrier = { kind: "checkpoint", checkpointId: 2n, states: new Map() };
	let closed = false;
	const transform = coProcessTransform(
		() => ({
			open(runtime) {
				runtime.getListState(new ListStateDescriptor("opened")).add("yes");
			},
			processElement1(value, callback, output) {
				callback.output(side, { side: 1, value });
				assert.equal(
					typeof callback.timerService().currentProcessingTime(),
					"number",
				);
				assert.equal(
					callback.timerService().currentWatermark(),
					Number.NEGATIVE_INFINITY,
				);
				callback.timerService().registerEventTimeTimer(20);
				output.collect({
					first: value,
					watermark: callback.currentWatermark(),
				});
			},
			processElement2(value, callback, output) {
				assert.equal(
					typeof callback.timerService().currentProcessingTime(),
					"number",
				);
				callback.timerService().deleteEventTimeTimer(99);
				callback.timerService().registerEventTimeTimer(20);
				output.collect({ second: value, timestamp: callback.timestamp() });
			},
			onTimer(timestamp, callback, output) {
				assert.equal(callback.timestamp(), timestamp);
				callback.currentWatermark();
				assert.equal(
					typeof callback.timerService().currentProcessingTime(),
					"number",
				);
				assert.equal(
					callback.timerService().currentWatermark(),
					Number.POSITIVE_INFINITY,
				);
				callback.output(side, {
					timer: timestamp,
					domain: callback.timeDomain,
				});
				output.collect({
					timer: timestamp,
					watermark: callback.currentWatermark(),
				});
			},
			close() {
				closed = true;
			},
		}),
		() => 6,
		"co-process",
		true,
	);
	const output = await collect(
		transform(
			[
				from([
					{ value: "a", timestamp: 1 },
					{ kind: "watermark", timestamp: 10 },
					barrier,
				]),
				from([
					{ value: 2, timestamp: 2 },
					{ kind: "watermark", timestamp: 10 },
					barrier,
				]),
			],
			context(),
		),
	);
	const records = output.filter((element) => !("kind" in element));
	assert.deepEqual(records, [
		{
			value: { first: "a", watermark: Number.NEGATIVE_INFINITY },
			timestamp: 1,
		},
		{ value: { second: 2, timestamp: 2 }, timestamp: 2 },
		{
			value: { timer: 20, watermark: Number.POSITIVE_INFINITY },
			timestamp: 20,
		},
	]);
	assert.deepEqual(
		output
			.filter((element) => element.kind === "side-output")
			.map(({ value }) => value),
		[
			{ side: 1, value: "a" },
			{ timer: 20, domain: "event-time" },
		],
	);
	const saved = output.find((element) => element.kind === "checkpoint");
	assert.ok(saved);
	assert.equal(saved.states.get("operator:6").eventTimeTimers.get(20), 1);
	assert.equal(saved.states.get("operator:6").state.entries.size, 1);
	assert.equal(closed, true);

	await assert.rejects(
		collect(transform([from([])], context())),
		/requires two input streams/u,
	);
	await assert.rejects(
		collect(transform([from([]), from([])], context({ subtaskIndex: 0 }))),
		/Parallel co-process functions must be created by a factory/u,
	);
});

test("co-process restores event timers and fires processing timers before input ends", async () => {
	const restored = {
		version: 1,
		state: new OperatorStateBackend().snapshot(),
		eventTimeTimers: new Map([[4, 1]]),
		currentWatermark: 3,
	};
	const transform = coProcessTransform(
		() => ({
			processElement1(_value, callback) {
				const timer = Date.now() + 10;
				callback.timerService().registerProcessingTimeTimer(timer);
				callback.timerService().deleteProcessingTimeTimer(timer + 1);
				callback.timerService().deleteProcessingTimeTimer(timer);
				callback.timerService().registerProcessingTimeTimer(timer);
			},
			processElement2() {},
			onTimer(timestamp, callback, output) {
				output.collect({
					timestamp,
					domain: callback.timeDomain,
					watermark: callback.currentWatermark(),
				});
			},
		}),
		() => 11,
		"restored-co-process",
	);
	async function* holdOpen(values) {
		yield* values;
		await new Promise((resolve) => setTimeout(resolve, 80));
	}
	const output = await collect(
		transform(
			[
				holdOpen([
					{ value: "left", timestamp: 1 },
					{ kind: "watermark", timestamp: 3 },
					{ kind: "watermark", timestamp: 3 },
					{ kind: "watermark", timestamp: 4 },
				]),
				holdOpen([
					{ value: "right", timestamp: 2 },
					{ kind: "watermark", timestamp: 3 },
					{ kind: "watermark", timestamp: 4 },
				]),
			],
			context({ restoredState: new Map([["operator:11", restored]]) }),
		),
	);
	const timers = output
		.filter((element) => !("kind" in element))
		.map(({ value }) => value);
	assert.ok(
		timers.some(
			({ timestamp, domain, watermark }) =>
				timestamp === 4 && domain === "event-time" && watermark === 4,
		),
	);
	assert.ok(
		timers.some(
			({ timestamp, domain }) => domain === "processing-time" && timestamp >= 0,
		),
	);
	assert.ok(
		output.some(
			(element) =>
				element.kind === "watermark" &&
				element.timestamp === Number.POSITIVE_INFINITY,
		),
	);
});

test("co-process fires an overdue timer on the next watermark", async () => {
	let releaseRecord;
	let releaseWatermark;
	const afterWatermark = new Promise((resolve) => (releaseRecord = resolve));
	const afterRecord = new Promise((resolve) => (releaseWatermark = resolve));
	const transform = coProcessTransform(
		() => ({
			processElement1(value, callback, output) {
				callback.timerService().registerEventTimeTimer(3);
				output.collect(value);
			},
			processElement2() {},
			onTimer(timestamp, callback, output) {
				output.collect({ timestamp, watermark: callback.currentWatermark() });
			},
		}),
		() => 18,
		"late-co-process-timer",
	);
	async function* first() {
		yield { kind: "watermark", timestamp: 5 };
		await afterWatermark;
		yield { value: "late", timestamp: 1 };
		await afterRecord;
		yield { kind: "watermark", timestamp: 6 };
	}
	async function* second() {
		yield { kind: "watermark", timestamp: 5 };
		await afterRecord;
		yield { kind: "watermark", timestamp: 6 };
	}
	const output = [];
	for await (const element of transform([first(), second()], context())) {
		output.push(element);
		if (element.kind === "watermark" && element.timestamp === 5)
			releaseRecord();
		if (element.value === "late") releaseWatermark();
	}
	assert.deepEqual(output.slice(0, 4), [
		{ kind: "watermark", timestamp: 5 },
		{ value: "late", timestamp: 1 },
		{ value: { timestamp: 3, watermark: 6 }, timestamp: 3 },
		{ kind: "watermark", timestamp: 6 },
	]);
});

test("co-process forwards input side outputs and calls an absent timer callback safely", async () => {
	const side = { kind: "side-output", tagId: "upstream", value: "preserved" };
	const status = { kind: "watermark-status", status: "idle" };
	const transform = coProcessTransform(
		() => ({
			processElement1(_value, callback) {
				callback.timerService().registerEventTimeTimer(5);
			},
			processElement2() {},
		}),
		() => 13,
		"no-timer-callback",
	);
	const output = await collect(
		transform(
			[
				from([{ value: "left", timestamp: 1 }, side, status]),
				from([{ value: "right", timestamp: 2 }]),
			],
			context(),
		),
	);
	assert.ok(output.includes(side));
	assert.ok(
		output.some(
			(element) =>
				element.kind === "watermark-status" && element.status === "idle",
		),
	);
	assert.ok(
		output.some(
			(element) =>
				element.kind === "watermark" &&
				element.timestamp === Number.POSITIVE_INFINITY,
		),
	);
});

test("co-process closes cleanly when an active input is aborted", async () => {
	const abort = new AbortController();
	let closed = 0;
	const transform = coProcessTransform(
		() => ({
			processElement1(value, _callback, output) {
				output.collect(value);
			},
			processElement2() {},
			close() {
				closed += 1;
			},
		}),
		() => 14,
		"abort-cleanup",
	);
	const pendingInput = {
		[Symbol.asyncIterator]() {
			return this;
		},
		next() {
			return new Promise((resolve) => {
				this.resolvePending = resolve;
				abort.signal.addEventListener("abort", () => resolve({ done: true }), {
					once: true,
				});
			});
		},
		return() {
			this.resolvePending?.({ done: true });
			return Promise.resolve({ done: true });
		},
	};
	const iterator = transform(
		[from([{ value: "first", timestamp: 1 }]), pendingInput],
		context({ signal: abort.signal }),
	)[Symbol.asyncIterator]();
	assert.deepEqual(await iterator.next(), {
		value: { value: "first", timestamp: 1 },
		done: false,
	});
	abort.abort(new Error("stop co-process"));
	await assert.rejects(iterator.next(), /stop co-process/u);
	assert.equal(closed, 1);
});

test("co-process defers a timer registered again after it fired to the next watermark", async () => {
	const fired = [];
	const transform = coProcessTransform(
		() => ({
			processElement1(_value, callback) {
				callback.timerService().registerEventTimeTimer(5);
			},
			processElement2() {},
			onTimer(timestamp, callback) {
				fired.push(timestamp);
				callback.timerService().registerEventTimeTimer(timestamp === 5 ? 4 : 5);
			},
		}),
		() => 15,
		"timer-re-registration",
	);
	await collect(
		transform(
			[
				from([
					{ value: "left", timestamp: 1 },
					{ kind: "watermark", timestamp: 10 },
					{ kind: "watermark", timestamp: 20 },
				]),
				from([
					{ kind: "watermark", timestamp: 10 },
					{ kind: "watermark", timestamp: 20 },
				]),
			],
			context(),
		),
	);
	// Each advance fires 5, then the 4 that 5 registers; the 5 that 4
	// registers waits for the next advance instead of looping.
	assert.deepEqual(fired, [5, 4, 5, 4, 5, 4]);
});

test("co-process rejects malformed restored snapshots and rescale indices", async () => {
	const valid = {
		version: 1,
		state: new OperatorStateBackend().snapshot(),
		eventTimeTimers: new Map(),
		currentWatermark: 0,
	};
	const transform = coProcessTransform(
		() => ({ processElement1() {}, processElement2() {} }),
		() => 12,
		"invalid-restore",
	);
	const invalidSnapshots = [
		1,
		{ ...valid, version: 2 },
		{ ...valid, currentWatermark: Number.NaN },
		{ ...valid, eventTimeTimers: new Map([[Number.POSITIVE_INFINITY, 1]]) },
		{ ...valid, processingTimeTimers: new Map([[1, 0]]) },
	];
	for (const snapshot of invalidSnapshots) {
		await assert.rejects(
			collect(
				transform(
					[from([]), from([])],
					context({
						restoredState: new Map([["operator:12", snapshot]]),
					}),
				),
			),
			/Invalid restored co-process snapshot|safe integer milliseconds|timer count/u,
		);
	}

	const single = {
		version: 1,
		state: new OperatorStateBackend().snapshot(),
		eventTimeTimers: new Map(),
		currentWatermark: 0,
	};
	assert.throws(
		() =>
			rescaleCoProcessState(
				new Map([
					[undefined, single],
					[0, single],
				]),
				2,
				1,
			),
		/invalid saved subtask index/u,
	);
});

test("keyed co-process exposes keys, keyed timers, state, and side outputs", async () => {
	const count = new ValueStateDescriptor("count", 0);
	const side = new OutputTag("keyed-side");
	let counter;
	const transform = keyedCoProcessTransform(
		() => ({
			open(state) {
				counter = state.getState(count);
			},
			processElement1(_value, callback, output) {
				counter.update((counter.value() ?? 0) + 1);
				assert.equal(
					typeof callback.timerService().currentProcessingTime(),
					"number",
				);
				callback.timerService().currentWatermark();
				callback.timerService().registerEventTimeTimer(7);
				callback.output(side, {
					key: callback.getCurrentKey(),
					timestamp: callback.timestamp(),
				});
				output.collect({
					key: callback.getCurrentKey(),
					count: counter.value(),
				});
			},
			processElement2(value, callback, output) {
				output.collect({ key: callback.getCurrentKey(), value });
			},
			onTimer(timestamp, callback, output) {
				assert.equal(callback.timestamp(), timestamp);
				callback.currentWatermark();
				callback.timerService().currentProcessingTime();
				output.collect({
					key: callback.getCurrentKey(),
					timer: timestamp,
					domain: callback.timeDomain,
				});
			},
		}),
		(value) => value.key,
		(value) => value.key,
		() => 10,
		"keyed-co-process",
	);
	const output = await collect(
		transform(
			[
				from([{ value: { key: "a", label: "left" }, timestamp: 1 }]),
				from([{ value: { key: "a", label: "right" }, timestamp: 2 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[
			{ value: { key: "a", count: 1 }, timestamp: 1 },
			{
				value: { key: "a", value: { key: "a", label: "right" } },
				timestamp: 2,
			},
			{ value: { key: "a", timer: 7, domain: "event-time" }, timestamp: 7 },
		],
	);
	assert.deepEqual(
		output.filter((element) => element.kind === "side-output"),
		[
			{
				kind: "side-output",
				tagId: "keyed-side",
				value: { key: "a", timestamp: 1 },
				timestamp: 1,
			},
		],
	);

	const identity = keyedCoProcessTransform(
		() => ({
			processElement1(value, _callback, output) {
				output.collect(value);
			},
			processElement2(value, _callback, output) {
				output.collect(value);
			},
		}),
		(value) => value.key,
		(value) => value.key,
		() => 11,
		"shared-keyed-co-process",
		true,
	);
	await assert.rejects(
		collect(identity([from([])], context())),
		/requires two input streams/u,
	);
	await assert.rejects(
		collect(identity([from([]), from([])], context({ subtaskIndex: 0 }))),
		/Parallel keyed co-process functions must be created by a factory/u,
	);
});

test("keyed co-process reuses keys attached by the upstream shuffle", async () => {
	const signal = new AbortController().signal;
	const shuffled = keyedShuffle(
		from([{ value: { key: "routed-key" }, timestamp: 4 }]),
		2,
		(value) => value.key,
		signal,
	);
	const transform = keyedCoProcessTransform(
		() => ({
			processElement1(_value, callback, output) {
				output.collect(callback.getCurrentKey());
			},
			processElement2(_value, callback, output) {
				output.collect(callback.getCurrentKey());
			},
		}),
		() => {
			throw new Error("upstream key should be reused");
		},
		() => {
			throw new Error("upstream key should be reused");
		},
		() => 12,
		"routed-key-co-process",
	);
	const outputs = await Promise.all(
		shuffled.map((input, subtaskIndex) =>
			collect(transform([input, from([])], context({ subtaskIndex }))),
		),
	);
	assert.deepEqual(
		outputs.flat().filter((element) => !("kind" in element)),
		[{ value: "routed-key", timestamp: 4 }],
	);
});

test("co-process rescaling validates state and redistributes timers", () => {
	const snapshot = (
		watermark,
		eventTimeTimers = new Map(),
		processingTimeTimers = new Map(),
	) => ({
		version: 1,
		state: new OperatorStateBackend().snapshot(),
		eventTimeTimers,
		processingTimeTimers,
		currentWatermark: watermark,
	});
	const rescaled = rescaleCoProcessState(
		new Map([
			[
				0,
				snapshot(
					4,
					new Map([
						[5, 2],
						[9, 1],
					]),
					new Map([[7, 1]]),
				),
			],
			[1, snapshot(4)],
		]),
		2,
		3,
	);
	assert.deepEqual([...rescaled.keys()], [0, 1, 2]);
	assert.deepEqual(rescaled.get(0).eventTimeTimers, new Map([[5, 1]]));
	assert.deepEqual(rescaled.get(1).eventTimeTimers, new Map([[5, 1]]));
	assert.deepEqual(rescaled.get(2).eventTimeTimers, new Map([[9, 1]]));
	assert.deepEqual(rescaled.get(0).processingTimeTimers, new Map([[7, 1]]));
	assert.equal(
		rescaleCoProcessState(new Map([[undefined, snapshot(0)]]), 1, 1).size,
		1,
	);
	assert.equal(
		rescaleCoProcessState(
			new Map([[undefined, snapshot(Number.NEGATIVE_INFINITY)]]),
			1,
			1,
		).size,
		1,
	);
	assert.equal(
		rescaleCoProcessState(
			new Map([[undefined, snapshot(Number.POSITIVE_INFINITY)]]),
			1,
			1,
		).size,
		1,
	);
	assert.throws(() => rescaleCoProcessState(new Map(), 0, 1), /parallelism/u);
	assert.throws(
		() => rescaleCoProcessState(new Map(), 1, 1),
		/every saved subtask/u,
	);
	assert.throws(
		() => rescaleCoProcessState(new Map([[undefined, undefined]]), 1, 1),
		/snapshot/u,
	);
	assert.throws(
		() =>
			rescaleCoProcessState(
				new Map([
					[0, snapshot(1)],
					[1, snapshot(2)],
				]),
				2,
				1,
			),
		/different saved watermarks/u,
	);
	assert.throws(
		() =>
			rescaleCoProcessState(
				new Map([
					[
						undefined,
						{
							...snapshot(0),
							eventTimeTimers: new Map([[Number.NaN, 1]]),
						},
					],
				]),
				1,
				1,
			),
		/safe integer milliseconds/u,
	);
	assert.throws(
		() =>
			rescaleCoProcessState(
				new Map([
					[
						undefined,
						{
							...snapshot(0),
							processingTimeTimers: new Map([[4, 0]]),
						},
					],
				]),
				1,
				1,
			),
		/timer count/u,
	);
});
