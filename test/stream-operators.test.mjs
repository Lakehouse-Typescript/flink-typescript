import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	ListStateDescriptor,
	MapStateDescriptor,
	OutputTag,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
	WatermarkStrategy,
} from "../dist/index.js";
import { richOperatorTransform } from "../dist/stream/rich-functions.js";
import { keyedProcessTransform } from "../dist/stream/keyed-process-function.js";
import { keyedValueToken } from "../dist/stream/managed-state.js";

function _deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

test("window processor factories report invalid results before reading records", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements(1)
		.keyBy((value) => value)
		.windowTumbling(10)
		.process(() => ({ process: null }))
		.sinkTo(collectSink());
	await assert.rejects(
		environment.execute(),
		/Window processor must be an object with process\(\)/u,
	);
});

test("rich map, flat map, and filter operators open, process, close, and retain state", async () => {
	const environment = new StreamExecutionEnvironment();
	const lifecycle = [];
	const output = environment
		.fromElements(1, 2, 3)
		.mapRich(() => {
			let calls;
			return {
				open(context) {
					lifecycle.push([
						"map-open",
						context.operatorName,
						context.checkpointingEnabled,
					]);
					calls = context.getState(new ValueStateDescriptor("calls", 0));
				},
				map(value) {
					const count = (calls.value() ?? 0) + 1;
					calls.update(count);
					return value * 10 + count;
				},
				close() {
					lifecycle.push(["map-close"]);
				},
			};
		})
		.flatMapRich(() => ({
			open(context) {
				lifecycle.push(["flat-open", context.operatorId]);
			},
			flatMap(value) {
				return [value, value + 1];
			},
			close() {
				lifecycle.push(["flat-close"]);
			},
		}))
		.filterRich(() => ({
			open() {
				lifecycle.push(["filter-open"]);
			},
			filter(value) {
				return value % 2 === 1;
			},
			close() {
				lifecycle.push(["filter-close"]);
			},
		}))
		.map(async (value) => ({ value }))
		.sinkTo(collectSink());

	const result = await environment.execute("rich-operators");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value),
		[{ value: 11 }, { value: 23 }, { value: 33 }],
	);
	assert.deepEqual(
		lifecycle.map(([event]) => event),
		[
			"filter-open",
			"flat-open",
			"map-open",
			"map-close",
			"flat-close",
			"filter-close",
		],
	);
	assert.equal(lifecycle.find(([event]) => event === "map-open")?.[2], false);
	assert.ok(output.id > 0);
});

test("open failures stay the reported error when close also fails", async () => {
	const openFailure = new Error("database unreachable");
	const closeFailure = new Error("close after failed open");
	const failingLifecycle = () => ({
		open() {
			throw openFailure;
		},
		close() {
			throw closeFailure;
		},
	});

	const rich = new StreamExecutionEnvironment();
	rich
		.fromElements(1)
		.mapRich(() => ({ ...failingLifecycle(), map: (value) => value }))
		.sinkTo(collectSink());
	await assert.rejects(rich.execute(), (error) => error === openFailure);

	const keyed = new StreamExecutionEnvironment();
	keyed
		.fromElements(1)
		.keyBy((value) => value)
		.process({ ...failingLifecycle(), processElement() {} })
		.sinkTo(collectSink());
	await assert.rejects(keyed.execute(), (error) => error === openFailure);
});

test("rich operators close after record failures and partial open failures", async () => {
	const failure = new Error("map failed");
	let closes = 0;
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements(1)
		.mapRich(() => ({
			map() {
				throw failure;
			},
			close() {
				closes += 1;
			},
		}))
		.sinkTo(collectSink());
	await assert.rejects(environment.execute(), (error) => error === failure);
	assert.equal(closes, 1);

	const openFailure = new Error("open failed");
	const second = new StreamExecutionEnvironment();
	second
		.fromElements(1)
		.mapRich(() => ({
			open() {
				throw openFailure;
			},
			map(value) {
				return value;
			},
			close() {
				closes += 1;
			},
		}))
		.sinkTo(collectSink());
	await assert.rejects(second.execute(), (error) => error === openFailure);
	assert.equal(closes, 2);
});

test("rich operator transforms checkpoint managed state and forward controls", async () => {
	const lifecycle = [];
	let total;
	const transform = richOperatorTransform(
		() => ({
			open(context) {
				lifecycle.push([
					context.jobName,
					context.executionId,
					context.operatorId,
					context.operatorName,
					context.subtaskIndex,
					context.checkpointingEnabled,
					context.checkpointIntervalMs,
				]);
				total = context.getState(new ValueStateDescriptor("total", 0));
			},
			map(value) {
				total.update((total.value() ?? 0) + value);
				return value * 2;
			},
			close() {
				lifecycle.push("close");
			},
		}),
		() => 7,
		"rich-checkpoint",
		async function* (operator, record) {
			yield {
				value: await operator.map(record.value),
				timestamp: record.timestamp,
			};
		},
	);
	const context = {
		jobName: "rich-job",
		executionId: "rich-execution",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		checkpointIntervalMs: 25,
		subtaskIndex: 2,
	};
	const input = (async function* () {
		yield { value: 3, timestamp: 10 };
		yield { kind: "watermark", timestamp: 10 };
		yield { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	})();
	const output = [];
	for await (const element of transform(input, context)) output.push(element);

	assert.deepEqual(lifecycle, [
		["rich-job", "rich-execution", 7, "rich-checkpoint", 2, true, 25],
		"close",
	]);
	assert.deepEqual(output.slice(0, 2), [
		{ value: 6, timestamp: 10 },
		{ kind: "watermark", timestamp: 10 },
	]);
	const snapshot = output[2]?.states.get("operator:7:2");
	assert.equal(snapshot?.entries.size, 1);
	assert.equal([...snapshot.entries.values()][0]?.values.get("total"), 3);
});

test("rich operators without lifecycle hooks run and aborted inputs do not open", async () => {
	const noHooks = richOperatorTransform(
		() => ({ map: (value) => value + 1 }),
		() => 8,
		"rich-no-hooks",
		async function* (operator, record) {
			yield { value: operator.map(record.value), timestamp: record.timestamp };
		},
	);
	const context = {
		jobName: "rich-job",
		executionId: "rich-execution",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: false,
	};
	const output = [];
	for await (const element of noHooks(
		(async function* () {
			yield { value: 1, timestamp: undefined };
		})(),
		context,
	))
		output.push(element);
	assert.deepEqual(output, [{ value: 2, timestamp: undefined }]);

	const controller = new AbortController();
	controller.abort(new Error("rich operator aborted before open"));
	let created = false;
	const abortedTransform = richOperatorTransform(
		() => {
			created = true;
			return { map: (value) => value };
		},
		() => 9,
		"rich-aborted",
		async function* (_operator, record) {
			yield record;
		},
	);
	await assert.rejects(
		abortedTransform((async function* () {})(), {
			...context,
			signal: controller.signal,
		})
			[Symbol.asyncIterator]()
			.next(),
		/rich operator aborted before open/u,
	);
	assert.equal(created, false);
});

test("timestamp and watermark operators validate input and emit bounded watermarks", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements(
			{ id: "a", timestamp: 10 },
			{ id: "b", timestamp: 15 },
			{ id: "c", timestamp: 12 },
		)
		.assignTimestampsAndWatermarks(
			({ timestamp }) => new Date(timestamp),
			WatermarkStrategy.forBoundedOutOfOrderness(2),
		)
		.sinkTo(collectSink());
	const result = await environment.execute("watermarks");
	assert.deepEqual(result.sinks[0]?.value, [
		{ value: { id: "a", timestamp: 10 }, timestamp: 10 },
		{ value: { id: "b", timestamp: 15 }, timestamp: 15 },
		{ value: { id: "c", timestamp: 12 }, timestamp: 12 },
	]);

	const missing = new StreamExecutionEnvironment();
	missing
		.fromElements(1)
		.withWatermarks(WatermarkStrategy.forMonotonousTimestamps())
		.sinkTo(collectSink());
	await assert.rejects(
		missing.execute(),
		/requires assigned event timestamps/u,
	);
});

test("tumbling, sliding, keyed, and session windows reduce on event-time boundaries", async () => {
	const environment = new StreamExecutionEnvironment();
	const source = environment
		.fromElements(
			{ key: "a", time: 1, value: 2 },
			{ key: "a", time: 4, value: 3 },
			{ key: "b", time: 6, value: 7 },
			{ key: "a", time: 13, value: 5 },
		)
		.assignTimestamps(({ time }) => time)
		.withWatermarks(WatermarkStrategy.forMonotonousTimestamps());
	const tumbling = source
		.keyBy(({ key }) => key)
		.windowTumbling(10, 0)
		.reduce(
			(left, right) => ({ ...right, value: left.value + right.value }),
			"keyed-tumbling",
		)
		.sinkTo(collectSink(), "tumbling");
	const sliding = source
		.windowSliding(10, 5, 0)
		.reduce(
			(left, right) => ({ ...right, value: left.value + right.value }),
			"global-sliding",
		)
		.sinkTo(collectSink(), "sliding");
	const session = source
		.keyBy(({ key }) => key)
		.windowSession(5)
		.reduce(
			(left, right) => ({ ...right, value: left.value + right.value }),
			"keyed-session",
		)
		.sinkTo(collectSink(), "session");
	assert.ok(tumbling.id > 0 && sliding.id > 0 && session.id > 0);

	const results = await environment.execute("windows");
	const byName = new Map(results.sinks.map(({ name, value }) => [name, value]));
	assert.deepEqual(
		byName
			.get("tumbling")
			?.map(({ value }) => value.value)
			.sort((a, b) => a - b),
		[5, 5, 7],
	);
	assert.deepEqual(
		byName
			.get("sliding")
			?.map(({ value }) => value.value)
			.sort((a, b) => a - b),
		[5, 5, 12, 12],
	);
	assert.deepEqual(
		byName
			.get("session")
			?.map(({ value }) => value.value)
			.sort((a, b) => a - b),
		[5, 5, 7],
	);
});

test("synchronous reducers handle tumbling, sliding, and session windows", async () => {
	const environment = new StreamExecutionEnvironment();
	const source = environment
		.fromElements(
			{ key: 0, time: 1, value: 1 },
			{ key: 0, time: 2, value: 2 },
			{ key: 0, time: 11, value: 3 },
		)
		.assignTimestampsSync(({ time }) => time)
		.withWatermarks(WatermarkStrategy.forMonotonousTimestamps());
	const add = (previous, current) => ({
		...current,
		value: previous.value + current.value,
	});
	const tumbling = source
		.keyBySync(({ key }) => key)
		.windowTumbling(10)
		.reduceSync(add)
		.sinkTo(collectSink(), "sync-tumbling");
	const sliding = source
		.keyBySync(({ key }) => key)
		.windowSliding(10, 5)
		.reduceSync(add)
		.sinkTo(collectSink(), "sync-sliding");
	const session = source
		.keyBySync(({ key }) => key)
		.windowSession(5)
		.reduceSync(add)
		.sinkTo(collectSink(), "sync-session");
	assert.ok(tumbling.id > 0 && sliding.id > 0 && session.id > 0);

	const result = await environment.execute("sync-windows");
	const byName = new Map(result.sinks.map(({ name, value }) => [name, value]));
	assert.deepEqual(
		byName.get("sync-tumbling")?.map(({ value }) => value.value),
		[3, 3],
	);
	assert.deepEqual(
		byName
			.get("sync-sliding")
			?.map(({ value }) => value.value)
			.sort((left, right) => left - right),
		[3, 3, 3, 3],
	);
	assert.deepEqual(
		byName
			.get("sync-session")
			?.map(({ value }) => value.value)
			.sort((left, right) => left - right),
		[3, 3],
	);
});

test("sliding windows exclude windows that end before the record", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements({ time: 11, value: 1 })
		.assignTimestamps(({ time }) => time)
		.withWatermarks(WatermarkStrategy.forMonotonousTimestamps())
		.windowSliding(10, 4)
		.reduce((left, right) => left + right)
		.sinkTo(collectSink());

	const result = await environment.execute("sliding-window-boundaries");
	assert.deepEqual(
		result.sinks[0]?.value
			.map(({ timestamp }) => timestamp)
			.sort((a, b) => a - b),
		[13, 17],
	);
});

test("session windows merge exactly touching intervals like Flink", async () => {
	const environment = new StreamExecutionEnvironment();
	const result = environment
		.fromElements(
			{ key: "a", time: 0, value: 1 },
			{ key: "a", time: 5, value: 2 },
		)
		.assignTimestamps(({ time }) => time)
		.withWatermarks(WatermarkStrategy.forMonotonousTimestamps())
		.keyBy(({ key }) => key)
		.windowSession(5)
		.reduce((left, right) => ({ ...right, value: left.value + right.value }))
		.sinkTo(collectSink());

	const execution = await environment.execute("touching-sessions");
	assert.deepEqual(
		execution.sinks[0]?.value.map(({ value }) => value.value),
		[3],
	);
	assert.ok(result.id > 0);
});

test("window lateness routes expired records and validates window parameters", async () => {
	const environment = new StreamExecutionEnvironment();
	const lateTag = new OutputTag("late-records");
	const windows = environment
		.fromElements(
			{ time: 10, value: 1 },
			{ time: 20, value: 2 },
			{ time: 0, value: 9 },
		)
		.assignTimestamps(({ time }) => time)
		.withWatermarks(
			WatermarkStrategy.forGenerator(() => ({
				onEvent(_event, timestamp, output) {
					output.emitWatermark(timestamp);
				},
				onPeriodicEmit() {},
			})),
		)
		.windowTumbling(10)
		.allowedLateness(5)
		.sideOutputLateData(lateTag)
		.reduce((left, right) => ({ value: left.value + right.value }));
	windows.sinkTo(collectSink(), "windows");
	windows.getSideOutput(lateTag).sinkTo(collectSink(), "late");
	const result = await environment.execute("late-window");
	const late = result.sinks.find(({ name }) => name === "late")?.value;
	assert.deepEqual(late, [{ value: { time: 0, value: 9 }, timestamp: 0 }]);

	const invalid = new StreamExecutionEnvironment();
	const stream = invalid.fromElements(1);
	assert.throws(() => stream.windowTumbling(0), RangeError);
	assert.throws(() => stream.windowTumbling(1, 0.5), RangeError);
	assert.throws(() => stream.windowSliding(1, 0), RangeError);
	assert.throws(() => stream.windowSliding(1, 1, Number.NaN), RangeError);
	assert.throws(() => stream.windowSession(0), RangeError);
	assert.throws(() => stream.windowTumbling(1).allowedLateness(-1), RangeError);
	assert.throws(
		() => stream.windowTumbling(1).setParallelism(2),
		/require parallelism 1/u,
	);
	const invalidSession = new StreamExecutionEnvironment();
	invalidSession
		.fromElements(1)
		.assignTimestamps(() => 1)
		.keyBy((value) => value)
		.windowSession(() => 0)
		.reduce((left) => left)
		.sinkTo(collectSink());
	await assert.rejects(
		invalidSession.execute(),
		/Session gap must be a positive safe integer/u,
	);
});

test("keyed process timers fire on bounded input and expose keyed managed state", async () => {
	const environment = new StreamExecutionEnvironment();
	const lifecycle = [];
	environment
		.fromElements(
			{ key: "a", time: 10, value: 1 },
			{ key: "a", time: 15, value: 2 },
		)
		.assignTimestamps(({ time }) => time)
		.keyBy(({ key }) => key)
		.process(() => {
			let total;
			let seen;
			return {
				open(state) {
					lifecycle.push("open");
					total = state.getState(new ValueStateDescriptor("total", 0));
					seen = state.getListState(new ListStateDescriptor("seen"));
					state.getMapState(new MapStateDescriptor("labels"));
				},
				processElement(value, context, output) {
					total.update((total.value() ?? 0) + value.value);
					seen.add(value.value);
					context.timerService().registerEventTimeTimer(30);
					context.timerService().registerEventTimeTimer(20);
					context.timerService().registerEventTimeTimer(20);
					context.timerService().deleteEventTimeTimer(30);
					output.collect({ key: context.key, current: total.value() });
				},
				onTimer(timestamp, context, output) {
					output.collect({
						key: context.key,
						total: total.value(),
						seen: seen.get(),
						timestamp,
					});
				},
				close() {
					lifecycle.push("close");
				},
			};
		})
		.sinkTo(collectSink());
	const result = await environment.execute("bounded-timers");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value),
		[
			{ key: "a", current: 1 },
			{ key: "a", current: 3 },
			{ key: "a", total: 3, seen: [1, 2], timestamp: 20 },
		],
	);
	assert.deepEqual(lifecycle, ["open", "close"]);
});

test("parallel keyed process uses the key routed through the local exchange", async () => {
	const environment = new StreamExecutionEnvironment();
	let selectorCalls = 0;
	const output = environment
		.fromElements({ key: "zeta", value: 1 }, { key: "alpha", value: 2 })
		.keyBy(({ key }) => {
			selectorCalls += 1;
			return key;
		})
		.setParallelism(2)
		.process(() => ({
			processElement(value, context, output) {
				output.collect({ key: context.key, value: value.value });
			},
		}));
	output.sinkTo(collectSink());
	const result = await environment.execute("parallel-keyed-process");

	assert.equal(selectorCalls, 2);
	assert.deepEqual(
		result.sinks[0]?.value
			.map(({ value }) => value)
			.sort((left, right) => left.key.localeCompare(right.key)),
		[
			{ key: "alpha", value: 2 },
			{ key: "zeta", value: 1 },
		],
	);
});

test("deleting keyed timers removes them from the ordered queue", async () => {
	const environment = new StreamExecutionEnvironment();
	const sink = environment
		.fromElements({ key: "a" })
		.keyBy(({ key }) => key)
		.process(() => ({
			processElement(_value, context) {
				for (const timestamp of [50, 20, 30, 10, 40]) {
					context.timerService().registerEventTimeTimer(timestamp);
				}
				context.timerService().deleteEventTimeTimer(20);
			},
			onTimer(timestamp, context, output) {
				output.collect({ key: context.key, timestamp });
			},
		}))
		.sinkTo(collectSink());

	const result = await environment.execute("timer-removal");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value.timestamp),
		[10, 30, 40, 50],
	);
	assert.ok(sink.id > 0);
});

test("keyed process validates timers, factories, and restore payloads", async () => {
	const environment = new StreamExecutionEnvironment();
	const stream = environment
		.fromElements({ key: "a", time: 1 })
		.assignTimestamps(({ time }) => time)
		.keyBy(({ key }) => key);
	assert.throws(
		() => stream.setParallelism(2).process({ processElement() {} }),
		/created by a factory/u,
	);

	const invalidTimer = new StreamExecutionEnvironment();
	invalidTimer
		.fromElements({ key: "a", time: 1 })
		.assignTimestamps(({ time }) => time)
		.keyBy(({ key }) => key)
		.process({
			processElement(_value, context) {
				context.timerService().registerEventTimeTimer(1.5);
			},
		})
		.sinkTo(collectSink());
	await assert.rejects(
		invalidTimer.execute(),
		/safe integer millisecond timestamps/u,
	);

	// A timer that registers itself again waits for the next advance, so the
	// job ends instead of firing it forever.
	const reRegister = new StreamExecutionEnvironment();
	let refired = 0;
	reRegister
		.fromElements({ key: "a", time: 1 })
		.assignTimestamps(({ time }) => time)
		.keyBy(({ key }) => key)
		.process({
			processElement(_value, context) {
				context.timerService().registerEventTimeTimer(5);
			},
			onTimer(timestamp, context) {
				refired += 1;
				context.timerService().registerEventTimeTimer(timestamp);
			},
		})
		.sinkTo(collectSink());
	await reRegister.execute();
	assert.equal(refired, 1);
});

test("keyed process restores ordered timers and validates saved timer buckets", async () => {
	const token = keyedValueToken("restored-key");
	const snapshot = {
		version: 1,
		state: {
			version: 1,
			entries: new Map(),
			descriptorKinds: new Map(),
		},
		timers: new Map([
			[
				token,
				{
					key: "restored-key",
					timestamps: new Set([50, 20, 70, 10, 60, 30, 40]),
				},
			],
		]),
		currentWatermark: 0,
	};
	const transform = keyedProcessTransform(
		({ key }) => key,
		{
			processElement() {},
			onTimer(timestamp, context, output) {
				if (timestamp === 10) {
					context.timerService().deleteEventTimeTimer(40);
					context.timerService().deleteEventTimeTimer(999);
				}
				output.collect(timestamp);
			},
		},
		() => 90,
	);
	const input = (async function* () {
		yield { kind: "watermark", timestamp: 35 };
		yield { kind: "watermark", timestamp: 30 };
		yield { kind: "watermark", timestamp: 75 };
	})();
	const output = [];
	for await (const element of transform(input, {
		executionId: "timer-restore",
		jobName: "timer-restore",
		signal: new AbortController().signal,
		restoredState: new Map([["operator:90", snapshot]]),
		checkpointingEnabled: false,
	}))
		output.push(element);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)).map(({ value }) => value),
		[10, 20, 30, 50, 60, 70],
	);

	const restoreContext = (value) => ({
		executionId: "timer-invalid-restore",
		jobName: "timer-invalid-restore",
		signal: new AbortController().signal,
		restoredState: new Map([["operator:90", value]]),
		checkpointingEnabled: false,
	});
	for (const invalid of [
		null,
		{ ...snapshot, timers: [] },
		{
			...snapshot,
			timers: new Map([[token, { key: "restored-key", timestamps: [] }]]),
		},
		{
			...snapshot,
			timers: new Map([
				["wrong-token", { key: "restored-key", timestamps: new Set([1]) }],
			]),
		},
		{
			...snapshot,
			timers: new Map([
				[token, { key: "restored-key", timestamps: new Set([Number.NaN]) }],
			]),
		},
	]) {
		await assert.rejects(
			collectTransform(transform([], restoreContext(invalid))),
			/Invalid restored keyed|Restored keyed timer key does not match its token|safe integer millisecond timestamps/u,
		);
	}
});

async function collectTransform(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}
