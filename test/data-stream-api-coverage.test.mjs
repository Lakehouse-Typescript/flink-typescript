import assert from "node:assert/strict";
import test from "node:test";
import {
	DataStream,
	DataStreamSink,
	KeyedBroadcastConnectedStreams,
	KeyedConnectedStreams,
} from "../dist/stream/data-stream.js";
import { keyPartitionForToken } from "../dist/stream/local-exchange.js";
import {
	keyedValueToken,
	ListStateDescriptor,
	MapStateDescriptor,
	OperatorStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import { OutputTag } from "../dist/stream/types.js";
import { WatermarkStrategy } from "../dist/stream/watermarks.js";

function asAsyncIterable(input) {
	if (typeof input?.[Symbol.asyncIterator] === "function") return input;
	return (async function* () {
		yield* input;
	})();
}

function harness() {
	const registrations = [];
	const calls = {
		parallelism: [],
		maxParallelism: [],
		uids: [],
		keyedState: [],
		unions: [],
		sinks: [],
	};
	let nextNodeId = 2;
	let nextSinkId = 1;
	const environment = {
		addTransform(
			parentNodeId,
			name,
			transform,
			{
				parallelism = 1,
				parallelizable = false,
				rescaleState,
				inputPartitioner,
				manualIoMetrics = false,
				watermarkAlignment,
			} = {},
		) {
			registrations.push({
				kind: "single",
				parentNodeId,
				name,
				parallelism,
				parallelizable,
				rescaleState,
				inputPartitioner,
				manualIoMetrics,
				watermarkAlignment,
				transform: (input, ...args) =>
					transform(asAsyncIterable(input), ...args),
			});
			return nextNodeId++;
		},
		addTwoInputTransform(
			inputIds,
			name,
			transform,
			{ parallelism = 1, rescaleState, inputDistributions } = {},
		) {
			registrations.push({
				kind: "two",
				inputIds,
				name,
				parallelism,
				rescaleState,
				inputDistributions,
				transform: (inputs, context) =>
					transform(inputs.map(asAsyncIterable), context),
			});
			return nextNodeId++;
		},
		stream(nodeId, parallelismTargets = []) {
			return new DataStream(this, nodeId, undefined, parallelismTargets);
		},
		setNodeParallelism(nodeId, value) {
			calls.parallelism.push([nodeId, value]);
		},
		setNodeMaxParallelism(nodeId, value) {
			calls.maxParallelism.push([nodeId, value]);
		},
		setNodeUid(nodeId, value) {
			calls.uids.push([nodeId, value]);
		},
		markNodeKeyedStateful(nodeId) {
			calls.keyedState.push(nodeId);
		},
		addUnion(inputIds, name) {
			calls.unions.push([inputIds, name]);
			return nextNodeId++;
		},
		registerSink(nodeId, sink, name, inputPartitioner) {
			const id = nextSinkId++;
			calls.sinks.push({ id, nodeId, sink, name, inputPartitioner });
			return new DataStreamSink(id, nodeId, name, this);
		},
		setSinkParallelism(id, value) {
			calls.parallelism.push([`sink:${id}`, value]);
		},
	};
	const input = new DataStream(environment, 1);
	return { environment, input, registrations, calls };
}

function context(overrides = {}) {
	const metricGroup = new MetricRegistry().rootGroup;
	return {
		executionId: "data-stream-api-coverage",
		jobName: "data-stream-api-coverage",
		signal: new AbortController().signal,
		restoredState: new Map(),
		metricGroup,
		getMetricGroup: () => metricGroup,
		autoWatermarkIntervalMs: 10,
		...overrides,
	};
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

function records(values) {
	return values.map((value, timestamp) => ({ value, timestamp }));
}

function localWorkerRuntime(operatorId) {
	const channels = new Map();
	const exchanges = [];
	const makeQueue = () => {
		const values = [];
		const readers = [];
		let ended = false;
		return {
			[Symbol.asyncIterator]() {
				return this;
			},
			push(value) {
				const reader = readers.shift();
				if (reader) reader({ value, done: false });
				else values.push(value);
			},
			end() {
				ended = true;
				for (const reader of readers.splice(0))
					reader({ value: undefined, done: true });
			},
			next() {
				if (values.length > 0)
					return Promise.resolve({ value: values.shift(), done: false });
				if (ended) return Promise.resolve({ value: undefined, done: true });
				return new Promise((resolve) => readers.push(resolve));
			},
		};
	};
	const exchange = {
		input(exchangeId) {
			const queue = makeQueue();
			channels.set(exchangeId, queue);
			return queue;
		},
		async send(
			exchangeId,
			_sourceSubtask,
			targetWorker,
			_targetSubtask,
			element,
		) {
			if (targetWorker === 0) channels.get(exchangeId)?.push(element);
		},
		async sendBatch(
			exchangeId,
			_sourceSubtask,
			targetWorker,
			_targetSubtask,
			elements,
		) {
			if (targetWorker === 0) {
				for (const element of elements) channels.get(exchangeId)?.push(element);
			}
		},
		async end(exchangeId, _sourceSubtask, targetWorker) {
			if (targetWorker === 0) channels.get(exchangeId)?.end();
		},
		trackExchange(promise) {
			exchanges.push(promise);
		},
		async waitForExchanges() {
			await Promise.all(exchanges);
		},
	};
	return {
		workerIndex: 0,
		workerCount: 2,
		workerId: "worker-0",
		schedule: {
			workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
			tasks: [
				{
					kind: "operator",
					id: operatorId,
					subtaskIndex: 0,
					workerId: "worker-0",
				},
			],
		},
		exchange,
	};
}

test("DataStream configuration, broadcast descriptors, and multi-input wrappers", async () => {
	const h = harness();
	assert.throws(
		() => h.input.connect(harness().input),
		/same execution environment/u,
	);
	const source = h.input.setParallelism(2).setMaxParallelism(8).uid("source");
	assert.equal(source, h.input);
	assert.deepEqual(h.calls.parallelism, [[1, 2]]);
	assert.deepEqual(h.calls.maxParallelism, [[1, 8]]);
	assert.deepEqual(h.calls.uids, [[1, "source"]]);
	h.environment.stream(5, [5, 6, 6]).setParallelism(3);
	assert.deepEqual(h.calls.parallelism.slice(-2), [
		[6, 3],
		[5, 3],
	]);

	const descriptor = new MapStateDescriptor("rules");
	const broadcast = h.input.broadcast(descriptor);
	assert.equal(broadcast.stateDescriptors[0], descriptor);
	assert.equal(h.input.broadcast().inputPartitioner.kind, "broadcast");
	assert.throws(
		() => h.input.broadcast({ name: "bad" }),
		/MapStateDescriptor/u,
	);
	assert.throws(
		() => h.input.broadcast(descriptor, new MapStateDescriptor("rules")),
		/Duplicate broadcast/u,
	);

	const right = h.environment.stream(3);
	const connected = h.input.connect(right);
	const mapped = connected.map({
		map1: (value) => `L:${value}`,
		map2: (value) => `R:${value}`,
	});
	const mapping = h.registrations.at(-1);
	assert.equal(mapped.nodeId, 2);
	assert.deepEqual(
		await collect(
			mapping.transform([records(["a"]), records(["b"])], context()),
		),
		[
			{ value: "L:a", timestamp: 0 },
			{ value: "R:b", timestamp: 0 },
		],
	);

	connected.flatMap({
		flatMap1(value, output) {
			output.collect(value);
			output.collect(`${value}!`);
		},
		flatMap2(value, output) {
			output.collect(value * 2);
		},
	});
	const flatMapping = h.registrations.at(-1);
	assert.deepEqual(
		await collect(
			flatMapping.transform([records(["x"]), records([3])], context()),
		),
		[
			{ value: "x", timestamp: 0 },
			{ value: "x!", timestamp: 0 },
			{ value: 6, timestamp: 0 },
		],
	);

	const broadcastConnection = h.input.connect(broadcast);
	broadcastConnection.process({
		processElement(value, _callback, output) {
			output.collect(`row:${value}`);
		},
		processBroadcastElement(value, callback) {
			callback.getBroadcastState(descriptor).put(value, true);
		},
	});
	const broadcastProcess = h.registrations.at(-1);
	const broadcastOutput = await collect(
		broadcastProcess.transform(
			[records(["row"]), records([["enabled", true]])],
			context(),
		),
	);
	assert.ok(broadcastOutput.some((element) => element.value === "row:row"));
	assert.deepEqual(
		broadcastProcess.inputDistributions.map(({ kind }) => kind),
		["partition", "broadcast"],
	);

	const side = new OutputTag("selected");
	const selected = h.input.getSideOutput(side);
	assert.equal(selected.nodeId, 5);
	assert.deepEqual(
		await collect(
			h.registrations.at(-1).transform([
				{ kind: "watermark", timestamp: 4 },
				{ kind: "side-output", tagId: side.id, value: "match", timestamp: 3 },
				{ kind: "side-output", tagId: "other", value: "skip", timestamp: 2 },
			]),
		),
		[
			{ kind: "watermark", timestamp: 4 },
			{ value: "match", timestamp: 3 },
		],
	);

	assert.equal(h.input.union(), h.input);
	h.input.union(right);
	assert.deepEqual(h.calls.unions, [[[1, 3], "Union"]]);
	assert.throws(
		() => h.input.connect(new DataStream({}, 1)),
		/same execution environment/u,
	);
	assert.throws(
		() => h.input.union(new DataStream({}, 2)),
		/same execution environment/u,
	);
});

test("keyed stream transform variants run records and preserve control elements", async () => {
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const source = records([
		{ key: "a", n: 2 },
		{ key: "a", n: 3 },
	]);
	const run = async (build, input = source) => {
		const h = harness();
		build(h.input.keyBy((value) => value.key));
		return collect(h.registrations.at(-1).transform(input, context()));
	};

	assert.deepEqual(
		await run(
			(stream) => stream.map((value) => value.n * 2),
			[...source, barrier],
		),
		[{ value: 4, timestamp: 0 }, { value: 6, timestamp: 1 }, barrier],
	);
	assert.deepEqual(
		await run((stream) => stream.flatMap((value) => [value.n, -value.n])),
		[
			{ value: 2, timestamp: 0 },
			{ value: -2, timestamp: 0 },
			{ value: 3, timestamp: 1 },
			{ value: -3, timestamp: 1 },
		],
	);
	assert.deepEqual(
		await run(
			(stream) => stream.filter((value) => value.n > 2),
			[...source, barrier],
		),
		[source[1], barrier],
	);
	assert.deepEqual(
		await run((stream) =>
			stream.mapRich(() => ({ map: (value) => value.n + 10 })),
		),
		[
			{ value: 12, timestamp: 0 },
			{ value: 13, timestamp: 1 },
		],
	);
	assert.deepEqual(
		await run((stream) =>
			stream.flatMapRich(() => ({
				flatMap: (value) => [value.n, value.n + 1],
			})),
		),
		[
			{ value: 2, timestamp: 0 },
			{ value: 3, timestamp: 0 },
			{ value: 3, timestamp: 1 },
			{ value: 4, timestamp: 1 },
		],
	);
	assert.deepEqual(
		await run((stream) =>
			stream.filterRich(() => ({ filter: (value) => value.n === 3 })),
		),
		[source[1]],
	);

	assert.deepEqual(
		await run(
			(stream) =>
				stream.asyncWait(
					{
						asyncInvoke(value, future) {
							future.complete([value.n * 5]);
						},
					},
					{ capacity: 2, timeoutMs: 100 },
				),
			source,
		),
		[
			{ value: 10, timestamp: 0 },
			{ value: 15, timestamp: 1 },
		],
	);
	assert.deepEqual(
		await run((stream) =>
			stream.assignTimestamps((value) => new Date(value.n * 100)),
		),
		[
			{ value: source[0].value, timestamp: 200 },
			{ value: source[1].value, timestamp: 300 },
		],
	);
	assert.deepEqual(
		await run((stream) =>
			stream.process({
				processElement(value, callback, output) {
					output.collect({ key: callback.key, n: value.n * 3 });
				},
			}),
		),
		[
			{ value: { key: "a", n: 6 }, timestamp: 0 },
			{ value: { key: "a", n: 9 }, timestamp: 1 },
			{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
		],
	);

	const h = harness();
	const keyed = h.input.keyBy((value) => value.key).setParallelism(2);
	assert.throws(() => keyed.setParallelism(0), /parallelism/u);
	assert.throws(
		() => keyed.process({ processElement() {} }),
		/created by a factory/u,
	);
	keyed.process(() => ({ processElement() {} }));
	assert.equal(h.registrations.at(-1).parallelism, 2);
	assert.equal(h.calls.keyedState.at(-1), 2);

	const another = h.environment.stream(3).keyBy((value) => value.key);
	const interval = h.input.keyBy((value) => value.key).intervalJoin(another);
	assert.equal(typeof interval.between, "function");
	assert.equal(
		typeof h.input.keyBy((value) => value.key).join(another).where,
		"function",
	);
	assert.equal(
		typeof h.input.keyBy((value) => value.key).coGroup(another).where,
		"function",
	);
	assert.throws(
		() => h.input.keyBy((value) => value).connect(new DataStream({}, 4)),
		/same execution environment/u,
	);

	const routedHarness = harness();
	let selectorCalls = 0;
	routedHarness.input
		.keyBy((value) => {
			selectorCalls += 1;
			return value.key;
		})
		.setParallelism(2)
		.reduce((previous, current) => ({
			key: previous.key,
			amount: previous.amount + current.amount,
		}));
	const routedOutput = await collect(
		routedHarness.registrations.at(-1).transform(
			records([
				{ key: "a", amount: 2 },
				{ key: "b", amount: 4 },
				{ key: "a", amount: 3 },
			]),
			context(),
		),
	);
	assert.equal(selectorCalls, 3);
	assert.deepEqual(
		routedOutput.map(({ value }) => value.amount).sort(),
		[2, 4, 5],
	);
});

test("stream wrapper rescalers cover rich, process, and async operators", async () => {
	const h = harness();
	const emptyState = {
		version: 1,
		entries: new Map(),
		descriptorKinds: new Map(),
	};
	const states = new Map([[undefined, emptyState]]);
	const keyedStates = new Map([
		[
			undefined,
			{
				version: 1,
				state: emptyState,
				timers: new Map(),
				currentWatermark: Number.NEGATIVE_INFINITY,
			},
		],
	]);
	const rescale = async (register, saved = states) => {
		register();
		const result = await h.registrations.at(-1).rescaleState({
			states: saved,
			oldParallelism: 1,
			newParallelism: 2,
			context: context(),
		});
		assert.equal(result.size, 2);
	};

	await rescale(() =>
		h.input.flatMapRich(() => ({ flatMap: (value) => [value] })),
	);
	await rescale(() => h.input.filterRich(() => ({ filter: () => true })));
	await rescale(() => h.input.process({ processElement() {} }));
	await rescale(
		() =>
			h.input
				.keyBy((value) => value.key)
				.mapRich(() => ({ map: (value) => value })),
		keyedStates,
	);
	await rescale(
		() =>
			h.input
				.keyBy((value) => value.key)
				.flatMapRich(() => ({ flatMap: (value) => [value] })),
		keyedStates,
	);
	await rescale(
		() =>
			h.input
				.keyBy((value) => value.key)
				.filterRich(() => ({ filter: () => true })),
		keyedStates,
	);

	const asyncState = {
		kind: "async-wait",
		version: 1,
		functionState: emptyState,
		pendingRecords: [{ value: { key: "async" }, timestamp: 0 }],
	};
	const asyncRegistration = () =>
		h.input.asyncWait(
			{
				asyncInvoke(_value, future) {
					future.complete([]);
				},
			},
			{ capacity: 1, timeoutMs: 10 },
		);
	asyncRegistration();
	const rescaledAsync = await h.registrations.at(-1).rescaleState({
		states: new Map([[undefined, asyncState]]),
		oldParallelism: 1,
		newParallelism: 2,
		context: context(),
	});
	assert.equal(rescaledAsync.size, 2);

	h.input
		.keyBy((value) => value.key)
		.asyncWait(
			{
				asyncInvoke(_value, future) {
					future.complete([]);
				},
			},
			{ capacity: 1, timeoutMs: 10 },
		);
	h.input
		.keyBy((value) => value.key)
		.asyncWait(
			() => ({
				asyncInvoke(_value, future) {
					future.complete([]);
				},
			}),
			{ capacity: 1, timeoutMs: 10 },
		);
	const rescaledKeyedAsync = await h.registrations.at(-1).rescaleState({
		states: new Map([[undefined, asyncState]]),
		oldParallelism: 1,
		newParallelism: 2,
		context: context(),
	});
	assert.equal(rescaledKeyedAsync.size, 2);
});

test("keyed watermark, sink, and rescale wrappers retain their routing metadata", async () => {
	const h = harness();
	const keyed = h.input.keyBy((value) => value.key).setParallelism(2);
	const stream = keyed.withWatermarks(
		WatermarkStrategy.forMonotonousTimestamps(),
	);
	const generator = h.registrations.at(-1);
	const routedInput = h.registrations.at(-2);
	assert.deepEqual(
		await collect(
			routedInput.transform(records([{ key: "x", at: 4 }]), context()),
		),
		records([{ key: "x", at: 4 }]),
	);
	assert.equal(generator.parallelism, 1);
	assert.deepEqual(h.calls.parallelism.at(-1), [3, 2]);
	assert.deepEqual(
		await collect(
			generator.transform(
				records([{ key: "x", at: 5 }]),
				context({
					restoredState: new Map(),
				}),
			),
		),
		[
			{ value: { key: "x", at: 5 }, timestamp: 0 },
			{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
		],
	);
	assert.equal(stream.nodeId, generator.parentNodeId + 1);

	const sink = keyed.sinkTo({ async write() {} }, "keyed-output");
	sink.setParallelism(2);
	assert.deepEqual(
		h.calls.sinks.map(({ name }) => name),
		["keyed-output"],
	);
	assert.deepEqual(h.calls.parallelism.at(-1), ["sink:1", 2]);
	const each = keyed.forEach(() => {}, "keyed-each");
	assert.ok(each instanceof DataStreamSink);
	const eachSink = h.calls.sinks.at(-1).sink;
	const writer = eachSink.createWriter({
		signal: new AbortController().signal,
	});
	assert.equal(await writer.write(records([1, 2])), 2);
	assert.deepEqual(
		await collect(h.registrations.at(-1).transform(records([1]), context())),
		[
			...records([1]),
			{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
		],
	);
});

test("single-parallelism keyed operators preserve distributed subtask context", async () => {
	const h = harness();
	h.input
		.keyBy((value) => value.key)
		.reduce((previous, current) => ({
			key: previous.key,
			amount: previous.amount + current.amount,
		}));
	const runtime = localWorkerRuntime(2);
	const output = await collect(
		h.registrations.at(-1).transform(
			records([
				{ key: "a", amount: 1 },
				{ key: "a", amount: 2 },
			]),
			context({ workerRuntime: runtime }),
		),
	);
	assert.equal(output.at(-1)?.value.amount, 3);
	await runtime.exchange.waitForExchanges();
});

test("DataStream async and process wrappers invoke object and factory functions", async () => {
	const h = harness();
	h.input.asyncWait(
		{
			asyncInvoke(value, future) {
				future.complete([`async:${value}`]);
			},
		},
		{ capacity: 2, timeoutMs: 100 },
		"async-object",
	);
	const asyncObject = h.registrations.at(-1);
	assert.deepEqual(
		await collect(asyncObject.transform(records(["a"]), context())),
		[{ value: "async:a", timestamp: 0 }],
	);
	assert.ok(asyncObject.rescaleState);

	let factoryCalls = 0;
	h.input.asyncWait(
		() => ({
			asyncInvoke(value, future) {
				factoryCalls += 1;
				future.complete([`factory:${value}`]);
			},
		}),
		{ capacity: 1, timeoutMs: 100 },
	);
	assert.deepEqual(
		await collect(h.registrations.at(-1).transform(records(["b"]), context())),
		[{ value: "factory:b", timestamp: 0 }],
	);
	assert.equal(factoryCalls, 1);

	h.input.process(
		{
			processElement(value, callback, output) {
				output.collect({ value, timestamp: callback.timestamp() });
			},
		},
		"process-object",
	);
	assert.deepEqual(
		await collect(h.registrations.at(-1).transform(records(["c"]), context())),
		[{ value: { value: "c", timestamp: 0 }, timestamp: 0 }],
	);

	let processFactoryCalls = 0;
	h.input.process(() => ({
		processElement(value, _callback, output) {
			processFactoryCalls += 1;
			output.collect(value.toUpperCase());
		},
	}));
	assert.deepEqual(
		await collect(h.registrations.at(-1).transform(records(["d"]), context())),
		[{ value: "D", timestamp: 0 }],
	);
	assert.equal(processFactoryCalls, 1);

	h.input.keyBy((value) => value.key).sinkTo({ async write() {} });
	assert.equal(h.calls.sinks.at(-1).name, "Keyed Sink");
});

test("connected, keyed-connected, and broadcast wrappers execute their public APIs", async () => {
	const h = harness();
	const right = h.environment.stream(3);
	h.input.connect(right).process({
		processElement1(value, _callback, output) {
			output.collect(`left:${value}`);
		},
		processElement2(value, _callback, output) {
			output.collect(`right:${value}`);
		},
	});
	let output = await collect(
		h.registrations
			.at(-1)
			.transform([records(["a"]), records(["b"])], context()),
	);
	assert.deepEqual(
		output.filter((element) => !element.kind).map(({ value }) => value),
		["left:a", "right:b"],
	);

	const keyed = h.input.connect(right).keyBy(
		(value) => value.key,
		(value) => value.key,
	);
	keyed.map(() => ({
		map1: (value) => `keyed-left:${value.key}`,
		map2: (value) => `keyed-right:${value.key}`,
	}));
	output = await collect(
		h.registrations
			.at(-1)
			.transform([records([{ key: "a" }]), records([{ key: "b" }])], context()),
	);
	assert.deepEqual(
		output.filter((element) => !element.kind).map(({ value }) => value),
		["keyed-left:a", "keyed-right:b"],
	);
	keyed.map({
		map1: (value) => `direct-keyed-left:${value.key}`,
		map2: (value) => `direct-keyed-right:${value.key}`,
	});
	output = await collect(
		h.registrations
			.at(-1)
			.transform(
				[records([{ key: "direct-left" }]), records([{ key: "direct-right" }])],
				context(),
			),
	);
	assert.deepEqual(
		output.filter((element) => !element.kind).map(({ value }) => value),
		["direct-keyed-left:direct-left", "direct-keyed-right:direct-right"],
	);
	keyed.flatMap({
		flatMap1(value, collector) {
			collector.collect(value.key);
			collector.collect(`${value.key}!`);
		},
		flatMap2(value, collector) {
			collector.collect(value.key.toUpperCase());
		},
	});
	output = await collect(
		h.registrations
			.at(-1)
			.transform([records([{ key: "c" }]), records([{ key: "d" }])], context()),
	);
	assert.deepEqual(
		output.filter((element) => !element.kind).map(({ value }) => value),
		["c", "c!", "D"],
	);

	let connectedFactoryCalls = 0;
	h.input.connect(right).flatMap(() => {
		connectedFactoryCalls += 1;
		return {
			flatMap1: (value, collector) =>
				collector.collect(`factory-left:${value}`),
			flatMap2: (value, collector) =>
				collector.collect(`factory-right:${value}`),
		};
	});
	output = await collect(
		h.registrations
			.at(-1)
			.transform([records(["x"]), records(["y"])], context()),
	);
	assert.deepEqual(
		output.filter((element) => !element.kind).map(({ value }) => value),
		["factory-left:x", "factory-right:y"],
	);
	assert.equal(connectedFactoryCalls, 1);

	let connectedProcessFactoryCalls = 0;
	h.input.connect(right).process(() => {
		connectedProcessFactoryCalls += 1;
		return {
			processElement1(value, _callback, collector) {
				collector.collect(`factory-process-left:${value}`);
			},
			processElement2(value, _callback, collector) {
				collector.collect(`factory-process-right:${value}`);
			},
		};
	});
	output = await collect(
		h.registrations
			.at(-1)
			.transform([records(["x"]), records(["y"])], context()),
	);
	assert.deepEqual(
		output.filter((element) => !element.kind).map(({ value }) => value),
		["factory-process-left:x", "factory-process-right:y"],
	);
	assert.equal(connectedProcessFactoryCalls, 1);

	keyed.map(() => ({
		map1: (value) => `factory-keyed-left:${value.key}`,
		map2: (value) => `factory-keyed-right:${value.key}`,
	}));
	output = await collect(
		h.registrations
			.at(-1)
			.transform([records([{ key: "g" }]), records([{ key: "h" }])], context()),
	);
	assert.deepEqual(
		output.filter((element) => !element.kind).map(({ value }) => value),
		["factory-keyed-left:g", "factory-keyed-right:h"],
	);

	keyed.flatMap(() => ({
		flatMap1: (value, collector) =>
			collector.collect(`factory-keyed-flat-left:${value.key}`),
		flatMap2: (value, collector) =>
			collector.collect(`factory-keyed-flat-right:${value.key}`),
	}));
	output = await collect(
		h.registrations
			.at(-1)
			.transform([records([{ key: "i" }]), records([{ key: "j" }])], context()),
	);
	assert.deepEqual(
		output.filter((element) => !element.kind).map(({ value }) => value),
		["factory-keyed-flat-left:i", "factory-keyed-flat-right:j"],
	);

	keyed.process({
		processElement1(value, callback, collector) {
			collector.collect([callback.getCurrentKey(), value.key]);
		},
		processElement2(value, callback, collector) {
			collector.collect([callback.getCurrentKey(), value.key]);
		},
	});
	const keyedProcessRegistration = h.registrations.at(-1);
	assert.deepEqual(
		keyedProcessRegistration.inputDistributions.map(({ keySelector }) =>
			keySelector({ key: "probe" }),
		),
		["probe", "probe"],
	);
	const checkpoint = {
		kind: "checkpoint",
		checkpointId: 4n,
		states: new Map(),
	};
	output = await collect(
		keyedProcessRegistration.transform(
			[
				[{ value: { key: "e" }, timestamp: 0 }, checkpoint],
				[{ value: { key: "f" }, timestamp: 1 }, checkpoint],
			],
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !element.kind).map(({ value }) => value),
		[
			["e", "e"],
			["f", "f"],
		],
	);
	const savedKeyedState = output
		.find((element) => element.kind === "checkpoint")
		?.states.values()
		.next().value;
	assert.ok(savedKeyedState);
	assert.equal(
		(
			await keyedProcessRegistration.rescaleState({
				states: new Map([[undefined, savedKeyedState]]),
				oldParallelism: 1,
				newParallelism: 2,
				context: context(),
			})
		).size,
		2,
	);

	const descriptor = new MapStateDescriptor("broadcast-settings");
	const broadcast = h.input.broadcast(descriptor);
	h.input.connect(broadcast).process(() => ({
		processElement(value, callback, collector) {
			collector.collect(
				`regular:${value}:${callback.getBroadcastState(descriptor).get("enabled")}`,
			);
		},
		processBroadcastElement(value, callback, collector) {
			callback.getBroadcastState(descriptor).put("enabled", value);
			collector.collect(`setting:${value}`);
		},
	}));
	output = await collect(
		h.registrations
			.at(-1)
			.transform([records(["row"]), records([true])], context()),
	);
	assert.ok(output.some((element) => element.value === "setting:true"));
	const regularBroadcastRegistration = h.registrations.at(-1);
	assert.equal(
		(
			await regularBroadcastRegistration.rescaleState({
				states: new Map([[undefined, new OperatorStateBackend().snapshot()]]),
				oldParallelism: 1,
				newParallelism: 2,
			})
		).size,
		2,
	);

	const keyedBroadcast = h.input
		.keyBy((value) => value.key)
		.setParallelism(2)
		.connect(broadcast);
	assert.throws(
		() =>
			keyedBroadcast.process({
				processElement() {},
				processBroadcastElement() {},
			}),
		/created by a factory/u,
	);
	keyedBroadcast.process(() => ({
		processElement(_value, callback, collector) {
			collector.collect(
				`keyed:${callback.getCurrentKey()}:${callback.getBroadcastState(descriptor).get("enabled")}`,
			);
		},
		processBroadcastElement(value, callback) {
			callback.getBroadcastState(descriptor).put("enabled", value);
		},
	}));
	output = await collect(
		h.registrations.at(-1).transform(
			[
				[
					...records([{ key: "x" }]),
					{ kind: "checkpoint", checkpointId: 9n, states: new Map() },
				],
				[
					...records([false]),
					{ kind: "checkpoint", checkpointId: 9n, states: new Map() },
				],
			],
			context(),
		),
	);
	assert.ok(output.some((element) => element.value?.startsWith("keyed:x:")));
	assert.equal(h.registrations.at(-1).parallelism, 2);
	const keyedBroadcastRegistration = h.registrations.at(-1);
	const checkpointState = output
		.find((element) => element.kind === "checkpoint" && element.states.size > 0)
		?.states.values()
		.next().value;
	assert.ok(checkpointState);
	assert.equal(
		(
			await keyedBroadcastRegistration.rescaleState({
				states: new Map([[undefined, checkpointState]]),
				oldParallelism: 1,
				newParallelism: 2,
			})
		).size,
		2,
	);

	h.input
		.keyBy((value) => value.key)
		.connect(broadcast)
		.process({
			processElement(value, _callback, collector) {
				collector.collect(`direct-keyed:${value.key}`);
			},
			processBroadcastElement() {},
		});
	output = await collect(
		h.registrations
			.at(-1)
			.transform([records([{ key: "direct" }]), records([true])], context()),
	);
	assert.ok(output.some((element) => element.value === "direct-keyed:direct"));
});

test("keyed broadcast callbacks expose managed state, timers, and side outputs", async () => {
	const h = harness();
	const broadcastDescriptor = new MapStateDescriptor("broadcast-runtime");
	const keyedState = new ValueStateDescriptor("keyed-runtime-count", 0);
	const tag = new OutputTag("keyed-broadcast-events");
	const callbacks = [];
	h.input
		.keyBy((value) => value.key)
		.connect(h.input.broadcast(broadcastDescriptor))
		.process(() => ({
			open(runtime) {
				runtime.getMetricGroup();
				callbacks.push(["open"]);
			},
			processElement(value, context, output) {
				const broadcastState = context.getBroadcastState(broadcastDescriptor);
				callbacks.push([
					"element",
					context.getCurrentKey(),
					context.timestamp(),
					context.currentWatermark(),
					context.currentProcessingTime() > 0,
					broadcastState.contains("enabled"),
					[...broadcastState.entries()],
					[...broadcastState.keys()],
					[...broadcastState.values()],
					broadcastState.isEmpty(),
				]);
				context.timerService().registerEventTimeTimer(2);
				output.collect(value.value);
				context.output(tag, { kind: "element", key: context.getCurrentKey() });
			},
			async processBroadcastElement(value, context, output) {
				context.getBroadcastState(broadcastDescriptor).put("enabled", value);
				await context.applyToKeyedState(keyedState, async (_key, state) => {
					state.update((state.value() ?? 0) + 1);
				});
				output.collect("broadcast");
				context.output(tag, { kind: "broadcast" });
			},
			onTimer(timestamp, context, output) {
				const broadcastState = context.getBroadcastState(broadcastDescriptor);
				callbacks.push([
					"timer",
					timestamp,
					context.timestamp(),
					context.currentProcessingTime() > 0,
					context.timeDomain,
					context.getCurrentKey(),
					context.currentWatermark(),
					broadcastState.get("enabled"),
					broadcastState.contains("enabled"),
					broadcastState.isEmpty(),
				]);
				output.collect("timer");
				context.output(tag, { kind: "timer" });
			},
			close() {
				callbacks.push(["close"]);
			},
		}));

	const registration = h.registrations.at(-1);
	const output = await collect(
		registration.transform(
			[records([{ key: "k", value: "row" }]), records([true])],
			context(),
		),
	);
	assert.ok(callbacks.some(([kind]) => kind === "element"));
	assert.ok(callbacks.some(([kind]) => kind === "open"));
	assert.ok(
		callbacks.some(
			([kind, timestamp, callbackTimestamp, processingTime, domain]) =>
				kind === "timer" &&
				timestamp === 2 &&
				callbackTimestamp === 2 &&
				processingTime &&
				domain === "event-time",
		),
	);
	assert.deepEqual(callbacks.at(-1), ["close"]);
	assert.ok(output.some((element) => element.value === "broadcast"));
	assert.ok(output.some((element) => element.value === "timer"));
	assert.equal(
		output.filter((element) => element.kind === "side-output").length,
		3,
	);
});

test("window API overloads validate options and run aggregate and process callbacks", async () => {
	const h = harness();
	assert.throws(() => h.input.windowTumbling(0), /positive safe integer/u);
	assert.throws(() => h.input.windowSliding(10, 0), /positive safe integer/u);
	assert.throws(() => h.input.windowSession(0), /Session gap/u);
	const global = h.input.windowTumbling(10);
	assert.throws(
		() => global.setParallelism(2),
		/Global windows require parallelism 1/u,
	);
	assert.throws(() => global.allowedLateness(-1), /non-negative safe integer/u);
	assert.throws(
		() =>
			h.input
				.keyBy((value) => value.key)
				.windowTumbling(10)
				.setParallelism(2)
				.process({ process() {} }),
		/Parallel window process functions/u,
	);

	const keyedWindow = h.input.keyBy((value) => value.key).windowTumbling(10);
	assert.throws(
		() => keyedWindow.allowedLateness(1.5),
		/non-negative safe integer/u,
	);
	keyedWindow.allowedLateness(5).sideOutputLateData(new OutputTag("late"));
	const directProcessor = {
		process(key, callback, values, output) {
			output.collect({ key, window: callback.window(), values: [...values] });
		},
	};
	keyedWindow.reduce(
		(left, right) => left + right.value,
		directProcessor,
		"reduce-process",
	);
	const reduceRegistration = h.registrations.at(-1);
	const reduced = await collect(
		reduceRegistration.transform(
			[
				{ value: { key: "a", value: 2 }, timestamp: 1 },
				{ kind: "watermark", timestamp: 9 },
			],
			context(),
		),
	);
	assert.ok(reduced.some((element) => element.value?.values?.[0]?.value === 2));
	assert.ok(reduceRegistration.name.includes("reduce-process"));

	const aggregate = {
		createAccumulator: () => 0,
		add: (value, accumulator) => value.amount + accumulator,
		merge: (left, right) => left + right,
		getResult: (accumulator) => accumulator,
	};
	const aggregateWindow = h.input
		.keyBy((value) => value.key)
		.windowSliding(10, 5);
	aggregateWindow.aggregate(aggregate, "aggregate-only");
	const aggregateRegistration = h.registrations.at(-1);
	const aggregated = await collect(
		aggregateRegistration.transform(
			[
				{ value: { key: "k", amount: 4 }, timestamp: 1 },
				{ kind: "watermark", timestamp: 9 },
			],
			context(),
		),
	);
	assert.ok(aggregated.some((element) => element.value === 4));
	assert.ok(aggregateRegistration.name.includes("aggregate-only"));

	h.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.sideOutputLateData(new OutputTag("aggregate-late"))
		.aggregate(aggregate);
	const lateAggregateRegistration = h.registrations.at(-1);
	const lateAggregateOutput = await collect(
		lateAggregateRegistration.transform(
			[
				{ kind: "watermark", timestamp: 9 },
				{ value: { key: "k", amount: 1 }, timestamp: 1 },
			],
			context(),
		),
	);
	assert.deepEqual(
		lateAggregateOutput.find((element) => element.kind === "side-output"),
		{
			kind: "side-output",
			tagId: "aggregate-late",
			value: { key: "k", amount: 1 },
			timestamp: 1,
		},
	);

	h.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.aggregate(aggregate);
	const defaultAggregate = h.registrations.at(-1);
	assert.ok(defaultAggregate.name.includes("Window Aggregate"));

	h.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.process({
			process() {},
		});
	assert.ok(h.registrations.at(-1).name.includes("Window Process Function"));
	h.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.sideOutputLateData(new OutputTag("window-process-late"))
		.process({ process() {} });
	assert.ok(
		h.registrations.at(-1).name.includes("late-tag=window-process-late"),
	);
	h.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.sideOutputLateData(new OutputTag("window-aggregate-late"))
		.aggregate(aggregate, { process() {} });
	assert.ok(
		h.registrations.at(-1).name.includes("late-tag=window-aggregate-late"),
	);
	h.input
		.keyBy((value) => value.key)
		.windowTumblingProcessingTime(10)
		.process({
			process() {},
		});
	assert.ok(
		h.registrations
			.at(-1)
			.name.includes("Processing Time Window Process Function"),
	);

	const processWindow = h.input.keyBy((value) => value.key).windowTumbling(10);
	assert.throws(() => processWindow.setParallelism(0), /parallelism/u);
	const stateDescriptor = new ValueStateDescriptor("count", 0);
	processWindow.process(
		() => ({
			open(backend) {
				backend.getState(stateDescriptor);
			},
			process(key, callback, values, output) {
				const state = callback.windowState().getState(stateDescriptor);
				state.update((state.value() ?? 0) + [...values].length);
				output.collect({ key, count: state.value() });
			},
			clear(callback) {
				callback.windowState().getState(stateDescriptor).clear();
			},
			close() {},
		}),
		"process-window",
	);
	const processRegistration = h.registrations.at(-1);
	const processed = await collect(
		processRegistration.transform(
			[
				{ value: { key: "k", amount: 7 }, timestamp: 2 },
				{ kind: "watermark", timestamp: 9 },
				{ kind: "watermark", timestamp: 10 },
			],
			context(),
		),
	);
	assert.ok(processed.some((element) => element.value?.count === 1));
	assert.ok(processRegistration.name.includes("process-window"));

	const processing = h.input.windowTumblingProcessingTime(1);
	assert.throws(
		() => processing.allowedLateness(1),
		/do not use allowed lateness/u,
	);
	assert.throws(
		() => processing.sideOutputLateData(new OutputTag("late")),
		/do not produce late records/u,
	);
	h.input.windowSessionProcessingTime((value) => value.gap);
	h.input.keyBy((value) => value.key).windowSlidingProcessingTime(10, 5);
	h.input.keyBy((value) => value.key).windowSessionProcessingTime(5);
	assert.equal(h.registrations.length, 9);
});

test("keyed aggregate overloads support numeric and comparable selectors", async () => {
	const h = harness();
	const keyedNumbers = h.input.keyBy((value) => value % 2);

	keyedNumbers.sum();
	const sumOutput = await collect(
		h.registrations.at(-1).transform(records([2, 4, 3]), context()),
	);
	assert.deepEqual(
		sumOutput.map(({ value }) => value),
		[2, 6, 3],
	);
	assert.ok(h.registrations.at(-1).name.includes("Keyed Sum"));

	keyedNumbers.sum("named sum");
	assert.equal(h.registrations.at(-1).name, "named sum");

	const total = h.input
		.keyBy((value) => value.key)
		.sum(
			(value) => value.amount,
			(value, amount) => ({ ...value, amount }),
			"record sum",
		);
	const totalOutput = await collect(
		h.registrations.at(-1).transform(
			records([
				{ key: "a", amount: 2 },
				{ key: "a", amount: 5 },
			]),
			context(),
		),
	);
	assert.equal(total.nodeId, 4);
	assert.equal(totalOutput.at(-1)?.value.amount, 7);

	h.input.keyBy((value) => value % 2).min();
	const minimumOutput = await collect(
		h.registrations.at(-1).transform(records([8, 2, 7]), context()),
	);
	assert.deepEqual(
		minimumOutput.map(({ value }) => value),
		[8, 2, 7],
	);

	const maximum = h.input
		.keyBy((value) => value.key)
		.max(
			(value) => value.rank,
			(value, rank) => ({ ...value, rank }),
			"record max",
		);
	const maximumOutput = await collect(
		h.registrations.at(-1).transform(
			records([
				{ key: "a", rank: 4 },
				{ key: "a", rank: 9 },
			]),
			context(),
		),
	);
	assert.equal(maximum.nodeId, 6);
	assert.equal(maximumOutput.at(-1)?.value.rank, 9);

	assert.throws(() => keyedNumbers.sum((value) => value), /updater function/u);
	assert.throws(
		() => keyedNumbers.sum(undefined, () => 1),
		/numeric selector/u,
	);
	assert.throws(() => keyedNumbers.min((value) => value), /updater function/u);
	assert.throws(
		() => keyedNumbers.max(undefined, () => 1),
		/requires a selector/u,
	);

	keyedNumbers.min("named min");
	assert.equal(h.registrations.at(-1).name, "named min");
	keyedNumbers.max("named max");
	assert.equal(h.registrations.at(-1).name, "named max");
});

test("keyed comparisons support strings, bigint, dates, and stable tie selection", async () => {
	const run = async (build, values) => {
		const h = harness();
		const stream = h.input.keyBy((value) => value.group);
		build(stream);
		return collect(
			h.registrations.at(-1).transform(records(values), context()),
		);
	};

	const strings = await run(
		(stream) => stream.minBy((value) => value.rank),
		[
			{ group: "g", rank: "z", id: "first" },
			{ group: "g", rank: "a", id: "minimum" },
			{ group: "g", rank: "a", id: "tie" },
		],
	);
	assert.equal(strings.at(-1).value.id, "minimum");

	const latestTie = await run(
		(stream) => stream.maxBy((value) => value.rank, false),
		[
			{ group: "g", rank: 4n, id: "first" },
			{ group: "g", rank: 4n, id: "tie" },
		],
	);
	assert.equal(latestTie.at(-1).value.id, "tie");

	const dates = await run(
		(stream) => stream.minBy((value) => value.date),
		[
			{ group: "g", date: new Date(20), id: "later" },
			{ group: "g", date: new Date(10), id: "earlier" },
		],
	);
	assert.equal(dates.at(-1).value.id, "earlier");

	await assert.rejects(
		run(
			(stream) => stream.minBy((value) => value.rank),
			[
				{ group: "g", rank: new Date(10) },
				{ group: "g", rank: 10 },
			],
		),
		/matching types/u,
	);
	await assert.rejects(
		run(
			(stream) => stream.maxBy((value) => value.rank),
			[
				{ group: "g", rank: new Date(Number.NaN) },
				{ group: "g", rank: new Date(10) },
			],
		),
		/valid dates/u,
	);
});

test("window function buffers merge sessions and survive checkpoint restore", async () => {
	const h = harness();
	h.input
		.keyBy((value) => value.key)
		.windowSession((value) => value.gap)
		.process({
			process(_key, _callback, values, output) {
				output.collect(values.map((value) => value.label));
			},
		});
	const sessionRegistration = h.registrations.at(-1);
	const merged = await collect(
		sessionRegistration.transform(
			[
				{ value: { key: "a", label: "first", gap: 5 }, timestamp: 1 },
				{ value: { key: "a", label: "second", gap: 5 }, timestamp: 4 },
			],
			context(),
		),
	);
	assert.deepEqual(
		merged.filter((element) => !element.kind).map(({ value }) => value),
		[["first", "second"]],
	);

	const restoreHarness = harness();
	restoreHarness.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.process({
			process(_key, _callback, values, output) {
				output.collect(values.map((value) => value.label));
			},
		});
	const registration = restoreHarness.registrations.at(-1);
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const checkpointOutput = await collect(
		registration.transform(
			[
				{ value: { key: "b", label: "one" }, timestamp: 1 },
				{ value: { key: "b", label: "two" }, timestamp: 2 },
				{ value: { key: "b", label: "three" }, timestamp: 3 },
				{ value: { key: "b", label: "four" }, timestamp: 4 },
				barrier,
			],
			context(),
		),
	);
	const saved = checkpointOutput.find(
		(element) => element.kind === "checkpoint",
	);
	assert.ok(saved);
	const restoredState = saved.states.get("operator:2");
	assert.ok(restoredState);

	const restoredOutput = await collect(
		registration.transform(
			[
				{ value: { key: "b", label: "five" }, timestamp: 5 },
				{ kind: "watermark", timestamp: 9 },
			],
			context({ restoredState: new Map([["operator:2", restoredState]]) }),
		),
	);
	assert.deepEqual(
		restoredOutput.filter((element) => !element.kind).map(({ value }) => value),
		[["one", "two", "three", "four", "five"]],
	);
});

test("keyed process and window APIs execute their configured transforms", async () => {
	const h = harness();
	const keyed = h.input.keyBy((value) => value.key);
	const processed = keyed.process({
		processElement(value, callback, output) {
			output.collect({ key: callback.key, value: value.amount });
		},
	});
	const processRegistration = h.registrations.at(-1);
	const barrier = { kind: "checkpoint", checkpointId: 2n, states: new Map() };
	const processOutput = await collect(
		processRegistration.transform(
			[...records([{ key: "a", amount: 3 }]), barrier],
			context(),
		),
	);
	assert.equal(processed.nodeId, 2);
	assert.deepEqual(
		processOutput
			.filter(({ value }) => value !== undefined)
			.map(({ value }) => value),
		[{ key: "a", value: 3 }],
	);
	assert.equal(h.calls.keyedState.at(-1), 2);
	const processSnapshot = processOutput
		.find((element) => element.kind === "checkpoint")
		?.states.get("operator:2");
	assert.ok(processSnapshot);
	assert.equal(
		(
			await processRegistration.rescaleState({
				states: new Map([[undefined, processSnapshot]]),
				oldParallelism: 1,
				newParallelism: 2,
				context: context(),
			})
		).size,
		2,
	);
	assert.throws(
		() => keyed.setParallelism(2).process({ processElement() {} }),
		/created by a factory/u,
	);

	const tumbling = h.input.keyBy((value) => value.key).windowTumbling(10);
	tumbling.reduce((left, right) => ({
		key: left.key,
		amount: left.amount + right.amount,
	}));
	const tumblingOutput = await collect(
		h.registrations.at(-1).transform(
			[
				{ value: { key: "a", amount: 2 }, timestamp: 1 },
				{ value: { key: "a", amount: 5 }, timestamp: 2 },
				{ kind: "watermark", timestamp: 9 },
			],
			context(),
		),
	);
	assert.ok(tumblingOutput.some((element) => element.value?.amount === 7));

	const sliding = h.input
		.keyBy((value) => value.key)
		.windowSlidingProcessingTime(10, 5);
	sliding.reduce((left, right) => left + right.amount);
	const slidingOutput = await collect(
		h.registrations.at(-1).transform(
			[
				{ value: { key: "a", amount: 6 }, timestamp: 1 },
				{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
			],
			context(),
		),
	);
	assert.ok(slidingOutput.some((element) => element.kind === "watermark"));

	const session = h.input
		.keyBy((value) => value.key)
		.windowSessionProcessingTime((value) => value.gap);
	session.reduce((left, right) => left + right.amount);
	const sessionOutput = await collect(
		h.registrations.at(-1).transform(
			[
				{ value: { key: "a", amount: 4, gap: 5 }, timestamp: 1 },
				{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
			],
			context(),
		),
	);
	assert.ok(sessionOutput.some((element) => element.kind === "watermark"));

	const count = h.input.keyBy((value) => value.key).countWindow(2, 1);
	count.reduce((left, right) => ({
		key: left.key,
		amount: left.amount + right.amount,
	}));
	const countOutput = await collect(
		h.registrations.at(-1).transform(
			records([
				{ key: "a", amount: 2 },
				{ key: "a", amount: 5 },
			]),
			context(),
		),
	);
	assert.equal(countOutput.at(-1)?.value.amount, 7);
});

test("time window aggregate overload runs the aggregate process callback", async () => {
	const h = harness();
	const window = h.input.keyBy((value) => value.key).windowTumbling(10);
	window.aggregate(
		{
			createAccumulator: () => 0,
			add: (value, accumulator) => accumulator + value.amount,
			merge: (left, right) => left + right,
			getResult: (accumulator) => accumulator,
		},
		{
			process(key, callback, values, output) {
				output.collect({ key, end: callback.window().end, total: values[0] });
			},
		},
		"aggregate process",
	);
	const registration = h.registrations.at(-1);
	const output = await collect(
		registration.transform(
			[
				{ value: { key: "a", amount: 6 }, timestamp: 1 },
				{ kind: "watermark", timestamp: 9 },
			],
			context(),
		),
	);
	assert.ok(
		output.some(
			(element) => element.value?.total === 6 && element.value?.end === 10,
		),
	);
	assert.ok(registration.name.startsWith("aggregate process [tumbling:10:0;"));
});

test("window process checkpoints rescale global and per-window managed state", async () => {
	const h = harness();
	const globalDescriptor = new ValueStateDescriptor("global-count", 0);
	const windowDescriptor = new ListStateDescriptor("window-values");
	h.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.allowedLateness(5)
		.process(() => ({
			open(state) {
				state.getState(globalDescriptor);
			},
			process(key, callback, values, output) {
				const global = callback.globalState().getState(globalDescriptor);
				global.update((global.value() ?? 0) + 1);
				callback
					.windowState()
					.getListState(windowDescriptor)
					.add(values[0].value);
				output.collect({ key, count: global.value() });
			},
		}));
	const registration = h.registrations.at(-1);
	const barrier = { kind: "checkpoint", checkpointId: 3n, states: new Map() };
	const output = await collect(
		registration.transform(
			[
				{ value: { key: "a", value: 8 }, timestamp: 1 },
				{ kind: "watermark", timestamp: 10 },
				barrier,
			],
			context(),
		),
	);
	assert.ok(output.some((element) => element.value?.count === 1));
	const checkpoint = output
		.find((element) => element.kind === "checkpoint")
		?.states.get("operator:2");
	assert.ok(checkpoint);
	assert.equal(checkpoint.globalState.entries.size, 1);
	assert.equal(checkpoint.windowState.entries.size, 1);

	const rescaled = await registration.rescaleState({
		states: new Map([[undefined, checkpoint]]),
		oldParallelism: 1,
		newParallelism: 2,
		context: context(),
		oldMaxParallelism: 128,
		newMaxParallelism: 128,
	});
	assert.deepEqual([...rescaled.keys()], [0, 1]);
	assert.equal(
		[...rescaled.values()].reduce(
			(count, state) => count + state.globalState.entries.size,
			0,
		),
		1,
	);
	assert.equal(
		[...rescaled.values()].reduce(
			(count, state) => count + state.windowState.entries.size,
			0,
		),
		1,
	);
	const emptyState = (kind) => ({
		version: 1,
		entries: new Map(),
		descriptorKinds: new Map([["shared", kind]]),
	});
	const inconsistentSnapshots = new Map([
		[
			0,
			{
				version: 2,
				windows: new Map(),
				currentWatermark: 10,
				globalState: emptyState("value"),
				windowState: emptyState("list"),
			},
		],
		[
			1,
			{
				version: 2,
				windows: new Map(),
				currentWatermark: 10,
				globalState: emptyState("list"),
				windowState: emptyState("list"),
			},
		],
	]);
	assert.throws(
		() =>
			registration.rescaleState({
				states: inconsistentSnapshots,
				oldParallelism: 2,
				newParallelism: 2,
				context: context(),
				oldMaxParallelism: 128,
				newMaxParallelism: 128,
			}),
		/inconsistent descriptor kinds/u,
	);
});

test("window edge paths rebuild deadlines, process controls, and handle terminal input", async () => {
	const h = harness();
	h.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.reduce((left, right) => left + right.amount);
	const registration = h.registrations.at(-1);
	const barrier = { kind: "checkpoint", checkpointId: 12n, states: new Map() };
	const first = await collect(
		registration.transform(
			[{ value: { key: "k", amount: 2 }, timestamp: 1 }, barrier],
			context(),
		),
	);
	const checkpoint = first
		.find((element) => element.kind === "checkpoint")
		?.states.get("operator:2");
	assert.ok(checkpoint);
	const [token, entry] = checkpoint.windows.entries().next().value;
	const staleDeadlineState = {
		...checkpoint,
		windows: new Map([
			[
				token,
				{
					...entry,
					windows: new Map([
						[
							0,
							{
								end: 8,
								value: 2,
								fired: false,
							},
						],
					]),
				},
			],
		]),
	};
	await collect(
		registration.transform(
			[
				{ value: { key: "k", amount: 3 }, timestamp: 2 },
				{ kind: "watermark", timestamp: 9 },
			],
			context({ restoredState: new Map([["operator:2", staleDeadlineState]]) }),
		),
	);

	const sessionHarness = harness();
	sessionHarness.input
		.keyBy((value) => value.key)
		.windowSession(5)
		.reduce((left, right) => left + right.value);
	const sessionOutput = await collect(
		sessionHarness.registrations.at(-1).transform(
			[
				{ value: { key: "k", value: 1, gap: 5 }, timestamp: 20 },
				{ value: { key: "k", value: 3, gap: 5 }, timestamp: 30 },
				{ value: { key: "k", value: 4, gap: 5 }, timestamp: 0 },
				{ value: { key: "k", value: 5, gap: 5 }, timestamp: 10 },
				{ value: { key: "k", value: 2, gap: 40 }, timestamp: 0 },
				{ kind: "watermark-status", status: "idle" },
				{ kind: "watermark", timestamp: 50 },
			],
			context(),
		),
	);
	assert.ok(
		sessionOutput.some((element) => element.kind === "watermark-status"),
	);

	const keyedReduceHarness = harness();
	keyedReduceHarness.input
		.keyBy((value) => value.key)
		.reduce((_left, right) => right);
	const keyedReduceControls = [
		{ kind: "watermark", timestamp: 6 },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "checkpoint", checkpointId: 14n, states: new Map() },
	];
	const reducedControls = await collect(
		keyedReduceHarness.registrations
			.at(-1)
			.transform(
				[...keyedReduceControls, ...records([{ key: "k", value: "row" }])],
				context(),
			),
	);
	assert.deepEqual(
		reducedControls.slice(0, 2),
		keyedReduceControls.slice(0, 2),
	);
	assert.equal(reducedControls[2]?.checkpointId, 14n);
	assert.ok(reducedControls[2]?.states.has("operator:2"));

	const fixedWindows = harness();
	fixedWindows.input
		.windowSliding(11, 10)
		.reduce((left, right) => left + right);
	const fixedWindowOutput = await collect(
		fixedWindows.registrations.at(-1).transform(
			[
				{ value: 9, timestamp: 9 },
				{
					kind: "checkpoint",
					checkpointId: 15n,
					states: new Map(),
					isTerminal: true,
				},
			],
			context(),
		),
	);
	const finalWindowResult = fixedWindowOutput.findIndex(
		(element) => element.value === 9,
	);
	const finalCheckpoint = fixedWindowOutput.findIndex(
		(element) => element.kind === "checkpoint" && element.isTerminal,
	);
	assert.ok(finalWindowResult >= 0);
	assert.ok(finalCheckpoint > finalWindowResult);

	const minTimestampWindows = harness();
	minTimestampWindows.input
		.windowSliding(2, 1)
		.reduce((left, right) => left + right);
	await collect(
		minTimestampWindows.registrations.at(-1).transform(
			[
				{ value: 1, timestamp: Number.MIN_SAFE_INTEGER },
				{
					kind: "checkpoint",
					checkpointId: 16n,
					states: new Map(),
					isTerminal: true,
				},
			],
			context(),
		),
	);

	const reorderingDeadlines = harness();
	reorderingDeadlines.input
		.keyBy((value) => value.key)
		.windowSession((value) => value.gap)
		.allowedLateness(50)
		.reduce((left, right) => ({
			gap: Math.max(left.gap, right.gap),
			value: left.value + right.value,
		}));
	const reorderedSessionWindows = await collect(
		reorderingDeadlines.registrations.at(-1).transform(
			[
				{ value: { key: "k", gap: 13, value: 1 }, timestamp: 10 },
				{ value: { key: "k", gap: 3, value: 1 }, timestamp: 73 },
				{ value: { key: "k", gap: 15, value: 1 }, timestamp: 32 },
				{ value: { key: "k", gap: 4, value: 1 }, timestamp: 51 },
				{ value: { key: "k", gap: 7, value: 1 }, timestamp: 70 },
				{ value: { key: "k", gap: 14, value: 1 }, timestamp: 6 },
				{ value: { key: "k", gap: 6, value: 1 }, timestamp: 67 },
				{ kind: "watermark", timestamp: 200 },
			],
			context(),
		),
	);
	assert.deepEqual(
		reorderedSessionWindows
			.filter((element) => !("kind" in element))
			.map(({ value }) => value.value),
		[2, 1, 1, 3],
	);

	const processingHarness = harness();
	processingHarness.input
		.keyBy((value) => value.key)
		.windowTumblingProcessingTime(5)
		.reduce((left, right) => left + right.value);
	const processingRegistration = processingHarness.registrations.at(-1);
	const processingRescaled = processingRegistration.rescaleState({
		states: new Map([
			[
				undefined,
				{
					version: 2,
					windows: new Map(),
					currentWatermark: 5,
				},
			],
		]),
		oldParallelism: 1,
		newParallelism: 2,
		context: context(),
		oldMaxParallelism: 128,
		newMaxParallelism: 128,
	});
	assert.equal(processingRescaled.get(0)?.currentWatermark, 5);
	assert.equal(processingRescaled.get(1)?.currentWatermark, 5);
	const terminal = {
		kind: "checkpoint",
		checkpointId: 13n,
		states: new Map(),
		isTerminal: true,
	};
	await assert.rejects(
		collect(
			processingRegistration.transform(
				[terminal, { value: { key: "k", value: 1 }, timestamp: undefined }],
				context(),
			),
		),
		/after its terminal checkpoint/u,
	);

	let inputPosition = 0;
	const failedInput = {
		[Symbol.asyncIterator]() {
			return {
				next() {
					if (inputPosition++ === 0) {
						return Promise.resolve({
							done: false,
							value: { value: { key: "k", value: 1 }, timestamp: undefined },
						});
					}
					return Promise.reject(new Error("processing input failed"));
				},
				async return() {
					throw new Error("iterator return failed");
				},
			};
		},
	};
	await assert.rejects(
		collect(processingRegistration.transform(failedInput, context())),
		/processing input failed/u,
	);
});

test("connected input distributions carry custom partitioners through wrappers", () => {
	const h = harness();
	const left = h.input.partitionCustom(
		() => 0,
		(value) => value,
	);
	const right = h.environment.stream(3).partitionCustom(
		() => 0,
		(value) => value,
	);
	left.connect(right).map({ map1: (value) => value, map2: (value) => value });
	assert.equal(
		h.registrations.at(-1).inputDistributions[0].partitioner.kind,
		"custom",
	);
	assert.equal(
		h.registrations.at(-1).inputDistributions[1].partitioner.kind,
		"custom",
	);

	const broadcastDescriptor = new MapStateDescriptor("partitioned-broadcast");
	left.connect(h.input.broadcast(broadcastDescriptor)).process({
		processElement() {},
		processBroadcastElement() {},
	});
	assert.equal(
		h.registrations.at(-1).inputDistributions[0].partitioner.kind,
		"custom",
	);

	const foreign = harness();
	assert.throws(
		() =>
			h.input.connect(foreign.input).keyBy(
				(value) => value,
				(value) => value,
			),
		/same execution environment/u,
	);
	assert.throws(
		() =>
			new KeyedBroadcastConnectedStreams(
				h.input.keyBy((value) => value),
				foreign.input.broadcast(new MapStateDescriptor("foreign-state")),
				(value) => value,
			),
		/same execution environment/u,
	);
	assert.throws(
		() =>
			new KeyedConnectedStreams(
				h.input,
				foreign.input,
				(value) => value,
				(value) => value,
			),
		/same execution environment/u,
	);
});

test("processing-time windows resume upstream watermarks until the terminal checkpoint", async () => {
	const h = harness();
	h.input.windowTumblingProcessingTime(5).reduce((left, right) => left + right);
	const { transform } = h.registrations.at(-1);
	const watermark = (timestamp) => ({ kind: "watermark", timestamp });
	const barrier = (checkpointId, isTerminal = false) => ({
		kind: "checkpoint",
		checkpointId,
		states: new Map(),
		isTerminal,
	});
	const [, saved] = await collect(
		transform([watermark(42), barrier(1n)], context()),
	);
	assert.equal(saved.states.get("operator:2").currentWatermark, 42);
	const resumed = await collect(
		transform(
			[
				watermark(10),
				watermark(42),
				barrier(2n),
				watermark(43),
				barrier(3n, true),
			],
			context({ restoredState: saved.states }),
		),
	);
	assert.deepEqual(
		resumed.map((element) =>
			element.kind === "checkpoint" ? element.checkpointId : element.timestamp,
		),
		[2n, 43, Infinity, 3n],
	);
	assert.equal(resumed[0].states.get("operator:2").currentWatermark, 42);
	const terminal = resumed[3];
	assert.equal(terminal.states.get("operator:2").currentWatermark, Infinity);
	assert.deepEqual(
		await collect(
			transform([watermark(1)], context({ restoredState: terminal.states })),
		),
		[watermark(1), watermark(Infinity)],
	);
});

test("restored processing-time deadlines fire independently of the saved event time", async () => {
	const h = harness();
	const cleared = [];
	h.input
		.keyBy(() => "k")
		.windowTumblingProcessingTime(10)
		.reduce((left, right) => left + right, {
			process(key, callback, [value], output) {
				output.collect([key, value, callback.currentWatermark()]);
			},
			clear(callback) {
				cleared.push(callback.currentWatermark());
			},
		});
	const pending = {
		key: "k",
		windows: new Map([[0, { end: 10, value: 7, fired: false }]]),
	};
	const saved = {
		version: 2,
		currentWatermark: Number.MAX_SAFE_INTEGER,
		windows: new Map([[keyedValueToken("k"), pending]]),
	};
	const output = await collect(
		h.registrations
			.at(-1)
			.transform(
				[],
				context({ restoredState: new Map([["operator:2", saved]]) }),
			),
	);
	assert.deepEqual(output, [
		{ value: ["k", 7, Number.MAX_SAFE_INTEGER], timestamp: 9 },
		{ kind: "watermark", timestamp: Infinity },
	]);
	assert.deepEqual(cleared, [Number.MAX_SAFE_INTEGER]);
});

test("processing-time windows rescale at the slowest saved upstream watermark", () => {
	const h = harness();
	h.input
		.keyBy((value) => value.key)
		.windowTumblingProcessingTime(10)
		.reduce((left) => left);
	const { rescaleState } = h.registrations.at(-1);
	const saved = (currentWatermark) => ({
		version: 2,
		windows: new Map(),
		currentWatermark,
	});
	for (const [first, second, expected] of [
		[41, 42, 41],
		[42, -7, -7],
		[-Infinity, 42, -Infinity],
		[Infinity, 42, 42],
		[Infinity, Infinity, Infinity],
	]) {
		for (const newParallelism of [1, 3]) {
			const rescaled = rescaleState({
				states: new Map([
					[0, saved(first)],
					[1, saved(second)],
				]),
				oldParallelism: 2,
				newParallelism,
			});
			assert.deepEqual(
				[...rescaled.values()].map((state) => state.currentWatermark),
				Array(newParallelism).fill(expected),
			);
		}
	}
});

test("processing-time windows fire queued deadlines before a terminal checkpoint", async () => {
	const h = harness();
	h.input.windowTumblingProcessingTime(5).reduce((left, right) => left + right);
	const terminal = {
		kind: "checkpoint",
		checkpointId: 1n,
		states: new Map(),
		isTerminal: true,
	};
	const output = await collect(
		h.registrations.at(-1).transform([...records([7]), terminal], context()),
	);

	const resultIndex = output.findIndex((element) => element.value === 7);
	assert.ok(resultIndex >= 0);
	assert.equal(
		output.findIndex((element) => element.kind === "watermark"),
		1,
	);
	assert.ok(
		output.findIndex((element) => element.kind === "checkpoint") > resultIndex,
	);

	h.input.windowTumblingProcessingTime(2).reduce((left, right) => left + right);
	let firstRecord = true;
	const throwingCloseInput = {
		[Symbol.asyncIterator]() {
			return {
				next() {
					if (firstRecord) {
						firstRecord = false;
						return Promise.resolve({
							done: false,
							value: { value: 11, timestamp: undefined },
						});
					}
					return new Promise((resolve) => {
						setTimeout(
							() =>
								resolve({
									done: false,
									value: { value: 12, timestamp: undefined },
								}),
							20,
						);
					});
				},
				return() {
					throw new Error("input close failed");
				},
			};
		},
	};
	const early = h.registrations
		.at(-1)
		.transform(throwingCloseInput, context())
		[Symbol.asyncIterator]();
	const emittedWindow = await early.next();
	assert.equal(emittedWindow.done, false);
	await early.return();
});

test("unkeyed window APIs run sliding, session, and processing-time variants", async () => {
	const cases = [
		{
			name: "sliding event-time",
			build: (stream) =>
				stream.windowSliding(10, 5).reduce((left, right) => left + right),
			input: [
				{ value: 2, timestamp: 6 },
				{ kind: "watermark", timestamp: 14 },
			],
		},
		{
			name: "tumbling processing-time",
			build: (stream) =>
				stream
					.windowTumblingProcessingTime(10)
					.reduce((left, right) => left + right),
			input: [
				{ value: 2, timestamp: undefined },
				{
					kind: "checkpoint",
					checkpointId: 2n,
					states: new Map(),
					isTerminal: true,
				},
			],
		},
		{
			name: "sliding processing-time",
			build: (stream) =>
				stream
					.windowSlidingProcessingTime(10, 5)
					.reduce((left, right) => left + right),
			input: [
				{ value: 2, timestamp: undefined },
				{
					kind: "checkpoint",
					checkpointId: 3n,
					states: new Map(),
					isTerminal: true,
				},
			],
		},
		{
			name: "session event-time",
			build: (stream) =>
				stream.windowSession(5).reduce((left, right) => left + right),
			input: [
				{ value: 2, timestamp: 1 },
				{
					kind: "checkpoint",
					checkpointId: 4n,
					states: new Map(),
					isTerminal: true,
				},
			],
		},
		{
			name: "session processing-time",
			build: (stream) =>
				stream
					.windowSessionProcessingTime((value) => value.gap)
					.reduce((left, right) => left.amount + right.amount),
			input: [
				{ value: { amount: 2, gap: 5 }, timestamp: undefined },
				{
					kind: "checkpoint",
					checkpointId: 5n,
					states: new Map(),
					isTerminal: true,
				},
			],
		},
	];

	for (const { name, build, input } of cases) {
		const h = harness();
		build(h.input);
		const output = await collect(
			h.registrations.at(-1).transform(input, context()),
		);
		assert.ok(
			output.some((element) => element.kind === "watermark"),
			name,
		);
	}
});

test("session process windows merge buffered values in event order", async () => {
	const h = harness();
	h.input
		.windowSession((value) => value.gap)
		.process({
			process(_key, callback, values, output) {
				output.collect({ window: callback.window(), values });
			},
		});
	const output = await collect(
		h.registrations.at(-1).transform(
			[
				{ value: { label: "first", gap: 2 }, timestamp: 0 },
				{ value: { label: "second", gap: 2 }, timestamp: 20 },
				{ value: { label: "bridge", gap: 30 }, timestamp: 1 },
				{
					kind: "checkpoint",
					checkpointId: 7n,
					states: new Map(),
					isTerminal: true,
				},
			],
			context(),
		),
	);
	const result = output.find((element) => element.value?.window);
	assert.deepEqual(
		result?.value.values.map(({ label }) => label),
		["first", "bridge", "second"],
	);
});

test("keyed timestamp wrappers and count windows preserve every control element", async () => {
	const h = harness();
	const keyed = h.input.keyBy((value) => value.key).setParallelism(2);
	assert.equal(keyed.keyBy((value) => value.key).parallelism, 2);
	const controls = [
		{ kind: "side-output", tagId: "other", value: "side", timestamp: 1 },
		{ kind: "watermark", timestamp: 4 },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "checkpoint", checkpointId: 8n, states: new Map() },
	];
	keyed.assignTimestamps((value) => value.time);
	const assigned = await collect(
		h.registrations
			.at(-1)
			.transform(
				[{ value: { key: "a", time: 5 }, timestamp: undefined }, ...controls],
				context(),
			),
	);
	assert.deepEqual(assigned.slice(0, 5), [
		{ value: { key: "a", time: 5 }, timestamp: 5 },
		...controls,
	]);
	assert.ok(assigned.some((element) => element.kind === "watermark-status"));

	keyed.assignTimestampsAndWatermarks(
		(value) => value.time,
		WatermarkStrategy.forMonotonousTimestamps(),
	);
	const timestampTransform = h.registrations.at(-2);
	const watermarkTransform = h.registrations.at(-1);
	const timestamped = await collect(
		timestampTransform.transform(
			[{ value: { key: "a", time: 7 }, timestamp: undefined }],
			context(),
		),
	);
	const generated = await collect(
		watermarkTransform.transform(timestamped, context()),
	);
	assert.ok(generated.some((element) => element.kind === "watermark"));

	const count = h.input.keyBy(() => "a").countWindow(2, 1);
	count.reduce((left, right) => left + right);
	const countBarrier = {
		kind: "checkpoint",
		checkpointId: 9n,
		states: new Map(),
	};
	const countOutput = await collect(
		h.registrations
			.at(-1)
			.transform(
				[
					controls[0],
					controls[1],
					controls[2],
					countBarrier,
					...records([1, 2]),
				],
				context(),
			),
	);
	assert.deepEqual(countOutput.slice(0, 3), controls.slice(0, 3));
	assert.equal(countOutput[3]?.checkpointId, countBarrier.checkpointId);
	assert.ok(countOutput[3]?.states.has("operator:5"));
	assert.equal(countOutput.find((element) => element.value === 3)?.value, 3);

	h.input
		.keyBy((value) => value.key)
		.countWindow(2)
		.setParallelism(2)
		.reduce((left, right) => left.value + right.value);
	const parallelCountOutput = await collect(
		h.registrations.at(-1).transform(
			records([
				{ key: "parallel", value: 1 },
				{ key: "parallel", value: 2 },
			]),
			context(),
		),
	);
	assert.deepEqual(
		parallelCountOutput.map(({ value }) => value),
		[3],
	);

	const invalidCount = harness();
	invalidCount.input
		.keyBy(() => "a")
		.countWindow(2)
		.reduce((left, right) => left + right);
	await assert.rejects(
		collect(
			invalidCount.registrations.at(-1).transform(
				[],
				context({
					restoredState: new Map([["operator:2", []]]),
				}),
			),
		),
		/Count window checkpoint state must be a map/u,
	);
});

test("keyed map and filter take synchronous and asynchronous callbacks", async () => {
	const h = harness();
	const keyed = h.input.keyBy((row) => row.key);
	const controls = [
		{ kind: "watermark", timestamp: 12 },
		{ kind: "checkpoint", checkpointId: 3n, states: new Map() },
	];
	const run = () =>
		collect(
			h.registrations.at(-1).transform(
				[
					...records([
						{ key: "a", value: 1 },
						{ key: "b", value: 2 },
					]),
					...controls,
				],
				context(),
			),
		);
	const mapped = [
		{ value: 10, timestamp: 0 },
		{ value: 20, timestamp: 1 },
		...controls,
	];
	keyed.map((row) => row.value * 10);
	assert.deepEqual(await run(), mapped);
	keyed.map(async (row) => row.value * 10);
	assert.deepEqual(await run(), mapped);
	keyed.map((row) => ({
		// biome-ignore lint/suspicious/noThenProperty: a mapper may return any thenable.
		then: (resolve) => resolve(row.value * 10),
	}));
	assert.deepEqual(await run(), mapped);

	const filtered = [
		{ value: { key: "b", value: 2 }, timestamp: 1 },
		...controls,
	];
	keyed.filter((row) => row.value > 1);
	assert.deepEqual(await run(), filtered);
	keyed.filter(async (row) => row.value > 1);
	assert.deepEqual(await run(), filtered);

	keyed.map(() => {
		throw new Error("keyed map failed");
	});
	await assert.rejects(run(), /keyed map failed/u);
	keyed.filter(async () => {
		throw new Error("keyed filter failed");
	});
	await assert.rejects(run(), /keyed filter failed/u);
});

test("keyed flatMap takes arrays, iterables, and promises of either", async () => {
	const h = harness();
	const keyed = h.input.keyBy((row) => row.key);
	const run = () =>
		collect(
			h.registrations
				.at(-1)
				.transform(
					[
						...records([{ key: "a", value: 1 }]),
						{ kind: "watermark", timestamp: 5 },
					],
					context(),
				),
		);
	const flattened = [
		{ value: 1, timestamp: 0 },
		{ value: 2, timestamp: 0 },
		{ kind: "watermark", timestamp: 5 },
	];
	keyed.flatMap((row) => [row.value, Promise.resolve(row.value + 1)]);
	assert.deepEqual(await run(), flattened);
	keyed.flatMap(async (row) => [row.value, row.value + 1]);
	assert.deepEqual(await run(), flattened);
	keyed.flatMap((row) => new Set([row.value, row.value + 1]));
	assert.deepEqual(await run(), flattened);
	keyed.flatMap(async function* (row) {
		yield row.value;
		yield row.value + 1;
	});
	assert.deepEqual(await run(), flattened);
	keyed.flatMap(() => [Promise.reject(new Error("keyed flatMap failed"))]);
	await assert.rejects(run(), /keyed flatMap failed/u);
});

test("keyed stream wrappers forward controls and expose their delegated APIs", async () => {
	const h = harness();
	const keyed = h.input.keyBy((value) => value.key);
	const barrier = { kind: "checkpoint", checkpointId: 10n, states: new Map() };
	const controls = [
		{ kind: "watermark", timestamp: 12 },
		{ kind: "watermark-status", status: "idle" },
		barrier,
	];

	keyed.flatMap((value) => [value.value, `${value.value}!`]);
	assert.deepEqual(
		await collect(
			h.registrations
				.at(-1)
				.transform(
					[...records([{ key: "a", value: "row" }]), ...controls],
					context(),
				),
		),
		[
			{ value: "row", timestamp: 0 },
			{ value: "row!", timestamp: 0 },
			...controls,
		],
	);

	const tag = new OutputTag("keyed-side-output");
	const side = keyed.getSideOutput(tag);
	assert.ok(side instanceof DataStream);
	const sideInput = h.registrations.at(-1);
	assert.deepEqual(
		await collect(
			sideInput.transform([
				{ kind: "side-output", tagId: tag.id, value: "side", timestamp: 2 },
			]),
		),
		[{ value: "side", timestamp: 2 }],
	);

	const right = h.environment.stream(9);
	keyed.union(right);
	assert.deepEqual(h.calls.unions.at(-1), [[1, 9], "Union"]);

	const connected = keyed.connect(right);
	connected.map({
		map1: (value) => `left:${value}`,
		map2: (value) => `right:${value}`,
	});
	assert.deepEqual(
		await collect(
			h.registrations
				.at(-1)
				.transform([records(["a"]), records(["b"])], context()),
		),
		[
			{ value: "left:a", timestamp: 0 },
			{ value: "right:b", timestamp: 0 },
		],
	);

	const countWindow = keyed.countWindow(1).setParallelism(1);
	countWindow.reduce((left, rightValue) => `${left}:${rightValue}`);
	assert.equal(h.registrations.at(-1).parallelism, 1);
});

test("window transforms forward watermark status and reject parallel object processors", async () => {
	const h = harness();
	const status = { kind: "watermark-status", status: "idle" };
	h.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.reduce((left, right) => left + right.value);
	const registration = h.registrations.at(-1);
	const output = await collect(
		registration.transform(
			[
				status,
				{ value: { key: "k", value: 4 }, timestamp: 2 },
				{ kind: "watermark", timestamp: 9 },
			],
			context(),
		),
	);
	assert.ok(output.includes(status));

	const aggregate = {
		createAccumulator: () => 0,
		add: (value, accumulator) => accumulator + value,
		merge: (left, right) => left + right,
		getResult: (value) => value,
	};
	for (const build of [
		(window) => window.process({ process() {} }),
		(window) => window.reduce((left, right) => left + right, { process() {} }),
		(window) => window.aggregate(aggregate, { process() {} }),
	]) {
		assert.throws(
			() =>
				build(
					h.input
						.keyBy((value) => value.key)
						.windowTumbling(10)
						.setParallelism(2),
				),
			/created by a factory/u,
		);
	}
});

test("window restore and rescaling reject malformed saved state", async () => {
	const h = harness();
	h.input
		.keyBy((value) => value.key)
		.windowTumbling(10)
		.process({
			process() {},
		});
	const windowRegistration = h.registrations.at(-1);
	const restored = (
		windows,
		currentWatermark = Number.NEGATIVE_INFINITY,
		extra = {},
	) =>
		new Map([
			[
				"operator:2",
				{
					version: 2,
					windows,
					currentWatermark,
					...extra,
				},
			],
		]);
	await assert.rejects(
		collect(
			windowRegistration.transform(
				[],
				context({
					restoredState: restored([]),
				}),
			),
		),
		/Invalid restored event-time window checkpoint/u,
	);
	await assert.rejects(
		collect(
			windowRegistration.transform(
				[],
				context({
					restoredState: restored(
						new Map([["s:a", { key: "a", windows: [] }]]),
					),
				}),
			),
		),
		/Invalid event-time window key state/u,
	);
	await assert.rejects(
		collect(
			windowRegistration.transform(
				[],
				context({
					restoredState: restored(
						new Map([
							[
								"wrong-token",
								{
									key: "a",
									windows: new Map(),
								},
							],
						]),
					),
				}),
			),
		),
		/does not match its saved token/u,
	);
	await assert.rejects(
		collect(
			windowRegistration.transform(
				[],
				context({
					restoredState: restored(
						new Map([
							[
								keyedValueToken("a"),
								{
									key: "a",
									windows: new Map([[0, { end: 0, value: 1, fired: false }]]),
								},
							],
						]),
					),
				}),
			),
		),
		/Invalid event-time window accumulator/u,
	);
	await assert.rejects(
		collect(
			windowRegistration.transform(
				[],
				context({
					restoredState: restored(new Map(), Number.NaN),
				}),
			),
		),
		/Invalid restored event-time window checkpoint/u,
	);
	await assert.rejects(
		collect(
			windowRegistration.transform(
				[],
				context({
					restoredState: restored(
						new Map([
							[
								keyedValueToken("a"),
								{
									key: "a",
									windows: new Map([
										[
											0,
											{
												end: 10,
												value: { levels: [], length: 1 },
												fired: false,
											},
										],
									]),
								},
							],
						]),
					),
				}),
			),
		),
		/Window element buffer has an invalid length/u,
	);

	const globalEntry = { key: "a", values: new Map() };
	const windowKey = { key: "a", start: 0, end: 10 };
	const keyedSnapshot = (entryKey, entry, descriptor) => ({
		version: 1,
		entries: new Map([[keyedValueToken(entryKey), entry]]),
		descriptorKinds: new Map([[descriptor, "value"]]),
	});
	const managedCheckpoint = {
		version: 2,
		windows: new Map(),
		currentWatermark: Number.NEGATIVE_INFINITY,
		globalState: keyedSnapshot("a", globalEntry, "global"),
		windowState: keyedSnapshot(
			windowKey,
			{ key: windowKey, values: new Map() },
			"window",
		),
	};
	const rescaledWindows = windowRegistration.rescaleState({
		states: new Map([[undefined, managedCheckpoint]]),
		oldParallelism: 1,
		newParallelism: 2,
		context: context(),
	});
	assert.deepEqual([...rescaledWindows.keys()], [0, 1]);
	assert.throws(
		() =>
			windowRegistration.rescaleState({
				states: new Map([[undefined, managedCheckpoint]]),
				oldParallelism: 2,
				newParallelism: 2,
				context: context(),
			}),
		/every saved subtask/u,
	);
	const keyedToken = keyedValueToken("a");
	const owningSubtask = keyPartitionForToken(keyedToken, 2);
	const misplacedSubtask = owningSubtask === 0 ? 1 : 0;
	const emptyManagedState = keyedSnapshot(
		"a",
		{ key: "a", values: new Map() },
		"global",
	);
	const emptyWindowState = keyedSnapshot(
		windowKey,
		{
			key: windowKey,
			values: new Map(),
		},
		"window",
	);
	const misplacedManagedState = new Map([
		[
			misplacedSubtask,
			{
				version: 2,
				windows: new Map(),
				currentWatermark: Number.NEGATIVE_INFINITY,
				globalState: keyedSnapshot("a", globalEntry, "global"),
				windowState: emptyWindowState,
			},
		],
		[
			owningSubtask,
			{
				version: 2,
				windows: new Map(),
				currentWatermark: Number.NEGATIVE_INFINITY,
				globalState: emptyManagedState,
				windowState: emptyWindowState,
			},
		],
	]);
	assert.throws(
		() =>
			windowRegistration.rescaleState({
				states: misplacedManagedState,
				oldParallelism: 2,
				newParallelism: 2,
				context: context(),
				oldMaxParallelism: 128,
				newMaxParallelism: 128,
			}),
		/saved under the wrong subtask/u,
	);

	const invalidWindowKey = { key: "a", start: 0, end: 0 };
	await assert.rejects(
		collect(
			windowRegistration.transform(
				[],
				context({
					restoredState: restored(new Map(), Number.NEGATIVE_INFINITY, {
						globalState: {
							version: 1,
							entries: new Map(),
							descriptorKinds: new Map(),
						},
						windowState: {
							version: 1,
							entries: new Map([
								[
									keyedValueToken(invalidWindowKey),
									{
										key: invalidWindowKey,
										values: new Map(),
									},
								],
							]),
							descriptorKinds: new Map(),
						},
					}),
				}),
			),
		),
		/invalid window namespace/u,
	);

	const windowRescaler = windowRegistration.rescaleState;
	const unchangedParallelism = await windowRegistration.rescaleState({
		states: new Map([[undefined, managedCheckpoint]]),
		oldParallelism: 1,
		newParallelism: 1,
		context: context(),
	});
	assert.deepEqual([...unchangedParallelism.keys()], [undefined]);
	assert.throws(
		() =>
			windowRescaler({
				states: new Map(),
				oldParallelism: 2,
				newParallelism: 2,
				context: context(),
			}),
		/every saved subtask/u,
	);
	assert.throws(
		() =>
			windowRescaler({
				states: new Map([
					[0, { version: 2, windows: new Map(), currentWatermark: 0 }],
					[1, { version: 2, windows: new Map(), currentWatermark: 1 }],
				]),
				oldParallelism: 2,
				newParallelism: 2,
				context: context(),
			}),
		/different saved watermarks/u,
	);
	const token = keyedValueToken("a");
	const owner = keyPartitionForToken(token, 2);
	const wrongOwner = owner === 0 ? 1 : 0;
	const misplacedWindowState = {
		version: 2,
		windows: new Map([[token, { key: "a", windows: new Map() }]]),
		currentWatermark: Number.NEGATIVE_INFINITY,
	};
	assert.throws(
		() =>
			windowRescaler({
				states: new Map([
					[wrongOwner, misplacedWindowState],
					[
						owner,
						{
							version: 2,
							windows: new Map(),
							currentWatermark: Number.NEGATIVE_INFINITY,
						},
					],
				]),
				oldParallelism: 2,
				newParallelism: 2,
				context: context(),
			}),
		/saved under the wrong subtask/u,
	);

	const countHarness = harness();
	countHarness.input
		.keyBy((value) => value.key)
		.countWindow(2)
		.reduce((left, right) => left + right.value);
	const countRescale = countHarness.registrations.at(-1).rescaleState;
	const countToken = keyedValueToken("a");
	assert.throws(
		() =>
			countRescale({
				states: new Map(),
				oldParallelism: 1,
				newParallelism: 1,
				context: context(),
			}),
		/every saved subtask/u,
	);
	assert.throws(
		() =>
			countRescale({
				states: new Map([[undefined, []]]),
				oldParallelism: 1,
				newParallelism: 1,
				context: context(),
			}),
		/map state/u,
	);
	assert.throws(
		() =>
			countRescale({
				states: new Map([[undefined, new Map([["s:a", {}]])]]),
				oldParallelism: 1,
				newParallelism: 1,
				context: context(),
			}),
		/invalid key entry/u,
	);
	assert.throws(
		() =>
			countRescale({
				states: new Map([[undefined, new Map([["s:a", null]])]]),
				oldParallelism: 1,
				newParallelism: 1,
				context: context(),
			}),
		/invalid key entry/u,
	);
	assert.throws(
		() =>
			countRescale({
				states: new Map([
					[
						undefined,
						new Map([
							["s:a", { key: "b", count: 1n, nextWindowEnd: 2n, values: [1] }],
						]),
					],
				]),
				oldParallelism: 1,
				newParallelism: 1,
				context: context(),
			}),
		/invalid key entry/u,
	);
	const sameParallelismCount = countRescale({
		states: new Map([
			[
				undefined,
				new Map([
					[countToken, { key: "a", count: 1n, nextWindowEnd: 2n, values: [1] }],
				]),
			],
		]),
		oldParallelism: 1,
		newParallelism: 1,
		context: context(),
	});
	assert.deepEqual([...sameParallelismCount.keys()], [undefined]);

	const reduceHarness = harness();
	reduceHarness.input
		.keyBy((value) => value.key)
		.reduce((_left, right) => right);
	const reduceRescale = reduceHarness.registrations.at(-1).rescaleState;
	assert.throws(
		() =>
			reduceRescale({
				states: new Map([[undefined, []]]),
				oldParallelism: 1,
				newParallelism: 1,
				context: context(),
			}),
		/map state/u,
	);
	assert.throws(
		() =>
			reduceRescale({
				states: new Map([
					[undefined, new Map([["s:a", { key: "b", value: 1 }]])],
				]),
				oldParallelism: 1,
				newParallelism: 1,
				context: context(),
			}),
		/invalid key entry/u,
	);
});

test("keyed comparisons cover mixed scalar types, NaN, and signed zero", async () => {
	const run = async (
		values,
		build = (stream) => stream.minBy((value) => value.rank),
	) => {
		const h = harness();
		build(h.input.keyBy((value) => value.group));
		return collect(
			h.registrations.at(-1).transform(records(values), context()),
		);
	};
	await assert.rejects(
		run([
			{ group: "g", rank: "one" },
			{ group: "g", rank: 1n },
		]),
		/matching types/u,
	);
	await assert.rejects(
		run([
			{ group: "g", rank: true },
			{ group: "g", rank: false },
		]),
		/number, string, bigint, or Date/u,
	);
	const nan = await run([
		{ group: "g", rank: Number.NaN },
		{ group: "g", rank: 1 },
	]);
	assert.equal(nan.at(-1)?.value.rank, 1);
	const nanLeft = await run(
		[
			{ group: "g", rank: 1 },
			{ group: "g", rank: Number.NaN },
		],
		(stream) => stream.maxBy((value) => value.rank),
	);
	assert.ok(Number.isNaN(nanLeft.at(-1)?.value.rank));
	const zeros = await run([
		{ group: "g", rank: 0 },
		{ group: "g", rank: -0 },
	]);
	assert.ok(Object.is(zeros.at(-1)?.value.rank, -0));
});

test("flatMap and flatMapRich take arrays, iterables, and promises of either", async () => {
	const h = harness();
	const run = () =>
		collect(
			h.registrations
				.at(-1)
				.transform(
					[
						...records([{ key: "a", value: 1 }]),
						{ kind: "watermark", timestamp: 5 },
					],
					context(),
				),
		);
	const flattened = [
		{ value: 1, timestamp: 0 },
		{ value: 2, timestamp: 0 },
		{ kind: "watermark", timestamp: 5 },
	];
	const shapes = [
		(row) => [row.value, Promise.resolve(row.value + 1)],
		async (row) => [row.value, row.value + 1],
		(row) => new Set([row.value, row.value + 1]),
		async function* (row) {
			yield row.value;
			yield row.value + 1;
		},
	];
	for (const flatMap of shapes) {
		h.input.flatMap(flatMap);
		assert.deepEqual(await run(), flattened);
		h.input.flatMapRich(() => ({ flatMap }));
		assert.deepEqual(await run(), flattened);
	}
	h.input.flatMap(() => [Promise.reject(new Error("flatMap failed"))]);
	await assert.rejects(run(), /flatMap failed/u);
	h.input.flatMapRich(() => ({
		flatMap: () => [Promise.reject(new Error("rich flatMap failed"))],
	}));
	await assert.rejects(run(), /rich flatMap failed/u);
});
