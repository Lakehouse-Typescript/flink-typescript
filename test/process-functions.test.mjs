import assert from "node:assert/strict";
import test from "node:test";
import { broadcastProcessTransform } from "../dist/stream/broadcast-process-function.js";
import {
	rescaleRichOperatorState,
	richOperatorTransform,
} from "../dist/stream/rich-functions.js";
import {
	keyedBroadcastProcessTransform,
	rescaleKeyedBroadcastProcessState,
} from "../dist/stream/keyed-broadcast-process-function.js";
import {
	ListStateDescriptor,
	MapStateDescriptor,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";
import { processFunctionTransform } from "../dist/stream/process-function.js";
import { OutputTag } from "../dist/stream/types.js";

function context(overrides = {}) {
	return {
		executionId: "process-functions-test",
		jobName: "process-functions-test",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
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

test("process function forwards controls, snapshots operator state, and emits side output", async () => {
	const sideTag = new OutputTag("large");
	const barrier = { kind: "checkpoint", checkpointId: 2n, states: new Map() };
	let closed = false;
	const transform = processFunctionTransform(
		() => ({
			open(runtime) {
				runtime.getListState(new ListStateDescriptor("seen"));
			},
			processElement(value, callback, output) {
				callback.timerService().currentWatermark();
				callback.timerService().currentProcessingTime();
				output.collect(value * 2);
				if (value > 5) callback.output(sideTag, value);
			},
			close() {
				closed = true;
			},
		}),
		() => 4,
		"plain-process",
	);
	const input = from([
		{ kind: "watermark", timestamp: 8 },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "side-output", tagId: "upstream", value: "keep", timestamp: 1 },
		{ value: 2, timestamp: 10 },
		barrier,
		{ value: 7, timestamp: 11 },
	]);
	const output = await collect(transform(input, context()));

	assert.deepEqual(output, [
		{ kind: "watermark", timestamp: 8 },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "side-output", tagId: "upstream", value: "keep", timestamp: 1 },
		{ value: 4, timestamp: 10 },
		{
			...barrier,
			states: new Map([
				[
					"operator:4",
					{
						version: 1,
						entries: new Map(),
						descriptorKinds: new Map([["seen", "list"]]),
						listStateRedistributions: new Map([["seen", "even-split"]]),
					},
				],
			]),
		},
		{ value: 14, timestamp: 11 },
		{ kind: "side-output", tagId: "large", value: 7, timestamp: 11 },
	]);
	assert.equal(closed, true);
});

test("rich functions expose runtime state, metrics, and custom state rescaling", async () => {
	const count = new ValueStateDescriptor("count", 0);
	const items = new ListStateDescriptor("items");
	const union = new ListStateDescriptor("union");
	const labels = new MapStateDescriptor("labels");
	let closed = false;
	const transform = richOperatorTransform(
		() => ({
			open(runtime) {
				assert.equal(runtime.jobName, "process-functions-test");
				assert.equal(runtime.operatorId, 15);
				assert.equal(runtime.subtaskIndex, 0);
				assert.equal(runtime.checkpointIntervalMs, 25);
				assert.ok(runtime.getMetricGroup());
				runtime.getState(count).update(3);
				runtime.getListState(items).add("item");
				runtime.getUnionListState(union).add("shared");
				runtime.getMapState(labels).put("color", "blue");
			},
			close() {
				closed = true;
			},
		}),
		() => 15,
		"rich-runtime",
		async function* (_operator, record) {
			yield record;
		},
	);
	const barrier = { kind: "checkpoint", checkpointId: 3n, states: new Map() };
	const output = await collect(
		transform(
			from([{ value: "kept", timestamp: 1 }, barrier]),
			context({ subtaskIndex: 0, checkpointIntervalMs: 25 }),
		),
	);
	assert.deepEqual(output[0], { value: "kept", timestamp: 1 });
	assert.equal(closed, true);

	const saved = output.find((element) => element.kind === "checkpoint");
	const state = saved.states.get("operator:15:0");
	assert.equal(state.descriptorKinds.get("count"), "value");
	assert.equal(state.descriptorKinds.get("items"), "list");
	assert.equal(state.descriptorKinds.get("union"), "list");
	assert.equal(state.listStateRedistributions.get("union"), "union");
	const states = new Map([[undefined, state]]);
	await assert.rejects(
		rescaleRichOperatorState(() => ({}), states, 1, 2, context()),
		/Operator value state count cannot be redistributed/u,
	);
	const customState = await rescaleRichOperatorState(
		() => ({
			rescaleState: (_old, _next, restored) =>
				new Map([[0, restored.get(undefined)]]),
		}),
		states,
		1,
		2,
		context(),
	);
	assert.deepEqual([...customState.keys()], [0]);
	await assert.rejects(
		rescaleRichOperatorState(() => ({}), new Map(), 1, 2, context()),
		/requires state from every saved subtask/u,
	);
});

test("process function rejects timer registration and shared parallel instances", async () => {
	let closed = false;
	const transform = processFunctionTransform(
		() => ({
			processElement(_value, callback) {
				callback.timerService().registerEventTimeTimer(10);
			},
			close() {
				closed = true;
			},
		}),
		() => 1,
		"plain-process",
		true,
	);
	await assert.rejects(
		collect(transform(from([{ value: 1, timestamp: 0 }]), context())),
		/Timer registration requires a keyed stream/u,
	);
	assert.equal(closed, true);
	await assert.rejects(
		collect(transform(from([]), context({ subtaskIndex: 0 }))),
		/Parallel process functions must be created by a factory/u,
	);
	assert.equal(closed, true);
});

test("broadcast process mutates broadcast state, reads it, and checkpoints it", async () => {
	const descriptor = new MapStateDescriptor("rules");
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	let opened = false;
	let closed = false;
	let seed;
	const seeded = new Promise((resolve) => {
		seed = resolve;
	});
	const transform = broadcastProcessTransform(
		() => ({
			open() {
				opened = true;
			},
			processBroadcastElement(value, callback, output) {
				assert.equal(callback.timestamp(), 2);
				assert.equal(typeof callback.currentProcessingTime(), "number");
				callback.getBroadcastState(descriptor).put(value.key, value.value);
				seed();
				output.collect({ type: "broadcast", key: value.key });
			},
			processElement(value, callback, output) {
				assert.equal(callback.timestamp(), 3);
				assert.equal(typeof callback.currentProcessingTime(), "number");
				const state = callback.getBroadcastState(descriptor);
				output.collect({
					type: "regular",
					value,
					mapped: state.get("color"),
					hasColor: state.contains("color"),
					entries: [...state.entries()],
					keys: [...state.keys()],
					values: [...state.values()],
					empty: state.isEmpty(),
				});
			},
			close() {
				closed = true;
			},
		}),
		() => 9,
		"broadcast-process",
		new Set(["rules"]),
	);
	const regular = (async function* () {
		await seeded;
		yield { kind: "watermark-status", status: "idle" };
		yield { value: "read", timestamp: 3 };
		yield barrier;
	})();
	const broadcast = from([
		{ value: { key: "color", value: "blue" }, timestamp: 2 },
		{ kind: "watermark-status", status: "idle" },
		barrier,
	]);
	const output = await collect(transform([regular, broadcast], context()));
	assert.ok(output.some((element) => element.kind === "watermark-status"));
	const records = output.filter((element) => !("kind" in element));
	assert.deepEqual(records, [
		{ value: { type: "broadcast", key: "color" }, timestamp: 2 },
		{
			value: {
				type: "regular",
				value: "read",
				mapped: "blue",
				hasColor: true,
				entries: [["color", "blue"]],
				keys: ["color"],
				values: ["blue"],
				empty: false,
			},
			timestamp: 3,
		},
	]);
	const saved = output.find((element) => element.kind === "checkpoint");
	assert.ok(saved);
	assert.deepEqual(
		saved.states.get("operator:9").broadcastStateNames,
		new Set(["rules"]),
	);
	assert.equal(opened, true);
	assert.equal(closed, true);
});

test("broadcast process validates its inputs, registered states, and factory ownership", async () => {
	const transform = broadcastProcessTransform(
		() => ({ processElement() {}, processBroadcastElement() {} }),
		() => 1,
		"broadcast-process",
		new Set(),
		true,
	);
	await assert.rejects(
		collect(transform([from([])], context())),
		/requires two input streams/u,
	);

	const invalidState = broadcastProcessTransform(
		() => ({
			processElement(_value, callback) {
				callback.getBroadcastState(new MapStateDescriptor("unknown"));
			},
			processBroadcastElement() {},
		}),
		() => 1,
		"broadcast-process",
		new Set(),
	);
	await assert.rejects(
		collect(invalidState([from([{ value: "x" }]), from([])], context())),
		/was not registered on the input stream/u,
	);

	await assert.rejects(
		collect(transform([from([]), from([])], context({ subtaskIndex: 1 }))),
		/Parallel broadcast process functions must be created by a factory/u,
	);
});

test("keyed broadcast process updates broadcast and keyed state across both inputs", async () => {
	const descriptor = new MapStateDescriptor("settings");
	const count = new ValueStateDescriptor("count", 0);
	let firstRecord;
	let broadcastProcessed;
	let keyedCount;
	const first = new Promise((resolve) => {
		firstRecord = resolve;
	});
	const updated = new Promise((resolve) => {
		broadcastProcessed = resolve;
	});
	const transform = keyedBroadcastProcessTransform(
		() => ({
			open(runtime) {
				keyedCount = runtime.getState(count);
			},
			processElement(value, callback, output) {
				assert.equal(callback.timestamp(), value.value === "first" ? 1 : 3);
				assert.equal(typeof callback.currentProcessingTime(), "number");
				assert.equal(callback.currentWatermark(), Number.NEGATIVE_INFINITY);
				const state = callback.getBroadcastState(descriptor);
				callback.output(new OutputTag("observed"), {
					key: callback.getCurrentKey(),
					value,
					setting: state.get("enabled"),
					count: keyedCount.value(),
				});
				if (value.value === "first") keyedCount.update(1);
				firstRecord();
				output.collect({ key: callback.getCurrentKey(), value });
			},
			async processBroadcastElement(value, callback, output) {
				assert.equal(callback.timestamp(), 2);
				assert.equal(typeof callback.currentProcessingTime(), "number");
				assert.equal(callback.currentWatermark(), Number.NEGATIVE_INFINITY);
				callback.getBroadcastState(descriptor).put("enabled", value.enabled);
				await callback.applyToKeyedState(count, (_key, state) => {
					state.update((state.value() ?? 0) + 1);
				});
				broadcastProcessed();
				output.collect({ type: "updated", value: value.enabled });
			},
		}),
		(value) => value.key,
		() => 12,
		"keyed-broadcast-process",
		new Set(["settings"]),
	);
	const keyed = (async function* () {
		yield { value: { key: "a", value: "first" }, timestamp: 1 };
		await updated;
		yield { value: { key: "a", value: "second" }, timestamp: 3 };
	})();
	const broadcast = (async function* () {
		await first;
		yield { value: { enabled: true }, timestamp: 2 };
	})();
	const output = await collect(transform([keyed, broadcast], context()));
	const records = output.filter((element) => !("kind" in element));
	assert.deepEqual(
		records.map(({ value }) => value),
		[
			{ key: "a", value: { key: "a", value: "first" } },
			{ type: "updated", value: true },
			{ key: "a", value: { key: "a", value: "second" } },
		],
	);
	const side = output.filter((element) => element.kind === "side-output");
	assert.deepEqual(
		side.map(({ value }) => value),
		[
			{
				key: "a",
				value: { key: "a", value: "first" },
				setting: undefined,
				count: 0,
			},
			{
				key: "a",
				value: { key: "a", value: "second" },
				setting: true,
				count: 2,
			},
		],
	);
});

test("keyed broadcast process validates input ownership and registered state", async () => {
	const operator = {
		processElement(_value, callback) {
			callback.getBroadcastState(new MapStateDescriptor("missing"));
		},
		processBroadcastElement() {},
	};
	const transform = keyedBroadcastProcessTransform(
		() => operator,
		(value) => value.key,
		() => 12,
		"keyed-broadcast-validation",
		new Set(["registered"]),
	);
	await assert.rejects(
		collect(transform([from([])], context())),
		/requires two input streams/u,
	);

	const shared = keyedBroadcastProcessTransform(
		() => operator,
		(value) => value.key,
		() => 12,
		"keyed-broadcast-shared",
		new Set(["registered"]),
		true,
	);
	await assert.rejects(
		collect(shared([from([]), from([])], context({ subtaskIndex: 1 }))),
		/must be created by a factory/u,
	);

	await assert.rejects(
		collect(
			transform(
				[from([{ value: { key: "a" }, timestamp: 1 }]), from([])],
				context(),
			),
		),
		/Broadcast state missing was not registered/u,
	);
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const checkpointed = await collect(
		transform([from([barrier]), from([])], context()),
	);
	const saved = checkpointed.find((element) => element.kind === "checkpoint");
	assert.ok(saved);
	assert.equal(
		rescaleKeyedBroadcastProcessState(
			new Map([[undefined, saved.states.get("operator:12")]]),
			1,
			2,
		).size,
		2,
	);
});
