import assert from "node:assert/strict";
import test from "node:test";
import {
	materializeCheckpointBarrier,
	PendingCheckpointState,
} from "../dist/stream/checkpoint-pending.js";
import { ValueStateDescriptor } from "../dist/stream/managed-state.js";
import {
	createOperatorIoMetrics,
	MetricRegistry,
} from "../dist/stream/metrics.js";
import { createProcessWindowRuntime } from "../dist/stream/window-runtime.js";
import {
	createWindowOperator,
	runWindowTask,
} from "../dist/stream/windowed-stream.js";

test("window checkpoints capture managed state before subsequent window callbacks", async () => {
	const descriptor = new ValueStateDescriptor("count");
	const runtime = createProcessWindowRuntime(
		{
			process(_key, context) {
				for (const scope of [context.globalState(), context.windowState()]) {
					const count = scope.getState(descriptor);
					count.update((count.value() ?? 0) + 1);
				}
			},
		},
		false,
		undefined,
		() => [],
		new MetricRegistry().rootGroup,
	);
	await runtime.open();
	const window = { start: 0, end: 10 };
	for (let key = 0; key < 600; key++)
		await runtime.fire(key, window, undefined, 0);
	const expected = runtime.snapshot();
	const operator = createWindowOperator({
		spec: {
			assigner: { kind: "global", descriptor: "global" },
			timeDomain: "event-time",
			latenessMs: 0,
			selector: undefined,
			initialize: (value) => value,
			addValue: (previous, value) => previous + value,
			mergeValues: (left, right) => left + right,
		},
		restored: undefined,
		stateKey: "operator:1",
		metrics: {},
		createRuntime: () => runtime,
	});
	operator.state.set("sample", {
		key: "sample",
		windows: new Map([[0, { end: 10, value: { n: 1 }, fired: false }]]),
	});
	const barrier = operator.checkpoint({
		kind: "checkpoint",
		checkpointId: 1n,
		states: new Map(),
	});
	assert.ok(barrier.states.get("operator:1") instanceof PendingCheckpointState);
	operator.state.get("sample").windows.get(0).value.n = 2;
	await runtime.fire(599, window, undefined, 0);
	await runtime.clear(598, window, 0);
	const saved = (await materializeCheckpointBarrier(barrier)).states.get(
		"operator:1",
	);
	assert.deepEqual(saved.globalState, expected.globalState);
	assert.deepEqual(saved.windowState, expected.windowState);
	assert.equal(saved.windows.get("sample").windows.get(0).value.n, 1);
	await runtime.close();
});

test("window managed snapshots honor cancellation", async () => {
	const runtime = createProcessWindowRuntime(
		{
			process(key, context) {
				context
					.globalState()
					.getState(new ValueStateDescriptor("value"))
					.update(key);
			},
		},
		false,
		undefined,
		() => [],
		new MetricRegistry().rootGroup,
	);
	await runtime.open();
	for (let key = 0; key < 600; key++) {
		await runtime.fire(key, { start: 0, end: 10 }, undefined, 0);
	}
	const controller = new AbortController();
	const pending = runtime.captureSnapshot(controller.signal);
	assert.ok(pending instanceof PendingCheckpointState);
	controller.abort(new Error("stop window copy"));
	await assert.rejects(pending.result, /stop window copy/u);
	await runtime.close();
});

test("window processing continues during capture and restores the barrier state", async () => {
	let release;
	const gate = new Promise((resolve) => {
		release = resolve;
	});
	const registry = new MetricRegistry();
	const processor = {
		process(key, context, _elements, output) {
			const count = context
				.globalState()
				.getState(new ValueStateDescriptor("count"));
			const next = (count.value() ?? 0) + 1;
			count.update(next);
			output.collect({ key, count: next });
		},
	};
	const makeRuntime = (restored) =>
		createProcessWindowRuntime(
			processor,
			false,
			restored,
			() => [],
			registry.rootGroup,
		);
	const runtime = makeRuntime(undefined);
	const capture = runtime.captureSnapshot;
	runtime.captureSnapshot = (signal) => {
		const state = capture(signal);
		assert.ok(state instanceof PendingCheckpointState);
		return new PendingCheckpointState(
			state.result.then(async (value) => {
				await gate;
				return value;
			}),
		);
	};
	const input = (async function* () {
		for (let key = 0; key < 600; key++) yield { value: { key }, timestamp: 1 };
		yield { kind: "watermark", timestamp: 9 };
		yield { kind: "checkpoint", checkpointId: 1n, states: new Map() };
		yield { value: { key: 599 }, timestamp: 11 };
		yield { kind: "watermark", timestamp: 19 };
	})();
	const reader = runWindowTask(input, new AbortController().signal, () =>
		createWindowOperator({
			spec: {
				assigner: {
					kind: "tumbling",
					sizeMs: 10,
					slideMs: 10,
					offsetMs: 0,
					descriptor: "tumbling",
				},
				timeDomain: "event-time",
				latenessMs: 0,
				lateOutputTag: undefined,
				selector: (value) => value.key,
				initialize: (value) => value,
				addValue: (_previous, value) => value,
				mergeValues: (left) => left,
			},
			restored: undefined,
			stateKey: "operator:1",
			metrics: createOperatorIoMetrics(registry.rootGroup, 1, 1),
			createRuntime: () => runtime,
		}),
	)[Symbol.asyncIterator]();
	try {
		for (let key = 0; key < 600; key++)
			assert.equal((await reader.next()).value.value.key, key);
		assert.equal((await reader.next()).value.kind, "watermark");
		const barrier = (await reader.next()).value;
		assert.ok(
			barrier.states.get("operator:1") instanceof PendingCheckpointState,
		);
		assert.deepEqual((await reader.next()).value.value, { key: 599, count: 2 });
		release();
		const saved = (await materializeCheckpointBarrier(barrier)).states.get(
			"operator:1",
		);
		const restored = makeRuntime(saved);
		await restored.open();
		assert.deepEqual(
			(await restored.fire(599, { start: 10, end: 20 }, undefined, 19))[0]
				.value,
			{ key: 599, count: 2 },
		);
		await restored.close();
	} finally {
		release();
		await reader.return();
	}
});
