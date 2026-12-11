import assert from "node:assert/strict";
import test from "node:test";
import {
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
} from "../dist/stream/async-iterable.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import {
	createSinkRegistration,
	parallelSinkStateParallelism,
} from "../dist/stream/sink-runtime.js";

test("parallel sink checkpoint rejects a missing writer committable", async () => {
	const registry = new MetricRegistry();
	const context = {
		executionId: "parallel-sink-checkpoint",
		jobName: "parallel-sink-checkpoint",
		sinkName: "parallel-sink",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		metricGroup: registry.rootGroup,
		getMetricGroup: () => registry.rootGroup,
	};
	const registration = createSinkRegistration(
		4,
		3,
		{
			name: "parallel-sink",
			createWriter: () => ({
				async write() {},
			}),
		},
		"parallel-sink",
	);
	registration.setParallelism(2);
	await registration.initialize(context);

	await assert.rejects(
		registration.commitCheckpoint(
			{
				kind: "checkpoint",
				checkpointId: 1n,
				states: new Map(),
			},
			{ writers: new Map([[0, { rows: 1 }]]) },
			context,
		),
		/missing writer 1 committable/u,
	);
	await registration.close(context);
});

test("parallel sink rejects pending checkpoint acknowledgements when aborted", async () => {
	const registry = new MetricRegistry();
	const controller = new AbortController();
	const context = {
		executionId: "parallel-sink-abort",
		jobName: "parallel-sink-abort",
		sinkName: "parallel-sink",
		signal: controller.signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		metricGroup: registry.rootGroup,
		getMetricGroup: () => registry.rootGroup,
	};
	const registration = createSinkRegistration(
		5,
		3,
		{
			name: "parallel-sink-abort",
			createWriter: () => ({
				async write(records) {
					for await (const _record of records) {
					}
				},
			}),
		},
		"parallel-sink-abort",
	);
	registration.setParallelism(2);
	await registration.initialize(context);
	await registration.open(context);

	const barrier = { kind: "checkpoint", checkpointId: 7n, states: new Map() };
	const firstInput = (async function* () {
		yield barrier;
		await new Promise(() => {});
	})();
	const secondInput = (async function* () {
		await new Promise(() => {});
	})();
	const write = registration.writeParallel([firstInput, secondInput], context);
	await new Promise((resolve) => setImmediate(resolve));
	controller.abort(new Error("parallel sink aborted"));
	await assert.rejects(write, /parallel sink aborted/u);
	await registration.close(context);
});

test("parallel sinks fail on writer errors and reject barriers after completion", async () => {
	const registry = new MetricRegistry();
	const context = {
		executionId: "parallel-sink-writer-failure",
		jobName: "parallel-sink-writer-failure",
		sinkName: "parallel-sink",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		metricGroup: registry.rootGroup,
		getMetricGroup: () => registry.rootGroup,
	};
	const failed = createSinkRegistration(
		6,
		3,
		{
			name: "parallel-sink-writer-failure",
			createWriter: () => ({
				async write() {
					throw new Error("parallel writer failed");
				},
			}),
		},
		"parallel-sink-writer-failure",
	);
	failed.setParallelism(2);
	await failed.initialize(context);
	await assert.rejects(
		failed.writeParallel(
			[(async function* () {})(), (async function* () {})()],
			context,
		),
		/parallel writer failed/u,
	);
	await failed.close(context);

	const lateContext = {
		...context,
		executionId: "parallel-sink-late-barrier",
	};
	let deferredRecords;
	const late = createSinkRegistration(
		7,
		4,
		{
			name: "parallel-sink-late-barrier",
			createWriter: () => ({
				async write(records) {
					deferredRecords = records;
					return "writer returned";
				},
			}),
		},
		"parallel-sink-late-barrier",
	);
	await late.initialize(lateContext);
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	// A writer that returns without reading its input fails the sink.
	await assert.rejects(
		late.writeParallel(
			[
				(async function* () {
					yield barrier;
				})(),
			],
			lateContext,
		),
		/returned from write\(\) before its input ended/u,
	);
	await assert.rejects(
		(async () => {
			for await (const _record of deferredRecords) {
			}
		})(),
		/acknowledger is closed/u,
	);
	await late.close(lateContext);
	assert.equal(parallelSinkStateParallelism(new Map()), 1);
	assert.equal(parallelSinkStateParallelism(undefined), undefined);
});

test("sink input fast reads preserve records around controls and checkpoints", async () => {
	const registry = new MetricRegistry();
	const acknowledged = [];
	const prepared = [];
	const context = {
		executionId: "sink-fast-controls",
		jobName: "sink-fast-controls",
		sinkName: "sink-fast-controls",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		metricGroup: registry.rootGroup,
		getMetricGroup: () => registry.rootGroup,
		async acknowledgeCheckpoint(barrier, committable) {
			acknowledged.push([barrier, committable]);
		},
	};
	const checkpoint = {
		kind: "checkpoint",
		checkpointId: 4n,
		states: new Map(),
	};
	const first = { value: "first", timestamp: 1 };
	const second = { value: "second", timestamp: 2 };
	const elements = [
		first,
		{ kind: "watermark", timestamp: 1 },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "side-output", tagId: "late", value: "late" },
		checkpoint,
		second,
	];
	const input = {
		[Symbol.asyncIterator]() {
			let index = 0;
			const next = () =>
				index === elements.length
					? { value: undefined, done: true }
					: { value: elements[index++], done: false };
			return {
				next,
				[STREAM_FAST_NEXT]() {
					const result = next();
					return result.done ? STREAM_FAST_NEXT_DONE : result.value;
				},
			};
		},
	};
	const registration = createSinkRegistration(
		8,
		6,
		{
			name: "sink-fast-controls",
			async prepareCheckpoint(barrier) {
				const committable = { checkpointId: barrier.checkpointId };
				prepared.push([barrier, committable]);
				return committable;
			},
			async write(records) {
				const reader = records[Symbol.asyncIterator]();
				const fastNext = reader[STREAM_FAST_NEXT];
				assert.equal(fastNext(), first);
				assert.equal(fastNext(), undefined);
				assert.deepEqual(await reader.next(), {
					value: second,
					done: false,
				});
				assert.equal(fastNext(), STREAM_FAST_NEXT_DONE);
			},
		},
		"sink-fast-controls",
	);

	await registration.write(input, context);
	assert.deepEqual(prepared, [[checkpoint, { checkpointId: 4n }]]);
	assert.deepEqual(acknowledged, prepared);
});

test("sink input yields to timers after a full fast-read slice", async () => {
	const registry = new MetricRegistry();
	const context = {
		executionId: "sink-fast-slice",
		jobName: "sink-fast-slice",
		sinkName: "sink-fast-slice",
		signal: new AbortController().signal,
		restoredState: new Map(),
		metricGroup: registry.rootGroup,
		getMetricGroup: () => registry.rootGroup,
	};
	const elements = Array.from({ length: 130 }, (_, value) => ({
		value,
		timestamp: value,
	}));
	const input = {
		[Symbol.asyncIterator]() {
			let index = 0;
			const next = () =>
				index === elements.length
					? { value: undefined, done: true }
					: { value: elements[index++], done: false };
			return {
				next,
				[STREAM_FAST_NEXT]() {
					const result = next();
					return result.done ? STREAM_FAST_NEXT_DONE : result.value;
				},
			};
		},
	};
	let timerTurnYielded = false;
	const registration = createSinkRegistration(
		9,
		7,
		{
			name: "sink-fast-slice",
			async write(records) {
				const reader = records[Symbol.asyncIterator]();
				const fastNext = reader[STREAM_FAST_NEXT];
				await new Promise((resolve) => setTimeout(resolve, 10));
				for (let index = 0; index < 127; index += 1) {
					assert.equal(fastNext(), elements[index]);
				}
				assert.equal(fastNext(), undefined);
				const yielded = reader.next();
				assert.ok(yielded instanceof Promise);
				assert.deepEqual(await yielded, {
					value: elements[127],
					done: false,
				});
				timerTurnYielded = true;
				while (true) {
					const result = await reader.next();
					if (result.done) break;
				}
			},
		},
		"sink-fast-slice",
	);

	await registration.write(input, context);
	assert.equal(timerTurnYielded, true);
});

test("sink input closes upstream when checkpoint acknowledgement fails", async () => {
	const registry = new MetricRegistry();
	const failure = new Error("checkpoint acknowledgement failed");
	let closed = 0;
	const context = {
		executionId: "sink-checkpoint-failure",
		jobName: "sink-checkpoint-failure",
		sinkName: "sink-checkpoint-failure",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		metricGroup: registry.rootGroup,
		getMetricGroup: () => registry.rootGroup,
		async acknowledgeCheckpoint() {
			throw failure;
		},
	};
	const checkpoint = {
		kind: "checkpoint",
		checkpointId: 5n,
		states: new Map(),
	};
	const input = {
		[Symbol.asyncIterator]() {
			return {
				async next() {
					return { value: checkpoint, done: false };
				},
				async return() {
					closed += 1;
					return { value: undefined, done: true };
				},
			};
		},
	};
	const registration = createSinkRegistration(
		10,
		8,
		{
			name: "sink-checkpoint-failure",
			async write(records) {
				for await (const _record of records) {
				}
			},
		},
		"sink-checkpoint-failure",
	);
	await assert.rejects(
		registration.write(input, context),
		(error) => error === failure,
	);
	assert.equal(closed, 1);
});
