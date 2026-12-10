import assert from "node:assert/strict";
import test from "node:test";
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
