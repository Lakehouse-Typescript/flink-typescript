import assert from "node:assert/strict";
import test from "node:test";
import { StreamGraphBuilder } from "../dist/stream/graph.js";
import {
	attachCheckpointTriggers,
	CheckpointTriggerCoordinator,
} from "../dist/stream/checkpoint-triggers.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import { mergeParallelSinkCheckpointStates } from "../dist/stream/sink-runtime.js";
import { WorkerExchangeClient } from "../dist/stream/worker-exchange.js";

const metricGroup = new MetricRegistry().rootGroup;
const context = {
	executionId: "graph-test-1",
	jobName: "graph-test",
	signal: new AbortController().signal,
	restoredState: new Map(),
	metricGroup,
	getMetricGroup: () => metricGroup,
};

async function collect(input) {
	const values = [];
	for await (const value of input) {
		values.push(value);
	}
	return values;
}

test("rejects graphs without sinks and unions with fewer than two inputs", () => {
	const builder = new StreamGraphBuilder();
	assert.throws(() => builder.executionGraph(), /at least one sink/u);
	assert.throws(() => builder.addUnion([], "empty"), RangeError);
	assert.throws(() => builder.addUnion([1], "single"), RangeError);
});

test("builds execution graphs and plans from reachable nodes", async () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("source", async () => [1, 2]);
	const mapped = builder.addTransform(
		source,
		"double",
		async function* (input) {
			for await (const record of input) {
				yield { ...record, value: record.value * 2 };
			}
		},
	);
	const unused = builder.addSource("unused", () => [99]);
	const sink = builder.addSink(
		mapped,
		{
			async write(records) {
				return collect(records);
			},
		},
		"values",
	);
	const graph = builder.executionGraph();
	assert.deepEqual(
		graph.nodes.map(({ id }) => id),
		[source, mapped],
	);
	assert.equal(graph.sinks[0]?.id, sink);
	assert.deepEqual(builder.executionPlan(), {
		nodes: [
			{
				id: source,
				name: "source",
				uid: `auto-${source}`,
				parallelism: 1,
				maxParallelism: 128,
				inputs: [],
			},
			{
				id: mapped,
				name: "double",
				uid: `auto-${mapped}`,
				parallelism: 1,
				maxParallelism: 128,
				inputs: [source],
			},
		],
		sinks: [{ id: sink, name: "values", input: mapped, parallelism: 1 }],
	});
	assert.notEqual(unused, source);
	const sourceNode = graph.nodes[0];
	const transformNode = graph.nodes[1];
	assert.ok(sourceNode);
	assert.ok(transformNode);
	assert.equal(sourceNode.maxParallelismExplicit, false);
	assert.equal(transformNode.maxParallelismExplicit, false);
	const records = await collect(sourceNode.create([], context));
	assert.deepEqual(records, [
		{ value: 1, timestamp: undefined },
		{ value: 2, timestamp: undefined },
	]);
	assert.deepEqual(
		await collect(
			transformNode.create(
				[
					(async function* () {
						yield* records;
					})(),
				],
				context,
			),
		),
		[
			{ value: 2, timestamp: undefined },
			{ value: 4, timestamp: undefined },
		],
	);
});

test("split source plans assign the coordinator to worker zero", () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("split-source", {
		createEnumerator() {},
		createReader() {},
	});
	builder.addSink(source, { async write() {} }, "sink");
	assert.equal(
		builder.executionPlan().nodes[0]?.coordinatorPlacement,
		"worker-zero",
	);
});

test("runs a single factory writer through restore, checkpoint, commit, and close", async () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("source", () => []);
	const acknowledgements = [];
	const rescaleCalls = [];
	const sinkId = builder.addSink(
		source,
		{
			name: "factory sink",
			stateKey: "sink:factory",
			createWriter(writerContext) {
				assert.equal(writerContext.subtaskIndex, 0);
				return {
					restoreState(context) {
						assert.equal(context.restoredState.has("sink:factory"), false);
						return { committed: 2 };
					},
					prepareCheckpoint(barrier) {
						return { checkpointId: barrier.checkpointId, writer: 0 };
					},
					async write(records) {
						const values = [];
						for await (const record of records) values.push(record.value);
						return values;
					},
					close(context) {
						assert.equal(context.subtaskIndex, 0);
					},
				};
			},
			rescaleState(oldParallelism, newParallelism) {
				rescaleCalls.push([oldParallelism, newParallelism]);
				return new Map();
			},
		},
		"factory",
	);
	const registration = builder.executionGraph().sinks[0];
	assert.equal(registration?.id, sinkId);
	const sinkContext = {
		...context,
		sinkName: "factory",
		restoredState: new Map(),
		acknowledgeCheckpoint: async (barrier, committable) => {
			acknowledgements.push({ barrier, committable });
		},
	};
	await registration.initialize(sinkContext);
	const restored = await registration.restoreState(sinkContext);
	sinkContext.restoredState.set("sink:factory", restored);
	await registration.open(sinkContext);
	const barrier = {
		kind: "checkpoint",
		checkpointId: 1n,
		states: new Map([["source:1", 1]]),
	};
	const input = (async function* () {
		yield { value: "row", timestamp: undefined };
		yield barrier;
	})();
	assert.deepEqual(await registration.write(input, sinkContext), ["row"]);
	assert.equal(acknowledgements.length, 1);
	assert.equal(acknowledgements[0]?.barrier.checkpointId, 1n);
	const committed = await registration.commitCheckpoint(
		barrier,
		acknowledgements[0]?.committable,
		sinkContext,
	);
	assert.equal(committed.parallelism, 1);
	assert.deepEqual(committed.writers.get(0), { committed: 2 });
	const emptyRescale = await registration.rescaleState(
		1,
		2,
		undefined,
		sinkContext,
	);
	assert.equal(emptyRescale.parallelism, 2);
	assert.equal(emptyRescale.writers.size, 0);
	assert.deepEqual(rescaleCalls, []);
	await registration.close(sinkContext);
});

test("closes created writers when a factory returns an invalid writer", async () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("source", () => []);
	let closed = 0;
	const sinkId = builder.addSink(
		source,
		{
			createWriter(context) {
				if (context.subtaskIndex === 1) return undefined;
				return {
					async write() {},
					close() {
						closed += 1;
					},
				};
			},
		},
		"invalid writer",
	);
	builder.setSinkParallelism(sinkId, 2);
	const registration = builder.executionGraph().sinks[0];
	await assert.rejects(
		registration.initialize({
			...context,
			sinkName: "invalid writer",
			restoredState: new Map(),
		}),
		/created an invalid writer/u,
	);
	assert.equal(closed, 1);
	await registration.close({ ...context, sinkName: "invalid writer" });
});

test("parallel sink checkpoints reject missing coordination and incomplete writer sets", async () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("source", () => []);
	const sinkId = builder.addSink(
		source,
		{
			stateKey: "sink:aligned",
			createWriter() {
				return {
					async write(records) {
						for await (const _record of records) {
						}
					},
				};
			},
		},
		"aligned",
	);
	builder.setSinkParallelism(sinkId, 2);
	const registration = builder.executionGraph().sinks[0];
	const sinkContext = {
		...context,
		sinkName: "aligned",
		restoredState: new Map(),
	};
	await assert.rejects(
		registration.open(sinkContext),
		/no initialized writer group/u,
	);
	await registration.initialize(sinkContext);
	const barrier = {
		kind: "checkpoint",
		checkpointId: 1n,
		states: new Map(),
	};
	const barrierInput = async function* () {
		yield barrier;
	};
	await assert.rejects(
		registration.writeParallel([barrierInput()], sinkContext),
		/received 1 inputs for 2 subtasks/u,
	);
	await assert.rejects(
		registration.writeParallel([undefined, barrierInput()], sinkContext),
		/missing writer 0/u,
	);
	await assert.rejects(
		registration.writeParallel([barrierInput(), barrierInput()], sinkContext),
		/without a coordinator/u,
	);
	await assert.rejects(
		registration.commitCheckpoint(barrier, null, sinkContext),
		/invalid parallel checkpoint committables/u,
	);
	await assert.rejects(
		registration.commitCheckpoint(barrier, { writers: [] }, sinkContext),
		/invalid parallel checkpoint committables/u,
	);
	await assert.rejects(
		registration.commitCheckpoint(barrier, { writers: new Map() }, sinkContext),
		/invalid parallel checkpoint committables/u,
	);
	await assert.rejects(
		registration.commitCheckpoint(
			barrier,
			{
				writers: new Map([
					[0, "first"],
					[2, "misindexed"],
				]),
			},
			sinkContext,
		),
		/invalid writer 2 committable/u,
	);
	await registration.close(sinkContext);
});

test("parallel sink state validation rejects malformed snapshots and rescaler indexes", async () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("source", () => []);
	const sinkId = builder.addSink(
		source,
		{
			stateKey: "sink:validated",
			createWriter() {
				return { async write() {} };
			},
			rescaleState() {
				return new Map([[2, "invalid index"]]);
			},
		},
		"validated",
	);
	builder.setSinkParallelism(sinkId, 2);
	const registration = builder.executionGraph().sinks[0];
	const sinkContext = {
		...context,
		sinkName: "validated",
		restoredState: new Map([
			[
				"sink:validated",
				{
					marker: "flink-typescript.parallel-sink-state.v1",
					parallelism: 0,
					writers: new Map(),
				},
			],
		]),
	};
	await assert.rejects(
		registration.initialize(sinkContext),
		/Invalid parallel sink writer state/u,
	);
	sinkContext.restoredState.set("sink:validated", {
		marker: "flink-typescript.parallel-sink-state.v1",
		parallelism: 2,
		writers: [],
	});
	await assert.rejects(
		registration.initialize(sinkContext),
		/Invalid parallel sink writer state/u,
	);
	sinkContext.restoredState.set("sink:validated", {
		marker: "flink-typescript.parallel-sink-state.v1",
		parallelism: 1,
		writers: new Map([[0, "saved"]]),
	});
	await assert.rejects(
		registration.initialize(sinkContext),
		/state uses parallelism 1; this graph uses 2/u,
	);
	await assert.rejects(
		registration.rescaleState(
			1,
			2,
			{
				marker: "flink-typescript.parallel-sink-state.v1",
				parallelism: 1,
				writers: new Map([[0, "saved"]]),
			},
			sinkContext,
		),
		/invalid writer state index 2/u,
	);
});

test("parallel sink checkpoint states merge disjoint writers and reject conflicts", () => {
	const state = (writers, parallelism = 2) => ({
		marker: "flink-typescript.parallel-sink-state.v1",
		parallelism,
		writers: new Map(writers),
	});
	const leftState = { rows: [1] };
	const rightState = { rows: [2] };
	const left = state([[0, leftState]]);
	const merged = mergeParallelSinkCheckpointStates(
		left,
		state([[1, rightState]]),
	);

	assert.equal(merged.parallelism, 2);
	assert.deepEqual(
		merged.writers,
		new Map([
			[0, leftState],
			[1, rightState],
		]),
	);
	assert.notEqual(merged.writers.get(0), leftState);
	assert.throws(
		() => mergeParallelSinkCheckpointStates(left, state([[1, rightState]], 3)),
		/different parallelism/u,
	);
	assert.throws(
		() => mergeParallelSinkCheckpointStates(left, state([[0, rightState]])),
		/committed by multiple workers/u,
	);
});

test("parallel sink close attempts every writer and reports the first failure", async () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("source", () => []);
	const closed = [];
	const sinkId = builder.addSink(
		source,
		{
			createWriter(context) {
				const index = context.subtaskIndex;
				return {
					async write() {},
					close() {
						closed.push(index);
						if (index === 0) throw new Error("writer close failed");
					},
				};
			},
		},
		"close failure",
	);
	builder.setSinkParallelism(sinkId, 2);
	const registration = builder.executionGraph().sinks[0];
	const sinkContext = {
		...context,
		sinkName: "close failure",
		restoredState: new Map(),
	};
	await registration.initialize(sinkContext);
	await assert.rejects(registration.close(sinkContext), /writer close failed/u);
	assert.deepEqual(closed, [0, 1]);
});

test("rejects unknown nodes and nodes that are not topologically ordered", () => {
	const unknown = new StreamGraphBuilder();
	unknown.addSink(42, { async write() {} }, "missing");
	assert.throws(() => unknown.executionGraph(), /unknown node 42/u);

	const outOfOrder = new StreamGraphBuilder();
	outOfOrder.addTransform(2, "early", (input) => input);
	outOfOrder.addSource("later", () => []);
	outOfOrder.addSink(1, { async write() {} }, "sink");
	assert.throws(
		() => outOfOrder.executionGraph(),
		/not topologically ordered at node 1/u,
	);
});

test("generated operator UIDs avoid explicit UIDs and release renamed ones", () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("source", () => []);
	builder.setUid(source, "auto-2");
	const transform = builder.addTransform(source, "transform", (input) => input);
	assert.throws(() => builder.setUid(source, "auto-2-1"), /Duplicate/u);
	builder.setUid(source, "source");
	builder.setUid(transform, "auto-2");
	const next = builder.addTransform(transform, "next", (input) => input);
	builder.addSink(next, { async write() {} }, "sink");
	assert.deepEqual(
		builder.executionPlan().nodes.map(({ uid }) => uid),
		["source", "auto-2", "auto-3"],
	);
});

test("validates node settings and checkpointable source contracts", async () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("source", () => []);
	const transform = builder.addTransform(source, "single", (input) => input);
	builder.addSink(transform, { async write() {} }, "sink");
	assert.throws(() => builder.setParallelism(999, 1), /unknown node/u);
	assert.throws(() => builder.setMaxParallelism(999, 8), /unknown node/u);
	assert.throws(() => builder.adoptMaxParallelism(999, 8), /unknown node/u);
	assert.throws(
		() => builder.markNodeKeyedStateful(999),
		/unknown keyed operator/u,
	);
	assert.throws(() => builder.setSinkParallelism(999, 1), /unknown sink/u);
	assert.throws(
		() => builder.setParallelism(transform, 2),
		/runs at parallelism 1 and cannot change it after it is created\. For a keyed operator, call setParallelism\(\) on the KeyedStream/u,
	);
	assert.doesNotThrow(() => builder.setParallelism(transform, 1));
	assert.throws(() => builder.setUid(source, "  "), /UID must not be empty/u);
	assert.throws(() => builder.setUid(999, "missing"), /unknown node/u);
	builder.setUid(source, "stable");
	assert.throws(
		() => builder.setUid(transform, "stable"),
		/Duplicate operator UID/u,
	);

	const missingOpen = new StreamGraphBuilder();
	const sourceId = missingOpen.addSource("source-without-open", {
		supportsRestore: true,
	});
	missingOpen.addSink(sourceId, { async write() {} }, "sink");
	const node = missingOpen.executionGraph().nodes[0];
	assert.ok(node);
	await assert.rejects(
		collect(
			node.create([], {
				...contextBase(),
				restoredState: new Map(),
				checkpointingEnabled: false,
			}),
		),
		/does not provide an open function/u,
	);
});

test("checkpointable source startup failures propagate and close opened iterators", async () => {
	const openFailure = new Error("source open failed");
	const failedOpen = new StreamGraphBuilder();
	const failedSourceId = failedOpen.addSource("failed-open", {
		supportsRestore: true,
		restoreState() {},
		snapshotState() {
			return 0;
		},
		openWithCheckpoints() {
			throw openFailure;
		},
		close() {
			throw new Error("source cleanup failed");
		},
	});
	failedOpen.addSink(failedSourceId, { async write() {} }, "sink");
	const failedSource = failedOpen.executionGraph().nodes[0];
	assert.ok(failedSource);
	const openContext = attachCheckpointTriggers(
		{
			...contextBase(),
			restoredState: new Map(),
			checkpointingEnabled: true,
		},
		new CheckpointTriggerCoordinator(0n, 1_000),
	);
	await assert.rejects(
		collect(failedSource.create([], openContext)),
		(error) => error === openFailure,
	);

	const restoreFailure = new Error("source restore failed");
	const failedRestore = new StreamGraphBuilder();
	const failedRestoreId = failedRestore.addSource("failed-restore", {
		supportsRestore: true,
		restoreState() {
			throw restoreFailure;
		},
		snapshotState() {
			return 0;
		},
		open() {
			return [];
		},
		close() {
			throw new Error("source cleanup failed");
		},
	});
	failedRestore.addSink(failedRestoreId, { async write() {} }, "sink");
	const failedRestoreNode = failedRestore.executionGraph().nodes[0];
	assert.ok(failedRestoreNode);
	await assert.rejects(
		collect(failedRestoreNode.create([], openContext)),
		(error) => error === restoreFailure,
	);

	const unsupportedSource = new StreamGraphBuilder();
	const unsupportedSourceId = unsupportedSource.addSource(
		"unsupported-source",
		{
			supportsRestore: false,
			open() {
				return [];
			},
			close() {
				throw new Error("source cleanup failed");
			},
		},
	);
	unsupportedSource.addSink(unsupportedSourceId, { async write() {} }, "sink");
	const unsupportedNode = unsupportedSource.executionGraph().nodes[0];
	assert.ok(unsupportedNode);
	await assert.rejects(
		collect(unsupportedNode.create([], openContext)),
		/must implement checkpoint snapshot and restore support/u,
	);

	const failedPlainOpen = new StreamGraphBuilder();
	const plainOpenFailure = new Error("plain source open failed");
	const failedPlainOpenId = failedPlainOpen.addSource("failed-plain-open", {
		supportsRestore: true,
		restoreState() {},
		snapshotState() {
			return 0;
		},
		open() {
			throw plainOpenFailure;
		},
		close() {
			throw new Error("source cleanup failed");
		},
	});
	failedPlainOpen.addSink(failedPlainOpenId, { async write() {} }, "sink");
	const failedPlainOpenNode = failedPlainOpen.executionGraph().nodes[0];
	assert.ok(failedPlainOpenNode);
	await assert.rejects(
		collect(failedPlainOpenNode.create([], openContext)),
		(error) => error === plainOpenFailure,
	);

	const snapshotFailure = new Error("source snapshot failed");
	let returned = false;
	const failedSnapshot = new StreamGraphBuilder();
	const failedSnapshotId = failedSnapshot.addSource("failed-snapshot", {
		supportsRestore: true,
		restoreState() {},
		snapshotState() {
			throw snapshotFailure;
		},
		close() {
			throw new Error("source cleanup failed");
		},
		open() {
			return {
				[Symbol.asyncIterator]() {
					return this;
				},
				async next() {
					return { done: false, value: 1 };
				},
				async return() {
					returned = true;
					throw new Error("iterator cleanup failed");
				},
			};
		},
	});
	failedSnapshot.addSink(failedSnapshotId, { async write() {} }, "sink");
	const snapshotSource = failedSnapshot.executionGraph().nodes[0];
	assert.ok(snapshotSource);
	const snapshotContext = attachCheckpointTriggers(
		{
			...contextBase(),
			restoredState: new Map(),
			checkpointingEnabled: true,
		},
		new CheckpointTriggerCoordinator(0n, 1_000),
	);
	await assert.rejects(
		collect(snapshotSource.create([], snapshotContext)),
		(error) => error === snapshotFailure,
	);
	assert.equal(returned, true);

	let syncReturned = false;
	const syncSourceBuilder = new StreamGraphBuilder();
	const syncSourceId = syncSourceBuilder.addSource("failed-sync-snapshot", {
		supportsRestore: true,
		restoreState() {},
		snapshotState() {
			throw snapshotFailure;
		},
		open() {
			return {
				[Symbol.iterator]() {
					return this;
				},
				next() {
					return { done: false, value: 1 };
				},
				return() {
					syncReturned = true;
					return { done: true, value: undefined };
				},
			};
		},
	});
	syncSourceBuilder.addSink(syncSourceId, { async write() {} }, "sink");
	const syncNode = syncSourceBuilder.executionGraph().nodes[0];
	assert.ok(syncNode);
	const syncContext = attachCheckpointTriggers(
		{
			...contextBase(),
			restoredState: new Map(),
			checkpointingEnabled: true,
		},
		new CheckpointTriggerCoordinator(0n, 1_000),
	);
	await assert.rejects(
		collect(syncNode.create([], syncContext)),
		(error) => error === snapshotFailure,
	);
	assert.equal(syncReturned, true);

	const invalidIteratorBuilder = new StreamGraphBuilder();
	let invalidIteratorClosed = false;
	const invalidIteratorId = invalidIteratorBuilder.addSource(
		"invalid-source-iterator",
		{
			supportsRestore: true,
			restoreState() {},
			openWithCheckpoints() {
				return {};
			},
			close() {
				invalidIteratorClosed = true;
				throw new Error("source cleanup failed");
			},
		},
	);
	invalidIteratorBuilder.addSink(
		invalidIteratorId,
		{ async write() {} },
		"sink",
	);
	const invalidIteratorNode = invalidIteratorBuilder.executionGraph().nodes[0];
	assert.ok(invalidIteratorNode);
	const iteratorContext = attachCheckpointTriggers(
		{
			...contextBase(),
			restoredState: new Map(),
			checkpointingEnabled: true,
		},
		new CheckpointTriggerCoordinator(0n, 1_000),
	);
	await assert.rejects(
		collect(invalidIteratorNode.create([], iteratorContext)),
		TypeError,
	);
	assert.equal(invalidIteratorClosed, true);

	const invalidOpenIteratorBuilder = new StreamGraphBuilder();
	let invalidOpenIteratorClosed = false;
	const invalidOpenIteratorId = invalidOpenIteratorBuilder.addSource(
		"invalid-open-iterator",
		{
			supportsRestore: true,
			restoreState() {},
			open() {
				return {};
			},
			close() {
				invalidOpenIteratorClosed = true;
				throw new Error("source cleanup failed");
			},
		},
	);
	invalidOpenIteratorBuilder.addSink(
		invalidOpenIteratorId,
		{ async write() {} },
		"sink",
	);
	const invalidOpenIteratorNode =
		invalidOpenIteratorBuilder.executionGraph().nodes[0];
	assert.ok(invalidOpenIteratorNode);
	await assert.rejects(
		collect(invalidOpenIteratorNode.create([], iteratorContext)),
		TypeError,
	);
	assert.equal(invalidOpenIteratorClosed, true);
});

test("end-mode checkpoint requests wait for the source end before emitting a barrier", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 1_000);
	const checkpointIds = [];
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("end-checkpoint", {
		supportsRestore: true,
		checkpointMode: "end",
		restoreState() {},
		open() {
			triggers.trigger(1n);
			return ["value"];
		},
		snapshotState(_context, checkpointId) {
			if (checkpointId !== undefined) checkpointIds.push(checkpointId);
			return { count: checkpointIds.length };
		},
	});
	builder.addSink(sourceId, { async write() {} }, "sink");
	const node = builder.executionGraph().nodes[0];
	assert.ok(node);
	const sourceContext = attachCheckpointTriggers(
		{
			...contextBase(),
			restoredState: new Map(),
			checkpointingEnabled: true,
		},
		triggers,
	);

	const output = await collect(node.create([], sourceContext));
	assert.deepEqual(
		output.map((item) => item.kind ?? "record"),
		["record", "checkpoint"],
	);
	assert.equal(output[1]?.checkpointId, 1n);
	assert.equal(output[1]?.isTerminal, true);
	assert.deepEqual(checkpointIds, [1n]);
});

test("source captures a checkpoint request that races with a ready input event", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 1_000);
	let pendingCheckpointId = 1n;
	let handledCheckpointId;
	let readerClosed = false;
	triggers.subscribe = () => ({
		get pendingCheckpointId() {
			return pendingCheckpointId;
		},
		waitForCheckpoint() {
			return new Promise(() => {});
		},
		markHandled(checkpointId) {
			handledCheckpointId = checkpointId;
			pendingCheckpointId = undefined;
		},
		close() {
			readerClosed = true;
		},
	});
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("racing-checkpoint", {
		supportsRestore: true,
		checkpointMode: "end",
		restoreState() {},
		open() {
			return ["value"];
		},
		snapshotState() {
			return 1;
		},
	});
	builder.addSink(sourceId, { async write() {} }, "sink");
	const node = builder.executionGraph().nodes[0];
	assert.ok(node);
	const sourceContext = attachCheckpointTriggers(
		{
			...contextBase(),
			restoredState: new Map(),
			checkpointingEnabled: true,
		},
		triggers,
	);

	const output = await collect(node.create([], sourceContext));
	assert.equal(output.at(-1)?.checkpointId, 1n);
	assert.equal(handledCheckpointId, 1n);
	assert.equal(readerClosed, true);
});

test("parallel checkpoint-event sources capture pending requests before ready events", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 1_000);
	let pendingCheckpointId = 1n;
	triggers.subscribe = () => ({
		get pendingCheckpointId() {
			return pendingCheckpointId;
		},
		waitForCheckpoint() {
			return new Promise(() => {});
		},
		markHandled() {
			pendingCheckpointId = undefined;
		},
		close() {},
	});
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("parallel-racing-checkpoint", {
		supportsRestore: true,
		async createSubtaskSources(parallelism) {
			return Array.from({ length: parallelism }, () => ({
				supportsRestore: true,
				checkpointMode: "end",
				restoreState() {},
				openWithCheckpoints() {
					return [{ kind: "record", value: "value" }];
				},
				snapshotState() {
					return 1;
				},
			}));
		},
	});
	builder.setParallelism(sourceId, 2);
	builder.addSink(sourceId, { async write() {} }, "sink");
	const node = builder.executionGraph().nodes[0];
	assert.ok(node);
	const sourceContext = attachCheckpointTriggers(
		{
			...contextBase(),
			restoredState: new Map(),
			checkpointingEnabled: true,
		},
		triggers,
	);

	const output = await collect(node.create([], sourceContext));
	assert.equal(
		output.some((item) => item.kind === "checkpoint"),
		true,
	);
	assert.deepEqual(
		output.filter((item) => item.value !== undefined).map(({ value }) => value),
		["value", "value"],
	);
});

test("checkpointable source split metadata validates and preserves valid split IDs", async () => {
	const createNode = (splitId) => {
		const builder = new StreamGraphBuilder();
		const sourceId = builder.addSource("split-metadata", {
			supportsRestore: true,
			restoreState() {},
			async *openWithCheckpoints() {
				yield { kind: "record", value: "row", splitId };
			},
		});
		builder.addSink(sourceId, { async write() {} }, "sink");
		return builder.executionGraph().nodes[0];
	};

	const invalid = createNode("");
	assert.ok(invalid);
	await assert.rejects(
		collect(invalid.create([], { ...context, checkpointingEnabled: false })),
		/split IDs must be non-empty strings/u,
	);

	const valid = createNode("split-1");
	assert.ok(valid);
	assert.deepEqual(
		await collect(
			valid.create([], { ...context, checkpointingEnabled: false }),
		),
		[
			{
				value: "row",
				timestamp: undefined,
				sourceSplitId: "split-1",
				sourceOperatorId: 1,
				sourceSubtaskIndex: 0,
			},
		],
	);
});

test("checkpoint readers and sinks require their runtime coordinators", async () => {
	const checkpointable = new StreamGraphBuilder();
	const sourceId = checkpointable.addSource("checkpoint-source", {
		supportsRestore: true,
		openWithCheckpoints: () => [],
		snapshotState: () => 0,
		restoreState() {},
	});
	checkpointable.addSink(sourceId, { async write() {} }, "sink");
	const source = checkpointable.executionGraph().nodes[0];
	assert.ok(source);
	await assert.rejects(
		collect(
			source.create([], {
				...contextBase(),
				restoredState: new Map(),
				checkpointingEnabled: true,
			}),
		),
		/trigger coordinator is unavailable/u,
	);

	const plain = new StreamGraphBuilder();
	const plainSourceId = plain.addSource("plain-source", () => []);
	plain.addSink(
		plainSourceId,
		{
			async write(records) {
				return collect(records);
			},
		},
		"sink",
	);
	const sink = plain.executionGraph().sinks[0];
	assert.ok(sink);
	await assert.rejects(
		sink.write(
			(async function* () {
				yield { kind: "checkpoint", checkpointId: 1n, states: new Map() };
			})(),
			{
				...contextBase(),
				sinkName: "sink",
			},
		),
		/without a coordinator/u,
	);
});

test("node factories reject missing inputs", () => {
	const builder = new StreamGraphBuilder();
	const source = builder.addSource("source", () => []);
	const transform = builder.addTransform(source, "map", (input) => input);
	builder.addSink(transform, { async write() {} }, "sink");
	const node = builder.executionGraph().nodes[1];
	assert.ok(node);
	assert.throws(() => node.create([], context), /has no input stream/u);
});

test("unions two input streams", async () => {
	const builder = new StreamGraphBuilder();
	const left = builder.addSource("left", () => ["left"]);
	const right = builder.addSource("right", () => ["right"]);
	const union = builder.addUnion([left, right], "union");
	builder.addSink(union, { async write() {} }, "sink");
	const graph = builder.executionGraph();
	const node = graph.nodes.find(({ id }) => id === union);
	assert.ok(node);
	assert.equal(node.maxParallelismExplicit, false);
	const inputs = graph.nodes
		.slice(0, 2)
		.map((source) => source.create([], context));
	assert.deepEqual(await collect(node.create(inputs, context)), [
		{ value: "left", timestamp: undefined },
		{ value: "right", timestamp: undefined },
	]);
});

test("parallel source nodes create the requested readers and validate restoration", async () => {
	const calls = [];
	const parallelSource = {
		async createSubtaskSources(parallelism, _context, restoredStates) {
			calls.push({ parallelism, restoredStates });
			return Array.from({ length: parallelism }, (_, index) => () => [
				`reader-${index}`,
			]);
		},
	};
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("parallel-source", parallelSource);
	builder.setParallelism(sourceId, 2);
	const sinkId = builder.addSink(
		sourceId,
		{
			async write(records) {
				return collect(records);
			},
		},
		"parallel-values",
	);
	const source = builder.executionGraph().nodes[0];
	assert.ok(source);
	const context = {
		...contextBase(),
		restoredState: new Map(),
		checkpointingEnabled: false,
	};
	assert.deepEqual(await collect(source.create([], context)), [
		{ value: "reader-0", timestamp: undefined },
		{ value: "reader-1", timestamp: undefined },
	]);
	assert.deepEqual(calls, [
		{ parallelism: 2, restoredStates: [undefined, undefined] },
	]);
	assert.equal(builder.executionGraph().sinks[0]?.id, sinkId);

	const unsupportedBuilder = new StreamGraphBuilder();
	const unsupportedId = unsupportedBuilder.addSource("unsupported-parallel", {
		supportsRestore: false,
		createSubtaskSources: async () => [],
	});
	unsupportedBuilder.setParallelism(unsupportedId, 2);
	unsupportedBuilder.addSink(unsupportedId, { async write() {} }, "sink");
	const unsupported = unsupportedBuilder.executionGraph().nodes[0];
	assert.ok(unsupported);
	await assert.rejects(
		collect(
			unsupported.create([], {
				...context,
				checkpointingEnabled: true,
			}),
		),
		/does not support checkpoint restoration/u,
	);

	const wrongCountBuilder = new StreamGraphBuilder();
	const wrongCountId = wrongCountBuilder.addSource("wrong-count", {
		createSubtaskSources: async () => [() => ["one"]],
	});
	wrongCountBuilder.setParallelism(wrongCountId, 2);
	wrongCountBuilder.addSink(wrongCountId, { async write() {} }, "sink");
	const wrongCount = wrongCountBuilder.executionGraph().nodes[0];
	assert.ok(wrongCount);
	await assert.rejects(
		collect(wrongCount.create([], context)),
		/created 1 reader sources/u,
	);

	const missingReaderBuilder = new StreamGraphBuilder();
	const missingReaderId = missingReaderBuilder.addSource("missing-reader", {
		async createSubtaskSources() {
			return [() => ["one"], undefined];
		},
	});
	missingReaderBuilder.setParallelism(missingReaderId, 2);
	missingReaderBuilder.addSink(missingReaderId, { async write() {} }, "sink");
	const missingReader = missingReaderBuilder.executionGraph().nodes[0];
	assert.ok(missingReader);
	await assert.rejects(
		collect(missingReader.create([], context)),
		/missing reader 1/u,
	);
});

test("parallelizable transforms shuffle records across subtasks", async () => {
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("source", () => [1, 2, 3, 4]);
	const transformId = builder.addTransform(
		sourceId,
		"parallel-map",
		async function* (input, transformContext) {
			for await (const record of input) {
				assert.ok(Number.isSafeInteger(transformContext.subtaskIndex));
				yield { ...record, value: record.value * 2 };
			}
		},
		{ parallelism: 2, parallelizable: true },
	);
	builder.addSink(transformId, { async write() {} }, "sink");
	const graph = builder.executionGraph();
	const source = graph.nodes[0];
	const transform = graph.nodes[1];
	assert.ok(source);
	assert.ok(transform);
	const input = source.create([], {
		...contextBase(),
		restoredState: new Map(),
		checkpointingEnabled: false,
	});
	assert.deepEqual(
		(
			await collect(
				transform.create([input], {
					...contextBase(),
					restoredState: new Map(),
					checkpointingEnabled: false,
				}),
			)
		)
			.map(({ value }) => value)
			.sort((left, right) => left - right),
		[2, 4, 6, 8],
	);
});

test("graph applies rescale partitioning and reports the edge in its plan", async () => {
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("parallel-source", {
		async createSubtaskSources(parallelism) {
			return Array.from({ length: parallelism }, (_, origin) => () => [
				origin,
				origin,
			]);
		},
	});
	builder.setParallelism(sourceId, 2);
	const transformId = builder.addTransform(
		sourceId,
		"rescale-map",
		async function* (input, transformContext) {
			for await (const record of input) {
				yield {
					...record,
					value: {
						origin: record.value,
						subtask: transformContext.subtaskIndex,
					},
				};
			}
		},
		{
			parallelism: 4,
			parallelizable: true,
			inputPartitioner: { kind: "rescale" },
		},
	);
	builder.addSink(transformId, { async write() {} }, "sink");
	assert.equal(
		builder.executionPlan().nodes.find(({ id }) => id === transformId)
			?.inputPartitioning,
		"rescale",
	);

	const graph = builder.executionGraph();
	const source = graph.nodes.find(({ id }) => id === sourceId);
	const transform = graph.nodes.find(({ id }) => id === transformId);
	assert.ok(source);
	assert.ok(transform);
	const sourceOutput = source.create([], {
		...contextBase(),
		restoredState: new Map(),
		checkpointingEnabled: false,
	});
	const values = await collect(
		transform.create([sourceOutput], {
			...contextBase(),
			restoredState: new Map(),
			checkpointingEnabled: false,
		}),
	);
	assert.deepEqual(
		new Set(values.map(({ value }) => `${value.origin}:${value.subtask}`)),
		new Set(["0:0", "0:1", "1:2", "1:3"]),
	);
});

test("single-subtask operators partition local inputs before merging", async () => {
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("partition-source", () => ["value"]);
	const transformId = builder.addTransform(
		sourceId,
		"global-input",
		async function* (input) {
			yield* input;
		},
		{ inputPartitioner: { kind: "global" } },
	);
	builder.addSink(transformId, { async write() {} }, "sink");
	const graph = builder.executionGraph();
	const source = graph.nodes[0];
	const transform = graph.nodes[1];
	assert.ok(source);
	assert.ok(transform);
	const input = source.create([], {
		...contextBase(),
		restoredState: new Map(),
		checkpointingEnabled: false,
	});
	const output = await collect(
		transform.create([input], {
			...contextBase(),
			restoredState: new Map(),
			checkpointingEnabled: false,
		}),
	);
	assert.deepEqual(
		output.map(({ value }) => value),
		["value"],
	);
});

test("parallel transforms can manage their own input and output metrics", async () => {
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("manual-metrics-source", () => []);
	const transformId = builder.addTransform(
		sourceId,
		"manual-metrics-map",
		async function* (input) {
			yield* input;
		},
		{ parallelism: 2, parallelizable: true, manualIoMetrics: true },
	);
	builder.addSink(transformId, { async write() {} }, "sink");
	const node = builder
		.executionGraph()
		.nodes.find(({ id }) => id === transformId);
	assert.ok(node);
	const input = (async function* () {
		yield { value: "left", timestamp: 1 };
		yield { value: "right", timestamp: 2 };
	})();
	const output = await collect(node.create([input], context));
	assert.deepEqual(output.map(({ value }) => value).sort(), ["left", "right"]);
});

test("two-input graph nodes preserve keyed and partitioned edge metadata", async () => {
	const builder = new StreamGraphBuilder();
	const left = builder.addSource("left", () => [{ key: "a", value: "left" }]);
	const right = builder.addSource("right", () => [
		{ key: "b", value: "right" },
	]);
	const combined = builder.addTwoInputTransform(
		[left, right],
		"combined",
		async function* ([leftInput, rightInput]) {
			for await (const record of leftInput)
				yield { ...record, value: `L:${record.value.value}` };
			for await (const record of rightInput)
				yield { ...record, value: `R:${record.value.value}` };
		},
		{
			parallelism: 2,
			rescaleState: ({ states }) => states,
			inputDistributions: [
				{ kind: "partition", partitioner: { kind: "rebalance" } },
				{ kind: "keyed", keySelector: (value) => value.key },
			],
		},
	);
	builder.setMaxParallelism(combined, 8);
	builder.setParallelism(combined, 2);
	builder.adoptMaxParallelism(combined, 8);
	builder.markNodeKeyedStateful(combined);
	builder.addSink(combined, { async write() {} }, "combined-sink");
	const graph = builder.executionGraph();
	const node = graph.nodes.find(({ id }) => id === combined);
	assert.ok(node);
	assert.equal(node.keyedStateful, true);
	assert.equal(node.maxParallelismExplicit, true);
	assert.deepEqual(builder.executionPlan().nodes.at(-1), {
		id: combined,
		name: "combined",
		uid: `auto-${combined}`,
		parallelism: 2,
		maxParallelism: 8,
		inputs: [left, right],
		inputPartitioning: "rebalance",
		inputPartitionings: ["rebalance", "keyed"],
	});
	assert.throws(
		() => builder.adoptMaxParallelism(combined, 16),
		/savepoint uses 16/u,
	);
	assert.throws(() => node.create([], context), /requires two input streams/u);

	const sources = graph.nodes.slice(0, 2);
	const output = await collect(
		node.create(
			[sources[0].create([], context), sources[1].create([], context)],
			context,
		),
	);
	assert.deepEqual(output.map(({ value }) => value).sort(), [
		"L:left",
		"R:right",
	]);
});

test("single-subtask two-input nodes handle broadcast and empty worker placement", async () => {
	const broadcastBuilder = new StreamGraphBuilder();
	const left = broadcastBuilder.addSource("left", () => ["left"]);
	const right = broadcastBuilder.addSource("right", () => ["right"]);
	const combined = broadcastBuilder.addTwoInputTransform(
		[left, right],
		"broadcast-combined",
		async function* ([leftInput, rightInput]) {
			for await (const record of leftInput) yield record;
			for await (const record of rightInput) yield record;
		},
		{ inputDistributions: [{ kind: "partition" }, { kind: "broadcast" }] },
	);
	broadcastBuilder.addSink(combined, { async write() {} }, "sink");
	const broadcastGraph = broadcastBuilder.executionGraph();
	const broadcastNode = broadcastGraph.nodes.find(({ id }) => id === combined);
	assert.ok(broadcastNode);
	const broadcastInputs = broadcastGraph.nodes
		.slice(0, 2)
		.map((node) => node.create([], context));
	const output = await collect(broadcastNode.create(broadcastInputs, context));
	assert.deepEqual(
		output.map(({ value }) => value),
		["left", "right"],
	);

	const emptyBuilder = new StreamGraphBuilder();
	const emptyLeft = emptyBuilder.addSource("empty-left", () => []);
	const emptyRight = emptyBuilder.addSource("empty-right", () => []);
	const emptyCombined = emptyBuilder.addTwoInputTransform(
		[emptyLeft, emptyRight],
		"unplaced-combined",
		(inputs) => inputs[0],
		{
			inputDistributions: [
				{ kind: "keyed", keySelector: (value) => value },
				{ kind: "partition", partitioner: { kind: "rebalance" } },
			],
		},
	);
	emptyBuilder.addSink(emptyCombined, { async write() {} }, "sink");
	const emptyNode = emptyBuilder
		.executionGraph()
		.nodes.find(({ id }) => id === emptyCombined);
	assert.ok(emptyNode);
	const exchange = new WorkerExchangeClient(1, 2, { send: async () => {} });
	const noTasksRuntime = {
		workerIndex: 1,
		workerCount: 2,
		workerId: "worker-1",
		schedule: {
			workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
			tasks: [
				{
					kind: "operator",
					id: emptyLeft,
					subtaskIndex: 0,
					workerId: "worker-0",
				},
				{
					kind: "operator",
					id: emptyRight,
					subtaskIndex: 0,
					workerId: "worker-0",
				},
				{
					kind: "operator",
					id: emptyCombined,
					subtaskIndex: 0,
					workerId: "worker-0",
				},
				{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			],
		},
		exchange,
	};
	assert.deepEqual(
		await collect(
			emptyNode.create([[], []], {
				...context,
				workerRuntime: noTasksRuntime,
			}),
		),
		[],
	);
	exchange.close();
});

test("parallel two-input graphs rebalance inputs without an explicit partitioner", async () => {
	const builder = new StreamGraphBuilder();
	const left = builder.addSource("left", () => ["a", "b"]);
	const right = builder.addSource("right", () => ["x", "y"]);
	const combined = builder.addTwoInputTransform(
		[left, right],
		"round-robin-inputs",
		async function* ([leftInput, rightInput]) {
			for await (const record of leftInput)
				yield { ...record, value: `L:${record.value}` };
			for await (const record of rightInput)
				yield { ...record, value: `R:${record.value}` };
		},
		{
			parallelism: 2,
			inputDistributions: [{ kind: "partition" }, { kind: "partition" }],
		},
	);
	builder.addSink(combined, { async write() {} }, "combined");
	const graph = builder.executionGraph();
	const nodes = graph.nodes;
	const combinedNode = nodes.find(({ id }) => id === combined);
	assert.ok(combinedNode);
	const output = await collect(
		combinedNode.create(
			[nodes[0].create([], context), nodes[1].create([], context)],
			context,
		),
	);
	assert.deepEqual(output.map(({ value }) => value).sort(), [
		"L:a",
		"L:b",
		"R:x",
		"R:y",
	]);
});

test("distributed two-input graphs rebalance unpartitioned edges", async () => {
	const builder = new StreamGraphBuilder();
	const left = builder.addSource("left", () => []);
	const right = builder.addSource("right", () => []);
	const combined = builder.addTwoInputTransform(
		[left, right],
		"distributed-round-robin",
		async function* ([leftInput, rightInput]) {
			for await (const record of leftInput) yield record;
			for await (const record of rightInput) yield record;
		},
	);
	builder.addSink(combined, { async write() {} }, "sink");
	const node = builder.executionGraph().nodes.find(({ id }) => id === combined);
	assert.ok(node);
	let inputIndex = 0;
	const workerRuntime = {
		workerIndex: 0,
		workerCount: 2,
		workerId: "worker-0",
		schedule: {
			tasks: [
				{
					kind: "operator",
					id: combined,
					subtaskIndex: 0,
					workerId: "worker-0",
				},
			],
			workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
		},
		exchange: {
			input() {
				const value = inputIndex++ === 0 ? "left" : "right";
				return (async function* () {
					yield { value, timestamp: undefined };
				})();
			},
			async send() {},
			async sendBatch() {},
			async end() {},
			trackExchange(promise) {
				promise.catch(() => {});
			},
		},
	};
	const values = await collect(
		node.create(
			[
				(async function* () {
					yield { value: "left-source", timestamp: undefined };
				})(),
				(async function* () {
					yield { value: "right-source", timestamp: undefined };
				})(),
			],
			{ ...context, workerRuntime },
		),
	);

	assert.deepEqual(
		values.map(({ value }) => value),
		["left", "right"],
	);
});

function contextBase() {
	return {
		...context,
		executionId: "graph-parallel-test",
		jobName: "graph-parallel-test",
		signal: new AbortController().signal,
	};
}
