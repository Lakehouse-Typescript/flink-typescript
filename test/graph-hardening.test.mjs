import assert from "node:assert/strict";
import test, { afterEach } from "node:test";
import { StreamGraphBuilder } from "../dist/stream/graph.js";
import {
	attachCheckpointTriggers,
	CheckpointTriggerCoordinator,
} from "../dist/stream/checkpoint-triggers.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import { producerSubtaskOf } from "../dist/stream/producer-subtask.js";

// A coordinator keeps an armed checkpoint expiry timer referenced, as a job
// does, so each test closes its coordinators to let the process exit.
const openCoordinators = new Set();
function triggerCoordinator() {
	const coordinator = new CheckpointTriggerCoordinator(0n, 60_000);
	openCoordinators.add(coordinator);
	return coordinator;
}
afterEach(() => {
	for (const coordinator of openCoordinators) coordinator.close();
	openCoordinators.clear();
});

const metricGroup = new MetricRegistry().rootGroup;
const recordCount = 10_000;
const checkpointEvery = 1_000;

function sourceNode(source) {
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("counted-source", source);
	builder.addSink(sourceId, { async write() {} }, "sink");
	return builder.executionGraph().nodes[0];
}

function checkpointContext(triggers) {
	return attachCheckpointTriggers(
		{
			executionId: "graph-hardening",
			jobName: "graph-hardening",
			signal: new AbortController().signal,
			restoredState: new Map(),
			metricGroup,
			getMetricGroup: () => metricGroup,
			checkpointingEnabled: true,
		},
		triggers,
	);
}

/** Reads the source, requesting a checkpoint after every 1,000 records. */
async function readWithCheckpoints(node, triggers) {
	let records = 0;
	const barriers = [];
	for await (const element of node.create([], checkpointContext(triggers))) {
		if (element.kind === "checkpoint") {
			barriers.push({
				checkpointId: element.checkpointId,
				state: element.states.get("source:1"),
				recordsBefore: records,
				isTerminal: element.isTerminal === true,
			});
			if (!element.isTerminal) await triggers.complete(element.checkpointId);
			continue;
		}
		records += 1;
		if (records % checkpointEvery === 0) triggers.requestCheckpoint();
	}
	return { records, barriers };
}

function countingSource(open, checkpointMode) {
	const source = {
		position: 0,
		snapshots: 0,
		supportsRestore: true,
		...(checkpointMode && { checkpointMode }),
		restoreState(state) {
			source.position = state ?? 0;
		},
		snapshotState() {
			source.snapshots += 1;
			return source.position;
		},
		open() {
			return open(source);
		},
	};
	return source;
}

function assertExactBarriers({ records, barriers }) {
	assert.equal(records, recordCount);
	assert.equal(barriers.length, recordCount / checkpointEvery + 1);
	assert.equal(barriers.at(-1).isTerminal, true);
	for (const barrier of barriers) {
		assert.equal(barrier.state, barrier.recordsBefore);
	}
}

test("synchronous checkpointed sources snapshot only for emitted barriers", async () => {
	const source = countingSource(function* (state) {
		while (state.position < recordCount) {
			state.position += 1;
			yield state.position;
		}
	});
	const triggers = triggerCoordinator();

	const result = await readWithCheckpoints(sourceNode(source), triggers);

	assertExactBarriers(result);
	// One startup snapshot plus one per barrier, instead of one per record.
	assert.equal(source.snapshots, result.barriers.length + 1);
});

test("request-mode asynchronous sources snapshot only for emitted barriers", async () => {
	const source = countingSource(async function* (state) {
		while (state.position < recordCount) {
			state.position += 1;
			yield state.position;
		}
	}, "request");
	const triggers = triggerCoordinator();

	const result = await readWithCheckpoints(sourceNode(source), triggers);

	assertExactBarriers(result);
	assert.equal(source.snapshots, result.barriers.length + 1);
});

test("asynchronous sources keep exact barriers while a read is pending", async () => {
	let releaseRead;
	const readBlocked = new Promise((resolve) => {
		releaseRead = resolve;
	});
	let blockedReadStarted;
	const blockedRead = new Promise((resolve) => {
		blockedReadStarted = resolve;
	});
	const source = countingSource(async function* (state) {
		for (let value = 1; value <= 3; value += 1) {
			state.position = value;
			yield value;
		}
		// The position moves before the read settles, like a source that
		// claims its next record before waiting for it.
		state.position = 4;
		blockedReadStarted();
		await readBlocked;
		yield 4;
	});
	const triggers = triggerCoordinator();
	const iterator = sourceNode(source)
		.create([], checkpointContext(triggers))
		[Symbol.asyncIterator]();

	const values = [];
	for (let index = 0; index < 3; index += 1) {
		values.push((await iterator.next()).value.value);
	}
	const pendingRead = iterator.next();
	await blockedRead;
	const checkpointId = triggers.requestCheckpoint();
	const barrier = (await pendingRead).value;

	assert.deepEqual(values, [1, 2, 3]);
	assert.equal(barrier.kind, "checkpoint");
	assert.equal(barrier.checkpointId, checkpointId);
	assert.equal(barrier.states.get("source:1"), 3);
	releaseRead();
	await triggers.complete(checkpointId);
	assert.equal((await iterator.next()).value.value, 4);
	const terminal = (await iterator.next()).value;
	assert.equal(terminal.isTerminal, true);
	assert.equal(terminal.states.get("source:1"), 4);
	assert.equal((await iterator.next()).done, true);
});

test("source barriers copy object states but pass primitive states through", async () => {
	const state = { offsets: [1, 2] };
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("object-state", {
		supportsRestore: true,
		restoreState() {},
		snapshotState: () => state,
		open: () => ["row"],
	});
	builder.addSink(sourceId, { async write() {} }, "sink");
	const node = builder.executionGraph().nodes[0];
	const triggers = triggerCoordinator();

	const output = [];
	for await (const element of node.create([], checkpointContext(triggers))) {
		output.push(element);
	}

	const barrier = output.at(-1);
	assert.equal(barrier.kind, "checkpoint");
	assert.deepEqual(barrier.states.get("source:1"), state);
	assert.notEqual(barrier.states.get("source:1"), state);
});

const row = (value) => ({ value, timestamp: undefined });

async function* plainInput(elements) {
	yield* elements;
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

/** The producer subtask tags on the output of a parallel map node. */
function graphOutputTags(consumerPartitioner) {
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("source", () => []);
	const mapId = builder.addTransform(sourceId, "map", (input) => input, {
		parallelism: 2,
		parallelizable: true,
	});
	const consumerId = builder.addTransform(mapId, "consumer", (input) => input, {
		parallelism: 2,
		parallelizable: true,
		inputPartitioner: consumerPartitioner,
	});
	builder.addSink(consumerId, { async write() {} }, "sink");
	const node = builder
		.executionGraph()
		.nodes.find((candidate) => candidate.id === mapId);
	const output = node.create([plainInput([row(1), row(2), row(3)])], {
		executionId: "graph-hardening",
		jobName: "graph-hardening",
		signal: new AbortController().signal,
		restoredState: new Map(),
		metricGroup,
		getMetricGroup: () => metricGroup,
	});
	return collect(output).then((records) =>
		records.map((record) => producerSubtaskOf(record)?.subtaskIndex),
	);
}

test("parallel operators tag producer subtasks only for consumers that use them", async () => {
	const keyedConsumer = await graphOutputTags({
		kind: "keyed",
		selectKey: (value) => value,
		maxParallelism: 128,
	});
	assert.deepEqual(keyedConsumer, [undefined, undefined, undefined]);

	const forwardConsumer = await graphOutputTags(undefined);
	assert.equal(forwardConsumer.length, 3);
	for (const subtaskIndex of forwardConsumer) {
		assert.ok(subtaskIndex === 0 || subtaskIndex === 1);
	}
});
