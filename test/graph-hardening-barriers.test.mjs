import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";
import { CheckpointTriggerCoordinator } from "../dist/stream/checkpoint-triggers.js";

function keyedConnectJob(left, right, parallelism, storage) {
	const env = new StreamExecutionEnvironment();
	env.enableCheckpointing({ intervalMs: 100, storage });
	env
		.fromCollection(left)
		.connect(env.fromCollection(right))
		.keyBy(
			(record) => record.key,
			(record) => record.key,
		)
		.process(() => ({
			processElement1(record, _context, output) {
				output.collect(`left:${record.key}`);
			},
			processElement2(record, _context, output) {
				output.collect(`right:${record.key}`);
			},
		}))
		.setParallelism(parallelism)
		.sinkTo(collectSink(), "out");
	return env;
}

const sorted = (result) =>
	result.sinks[0].value.map(({ value }) => value).sort();

for (const parallelism of [1, 2]) {
	for (const [name, left, right] of [
		["an empty input", [{ key: "a" }, { key: "b" }], []],
		["two non-empty inputs", [{ key: "a" }, { key: "b" }], [{ key: "a" }]],
		["one record and an empty input", [{ key: "a" }], []],
		["two empty inputs", [], []],
	]) {
		test(`checkpointed keyed connected streams with ${name} finish at parallelism ${parallelism}`, async () => {
			const result = await keyedConnectJob(
				left,
				right,
				parallelism,
				new MemoryCheckpointStorage(),
			).execute("keyed-connect-barriers");
			assert.deepEqual(
				sorted(result),
				[
					...left.map(({ key }) => `left:${key}`),
					...right.map(({ key }) => `right:${key}`),
				].sort(),
			);
		});
	}
}

test("a source that finishes after answering a checkpoint takes the next one for its final barrier", async () => {
	const storage = new MemoryCheckpointStorage();
	await keyedConnectJob([{ key: "a" }], [], 2, storage).execute(
		"final-barrier",
	);
	const snapshot = await storage.load("final-barrier");
	assert.ok(snapshot.checkpointId >= 1n);
	// Restoring the finished job replays nothing and checkpoints again.
	const restored = await keyedConnectJob(
		[{ key: "a" }],
		[],
		2,
		storage,
	).execute("final-barrier");
	assert.deepEqual(sorted(restored), []);
	assert.ok(
		(await storage.load("final-barrier")).checkpointId > snapshot.checkpointId,
	);
});

test("an aborted checkpoint releases its waiters and lets the next checkpoint start", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 60_000);
	const first = triggers.requestCheckpoint();
	assert.equal(triggers.requestCheckpoint(), first);
	const waiting = triggers.waitForCompletion(first);
	await triggers.notifyCheckpointAborted(first);
	await assert.rejects(waiting, /Checkpoint 1 was aborted/u);
	assert.equal(triggers.currentCheckpointId(), undefined);
	assert.equal(triggers.requestCheckpoint(), first + 1n);
	triggers.close();
});

test("aborting a checkpoint other than the active one keeps the active checkpoint", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 60_000);
	const first = triggers.requestCheckpoint();
	await triggers.notifyCheckpointAborted(first + 5n);
	assert.equal(triggers.currentCheckpointId(), first);
	triggers.close();
});

test("a request-mode source answers a checkpoint caught after a watermark without waiting for its next event", async () => {
	const { StreamGraphBuilder } = await import("../dist/stream/graph.js");
	const { attachCheckpointTriggers } = await import(
		"../dist/stream/checkpoint-triggers.js"
	);
	const { MetricRegistry } = await import("../dist/stream/metrics.js");
	const metricGroup = new MetricRegistry().rootGroup;
	let snapshotTaken;
	const snapshotted = new Promise((resolve) => {
		snapshotTaken = resolve;
	});
	// The reader's next event depends on the checkpoint, like a split
	// assignment that is held until the reader has snapshotted.
	const source = {
		supportsRestore: true,
		checkpointMode: "request",
		restoreState() {},
		snapshotState(_context, checkpointId) {
			if (checkpointId !== undefined) snapshotTaken();
			return "state";
		},
		async *openWithCheckpoints() {
			yield { kind: "watermark", timestamp: 1 };
			await snapshotted;
			yield { kind: "record", value: "after-checkpoint" };
		},
	};
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("held-split-source", source);
	builder.addSink(sourceId, { async write() {} }, "sink");
	const node = builder.executionGraph().nodes[0];
	const triggers = new CheckpointTriggerCoordinator(0n, 60_000);
	const context = attachCheckpointTriggers(
		{
			executionId: "held-split",
			jobName: "held-split",
			signal: AbortSignal.timeout(2_000),
			restoredState: new Map(),
			metricGroup,
			getMetricGroup: () => metricGroup,
			checkpointingEnabled: true,
		},
		triggers,
	);
	const seen = [];
	for await (const element of node.create([], context)) {
		if (element.kind === "watermark") {
			// The request arrives while the watermark is being consumed.
			triggers.requestCheckpoint();
			seen.push("watermark");
			continue;
		}
		if (element.kind === "checkpoint") {
			seen.push(
				element.isTerminal ? "terminal" : `barrier-${element.checkpointId}`,
			);
			if (!element.isTerminal) await triggers.complete(element.checkpointId);
			continue;
		}
		if (element.kind === undefined) seen.push(element.value);
	}
	assert.deepEqual(seen, [
		"watermark",
		"barrier-1",
		"after-checkpoint",
		"terminal",
	]);
	triggers.close();
});
