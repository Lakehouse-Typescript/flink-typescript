import assert from "node:assert/strict";
import test from "node:test";
import { ExecutionAttempt } from "../dist/stream/execution-attempt.js";
import { WorkerCheckpointClient } from "../dist/stream/worker-checkpoint.js";

function snapshot() {
	return {
		jobName: "ownership",
		graphSignature: "graph",
		checkpointId: 1n,
		states: new Map([["operator:1", { entries: new Map([["key", 42]]) }]]),
		pendingSinkCommits: new Map(),
	};
}

async function prepare(checkpoints, saved) {
	const attempt = new ExecutionAttempt({
		lastUsedCheckpointId: 0n,
		workerRuntime: { workerIndex: 1, workerCount: 2, checkpoints },
		checkpointStorage: {},
		graph: { sinks: [] },
		jobName: "ownership",
		executionId: "execution",
		metricReporterRegistrations: [],
	});
	attempt.loadCheckpointSnapshot = async () => saved;
	attempt.createCheckpointTriggers = async () => undefined;
	attempt.createWatermarkAlignment = () => ({
		coordinator: undefined,
		enabled: false,
	});
	attempt.createSourceContext = (restoredState) => ({ restoredState });
	attempt.createCheckpointCoordinator = () => undefined;
	return attempt.prepare();
}

test("workers transfer received snapshots without copying their values", async () => {
	const client = new WorkerCheckpointClient(1, 2, { async send() {} });
	const saved = snapshot();
	const runtime = await prepare(client, saved);
	assert.equal(runtime.transferredCheckpointState, true);
	assert.notEqual(runtime.restoredState, saved.states);
	assert.equal(
		runtime.restoredState.get("operator:1"),
		saved.states.get("operator:1"),
	);
});

test("custom checkpoint clients retain independent restored values", async () => {
	const saved = snapshot();
	const runtime = await prepare(
		{
			async waitForSnapshot() {
				return saved;
			},
		},
		saved,
	);
	assert.equal(runtime.transferredCheckpointState, false);
	assert.deepEqual(runtime.restoredState, saved.states);
	assert.notEqual(
		runtime.restoredState.get("operator:1"),
		saved.states.get("operator:1"),
	);
});
