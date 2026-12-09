import assert from "node:assert/strict";
import test from "node:test";
import { serialize } from "node:v8";
import { CheckpointTriggerCoordinator } from "../dist/stream/checkpoint-triggers.js";
import { WorkerCheckpointClient } from "../dist/stream/worker-checkpoint.js";
import { WorkerGroupCoordinator } from "../dist/stream/worker-group-coordinator.js";

const workers = [
	{ id: "worker-0", slots: 1 },
	{ id: "worker-1", slots: 1 },
];
const result = {
	jobName: "job",
	executionId: "run",
	durationMs: 1,
	sinks: [],
	metrics: [],
};

/** Attach ready workers whose endpoints record what they are sent. */
function attach(coordinator, workerCount = workers.length) {
	const sent = Array.from({ length: workerCount }, () => []);
	for (let index = 0; index < workerCount; index += 1) {
		coordinator.attachWorker(index, {
			async send(message) {
				sent[index].push(message);
			},
			close() {},
		});
		coordinator.receive(index, { type: "ready" });
	}
	return sent;
}

function completed() {
	return { type: "completed", payload: serialize(result) };
}

test("a checkpoint trigger that arrives after teardown is ignored", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 60_000);
	triggers.close();
	assert.doesNotThrow(() => triggers.trigger(1n));
	assert.equal(triggers.currentCheckpointId(), undefined);

	// A worker tears down its attempt before its checkpoint client closes, so
	// worker 0's next periodic trigger can still arrive.
	const client = new WorkerCheckpointClient(1, 2, { send: async () => {} });
	const attempt = new CheckpointTriggerCoordinator(0n, 60_000);
	client.registerTriggerHandler((checkpointId) =>
		attempt.trigger(checkpointId),
	);
	attempt.close();
	await client.handleMessage({ type: "checkpoint-trigger", checkpointId: 1n });
	client.close();
});

test("a failure reported by a worker that already completed is ignored", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	attach(coordinator);
	coordinator.receive(1, completed());
	coordinator.receive(1, {
		type: "failed",
		error: { name: "Error", message: "Checkpoint trigger coordinator closed" },
	});
	coordinator.receive(0, completed());
	const { workers: results } = await coordinator.completion;
	assert.deepEqual(
		results.map(({ workerId }) => workerId),
		["worker-0", "worker-1"],
	);
});
