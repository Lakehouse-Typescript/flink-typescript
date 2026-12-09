import assert from "node:assert/strict";
import test from "node:test";
import { serialize } from "node:v8";
import { CheckpointTriggerCoordinator } from "../dist/stream/checkpoint-triggers.js";
import { WorkerCheckpointClient } from "../dist/stream/worker-checkpoint.js";
import { WorkerGroupCoordinator } from "../dist/stream/worker-group-coordinator.js";
import { submitWorkerGroup } from "../dist/stream/worker-process.js";
import {
	fastRecords,
	slowRecords,
} from "./worker-fixture-leader-early-job.mjs";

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

function turn() {
	return new Promise((resolve) => setTimeout(resolve, 0));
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

const barrier = {
	kind: "checkpoint",
	checkpointId: 2n,
	states: new Map(),
};

test("a request to a worker that already completed is answered with an error", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	const sent = attach(coordinator);
	coordinator.receive(0, completed());
	coordinator.receive(1, {
		type: "checkpoint-ack-request",
		requestId: "1:1",
		checkpointSinkId: 3,
		barrier,
		committable: 1,
	});
	coordinator.receive(1, {
		type: "watermark-alignment-wait-request",
		requestId: "1:2",
		participantId: "1:0",
	});
	coordinator.receive(1, {
		type: "watermark-alignment-state-request",
		requestId: "1:3",
		participantId: "1:0",
	});
	await turn();
	assert.deepEqual(sent[0], []);
	assert.deepEqual(
		sent[1].map(({ type, requestId, error }) => [
			type,
			requestId,
			error?.message,
		]),
		[
			["checkpoint-ack-result", "1:1", "Worker 0 has already completed"],
			[
				"watermark-alignment-wait-result",
				"1:2",
				"Worker 0 has already completed",
			],
			[
				"watermark-alignment-state-result",
				"1:3",
				"Worker 0 has already completed",
			],
		],
	);
	coordinator.receive(1, completed());
	await coordinator.completion;

	const owners = new WorkerGroupCoordinator(workers);
	const ownerSent = attach(owners);
	owners.receive(1, completed());
	owners.receive(0, {
		type: "checkpoint-commit-request",
		requestId: "0:1",
		ownerWorkerIndex: 1,
		sinkId: 1,
		barrier,
		committable: 1,
	});
	await turn();
	assert.deepEqual(ownerSent[1], []);
	assert.equal(ownerSent[0].at(-1).type, "checkpoint-commit-result");
	assert.equal(ownerSent[0].at(-1).requestId, "0:1");
	assert.equal(
		ownerSent[0].at(-1).error.message,
		"Worker 1 has already completed",
	);
	owners.receive(0, completed());
	await owners.completion;
});

test("requests waiting on a worker that completes are answered with an error", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	const sent = attach(coordinator);
	coordinator.receive(1, {
		type: "checkpoint-ack-request",
		requestId: "1:1",
		checkpointSinkId: 3,
		barrier,
		committable: 1,
	});
	coordinator.receive(0, {
		type: "checkpoint-commit-request",
		requestId: "0:1",
		ownerWorkerIndex: 1,
		sinkId: 1,
		barrier,
		committable: 1,
	});
	const savepoint = coordinator.triggerSavepoint("savepoint");
	await turn();
	assert.deepEqual(
		sent[0].map(({ type }) => type),
		["checkpoint-ack-request", "savepoint"],
	);
	assert.deepEqual(
		sent[1].map(({ type }) => type),
		["checkpoint-commit-request"],
	);

	// Worker 0 completes before it answers worker 1, as when its checkpoint
	// client closed with the request in flight.
	coordinator.receive(0, completed());
	await assert.rejects(savepoint, {
		message: "Worker 0 completed before the savepoint finished",
	});
	await turn();
	assert.equal(sent[1].at(-1).type, "checkpoint-ack-result");
	assert.match(
		sent[1].at(-1).error.message,
		/Worker 0 completed before it answered checkpoint-ack-request 1:1/u,
	);

	coordinator.receive(1, completed());
	await coordinator.completion;
	// Worker 0 completed, so its unanswered commit request needs no reply.
	assert.equal(
		sent[0].some(({ type }) => type === "checkpoint-commit-result"),
		false,
	);
});

test("a worker that completes counts as finished for the group completion barrier", async () => {
	const three = [...workers, { id: "worker-2", slots: 1 }];
	const coordinator = new WorkerGroupCoordinator(three);
	const sent = attach(coordinator, three.length);
	coordinator.receive(0, {
		type: "worker-group-finish-request",
		requestId: "0:1",
	});
	coordinator.receive(2, completed());
	await turn();
	assert.deepEqual(sent[0], []);
	coordinator.receive(1, {
		type: "worker-group-finish-request",
		requestId: "1:1",
	});
	await turn();
	assert.deepEqual(sent[0], [
		{ type: "worker-group-finish-result", requestId: "0:1" },
	]);
	assert.deepEqual(sent[1], [
		{ type: "worker-group-finish-result", requestId: "1:1" },
	]);

	const late = new WorkerGroupCoordinator(workers);
	const lateSent = attach(late);
	late.receive(0, { type: "worker-group-finish-request", requestId: "0:1" });
	late.receive(1, completed());
	await turn();
	assert.deepEqual(lateSent[0], [
		{ type: "worker-group-finish-result", requestId: "0:1" },
	]);
	late.receive(0, completed());
	await late.completion;
});

test("worker 0 does not trigger a checkpoint ID that another worker already completed", async () => {
	const broadcast = [];
	const triggers = new CheckpointTriggerCoordinator(1n, 60_000, (id) =>
		broadcast.push(id),
	);
	// Worker 1's sources finished and requested checkpoint 2 themselves, so
	// worker 0 first hears of it when the checkpoint completes.
	await triggers.complete(2n);
	assert.equal(triggers.requestCheckpoint(), 3n);
	assert.deepEqual(broadcast, [3n]);
	triggers.close();
});

test("a checkpoint acknowledgement stops waiting when its attempt aborts", async () => {
	const sent = [];
	const client = new WorkerCheckpointClient(1, 2, {
		send: async (message) => {
			sent.push(message);
		},
	});
	const attempt = new AbortController();
	const acknowledgement = client.acknowledge(3, barrier, 1, attempt.signal);
	await turn();
	assert.equal(sent[0].type, "checkpoint-ack-request");
	attempt.abort(new Error("attempt aborted"));
	await assert.rejects(acknowledgement, /attempt aborted/u);
	client.close();
});

test("a worker group commits its final checkpoint when worker 0 finishes first", {
	timeout: 30_000,
}, async () => {
	const job = submitWorkerGroup(
		new URL("./worker-fixture-leader-early-job.mjs", import.meta.url),
		[
			{ id: "worker-0", slots: 1 },
			{ id: "worker-1", slots: 2 },
		],
		"leader-finishes-first",
		{ cancelTimeoutMs: 1_000, killTimeoutMs: 1_000 },
	);
	const hung = setTimeout(
		() => job.close(new Error("the worker group did not finish")),
		20_000,
	);
	try {
		const { workers: results } = await job.completion;
		// Worker 0 only read records; worker 1 owns the sink.
		assert.deepEqual(results[0].result.sinks, []);
		const total = fastRecords + slowRecords;
		assert.deepEqual(
			results[1].result.sinks.map(({ value }) => value),
			[{ seen: total, committed: total }],
		);
	} finally {
		clearTimeout(hung);
	}
});
