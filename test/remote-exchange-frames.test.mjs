import assert from "node:assert/strict";
import { connect } from "node:net";
import test from "node:test";
import { serialize } from "node:v8";
import {
	runRemoteWorkerModule,
	startRemoteWorkerGroup,
} from "../dist/stream/remote-worker.js";
import {
	WorkerExchangeClient,
	WorkerExchangeCoordinator,
} from "../dist/stream/worker-exchange.js";
import {
	oversizedCheckpointError,
	WorkerFrameSizeError,
	WorkerSocketChannel,
} from "../dist/stream/worker-network.js";

const publishingJob = new URL(
	"./worker-fixture-exchange-publish-job.mjs",
	import.meta.url,
);
const plan = {
	nodes: [
		{ id: 1, name: "Orders", uid: "orders", parallelism: 1, inputs: [] },
		{ id: 3, name: "Keyed Totals", uid: "totals", parallelism: 1, inputs: [] },
	],
	sinks: [],
};

/**
 * Runs the publishing job as remote worker 1, while this test plays worker
 * 0 and acknowledges every delivery. Resolves with the deliveries worker 0
 * received, the worker's result or failure, and the group's failure.
 */
async function publishToPeer(sends, maxFrameBytes) {
	globalThis.workerExchangeFixture = { plan, sends };
	const group = await startRemoteWorkerGroup(
		[
			{ id: "remote-0", slots: 1 },
			{ id: "remote-1", slots: 1 },
		],
		{ token: "shared-secret", maxFrameBytes },
	);
	const groupOutcome = group.completion.then(
		() => undefined,
		(error) => error,
	);
	const socket = connect(group.endpoint.port, group.endpoint.host);
	await new Promise((resolve, reject) => {
		socket.once("connect", resolve);
		socket.once("error", reject);
	});
	const peer = new WorkerSocketChannel(socket, {
		initiallyAuthenticated: false,
		maxFrameBytes,
	});
	const deliveries = [];
	const assigned = new Promise((resolve) => {
		peer.onMessage(async (message) => {
			if (message.type === "remote-assigned") {
				peer.markAuthenticated();
				resolve();
			} else if (message.type === "exchange-deliver") {
				deliveries.push(message);
				await peer.send({
					type: "exchange-consumed",
					deliveryId: message.deliveryId,
					sourceWorker: message.sourceWorker,
				});
			}
		});
	});
	await peer.send({
		type: "remote-register",
		protocolVersion: 2,
		workerId: "remote-0",
		token: group.endpoint.token,
	});
	await assigned;
	await peer.send({ type: "ready" });
	await peer.send({ type: "plan", plan });
	const outcome = await runRemoteWorkerModule(publishingJob, {
		endpoint: group.endpoint,
		workerId: "remote-1",
	}).then(
		(result) => ({ result }),
		(failure) => ({ failure }),
	);
	// A failed worker reports its failure to the relay, which then fails the
	// group; a worker that completed leaves the group waiting for worker 0.
	if (!outcome.failure) group.close(new Error("test finished"));
	const groupFailure = await groupOutcome;
	peer.close();
	return { deliveries, ...outcome, groupFailure };
}

function records(count, payloadBytes, onRead) {
	return Array.from({ length: count }, (_, index) => ({
		value: {
			index,
			payload: "x".repeat(payloadBytes),
			get reads() {
				onRead?.();
				return index;
			},
		},
		timestamp: index,
	}));
}

test("a remote worker encodes each exchange batch once", async () => {
	let reads = 0;
	const batch = records(50, 10, () => {
		reads += 1;
	});
	const { deliveries, result } = await publishToPeer([{ batch }]);
	assert.equal(result.executionId, "exchange-publish");
	assert.equal(deliveries.length, 1);
	assert.equal(deliveries[0].payload.kind, "batch");
	assert.deepEqual(
		deliveries[0].payload.elements.map(({ value }) => value.reads),
		batch.map((_, index) => index),
	);
	assert.equal(reads, batch.length, "each record is serialized once");
});

test("a remote worker splits batches that do not fit a frame", async () => {
	const maxFrameBytes = 4_096;
	const batch = records(40, 300);
	const { deliveries, result } = await publishToPeer(
		[{ batch }, { batch: records(1, 300) }],
		maxFrameBytes,
	);
	assert.equal(result.executionId, "exchange-publish");
	assert.ok(deliveries.length > 2, `${deliveries.length} deliveries`);
	for (const delivery of deliveries) {
		assert.ok(serialize(delivery).byteLength <= maxFrameBytes);
	}
	const received = deliveries.flatMap(({ payload }) =>
		payload.kind === "batch" ? payload.elements : [payload.element],
	);
	assert.deepEqual(
		received.map(({ value }) => value.index),
		[...batch.map((_, index) => index), 0],
	);
	const ids = deliveries.map(({ deliveryId }) => deliveryId);
	assert.deepEqual(
		ids,
		[...ids].sort((left, right) => left - right),
	);
});

test("a remote record larger than a frame names maxFrameBytes", async () => {
	const { deliveries, failure, groupFailure } = await publishToPeer(
		[{ batch: records(1, 2_000) }],
		1_024,
	);
	assert.equal(deliveries.length, 0);
	assert.equal(failure.name, "RangeError");
	assert.match(
		failure.message,
		/^Worker exchange record is \d+ bytes, over the 1024-byte frame limit .* Raise maxFrameBytes/u,
	);
	assert.match(failure.cause.message, /maximum frame size is 1024/u);
	assert.equal(groupFailure.message, failure.message);

	const sideOutput = await publishToPeer(
		[
			{
				element: {
					kind: "side-output",
					tagId: "late",
					value: "x".repeat(2_000),
					timestamp: undefined,
				},
			},
		],
		1_024,
	);
	assert.match(sideOutput.failure.message, /Raise maxFrameBytes/u);
});

test("checkpoint state larger than a frame names the checkpoint and its operators", async () => {
	const barrier = {
		kind: "checkpoint",
		checkpointId: 7n,
		states: new Map([
			["source:1:0", { offset: 12 }],
			["operator:3:0", { totals: "x".repeat(20_000) }],
			["orders-sink", { pending: [] }],
		]),
	};
	const { deliveries, failure, groupFailure } = await publishToPeer(
		[{ batch: records(2, 10) }, { element: barrier }],
		16_384,
	);
	assert.equal(deliveries.length, 1, "the records before the barrier arrive");
	assert.equal(failure.name, "RangeError");
	assert.match(
		failure.message,
		/^Checkpoint 7 state does not fit a worker network frame: the barrier to worker 0 is \d+ bytes, over the maxFrameBytes limit of 16384 bytes\. Largest states: operator:3:0 of Keyed Totals, \d+ bytes; .*source:1:0 of Orders, \d+ bytes.*\. Raise maxFrameBytes in the startRemoteWorkerGroup\(\) options/u,
	);
	assert.match(failure.message, /orders-sink, \d+ bytes/u);

	// The relay sees the same error, with its cause, from the worker's report.
	assert.equal(groupFailure.name, "RangeError");
	assert.equal(groupFailure.message, failure.message);
	assert.equal(groupFailure.cause.name, "RangeError");
	assert.equal(groupFailure.cause.maxFrameBytes, 16_384);
	assert.ok(groupFailure.cause.messageBytes > 16_384);
});

test("checkpoint requests that carry state larger than a frame name the checkpoint", async () => {
	const barrier = {
		kind: "checkpoint",
		checkpointId: 9n,
		states: new Map([["operator:3:0", "x".repeat(20_000)]]),
	};
	const acknowledgement = await publishToPeer(
		[{ acknowledge: { sinkId: 2, barrier } }],
		16_384,
	);
	assert.match(
		acknowledgement.failure.message,
		/^Checkpoint 9 state does not fit a worker network frame: the acknowledgement from sink 2 is \d+ bytes.*operator:3:0 of Keyed Totals/u,
	);
	const commit = await publishToPeer(
		[{ commit: { sinkId: 4, barrier } }],
		16_384,
	);
	assert.match(
		commit.failure.message,
		/^Checkpoint 9 state does not fit a worker network frame: the commit request for sink 4 to worker 0 is \d+ bytes/u,
	);
});

test("a transport that measures messages still gets batches split to fit", async () => {
	const maxFrameBytes = 4_096;
	const sentBytes = [];
	const clients = [];
	const coordinator = new WorkerExchangeCoordinator(2, async (index, message) =>
		clients[index].handleMessage(message),
	);
	clients.push(
		new WorkerExchangeClient(0, 2, {
			send: (message) => coordinator.handleMessage(0, message),
		}),
	);
	clients.push(
		new WorkerExchangeClient(1, 2, {
			maxFrameBytes,
			measure: (message) => serialize(message).byteLength,
			send: (message) => {
				sentBytes.push(serialize(message).byteLength);
				return coordinator.handleMessage(1, message);
			},
		}),
	);
	const input = clients[0].input("orders", 0, [
		{ workerIndex: 1, subtaskIndex: 0 },
	]);
	const received = (async () => {
		const elements = [];
		for await (const element of input) elements.push(element);
		return elements;
	})();
	const batch = records(40, 300);
	await clients[1].sendBatch("orders", 0, 0, 0, batch);
	await clients[1].end("orders", 0, 0, 0);
	assert.deepEqual(
		(await received).map(({ value }) => value.index),
		batch.map((_, index) => index),
	);
	assert.ok(sentBytes.length > 2);
	assert.ok(sentBytes.every((bytes) => bytes <= maxFrameBytes));
	await assert.rejects(
		clients[1].sendBatch("other", 0, 0, 0, records(1, 5_000)),
		/^RangeError: Worker exchange record is \d+ bytes, over the 4096-byte frame limit/u,
	);
});

test("an oversized checkpoint error lists what it can measure", () => {
	const frameError = new WorkerFrameSizeError(2_000, 1_000);
	const error = oversizedCheckpointError(
		frameError,
		{
			kind: "checkpoint",
			checkpointId: 3n,
			states: new Map([
				["operator:2", () => {}],
				["sink", "x".repeat(100)],
			]),
		},
		"the barrier to worker 1",
	);
	assert.equal(error.cause, frameError);
	assert.match(
		error.message,
		/^Checkpoint 3 state does not fit a worker network frame: the barrier to worker 1 is 2000 bytes, over the maxFrameBytes limit of 1000 bytes\. Largest states: sink, \d+ bytes; operator:2, 0 bytes\. Raise maxFrameBytes/u,
	);
	assert.doesNotMatch(
		oversizedCheckpointError(
			frameError,
			{ kind: "checkpoint", checkpointId: 4n, states: new Map() },
			"the barrier",
		).message,
		/Largest states/u,
	);
});
