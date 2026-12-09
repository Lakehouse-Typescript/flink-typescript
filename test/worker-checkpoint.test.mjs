import assert from "node:assert/strict";
import test from "node:test";
import {
	isWorkerCheckpointMessage,
	WorkerCheckpointClient,
} from "../dist/stream/worker-checkpoint.js";
import { describeWorkerError } from "../dist/stream/worker-protocol.js";

const barrier = { kind: "checkpoint", checkpointId: 4n, states: new Map() };
const snapshot = {
	jobName: "job",
	graphSignature: "graph",
	checkpointId: 4n,
	states: new Map(),
	pendingSinkCommits: new Map(),
};

function checkpointClient(workerIndex = 0, workerCount = 2, messages = []) {
	return new WorkerCheckpointClient(workerIndex, workerCount, {
		send: async (message) => {
			messages.push(message);
		},
	});
}

function waitTurn() {
	return new Promise((resolve) => setTimeout(resolve, 0));
}

function abortDuringListenerRegistration(reason) {
	let aborted = false;
	return {
		get aborted() {
			return aborted;
		},
		reason,
		throwIfAborted() {
			if (aborted) throw reason;
		},
		addEventListener(type) {
			if (type === "abort") aborted = true;
		},
		removeEventListener() {},
	};
}

test("checkpoint clients queue snapshots, lifecycle notifications, and recovery signals", async () => {
	const messages = [];
	const client = checkpointClient(0, 2, messages);
	assert.throws(
		() => new WorkerCheckpointClient(0, 0, { send: async () => {} }),
		/positive/u,
	);
	assert.throws(
		() => new WorkerCheckpointClient(2, 2, { send: async () => {} }),
		/identify a worker/u,
	);
	assert.equal(
		isWorkerCheckpointMessage({ type: "checkpoint-snapshot" }),
		true,
	);
	assert.equal(isWorkerCheckpointMessage({ type: "unknown" }), false);
	assert.equal(isWorkerCheckpointMessage(undefined), false);
	assert.deepEqual(describeWorkerError("plain"), {
		name: "Error",
		message: "plain",
	});

	await client.publishSnapshot(snapshot);
	await client.broadcastTrigger(1n);
	await client.broadcastComplete(1n);
	await client.broadcastAborted(1n);
	await client.broadcastRecovered();
	assert.deepEqual(
		messages.map(({ type }) => type),
		[
			"checkpoint-snapshot",
			"checkpoint-trigger",
			"checkpoint-complete",
			"checkpoint-aborted",
			"checkpoint-recovered",
		],
	);
	const follower = checkpointClient(1, 2);
	await assert.rejects(follower.publishSnapshot(snapshot), /Only worker 0/u);
	await assert.rejects(follower.broadcastTrigger(1n), /Only worker 0/u);
	await assert.rejects(follower.broadcastComplete(1n), /Only worker 0/u);
	await assert.rejects(follower.broadcastAborted(1n), /Only worker 0/u);
	await assert.rejects(follower.broadcastRecovered(), /Only worker 0/u);

	const waitingSnapshot = client.waitForSnapshot();
	await client.handleMessage({ type: "checkpoint-snapshot", snapshot });
	assert.equal(await waitingSnapshot, snapshot);
	await client.handleMessage({
		type: "checkpoint-snapshot",
		snapshot: undefined,
	});
	assert.equal(await client.waitForSnapshot(), undefined);
	const lifecycle = [];
	await client.handleMessage({ type: "checkpoint-trigger", checkpointId: 2n });
	await client.handleMessage({ type: "checkpoint-complete", checkpointId: 2n });
	await client.handleMessage({ type: "checkpoint-aborted", checkpointId: 2n });
	client.registerTriggerHandler((id) => lifecycle.push(["trigger", id]));
	await client.registerCompleteHandler(async (id) =>
		lifecycle.push(["complete", id]),
	);
	await client.registerAbortHandler(async (id) =>
		lifecycle.push(["abort", id]),
	);
	await client.handleMessage({ type: "checkpoint-trigger", checkpointId: 3n });
	await client.handleMessage({ type: "checkpoint-complete", checkpointId: 3n });
	await client.handleMessage({ type: "checkpoint-aborted", checkpointId: 3n });
	assert.deepEqual(lifecycle, [
		["trigger", 2n],
		["complete", 2n],
		["abort", 2n],
		["trigger", 3n],
		["complete", 3n],
		["abort", 3n],
	]);

	const recovered = client.waitForRecovery();
	await client.handleMessage({ type: "checkpoint-recovered" });
	await recovered;
	await client.handleMessage({ type: "checkpoint-recovered" });
	await client.waitForRecovery();
	const recoveryAbort = new AbortController();
	const recoveryWait = client.waitForRecovery(recoveryAbort.signal);
	recoveryAbort.abort(new Error("recovery cancelled"));
	await assert.rejects(recoveryWait, /recovery cancelled/u);
	const snapshotAbort = new AbortController();
	const snapshotWait = client.waitForSnapshot(snapshotAbort.signal);
	snapshotAbort.abort(new Error("snapshot cancelled"));
	await assert.rejects(snapshotWait, /snapshot cancelled/u);
	const alreadyAborted = new AbortController();
	alreadyAborted.abort(new Error("already cancelled"));
	assert.throws(
		() => client.waitForSnapshot(alreadyAborted.signal),
		/already cancelled/u,
	);

	const closedWait = client.waitForSnapshot();
	client.close(new Error("client stopped"));
	await assert.rejects(closedWait, /client stopped/u);
	await assert.rejects(client.waitForSnapshot(), /client stopped/u);
	await assert.rejects(client.waitForRecovery(), /client stopped/u);
	await assert.rejects(client.publishSnapshot(snapshot), /client stopped/u);
	await client.handleMessage({ type: "checkpoint-trigger", checkpointId: 9n });
	client.close();
});

test("checkpoint RPC handles acknowledgements, sink completion, and commit ownership", async () => {
	const leaderMessages = [];
	const followerMessages = [];
	const leader = checkpointClient(0, 2, leaderMessages);
	const follower = checkpointClient(1, 2, followerMessages);
	await assert.rejects(leader.acknowledge(1, barrier, "x"), /not ready/u);
	await leader.handleMessage({
		type: "checkpoint-ack-request",
		requestId: "bad-worker",
		checkpointSinkId: 2,
		barrier,
		committable: "bad",
	});
	assert.match(leaderMessages.at(-1).error.message, /not ready/u);
	assert.equal(isWorkerCheckpointMessage(leaderMessages.at(-1)), true);
	const acknowledgements = [];
	leader.registerAcknowledger(async (...args) => acknowledgements.push(args));
	await leader.acknowledge(1, barrier, "local");

	const ack = follower.acknowledge(7, barrier, { file: "a" });
	await waitTurn();
	const ackRequest = followerMessages.at(-1);
	await leader.handleMessage(ackRequest);
	await follower.handleMessage(leaderMessages.at(-1));
	await ack;
	assert.equal(acknowledgements.at(-1)[0], 7);
	leader.registerAcknowledger(async () => {
		throw new Error("ack rejected");
	});
	const failedAck = follower.acknowledge(8, barrier, "bad");
	await waitTurn();
	await leader.handleMessage(followerMessages.at(-1));
	await follower.handleMessage(leaderMessages.at(-1));
	await assert.rejects(failedAck, /ack rejected/u);

	const finished = [];
	await leader.handleMessage({
		type: "checkpoint-sink-finished",
		checkpointSinkId: 9,
	});
	leader.registerSinkFinisher((id) => finished.push(id));
	await leader.handleMessage({
		type: "checkpoint-sink-finished",
		checkpointSinkId: 10,
	});
	await leader.finishSink(11);
	await follower.finishSink(12);
	assert.deepEqual(finished, [9, 10, 11]);
	assert.equal(followerMessages.at(-1).type, "checkpoint-sink-finished");

	leader.registerCommitter(async (sinkId, _barrier, value, pending) => ({
		sinkId,
		value,
		pending,
	}));
	assert.deepEqual(await leader.commitSink(0, 3, barrier, "local", true), {
		sinkId: 3,
		value: "local",
		pending: true,
	});
	await assert.rejects(leader.commitSink(2, 1, barrier, "bad"), /outside/u);
	const remoteCommit = follower.commitSink(0, 5, barrier, "remote", false);
	await waitTurn();
	await leader.handleMessage(followerMessages.at(-1));
	await follower.handleMessage(leaderMessages.at(-1));
	assert.deepEqual(await remoteCommit, {
		sinkId: 5,
		value: "remote",
		pending: false,
	});

	const failingFollowerMessages = [];
	const failingFollower = checkpointClient(1, 2, failingFollowerMessages);
	const failedCommit = failingFollower.commitSink(0, 5, barrier, "remote");
	await waitTurn();
	const resultMessages = [];
	const sendingLeader = checkpointClient(0, 2, resultMessages);
	sendingLeader.registerCommitter(async () => {
		throw new Error("commit rejected");
	});
	await sendingLeader.handleMessage(failingFollowerMessages.at(-1));
	await failingFollower.handleMessage(resultMessages.at(-1));
	await assert.rejects(failedCommit, /commit rejected/u);

	const deferredClient = checkpointClient(0, 1);
	const waitingForCommitter = deferredClient.commitSink(
		0,
		1,
		barrier,
		"deferred",
	);
	await waitTurn();
	deferredClient.registerCommitter(async (sinkId) => sinkId);
	assert.equal(await waitingForCommitter, 1);
});

test("worker checkpoint clients relay watermark alignment and group completion", async () => {
	const leaderMessages = [];
	const followerMessages = [];
	const leader = checkpointClient(0, 2, leaderMessages);
	const follower = checkpointClient(1, 2, followerMessages);
	const operations = [];
	const alignment = {
		async reportWatermark(...args) {
			operations.push(["watermark", ...args]);
		},
		async reportStatus(...args) {
			operations.push(["status", ...args]);
		},
		async finish(...args) {
			operations.push(["finish", ...args]);
		},
		async waitUntilAllowed(id) {
			operations.push(["wait", id]);
		},
		async getAlignmentState(id) {
			return {
				alignedWatermark: id === "p" ? 7 : undefined,
				maxAllowedDriftMs: 5,
			};
		},
	};
	assert.throws(
		() => follower.registerWatermarkAlignmentHandler(alignment),
		/Only worker 0/u,
	);
	await assert.rejects(leader.reportWatermark("p", 3), /not ready/u);
	await assert.rejects(leader.reportStatus("p", "idle"), /not ready/u);
	await assert.rejects(leader.finish("p"), /not ready/u);
	await assert.rejects(leader.getAlignmentState("p"), /not ready/u);
	leader.registerWatermarkAlignmentHandler(alignment);
	await leader.reportWatermark("p", 1);
	await leader.reportStatus("p", "idle");
	await leader.finish("p");
	assert.deepEqual(await leader.getAlignmentState("p"), {
		alignedWatermark: 7,
		maxAllowedDriftMs: 5,
	});
	assert.deepEqual(
		await leader.getAlignmentState("p", new AbortController().signal),
		{
			alignedWatermark: 7,
			maxAllowedDriftMs: 5,
		},
	);

	await follower.reportWatermark("p", 4);
	await leader.handleMessage(followerMessages.at(-1));
	await follower.reportStatus("p", "active");
	await leader.handleMessage(followerMessages.at(-1));
	await follower.finish("p");
	await leader.handleMessage(followerMessages.at(-1));
	assert.deepEqual(operations.slice(-3), [
		["watermark", "p", 4],
		["status", "p", "active"],
		["finish", "p"],
	]);

	const wait = follower.waitUntilAllowed("p", new AbortController().signal);
	await waitTurn();
	const waitRequest = followerMessages.at(-1);
	await follower.handleMessage({
		type: "watermark-alignment-wait-result",
		requestId: waitRequest.requestId,
	});
	await wait;
	const state = follower.getAlignmentState("p");
	await waitTurn();
	const stateRequest = followerMessages.at(-1);
	await follower.handleMessage({
		type: "watermark-alignment-state-result",
		requestId: stateRequest.requestId,
		state: { alignedWatermark: 8, maxAllowedDriftMs: 6 },
	});
	assert.deepEqual(await state, { alignedWatermark: 8, maxAllowedDriftMs: 6 });
	const emptyState = follower.getAlignmentState("p");
	await waitTurn();
	const emptyRequest = followerMessages.at(-1);
	await follower.handleMessage({
		type: "watermark-alignment-state-result",
		requestId: emptyRequest.requestId,
	});
	await assert.rejects(emptyState, /empty/u);

	const groupWait = follower.awaitWorkerGroupCompletion();
	await waitTurn();
	const groupRequest = followerMessages.at(-1);
	await follower.handleMessage({
		type: "worker-group-finish-result",
		requestId: groupRequest.requestId,
	});
	await groupWait;
	await checkpointClient(0, 1).awaitWorkerGroupCompletion();

	const invalidResponse = checkpointClient(1, 2, []);
	const invalidAck = invalidResponse.acknowledge(1, barrier, "x");
	await waitTurn();
	// An unrelated result shape resolves the call but is rejected by the RPC method.
	await invalidResponse.handleMessage({
		type: "checkpoint-commit-result",
		requestId: "wrong-id",
	});
	const requestId = "1:1";
	await invalidResponse.handleMessage({
		type: "checkpoint-commit-result",
		requestId,
	});
	await assert.rejects(
		invalidAck,
		/invalid checkpoint acknowledgement response/u,
	);
});

test("checkpoint handlers serialize errors, abort remote waits, and close pending work", async () => {
	const messages = [];
	const client = checkpointClient(0, 2, messages);
	const remoteMessages = [];
	const remote = checkpointClient(1, 2, remoteMessages);
	await remote.handleMessage({
		type: "watermark-alignment-state-request",
		requestId: "wrong-worker",
		participantId: "p",
	});
	assert.match(remoteMessages.at(-1).error.message, /Only worker 0/u);
	const reportBeforeRegistration = client.handleMessage({
		type: "watermark-alignment-report",
		operation: { kind: "watermark", participantId: "p", watermark: 2 },
	});
	client.registerWatermarkAlignmentHandler({
		reportWatermark() {},
		reportStatus() {},
		finish() {},
		async waitUntilAllowed(_id, signal) {
			await new Promise((_resolve, reject) => {
				signal.addEventListener("abort", () => reject(signal.reason), {
					once: true,
				});
			});
		},
		async getAlignmentState() {
			throw "state error";
		},
	});
	await reportBeforeRegistration;
	const waitRequest = {
		type: "watermark-alignment-wait-request",
		requestId: "wait-1",
		participantId: "p",
	};
	const pendingWait = client.handleMessage(waitRequest);
	await client.handleMessage({ ...waitRequest });
	assert.match(messages.at(-1).error.message, /Duplicate/u);
	await client.handleMessage({
		type: "watermark-alignment-wait-cancel",
		requestId: "wait-1",
	});
	await pendingWait;
	assert.match(messages.at(-1).error.message, /cancelled/u);
	await client.handleMessage({
		type: "watermark-alignment-state-request",
		requestId: "state-error",
		participantId: "p",
	});
	assert.equal(messages.at(-1).error.message, "state error");

	const pendingCommit = remote.commitSink(0, 2, barrier, "x");
	await waitTurn();
	remote.close(new Error("remote closed"));
	await assert.rejects(pendingCommit, /remote closed/u);
	await assert.rejects(remote.commitSink(0, 2, barrier, "x"), /remote closed/u);
	await assert.rejects(remote.awaitWorkerGroupCompletion(), /remote closed/u);
	const unsupportedAbort = new AbortController();
	unsupportedAbort.abort(new Error("already aborted"));
	await assert.rejects(
		remote.waitUntilAllowed("p", unsupportedAbort.signal),
		/already aborted/u,
	);
	await client.handleMessage({
		type: "checkpoint-ack-result",
		requestId: "absent",
	});
	client.close();
});

test("checkpoint RPCs reject unexpected responses, transport failures, and caller aborts", async () => {
	const wrongReply = async (start, responseType, expected) => {
		const messages = [];
		const client = checkpointClient(1, 2, messages);
		const pending = start(client);
		await waitTurn();
		const request = messages.at(-1);
		await client.handleMessage({
			type: responseType,
			requestId: request.requestId,
		});
		await assert.rejects(pending, expected);
	};

	await wrongReply(
		(client) => client.acknowledge(1, barrier, "value"),
		"checkpoint-commit-result",
		/invalid checkpoint acknowledgement response/u,
	);
	await wrongReply(
		(client) => client.commitSink(0, 1, barrier, "value"),
		"checkpoint-ack-result",
		/invalid sink commit response/u,
	);
	await wrongReply(
		(client) => client.waitUntilAllowed("1:0", new AbortController().signal),
		"watermark-alignment-state-result",
		/invalid watermark alignment wait response/u,
	);
	await wrongReply(
		(client) => client.getAlignmentState("1:0"),
		"watermark-alignment-wait-result",
		/invalid watermark alignment state response/u,
	);
	await wrongReply(
		(client) => client.awaitWorkerGroupCompletion(),
		"checkpoint-ack-result",
		/invalid group completion response/u,
	);

	const sendFailure = checkpointClient(1, 2, []);
	sendFailure.transport.send = async () => {
		throw new Error("request transport failed");
	};
	await assert.rejects(
		sendFailure.acknowledge(1, barrier, "value"),
		/request transport failed/u,
	);

	const messages = [];
	const client = checkpointClient(1, 2, messages);
	const abort = new AbortController();
	const pendingWait = client.waitUntilAllowed("1:0", abort.signal);
	await waitTurn();
	abort.abort(new Error("caller cancelled the wait"));
	await assert.rejects(pendingWait, /caller cancelled the wait/u);
	await waitTurn();
	assert.equal(messages.at(-1).type, "watermark-alignment-wait-cancel");
});

test("checkpoint clients swallow failed cancellation notifications", async () => {
	const messages = [];
	const client = new WorkerCheckpointClient(1, 2, {
		async send(message) {
			messages.push(message);
			if (message.type === "watermark-alignment-wait-cancel") {
				throw new Error("cancel notification failed");
			}
		},
	});
	const abort = new AbortController();
	const pendingWait = client.waitUntilAllowed("1:0", abort.signal);
	await waitTurn();
	abort.abort(new Error("caller cancelled the wait"));
	await assert.rejects(pendingWait, /caller cancelled the wait/u);
	await waitTurn();
	assert.equal(messages.at(-1).type, "watermark-alignment-wait-cancel");
});

test("checkpoint waits detect aborts during listener registration", async () => {
	const client = checkpointClient(1, 2, []);
	const snapshotFailure = new Error("snapshot registration abort");
	await assert.rejects(
		client.waitForSnapshot(abortDuringListenerRegistration(snapshotFailure)),
		(error) => error === snapshotFailure,
	);
	const recoveryFailure = new Error("recovery registration abort");
	await assert.rejects(
		client.waitForRecovery(abortDuringListenerRegistration(recoveryFailure)),
		(error) => error === recoveryFailure,
	);
	const requestFailure = new Error("request registration abort");
	await assert.rejects(
		client.waitUntilAllowed(
			"p",
			abortDuringListenerRegistration(requestFailure),
		),
		(error) => error === requestFailure,
	);
	const handlerFailure = new Error("handler registration abort");
	await assert.rejects(
		client.waitForWatermarkAlignmentHandler(
			abortDuringListenerRegistration(handlerFailure),
		),
		(error) => error === handlerFailure,
	);

	const stringAbort = new AbortController();
	const stringWait = client.waitForSnapshot(stringAbort.signal);
	stringAbort.abort("snapshot aborted");
	await assert.rejects(stringWait, /snapshot aborted/u);
});

test("checkpoint RPCs relay coordinator errors and ignore settled requests", async () => {
	const messages = [];
	const client = checkpointClient(1, 2, messages);
	const wait = client.waitUntilAllowed("p", new AbortController().signal);
	await waitTurn();
	await client.handleMessage({
		type: "watermark-alignment-wait-result",
		requestId: messages.at(-1).requestId,
		error: { name: "Blocked", message: "watermark wait failed" },
	});
	await assert.rejects(wait, /watermark wait failed/u);

	const state = client.getAlignmentState("p");
	await waitTurn();
	await client.handleMessage({
		type: "watermark-alignment-state-result",
		requestId: messages.at(-1).requestId,
		error: { name: "StateFailure", message: "alignment state failed" },
	});
	await assert.rejects(state, /alignment state failed/u);

	let sendFailure;
	const racing = checkpointClient(1, 2, []);
	racing.transport.send = () =>
		new Promise((_resolve, reject) => {
			sendFailure = reject;
		});
	const responseWins = racing.awaitWorkerGroupCompletion();
	await waitTurn();
	await racing.handleMessage({
		type: "worker-group-finish-result",
		requestId: "1:1",
	});
	await responseWins;
	sendFailure(new Error("late send failure"));
	await waitTurn();

	let abortListener;
	const signal = {
		aborted: false,
		reason: new Error("late abort"),
		throwIfAborted() {},
		addEventListener(_type, listener) {
			abortListener = listener;
		},
		removeEventListener() {},
	};
	const abortRace = racing.waitUntilAllowed("p", signal);
	await waitTurn();
	await racing.handleMessage({
		type: "watermark-alignment-wait-result",
		requestId: "1:2",
	});
	await abortRace;
	abortListener();
});

test("checkpoint clients release signal-bound waiters during recovery and shutdown", async () => {
	const messages = [];
	const client = checkpointClient(0, 2, messages);
	const alignment = {
		async reportWatermark() {},
		async reportStatus() {},
		async finish() {},
		async waitUntilAllowed() {},
		async getAlignmentState() {
			return { alignedWatermark: 4, maxAllowedDriftMs: 2 };
		},
	};
	const request = client.handleMessage({
		type: "watermark-alignment-wait-request",
		requestId: "handler-ready",
		participantId: "1:0",
	});
	await waitTurn();
	client.registerWatermarkAlignmentHandler(alignment);
	await request;
	assert.equal(messages.at(-1).type, "watermark-alignment-wait-result");
	await client.waitUntilAllowed("1:0", new AbortController().signal);
	await client.handleMessage({
		type: "watermark-alignment-state-request",
		requestId: "handler-state",
		participantId: "1:0",
	});
	assert.deepEqual(messages.at(-1).state, {
		alignedWatermark: 4,
		maxAllowedDriftMs: 2,
	});

	const follower = checkpointClient(1, 2, []);
	await assert.rejects(
		follower.handleMessage({
			type: "watermark-alignment-report",
			operation: { kind: "finish", participantId: "1:0" },
		}),
		/Only worker 0/u,
	);

	const recoveryAbort = new AbortController();
	const recovery = client.waitForRecovery(recoveryAbort.signal);
	await client.handleMessage({ type: "checkpoint-recovered" });
	await recovery;

	const snapshotValue = {
		jobName: "job",
		graphSignature: "graph",
		checkpointId: 9n,
		states: new Map(),
		pendingSinkCommits: new Map(),
	};
	const resolvedSnapshotAbort = new AbortController();
	const resolvedSnapshot = client.waitForSnapshot(resolvedSnapshotAbort.signal);
	const snapshotAbort = new AbortController();
	const snapshot = client.waitForSnapshot(snapshotAbort.signal);
	await client.handleMessage({
		type: "checkpoint-snapshot",
		snapshot: { ...snapshotValue },
	});
	assert.deepEqual(await resolvedSnapshot, snapshotValue);
	const recoveryAtCloseAbort = new AbortController();
	const recoveryAtClose = client.waitForRecovery(recoveryAtCloseAbort.signal);
	const close = new Error("checkpoint runtime stopped");
	client.close(close);
	await assert.rejects(snapshot, /checkpoint runtime stopped/u);
	await assert.rejects(recoveryAtClose, /checkpoint runtime stopped/u);
	await assert.rejects(client.waitForSnapshot(), /checkpoint runtime stopped/u);

	const deferredCommitter = checkpointClient(0, 1, []);
	const pendingCommit = deferredCommitter.commitSink(0, 1, barrier, "value");
	await waitTurn();
	deferredCommitter.close(new Error("committer wait stopped"));
	await assert.rejects(pendingCommit, /committer wait stopped/u);

	const noHandlerMessages = [];
	const waitingForHandler = checkpointClient(0, 2, noHandlerMessages);
	const pendingHandler = waitingForHandler.handleMessage({
		type: "watermark-alignment-wait-request",
		requestId: "close-handler",
		participantId: "1:0",
	});
	await waitTurn();
	waitingForHandler.close(new Error("alignment handler stopped"));
	await pendingHandler;
	assert.match(
		noHandlerMessages.at(-1).error.message,
		/alignment handler stopped/u,
	);

	const handlerWaiter = checkpointClient(0, 2, []);
	const handlerSignal = new AbortController().signal;
	const missingHandlerWait =
		handlerWaiter.waitForWatermarkAlignmentHandler(handlerSignal);
	handlerWaiter.close(new Error("handler waiter stopped"));
	await assert.rejects(missingHandlerWait, /handler waiter stopped/u);
	await assert.rejects(
		handlerWaiter.waitForWatermarkAlignmentHandler(),
		/handler waiter stopped/u,
	);

	const failedTransport = new WorkerCheckpointClient(1, 2, {
		async send() {
			throw new Error("alignment transport failed");
		},
	});
	await assert.rejects(
		failedTransport.getAlignmentState(
			"transport-failure",
			new AbortController().signal,
		),
		/alignment transport failed/u,
	);
	failedTransport.close();
});
