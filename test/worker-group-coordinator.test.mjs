import assert from "node:assert/strict";
import test from "node:test";
import { serialize } from "node:v8";
import { WorkerGroupCoordinator } from "../dist/stream/worker-group-coordinator.js";

const workers = [
	{ id: "worker-0", slots: 2 },
	{ id: "worker-1", slots: 2 },
];
const plan = {
	nodes: [{ id: 1, name: "source", parallelism: 2, inputs: [] }],
	sinks: [],
};
const result = {
	jobName: "job",
	executionId: "run",
	durationMs: 1,
	sinks: [],
	metrics: [],
};

function endpoints(coordinator, rejects = new Map()) {
	const sent = [[], []];
	const closed = [[], []];
	for (let index = 0; index < workers.length; index += 1) {
		coordinator.attachWorker(index, {
			send(message) {
				sent[index].push(message);
				const failure = rejects.get(`${index}:${message.type}`);
				return failure ? Promise.reject(failure) : Promise.resolve();
			},
			close(error) {
				closed[index].push(error);
			},
		});
	}
	return { sent, closed };
}

function turn() {
	return new Promise((resolve) => setTimeout(resolve, 0));
}

test("worker groups agree on plans, route checkpoint traffic, and collect completion", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	const { sent, closed } = endpoints(coordinator);
	assert.throws(() => new WorkerGroupCoordinator([]), /at least one/u);
	assert.throws(
		() => coordinator.attachWorker(2, { send: async () => {}, close() {} }),
		/outside/u,
	);
	assert.throws(
		() => coordinator.attachWorker(0, { send: async () => {}, close() {} }),
		/already connected/u,
	);

	const savepoint = coordinator.triggerSavepoint("/tmp/savepoint");
	coordinator.receive(0, { type: "ready" });
	assert.equal(sent[0][0].type, "savepoint");
	assert.equal(sent[0][0].path, "/tmp/savepoint");
	coordinator.receive(1, { type: "ready" });
	coordinator.receive(0, { type: "plan", plan, checkpointIntervalMs: 500 });
	assert.equal(
		sent[0].some(({ type }) => type === "schedule"),
		false,
	);
	coordinator.receive(1, { type: "plan", plan, checkpointIntervalMs: 500 });
	assert.equal(sent[0].at(-1).type, "schedule");
	assert.deepEqual(sent[0].at(-1).schedule, sent[1].at(-1).schedule);

	const snapshot = { jobName: "job", checkpointId: 1n };
	for (const message of [
		{ type: "checkpoint-snapshot", snapshot },
		{ type: "checkpoint-trigger", checkpointId: 1n },
		{ type: "checkpoint-complete", checkpointId: 1n },
		{ type: "checkpoint-aborted", checkpointId: 1n },
		{ type: "checkpoint-recovered" },
	])
		coordinator.receive(0, message);
	await turn();
	assert.deepEqual(
		sent[1].slice(-5).map(({ type }) => type),
		[
			"checkpoint-snapshot",
			"checkpoint-trigger",
			"checkpoint-complete",
			"checkpoint-aborted",
			"checkpoint-recovered",
		],
	);

	coordinator.receive(1, {
		type: "checkpoint-ack-request",
		requestId: "ack-1",
		checkpointSinkId: 4,
		barrier: { kind: "checkpoint", checkpointId: 1n, states: new Map() },
		committable: "c",
	});
	await turn();
	assert.equal(sent[0].at(-1).type, "checkpoint-ack-request");
	coordinator.receive(0, { type: "checkpoint-ack-result", requestId: "ack-1" });
	await turn();
	assert.equal(sent[1].at(-1).type, "checkpoint-ack-result");
	coordinator.receive(1, {
		type: "checkpoint-sink-finished",
		checkpointSinkId: 4,
	});
	await turn();
	assert.equal(sent[0].at(-1).type, "checkpoint-sink-finished");

	coordinator.receive(0, {
		type: "checkpoint-commit-request",
		requestId: "commit-1",
		ownerWorkerIndex: 1,
		sinkId: 4,
		barrier: { kind: "checkpoint", checkpointId: 1n, states: new Map() },
		committable: "commit",
	});
	await turn();
	assert.equal(sent[1].at(-1).type, "checkpoint-commit-request");
	coordinator.receive(1, {
		type: "checkpoint-commit-result",
		requestId: "commit-1",
		state: "done",
	});
	await turn();
	assert.equal(sent[0].at(-1).type, "checkpoint-commit-result");

	coordinator.receive(1, {
		type: "watermark-alignment-report",
		operation: { kind: "watermark", participantId: "1:0", watermark: 12 },
	});
	coordinator.receive(1, {
		type: "watermark-alignment-report",
		operation: { kind: "status", participantId: "1:0", status: "idle" },
	});
	coordinator.receive(1, {
		type: "watermark-alignment-report",
		operation: { kind: "finish", participantId: "1:0" },
	});
	coordinator.receive(1, {
		type: "watermark-alignment-wait-request",
		requestId: "wait-1",
		participantId: "1:0",
	});
	await turn();
	coordinator.receive(0, {
		type: "watermark-alignment-wait-result",
		requestId: "wait-1",
	});
	await turn();
	assert.equal(sent[1].at(-1).type, "watermark-alignment-wait-result");
	coordinator.receive(1, {
		type: "watermark-alignment-wait-request",
		requestId: "wait-2",
		participantId: "1:0",
	});
	coordinator.receive(1, {
		type: "watermark-alignment-wait-cancel",
		requestId: "wait-2",
	});
	await turn();
	assert.equal(sent[0].at(-1).type, "watermark-alignment-wait-cancel");

	coordinator.receive(0, {
		type: "worker-group-finish-request",
		requestId: "finish-a",
	});
	coordinator.receive(1, {
		type: "worker-group-finish-request",
		requestId: "finish-b",
	});
	await turn();
	assert.deepEqual(
		sent.map((messages) => messages.at(-1)),
		[
			{ type: "worker-group-finish-result", requestId: "finish-a" },
			{ type: "worker-group-finish-result", requestId: "finish-b" },
		],
	);

	coordinator.receive(0, {
		type: "savepoint-completed",
		requestId: "group-1",
		path: "/tmp/saved",
	});
	assert.equal(await savepoint, "/tmp/saved");
	const failedSavepoint = coordinator.triggerSavepoint("/tmp/fail");
	coordinator.receive(0, {
		type: "savepoint-failed",
		requestId: "group-2",
		error: { name: "Error", message: "save failed" },
	});
	await assert.rejects(failedSavepoint, /save failed/u);
	await assert.rejects(coordinator.triggerSavepoint(" "), /must not be empty/u);

	const publish = {
		type: "exchange-publish",
		deliveryId: 1,
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 1,
		exchangeId: "edge",
		targetSubtask: 0,
		payload: { kind: "element", element: { kind: "record", value: "x" } },
	};
	coordinator.receive(0, publish);
	await turn();
	assert.equal(sent[1].at(-1).type, "exchange-deliver");
	coordinator.receive(1, {
		type: "exchange-consumed",
		deliveryId: 1,
		sourceWorker: 0,
	});
	await turn();
	assert.equal(sent[0].at(-1).type, "exchange-ack");

	coordinator.receive(0, { type: "completed", payload: serialize(result) });
	coordinator.receive(1, { type: "completed", payload: serialize(result) });
	const completion = await coordinator.completion;
	assert.deepEqual(
		completion.workers.map(({ workerId }) => workerId),
		["worker-0", "worker-1"],
	);
	assert.equal(coordinator.hasCompleted(0), true);
	assert.equal(coordinator.hasCompleted(2), false);
	assert.equal(closed[0].length, 1);
	assert.equal(closed[1].length, 1);
	await assert.rejects(
		coordinator.triggerSavepoint("/tmp/late"),
		/already completed/u,
	);
	coordinator.cancel("late cancellation");
	coordinator.failWorker(0, new Error("late worker failure"));
	coordinator.close(new Error("late group close"));
});

test("worker groups reject inconsistent plans, malformed messages, and failed workers", async () => {
	const mismatch = new WorkerGroupCoordinator(workers);
	endpoints(mismatch);
	mismatch.receive(0, { type: "plan", plan, checkpointIntervalMs: 100 });
	mismatch.receive(1, { type: "plan", plan, checkpointIntervalMs: 200 });
	await assert.rejects(mismatch.completion, /different checkpoint intervals/u);

	const planMismatch = new WorkerGroupCoordinator(workers);
	endpoints(planMismatch);
	planMismatch.receive(0, { type: "plan", plan });
	planMismatch.receive(1, { type: "plan", plan: { nodes: [], sinks: [] } });
	await assert.rejects(planMismatch.completion, /different execution plans/u);

	const badSchedule = new WorkerGroupCoordinator(workers);
	endpoints(badSchedule);
	badSchedule.receive(0, {
		type: "plan",
		plan: {
			nodes: [{ id: 1, name: "wide", parallelism: 9, inputs: [] }],
			sinks: [],
		},
	});
	badSchedule.receive(1, {
		type: "plan",
		plan: {
			nodes: [{ id: 1, name: "wide", parallelism: 9, inputs: [] }],
			sinks: [],
		},
	});
	await assert.rejects(badSchedule.completion, /slots/u);

	const duplicatePlan = new WorkerGroupCoordinator(workers);
	endpoints(duplicatePlan);
	duplicatePlan.receive(0, { type: "plan", plan });
	duplicatePlan.receive(0, { type: "plan", plan });
	await assert.rejects(duplicatePlan.completion, /twice/u);

	const malformed = new WorkerGroupCoordinator(workers);
	endpoints(malformed);
	malformed.receive(0, {});
	await assert.rejects(malformed.completion, /invalid message/u);

	const unknown = new WorkerGroupCoordinator(workers);
	endpoints(unknown);
	unknown.receive(0, { type: "unknown" });
	await assert.rejects(unknown.completion, /invalid message/u);

	for (const operation of [{}, { kind: "finish", participantId: "invalid" }]) {
		const invalidAlignment = new WorkerGroupCoordinator(workers);
		endpoints(invalidAlignment);
		invalidAlignment.receive(1, {
			type: "watermark-alignment-report",
			operation,
		});
		await assert.rejects(
			invalidAlignment.completion,
			/invalid watermark alignment report/u,
		);
	}

	const failed = new WorkerGroupCoordinator(workers);
	endpoints(failed);
	failed.receive(0, {
		type: "failed",
		error: { name: "RangeError", message: "worker failed" },
	});
	await assert.rejects(
		failed.completion,
		(error) =>
			error.name === "RangeError" && /worker failed/u.test(error.message),
	);

	const failedWithStack = new WorkerGroupCoordinator(workers);
	endpoints(failedWithStack);
	failedWithStack.receive(0, {
		type: "failed",
		error: {
			name: "Error",
			message: "worker failed with stack",
			stack: "worker stack",
		},
	});
	await assert.rejects(
		failedWithStack.completion,
		(error) => error.stack === "worker stack",
	);
});

test("worker groups report the first failure that crossed an exchange over the failures it caused", async () => {
	let deliveryId = 0;
	const publish = (coordinator, sourceWorker, payload) =>
		coordinator.receive(sourceWorker, {
			type: "exchange-publish",
			deliveryId: ++deliveryId,
			sourceWorker,
			sourceSubtask: 0,
			targetWorker: 1 - sourceWorker,
			exchangeId: "edge",
			targetSubtask: 0,
			payload,
		});
	const original = {
		name: "OrderRejectedError",
		message: "order 7 rejected",
		properties: { code: "E_ORDER" },
	};
	const wrapper = { name: "Error", message: "the sink read a failed input" };

	// Either worker's wrapper of the failure reports the failure itself.
	for (const reportingWorker of [0, 1]) {
		const wrapped = new WorkerGroupCoordinator(workers);
		const { sent } = endpoints(wrapped);
		publish(wrapped, 1, { kind: "failure", message: "", error: original });
		publish(wrapped, 0, {
			kind: "failure",
			message: "",
			error: { name: "Error", message: "a later failure" },
		});
		await turn();
		assert.equal(sent[0][0].type, "exchange-deliver");
		wrapped.receive(reportingWorker, { type: "failed", error: wrapper });
		await assert.rejects(wrapped.completion, (error) => {
			assert.equal(error.name, "OrderRejectedError");
			assert.equal(error.code, "E_ORDER");
			return true;
		});
	}

	// A report of the same error wins over a copy shortened to fit a frame.
	const same = new WorkerGroupCoordinator(workers);
	endpoints(same);
	publish(same, 1, {
		kind: "failure",
		message: original.message,
		error: { name: original.name, message: original.message },
	});
	same.receive(1, { type: "failed", error: original });
	await assert.rejects(same.completion, (error) => error.code === "E_ORDER");

	// Failures without a description, such as an older worker sends, and
	// malformed payloads leave the report as it is.
	const undescribed = new WorkerGroupCoordinator(workers);
	endpoints(undescribed);
	for (const payload of [
		{ kind: "failure", message: "older worker" },
		{ kind: "failure", message: "malformed", error: "not described" },
		{ kind: "end" },
		"not a payload",
		undefined,
	]) {
		publish(undescribed, 1, payload);
	}
	undescribed.receive(0, { type: "failed", error: wrapper });
	await assert.rejects(undescribed.completion, /the sink read a failed input/u);
});

test("worker groups fail when exchange relay transport fails", async () => {
	const failure = new Error("exchange relay failed");
	const coordinator = new WorkerGroupCoordinator(workers);
	endpoints(coordinator, new Map([["0:source-split-request", failure]]));
	coordinator.receive(1, {
		type: "source-split-request",
		requestId: 1,
		sourceId: 3,
		sourceWorker: 1,
		sourceSubtask: 0,
		action: { kind: "split-request" },
	});
	await assert.rejects(coordinator.completion, /exchange relay failed/u);
});

test("worker-group savepoint replies and endpoint failures settle pending RPCs", async () => {
	const savepointErrors = new Map([
		["0:savepoint", new Error("savepoint send broke")],
	]);
	const savepointCoordinator = new WorkerGroupCoordinator(workers);
	const savepointEndpoints = endpoints(savepointCoordinator, savepointErrors);
	savepointCoordinator.receive(0, { type: "ready" });
	const failedSavepoint =
		savepointCoordinator.triggerSavepoint("/tmp/send-error");
	await assert.rejects(failedSavepoint, /send broke/u);
	assert.equal(savepointEndpoints.sent[0].at(-1).type, "savepoint");
	savepointCoordinator.close(new Error("done"));
	await assert.rejects(savepointCoordinator.completion, /done/u);

	const abort = new AbortController();
	const abortedCoordinator = new WorkerGroupCoordinator(workers, abort.signal);
	const abortedEndpoints = endpoints(abortedCoordinator);
	abortedCoordinator.receive(0, { type: "ready" });
	abort.abort(new Error("operator cancelled"));
	await turn();
	assert.ok(
		abortedEndpoints.sent[0].some(
			({ type, reason }) =>
				type === "cancel" && reason === "operator cancelled",
		),
	);
	abortedCoordinator.close("cancel response");
	await assert.rejects(abortedCoordinator.completion, /cancel response/u);

	const endpointFailure = new WorkerGroupCoordinator(workers);
	const ackFailure = new Error("ack send broke");
	ackFailure.stack = undefined;
	const endpointErrors = new Map([["0:checkpoint-ack-request", ackFailure]]);
	const failedEndpoints = endpoints(endpointFailure, endpointErrors);
	endpointFailure.receive(0, { type: "ready" });
	endpointFailure.receive(1, { type: "ready" });
	endpointFailure.receive(1, {
		type: "checkpoint-ack-request",
		requestId: "ack-failure",
		checkpointSinkId: 1,
		barrier: { kind: "checkpoint", checkpointId: 1n, states: new Map() },
		committable: null,
	});
	await turn();
	assert.equal(failedEndpoints.sent[1].at(-1).type, "checkpoint-ack-result");
	assert.match(failedEndpoints.sent[1].at(-1).error.message, /ack send broke/u);
	endpointFailure.close();
	await assert.rejects(endpointFailure.completion, /closed/u);
});

test("worker groups reject savepoint replies from workers that were not asked", async () => {
	for (const reply of [
		{ type: "savepoint-completed", requestId: "group-1", path: "/tmp/forged" },
		{
			type: "savepoint-failed",
			requestId: "group-1",
			error: { name: "Error", message: "forged failure" },
		},
	]) {
		const coordinator = new WorkerGroupCoordinator(workers);
		endpoints(coordinator);
		coordinator.receive(0, { type: "ready" });
		coordinator.receive(1, { type: "ready" });
		const savepoint = coordinator.triggerSavepoint("/tmp/requested");
		coordinator.receive(1, reply);
		const protocolError =
			/Worker 1 answered a savepoint request sent to worker 0/u;
		await assert.rejects(savepoint, protocolError);
		await assert.rejects(coordinator.completion, protocolError);
	}
});

test("worker group completion rejects a savepoint that is still pending", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	endpoints(coordinator);
	coordinator.receive(0, { type: "ready" });
	coordinator.receive(1, { type: "ready" });
	const savepoint = coordinator.triggerSavepoint("/tmp/pending");

	// Worker 0 takes savepoints, so the savepoint fails once worker 0 is done.
	coordinator.receive(0, { type: "completed", payload: serialize(result) });
	await assert.rejects(savepoint, {
		message: "Worker 0 completed before the savepoint finished",
	});
	coordinator.receive(1, { type: "completed", payload: serialize(result) });
	await coordinator.completion;
});

test("worker groups accept source relay exchange message variants", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	const { sent } = endpoints(coordinator);
	coordinator.receive(0, {
		type: "source-split-request-result",
		requestId: 1,
		sourceWorker: 0,
		targetWorker: 1,
	});
	coordinator.receive(0, {
		type: "source-split-delivery",
		deliveryId: 2,
		sourceId: 3,
		sourceWorker: 0,
		targetWorker: 1,
		targetSubtask: 0,
		action: { kind: "no-more" },
	});
	coordinator.receive(1, {
		type: "source-split-delivery-result",
		deliveryId: 2,
		sourceWorker: 0,
		targetWorker: 1,
	});
	coordinator.receive(1, {
		type: "source-reader-finished",
		sourceId: 3,
		sourceWorker: 1,
		sourceSubtask: 0,
	});
	await turn();
	assert.deepEqual(
		sent[0].map(({ type }) => type),
		["source-split-delivery-result", "source-reader-finished"],
	);
	assert.deepEqual(
		sent[1].map(({ type }) => type),
		["source-split-request-result", "source-split-delivery"],
	);
	coordinator.close();
	await assert.rejects(coordinator.completion, /closed/u);
});

test("worker groups cancel unfinished workers after a peer completes", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	const { sent } = endpoints(coordinator);
	coordinator.receive(0, { type: "ready" });
	coordinator.receive(1, { type: "ready" });
	coordinator.receive(0, { type: "completed", payload: serialize(result) });

	coordinator.cancel("remaining worker stopped");
	assert.equal(
		sent[0].some(({ type }) => type === "cancel"),
		false,
	);
	assert.equal(
		sent[1].some(({ type }) => type === "cancel"),
		true,
	);

	coordinator.receive(1, { type: "completed", payload: serialize(result) });
	await coordinator.completion;
});

test("worker groups relay cancellation from an already-aborted signal after attach", async () => {
	const abort = new AbortController();
	abort.abort(new Error("already cancelled"));
	const coordinator = new WorkerGroupCoordinator(workers, abort.signal);
	const { sent } = endpoints(coordinator);
	coordinator.receive(0, { type: "ready" });
	assert.deepEqual(sent[0], [{ type: "cancel", reason: "already cancelled" }]);
	coordinator.close(new Error("cleanup"));
	await assert.rejects(coordinator.completion, /cleanup/u);
});

test("worker groups reject malformed checkpoint coordination messages", async () => {
	const rejectMessage = async (workerIndex, message, expected) => {
		const coordinator = new WorkerGroupCoordinator(workers);
		endpoints(coordinator);
		coordinator.receive(workerIndex, message);
		await assert.rejects(coordinator.completion, expected);
	};

	await rejectMessage(
		0,
		{ type: "completed", payload: Buffer.from("invalid") },
		/deserialize/u,
	);
	await rejectMessage(
		0,
		{ type: "worker-group-finish-result", requestId: "unexpected" },
		/group completion result/u,
	);
	await rejectMessage(
		0,
		{ type: "checkpoint-ack-request", requestId: "leader-ack" },
		/invalid or duplicate checkpoint acknowledgement/u,
	);
	await rejectMessage(
		1,
		{ type: "checkpoint-ack-result", requestId: "follower-result" },
		/cannot send checkpoint-ack-result/u,
	);
	await rejectMessage(
		0,
		{ type: "checkpoint-sink-finished", checkpointSinkId: 1 },
		/must finish its checkpoint sinks locally/u,
	);
	await rejectMessage(
		1,
		{
			type: "checkpoint-commit-request",
			requestId: "follower-commit",
			ownerWorkerIndex: 1,
		},
		/cannot send checkpoint-commit-request/u,
	);
	await rejectMessage(
		0,
		{
			type: "checkpoint-commit-request",
			requestId: "bad-owner-zero",
			ownerWorkerIndex: 0,
		},
		/invalid or duplicate sink commit request/u,
	);
	await rejectMessage(
		0,
		{
			type: "checkpoint-commit-request",
			requestId: "bad-owner-outside",
			ownerWorkerIndex: 2,
		},
		/invalid or duplicate sink commit request/u,
	);
	await rejectMessage(
		0,
		{
			type: "watermark-alignment-report",
			operation: { kind: "finish", participantId: "1:0" },
		},
		/invalid watermark alignment report/u,
	);
	await rejectMessage(
		1,
		{
			type: "watermark-alignment-report",
			operation: {
				kind: "watermark",
				participantId: "1:0",
				watermark: Number.NaN,
			},
		},
		/invalid watermark alignment report/u,
	);
	await rejectMessage(
		1,
		{
			type: "watermark-alignment-report",
			operation: {
				kind: "watermark",
				participantId: "1:0",
				watermark: Number.NEGATIVE_INFINITY,
			},
		},
		/invalid watermark alignment report/u,
	);
	await rejectMessage(
		1,
		{
			type: "watermark-alignment-report",
			operation: { kind: "status", participantId: "1:0", status: "paused" },
		},
		/invalid watermark alignment report/u,
	);
	await rejectMessage(
		1,
		{
			type: "watermark-alignment-report",
			operation: { kind: "unknown", participantId: "1:0" },
		},
		/invalid watermark alignment report/u,
	);
	await rejectMessage(
		0,
		{
			type: "watermark-alignment-wait-request",
			requestId: "leader-wait",
			participantId: "1:0",
		},
		/invalid watermark alignment wait request/u,
	);
	for (const [index, participantId] of [
		"",
		"1:",
		"x:0",
		"1:x",
		"1:-1",
		1,
	].entries()) {
		await rejectMessage(
			1,
			{
				type: "watermark-alignment-wait-request",
				requestId: `bad-participant-${index}`,
				participantId,
			},
			/invalid watermark alignment wait request/u,
		);
	}
	await rejectMessage(
		1,
		{ type: "watermark-alignment-wait-result", requestId: "follower-result" },
		/cannot send watermark-alignment-wait-result/u,
	);
	await rejectMessage(2, { type: "ready" }, /invalid message/u);
	const unknownCancel = new WorkerGroupCoordinator(workers);
	endpoints(unknownCancel);
	unknownCancel.receive(1, {
		type: "watermark-alignment-wait-cancel",
		requestId: "unknown-cancel",
	});
	unknownCancel.close(new Error("unknown cancel ignored"));
	await assert.rejects(unknownCancel.completion, /unknown cancel ignored/u);

	const missingEndpoint = new WorkerGroupCoordinator(workers);
	const sourceMessages = [];
	missingEndpoint.attachWorker(0, {
		async send(message) {
			sourceMessages.push(message);
		},
		close() {},
	});
	missingEndpoint.receive(0, {
		type: "exchange-publish",
		deliveryId: 100,
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 1,
		exchangeId: "edge",
		targetSubtask: 0,
		payload: { kind: "element", element: { kind: "record", value: "x" } },
	});
	await turn();
	assert.equal(sourceMessages[0]?.type, "exchange-failed");
	assert.match(sourceMessages[0]?.message, /outside the group/u);
	missingEndpoint.close(new Error("exchange route complete"));
	await assert.rejects(missingEndpoint.completion, /exchange route complete/u);

	const duplicateFinish = new WorkerGroupCoordinator(workers);
	endpoints(duplicateFinish);
	duplicateFinish.receive(0, {
		type: "worker-group-finish-request",
		requestId: "finish-first",
	});
	duplicateFinish.receive(0, {
		type: "worker-group-finish-request",
		requestId: "finish-second",
	});
	await assert.rejects(
		duplicateFinish.completion,
		/reported group completion twice/u,
	);

	const duplicateAck = new WorkerGroupCoordinator(workers);
	endpoints(duplicateAck);
	const ack = {
		type: "checkpoint-ack-request",
		requestId: "duplicate-ack",
		checkpointSinkId: 1,
	};
	duplicateAck.receive(1, ack);
	duplicateAck.receive(1, ack);
	await assert.rejects(
		duplicateAck.completion,
		/invalid or duplicate checkpoint acknowledgement/u,
	);

	const duplicateCommit = new WorkerGroupCoordinator(workers);
	endpoints(duplicateCommit);
	const commit = {
		type: "checkpoint-commit-request",
		requestId: "duplicate-commit",
		ownerWorkerIndex: 1,
	};
	duplicateCommit.receive(0, commit);
	duplicateCommit.receive(0, commit);
	await assert.rejects(
		duplicateCommit.completion,
		/invalid or duplicate sink commit request/u,
	);

	const duplicateWait = new WorkerGroupCoordinator(workers);
	endpoints(duplicateWait);
	const wait = {
		type: "watermark-alignment-wait-request",
		requestId: "duplicate-wait",
		participantId: "1:0",
	};
	duplicateWait.receive(1, wait);
	duplicateWait.receive(1, wait);
	await assert.rejects(
		duplicateWait.completion,
		/invalid watermark alignment wait request/u,
	);

	const unknownReplies = new WorkerGroupCoordinator(workers);
	endpoints(unknownReplies);
	unknownReplies.receive(0, {
		type: "checkpoint-ack-result",
		requestId: "unknown-ack",
	});
	unknownReplies.receive(1, {
		type: "checkpoint-commit-result",
		requestId: "unknown-commit",
	});
	unknownReplies.receive(0, {
		type: "watermark-alignment-wait-result",
		requestId: "unknown-wait",
	});
	unknownReplies.receive(1, {
		type: "watermark-alignment-wait-cancel",
		requestId: "unknown-cancel",
	});
	unknownReplies.close(new Error("ignored protocol replies"));
	await assert.rejects(unknownReplies.completion, /ignored protocol replies/u);

	const malformedCompletion = new WorkerGroupCoordinator(workers);
	endpoints(malformedCompletion);
	malformedCompletion.receive(0, {
		type: "completed",
		payload: Buffer.from("not serialized"),
	});
	await assert.rejects(
		malformedCompletion.completion,
		/invalid or unsupported/i,
	);

	const pending = new WorkerGroupCoordinator(workers);
	endpoints(pending);
	const savepoint = pending.triggerSavepoint("/tmp/pending");
	pending.receive(1, {
		type: "checkpoint-ack-request",
		requestId: "pending-ack",
		checkpointSinkId: 1,
	});
	pending.receive(0, {
		type: "checkpoint-commit-request",
		requestId: "pending-commit",
		ownerWorkerIndex: 1,
	});
	pending.receive(1, {
		type: "watermark-alignment-wait-request",
		requestId: "pending-wait",
		participantId: "1:0",
	});
	pending.receive(0, {
		type: "worker-group-finish-request",
		requestId: "pending-finish",
	});
	pending.close(new Error("group stopped with pending work"));
	await assert.rejects(savepoint, /group stopped with pending work/u);
	await assert.rejects(pending.completion, /group stopped with pending work/u);
});

test("worker groups route checkpoint send failures to the waiting peer", async () => {
	const commitFailure = new WorkerGroupCoordinator(workers);
	const commitEndpoints = endpoints(
		commitFailure,
		new Map([
			["1:checkpoint-commit-request", new Error("commit request send broke")],
		]),
	);
	commitFailure.receive(0, { type: "ready" });
	commitFailure.receive(1, { type: "ready" });
	commitFailure.receive(0, {
		type: "checkpoint-commit-request",
		requestId: "commit-failure",
		ownerWorkerIndex: 1,
	});
	await turn();
	const commitResult = commitEndpoints.sent[0].find(
		({ type }) => type === "checkpoint-commit-result",
	);
	assert.match(commitResult.error.message, /commit request send broke/u);
	commitFailure.close(new Error("commit routing complete"));
	await assert.rejects(commitFailure.completion, /commit routing complete/u);

	const waitFailure = new WorkerGroupCoordinator(workers);
	const waitEndpoints = endpoints(
		waitFailure,
		new Map([
			[
				"0:watermark-alignment-wait-request",
				new Error("wait request send broke"),
			],
		]),
	);
	waitFailure.receive(0, { type: "ready" });
	waitFailure.receive(1, { type: "ready" });
	waitFailure.receive(1, {
		type: "watermark-alignment-wait-request",
		requestId: "wait-failure",
		participantId: "1:0",
	});
	await turn();
	const waitResult = waitEndpoints.sent[1].find(
		({ type }) => type === "watermark-alignment-wait-result",
	);
	assert.match(waitResult.error.message, /wait request send broke/u);
	waitFailure.close(new Error("wait routing complete"));
	await assert.rejects(waitFailure.completion, /wait routing complete/u);

	const resultFailure = new WorkerGroupCoordinator(workers);
	const resultEndpoints = endpoints(
		resultFailure,
		new Map([
			[
				"1:watermark-alignment-wait-result",
				new Error("wait result send broke"),
			],
		]),
	);
	resultFailure.receive(0, { type: "ready" });
	resultFailure.receive(1, { type: "ready" });
	resultFailure.receive(1, {
		type: "watermark-alignment-wait-request",
		requestId: "wait-result",
		participantId: "1:0",
	});
	await turn();
	resultFailure.receive(0, {
		type: "watermark-alignment-wait-result",
		requestId: "wait-result",
	});
	await assert.rejects(
		resultFailure.completion,
		/Could not return watermark alignment wait result/u,
	);
	await turn();
	assert.ok(resultEndpoints.closed[1].length > 0);

	const finishFailure = new WorkerGroupCoordinator(workers);
	const finishEndpoints = endpoints(
		finishFailure,
		new Map([
			["1:worker-group-finish-result", new Error("finish result send broke")],
		]),
	);
	finishFailure.receive(0, { type: "ready" });
	finishFailure.receive(1, { type: "ready" });
	finishFailure.receive(0, {
		type: "worker-group-finish-request",
		requestId: "finish-a",
	});
	finishFailure.receive(1, {
		type: "worker-group-finish-request",
		requestId: "finish-b",
	});
	await assert.rejects(
		finishFailure.completion,
		/Could not return worker group completion/u,
	);
	await turn();
	assert.ok(finishEndpoints.closed[1].length > 0);

	const controlFailure = new WorkerGroupCoordinator(workers);
	const controlEndpoints = endpoints(
		controlFailure,
		new Map([
			["1:checkpoint-trigger", new Error("checkpoint trigger send broke")],
		]),
	);
	controlFailure.receive(0, { type: "ready" });
	controlFailure.receive(1, { type: "ready" });
	controlFailure.receive(0, { type: "checkpoint-trigger", checkpointId: 1n });
	await assert.rejects(
		controlFailure.completion,
		/checkpoint trigger send broke/u,
	);
	await turn();
	assert.ok(controlEndpoints.closed[1].length > 0);

	const cancelFailure = new WorkerGroupCoordinator(workers);
	const cancelEndpoints = endpoints(
		cancelFailure,
		new Map([
			[
				"0:watermark-alignment-wait-cancel",
				new Error("wait cancel send broke"),
			],
		]),
	);
	cancelFailure.receive(0, { type: "ready" });
	cancelFailure.receive(1, { type: "ready" });
	cancelFailure.receive(1, {
		type: "watermark-alignment-wait-request",
		requestId: "wait-cancel",
		participantId: "1:0",
	});
	await turn();
	cancelFailure.receive(1, {
		type: "watermark-alignment-wait-cancel",
		requestId: "wait-cancel",
	});
	await assert.rejects(cancelFailure.completion, /wait cancel send broke/u);
	await turn();
	assert.ok(cancelEndpoints.closed[0].length > 0);

	const acknowledgementFailure = new WorkerGroupCoordinator(workers);
	const acknowledgementEndpoints = endpoints(
		acknowledgementFailure,
		new Map([["1:checkpoint-ack-result", new Error("ack result send broke")]]),
	);
	acknowledgementFailure.receive(0, { type: "ready" });
	acknowledgementFailure.receive(1, { type: "ready" });
	acknowledgementFailure.receive(1, {
		type: "checkpoint-ack-request",
		requestId: "ack-result",
		checkpointSinkId: 1,
	});
	await turn();
	acknowledgementFailure.receive(0, {
		type: "checkpoint-ack-result",
		requestId: "ack-result",
	});
	await assert.rejects(
		acknowledgementFailure.completion,
		/Could not return checkpoint acknowledgement/u,
	);
	await turn();
	assert.ok(acknowledgementEndpoints.closed[1].length > 0);

	const commitResultFailure = new WorkerGroupCoordinator(workers);
	const commitResultEndpoints = endpoints(
		commitResultFailure,
		new Map([
			["0:checkpoint-commit-result", new Error("commit result send broke")],
		]),
	);
	commitResultFailure.receive(0, { type: "ready" });
	commitResultFailure.receive(1, { type: "ready" });
	commitResultFailure.receive(0, {
		type: "checkpoint-commit-request",
		requestId: "commit-result",
		ownerWorkerIndex: 1,
	});
	await turn();
	commitResultFailure.receive(1, {
		type: "checkpoint-commit-result",
		requestId: "commit-result",
	});
	await assert.rejects(
		commitResultFailure.completion,
		/Could not return sink commit result to worker 0/u,
	);
	await turn();
	assert.ok(commitResultEndpoints.closed[0].length > 0);

	const scheduleFailure = new WorkerGroupCoordinator(workers);
	const scheduleEndpoints = endpoints(
		scheduleFailure,
		new Map([["0:schedule", new Error("schedule send broke")]]),
	);
	scheduleFailure.receive(0, { type: "ready" });
	scheduleFailure.receive(1, { type: "ready" });
	scheduleFailure.receive(0, { type: "plan", plan, checkpointIntervalMs: 100 });
	scheduleFailure.receive(1, { type: "plan", plan, checkpointIntervalMs: 100 });
	await assert.rejects(scheduleFailure.completion, /schedule send broke/u);
	await turn();
	assert.ok(scheduleEndpoints.closed[0].length > 0);
});

test("worker groups normalize string and structured cancellation reasons", async () => {
	for (const [reason, expected] of [
		["operator stopped the run", "operator stopped the run"],
		[{ code: "STOPPED" }, "Stream execution cancelled"],
	]) {
		const coordinator = new WorkerGroupCoordinator(workers);
		const { sent } = endpoints(coordinator);
		coordinator.receive(0, { type: "ready" });
		coordinator.receive(1, { type: "ready" });
		coordinator.cancel(reason);
		await turn();
		assert.deepEqual(
			sent.map((messages) => messages.at(-1)),
			[
				{ type: "cancel", reason: expected },
				{ type: "cancel", reason: expected },
			],
		);
		coordinator.close(new Error("cancel response"));
		await assert.rejects(coordinator.completion, /cancel response/u);
	}
});
