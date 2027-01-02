import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { EventEmitter } from "node:events";
import { syncBuiltinESMExports } from "node:module";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { serialize } from "node:v8";
import {
	RunningWorkerGroup,
	RunningWorkerJob,
	submitJobModule,
	submitWorkerGroup,
} from "../dist/stream/worker-process.js";

const jobResult = {
	jobName: "job",
	executionId: "child-run",
	durationMs: 1,
	sinks: [],
	metrics: [],
};
const workers = [
	{ id: "local-0", slots: 1 },
	{ id: "local-1", slots: 1 },
];
const plan = {
	nodes: [{ id: 1, name: "source", parallelism: 1, inputs: [] }],
	sinks: [],
};

class FakeChild extends EventEmitter {
	connected = true;
	sent = [];
	disconnected = 0;
	sendError;
	killed = 0;

	send(message, callback) {
		this.sent.push(message);
		callback?.(this.sendError);
	}

	disconnect() {
		this.connected = false;
		this.disconnected += 1;
	}

	kill() {
		this.killed += 1;
	}
}

test("running worker jobs queue controls, relay exchanges, and settle savepoints", async () => {
	const child = new FakeChild();
	const job = new RunningWorkerJob(child);
	await assert.rejects(job.triggerSavepoint(" "), /must not be empty/u);
	const queuedSavepoint = job.triggerSavepoint("/queued");
	assert.equal(child.sent.length, 0);
	child.emit("message", { type: "ready" });
	assert.deepEqual(
		child.sent.map(({ type }) => type),
		["savepoint"],
	);
	child.emit("message", {
		type: "savepoint-completed",
		requestId: "1",
		path: "/saved",
	});
	assert.equal(await queuedSavepoint, "/saved");

	const sentExchange = child.sent.length;
	child.emit("message", {
		type: "exchange-publish",
		deliveryId: 1,
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 0,
		exchangeId: "edge",
		targetSubtask: 0,
		payload: { kind: "element", element: { kind: "record", value: 1 } },
	});
	await new Promise((resolve) => setTimeout(resolve, 0));
	assert.equal(child.sent[sentExchange].type, "exchange-deliver");
	child.emit("message", {
		type: "exchange-consumed",
		deliveryId: 1,
		sourceWorker: 0,
	});
	await new Promise((resolve) => setTimeout(resolve, 0));
	assert.equal(child.sent.at(-1).type, "exchange-ack");
	job.cancel("stop requested");
	assert.equal(child.sent.at(-1).type, "cancel");

	const failed = job.triggerSavepoint("/failed");
	child.emit("message", {
		type: "savepoint-failed",
		requestId: "2",
		error: { name: "TypeError", message: "no savepoint" },
	});
	await assert.rejects(
		failed,
		(error) =>
			error.name === "TypeError" && /no savepoint/u.test(error.message),
	);
	const completion = job.completion;
	child.emit("message", { type: "completed", payload: serialize(jobResult) });
	assert.deepEqual(await completion, jobResult);
	assert.equal(child.disconnected, 1);
	await assert.rejects(job.triggerSavepoint("/late"), /already completed/u);
	job.cancel("late cancellation");

	const queuedCancelChild = new FakeChild();
	const queuedCancelJob = new RunningWorkerJob(queuedCancelChild);
	queuedCancelJob.cancel("queued cancellation");
	queuedCancelChild.emit("message", { type: "ready" });
	assert.deepEqual(queuedCancelChild.sent, [
		{ type: "cancel", reason: "queued cancellation" },
	]);
	queuedCancelChild.emit("exit", 0, null);
	queuedCancelChild.emit("close", 0, null);
	await assert.rejects(queuedCancelJob.completion, /exited before completing/u);

	const disconnectedChild = new FakeChild();
	const disconnectedJob = new RunningWorkerJob(disconnectedChild);
	disconnectedChild.emit("message", { type: "ready" });
	disconnectedChild.connected = false;
	await assert.rejects(
		disconnectedJob.triggerSavepoint("/offline"),
		/disconnected/u,
	);
	disconnectedChild.emit("exit", 17, null);
	disconnectedChild.emit("close", 17, null);
	await assert.rejects(disconnectedJob.completion, /code 17/u);

	const sendFailureChild = new FakeChild();
	const sendFailureJob = new RunningWorkerJob(sendFailureChild);
	const pendingSavepoint = sendFailureJob.triggerSavepoint("/error");
	sendFailureChild.emit("message", { type: "ready" });
	sendFailureChild.sendError = new Error("send error");
	const callbackFailure = sendFailureJob.triggerSavepoint("/callback-error");
	await assert.rejects(callbackFailure, /send error/u);
	sendFailureChild.emit("message", {});
	await assert.rejects(sendFailureJob.completion, /invalid message/u);
	await assert.rejects(pendingSavepoint, /invalid message/u);
});

test("running worker jobs fail when source exchange relay fails", async () => {
	const child = new FakeChild();
	child.sendError = new Error("exchange relay failed");
	const job = new RunningWorkerJob(child);
	child.emit("message", {
		type: "source-split-request",
		requestId: 1,
		sourceId: 3,
		sourceWorker: 0,
		sourceSubtask: 0,
		action: { kind: "split-request" },
	});
	await assert.rejects(job.completion, /exchange relay failed/u);
});

test("running worker groups schedule children and surface child lifecycle errors", async () => {
	assert.throws(() => new RunningWorkerGroup([], workers), /at least one/u);
	const children = [new FakeChild(), new FakeChild()];
	const group = new RunningWorkerGroup(children, workers);
	await assert.rejects(group.triggerSavepoint(" "), /must not be empty/u);
	const savepoint = group.triggerSavepoint("/group");
	children[0].emit("message", { type: "ready" });
	children[1].emit("message", { type: "ready" });
	assert.equal(children[0].sent[0].type, "savepoint");
	children[0].emit("message", {
		type: "savepoint-completed",
		requestId: "group-1",
		path: "/group-saved",
	});
	assert.equal(await savepoint, "/group-saved");
	children[0].emit("message", { type: "plan", plan });
	children[1].emit("message", { type: "plan", plan });
	assert.ok(
		children.every((child) =>
			child.sent.some(({ type }) => type === "schedule"),
		),
	);
	group.cancel("group stop");
	assert.ok(
		children.every((child) => child.sent.some(({ type }) => type === "cancel")),
	);
	children[0].emit("message", {
		type: "completed",
		payload: serialize(jobResult),
	});
	children[1].emit("message", {
		type: "completed",
		payload: serialize(jobResult),
	});
	const completed = await group.completion;
	assert.deepEqual(
		completed.workers.map(({ workerId }) => workerId),
		["local-0", "local-1"],
	);
	assert.ok(children.every((child) => child.disconnected === 1));

	const failedChildren = [new FakeChild(), new FakeChild()];
	const failedGroup = new RunningWorkerGroup(failedChildren, workers);
	failedChildren[1].emit("error", new Error("child crashed"));
	await assert.rejects(failedGroup.completion, /child crashed/u);

	const exitedChildren = [new FakeChild(), new FakeChild()];
	const exitedGroup = new RunningWorkerGroup(exitedChildren, workers);
	exitedChildren[0].emit("exit", 3, "SIGTERM");
	exitedChildren[0].emit("close", 3, "SIGTERM");
	await assert.rejects(exitedGroup.completion, /exited before completing/u);

	const noSignalChildren = [new FakeChild(), new FakeChild()];
	const noSignalGroup = new RunningWorkerGroup(noSignalChildren, workers);
	noSignalChildren[0].emit("exit", 3, null);
	noSignalChildren[0].emit("close", 3, null);
	await assert.rejects(noSignalGroup.completion, /signal none/u);
});

test("worker submission validates options and runs local modules and groups", async () => {
	const modulePath = new URL("./worker-entry-control-job.mjs", import.meta.url);
	const aborted = new AbortController();
	aborted.abort(new Error("already cancelled"));
	assert.throws(
		() => submitJobModule(modulePath, "job", { signal: aborted.signal }),
		/already cancelled/u,
	);
	assert.throws(
		() =>
			submitWorkerGroup(modulePath, workers, "job", { signal: aborted.signal }),
		/already cancelled/u,
	);
	assert.throws(() => submitJobModule(modulePath, " "), /Job name/u);
	assert.throws(() => submitJobModule(" ", "job"), /module path/u);
	assert.throws(
		() => submitWorkerGroup(modulePath, [], "job"),
		/At least one worker/u,
	);
	assert.throws(
		() =>
			submitWorkerGroup(modulePath, [
				{ id: "same", slots: 1 },
				{ id: "same", slots: 1 },
			]),
		/duplicated/u,
	);
	assert.throws(
		() => submitWorkerGroup(modulePath, [{ id: "bad", slots: 0 }]),
		/positive safe integer/u,
	);
	assert.throws(
		() => submitWorkerGroup(modulePath, [{ id: " ", slots: 1 }]),
		/non-empty strings/u,
	);
	assert.throws(() => submitWorkerGroup(modulePath, workers, " "), /Job name/u);
	assert.throws(() => submitWorkerGroup(" ", workers, "job"), /module path/u);

	const running = submitJobModule(modulePath, "local-module-job");
	const result = await running.completion;
	assert.equal(result.jobName, "local-module-job");
	assert.equal(result.executionId, "controlled-entry");

	const runningGroup = submitWorkerGroup(
		modulePath,
		workers,
		"local-group-job",
	);
	const groupResult = await runningGroup.completion;
	assert.deepEqual(
		groupResult.workers.map(({ workerId }) => workerId),
		["local-0", "local-1"],
	);
	assert.ok(
		groupResult.workers.every(
			({ result: workerResult }) => workerResult.jobName === "local-group-job",
		),
	);

	const fileUrlJob = submitJobModule(modulePath.href, "local-file-url-job");
	assert.equal((await fileUrlJob.completion).jobName, "local-file-url-job");
	const fileUrlGroup = submitWorkerGroup(
		modulePath.href,
		workers,
		"local-file-url-group",
	);
	assert.equal((await fileUrlGroup.completion).workers.length, 2);

	const moduleFile = fileURLToPath(modulePath);
	const plainPathJob = submitJobModule(moduleFile, "plain-path-job");
	assert.equal((await plainPathJob.completion).jobName, "plain-path-job");
	const plainPathGroup = submitWorkerGroup(
		moduleFile,
		workers,
		"plain-path-group",
	);
	assert.equal((await plainPathGroup.completion).workers.length, 2);

	const originalFork = childProcess.fork;
	const startedChildren = [];
	childProcess.fork = () => {
		if (startedChildren.length > 0)
			throw new Error("second worker fork failed");
		const child = new FakeChild();
		startedChildren.push(child);
		return child;
	};
	syncBuiltinESMExports();
	try {
		assert.throws(
			() => submitWorkerGroup(modulePath, workers, "partial-start"),
			/second worker fork failed/u,
		);
		assert.equal(startedChildren[0].disconnected, 1);
		assert.equal(startedChildren[0].killed, 1);
	} finally {
		childProcess.fork = originalFork;
		syncBuiltinESMExports();
	}
});

test("worker jobs propagate child errors and abort pending controls", async () => {
	const child = new FakeChild();
	const abort = new AbortController();
	const job = new RunningWorkerJob(child, abort.signal);
	const pendingSavepoint = job.triggerSavepoint("/pending");
	child.emit("message", { type: "ready" });
	abort.abort(new Error("job cancellation requested"));
	assert.equal(child.sent.at(-1).reason, "job cancellation requested");
	child.emit("message", {
		type: "failed",
		error: {
			name: "RangeError",
			message: "child job failed",
			stack: "worker stack",
		},
	});
	await assert.rejects(
		pendingSavepoint,
		(error) =>
			error.name === "RangeError" && /child job failed/u.test(error.message),
	);
	await assert.rejects(
		job.completion,
		(error) => error.name === "RangeError" && error.stack === "worker stack",
	);
	child.emit("error", new Error("late child error"));
	assert.equal(child.disconnected, 1);

	const malformedChild = new FakeChild();
	const malformedJob = new RunningWorkerJob(malformedChild);
	malformedChild.emit("message", {
		type: "completed",
		payload: Buffer.from("invalid"),
	});
	await assert.rejects(malformedJob.completion, /deserialize/u);

	const disconnectedChild = new FakeChild();
	const disconnectedJob = new RunningWorkerJob(disconnectedChild);
	disconnectedChild.emit("message", { type: "ready" });
	disconnectedChild.connected = false;
	disconnectedJob.cancel({ code: "STOP" });
	disconnectedChild.emit("exit", 0, null);
	disconnectedChild.emit("close", 0, null);
	await assert.rejects(disconnectedJob.completion, /exited before completing/u);
});

test("worker jobs queue pre-aborted cancellation and reject pending savepoints on completion", async () => {
	const abort = new AbortController();
	abort.abort(new Error("pre-aborted job"));
	const child = new FakeChild();
	const job = new RunningWorkerJob(child, abort.signal);
	child.emit("message", { type: "ready" });
	assert.deepEqual(child.sent, [{ type: "cancel", reason: "pre-aborted job" }]);

	const pendingSavepoint = job.triggerSavepoint("/pending");
	child.emit("message", { type: "completed", payload: serialize(jobResult) });
	assert.deepEqual(await job.completion, jobResult);
	await assert.rejects(pendingSavepoint, /The worker job completed/u);
	job.cancel("late cancellation");
	assert.equal(child.sent.length, 2);
});

function checkpointDuringShutdown(options) {
	const leader = new FakeChild();
	const peer = new FakeChild();
	const group = new RunningWorkerGroup(
		[leader, peer],
		workers,
		undefined,
		options,
	);
	const failure = group.completion.catch((error) => error);
	leader.emit("message", { type: "ready" });
	peer.emit("message", { type: "ready" });
	const pipe = Object.assign(new Error("write EPIPE"), { code: "EPIPE" });
	peer.sendError = pipe;
	leader.emit("message", { type: "checkpoint-trigger", checkpointId: 1n });
	assert.equal(peer.sent[0].type, "checkpoint-trigger");
	return { leader, peer, group, failure, pipe };
}

test("a worker failure in flight wins over a broken checkpoint pipe", async () => {
	const { peer, failure } = checkpointDuringShutdown();
	// Deliver the send rejection before the worker's final IPC message.
	await new Promise((resolve) => setImmediate(resolve));
	peer.emit("exit", 1, null);
	peer.emit("message", {
		type: "failed",
		error: {
			name: "Error",
			message: "writer failed after a commit",
			properties: { code: "WRITER_FAILED" },
		},
	});
	peer.emit("close", 1, null);
	const error = await failure;
	assert.equal(error.message, "writer failed after a commit");
	assert.equal(error.code, "WRITER_FAILED");
});

test("a broken checkpoint pipe is reported if the worker closes silently", async () => {
	const { peer, failure, pipe } = checkpointDuringShutdown();
	peer.emit("exit", 1, null);
	peer.emit("close", 1, null);
	assert.equal(await failure, pipe);
});

test("repeated pipe errors preserve the first error and its deadline", async (t) => {
	t.mock.timers.enable({ apis: ["setTimeout"] });
	const { peer, failure, pipe } = checkpointDuringShutdown({
		cancelTimeoutMs: 50,
	});
	t.mock.timers.tick(40);
	peer.emit(
		"error",
		Object.assign(new Error("closed"), {
			code: "ERR_IPC_CHANNEL_CLOSED",
		}),
	);
	t.mock.timers.tick(10);
	assert.equal(await failure, pipe);
});

test("a completed worker keeps its result after a broken checkpoint pipe", async () => {
	const { leader, peer, group } = checkpointDuringShutdown();
	await new Promise((resolve) => setImmediate(resolve));
	peer.emit("message", { type: "completed", payload: serialize(jobResult) });
	peer.emit("close", 0, null);
	leader.emit("message", { type: "completed", payload: serialize(jobResult) });
	assert.equal((await group.completion).workers.length, 2);
});

test("worker groups ignore exits after completion and fail sends to disconnected peers", async () => {
	const children = [new FakeChild(), new FakeChild()];
	const group = new RunningWorkerGroup(children, workers);
	children[0].emit("message", {
		type: "completed",
		payload: serialize(jobResult),
	});
	children[0].emit("exit", 0, null);
	children[0].emit("close", 0, null);
	children[1].emit("message", {
		type: "completed",
		payload: serialize(jobResult),
	});
	assert.deepEqual(
		(await group.completion).workers.map(({ workerIndex }) => workerIndex),
		[0, 1],
	);

	const disconnectedChildren = [new FakeChild(), new FakeChild()];
	disconnectedChildren[1].connected = false;
	const disconnectedGroup = new RunningWorkerGroup(
		disconnectedChildren,
		workers,
	);
	disconnectedChildren[0].emit("message", { type: "ready" });
	disconnectedChildren[1].emit("message", { type: "ready" });
	disconnectedChildren[0].emit("message", { type: "plan", plan });
	disconnectedChildren[1].emit("message", { type: "plan", plan });
	await assert.rejects(disconnectedGroup.completion, /disconnected/u);
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(disconnectedChildren[0].disconnected, 1);
	assert.equal(disconnectedChildren[1].disconnected, 0);
});
