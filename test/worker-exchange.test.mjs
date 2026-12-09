import assert from "node:assert/strict";
import test from "node:test";
import {
	isWorkerExchangeMessage,
	WorkerExchangeClient,
	WorkerExchangeCoordinator,
} from "../dist/stream/worker-exchange.js";
import { WorkerFrameSizeError } from "../dist/stream/worker-network.js";

function exchangeCluster(workerCount = 2) {
	const clients = [];
	const coordinator = new WorkerExchangeCoordinator(
		workerCount,
		async (index, message) => {
			clients[index]?.handleMessage(message);
		},
	);
	for (let workerIndex = 0; workerIndex < workerCount; workerIndex += 1) {
		clients.push(
			new WorkerExchangeClient(workerIndex, workerCount, {
				send: (message) => coordinator.handleMessage(workerIndex, message),
			}),
		);
	}
	return { clients, coordinator };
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

test("worker exchange routes records, end markers, and producer failures", async () => {
	const { clients } = exchangeCluster();
	const [source, target] = clients;
	const input = target.input("edge", 0, [{ workerIndex: 0, subtaskIndex: 0 }]);
	const inputReader = input[Symbol.asyncIterator]();
	const record = { kind: "record", value: 42, timestamp: 12 };
	const send = source.send("edge", 0, 1, 0, record);
	assert.deepEqual(await inputReader.next(), { value: record, done: false });
	const end = source.end("edge", 0, 1, 0);
	assert.deepEqual(await inputReader.next(), { value: undefined, done: true });
	await Promise.all([send, end]);
	await source.waitForExchanges();
	await assert.rejects(source.send("edge", 0, 1, 0, record), /after ending/u);
	await assert.rejects(source.end("edge", 0, 1, 0), /already ended/u);

	const failedInput = target.input("failed", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	const failedSend = source.send("failed", 0, 1, 0, record);
	clients[1].handleMessage({
		type: "exchange-input-failed",
		exchangeId: "failed",
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 1,
		targetSubtask: 0,
		message: "upstream failed",
	});
	source.handleMessage({
		type: "exchange-failed",
		deliveryId: 3,
		message: "upstream failed",
	});
	const waiting = failedInput[Symbol.asyncIterator]().next();
	await assert.rejects(waiting, /upstream failed/u);
	await assert.rejects(failedSend, /upstream failed/u);
});

test("worker exchange waits for active deliveries and rejects counter overflow", async () => {
	const client = new WorkerExchangeClient(0, 2, { send: async () => {} });
	let finishExchange;
	client.trackExchange(
		new Promise((resolve) => {
			finishExchange = resolve;
		}),
	);
	let finished = false;
	const waiting = client.waitForExchanges().then(() => {
		finished = true;
	});
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(finished, false);
	finishExchange();
	await waiting;
	assert.equal(finished, true);

	client.sequence = Number.MAX_SAFE_INTEGER;
	await assert.rejects(
		client.send("overflow", 0, 1, 0, { kind: "record", value: 1 }),
		/delivery ID overflowed/u,
	);
	const reader = new WorkerExchangeClient(1, 2, { send: async () => {} });
	reader.sourceSequence = Number.MAX_SAFE_INTEGER;
	assert.throws(
		() => reader.requestSourceSplit(1, 0),
		/request ID overflowed/u,
	);
	client.close();
	reader.close();
});

test("worker exchange reports closed coordinator failures and rejects post-end deliveries", async () => {
	const coordinator = new WorkerExchangeCoordinator(2, async () => {
		throw new Error("worker is unavailable");
	});
	coordinator.close();
	await assert.doesNotReject(
		coordinator.handleMessage(0, {
			type: "exchange-publish",
			deliveryId: 1,
			sourceWorker: 0,
			sourceSubtask: 0,
			targetWorker: 1,
			exchangeId: "closed-coordinator",
			targetSubtask: 0,
			payload: { kind: "end" },
		}),
	);

	const target = new WorkerExchangeClient(1, 2, { send: async () => {} });
	const input = target.input("post-end", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	target.handleMessage({
		type: "exchange-deliver",
		deliveryId: 2,
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 1,
		exchangeId: "post-end",
		targetSubtask: 0,
		payload: { kind: "end" },
	});
	assert.deepEqual(await input[Symbol.asyncIterator]().next(), {
		value: undefined,
		done: true,
	});
	assert.throws(
		() =>
			target.handleMessage({
				type: "exchange-deliver",
				deliveryId: 3,
				sourceWorker: 0,
				sourceSubtask: 0,
				targetWorker: 1,
				exchangeId: "post-end",
				targetSubtask: 0,
				payload: { kind: "element", element: { kind: "record", value: 2 } },
			}),
		/after its end marker/u,
	);
	target.close();
});

test("worker exchange coordinator ignores malformed source relay messages", async () => {
	const forwarded = [];
	const coordinator = new WorkerExchangeCoordinator(
		2,
		async (worker, message) => {
			forwarded.push([worker, message]);
		},
	);
	const request = {
		type: "source-split-request",
		sourceWorker: 1,
		sourceId: 3,
		sourceSubtask: 0,
		requestId: 1,
		action: { kind: "split-request" },
	};
	const requestResult = {
		type: "source-split-request-result",
		sourceWorker: 0,
		targetWorker: 1,
		requestId: 1,
	};
	const delivery = {
		type: "source-split-delivery",
		sourceWorker: 0,
		sourceId: 3,
		targetWorker: 1,
		targetSubtask: 0,
		deliveryId: 1,
		action: { kind: "no-more" },
	};
	const deliveryResult = {
		type: "source-split-delivery-result",
		sourceWorker: 0,
		targetWorker: 1,
		deliveryId: 1,
	};
	const readerFinished = {
		type: "source-reader-finished",
		sourceWorker: 1,
		sourceId: 3,
		sourceSubtask: 0,
	};
	const invalid = [
		[1, { ...request, sourceWorker: 0 }],
		[1, { ...request, sourceId: 0 }],
		[1, { ...request, sourceSubtask: -1 }],
		[1, { ...request, requestId: 0 }],
		[1, { ...request, action: { kind: "invalid" } }],
		[1, { ...request, action: null }],
		[0, { ...requestResult, targetWorker: 2 }],
		[0, { ...requestResult, sourceWorker: 1 }],
		[1, requestResult],
		[0, { ...requestResult, requestId: 0 }],
		[1, { ...delivery, sourceWorker: 1 }],
		[0, { ...delivery, sourceWorker: 1 }],
		[0, { ...delivery, sourceId: 0 }],
		[0, { ...delivery, targetWorker: 2 }],
		[0, { ...delivery, targetSubtask: -1 }],
		[0, { ...delivery, deliveryId: 0 }],
		[0, { ...delivery, action: { kind: "assign" } }],
		[0, { ...delivery, action: null }],
		[0, deliveryResult],
		[1, { ...deliveryResult, sourceWorker: 1 }],
		[1, { ...deliveryResult, deliveryId: 0 }],
		[0, { ...readerFinished, sourceWorker: 1 }],
		[1, { ...readerFinished, sourceId: 0 }],
		[1, { ...readerFinished, sourceSubtask: -1 }],
	];
	for (const [worker, message] of invalid) {
		await coordinator.handleMessage(worker, message);
	}
	assert.deepEqual(forwarded, []);
	coordinator.close();
});

test("worker exchange clients ignore source relay messages for other workers", () => {
	const client = new WorkerExchangeClient(1, 2, { send: async () => {} });
	for (const message of [
		{
			type: "source-split-request",
			sourceId: 1,
			sourceSubtask: 0,
			requestId: 1,
			action: { kind: "split-request" },
		},
		{ type: "source-split-request-result", targetWorker: 0, requestId: 1 },
		{
			type: "source-split-delivery",
			targetWorker: 0,
			sourceId: 1,
			targetSubtask: 0,
			deliveryId: 1,
			action: { kind: "no-more" },
		},
		{ type: "source-split-delivery-result", sourceWorker: 0, deliveryId: 1 },
		{ type: "source-reader-finished", sourceId: 1, sourceSubtask: 0 },
		{
			type: "exchange-input-failed",
			targetWorker: 0,
			sourceWorker: 0,
			sourceSubtask: 0,
			targetSubtask: 0,
			exchangeId: "ignored",
			message: "ignored",
		},
		{
			type: "exchange-input-failed",
			targetWorker: 1,
			sourceWorker: 2,
			sourceSubtask: 0,
			targetSubtask: 0,
			exchangeId: "ignored",
			message: "ignored",
		},
		{
			type: "exchange-deliver",
			targetWorker: 0,
			sourceWorker: 0,
			sourceSubtask: 0,
			targetSubtask: 0,
			exchangeId: "ignored",
			deliveryId: 1,
			payload: { kind: "end" },
		},
		{ type: "exchange-ack", deliveryId: 99 },
		{ type: "exchange-failed", deliveryId: 99, message: "late failure" },
	]) {
		assert.doesNotThrow(() => client.handleMessage(message));
	}
	client.close();
});

test("worker exchange removes input abort listeners after normal completion", async () => {
	const {
		clients: [source, target],
	} = exchangeCluster();
	const controller = new AbortController();
	const input = target.input(
		"signal-completion",
		0,
		[{ workerIndex: 0, subtaskIndex: 0 }],
		controller.signal,
	);
	const values = (async () => {
		const result = [];
		for await (const value of input) result.push(value);
		return result;
	})();

	await source.end("signal-completion", 0, 1, 0);
	assert.deepEqual(await values, []);
	assert.equal(controller.signal.aborted, false);
	source.close();
	target.close();
});

test("worker exchange input aborts release waiting and queued deliveries", async () => {
	const { clients } = exchangeCluster();
	const [source, target] = clients;
	const controller = new AbortController();
	const input = target.input(
		"waiting-abort",
		0,
		[{ workerIndex: 0, subtaskIndex: 0 }],
		controller.signal,
	);
	const waitingRead = input[Symbol.asyncIterator]().next();
	controller.abort(new Error("consumer stopped"));
	await assert.rejects(waitingRead, /consumer stopped/u);

	const record = { kind: "record", value: 7, timestamp: 4 };
	const sending = source.send("queued-abort", 0, 1, 0, record);
	await new Promise((resolve) => setImmediate(resolve));
	const alreadyAborted = new AbortController();
	alreadyAborted.abort(new Error("queued input stopped"));
	const queuedInput = target.input(
		"queued-abort",
		0,
		[{ workerIndex: 0, subtaskIndex: 0 }],
		alreadyAborted.signal,
	);
	await assert.rejects(
		queuedInput[Symbol.asyncIterator]().next(),
		/queued input stopped/u,
	);
	await sending;

	const abortingClient = new WorkerExchangeClient(1, 2, {
		async send(message) {
			if (message.type === "exchange-consumed") {
				throw new Error("delivery acknowledgement failed");
			}
		},
	});
	const queuedAbort = new AbortController();
	const abortingInput = abortingClient.input(
		"failed-ack-abort",
		0,
		[{ workerIndex: 0, subtaskIndex: 0 }],
		queuedAbort.signal,
	);
	abortingClient.handleMessage({
		type: "exchange-deliver",
		deliveryId: 9,
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 1,
		exchangeId: "failed-ack-abort",
		targetSubtask: 0,
		payload: { kind: "element", element: record },
	});
	const abortingReader = abortingInput[Symbol.asyncIterator]();
	queuedAbort.abort(new Error("queued input stopped"));
	await assert.rejects(abortingReader.next(), /queued input stopped/u);
	await new Promise((resolve) => setTimeout(resolve, 0));
	abortingClient.close();
});

test("worker exchange APIs detect aborts during listener registration", async () => {
	const reader = new WorkerExchangeClient(1, 2, { send: async () => {} });
	const requestFailure = new Error("source request registration abort");
	await assert.rejects(
		reader.requestSourceSplit(
			11,
			0,
			abortDuringListenerRegistration(requestFailure),
		),
		(error) => error === requestFailure,
	);
	const coordinator = new WorkerExchangeClient(0, 2, { send: async () => {} });
	const assignmentFailure = new Error("source assignment registration abort");
	await assert.rejects(
		coordinator.assignSourceSplit(
			11,
			1,
			0,
			{ kind: "no-more" },
			abortDuringListenerRegistration(assignmentFailure),
		),
		(error) => error === assignmentFailure,
	);
	const target = new WorkerExchangeClient(1, 2, { send: async () => {} });
	const inputFailure = new Error("input registration abort");
	const input = target.input(
		"registration-abort",
		0,
		[{ workerIndex: 0, subtaskIndex: 0 }],
		{
			aborted: true,
			reason: inputFailure,
			addEventListener() {},
			removeEventListener() {},
		},
	);
	await assert.rejects(
		input[Symbol.asyncIterator]().next(),
		(error) => error === inputFailure,
	);
});

test("worker exchange handles closed queues and stale protocol messages", async () => {
	const forwarded = [];
	const coordinator = new WorkerExchangeCoordinator(
		2,
		async (worker, message) => {
			forwarded.push([worker, message]);
		},
	);
	await coordinator.handleMessage(1, {
		type: "exchange-consumed",
		sourceWorker: 0,
		deliveryId: 1,
	});
	await coordinator.handleMessage(1, {
		type: "exchange-consumed",
		sourceWorker: -1,
		deliveryId: 1,
	});
	await coordinator.handleMessage(1, {
		type: "exchange-consumed",
		sourceWorker: 0,
		deliveryId: 0,
	});
	assert.deepEqual(forwarded, []);

	const closed = new WorkerExchangeClient(0, 2, { send: async () => {} });
	closed.close();
	await assert.rejects(
		closed.assignSourceSplit(1, 1, 0, { kind: "no-more" }),
		/client is closed/u,
	);
	await closed.acknowledge(1, 0);

	const client = new WorkerExchangeClient(1, 2, { send: async () => {} });
	const normalInput = client.input("normal-close", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	const normalQueue = client.channels.values().next().value;
	normalQueue.close();
	assert.deepEqual(await normalInput[Symbol.asyncIterator]().next(), {
		value: undefined,
		done: true,
	});

	const failedInput = client.input("failed-close", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	const failedQueue = [...client.channels.values()].at(-1);
	failedQueue.close(new Error("queue failed"), true);
	await assert.rejects(
		failedInput[Symbol.asyncIterator]().next(),
		/queue failed/u,
	);
	client.close();

	const tracked = new WorkerExchangeClient(0, 2, { send: async () => {} });
	tracked.trackExchange(Promise.reject("string exchange failure"));
	await assert.rejects(tracked.waitForExchanges(), /string exchange failure/u);
	tracked.handleMessage({ type: "exchange-ack", deliveryId: 999 });
	tracked.handleMessage({
		type: "source-split-request-result",
		requestId: 999,
		targetWorker: 0,
	});
	assert.doesNotThrow(() => tracked.handleMessage({ type: "unknown-message" }));
	tracked.close();

	const pending = new WorkerExchangeClient(0, 2, { send: async () => {} });
	const send = pending.send("pending-close", 0, 1, 0, {
		kind: "record",
		value: "pending",
	});
	await new Promise((resolve) => setImmediate(resolve));
	pending.close(new Error("pending exchange closed"));
	await assert.rejects(send, /pending exchange closed/u);
});

test("worker source callbacks swallow handler and response failures", async () => {
	const requestMessages = [];
	const requestClient = new WorkerExchangeClient(0, 2, {
		async send(message) {
			requestMessages.push(message);
			if (message.type === "source-split-request-result") {
				throw new Error("request response failed");
			}
		},
	});
	requestClient.registerSourceEnumerator(12, () => {
		throw new Error("enumerator failed");
	});
	requestClient.handleMessage({
		type: "source-split-request",
		requestId: 4,
		sourceId: 12,
		sourceWorker: 1,
		sourceSubtask: 0,
		action: { kind: "split-request" },
	});
	await new Promise((resolve) => setTimeout(resolve, 0));
	assert.equal(requestMessages.at(-1).type, "source-split-request-result");

	const deliveryMessages = [];
	const deliveryClient = new WorkerExchangeClient(1, 2, {
		async send(message) {
			deliveryMessages.push(message);
			if (message.type === "source-split-delivery-result") {
				throw new Error("delivery response failed");
			}
		},
	});
	deliveryClient.registerSourceReader(13, 2, () => {
		throw new Error("reader failed");
	});
	deliveryClient.handleMessage({
		type: "source-split-delivery",
		deliveryId: 5,
		sourceId: 13,
		sourceWorker: 0,
		targetWorker: 1,
		targetSubtask: 2,
		action: { kind: "no-more" },
	});
	await new Promise((resolve) => setTimeout(resolve, 0));
	assert.equal(deliveryMessages.at(-1).type, "source-split-delivery-result");

	const finishedClient = new WorkerExchangeClient(0, 2, {
		send: async () => {},
	});
	finishedClient.registerSourceReaderFinished(14, () => {
		throw new Error("finished callback failed");
	});
	finishedClient.handleMessage({
		type: "source-reader-finished",
		sourceId: 14,
		sourceWorker: 1,
		sourceSubtask: 3,
	});
	await new Promise((resolve) => setTimeout(resolve, 0));
	requestClient.close();
	deliveryClient.close();
	finishedClient.close();
});

test("closing a worker exchange rejects pending source calls and detaches abort listeners", async () => {
	const client = new WorkerExchangeClient(1, 2, {
		send: async () => new Promise(() => {}),
	});
	const controller = new AbortController();
	const pending = client.requestSourceSplit(12, 3, controller.signal);
	await new Promise((resolve) => setImmediate(resolve));
	client.close(new Error("exchange client closed"));
	await assert.rejects(pending, /exchange client closed/u);
	controller.abort(new Error("late abort"));
});

test("worker exchange validates addresses, subscriptions, closure, and tracked failures", async () => {
	const { clients, coordinator } = exchangeCluster();
	const [source, target] = clients;
	assert.throws(
		() => new WorkerExchangeClient(2, 2, { send: async () => {} }),
		/outside/u,
	);
	assert.throws(
		() => new WorkerExchangeClient(0, 0, { send: async () => {} }),
		/positive/u,
	);
	assert.equal(
		isWorkerExchangeMessage({ type: "exchange-ack", deliveryId: 1 }),
		true,
	);
	assert.equal(isWorkerExchangeMessage({ type: "mystery" }), false);
	assert.equal(isWorkerExchangeMessage(null), false);

	assert.deepEqual(
		[
			...(await (async () => {
				const values = [];
				for await (const value of target.input("empty", 0, []))
					values.push(value);
				return values;
			})()),
		],
		[],
	);
	assert.throws(() => target.input("", 0), /non-empty/u);
	assert.throws(() => target.input("edge", -1), /subtask/u);
	assert.throws(
		() =>
			target.input("edge", 0, [
				{ workerIndex: 0, subtaskIndex: 0 },
				{ workerIndex: 0, subtaskIndex: 0 },
			]),
		/duplicated/u,
	);
	assert.throws(
		() => target.input("edge", 0, [{ workerIndex: 2, subtaskIndex: 0 }]),
		/outside/u,
	);
	const subscribed = target.input("single", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	assert.throws(
		() => target.input("single", 0, [{ workerIndex: 0, subtaskIndex: 0 }]),
		/already has a consumer/u,
	);
	void subscribed[Symbol.asyncIterator]().return();

	await assert.rejects(source.send("", 0, 1, 0, {}), /non-empty/u);
	await assert.rejects(source.send("edge", -1, 1, 0, {}), /subtask/u);
	await assert.rejects(source.send("edge", 0, 2, 0, {}), /outside/u);
	await assert.rejects(source.end("edge", 0, 2, 0), /outside/u);
	source.close(new Error("closed client"));
	await assert.rejects(source.send("edge", 0, 1, 0, {}), /closed/u);
	await assert.rejects(source.requestSourceSplit(1, 0), /closed/u);
	await assert.rejects(source.end("edge", 0, 1, 0), /closed/u);
	source.close();

	const local = new WorkerExchangeClient(0, 1, { send: async () => {} });
	await assert.rejects(local.requestSourceSplit(1, 0), /Only remote/u);
	assert.throws(() => coordinator.failWorker(2, "bad worker"), /outside/u);

	const tracked = new WorkerExchangeClient(0, 2, { send: async () => {} });
	tracked.trackExchange(Promise.reject(new Error("tracked failure")));
	await new Promise((resolve) => setTimeout(resolve, 0));
	await assert.rejects(tracked.waitForExchanges(), /tracked failure/u);
	await tracked.waitForExchanges();
	tracked.close();
});

test("worker source relay queues early requests and delivers splits, events, and completion", async () => {
	const { clients } = exchangeCluster();
	const [coordinator, reader] = clients;
	const earlyRequest = reader.requestSourceSplit(5, 2, undefined, "reader-two");
	await new Promise((resolve) => setImmediate(resolve));
	const enumeratorActions = [];
	coordinator.registerSourceEnumerator(5, (subtask, action) => {
		enumeratorActions.push([subtask, action]);
	});
	await earlyRequest;
	assert.deepEqual(enumeratorActions, [
		[2, { kind: "split-request", requesterWorkerId: "reader-two" }],
	]);

	await assert.rejects(
		reader.registerSourceReaderAtEnumerator(5, 0, " "),
		/non-empty/u,
	);
	await reader.registerSourceReaderAtEnumerator(5, 2, "reader-two");
	await reader.sendSourceEventToEnumerator(5, 2, { nested: { value: 1 } });
	await reader.requestSourceReaderControl(5, 2, {
		splitsToPause: ["a"],
		splitsToResume: ["b"],
	});
	assert.deepEqual(enumeratorActions.slice(1), [
		[2, { kind: "reader-registered", workerId: "reader-two" }],
		[2, { kind: "event", event: { nested: { value: 1 } } }],
		[
			2,
			{ kind: "reader-control", splitsToPause: ["a"], splitsToResume: ["b"] },
		],
	]);

	const earlyDelivery = coordinator.assignSourceSplit(9, 1, 3, {
		kind: "assign",
		split: { id: "split-1" },
	});
	await new Promise((resolve) => setImmediate(resolve));
	const readerActions = [];
	reader.registerSourceReader(9, 3, (action) => readerActions.push(action));
	await earlyDelivery;
	await coordinator.sendSourceEventToReader(9, 1, 3, { event: "wake" });
	await coordinator.assignSourceSplit(9, 1, 3, {
		kind: "pause-resume",
		splitsToPause: ["split-1"],
		splitsToResume: [],
	});
	assert.deepEqual(readerActions, [
		{ kind: "assign", split: { id: "split-1" } },
		{ kind: "event", event: { event: "wake" } },
		{ kind: "pause-resume", splitsToPause: ["split-1"], splitsToResume: [] },
	]);

	const finished = [];
	const earlyFinished = reader.reportSourceReaderFinished(9, 3);
	await new Promise((resolve) => setImmediate(resolve));
	coordinator.registerSourceReaderFinished(9, (subtask) =>
		finished.push(subtask),
	);
	await earlyFinished;
	await new Promise((resolve) => setTimeout(resolve, 0));
	assert.deepEqual(finished, [3]);

	assert.throws(
		() => coordinator.registerSourceEnumerator(5, () => {}),
		/already registered/u,
	);
	assert.throws(
		() => reader.registerSourceEnumerator(8, () => {}),
		/worker 0/u,
	);
	assert.throws(
		() => reader.registerSourceReader(9, 3, () => {}),
		/already registered/u,
	);
	assert.throws(
		() => reader.registerSourceReaderFinished(10, () => {}),
		/worker 0/u,
	);
	assert.throws(
		() => coordinator.registerSourceReaderFinished(9, () => {}),
		/already registered/u,
	);
	await assert.rejects(coordinator.requestSourceSplit(1, 0), /Only remote/u);
	await assert.rejects(
		reader.assignSourceSplit(1, 1, 0, { kind: "no-more" }),
		/worker 0/u,
	);
	await assert.rejects(
		coordinator.assignSourceSplit(1, 0, 0, { kind: "no-more" }),
		/worker 0/u,
	);
	assert.throws(
		() => coordinator.assignSourceSplit(1, 2, 0, { kind: "no-more" }),
		/Source target worker/u,
	);

	const aborted = new AbortController();
	aborted.abort(new Error("request stopped"));
	assert.throws(
		() => reader.requestSourceSplit(5, 0, aborted.signal),
		/request stopped/u,
	);
	await assert.rejects(
		reader.assignSourceSplit(5, 0, 0, { kind: "no-more" }),
		/originate on worker 0/u,
	);

	const canceled = new AbortController();
	const canceledRequest = reader.requestSourceSplit(6, 2, canceled.signal);
	canceled.abort(new Error("pending source request canceled"));
	await assert.rejects(canceledRequest, /pending source request canceled/u);
	assert.throws(() => reader.requestSourceSplit(0, 0), /Source ID/u);
	assert.throws(() => reader.requestSourceSplit(6, -1), /subtask index/u);

	const canceledAssignment = new AbortController();
	const pendingAssignment = coordinator.assignSourceSplit(
		6,
		1,
		4,
		{ kind: "no-more" },
		canceledAssignment.signal,
	);
	canceledAssignment.abort(new Error("pending source assignment canceled"));
	await assert.rejects(
		pendingAssignment,
		/pending source assignment canceled/u,
	);

	const sendFailure = new Error("source relay transport failed");
	const failedReader = new WorkerExchangeClient(1, 2, {
		send: async () => {
			throw sendFailure;
		},
	});
	await assert.rejects(
		failedReader.requestSourceSplit(7, 0),
		(error) => error === sendFailure,
	);
	const failedCoordinator = new WorkerExchangeClient(0, 2, {
		send: async () => {
			throw sendFailure;
		},
	});
	await assert.rejects(
		failedCoordinator.assignSourceSplit(7, 1, 0, { kind: "no-more" }),
		(error) => error === sendFailure,
	);

	coordinator.close();
	reader.close();
});

test("worker exchange coordinator rejects malformed and duplicate deliveries and fails pending peers", async () => {
	const sent = [];
	const coordinator = new WorkerExchangeCoordinator(
		2,
		async (workerIndex, message) => {
			sent.push([workerIndex, message]);
		},
	);
	const publish = (deliveryId, targetWorker = 1) => ({
		type: "exchange-publish",
		deliveryId,
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker,
		exchangeId: "e",
		targetSubtask: 0,
		payload: { kind: "element", element: { kind: "record", value: 1 } },
	});
	await coordinator.handleMessage(0, publish(1));
	assert.equal(sent.at(-1)[1].type, "exchange-deliver");
	await coordinator.handleMessage(0, publish(1));
	assert.match(sent.at(-1)[1].message, /Duplicate/u);
	await coordinator.handleMessage(1, {
		type: "exchange-consumed",
		sourceWorker: 0,
		deliveryId: 1,
	});
	assert.equal(sent.at(-1)[1].type, "exchange-ack");

	await coordinator.handleMessage(0, publish(2));
	coordinator.failWorker(1, "target down");
	await new Promise((resolve) => setTimeout(resolve, 0));
	assert.equal(sent.at(-1)[1].type, "exchange-failed");
	await coordinator.handleMessage(0, publish(3));
	coordinator.failWorker(0, "source down");
	await new Promise((resolve) => setTimeout(resolve, 0));
	assert.equal(sent.at(-1)[1].type, "exchange-input-failed");

	await coordinator.handleMessage(1, publish(4));
	assert.match(sent.at(-1)[1].message, /does not match its sender/u);
	await coordinator.handleMessage(0, publish(5, 4));
	assert.match(sent.at(-1)[1].message, /outside/u);
	const sentBeforeInvalidDelivery = sent.length;
	await coordinator.handleMessage(0, { ...publish(6), deliveryId: 0 });
	assert.equal(sent.length, sentBeforeInvalidDelivery);

	await coordinator.handleMessage(1, {
		type: "source-split-request",
		requestId: 1,
		sourceId: 8,
		sourceWorker: 1,
		sourceSubtask: 2,
		action: { kind: "split-request" },
	});
	assert.equal(sent.at(-1)[0], 0);
	await coordinator.handleMessage(0, {
		type: "source-split-request-result",
		requestId: 1,
		sourceWorker: 0,
		targetWorker: 1,
	});
	assert.equal(sent.at(-1)[0], 1);
	await coordinator.handleMessage(0, {
		type: "source-split-delivery",
		deliveryId: 2,
		sourceId: 8,
		sourceWorker: 0,
		targetWorker: 1,
		targetSubtask: 2,
		action: { kind: "no-more" },
	});
	assert.equal(sent.at(-1)[0], 1);
	await coordinator.handleMessage(1, {
		type: "source-split-delivery-result",
		deliveryId: 2,
		sourceWorker: 0,
		targetWorker: 1,
	});
	assert.equal(sent.at(-1)[0], 0);
	await coordinator.handleMessage(1, {
		type: "source-reader-finished",
		sourceId: 8,
		sourceWorker: 1,
		sourceSubtask: 2,
	});
	assert.equal(sent.at(-1)[0], 0);

	await coordinator.handleMessage(0, publish(7));
	coordinator.close(new Error("closing"));
	await new Promise((resolve) => setTimeout(resolve, 0));
	const closeNotifications = sent
		.slice(-2)
		.map(([, message]) => message.type)
		.sort();
	assert.deepEqual(closeNotifications, [
		"exchange-failed",
		"exchange-input-failed",
	]);
	coordinator.close();
	await coordinator.handleMessage(0, publish(8));
	assert.equal(sent.at(-1)[1].type, "exchange-failed");
	assert.throws(() => coordinator.failWorker(2, "bad"), /outside/u);
});

test("worker exchange coordinator contains transport failures during delivery and ack", async () => {
	const sent = [];
	let failTargetDelivery = true;
	let failSourceAck = false;
	let failSourceNotification = false;
	const coordinator = new WorkerExchangeCoordinator(
		2,
		async (workerIndex, message) => {
			if (
				workerIndex === 1 &&
				message.type === "exchange-deliver" &&
				failTargetDelivery
			) {
				throw new Error("target transport failed");
			}
			if (
				workerIndex === 0 &&
				message.type === "exchange-ack" &&
				failSourceAck
			) {
				throw new Error("ack transport failed");
			}
			if (
				workerIndex === 0 &&
				message.type === "exchange-failed" &&
				failSourceNotification
			) {
				throw new Error("notification transport failed");
			}
			sent.push([workerIndex, message]);
		},
	);
	const publish = (deliveryId) => ({
		type: "exchange-publish",
		deliveryId,
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 1,
		exchangeId: "failure-path",
		targetSubtask: 0,
		payload: { kind: "element", element: { value: deliveryId } },
	});

	await coordinator.handleMessage(0, publish(1));
	assert.equal(sent.at(-1)[1].type, "exchange-failed");

	failTargetDelivery = false;
	failSourceAck = true;
	await coordinator.handleMessage(0, publish(2));
	await coordinator.handleMessage(1, {
		type: "exchange-consumed",
		sourceWorker: 0,
		deliveryId: 2,
	});

	failSourceNotification = true;
	await coordinator.handleMessage(0, publish(3));
	coordinator.failWorker(1, "worker exited");
	await new Promise((resolve) => setImmediate(resolve));
	coordinator.close();
});

test("worker exchange remembers source failures that arrive before subscription", async () => {
	const target = new WorkerExchangeClient(1, 2, { send: async () => {} });
	await target.handleMessage({
		type: "exchange-input-failed",
		targetWorker: 1,
		sourceWorker: 0,
		sourceSubtask: 0,
		exchangeId: "failed-before-subscription",
		targetSubtask: 0,
		message: "source ended unexpectedly",
	});
	const input = target.input("failed-before-subscription", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	await assert.rejects(
		input[Symbol.asyncIterator]().next(),
		/source ended unexpectedly/u,
	);
	target.close();

	const source = new WorkerExchangeClient(0, 2, {
		send: async () => {
			throw new Error("publish transport failed");
		},
	});
	await assert.rejects(
		source.send("publish-failure", 0, 1, 0, {
			kind: "element",
			element: { kind: "record", value: 1 },
		}),
		/publish transport failed/u,
	);
	source.close();
});

test("an exchange failure reaches its target with the producer's error details", async () => {
	const { clients } = exchangeCluster();
	const input = clients[1].input("detailed", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	const failure = new RangeError("upstream rejected", {
		cause: new Error("inner"),
	});
	failure.code = "E_UPSTREAM";
	const failed = clients[0].fail("detailed", 0, 1, 0, failure);
	await assert.rejects(input[Symbol.asyncIterator]().next(), (error) => {
		assert.equal(error.name, "RangeError");
		assert.equal(error.message, "upstream rejected");
		assert.equal(error.code, "E_UPSTREAM");
		assert.equal(error.cause.message, "inner");
		assert.equal(error.stack, failure.stack);
		return true;
	});
	await failed;
	await assert.rejects(
		clients[0].fail("detailed", 0, 1, 0, failure),
		/already ended/u,
	);

	// A producer on an older version sends only the message.
	const target = new WorkerExchangeClient(1, 2, { send: async () => {} });
	const legacyInput = target.input("legacy", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	target.handleMessage({
		type: "exchange-deliver",
		deliveryId: 1,
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 1,
		exchangeId: "legacy",
		targetSubtask: 0,
		payload: { kind: "failure", message: "older producer failed" },
	});
	await assert.rejects(legacyInput[Symbol.asyncIterator]().next(), (error) => {
		assert.equal(error.name, "Error");
		assert.equal(error.message, "older producer failed");
		return true;
	});
	target.close();
});

test("an exchange failure that does not fit a frame is sent with less detail", async () => {
	const clients = [];
	const coordinator = new WorkerExchangeCoordinator(2, async (index, message) =>
		clients[index]?.handleMessage(message),
	);
	const attempts = [];
	clients.push(
		new WorkerExchangeClient(0, 2, {
			send(message) {
				const error = message.payload?.error;
				if (error) {
					attempts.push(Object.keys(error).sort().join(","));
					// Only the name and message fit.
					if (error.stack !== undefined || error.cause !== undefined) {
						return Promise.reject(new WorkerFrameSizeError(2_000, 1_000));
					}
				}
				return coordinator.handleMessage(0, message);
			},
		}),
		new WorkerExchangeClient(1, 2, {
			send: (message) => coordinator.handleMessage(1, message),
		}),
	);
	const input = clients[1].input("large", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	const failure = new TypeError("large failure", { cause: new Error("inner") });
	failure.code = "E_LARGE";
	const failed = clients[0].fail("large", 0, 1, 0, failure);
	await assert.rejects(input[Symbol.asyncIterator]().next(), (error) => {
		assert.equal(error.name, "TypeError");
		assert.equal(error.message, "large failure");
		assert.equal(error.cause, undefined);
		assert.equal(error.code, undefined);
		return true;
	});
	await failed;
	assert.deepEqual(attempts, [
		"cause,message,name,properties,stack",
		"message,name,stack",
		"message,name",
	]);

	// The last attempt's frame error, and any other send error, rejects.
	const tooLarge = new WorkerExchangeClient(0, 2, {
		send: () => Promise.reject(new WorkerFrameSizeError(2_000, 1_000)),
	});
	await assert.rejects(
		tooLarge.fail("large", 0, 1, 0, "plain failure"),
		WorkerFrameSizeError,
	);
	const broken = new WorkerExchangeClient(0, 2, {
		send: () => Promise.reject(new Error("transport down")),
	});
	await assert.rejects(
		broken.fail("large", 0, 1, 0, failure),
		/transport down/u,
	);
	for (const client of [...clients, tooLarge, broken]) client.close();
});

test("worker source relay reports handler failures and unregisters exact handlers", async () => {
	const {
		clients: [coordinator, reader],
	} = exchangeCluster();
	const unregisterRequest = coordinator.registerSourceEnumerator(31, () => {
		throw new Error("enumerator handler failed");
	});
	await assert.rejects(
		reader.requestSourceSplit(31, 2),
		/enumerator handler failed/u,
	);
	unregisterRequest();

	const unregisterDelivery = reader.registerSourceReader(31, 2, () => {
		throw new Error("reader handler failed");
	});
	await assert.rejects(
		coordinator.assignSourceSplit(31, 1, 2, { kind: "no-more" }),
		/reader handler failed/u,
	);
	unregisterDelivery();

	const staleEnumeratorUnregister = coordinator.registerSourceEnumerator(
		32,
		() => {},
	);
	staleEnumeratorUnregister();
	const currentEnumeratorUnregister = coordinator.registerSourceEnumerator(
		32,
		() => {},
	);
	staleEnumeratorUnregister();
	currentEnumeratorUnregister();

	const staleReaderUnregister = reader.registerSourceReader(32, 0, () => {});
	staleReaderUnregister();
	const currentReaderUnregister = reader.registerSourceReader(32, 0, () => {});
	staleReaderUnregister();
	currentReaderUnregister();

	const staleFinishedUnregister = coordinator.registerSourceReaderFinished(
		32,
		() => {},
	);
	staleFinishedUnregister();
	const currentFinishedUnregister = coordinator.registerSourceReaderFinished(
		32,
		() => {},
	);
	staleFinishedUnregister();
	currentFinishedUnregister();

	const singleWorker = new WorkerExchangeClient(0, 1, { send: async () => {} });
	await assert.rejects(
		singleWorker.reportSourceReaderFinished(32, 0),
		/worker group/u,
	);
	coordinator.close();
	reader.close();
	singleWorker.close();
});
