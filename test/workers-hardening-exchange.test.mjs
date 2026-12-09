import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { Worker } from "node:worker_threads";
import { WorkerCheckpointClient } from "../dist/stream/worker-checkpoint.js";
import { WorkerExchangeClient } from "../dist/stream/worker-exchange.js";

function delivery(deliveryId, payload, exchangeId = "late") {
	return {
		type: "exchange-deliver",
		deliveryId,
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 1,
		exchangeId,
		targetSubtask: 0,
		payload,
	};
}

const record = (value) => ({
	kind: "element",
	element: { kind: "record", value },
});

function recordingClient(options) {
	const sent = [];
	const client = new WorkerExchangeClient(
		1,
		2,
		{
			async send(message) {
				sent.push(message);
			},
		},
		options,
	);
	return { client, sent };
}

function consumed(sent) {
	return sent
		.filter(({ type }) => type === "exchange-consumed")
		.map(({ deliveryId }) => deliveryId);
}

function tick() {
	return new Promise((resolve) => setImmediate(resolve));
}

/** Fail fast instead of hanging when a timeout does not fire. */
function within(promise, timeoutMs = 1_000) {
	let timer;
	return Promise.race([
		promise,
		new Promise((_resolve, reject) => {
			timer = setTimeout(
				() => reject(new Error(`still pending after ${timeoutMs} ms`)),
				timeoutMs,
			);
		}),
	]).finally(() => clearTimeout(timer));
}

test("late deliveries to an aborted input are dropped and acknowledged", async () => {
	const { client, sent } = recordingClient();
	const abort = new AbortController();
	const input = client.input(
		"late",
		0,
		[{ workerIndex: 0, subtaskIndex: 0 }],
		abort.signal,
	);
	const iterator = input[Symbol.asyncIterator]();
	client.handleMessage(delivery(1, record(1)));
	assert.equal((await iterator.next()).value.value, 1);
	client.handleMessage(delivery(2, record(2)));
	abort.abort(new Error("sink failed"));
	// The queued record and every later delivery, even data after the
	// producer's end marker, are acknowledged instead of crashing the worker.
	assert.doesNotThrow(() => {
		client.handleMessage(delivery(3, record(3)));
		client.handleMessage(delivery(4, { kind: "end" }));
		client.handleMessage(delivery(5, record(5)));
	});
	await tick();
	assert.deepEqual(consumed(sent), [2, 3, 4, 5]);
	await assert.rejects(iterator.next(), /sink failed/u);
	client.close();
});

test("late deliveries after the client closes or the input fails are acknowledged", async () => {
	const closed = recordingClient();
	closed.client.input("late", 0, [{ workerIndex: 0, subtaskIndex: 0 }]);
	closed.client.handleMessage(delivery(1, { kind: "end" }));
	closed.client.close(new Error("worker failed"));
	assert.doesNotThrow(() => {
		closed.client.handleMessage(delivery(2, record(2)));
		closed.client.handleMessage(delivery(3, { kind: "end" }));
	});
	await tick();
	assert.deepEqual(consumed(closed.sent), [1, 2, 3]);

	const failed = recordingClient();
	const input = failed.client.input("late", 0, [
		{ workerIndex: 0, subtaskIndex: 0 },
	]);
	failed.client.handleMessage({
		type: "exchange-input-failed",
		exchangeId: "late",
		sourceWorker: 0,
		sourceSubtask: 0,
		targetWorker: 1,
		targetSubtask: 0,
		message: "downstream failed",
	});
	assert.doesNotThrow(() =>
		failed.client.handleMessage(delivery(4, record(4))),
	);
	await tick();
	assert.deepEqual(consumed(failed.sent), [4]);
	await assert.rejects(
		input[Symbol.asyncIterator]().next(),
		/downstream failed/u,
	);
	failed.client.close();

	// Data after an end marker on a live input is still a protocol violation.
	const open = recordingClient();
	open.client.input("late", 0, [{ workerIndex: 0, subtaskIndex: 0 }]);
	open.client.handleMessage(delivery(1, { kind: "end" }));
	assert.throws(
		() => open.client.handleMessage(delivery(2, record(2))),
		/after its end marker/u,
	);
	open.client.close();
});

test("a worker reports exchange protocol violations instead of crashing", async () => {
	const jobModule = fileURLToPath(
		new URL("./worker-entry-control-job.mjs", import.meta.url),
	);
	const entryUrl = new URL("../dist/stream/worker-entry.js", import.meta.url)
		.href;
	const bootstrap = `
    const { parentPort } = require('node:worker_threads');
    process.connected = true;
    process.send = (message, callback) => { parentPort.postMessage({ kind: 'ipc', message }); callback?.(); return true; };
    process.disconnect = () => { process.connected = false; parentPort.close(); };
    parentPort.on('message', (message) => process.emit('message', message));
    import(${JSON.stringify(entryUrl)});
  `;
	const worker = new Worker(bootstrap, {
		eval: true,
		argv: [jobModule, "exchange-violation", "1", "2", "worker-1"],
	});
	const messages = [];
	const exit = new Promise((resolve, reject) => {
		worker.once("error", reject);
		worker.once("exit", resolve);
	});
	worker.on("message", (message) => {
		messages.push(message);
		if (message.kind === "ipc" && message.message.type === "plan") {
			worker.postMessage({
				type: "schedule",
				schedule: { tasks: [], workerLoads: [] },
			});
		}
		if (message.kind === "submitted") {
			worker.postMessage(delivery(1, { kind: "end" }, "violated"));
			worker.postMessage(delivery(2, record(2), "violated"));
		}
	});
	assert.equal(await exit, 1);
	const failure = messages.find(
		({ kind, message }) => kind === "ipc" && message.type === "failed",
	);
	assert.match(failure.message.error.message, /after its end marker/u);
	assert.ok(messages.some(({ kind }) => kind === "cancelled"));
});

test("worker coordinator requests fail after their timeout instead of hanging", async () => {
	for (const options of [{ requestTimeoutMs: 0 }, { deliveryTimeoutMs: 1.5 }]) {
		assert.throws(
			() => new WorkerExchangeClient(1, 2, { send: async () => {} }, options),
			/must be a positive safe integer/u,
		);
	}
	assert.throws(
		() =>
			new WorkerCheckpointClient(
				1,
				2,
				{ send: async () => {} },
				{ requestTimeoutMs: -1 },
			),
		/must be a positive safe integer/u,
	);

	const { client } = recordingClient({
		requestTimeoutMs: 20,
		deliveryTimeoutMs: 20,
	});
	await assert.rejects(
		within(client.requestSourceSplit(7, 0)),
		/Worker 1 got no reply to source-split-request 1 within 20 ms/u,
	);
	await assert.rejects(
		within(
			client.send("unacknowledged", 0, 0, 0, { kind: "record", value: 1 }),
		),
		/Worker exchange delivery 1 was not acknowledged within 20 ms/u,
	);
	client.close();

	const checkpoints = new WorkerCheckpointClient(
		1,
		2,
		{ send: async () => {} },
		{ requestTimeoutMs: 20 },
	);
	await assert.rejects(
		within(checkpoints.getAlignmentState("1:0")),
		/Worker 1 got no reply to watermark-alignment-state-request .* within 20 ms/u,
	);
	await assert.rejects(
		within(
			checkpoints.commitSink(0, 3, { checkpointId: 1n, timestamp: 0 }, "c"),
		),
		/got no reply to checkpoint-commit-request .* within 20 ms/u,
	);
	checkpoints.close();
});
