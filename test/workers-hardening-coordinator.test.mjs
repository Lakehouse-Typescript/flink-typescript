import assert from "node:assert/strict";
import test from "node:test";
import { WorkerGroupCoordinator } from "../dist/stream/worker-group-coordinator.js";

const workers = [
	{ id: "worker-0", slots: 1 },
	{ id: "worker-1", slots: 1 },
];

/**
 * Attach ready workers with recording endpoints. `log` records when each send
 * completes and when each endpoint closes; sends take `sendDelayMs`.
 */
function attach(coordinator, { failSend, sendDelayMs = 0 } = {}) {
	const log = [];
	const sent = [[], []];
	for (let index = 0; index < workers.length; index += 1) {
		coordinator.attachWorker(index, {
			async send(message) {
				sent[index].push(message);
				if (sendDelayMs > 0) {
					await new Promise((resolve) => setTimeout(resolve, sendDelayMs));
				}
				log.push(`${index}:sent:${message.type}`);
				const failure = failSend?.(index, message);
				if (failure) throw failure;
			},
			close(error) {
				log.push(`${index}:close:${error?.message ?? "ok"}`);
			},
		});
		coordinator.receive(index, { type: "ready" });
	}
	return { log, sent };
}

function turn() {
	return new Promise((resolve) => setTimeout(resolve, 0));
}

test("watermark alignment state requests are routed to worker 0 and answered", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	coordinator.completion.catch(() => {});
	const { sent } = attach(coordinator);
	const request = {
		type: "watermark-alignment-state-request",
		requestId: "state-1",
		participantId: "1:0",
	};
	coordinator.receive(1, request);
	await turn();
	assert.deepEqual(sent[0].at(-1), request);

	const reply = {
		type: "watermark-alignment-state-result",
		requestId: "state-1",
		state: { maxAllowedWatermark: 10, globalWatermark: 7 },
	};
	coordinator.receive(0, reply);
	await turn();
	assert.deepEqual(sent[1].at(-1), reply);

	// A reply for an unknown request is ignored.
	coordinator.receive(0, reply);
	await turn();
	assert.equal(sent[1].length, 1);
	coordinator.cancel();

	for (const [workerIndex, message, expected] of [
		[1, { ...reply, requestId: "state-2" }, /Worker 1 cannot send/u],
		[0, request, /invalid watermark alignment state request/u],
		[1, { ...request, participantId: "x" }, /invalid .* state request/u],
	]) {
		const invalid = new WorkerGroupCoordinator(workers);
		attach(invalid);
		invalid.receive(workerIndex, message);
		await assert.rejects(invalid.completion, expected);
	}
	const duplicate = new WorkerGroupCoordinator(workers);
	attach(duplicate);
	duplicate.receive(1, request);
	duplicate.receive(1, request);
	await assert.rejects(duplicate.completion, /invalid .* state request/u);
});

test("a state request that cannot reach worker 0 is answered with the error", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	coordinator.completion.catch(() => {});
	const { sent } = attach(coordinator, {
		failSend: (index, message) =>
			index === 0 && message.type === "watermark-alignment-state-request"
				? new Error("leader unreachable")
				: undefined,
	});
	coordinator.receive(1, {
		type: "watermark-alignment-state-request",
		requestId: "state-1",
		participantId: "1:0",
	});
	await turn();
	await turn();
	assert.equal(sent[1].at(-1).type, "watermark-alignment-state-result");
	assert.equal(sent[1].at(-1).error.message, "leader unreachable");
	coordinator.cancel();
});

test("a failing group delivers cancel to every worker before closing it", async () => {
	const coordinator = new WorkerGroupCoordinator(workers);
	const { log } = attach(coordinator, { sendDelayMs: 10 });
	coordinator.receive(1, {
		type: "failed",
		error: { name: "Error", message: "sink failed" },
	});
	await assert.rejects(coordinator.completion, /sink failed/u);
	await new Promise((resolve) => setTimeout(resolve, 50));
	for (const index of [0, 1]) {
		const cancel = log.indexOf(`${index}:sent:cancel`);
		const close = log.indexOf(`${index}:close:sink failed`);
		assert.ok(cancel >= 0 && close > cancel, log.join(", "));
	}
});

test("a cancelled group fails once its workers outlast the cancel timeout", async (t) => {
	// Fake workers do not keep the event loop alive as worker processes do,
	// and the cancel timer is unreferenced.
	const keepAlive = setInterval(() => {}, 1_000);
	t.after(() => clearInterval(keepAlive));
	assert.throws(
		() =>
			new WorkerGroupCoordinator(workers, undefined, { cancelTimeoutMs: 0 }),
		/cancel timeout must be a positive safe integer/u,
	);
	const coordinator = new WorkerGroupCoordinator(workers, undefined, {
		cancelTimeoutMs: 20,
	});
	const { log } = attach(coordinator);
	const started = Date.now();
	coordinator.cancel(new Error("stop"));
	coordinator.cancel(new Error("stop again"));
	await assert.rejects(
		coordinator.completion,
		/^Error: stop \(worker group did not stop within 20 ms of cancellation\)$/u,
	);
	assert.ok(Date.now() - started < 1_000);
	await turn();
	assert.ok(
		log.includes(
			"0:close:stop (worker group did not stop within 20 ms of cancellation)",
		),
	);
});
