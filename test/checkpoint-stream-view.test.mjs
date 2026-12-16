import assert from "node:assert/strict";
import test from "node:test";
import { checkpointStreamView } from "../dist/stream/checkpoint-stream-view.js";
import { WorkerCheckpointClient } from "../dist/stream/worker-checkpoint.js";
import { WorkerGroupCoordinator } from "../dist/stream/worker-group-coordinator.js";

function keyed(value) {
	return {
		version: 1,
		descriptorKinds: new Map([["value", "value"]]),
		entries: new Map([
			["number:1", { key: 1, values: new Map([["value", value]]) }],
		]),
	};
}

test("restored keyed state is sent to each follower in parts", async () => {
	const workers = [0, 1, 2].map((index) => ({ id: String(index), slots: 1 }));
	const group = new WorkerGroupCoordinator(workers);
	void group.completion.catch(() => {});
	const sent = [];
	const clients = workers.map(
		(_, index) =>
			new WorkerCheckpointClient(index, workers.length, {
				async send(message) {
					sent.push({ index, message });
					group.receive(index, message);
				},
			}),
	);
	for (let index = 0; index < clients.length; index++) {
		group.attachWorker(index, {
			async send(message) {
				await clients[index].handleMessage(message);
			},
			close() {},
		});
		group.receive(index, { type: "ready" });
	}
	const value = new Uint8Array(1_100_000).fill(7);
	const snapshot = {
		jobName: "job",
		graphSignature: "graph",
		checkpointId: 4n,
		states: new Map([
			["operator:1:0", { state: keyed(value), timers: [] }],
			["source:1", 3],
		]),
		pendingSinkCommits: new Map(),
	};
	try {
		const restored = Promise.all(
			clients.slice(1).map((client) => client.waitForSnapshot()),
		);
		await clients[0].publishSnapshot(snapshot);
		for (const result of await restored) assert.deepEqual(result, snapshot);
		const messages = sent.filter(
			({ message }) => message.type === "checkpoint-snapshot",
		);
		assert.deepEqual(
			messages.map(({ message }) => message.targetWorkerIndex),
			[1, 2],
		);
		for (const { message } of messages) {
			assert.equal(message.snapshot.states.get("operator:1:0"), undefined);
			assert.equal(message.streamedStates.size, 1);
		}
		assert.equal(
			sent.filter(
				({ message }) => message.type === "checkpoint-stream-part-request",
			).length,
			2,
		);
	} finally {
		for (const client of clients) client.close();
		group.close();
	}
});

test("stream views preserve wrappers and decline shared collections", () => {
	const state = keyed(42);
	assert.equal(checkpointStreamView({ state, globalState: state }), undefined);
	assert.equal(
		checkpointStreamView({ state: { entries: new Map() } }),
		undefined,
	);
	const view = checkpointStreamView({
		globalState: state,
		windowState: keyed(43),
	});
	assert.equal(view.sections.length, 2);
	assert.equal(view.template.globalState.entries.size, 0);
	assert.equal(state.entries.size, 1);
});
