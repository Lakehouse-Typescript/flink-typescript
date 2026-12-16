import assert from "node:assert/strict";
import { access } from "node:fs/promises";
import test from "node:test";
import { WorkerGroupCoordinator } from "../dist/stream/worker-group-coordinator.js";
import { WorkerRecoveryStore } from "../dist/stream/worker-recovery-store.js";

function snapshot(checkpointId, value) {
	return {
		jobName: "job",
		graphSignature: "graph",
		checkpointId,
		states: new Map([["operator:1", { value }]]),
		pendingSinkCommits: new Map(),
	};
}

test("recovery copies are atomic, ordered and removed on close", async () => {
	const store = new WorkerRecoveryStore();
	assert.equal(await store.load(), undefined);
	const first = snapshot(1n, "prepared");
	first.pendingSinkCommits.set(0, "commit");
	const saving = store.save(first);
	first.states.get("operator:1").value = "changed";
	assert.equal(store.hasSnapshotOrPendingSave, true);
	await saving;
	assert.deepEqual(await store.load(), {
		...snapshot(1n, "prepared"),
		pendingSinkCommits: new Map([[0, "commit"]]),
	});
	const directory = store.directory;
	await store.save(snapshot(1n, "completed"));
	const regression = snapshot(1n, "prepared");
	regression.pendingSinkCommits.set(0, "commit");
	await assert.rejects(
		store.save(regression),
		/prepared snapshot after completion/u,
	);
	await assert.rejects(
		store.save(snapshot(0n, "old")),
		/older recovery snapshot/u,
	);
	assert.deepEqual(await store.load(), snapshot(1n, "completed"));
	const next = store.save(snapshot(2n, "next"));
	const closing = store.close();
	await next;
	await closing;
	await store.close();
	await assert.rejects(access(directory));
	await assert.rejects(store.save(snapshot(3n, "late")), /store is closed/u);
});

test("a new coordinator restores the latest spooled snapshot across attempts", async () => {
	const store = new WorkerRecoveryStore();
	const workers = [
		{ id: "a", slots: 1 },
		{ id: "b", slots: 1 },
	];
	const plan = {
		nodes: [{ id: 1, name: "source", parallelism: 2, inputs: [] }],
		sinks: [],
	};
	const first = new WorkerGroupCoordinator(workers, undefined, {
		recoveryStore: store,
	});
	void first.completion.catch(() => {});
	let stored;
	const storedReply = new Promise((resolve) => {
		stored = resolve;
	});
	first.attachWorker(0, {
		send: async (message) => {
			if (message.type === "checkpoint-store-result") stored(message);
		},
		close() {},
	});
	first.receive(0, { type: "ready" });
	first.receive(0, {
		type: "checkpoint-store-request",
		requestId: "store",
		snapshot: snapshot(3n, "saved"),
	});
	assert.equal((await storedReply).requestId, "store");
	first.close();
	await assert.rejects(first.completion);
	const second = new WorkerGroupCoordinator(workers, undefined, {
		recoveryStore: store,
	});
	void second.completion.catch(() => {});
	const scheduled = [];
	let resolveSchedule;
	const ready = new Promise((resolve) => {
		resolveSchedule = resolve;
	});
	for (let index = 0; index < 2; index++) {
		second.attachWorker(index, {
			send: async (message) => {
				if (message.type === "schedule") {
					scheduled[index] = message;
					if (scheduled.filter(Boolean).length === 2) resolveSchedule();
				}
			},
			close() {},
		});
		second.receive(index, { type: "ready" });
		second.receive(index, { type: "plan", plan });
	}
	try {
		await ready;
		assert.deepEqual(scheduled[0].recoverySnapshot, snapshot(3n, "saved"));
		assert.equal(scheduled[1].recoverySnapshot, undefined);
		assert.equal(scheduled[0].lastCheckpointId, 3n);
	} finally {
		second.close();
		await assert.rejects(second.completion);
		await store.close();
	}
});
