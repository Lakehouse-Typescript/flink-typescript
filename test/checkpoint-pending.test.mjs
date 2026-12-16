import assert from "node:assert/strict";
import test from "node:test";
import {
	PendingCheckpointState,
	captureCheckpointState,
	hasPendingCheckpointState,
	mapCheckpointState,
	materializeCheckpointBarrier,
	mergeCheckpointState,
} from "../dist/stream/checkpoint-pending.js";

test("checkpoint state snapshots capture sync and batched copies", async () => {
	const state = { value: 1 };
	const synchronous = {
		supportsBatchedSnapshots: false,
		snapshot: () => state,
		snapshotAsync: async () => ({ value: 2 }),
	};
	assert.equal(captureCheckpointState(synchronous), state);

	const signal = new AbortController().signal;
	const batched = {
		supportsBatchedSnapshots: true,
		snapshot: () => ({ value: 0 }),
		snapshotAsync: async (receivedSignal) => ({
			value: receivedSignal === signal ? 2 : 3,
		}),
	};
	const pending = captureCheckpointState(batched, signal);
	assert.ok(pending instanceof PendingCheckpointState);
	assert.deepEqual(await pending.result, { value: 2 });

	const cancelled = new AbortController();
	cancelled.abort(new Error("checkpoint cancelled"));
	assert.throws(
		() => captureCheckpointState(synchronous, cancelled.signal),
		/checkpoint cancelled/u,
	);
});

test("checkpoint state mapping handles immediate and pending copies", async () => {
	assert.equal(
		mapCheckpointState(2, (value) => value * 3),
		6,
	);
	const mapped = mapCheckpointState(
		new PendingCheckpointState(Promise.resolve(4)),
		(value) => value * 3,
	);
	assert.ok(mapped instanceof PendingCheckpointState);
	assert.equal(await mapped.result, 12);
});

test("duplicate checkpoint state merges equal copies and rejects conflicts", async () => {
	const shared = { value: 1 };
	assert.equal(mergeCheckpointState(shared, shared, "conflict"), shared);
	const equal = mergeCheckpointState({ value: 1 }, { value: 1 }, "conflict");
	assert.deepEqual(equal, { value: 1 });
	assert.throws(
		() => mergeCheckpointState({ value: 1 }, { value: 2 }, "conflict"),
		/conflict/u,
	);
	assert.throws(() => mergeCheckpointState(-0, 0, "conflict"), /conflict/u);
	assert.ok(
		Number.isNaN(mergeCheckpointState(Number.NaN, Number.NaN, "conflict")),
	);

	const pending = new PendingCheckpointState(Promise.resolve({ value: 3 }));
	const mergedPending = mergeCheckpointState(pending, { value: 3 }, "conflict");
	assert.ok(mergedPending instanceof PendingCheckpointState);
	assert.deepEqual(await mergedPending.result, { value: 3 });

	const mergedCopies = mergeCheckpointState(
		new PendingCheckpointState(Promise.resolve([1, 2])),
		new PendingCheckpointState(Promise.resolve([1, 2])),
		"conflict",
	);
	assert.ok(mergedCopies instanceof PendingCheckpointState);
	assert.deepEqual(await mergedCopies.result, [1, 2]);

	const conflict = mergeCheckpointState(
		new PendingCheckpointState(Promise.resolve({ value: 1 })),
		{ value: 2 },
		"conflicting checkpoint copies",
	);
	assert.ok(conflict instanceof PendingCheckpointState);
	await assert.rejects(conflict.result, /conflicting checkpoint copies/u);
});

test("barrier materialization resolves pending copies without changing input", async () => {
	const ordinary = {
		kind: "checkpoint",
		checkpointId: 1n,
		states: new Map([["value", 1]]),
	};
	assert.equal(hasPendingCheckpointState(ordinary), false);
	assert.equal(await materializeCheckpointBarrier(ordinary), ordinary);

	const pending = {
		kind: "checkpoint",
		checkpointId: 2n,
		isTerminal: true,
		states: new Map([
			["pending", new PendingCheckpointState(Promise.resolve({ value: 4 }))],
			["ordinary", 5],
		]),
	};
	assert.equal(hasPendingCheckpointState(pending), true);
	const materialized = await materializeCheckpointBarrier(pending);
	assert.notEqual(materialized, pending);
	assert.deepEqual(
		materialized.states,
		new Map([
			["pending", { value: 4 }],
			["ordinary", 5],
		]),
	);
	assert.equal(materialized.isTerminal, true);
	assert.ok(pending.states.get("pending") instanceof PendingCheckpointState);

	const failed = {
		kind: "checkpoint",
		checkpointId: 3n,
		states: new Map([
			[
				"failed",
				new PendingCheckpointState(
					Promise.reject(new Error("snapshot failed")),
				),
			],
		]),
	};
	await assert.rejects(
		materializeCheckpointBarrier(failed),
		/snapshot failed/u,
	);
});

test("barrier materialization reads streams one at a time", async () => {
	let release;
	const gate = new Promise((resolve) => {
		release = resolve;
	});
	const events = [];
	function streamed(name, wait) {
		const entries = new Map();
		return new PendingCheckpointState(undefined, {
			template: { entries },
			sections: [
				{
					entries,
					async *read() {
						events.push(`start ${name}`);
						await wait;
						yield [name, name];
						events.push(`end ${name}`);
					},
					close() {
						events.push(`close ${name}`);
					},
				},
			],
		});
	}
	const result = materializeCheckpointBarrier({
		kind: "checkpoint",
		checkpointId: 1n,
		states: new Map([
			["a", streamed("a", gate)],
			["b", streamed("b")],
		]),
	});
	await new Promise((resolve) => setImmediate(resolve));
	assert.deepEqual(events, ["start a"]);
	release();
	const barrier = await result;
	assert.deepEqual(events, [
		"start a",
		"end a",
		"close a",
		"start b",
		"end b",
		"close b",
	]);
	assert.deepEqual(barrier.states.get("b").entries, new Map([["b", "b"]]));
});

test("a failed stream closes unread barrier sections", async () => {
	const events = [];
	function streamed(name) {
		const entries = new Map();
		return new PendingCheckpointState(undefined, {
			template: { entries },
			sections: [
				{
					entries,
					async *read() {
						events.push(`start ${name}`);
						if (name === "a") throw new Error("read failed");
						yield [name, name];
					},
					close() {
						events.push(`close ${name}`);
					},
				},
			],
		});
	}
	await assert.rejects(
		materializeCheckpointBarrier({
			kind: "checkpoint",
			checkpointId: 2n,
			states: new Map([
				["a", streamed("a")],
				["b", streamed("b")],
			]),
		}),
		/read failed/u,
	);
	assert.deepEqual(events, ["start a", "close a", "close b"]);
});
