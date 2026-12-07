import assert from "node:assert/strict";
import test from "node:test";
import { CheckpointCoordinator } from "../dist/stream/checkpoint-coordinator.js";
import { MemoryCheckpointStorage } from "../dist/stream/checkpoint-storage.js";

function barrier(checkpointId, states = new Map()) {
	return { kind: "checkpoint", checkpointId: BigInt(checkpointId), states };
}

function sink(id, stateKey, commitCheckpoint) {
	return { id, stateKey, ...(commitCheckpoint && { commitCheckpoint }) };
}

function context(sinkName = "sink") {
	return {
		executionId: "coordinator-1",
		jobName: "coordinator-test",
		sinkName,
		signal: new AbortController().signal,
		restoredState: new Map(),
	};
}

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

test("checkpoint coordinator validates worker count and ignores finish after failure", async () => {
	const storage = new MemoryCheckpointStorage();
	assert.throws(
		() =>
			new CheckpointCoordinator(
				"invalid-worker-count",
				"graph-v1",
				storage,
				[],
				undefined,
				undefined,
				1,
			),
		/at least two/u,
	);

	const active = sink(1, "sink:one");
	const coordinator = new CheckpointCoordinator(
		"failed-finish",
		"graph-v1",
		storage,
		[active],
	);
	const failure = new Error("stop before finish");
	await coordinator.fail(failure);
	assert.doesNotThrow(() => coordinator.finishSink(active.id));
});

test("checkpoint failure rejects waiters while a final snapshot write completes", async () => {
	const backing = new MemoryCheckpointStorage();
	const finalWrite = deferred();
	const finalWriteStarted = deferred();
	const finalWriteSaved = deferred();
	const storage = {
		load: (jobName) => backing.load(jobName),
		async save(snapshot) {
			if (snapshot.pendingSinkCommits.size === 0) {
				finalWriteStarted.resolve();
				await finalWrite.promise;
			}
			await backing.save(snapshot);
			if (snapshot.pendingSinkCommits.size === 0) finalWriteSaved.resolve();
		},
	};
	const active = sink(1, "sink:one", async () => undefined);
	const coordinator = new CheckpointCoordinator(
		"final-write-failure",
		"graph-v1",
		storage,
		[active],
	);
	const acknowledgement = coordinator.acknowledge(
		active,
		barrier(1),
		undefined,
		context(),
	);
	await finalWriteStarted.promise;
	const failure = new Error("execution failed during final snapshot write");
	await coordinator.fail(failure, 1n);
	await assert.rejects(acknowledgement, (error) => error === failure);
	finalWrite.resolve();
	await finalWriteSaved.promise;
	assert.equal((await backing.load("final-write-failure"))?.checkpointId, 1n);
});

test("checkpoint coordinator persists state overlays and commits in sequence", async () => {
	const storage = new MemoryCheckpointStorage();
	const committed = [];
	const first = sink(1, "sink:first", async (checkpoint, value) => {
		committed.push([1, checkpoint.checkpointId, value]);
		return { checkpointId: checkpoint.checkpointId, records: Number(value) };
	});
	const second = sink(2, "sink:second", async (checkpoint, value) => {
		committed.push([2, checkpoint.checkpointId, value]);
	});
	const completed = [];
	const coordinator = new CheckpointCoordinator(
		"coordinator-test",
		"graph-v1",
		storage,
		[first, second],
		undefined,
		(snapshot) => completed.push(snapshot.checkpointId),
	);
	const firstStates = new Map([
		["source:1", { position: 1 }],
		["operator:2", { values: [1] }],
	]);
	const firstSinkCheckpointOne = coordinator.acknowledge(
		first,
		barrier(1, firstStates),
		1,
		context("first"),
	);
	const secondStates = new Map([
		["source:1", { position: 2 }],
		["operator:2", { values: [1, 2] }],
	]);
	const checkpointTwo = [
		coordinator.acknowledge(
			first,
			barrier(2, secondStates),
			2,
			context("first"),
		),
		coordinator.acknowledge(
			second,
			barrier(2, secondStates),
			"two",
			context("second"),
		),
	];
	assert.equal(await storage.load("coordinator-test"), undefined);
	const secondSinkCheckpointOne = coordinator.acknowledge(
		second,
		barrier(1, firstStates),
		"one",
		context("second"),
	);
	await Promise.all([firstSinkCheckpointOne, secondSinkCheckpointOne]);
	await Promise.all(checkpointTwo);
	const saved = await storage.load("coordinator-test");
	assert.equal(saved?.checkpointId, 2n);
	assert.deepEqual(saved?.states.get("source:1"), { position: 2 });
	assert.deepEqual(saved?.states.get("operator:2"), { values: [1, 2] });
	assert.deepEqual(saved?.states.get("sink:first"), {
		checkpointId: 2n,
		records: 2,
	});
	assert.equal(saved?.pendingSinkCommits.size, 0);
	assert.deepEqual(completed, [1n, 2n]);
	assert.deepEqual(
		committed.map(([id, checkpointId]) => [id, checkpointId]),
		[
			[1, 1n],
			[2, 1n],
			[1, 2n],
			[2, 2n],
		],
	);
});

test("checkpoint coordinator merges state from shared checkpoint owners", async () => {
	const storage = new MemoryCheckpointStorage();
	const first = {
		id: 1,
		stateKey: "sink:shared",
		mergeState: (previous, next) => previous + next,
		async commitCheckpoint() {
			return 2;
		},
	};
	const second = {
		id: 2,
		stateKey: "sink:shared",
		mergeState: first.mergeState,
		async commitCheckpoint() {
			return 3;
		},
	};
	const coordinator = new CheckpointCoordinator(
		"shared-state",
		"graph-v1",
		storage,
		[first, second],
	);
	await Promise.all([
		coordinator.acknowledge(first, barrier(1), undefined, context()),
		coordinator.acknowledge(second, barrier(1), undefined, context()),
	]);
	assert.equal(
		(await storage.load("shared-state"))?.states.get("sink:shared"),
		5,
	);

	const noMergeFirst = sink(3, "sink:shared", async () => 1);
	const noMergeSecond = sink(4, "sink:shared", async () => 2);
	const missingMerge = new CheckpointCoordinator(
		"missing-merge",
		"graph-v1",
		storage,
		[noMergeFirst, noMergeSecond],
	);
	await assert.rejects(
		Promise.all([
			missingMerge.acknowledge(noMergeFirst, barrier(1), undefined, context()),
			missingMerge.acknowledge(noMergeSecond, barrier(1), undefined, context()),
		]),
		/without a merge function/u,
	);
});

test("checkpoint coordinator waits for the next checkpoint and tolerates a finished sink", async () => {
	const storage = new MemoryCheckpointStorage();
	const first = sink(1, "one");
	const second = sink(2, "two");
	const coordinator = new CheckpointCoordinator(
		"finish-test",
		"graph-v1",
		storage,
		[first, second],
	);
	const later = coordinator.acknowledge(
		first,
		barrier(2),
		undefined,
		context(),
	);
	await Promise.resolve();
	assert.equal(await storage.load("finish-test"), undefined);
	coordinator.finishSink(2);
	const earlier = coordinator.acknowledge(
		first,
		barrier(1),
		undefined,
		context(),
	);
	await Promise.all([earlier, later]);
	assert.equal((await storage.load("finish-test"))?.checkpointId, 2n);
	await assert.rejects(
		coordinator.acknowledge(second, barrier(3), undefined, context()),
		/after completion/u,
	);
	coordinator.finishSink(1);
	coordinator.finishSink(1);
});

test("checkpoint coordinator rejects duplicate, stale, and conflicting acknowledgements", async () => {
	const storage = new MemoryCheckpointStorage();
	const active = sink(1, "sink:one");
	const other = sink(2, "sink:two");
	const coordinator = new CheckpointCoordinator(
		"duplicate-test",
		"graph-v1",
		storage,
		[active, other],
	);
	const firstAck = coordinator.acknowledge(
		active,
		barrier(1),
		"first",
		context(),
	);
	await assert.rejects(
		coordinator.acknowledge(active, barrier(1), "duplicate", context()),
		/acknowledged checkpoint 1 twice/u,
	);
	const failure = new Error("stop the pending acknowledgement");
	coordinator.fail(failure);
	assert.throws(
		() => coordinator.throwIfFailed(),
		(error) => error === failure,
	);
	await assert.rejects(firstAck, (error) => error === failure);
	await assert.rejects(
		coordinator.acknowledge(active, barrier(2), undefined, context()),
		(error) => error === failure,
	);

	const restored = {
		jobName: "stale-test",
		graphSignature: "graph-v1",
		checkpointId: 3n,
		states: new Map(),
		pendingSinkCommits: new Map(),
	};
	const stale = new CheckpointCoordinator(
		"stale-test",
		"graph-v1",
		storage,
		[active],
		restored,
	);
	await assert.rejects(
		stale.acknowledge(active, barrier(3), undefined, context()),
		/not newer than the restored checkpoint 3/u,
	);
});

test("checkpoint coordinator rejects inconsistent state and graph signatures", async () => {
	const storage = new MemoryCheckpointStorage();
	const first = sink(1, "one");
	const second = sink(2, "two");
	const coordinator = new CheckpointCoordinator(
		"conflict-test",
		"graph-v1",
		storage,
		[first, second],
	);
	const left = coordinator.acknowledge(
		first,
		barrier(1, new Map([["operator:1", { count: 1 }]])),
		undefined,
		context(),
	);
	const right = coordinator.acknowledge(
		second,
		barrier(1, new Map([["operator:1", { count: 2 }]])),
		undefined,
		context(),
	);
	await assert.rejects(
		Promise.all([left, right]),
		/conflicting state for operator:1/u,
	);

	const savedGraph = {
		jobName: "conflict-test",
		graphSignature: "graph-v1",
		checkpointId: 1n,
		states: new Map(),
		pendingSinkCommits: new Map(),
	};
	const mismatch = new CheckpointCoordinator(
		"conflict-test",
		"another-graph",
		storage,
		[first],
		savedGraph,
	);
	await assert.rejects(
		mismatch.recover(savedGraph, [], new Map()),
		/different graph signature/u,
	);
});

test("checkpoint recovery replays pending sink commits and stores the completed state", async () => {
	const storage = new MemoryCheckpointStorage();
	const calls = [];
	const recoveringSink = sink(
		5,
		"sink:recovered",
		async (checkpoint, value, sinkContext) => {
			calls.push({ checkpoint, value, sinkContext });
			return { committed: value };
		},
	);
	const snapshot = {
		jobName: "recovery-test",
		graphSignature: "graph-v1",
		checkpointId: 4n,
		states: new Map([["source:1", { position: 9 }]]),
		pendingSinkCommits: new Map([[5, { token: "staged" }]]),
	};
	await storage.save(snapshot);
	const coordinator = new CheckpointCoordinator(
		"recovery-test",
		"graph-v1",
		storage,
		[recoveringSink],
		snapshot,
	);
	const states = await coordinator.recover(
		snapshot,
		[recoveringSink],
		new Map([[5, context("recovered")]]),
	);
	assert.deepEqual(states.get("source:1"), { position: 9 });
	assert.deepEqual(states.get("sink:recovered"), {
		committed: { token: "staged" },
	});
	assert.equal(calls[0]?.checkpoint.checkpointId, 4n);
	assert.equal(calls[0]?.sinkContext.sinkName, "recovered");
	const saved = await storage.load("recovery-test");
	assert.equal(saved?.pendingSinkCommits.size, 0);
	assert.deepEqual(saved?.states.get("sink:recovered"), {
		committed: { token: "staged" },
	});
});

test("checkpoint recovery reports unavailable commit hooks and missing contexts", async () => {
	const storage = new MemoryCheckpointStorage();
	const snapshot = {
		jobName: "recovery-errors",
		graphSignature: "graph-v1",
		checkpointId: 1n,
		states: new Map(),
		pendingSinkCommits: new Map([[7, "pending"]]),
	};
	const coordinator = new CheckpointCoordinator(
		"recovery-errors",
		"graph-v1",
		storage,
		[],
		snapshot,
	);
	await assert.rejects(
		coordinator.recover(
			snapshot,
			[sink(7, "seven")],
			new Map([[7, context()]]),
		),
		/unavailable sink commit/u,
	);
	await assert.rejects(
		coordinator.recover(
			snapshot,
			[sink(7, "seven", async () => undefined)],
			new Map(),
		),
		/unavailable sink commit/u,
	);
	assert.deepEqual(
		await coordinator.recover(undefined, [], new Map()),
		new Map(),
	);
});
