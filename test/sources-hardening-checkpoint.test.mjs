import assert from "node:assert/strict";
import test from "node:test";
import {
	rescaleSplitSourceStates,
	toParallelCheckpointableSource,
} from "../dist/stream/source-api.js";

function context(overrides = {}) {
	return {
		executionId: "split-checkpoints",
		jobName: "split-checkpoints",
		signal: new AbortController().signal,
		restoredState: new Map(),
		operatorId: 8,
		...overrides,
	};
}

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

/**
 * A split source whose enumerator keeps pending splits and whose readers keep
 * assigned splits, so a restore shows every split's owner after a checkpoint.
 */
function trackedSource(log, options = {}) {
	return {
		boundedness: "unbounded",
		async createEnumerator(_context, restored) {
			const pending = restored
				? [...restored.pending]
				: [...(options.splits ?? ["s1"])];
			log.pending = pending;
			const enumerator = {
				start(enumeratorContext) {
					log.context = enumeratorContext;
					log.events.push("start");
				},
				snapshotState(_sourceContext, checkpointId) {
					if (options.failSnapshot)
						throw new Error("enumerator snapshot failed");
					log.events.push(["enumerator-snapshot", checkpointId]);
					return { pending: [...pending] };
				},
			};
			if (options.addSplitsBack) {
				enumerator.addSplitsBack = (splits, subtaskIndex) => {
					log.events.push(["addSplitsBack", [...splits], subtaskIndex]);
					pending.push(...splits);
				};
			}
			return enumerator;
		},
		async createReader(readerContext) {
			const { subtaskIndex } = readerContext;
			const splits = [];
			log.readers[subtaskIndex] = splits;
			return {
				async addSplits(added) {
					await options.beforeAddSplits?.(added, subtaskIndex);
					splits.push(...added);
					log.events.push(["addSplits", subtaskIndex, ...added]);
				},
				restoreState(restored) {
					splits.push(...restored);
				},
				snapshotState() {
					log.events.push(["reader-snapshot", subtaskIndex]);
					return [...splits];
				},
				read() {
					return [];
				},
			};
		},
	};
}

function newLog() {
	return { events: [], readers: [] };
}

async function open(parallelism, options = {}, restoredStates) {
	const log = newLog();
	const sources = await toParallelCheckpointableSource(
		trackedSource(log, options),
	).createSubtaskSources(
		parallelism,
		context(),
		restoredStates ?? Array.from({ length: parallelism }, () => undefined),
	);
	return { log, sources };
}

/** Assign the enumerator's next pending split, as an enumerator would. */
function assignNext(log, subtaskIndex) {
	const split = log.pending.shift();
	return log.context.assignSplit(subtaskIndex, split);
}

async function snapshot(source, checkpointId) {
	return structuredClone(await source.snapshotState(context(), checkpointId));
}

/** Every split must have exactly one owner after a restore. */
function owners(log) {
	return [...log.pending, ...log.readers.flat()].sort();
}

test("splits assigned between reader snapshots are not lost on restore", async () => {
	const { log, sources } = await open(2);
	// Reader 1 reaches checkpoint 1 before the enumerator hands it a split,
	// and subtask 0 (which stores the enumerator) snapshots last.
	const reader1 = await snapshot(sources[1], 1n);
	await assignNext(log, 1);
	assert.deepEqual(log.readers[1], ["s1"]);
	const reader0 = await snapshot(sources[0], 1n);
	assert.deepEqual(reader0.enumeratorState, { pending: ["s1"] });
	assert.deepEqual(reader1.readerState, []);

	const restored = await open(2, {}, [reader0, reader1]);
	assert.deepEqual(owners(restored.log), ["s1"]);
});

test("splits assigned after the enumerator snapshot are not duplicated on restore", async () => {
	const { log, sources } = await open(2);
	// Subtask 0 snapshots the enumerator first; the assignment then waits in
	// the valve until reader 1 has taken its own snapshot.
	const reader0 = await snapshot(sources[0], 1n);
	assert.deepEqual(reader0.enumeratorState, { pending: ["s1"] });
	await assignNext(log, 1);
	assert.deepEqual(log.readers[1], []);
	const reader1 = await snapshot(sources[1], 1n);
	assert.deepEqual(reader1.readerState, []);
	await new Promise((resolve) => setImmediate(resolve));
	assert.deepEqual(log.readers[1], ["s1"]);
	assert.deepEqual(log.events, [
		"start",
		["enumerator-snapshot", 1n],
		["reader-snapshot", 0],
		["reader-snapshot", 1],
		["addSplits", 1, "s1"],
	]);

	const restored = await open(2, {}, [reader0, reader1]);
	assert.deepEqual(owners(restored.log), ["s1"]);
});

test("enumerator snapshots precede every reader snapshot of a checkpoint", async () => {
	const { log, sources } = await open(3, { splits: [] });
	await snapshot(sources[2], 4n);
	await snapshot(sources[1], 4n);
	await snapshot(sources[0], 4n);
	assert.deepEqual(log.events.slice(1), [
		["enumerator-snapshot", 4n],
		["reader-snapshot", 2],
		["reader-snapshot", 1],
		["reader-snapshot", 0],
	]);
});

test("assignments in flight at the enumerator snapshot return through addSplitsBack", async () => {
	const gate = deferred();
	const { log, sources } = await open(2, {
		splits: ["s0", "s1"],
		async beforeAddSplits(splits, subtaskIndex) {
			if (subtaskIndex === 1 && splits[0] === "s0") await gate.promise;
		},
	});
	// s0 is being applied and s1 waits behind it when the enumerator snapshots.
	const first = assignNext(log, 1);
	const second = assignNext(log, 1);
	const reader0 = await snapshot(sources[0], 1n);
	assert.deepEqual(reader0.enumeratorState, { pending: [] });
	assert.deepEqual(
		reader0.assignmentsInFlight.map(({ subtaskIndex, sequence, split }) => [
			subtaskIndex,
			sequence,
			split,
		]),
		[
			[1, 1, "s0"],
			[1, 2, "s1"],
		],
	);
	// Reader 1 waits for s0 to finish but snapshots before s1 is applied.
	const reader1Snapshot = snapshot(sources[1], 1n);
	gate.resolve();
	const reader1 = await reader1Snapshot;
	assert.deepEqual(reader1.readerState, ["s0"]);
	assert.equal(reader1.appliedAction, 1);
	await Promise.all([first, second]);
	assert.deepEqual(log.readers[1], ["s0", "s1"]);

	const restored = await open(2, { addSplitsBack: true }, [reader0, reader1]);
	assert.deepEqual(restored.log.events.slice(0, 2), [
		["addSplitsBack", ["s1"], 1],
		"start",
	]);
	assert.deepEqual(owners(restored.log), ["s0", "s1"]);

	// Without addSplitsBack the runtime assigns the split to the same reader.
	const requeued = await open(2, {}, [reader0, reader1]);
	assert.deepEqual(requeued.log.events.slice(0, 2), [
		["addSplits", 1, "s1"],
		"start",
	]);
	assert.deepEqual(owners(requeued.log), ["s0", "s1"]);
});

test("held assignments from an unfinished checkpoint are in flight for the next one", async () => {
	const { log, sources } = await open(2, { splits: ["s1"] });
	await snapshot(sources[0], 1n);
	// Checkpoint 1 never reaches reader 1, so its valve stays closed.
	await assignNext(log, 1);
	const reader0 = await snapshot(sources[0], 2n);
	assert.deepEqual(reader0.enumeratorState, { pending: [] });
	assert.deepEqual(
		reader0.assignmentsInFlight.map(({ split }) => split),
		["s1"],
	);
	// A late barrier for the aborted checkpoint does not open the valve.
	await snapshot(sources[1], 1n);
	assert.deepEqual(log.readers[1], []);
	const reader1 = await snapshot(sources[1], 2n);
	assert.deepEqual(reader1.readerState, []);
	await new Promise((resolve) => setImmediate(resolve));
	assert.deepEqual(log.readers[1], ["s1"]);

	const restored = await open(2, { addSplitsBack: true }, [reader0, reader1]);
	assert.deepEqual(owners(restored.log), ["s1"]);
});

test("rescaling hands in-flight assignments back to the enumerator", async () => {
	const states = new Map([
		[
			0,
			{
				version: 1,
				readerState: ["a"],
				appliedAction: 2,
				enumeratorState: { pending: [] },
				assignmentsInFlight: [
					{ subtaskIndex: 0, sequence: 2, split: "a" },
					{ subtaskIndex: 1, sequence: 4, split: "lost" },
					{ subtaskIndex: 1, sequence: 3, split: "b" },
				],
			},
		],
		[1, { version: 1, readerState: ["b"], appliedAction: 3 }],
	]);
	const rescaled = rescaleSplitSourceStates(2, 1, states);
	assert.deepEqual(rescaled.get(undefined), {
		version: 1,
		readerState: ["a", "b"],
		enumeratorState: { pending: [] },
		returnedSplits: [{ subtaskIndex: 0, split: "lost" }],
	});
	const restored = await open(1, { addSplitsBack: true }, [
		rescaled.get(undefined),
	]);
	assert.deepEqual(restored.log.events[0], ["addSplitsBack", ["lost"], 0]);
	assert.deepEqual(owners(restored.log), ["a", "b", "lost"]);

	// Returned splits survive another rescale onto the new subtask 0.
	const again = rescaleSplitSourceStates(
		1,
		2,
		new Map([[undefined, rescaled.get(undefined)]]),
	);
	assert.deepEqual(again.get(0).returnedSplits, [
		{ subtaskIndex: 0, split: "lost" },
	]);
	assert.equal("returnedSplits" in again.get(1), false);
});

test("split source state validation covers checkpoint protocol fields", () => {
	const invalid = [
		[0, { version: 1, readerState: [], appliedAction: -1 }],
		[0, { version: 1, readerState: [], appliedAction: 1.5 }],
		[1, { version: 1, readerState: [], assignmentsInFlight: [] }],
		[1, { version: 1, readerState: [], returnedSplits: [] }],
		[0, { version: 1, readerState: [], assignmentsInFlight: {} }],
		[
			0,
			{
				version: 1,
				readerState: [],
				assignmentsInFlight: [{ subtaskIndex: 0, split: "x" }],
			},
		],
		[
			0,
			{
				version: 1,
				readerState: [],
				returnedSplits: [{ subtaskIndex: -1, split: "x" }],
			},
		],
		[0, { version: 1, readerState: [], returnedSplits: [null] }],
	];
	for (const [subtaskIndex, state] of invalid) {
		const states = new Map([
			[0, { version: 1, readerState: [] }],
			[1, { version: 1, readerState: [] }],
		]);
		states.set(subtaskIndex, state);
		assert.throws(
			() => rescaleSplitSourceStates(2, 2, states),
			/Invalid split source state/u,
			JSON.stringify(state),
		);
	}
});

test("snapshots without a checkpoint ID and enumerator failures stay explicit", async () => {
	const { log, sources } = await open(2);
	await assignNext(log, 1);
	assert.deepEqual(await snapshot(sources[1]), {
		version: 1,
		readerState: ["s1"],
		appliedAction: 1,
	});
	assert.deepEqual(await snapshot(sources[0]), {
		version: 1,
		readerState: [],
		enumeratorState: { pending: [] },
	});

	const failing = await open(2, { failSnapshot: true });
	// Reader 1 does not wait for the enumerator snapshot; subtask 0 reports it.
	await snapshot(failing.sources[1], 1n);
	await assert.rejects(
		failing.sources[0].snapshotState(context(), 1n),
		/enumerator snapshot failed/u,
	);
	await Promise.all(sources.map((source) => source.close()));
	await Promise.all(failing.sources.map((source) => source.close()));
});

test("failed held deliveries surface at the reader's next barrier", async () => {
	const { log, sources } = await open(2, {
		splits: ["bad", "next"],
		beforeAddSplits(splits) {
			if (splits[0] === "bad") throw new Error("reader rejected split");
		},
	});
	await snapshot(sources[0], 1n);
	await assignNext(log, 1);
	await snapshot(sources[1], 1n);
	await new Promise((resolve) => setImmediate(resolve));
	await assert.rejects(snapshot(sources[1], 2n), /reader rejected split/u);
	await assert.rejects(assignNext(log, 1), /reader rejected split/u);
});

test("finished readers release held actions and are not gated again", async () => {
	const { log, sources } = await open(2, { splits: ["late", "after"] });
	await snapshot(sources[0], 1n);
	await assignNext(log, 1);
	assert.deepEqual(log.readers[1], []);
	await sources[1].close();
	await new Promise((resolve) => setImmediate(resolve));
	assert.deepEqual(log.readers[1], ["late"]);
	await snapshot(sources[0], 2n);
	await assignNext(log, 1);
	assert.deepEqual(log.readers[1], ["late", "after"]);
	await sources[0].close();
});

function workerSchedule() {
	return {
		tasks: [
			{ kind: "operator", id: 8, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 8, subtaskIndex: 1, workerId: "worker-1" },
		],
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
	};
}

function workerRuntime(workerIndex, calls) {
	return {
		workerIndex,
		workerCount: 2,
		workerId: `worker-${workerIndex}`,
		schedule: workerSchedule(),
		exchange: {
			registerSourceEnumerator(_sourceId, handler) {
				calls.enumerator = handler;
				return () => {};
			},
			registerSourceReaderFinished(_sourceId, handler) {
				calls.readerFinished = handler;
				return () => {};
			},
			registerSourceReader(_sourceId, _subtaskIndex, handler) {
				calls.readerAction = handler;
				return () => {};
			},
			async registerSourceReaderAtEnumerator() {},
			async sendSourceEventToEnumerator(...args) {
				calls.toEnumerator.push(args.slice(0, 3));
				await calls.onSendToEnumerator?.(args[2]);
			},
			async assignSourceSplit(...args) {
				calls.deliveries.push(args.slice(0, 4));
			},
			async reportSourceReaderFinished() {},
		},
	};
}

test("remote readers pass checkpoint barriers through the enumerator relay", async () => {
	const leaderCalls = { toEnumerator: [], deliveries: [] };
	const log = newLog();
	const [local] = await toParallelCheckpointableSource(
		trackedSource(log),
	).createSubtaskSources(
		2,
		context({ workerRuntime: workerRuntime(0, leaderCalls) }),
		[undefined, undefined],
	);
	await snapshot(local, 1n);
	await assignNext(log, 1);
	assert.deepEqual(leaderCalls.deliveries, []);
	await assert.rejects(
		leaderCalls.enumerator(1, {
			kind: "event",
			event: { __flinkTsSplitBarrier: "1" },
		}),
		/Invalid split source reader barrier/u,
	);
	await assert.rejects(
		leaderCalls.enumerator(5, {
			kind: "event",
			event: { __flinkTsSplitBarrier: 1n },
		}),
		/invalid source reader/u,
	);
	await leaderCalls.enumerator(1, {
		kind: "event",
		event: { __flinkTsSplitBarrier: 1n },
	});
	assert.deepEqual(leaderCalls.deliveries, [
		[
			8,
			1,
			1,
			{
				kind: "event",
				event: {
					__flinkTsSplitAction: {
						sequence: 1,
						action: { kind: "assign", split: "s1" },
					},
				},
			},
		],
	]);

	// The remote reader holds actions that arrive during its barrier.
	const readerCalls = { toEnumerator: [], deliveries: [] };
	const remoteLog = newLog();
	const [, remote] = await toParallelCheckpointableSource(
		trackedSource(remoteLog),
	).createSubtaskSources(
		2,
		context({ workerRuntime: workerRuntime(1, readerCalls) }),
		[undefined, undefined],
	);
	let delivered;
	readerCalls.onSendToEnumerator = () => {
		readerCalls.onSendToEnumerator = undefined;
		delivered = readerCalls.readerAction(leaderCalls.deliveries[0][3]);
	};
	const state = await snapshot(remote, 1n);
	assert.deepEqual(readerCalls.toEnumerator, [
		[8, 1, { __flinkTsSplitBarrier: 1n }],
	]);
	assert.deepEqual(state, { version: 1, readerState: [] });
	await delivered;
	assert.deepEqual(remoteLog.readers[1], ["s1"]);
	assert.deepEqual(await snapshot(remote, 2n), {
		version: 1,
		readerState: ["s1"],
		appliedAction: 1,
	});
});
