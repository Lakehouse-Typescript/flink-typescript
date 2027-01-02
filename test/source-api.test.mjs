import assert from "node:assert/strict";
import test from "node:test";
import {
	isSplitStreamSource,
	rescaleSplitSourceStates,
	toParallelCheckpointableSource,
} from "../dist/stream/source-api.js";
import { SourceReaderControlRouter } from "../dist/stream/source-reader-control.js";

function context(overrides = {}) {
	return {
		executionId: "source-api-test",
		jobName: "source-api-test",
		signal: new AbortController().signal,
		restoredState: new Map(),
		operatorId: 8,
		...overrides,
	};
}

async function collect(input) {
	const output = [];
	for await (const value of input) output.push(value);
	return output;
}

function makeSplitSource(events, options = {}) {
	return {
		boundedness: "bounded",
		async createEnumerator(_context, restoredState) {
			events.restoredEnumeratorState = restoredState;
			return {
				async start(enumeratorContext) {
					events.enumeratorContext = enumeratorContext;
					events.parallelism = enumeratorContext.currentParallelism();
					await enumeratorContext.assignSplit(0, { id: "first" });
					await enumeratorContext.signalNoMoreSplits(0);
				},
				addReader(subtaskIndex) {
					events.addedReaders.push(subtaskIndex);
				},
				async handleSplitRequest(subtaskIndex, workerId) {
					events.splitRequests.push([subtaskIndex, workerId]);
					await events.enumeratorContext?.assignSplit?.(subtaskIndex, {
						id: "requested",
					});
				},
				handleSourceEvent(subtaskIndex, event) {
					events.coordinatorEvents.push([subtaskIndex, event]);
				},
				snapshotState(_sourceContext, checkpointId) {
					events.enumeratorSnapshots.push(checkpointId);
					return { offset: 22 };
				},
				notifyCheckpointComplete(checkpointId) {
					events.completed.push(checkpointId);
				},
				notifyCheckpointAborted(checkpointId) {
					events.aborted.push(checkpointId);
				},
				close() {
					events.enumeratorClosed += 1;
				},
			};
		},
		async createReader(readerContext) {
			events.readerContexts.push(readerContext);
			if (options.failCreateReader)
				throw new Error("reader construction failed");
			return {
				async start(currentContext) {
					assert.equal(currentContext.currentParallelism(), 1);
					await currentContext.requestSplit();
					await currentContext.sendSourceEventToCoordinator({ kind: "ready" });
				},
				addSplits(splits) {
					events.assigned.push(...splits);
				},
				read() {
					if (options.failRead) throw new Error("reader read failed");
					const values = [
						{ kind: "record", value: "row", splitId: "first" },
						{ kind: "watermark", timestamp: 10, splitId: "first" },
					];
					return options.asyncRead
						? (async function* () {
								yield* values;
							})()
						: values;
				},
				snapshotState(_readerContext, checkpointId) {
					events.readerSnapshots.push(checkpointId);
					return events.assigned;
				},
				restoreState(splits) {
					events.restoredSplits = splits;
				},
				handleSourceEvent(event) {
					events.readerEvents.push(event);
				},
				...(!options.omitPauseOrResumeSplits && {
					pauseOrResumeSplits(paused, resumed) {
						events.splitControls.push([paused, resumed]);
					},
				}),
				notifyNoMoreSplits() {
					events.noMoreSplits += 1;
				},
				notifyCheckpointComplete(checkpointId) {
					events.readerCompleted.push(checkpointId);
				},
				notifyCheckpointAborted(checkpointId) {
					events.readerAborted.push(checkpointId);
				},
				close() {
					events.readerClosed += 1;
				},
			};
		},
		...(options.rescaleSubtaskStates && {
			rescaleSubtaskStates(
				oldParallelism,
				newParallelism,
				states,
				sourceContext,
			) {
				events.customRescale = [
					oldParallelism,
					newParallelism,
					states,
					sourceContext,
				];
				return new Map([[undefined, "custom"]]);
			},
		}),
	};
}

function events() {
	return {
		addedReaders: [],
		splitRequests: [],
		coordinatorEvents: [],
		enumeratorSnapshots: [],
		completed: [],
		aborted: [],
		readerContexts: [],
		assigned: [],
		readerSnapshots: [],
		readerEvents: [],
		splitControls: [],
		readerCompleted: [],
		readerAborted: [],
		restoredSplits: [],
		noMoreSplits: 0,
		readerClosed: 0,
		enumeratorClosed: 0,
	};
}

test("split source adapter creates, checkpoints, controls, and closes a reader", async () => {
	const observed = events();
	const control = new SourceReaderControlRouter();
	const source = makeSplitSource(observed);
	const adapted = toParallelCheckpointableSource(source);
	const sourceContext = context({ sourceReaderControl: control });

	assert.equal(isSplitStreamSource(source), true);
	assert.equal(isSplitStreamSource(null), false);
	assert.equal(isSplitStreamSource({ createEnumerator() {} }), false);
	assert.equal(adapted.supportsRestore, true);
	assert.equal(adapted.checkpointMode, undefined);
	await adapted.restoreState({ ignored: true }, sourceContext);
	assert.equal(await adapted.snapshotState(sourceContext), undefined);
	const [readerSource] = await adapted.createSubtaskSources(1, sourceContext, [
		undefined,
	]);
	assert.ok(readerSource);
	await readerSource.restoreState(undefined, sourceContext);
	assert.deepEqual(observed.assigned, [{ id: "first" }, { id: "requested" }]);
	assert.deepEqual(observed.splitRequests, [[0, "local"]]);
	assert.deepEqual(observed.addedReaders, [0]);
	assert.deepEqual(observed.coordinatorEvents, [[0, { kind: "ready" }]]);

	await control.pauseOrResumeSplits(8, 0, ["first"], ["requested"]);
	const input = await readerSource.openWithCheckpoints(sourceContext);
	assert.deepEqual(await collect(input), [
		{ kind: "record", value: "row", splitId: "first" },
		{ kind: "watermark", timestamp: 10, splitId: "first" },
	]);
	assert.deepEqual(await readerSource.snapshotState(sourceContext, 3n), {
		version: 1,
		readerState: [{ id: "first" }, { id: "requested" }],
		// The reader applied the enumerator's three actions before its snapshot.
		appliedAction: 3,
		enumeratorState: { offset: 22 },
	});
	await readerSource.notifyCheckpointComplete(3n);
	await readerSource.notifyCheckpointAborted(4n);
	await readerSource.close(sourceContext);
	await readerSource.close(sourceContext);
	await assert.rejects(
		control.pauseOrResumeSplits(8, 0, ["first"], []),
		/unavailable/u,
	);
	assert.deepEqual(observed.splitControls, [[["first"], ["requested"]]]);
	assert.deepEqual(observed.readerCompleted, [3n]);
	assert.deepEqual(observed.readerAborted, [4n]);
	assert.deepEqual(observed.completed, [3n]);
	assert.deepEqual(observed.aborted, [4n]);
	assert.equal(observed.readerClosed, 1);
	assert.equal(observed.enumeratorClosed, 1);
});

test("split source notifies the enumerator even if the reader fails", async () => {
	const source = makeSplitSource(events());
	const createReader = source.createReader.bind(source);
	const createEnumerator = source.createEnumerator.bind(source);
	const calls = [];
	const readerFailure = new Error("reader failed");
	const enumeratorFailure = new Error("enumerator failed");
	let failEnumerator = false;
	source.createReader = async (...args) => {
		const reader = await createReader(...args);
		for (const method of [
			"notifyCheckpointComplete",
			"notifyCheckpointAborted",
		]) {
			reader[method] = (id) => {
				calls.push(["reader", method, id]);
				throw readerFailure;
			};
		}
		return reader;
	};
	source.createEnumerator = async (...args) => {
		const enumerator = await createEnumerator(...args);
		for (const method of [
			"notifyCheckpointComplete",
			"notifyCheckpointAborted",
		]) {
			enumerator[method] = (id) => {
				calls.push(["enumerator", method, id]);
				if (failEnumerator) throw enumeratorFailure;
			};
		}
		return enumerator;
	};
	const sourceContext = context({
		sourceReaderControl: new SourceReaderControlRouter(),
	});
	const [reader] = await toParallelCheckpointableSource(
		source,
	).createSubtaskSources(1, sourceContext, [undefined]);
	try {
		await assert.rejects(
			reader.notifyCheckpointComplete(1n),
			(error) => error === readerFailure,
		);
		failEnumerator = true;
		await assert.rejects(reader.notifyCheckpointAborted(2n), (error) => {
			assert.ok(error instanceof AggregateError);
			assert.deepEqual(error.errors, [readerFailure, enumeratorFailure]);
			return true;
		});
		assert.deepEqual(calls, [
			["reader", "notifyCheckpointComplete", 1n],
			["enumerator", "notifyCheckpointComplete", 1n],
			["reader", "notifyCheckpointAborted", 2n],
			["enumerator", "notifyCheckpointAborted", 2n],
		]);
	} finally {
		await reader.close(sourceContext);
	}
});

test("split sources create empty readers on workers without local subtasks", async () => {
	const workerRuntime = {
		workerCount: 2,
		workerIndex: 1,
		workerId: "worker-1",
		schedule: { tasks: [] },
		exchange: {
			registerSourceEnumerator() {
				return () => {};
			},
			registerSourceReaderFinished() {
				return () => {};
			},
		},
	};
	const adapted = toParallelCheckpointableSource(makeSplitSource(events()));
	const workerContext = context({ workerRuntime });
	const [emptyReader] = await adapted.createSubtaskSources(1, workerContext, [
		undefined,
	]);
	assert.ok(emptyReader);
	assert.deepEqual(await collect(emptyReader.open(workerContext)), []);
	assert.equal(await emptyReader.snapshotState(workerContext), undefined);
	await emptyReader.restoreState(undefined, workerContext);
});

test("split source rescaling clones and redistributes reader state", () => {
	const firstSplit = { id: "a", offset: 1 };
	const secondSplit = { id: "b", offset: 2 };
	const states = new Map([
		[
			0,
			{ version: 1, readerState: [firstSplit], enumeratorState: { next: 3 } },
		],
		[1, { version: 1, readerState: [secondSplit] }],
	]);
	const redistributed = rescaleSplitSourceStates(2, 3, states);
	assert.deepEqual([...redistributed.keys()], [0, 1, 2]);
	assert.deepEqual(redistributed.get(0), {
		version: 1,
		readerState: [{ id: "a", offset: 1 }],
		enumeratorState: { next: 3 },
	});
	assert.deepEqual(redistributed.get(1), {
		version: 1,
		readerState: [{ id: "b", offset: 2 }],
	});
	assert.deepEqual(redistributed.get(2), { version: 1, readerState: [] });
	firstSplit.offset = 99;
	assert.equal(redistributed.get(0).readerState[0].offset, 1);
	const single = rescaleSplitSourceStates(
		1,
		1,
		new Map([
			[
				undefined,
				{
					version: 1,
					readerState: ["solo"],
				},
			],
		]),
	);
	assert.deepEqual([...single.keys()], [undefined]);
	assert.throws(
		() => rescaleSplitSourceStates(0, 1, new Map()),
		/parallelism/u,
	);
	assert.throws(
		() => rescaleSplitSourceStates(1, 0, new Map()),
		/parallelism/u,
	);
	assert.throws(
		() => rescaleSplitSourceStates(2, 1, new Map()),
		/every reader/u,
	);
	assert.throws(
		() =>
			rescaleSplitSourceStates(
				1,
				1,
				new Map([
					[
						1,
						{
							version: 1,
							readerState: [],
						},
					],
				]),
			),
		/invalid source reader/u,
	);
	assert.throws(
		() =>
			rescaleSplitSourceStates(
				1,
				1,
				new Map([
					[
						undefined,
						{
							version: 1,
							readerState: [],
						},
					],
					[0, { version: 1, readerState: [] }],
				]),
			),
		/every reader/u,
	);
	assert.throws(
		() => rescaleSplitSourceStates(1, 1, new Map([[undefined, undefined]])),
		/missing reader/u,
	);
	assert.throws(
		() =>
			rescaleSplitSourceStates(
				1,
				1,
				new Map([[undefined, { version: 2, readerState: [] }]]),
			),
		/Invalid split source state/u,
	);
	assert.throws(
		() =>
			rescaleSplitSourceStates(
				2,
				2,
				new Map([
					[undefined, { version: 1, readerState: [] }],
					[1, { version: 1, readerState: [] }],
				]),
			),
		/invalid saved reader index/u,
	);
});

test("split source adapter validates state and honors a source-specific rescaler", async () => {
	const observed = events();
	const source = makeSplitSource(observed, { rescaleSubtaskStates: true });
	const adapted = toParallelCheckpointableSource(source);
	const sourceContext = context();
	assert.deepEqual(
		await adapted.rescaleSubtaskStates(1, 1, new Map(), sourceContext),
		new Map([[undefined, "custom"]]),
	);
	assert.deepEqual(observed.customRescale, [1, 1, new Map(), sourceContext]);

	await assert.rejects(
		adapted.createSubtaskSources(2, sourceContext, [undefined]),
		/state for every source reader/u,
	);
	await assert.rejects(
		adapted.createSubtaskSources(0, sourceContext, []),
		/parallelism/u,
	);
	await assert.rejects(
		adapted.createSubtaskSources(1, context({ operatorId: undefined }), [
			undefined,
		]),
		/graph operator ID/u,
	);
	await assert.rejects(
		adapted.createSubtaskSources(1, sourceContext, [
			{ version: 2, readerState: [] },
		]),
		/Invalid split source state/u,
	);
	await assert.rejects(
		toParallelCheckpointableSource(
			makeSplitSource(events(), { failCreateReader: true }),
		).createSubtaskSources(1, sourceContext, [undefined]),
		/reader construction failed/u,
	);
	await assert.rejects(
		toParallelCheckpointableSource(
			makeSplitSource(events(), { failRead: true }),
		)
			.createSubtaskSources(1, sourceContext, [undefined])
			.then(async ([reader]) => reader.openWithCheckpoints(sourceContext)),
		/reader read failed/u,
	);

	const defaultRescaler = toParallelCheckpointableSource(
		makeSplitSource(events()),
	);
	const restoredCheckpoint = {
		version: 1,
		readerState: [{ id: "restored" }],
		enumeratorState: { offset: 7 },
	};
	const restoredEvents = events();
	const restoredSource = toParallelCheckpointableSource(
		makeSplitSource(restoredEvents),
	);
	const [restoredReader] = await restoredSource.createSubtaskSources(
		1,
		sourceContext,
		[restoredCheckpoint],
	);
	assert.deepEqual(restoredEvents.restoredEnumeratorState, { offset: 7 });
	assert.deepEqual(restoredEvents.restoredSplits, [{ id: "restored" }]);
	await restoredReader.close(sourceContext);
	assert.deepEqual(
		await defaultRescaler.rescaleSubtaskStates(
			1,
			1,
			new Map([[undefined, restoredCheckpoint]]),
			sourceContext,
		),
		new Map([[undefined, restoredCheckpoint]]),
	);
});

test("split source readers accept async iterable output and report missing alignment controls", async () => {
	const asyncObserved = events();
	const asyncSource = toParallelCheckpointableSource(
		makeSplitSource(asyncObserved, { asyncRead: true }),
	);
	const asyncReader = (
		await asyncSource.createSubtaskSources(1, context(), [undefined])
	)[0];
	assert.ok(asyncReader);
	assert.deepEqual(
		await collect(await asyncReader.openWithCheckpoints(context())),
		[
			{ kind: "record", value: "row", splitId: "first" },
			{ kind: "watermark", timestamp: 10, splitId: "first" },
		],
	);

	const control = new SourceReaderControlRouter();
	const source = toParallelCheckpointableSource(
		makeSplitSource(events(), {
			omitPauseOrResumeSplits: true,
		}),
	);
	await source.createSubtaskSources(
		1,
		context({ sourceReaderControl: control }),
		[undefined],
	);
	await assert.rejects(
		control.pauseOrResumeSplits(8, 0, ["first"], []),
		/must implement pauseOrResumeSplits/u,
	);
});

test("held assignment failures reach completion without another barrier", async () => {
	let coordinator;
	const failure = new Error("split rejected");
	const source = toParallelCheckpointableSource({
		createEnumerator: () => ({
			start(c) {
				coordinator = c;
			},
			snapshotState() {
				return {};
			},
		}),
		createReader: () => ({
			restoreState() {},
			read() {
				return [];
			},
			snapshotState() {
				return [];
			},
			async addSplits() {
				throw failure;
			},
			notifyNoMoreSplits() {},
		}),
	});
	const failures = [];
	const ctx = context({
		checkpointingEnabled: true,
		failSource: (error) => failures.push(error),
	});
	const [first, second] = await source.createSubtaskSources(2, ctx, [
		undefined,
		undefined,
	]);
	await first.snapshotState(ctx, 1n);
	await coordinator.assignSplit(1, { id: "held" });
	await coordinator.signalNoMoreSplits(1);
	await second.snapshotState(ctx, 1n);
	await first.close(ctx);
	await assert.rejects(second.close(ctx), (error) => error === failure);
	assert.deepEqual(failures, [failure]);
});
