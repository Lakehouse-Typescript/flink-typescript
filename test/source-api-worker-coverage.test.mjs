import assert from "node:assert/strict";
import test from "node:test";
import { toParallelCheckpointableSource } from "../dist/stream/source-api.js";

function context(overrides = {}) {
	return {
		executionId: "split-worker",
		jobName: "split-worker",
		signal: new AbortController().signal,
		restoredState: new Map(),
		operatorId: 8,
		...overrides,
	};
}

function schedule() {
	return {
		tasks: [
			{ kind: "operator", id: 8, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 8, subtaskIndex: 1, workerId: "worker-1" },
		],
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
	};
}

function mockRuntime(workerIndex, calls) {
	const runtime = {
		workerIndex,
		workerCount: 2,
		workerId: `worker-${workerIndex}`,
		schedule: schedule(),
		exchange: {
			registerSourceEnumerator(_sourceId, handler) {
				calls.enumerator = handler;
				return () => {
					calls.enumeratorUnregistered = true;
				};
			},
			registerSourceReaderFinished(_sourceId, handler) {
				calls.readerFinished = handler;
				return () => {
					calls.finishedUnregistered = true;
				};
			},
			registerSourceReader(_sourceId, _subtaskIndex, handler) {
				calls.readerAction = handler;
				return () => {
					calls.readerUnregistered = true;
				};
			},
			async registerSourceReaderAtEnumerator(...args) {
				calls.registeredAtEnumerator = args;
			},
			async requestSourceSplit(...args) {
				calls.remoteSplitRequest = args;
			},
			async sendSourceEventToEnumerator(...args) {
				calls.remoteSourceEvent = args;
			},
			async requestSourceReaderControl(...args) {
				calls.remoteControlRequest = args;
			},
			async assignSourceSplit(...args) {
				calls.remoteAssignments ??= [];
				calls.remoteAssignments.push(args);
			},
			async sendSourceEventToReader(...args) {
				calls.remoteReaderEvent = args;
			},
			async reportSourceReaderFinished(...args) {
				calls.remoteFinished = args;
			},
		},
	};
	return runtime;
}

function controlRouter(calls) {
	return {
		registerReader(sourceId, subtaskIndex, handler) {
			calls.controlHandler = handler;
			calls.registeredControl = [sourceId, subtaskIndex];
			return () => {
				calls.controlUnregistered = true;
			};
		},
		async pauseOrResumeSplits(...args) {
			calls.routedControl = args;
		},
	};
}

function splitSource(calls, options = {}) {
	return {
		async createEnumerator(_context, restoredState) {
			calls.restoredEnumeratorState = restoredState;
			return {
				async start(enumeratorContext) {
					calls.enumeratorContext = enumeratorContext;
					await enumeratorContext.assignSplit(0, { id: "local" });
					await enumeratorContext.assignSplit(1, { id: "remote" });
					await enumeratorContext.signalNoMoreSplits(0);
					await enumeratorContext.signalNoMoreSplits(1);
					await enumeratorContext.sendEventToSourceReader(0, { to: "local" });
					await enumeratorContext.sendEventToSourceReader(1, { to: "remote" });
				},
				addReader(subtaskIndex) {
					calls.addedReaders.push(subtaskIndex);
					if (options.failAddReader === subtaskIndex)
						throw new Error("reader registration failed");
				},
				async handleSplitRequest(subtaskIndex, workerId) {
					calls.splitRequests.push([subtaskIndex, workerId]);
				},
				handleSourceEvent(subtaskIndex, event) {
					calls.enumeratorEvents.push([subtaskIndex, event]);
				},
				snapshotState(_context, checkpointId) {
					return { checkpointId };
				},
				notifyCheckpointComplete(id) {
					calls.enumeratorCompleted.push(id);
				},
				notifyCheckpointAborted(id) {
					calls.enumeratorAborted.push(id);
				},
				close() {
					calls.enumeratorClosed += 1;
				},
			};
		},
		async createReader(readerContext) {
			calls.readerContexts.push(readerContext);
			return {
				async start(current) {
					calls.readerStarted.push(current.subtaskIndex);
					await current.requestSplit();
					await current.sendSourceEventToCoordinator({
						from: current.subtaskIndex,
					});
				},
				addSplits(splits) {
					calls.localSplits.push(...splits);
				},
				notifyNoMoreSplits() {
					calls.noMore += 1;
				},
				handleSourceEvent(event) {
					calls.readerEvents.push(event);
				},
				pauseOrResumeSplits(paused, resumed) {
					calls.readerControls.push([paused, resumed]);
				},
				read() {
					return [{ kind: "record", value: readerContext.subtaskIndex }];
				},
				snapshotState(_context, id) {
					return [{ id }];
				},
				restoreState(splits) {
					calls.restoredSplits = splits;
				},
				notifyCheckpointComplete(id) {
					calls.readerCompleted.push(id);
				},
				notifyCheckpointAborted(id) {
					calls.readerAborted.push(id);
				},
				close() {
					calls.readerClosed += 1;
				},
			};
		},
	};
}

function sequenced(sequence, action) {
	return {
		kind: "event",
		event: { __flinkTsSplitAction: { sequence, action } },
	};
}

function calls() {
	return {
		addedReaders: [],
		splitRequests: [],
		enumeratorEvents: [],
		readerContexts: [],
		remoteAssignments: [],
		readerStarted: [],
		localSplits: [],
		noMore: 0,
		readerEvents: [],
		readerControls: [],
		enumeratorCompleted: [],
		enumeratorAborted: [],
		readerCompleted: [],
		readerAborted: [],
		readerClosed: 0,
		enumeratorClosed: 0,
	};
}

test("worker-zero split source schedules remote work and coordinates reader actions", async () => {
	const observed = calls();
	const runtime = mockRuntime(0, observed);
	const adapted = toParallelCheckpointableSource(splitSource(observed));
	const sourceContext = context({
		workerRuntime: runtime,
		sourceReaderControl: controlRouter(observed),
	});
	const [readerSource, emptySource] = await adapted.createSubtaskSources(
		2,
		sourceContext,
		[undefined, undefined],
	);
	assert.equal(typeof readerSource.openWithCheckpoints, "function");
	assert.equal(typeof emptySource.open, "function");
	assert.deepEqual(observed.localSplits, [{ id: "local" }]);
	// Remote actions carry their per-reader sequence in a runtime envelope.
	assert.deepEqual(
		observed.remoteAssignments.map((args) => args.slice(0, 4)),
		[
			[8, 1, 1, sequenced(1, { kind: "assign", split: { id: "remote" } })],
			[8, 1, 1, sequenced(2, { kind: "no-more" })],
			[8, 1, 1, sequenced(3, { kind: "event", event: { to: "remote" } })],
		],
	);
	assert.ok(
		observed.remoteAssignments.every(
			(args) => args[4] === sourceContext.signal,
		),
	);
	assert.deepEqual(observed.readerEvents, [{ to: "local" }]);
	assert.deepEqual(observed.addedReaders, [0]);
	assert.deepEqual(
		observed.enumeratorContext.registeredReaders(),
		new Map([[0, { subtaskIndex: 0, workerId: "worker-0" }]]),
	);

	await observed.enumerator(1, {
		kind: "reader-registered",
		workerId: "worker-1",
	});
	await observed.enumerator(1, {
		kind: "reader-registered",
		workerId: "worker-1",
	});
	assert.deepEqual(observed.addedReaders, [0, 1]);
	await observed.enumerator(1, {
		kind: "split-request",
		requesterWorkerId: "worker-1",
	});
	await observed.enumerator(1, {
		kind: "event",
		event: { kind: "reader-ready" },
	});
	await observed.enumerator(1, {
		kind: "reader-control",
		splitsToPause: ["p"],
		splitsToResume: ["r"],
	});
	assert.deepEqual(observed.splitRequests, [
		[0, "worker-0"],
		[1, "worker-1"],
	]);
	assert.deepEqual(observed.enumeratorEvents, [
		[0, { from: 0 }],
		[1, { kind: "reader-ready" }],
	]);
	assert.deepEqual(observed.routedControl, [
		8,
		1,
		["p"],
		["r"],
		sourceContext.signal,
	]);
	await observed.enumerator(9, { kind: "event", event: {} });

	const input = await readerSource.openWithCheckpoints(sourceContext);
	const records = [];
	for await (const item of input) records.push(item);
	assert.deepEqual(records, [{ kind: "record", value: 0 }]);
	assert.deepEqual(await readerSource.snapshotState(sourceContext, 5n), {
		version: 1,
		readerState: [{ id: 5n }],
		appliedAction: 3,
		enumeratorState: { checkpointId: 5n },
	});
	await readerSource.notifyCheckpointComplete(5n);
	await readerSource.notifyCheckpointAborted(6n);
	await readerSource.close(sourceContext);
	await observed.readerFinished(1);
	assert.deepEqual(observed.enumeratorCompleted, [5n]);
	assert.deepEqual(observed.enumeratorAborted, [6n]);
	assert.equal(observed.readerClosed, 1);
	assert.equal(observed.enumeratorClosed, 1);
	assert.equal(observed.enumeratorUnregistered, true);
	assert.equal(observed.finishedUnregistered, true);
	await assert.rejects(
		observed.enumeratorContext.assignSplit(9, {}),
		/invalid source reader/u,
	);
});

test("remote split readers register with the leader and apply relayed actions", async () => {
	const observed = calls();
	const runtime = mockRuntime(1, observed);
	const adapted = toParallelCheckpointableSource(splitSource(observed));
	const sourceContext = context({
		workerRuntime: runtime,
		sourceReaderControl: controlRouter(observed),
	});
	const [emptySource, readerSource] = await adapted.createSubtaskSources(
		2,
		sourceContext,
		[undefined, undefined],
	);
	assert.deepEqual(observed.registeredAtEnumerator, [
		8,
		1,
		"worker-1",
		sourceContext.signal,
	]);
	assert.deepEqual(observed.remoteSplitRequest, [
		8,
		1,
		sourceContext.signal,
		"worker-1",
	]);
	assert.deepEqual(observed.remoteSourceEvent, [
		8,
		1,
		{ from: 1 },
		sourceContext.signal,
	]);
	assert.equal(typeof emptySource.open, "function");
	assert.equal(observed.enumeratorContext, undefined);

	await observed.readerAction(
		sequenced(1, { kind: "assign", split: "split-a" }),
	);
	await observed.readerAction({ kind: "assign", split: "unsequenced" });
	await observed.readerAction(sequenced(2, { kind: "no-more" }));
	await assert.rejects(
		observed.readerAction(sequenced(2, { kind: "no-more" })),
		/delivered twice/u,
	);
	await assert.rejects(
		observed.readerAction({
			kind: "event",
			event: { __flinkTsSplitAction: { sequence: 0 } },
		}),
		/Invalid split source action/u,
	);
	await observed.readerAction({ kind: "event", event: { type: "wake" } });
	await observed.readerAction({
		kind: "pause-resume",
		splitsToPause: ["a"],
		splitsToResume: ["b"],
	});
	assert.deepEqual(observed.localSplits, ["split-a", "unsequenced"]);
	assert.equal(observed.noMore, 1);
	assert.deepEqual(observed.readerEvents, [{ type: "wake" }]);
	assert.deepEqual(observed.readerControls, [[["a"], ["b"]]]);

	const values = [];
	for await (const item of await readerSource.openWithCheckpoints(
		sourceContext,
	))
		values.push(item);
	assert.deepEqual(values, [{ kind: "record", value: 1 }]);
	await readerSource.close(sourceContext);
	assert.deepEqual(observed.remoteFinished, [8, 1]);
	assert.equal(observed.readerUnregistered, true);
	assert.equal(observed.controlUnregistered, true);
});

test("leader source reports unsupported split requests and reader controls", async () => {
	const observed = calls();
	const runtime = mockRuntime(0, observed);
	const source = {
		async createEnumerator() {
			return { async start() {} };
		},
		async createReader() {
			return {
				async start() {},
				async restoreState() {},
				addSplits() {},
				async read() {
					return [];
				},
			};
		},
	};
	const adapted = toParallelCheckpointableSource(source);
	const sourceContext = context({ workerRuntime: runtime });
	const [localReader] = await adapted.createSubtaskSources(2, sourceContext, [
		undefined,
		undefined,
	]);

	await assert.rejects(
		observed.enumerator(1, {
			kind: "split-request",
			requesterWorkerId: "worker-1",
		}),
		/cannot handle split requests/u,
	);
	await assert.rejects(
		observed.enumerator(1, {
			kind: "reader-control",
			splitsToPause: [],
			splitsToResume: [],
		}),
		/Source reader control runtime is unavailable/u,
	);
	await localReader.close(sourceContext);
	await observed.readerFinished(1);
});

test("split source cleanup covers missing handlers, invalid registrations, and startup failures", async () => {
	const baseContext = context();
	const noEnumerator = {
		async createEnumerator() {
			return { async start() {} };
		},
		async createReader(readerContext) {
			return {
				async start() {
					await readerContext.requestSplit();
				},
				async restoreState() {},
				async close() {},
			};
		},
	};
	await assert.rejects(
		toParallelCheckpointableSource(noEnumerator).createSubtaskSources(
			1,
			baseContext,
			[undefined],
		),
		/cannot handle split requests/u,
	);

	const failedStartCalls = calls();
	const failedStart = splitSource(failedStartCalls);
	failedStart.createEnumerator = async () => ({
		async start() {
			throw new Error("enumerator start failed");
		},
		close() {
			failedStartCalls.enumeratorClosed += 1;
		},
	});
	await assert.rejects(
		toParallelCheckpointableSource(failedStart).createSubtaskSources(
			1,
			baseContext,
			[undefined],
		),
		/enumerator start failed/u,
	);
	assert.equal(failedStartCalls.enumeratorClosed, 1);
	assert.equal(failedStartCalls.readerClosed, 1);

	const readerStartCalls = calls();
	const failedReaderStart = splitSource(readerStartCalls);
	failedReaderStart.createEnumerator = async () => ({
		async start() {},
		close() {
			readerStartCalls.enumeratorClosed += 1;
		},
	});
	const createReader = failedReaderStart.createReader;
	failedReaderStart.createReader = async (readerContext) => {
		const reader = await createReader(readerContext);
		reader.start = async () => {
			throw new Error("reader start failed");
		};
		return reader;
	};
	await assert.rejects(
		toParallelCheckpointableSource(failedReaderStart).createSubtaskSources(
			1,
			baseContext,
			[undefined],
		),
		/reader start failed/u,
	);
	assert.equal(readerStartCalls.readerClosed, 1);
	assert.equal(readerStartCalls.enumeratorClosed, 1);

	const failedRegistrationCalls = calls();
	const failedRegistration = splitSource(failedRegistrationCalls, {
		failAddReader: 1,
	});
	const registrationRuntime = mockRuntime(0, failedRegistrationCalls);
	const registrationContext = context({ workerRuntime: registrationRuntime });
	const sources = await toParallelCheckpointableSource(
		failedRegistration,
	).createSubtaskSources(2, registrationContext, [undefined, undefined]);
	await assert.rejects(
		failedRegistrationCalls.enumerator(1, {
			kind: "reader-registered",
			workerId: "worker-1",
		}),
		/registration failed/u,
	);
	assert.equal(
		failedRegistrationCalls.enumeratorContext.registeredReaders().has(1),
		false,
	);
	await Promise.all(
		sources.map((source) => source.close?.(registrationContext)),
	);

	const remoteCleanupCalls = calls();
	const remoteFailure = splitSource(remoteCleanupCalls);
	const createRemoteReader = remoteFailure.createReader;
	remoteFailure.createReader = async (readerContext) => {
		const reader = await createRemoteReader(readerContext);
		reader.start = async () => {
			throw new Error("remote reader start failed");
		};
		return reader;
	};
	const remoteRuntime = mockRuntime(1, remoteCleanupCalls);
	const remoteContext = context({
		workerRuntime: remoteRuntime,
		sourceReaderControl: controlRouter(remoteCleanupCalls),
	});
	await assert.rejects(
		toParallelCheckpointableSource(remoteFailure).createSubtaskSources(
			2,
			remoteContext,
			[undefined, undefined],
		),
		/remote reader start failed/u,
	);
	assert.equal(remoteCleanupCalls.readerUnregistered, true);
	assert.equal(remoteCleanupCalls.controlUnregistered, true);
});

test("split source registration rollback and remote control failures are explicit", async () => {
	const registered = [];
	let secondReaderRegistration = 0;
	const source = {
		async createEnumerator() {
			return {
				async start(enumeratorContext) {
					registered.context = enumeratorContext;
				},
				addReader(subtaskIndex) {
					if (subtaskIndex === 1 && ++secondReaderRegistration === 2) {
						throw new Error("reader moved unsuccessfully");
					}
				},
			};
		},
		async createReader() {
			return {
				async restoreState() {},
				async addSplits(splits) {
					registered.splits = [...(registered.splits ?? []), ...splits];
				},
				async read() {
					return [];
				},
				async snapshotState() {
					return [];
				},
			};
		},
	};
	const runtime = mockRuntime(0, registered);
	const adapted = toParallelCheckpointableSource(source);
	const [localSource, remoteSource] = await adapted.createSubtaskSources(
		2,
		context({ workerRuntime: runtime }),
		[undefined, undefined],
	);
	await registered.enumerator(1, {
		kind: "reader-registered",
		workerId: "worker-a",
	});
	await assert.rejects(
		registered.enumerator(1, {
			kind: "reader-registered",
			workerId: "worker-b",
		}),
		/reader moved unsuccessfully/u,
	);
	assert.deepEqual(registered.context.registeredReaders().get(1), {
		subtaskIndex: 1,
		workerId: "worker-a",
	});
	await assert.rejects(
		registered.enumerator(1, {
			kind: "reader-control",
			splitsToPause: [],
			splitsToResume: [],
		}),
		/control runtime is unavailable/u,
	);
	await localSource.close?.(context());
	await remoteSource.close?.(context());

	const noPause = splitSource(calls());
	const createReader = noPause.createReader;
	noPause.createReader = async (readerContext) => {
		const reader = await createReader(readerContext);
		delete reader.pauseOrResumeSplits;
		return reader;
	};
	const remoteCalls = calls();
	const remoteRuntime = mockRuntime(1, remoteCalls);
	const [emptySource, remoteReader] = await toParallelCheckpointableSource(
		noPause,
	).createSubtaskSources(2, context({ workerRuntime: remoteRuntime }), [
		undefined,
		undefined,
	]);
	await assert.rejects(
		remoteCalls.readerAction({
			kind: "pause-resume",
			splitsToPause: ["x"],
			splitsToResume: [],
		}),
		/must implement pauseOrResumeSplits/u,
	);
	await emptySource.close?.(context());
	await remoteReader.close?.(context());
});

test("split enumerator actions reject missing readers and incomplete worker schedules", async () => {
	const makeActionSource = (action) => ({
		async createEnumerator() {
			return {
				async start(enumeratorContext) {
					await enumeratorContext[action](
						1,
						...(action === "sendEventToSourceReader"
							? [{ wake: true }]
							: ["split"]),
					);
				},
			};
		},
		async createReader() {
			return {
				async restoreState() {},
				async addSplits() {},
				async read() {
					return [];
				},
				async snapshotState() {
					return [];
				},
			};
		},
	});
	for (const action of [
		"assignSplit",
		"signalNoMoreSplits",
		"sendEventToSourceReader",
	]) {
		const runtime = mockRuntime(0, {});
		runtime.workerCount = 1;
		runtime.exchange.workerCount = 1;
		runtime.schedule = {
			workerLoads: [{ workerId: "worker-0" }],
			tasks: [
				{ kind: "operator", id: 8, subtaskIndex: 0, workerId: "worker-0" },
			],
		};
		await assert.rejects(
			toParallelCheckpointableSource(
				makeActionSource(action),
			).createSubtaskSources(2, context({ workerRuntime: runtime }), [
				undefined,
				undefined,
			]),
			/not available/u,
		);
	}

	const incomplete = mockRuntime(0, {});
	incomplete.schedule.tasks = incomplete.schedule.tasks.filter(
		(task) => task.subtaskIndex === 0,
	);
	const missingScheduleSource = {
		async createEnumerator() {
			return {
				async start(enumeratorContext) {
					await enumeratorContext.assignSplit(1, "remote");
				},
			};
		},
		async createReader() {
			return {
				async restoreState() {},
				async addSplits() {},
				async read() {
					return [];
				},
				async snapshotState() {
					return [];
				},
			};
		},
	};
	await assert.rejects(
		toParallelCheckpointableSource(missingScheduleSource).createSubtaskSources(
			2,
			context({ workerRuntime: incomplete }),
			[undefined, undefined],
		),
		/absent from the worker schedule/u,
	);

	const unknownWorker = mockRuntime(0, {});
	unknownWorker.schedule.tasks.find(
		(task) => task.subtaskIndex === 1,
	).workerId = "missing-worker";
	unknownWorker.schedule.workerLoads = [{ workerId: "worker-0" }];
	await assert.rejects(
		toParallelCheckpointableSource(missingScheduleSource).createSubtaskSources(
			2,
			context({ workerRuntime: unknownWorker }),
			[undefined, undefined],
		),
		/unknown worker/u,
	);
});
