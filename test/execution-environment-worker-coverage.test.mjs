import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";
import { mergeStreamElements } from "../dist/stream/async-iterable.js";
import { MapStateDescriptor } from "../dist/stream/managed-state.js";
import { checkpointTriggerContext } from "../dist/stream/checkpoint-triggers.js";

class AsyncQueue {
	values = [];
	readers = [];
	closed = false;
	failed = false;
	failure;

	[Symbol.asyncIterator]() {
		return this;
	}

	push(value) {
		if (this.closed) return;
		const reader = this.readers.shift();
		if (reader) reader.resolve({ value, done: false });
		else this.values.push(value);
	}

	end(error) {
		if (this.closed) return;
		this.closed = true;
		this.failed = error !== undefined;
		this.failure = error;
		for (const reader of this.readers.splice(0)) {
			if (this.failed) {
				reader.reject(error);
			} else {
				reader.resolve({ value: undefined, done: true });
			}
		}
	}

	next() {
		if (this.values.length)
			return Promise.resolve({ value: this.values.shift(), done: false });
		if (this.closed)
			return this.failed
				? Promise.reject(this.failure)
				: Promise.resolve({ value: undefined, done: true });
		return new Promise((resolve, reject) =>
			this.readers.push({ resolve, reject }),
		);
	}
}

class ExchangeNetwork {
	channels = new Map();
	producers = [];

	channel(exchangeId, sourceWorker, targetWorker, targetSubtask) {
		const key = `${exchangeId}:${sourceWorker}:${targetWorker}:${targetSubtask}`;
		let channel = this.channels.get(key);
		if (!channel) {
			channel = new AsyncQueue();
			this.channels.set(key, channel);
		}
		return channel;
	}
}

function schedule(workerCount = 2) {
	return {
		workerLoads: Array.from({ length: workerCount }, (_, workerIndex) => ({
			workerId: `worker-${workerIndex}`,
		})),
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 2, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 2, subtaskIndex: 1, workerId: "worker-1" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-1" },
		],
	};
}

function groupSchedule(workerCount) {
	return {
		workerLoads: Array.from({ length: workerCount }, (_, workerIndex) => ({
			workerId: `worker-${workerIndex}`,
		})),
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
		],
	};
}

function parallelSinkGroupSchedule(workerCount) {
	return {
		workerLoads: Array.from({ length: workerCount }, (_, workerIndex) => ({
			workerId: `worker-${workerIndex}`,
		})),
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 1, workerId: "worker-0" },
		],
	};
}

function workerRuntime(workerIndex, network, taskSchedule, workerCount = 2) {
	return {
		workerIndex,
		workerCount,
		workerId: `worker-${workerIndex}`,
		schedule: taskSchedule,
		checkpoints: {
			workerIndex,
			workerCount,
			registerTriggerHandler() {},
			async registerCompleteHandler() {},
			async registerAbortHandler() {},
		},
		exchange: {
			workerIndex,
			workerCount,
			input(exchangeId, targetSubtask, producers) {
				return mergeStreamElements(
					producers.map(({ workerIndex: sourceWorker }) =>
						network.channel(
							exchangeId,
							sourceWorker,
							workerIndex,
							targetSubtask,
						),
					),
				);
			},
			async send(
				exchangeId,
				_sourceSubtask,
				targetWorker,
				targetSubtask,
				element,
			) {
				network
					.channel(exchangeId, workerIndex, targetWorker, targetSubtask)
					.push(element);
			},
			async sendBatch(
				exchangeId,
				_sourceSubtask,
				targetWorker,
				targetSubtask,
				elements,
			) {
				const channel = network.channel(
					exchangeId,
					workerIndex,
					targetWorker,
					targetSubtask,
				);
				for (const element of elements) channel.push(element);
			},
			async end(exchangeId, _sourceSubtask, targetWorker, targetSubtask) {
				network
					.channel(exchangeId, workerIndex, targetWorker, targetSubtask)
					.end();
			},
			async fail(
				exchangeId,
				_sourceSubtask,
				targetWorker,
				targetSubtask,
				error,
			) {
				network
					.channel(exchangeId, workerIndex, targetWorker, targetSubtask)
					.end(error);
			},
			trackExchange(promise) {
				network.producers.push(promise);
			},
			async waitForExchanges() {
				await Promise.all(network.producers);
			},
		},
	};
}

function coordinatorOnlyRuntime(network, taskSchedule, hooks = {}) {
	const runtime = workerRuntime(0, network, taskSchedule, 2);
	const input = runtime.exchange.input.bind(runtime.exchange);
	runtime.exchange.input = (exchangeId, targetSubtask, producers) => {
		for (const producer of producers) {
			if (producer.workerIndex !== 0) {
				network
					.channel(exchangeId, producer.workerIndex, 0, targetSubtask)
					.end();
			}
		}
		return input(exchangeId, targetSubtask, producers);
	};
	runtime.checkpoints = groupCheckpointRuntime(0, 2, hooks);
	return runtime;
}

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

function groupCheckpointRuntime(workerIndex, workerCount, hooks = {}) {
	let acknowledger;
	let sinkFinisher;
	let committer;
	return {
		workerIndex,
		workerCount,
		async publishSnapshot() {},
		async waitForSnapshot() {
			return undefined;
		},
		async broadcastTrigger(checkpointId) {
			await hooks.broadcastTrigger?.(checkpointId);
		},
		async broadcastComplete(checkpointId) {
			await hooks.broadcastComplete?.(checkpointId);
		},
		async broadcastAborted(checkpointId) {
			await hooks.broadcastAborted?.(checkpointId);
		},
		async broadcastRecovered() {},
		async waitForRecovery() {},
		registerTriggerHandler() {},
		async registerCompleteHandler() {},
		async registerAbortHandler() {},
		async acknowledge(...args) {
			await acknowledger(...args);
		},
		registerAcknowledger(handler) {
			acknowledger = handler;
			hooks.registerAcknowledger?.(handler);
		},
		async finishSink(sinkId) {
			sinkFinisher(sinkId);
		},
		registerSinkFinisher(handler) {
			sinkFinisher = handler;
		},
		async commitSink(ownerWorkerIndex, ...args) {
			assert.equal(ownerWorkerIndex, workerIndex);
			return committer(...args);
		},
		registerCommitter(handler) {
			committer = handler;
			hooks.registerCommitter?.(handler);
		},
		registerWatermarkAlignmentHandler(handler) {
			hooks.registerWatermarkAlignmentHandler?.(handler);
		},
		reportWatermark(participantId, watermark) {
			return hooks.reportWatermark?.(participantId, watermark);
		},
		reportStatus(participantId, status) {
			return hooks.reportStatus?.(participantId, status);
		},
		finish(participantId) {
			return hooks.finish?.(participantId);
		},
		async waitUntilAllowed(participantId, signal) {
			await hooks.waitUntilAllowed?.(participantId, signal);
		},
		async getAlignmentState(participantId, signal) {
			return (
				hooks.getAlignmentState?.(participantId, signal) ?? {
					alignedWatermark: undefined,
					maxAllowedDriftMs: 0,
				}
			);
		},
		async handleMessage() {},
		close() {},
		async awaitWorkerGroupCompletion(signal) {
			await hooks.awaitWorkerGroupCompletion?.(signal);
		},
	};
}

function buildEnvironment() {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements(1, 2, 3)
		.map((value) => value * 10)
		.setParallelism(2)
		.sinkTo(collectSink());
	return environment;
}

test("distributed execution schedules parallel operators and routes records to sink owners", async () => {
	const network = new ExchangeNetwork();
	const taskSchedule = schedule();
	const [worker0, worker1] = await Promise.all(
		[0, 1].map((workerIndex) =>
			buildEnvironment().execute("distributed-coverage", {
				workerRuntime: workerRuntime(workerIndex, network, taskSchedule),
			}),
		),
	);
	assert.ok(worker0);
	assert.ok(worker1);
	assert.deepEqual(worker0.sinks, []);
	assert.deepEqual(
		worker1.sinks[0]?.value.map(({ value }) => value).sort(),
		[10, 20, 30],
	);
	assert.equal(worker0.executionId, "distributed-coverage-1-worker-0");
	assert.equal(worker1.executionId, "distributed-coverage-1-worker-1");
	assert.equal(network.producers.length, 4);
	assert.ok([...network.channels.values()].every((channel) => channel.closed));
});

test("distributed keyed operators route records to their key-group workers", async () => {
	const network = new ExchangeNetwork();
	const taskSchedule = schedule();
	const createEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment
			.fromElements(
				{ key: "a", amount: 2 },
				{ key: "b", amount: 5 },
				{ key: "a", amount: 3 },
			)
			.keyBy(({ key }) => key)
			.setParallelism(2)
			.reduce((previous, current) => ({
				key: previous.key,
				amount: previous.amount + current.amount,
			}))
			.sinkTo(collectSink());
		return environment;
	};
	const results = await Promise.all(
		[0, 1].map((workerIndex) =>
			createEnvironment().execute("distributed-keyed-coverage", {
				workerRuntime: workerRuntime(workerIndex, network, taskSchedule),
			}),
		),
	);
	const sinks = results.flatMap(({ sinks: values }) => values);
	assert.equal(sinks.length, 1);
	assert.deepEqual(
		sinks[0].value
			.map(({ value }) => value)
			.sort((left, right) => left.key.localeCompare(right.key)),
		[
			{ key: "a", amount: 2 },
			{ key: "a", amount: 5 },
			{ key: "b", amount: 5 },
		],
	);
	assert.ok([...network.channels.values()].every((channel) => channel.closed));
});

test("worker-group checkpoints commit on the owner and remap pending commits after rescaling", async () => {
	const storage = new MemoryCheckpointStorage();
	const commits = [];
	const makeEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(60_000, { storage });
		environment.fromElements("row").sinkTo(
			{
				name: "grouped-sink",
				stateKey: "sink:grouped",
				async write(records) {
					const values = [];
					for await (const record of records) values.push(record.value);
					return values;
				},
				async prepareCheckpoint(barrier) {
					return { token: `checkpoint-${barrier.checkpointId}` };
				},
				async commitCheckpoint(barrier, committable, context) {
					commits.push({
						checkpointId: barrier.checkpointId,
						committable,
						hasPendingCheckpointCommit:
							context.hasPendingCheckpointCommit ?? false,
					});
					return { lastCheckpointId: barrier.checkpointId };
				},
			},
			"grouped-sink",
		);
		return environment;
	};
	const execute = async (workerCount) => {
		const network = new ExchangeNetwork();
		const taskSchedule = groupSchedule(workerCount);
		const results = await Promise.all(
			Array.from({ length: workerCount }, (_, workerIndex) => {
				const runtime = workerRuntime(
					workerIndex,
					network,
					taskSchedule,
					workerCount,
				);
				runtime.checkpoints = groupCheckpointRuntime(workerIndex, workerCount);
				return makeEnvironment().execute("group-checkpointing", {
					workerRuntime: runtime,
				});
			}),
		);
		return results[0];
	};

	const first = await execute(2);
	assert.deepEqual(first.sinks[0]?.value, ["row"]);
	assert.deepEqual(
		commits.map(({ checkpointId }) => checkpointId),
		[1n],
	);
	const saved = await storage.load("group-checkpointing");
	assert.equal(saved?.workerGroupWorkerCount, 2);
	assert.equal(saved?.pendingSinkCommits.size, 0);
	await storage.save({
		...saved,
		pendingSinkCommits: new Map([[2, { token: "replayed-commit" }]]),
	});

	const second = await execute(3);
	assert.deepEqual(second.sinks[0]?.value, []);
	assert.deepEqual(commits.slice(1), [
		{
			checkpointId: 1n,
			committable: { token: "replayed-commit" },
			hasPendingCheckpointCommit: true,
		},
		{
			checkpointId: 2n,
			committable: { token: "checkpoint-2" },
			hasPendingCheckpointCommit: false,
		},
	]);
	const rescaled = await storage.load("group-checkpointing");
	assert.equal(rescaled?.workerGroupWorkerCount, 3);
	assert.equal(rescaled?.pendingSinkCommits.size, 0);

	await storage.save({
		...saved,
		workerGroupWorkerCount: undefined,
		pendingSinkCommits: new Map([[1, { token: "legacy-local-commit" }]]),
	});
	const legacyLocal = await execute(3);
	assert.deepEqual(legacyLocal.sinks[0]?.value, []);
	assert.deepEqual(
		commits.findLast(
			({ committable }) => committable?.token === "legacy-local-commit",
		),
		{
			checkpointId: 1n,
			committable: { token: "legacy-local-commit" },
			hasPendingCheckpointCommit: true,
		},
	);

	await storage.save({
		...saved,
		workerGroupWorkerCount: 2,
		pendingSinkCommits: new Map([
			[2, { token: "first-owner" }],
			[3, { token: "second-owner" }],
		]),
	});
	const invalidRuntime = workerRuntime(
		0,
		new ExchangeNetwork(),
		groupSchedule(3),
		3,
	);
	invalidRuntime.checkpoints = groupCheckpointRuntime(0, 3);
	await assert.rejects(
		makeEnvironment().execute("group-checkpointing", {
			workerRuntime: invalidRuntime,
		}),
		/ambiguous pending commits/u,
	);
});

test("worker-group checkpoints remap parallel writer committables across worker-count changes", async () => {
	const storage = new MemoryCheckpointStorage();
	const commits = [];
	const makeEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(60_000, { storage });
		environment
			.fromElements("one", "two")
			.sinkTo({
				name: "parallel-group-sink",
				stateKey: "sink:parallel-group",
				createWriter(context) {
					const writerIndex = context.subtaskIndex;
					return {
						async write(records) {
							const values = [];
							for await (const record of records) values.push(record.value);
							return values;
						},
						prepareCheckpoint(barrier) {
							return { writerIndex, checkpointId: barrier.checkpointId };
						},
						commitCheckpoint(barrier, committable, writerContext) {
							commits.push({
								checkpointId: barrier.checkpointId,
								writerIndex,
								committable,
								pending: writerContext.hasPendingCheckpointCommit ?? false,
							});
							return { writerIndex, committed: barrier.checkpointId };
						},
					};
				},
			})
			.setParallelism(2);
		return environment;
	};
	const execute = async (workerCount) => {
		const network = new ExchangeNetwork();
		const taskSchedule = parallelSinkGroupSchedule(workerCount);
		const results = await Promise.all(
			Array.from({ length: workerCount }, (_, workerIndex) => {
				const runtime = workerRuntime(
					workerIndex,
					network,
					taskSchedule,
					workerCount,
				);
				runtime.checkpoints = groupCheckpointRuntime(workerIndex, workerCount);
				return makeEnvironment().execute("parallel-group-checkpoints", {
					workerRuntime: runtime,
				});
			}),
		);
		return results[0];
	};

	const first = await execute(2);
	assert.deepEqual(first.sinks[0]?.value.flat().sort(), ["one", "two"]);
	const saved = await storage.load("parallel-group-checkpoints");
	assert.equal(saved?.workerGroupWorkerCount, 2);
	await storage.save({
		...saved,
		pendingSinkCommits: new Map([
			[
				2,
				{
					writers: new Map([
						[0, { writerIndex: 0, checkpointId: 1n }],
						[1, { writerIndex: 1, checkpointId: 1n }],
					]),
				},
			],
		]),
	});

	const second = await execute(3);
	assert.deepEqual(second.sinks[0]?.value, [[], []]);
	assert.deepEqual(
		commits.slice(2).map(({ checkpointId, writerIndex, pending }) => ({
			checkpointId,
			writerIndex,
			pending,
		})),
		[
			{ checkpointId: 1n, writerIndex: 0, pending: true },
			{ checkpointId: 1n, writerIndex: 1, pending: true },
			{ checkpointId: 2n, writerIndex: 0, pending: false },
			{ checkpointId: 2n, writerIndex: 1, pending: false },
		],
	);
	const recovered = await storage.load("parallel-group-checkpoints");
	assert.equal(recovered?.workerGroupWorkerCount, 3);
	assert.equal(recovered?.pendingSinkCommits.size, 0);
});

test("worker-group checkpoint recovery rejects malformed pending sink committables", async () => {
	const storage = new MemoryCheckpointStorage();
	const makeEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(60_000, { storage });
		environment
			.fromElements("one", "two")
			.sinkTo({
				name: "parallel-recovery-sink",
				stateKey: "sink:parallel-recovery",
				createWriter(context) {
					return {
						async write(records) {
							for await (const _record of records) {
							}
						},
						prepareCheckpoint(barrier) {
							return {
								writerIndex: context.subtaskIndex,
								checkpointId: barrier.checkpointId,
							};
						},
						commitCheckpoint(barrier) {
							return {
								writerIndex: context.subtaskIndex,
								checkpointId: barrier.checkpointId,
							};
						},
					};
				},
			})
			.setParallelism(2);
		return environment;
	};

	const network = new ExchangeNetwork();
	await Promise.all(
		[0, 1].map((workerIndex) => {
			const runtime = workerRuntime(
				workerIndex,
				network,
				parallelSinkGroupSchedule(2),
			);
			runtime.checkpoints = groupCheckpointRuntime(workerIndex, 2);
			return makeEnvironment().execute("parallel-recovery", {
				workerRuntime: runtime,
			});
		}),
	);
	const saved = await storage.load("parallel-recovery");
	assert.ok(saved);

	const assertInvalidRecovery = async (
		pendingSinkCommits,
		expected,
		scheduleOverride,
	) => {
		await storage.save({
			...saved,
			workerGroupWorkerCount: 2,
			pendingSinkCommits,
		});
		const runtime = workerRuntime(
			0,
			new ExchangeNetwork(),
			scheduleOverride === undefined
				? parallelSinkGroupSchedule(3)
				: (scheduleOverride ?? undefined),
			3,
		);
		runtime.checkpoints = groupCheckpointRuntime(0, 3);
		await assert.rejects(
			makeEnvironment().execute("parallel-recovery", {
				workerRuntime: runtime,
			}),
			expected,
		);
	};

	await assertInvalidRecovery(
		new Map([[100, { writers: new Map() }]]),
		/unavailable pending sink commit/u,
	);
	await assertInvalidRecovery(new Map([[2, {}]]), /invalid committables/u);
	await assertInvalidRecovery(new Map([[2, null]]), /invalid committables/u);
	await assertInvalidRecovery(
		new Map([[2, { writers: new Map([[2, { token: "invalid-writer" }]]) }]]),
		/duplicate or invalid committables/u,
	);
	await assertInvalidRecovery(
		new Map([
			[2, { writers: new Map([[0, { token: "first" }]]) }],
			[
				3,
				{
					writers: new Map([
						[0, { token: "duplicate" }],
						[1, { token: "second" }],
					]),
				},
			],
		]),
		/duplicate or invalid committables/u,
	);
	await assertInvalidRecovery(
		new Map([[2, { writers: new Map([[0, { token: "incomplete" }]]) }]]),
		/incomplete committables/u,
	);
	const completeWriters = new Map([
		[0, { token: "first" }],
		[1, { token: "second" }],
	]);
	const completePending = new Map([[2, { writers: completeWriters }]]);
	await assertInvalidRecovery(
		completePending,
		/assigned to an unknown worker/u,
		{
			workerLoads: [
				{ workerId: "worker-0" },
				{ workerId: "worker-1" },
				{ workerId: "worker-2" },
			],
			tasks: [
				{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "missing-worker" },
			],
		},
	);
	await assertInvalidRecovery(completePending, /scheduled subtasks/u, {
		workerLoads: [
			{ workerId: "worker-0" },
			{ workerId: "worker-1" },
			{ workerId: "worker-2" },
		],
		tasks: [{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" }],
	});
});

test("worker runtime validation rejects exchange and checkpoint mismatches", async () => {
	const environment = buildEnvironment();
	const base = {
		workerIndex: 0,
		workerCount: 2,
		workerId: "worker-0",
		schedule: schedule(),
		checkpoints: { workerIndex: 0, workerCount: 2 },
		exchange: { workerIndex: 1, workerCount: 2 },
	};
	await assert.rejects(
		environment.execute("bad-exchange", { workerRuntime: base }),
		/does not match its exchange client/u,
	);
	await assert.rejects(
		environment.execute("bad-checkpoint", {
			workerRuntime: {
				...base,
				exchange: { workerIndex: 0, workerCount: 2 },
				checkpoints: { workerIndex: 1, workerCount: 2 },
			},
		}),
		/Worker checkpoint context/u,
	);
	await assert.rejects(
		environment.execute("missing-schedule", {
			workerRuntime: {
				workerIndex: 0,
				workerCount: 2,
				workerId: "worker-0",
				checkpoints: { workerIndex: 0, workerCount: 2 },
				exchange: { workerIndex: 0, workerCount: 2 },
			},
		}),
		/does not match its exchange client/u,
	);
});

test("non-coordinator workers register checkpoint notification handlers", async () => {
	const network = new ExchangeNetwork();
	const taskSchedule = schedule();
	const runtime = workerRuntime(1, network, taskSchedule);
	const notifications = [];
	runtime.checkpoints = groupCheckpointRuntime(1, 2);
	runtime.checkpoints.acknowledge = async () => {};
	runtime.checkpoints.finishSink = async () => {};
	runtime.checkpoints.registerTriggerHandler = (handler) => {
		notifications.push("trigger");
		handler(1n);
	};
	runtime.checkpoints.registerCompleteHandler = async (handler) => {
		notifications.push("complete");
		await handler(1n);
	};
	runtime.checkpoints.registerAbortHandler = async (handler) => {
		notifications.push("abort");
		await handler(2n);
	};
	const [result] = await Promise.all(
		[0, 1].map((workerIndex) => {
			const worker =
				workerIndex === 1
					? runtime
					: workerRuntime(workerIndex, network, taskSchedule);
			if (workerIndex === 0) {
				worker.checkpoints = groupCheckpointRuntime(0, 2);
			}
			const environment = buildEnvironment();
			environment.enableCheckpointing(60_000);
			return environment.execute("checkpoint-notification-handlers", {
				workerRuntime: worker,
			});
		}),
	);
	assert.ok(result);
	assert.deepEqual(notifications, ["trigger", "complete", "abort"]);
});

test("local two-input graph nodes run connected and keyed broadcast operations", async () => {
	const connected = new StreamExecutionEnvironment();
	connected
		.fromElements("left")
		.connect(connected.fromElements(3))
		.map(() => ({
			map1: (value) => `L:${value}`,
			map2: (value) => `R:${value}`,
		}))
		.sinkTo(collectSink());
	const connectedResult = await connected.execute("two-input-connected");
	assert.deepEqual(
		connectedResult.sinks[0]?.value.map(({ value }) => value).sort(),
		["L:left", "R:3"],
	);

	const broadcastEnvironment = new StreamExecutionEnvironment();
	const descriptor = new MapStateDescriptor("broadcast-config");
	broadcastEnvironment
		.fromElements({ key: "a", value: 2 })
		.keyBy((value) => value.key)
		.setParallelism(2)
		.connect(broadcastEnvironment.fromElements("active").broadcast(descriptor))
		.process(() => ({
			processElement(value, callback, output) {
				output.collect({ key: callback.getCurrentKey(), value: value.value });
			},
			processBroadcastElement(value, callback) {
				callback.getBroadcastState(descriptor).put("state", value);
			},
		}))
		.sinkTo(collectSink());
	const broadcastResult = await broadcastEnvironment.execute(
		"two-input-keyed-broadcast",
	);
	assert.deepEqual(
		broadcastResult.sinks[0]?.value.map(({ value }) => value),
		[{ key: "a", value: 2 }],
	);
});

test("keyed two-input operators reuse keys attached by the upstream exchange", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements({ key: "shared", side: "left" })
		.connect(environment.fromElements({ key: "shared", side: "right" }))
		.keyBy(
			(value) => value.key,
			(value) => value.key,
		)
		.process(() => ({
			processElement1(value, callback, output) {
				output.collect({ key: callback.getCurrentKey(), side: value.side });
			},
			processElement2(value, callback, output) {
				output.collect({ key: callback.getCurrentKey(), side: value.side });
			},
		}))
		.sinkTo(collectSink());
	const result = await environment.execute("keyed-two-input-exchange");
	assert.deepEqual(
		result.sinks[0]?.value
			.map(({ value }) => value)
			.sort((left, right) => left.side.localeCompare(right.side)),
		[
			{ key: "shared", side: "left" },
			{ key: "shared", side: "right" },
		],
	);
});

test("distributed keyed two-input operators use worker exchanges", async () => {
	const makeEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		const left = environment.fromElements({ key: "shared", side: "left" });
		const right = environment.fromElements({ key: "shared", side: "right" });
		const operatorId = environment.addTwoInputTransform(
			[left.nodeId, right.nodeId],
			"distributed-keyed-two-input",
			async function* ([first, second]) {
				for await (const record of first) yield record;
				for await (const record of second) yield record;
			},
			{
				parallelism: 2,
				inputDistributions: [
					{ kind: "keyed", keySelector: (value) => value.key },
					{ kind: "keyed", keySelector: (value) => value.key },
				],
			},
		);
		environment.stream(operatorId).sinkTo(collectSink());
		return environment;
	};
	const taskSchedule = {
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 2, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 3, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 3, subtaskIndex: 1, workerId: "worker-1" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
		],
	};
	const network = new ExchangeNetwork();
	const results = await Promise.all(
		[0, 1].map((workerIndex) =>
			makeEnvironment().execute("distributed-keyed-two-input", {
				workerRuntime: workerRuntime(workerIndex, network, taskSchedule),
			}),
		),
	);
	assert.deepEqual(
		results
			.flatMap(({ sinks }) =>
				sinks.flatMap(({ value }) => value.map(({ value: record }) => record)),
			)
			.sort((left, right) => left.side.localeCompare(right.side)),
		[
			{ key: "shared", side: "left" },
			{ key: "shared", side: "right" },
		],
	);
});

test("distributed unions route both parent streams through worker exchange", async () => {
	const makeEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment
			.fromElements("left")
			.union(environment.fromElements("right"))
			.sinkTo(collectSink());
		return environment;
	};
	const taskSchedule = {
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 2, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 3, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
		],
	};
	const network = new ExchangeNetwork();
	const results = await Promise.all(
		[0, 1].map((workerIndex) =>
			makeEnvironment().execute("distributed-union", {
				workerRuntime: workerRuntime(workerIndex, network, taskSchedule),
			}),
		),
	);
	assert.deepEqual(
		results[0]?.sinks[0]?.value.map(({ value }) => value).sort(),
		["left", "right"],
	);
	assert.deepEqual(results[1]?.sinks, []);
});

test("distributed single-subtask operators return an empty stream on other workers", async () => {
	const makeEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment
			.fromElements("value")
			.map((value) => value.toUpperCase())
			.sinkTo(collectSink());
		return environment;
	};
	const taskSchedule = {
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 2, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
		],
	};
	const network = new ExchangeNetwork();
	const results = await Promise.all(
		[0, 1].map((workerIndex) =>
			makeEnvironment().execute("distributed-single-subtask", {
				workerRuntime: workerRuntime(workerIndex, network, taskSchedule),
			}),
		),
	);
	assert.deepEqual(
		results[0]?.sinks[0]?.value.map(({ value }) => value),
		["VALUE"],
	);
	assert.deepEqual(results[1]?.sinks, []);
});

test("distributed watermark alignment registers the coordinator and waits for group completion", async () => {
	const taskSchedule = {
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 2, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 3, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
		],
	};
	const network = new ExchangeNetwork();
	let alignmentRegistrations = 0;
	let groupCompletions = 0;
	const makeEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		const strategy = WatermarkStrategy.forMonotonousTimestamps()
			.withTimestampAssigner((value) => value)
			.withWatermarkAlignment("aligned-inputs", 100);
		environment
			.fromElements(1, 2)
			.assignTimestampsAndWatermarks((value) => value, strategy)
			.sinkTo(collectSink());
		return environment;
	};

	const result = await makeEnvironment().execute(
		"distributed-watermark-alignment",
		{
			workerRuntime: coordinatorOnlyRuntime(network, taskSchedule, {
				registerWatermarkAlignmentHandler() {
					alignmentRegistrations += 1;
				},
				awaitWorkerGroupCompletion() {
					groupCompletions += 1;
				},
			}),
		},
	);

	assert.equal(alignmentRegistrations, 1);
	assert.equal(groupCompletions, 1);
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value),
		[1, 2],
	);
});

test("distributed checkpoint completion aggregates source and worker notification failures", async () => {
	const sourceNotificationError = new Error(
		"source completion notification failed",
	);
	const workerNotificationError = new Error(
		"worker completion notification failed",
	);
	const source = {
		supportsRestore: true,
		async createSubtaskSources(parallelism) {
			return Array.from({ length: parallelism }, () => ({
				supportsRestore: true,
				checkpointMode: "request",
				restoreState() {},
				open(context) {
					return (async function* () {
						yield "value";
						await new Promise((resolve) =>
							context.signal.addEventListener("abort", resolve, { once: true }),
						);
					})();
				},
				snapshotState() {
					return 1;
				},
				notifyCheckpointComplete() {
					throw sourceNotificationError;
				},
			}));
		},
	};
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(1);
	environment.fromCheckpointableSource(source).sinkTo(collectSink());
	const runtime = coordinatorOnlyRuntime(
		new ExchangeNetwork(),
		groupSchedule(2),
		{
			broadcastComplete() {
				throw workerNotificationError;
			},
		},
	);

	await assert.rejects(
		environment.execute("distributed-completion-notifications", {
			workerRuntime: runtime,
		}),
		(error) =>
			error instanceof AggregateError &&
			error.errors.includes(sourceNotificationError) &&
			error.errors.includes(workerNotificationError),
	);
});

test("distributed checkpoint completion rethrows one worker notification failure", async () => {
	const workerNotificationError = new Error(
		"worker completion notification failed",
	);
	const source = {
		supportsRestore: true,
		async createSubtaskSources(parallelism) {
			return Array.from({ length: parallelism }, () => ({
				supportsRestore: true,
				checkpointMode: "request",
				restoreState() {},
				open(context) {
					return (async function* () {
						yield "value";
						await new Promise((resolve) =>
							context.signal.addEventListener("abort", resolve, { once: true }),
						);
					})();
				},
				snapshotState() {
					return 1;
				},
			}));
		},
	};
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(1);
	environment.fromCheckpointableSource(source).sinkTo(collectSink());
	const runtime = coordinatorOnlyRuntime(
		new ExchangeNetwork(),
		groupSchedule(2),
		{
			broadcastComplete() {
				throw workerNotificationError;
			},
		},
	);

	await assert.rejects(
		environment.execute("distributed-single-completion-notification", {
			workerRuntime: runtime,
		}),
		(error) => error === workerNotificationError,
	);
});

test("distributed checkpoint trigger failures cancel the running source", async () => {
	const triggerFailure = new Error("worker trigger relay failed");
	let triggerCalls = 0;
	const source = {
		supportsRestore: true,
		async createSubtaskSources(parallelism) {
			return Array.from({ length: parallelism }, () => ({
				supportsRestore: true,
				checkpointMode: "request",
				restoreState() {},
				open(context) {
					context[checkpointTriggerContext].requestCheckpoint();
					return (async function* () {
						yield "value";
						await new Promise((resolve) =>
							context.signal.addEventListener("abort", resolve, { once: true }),
						);
					})();
				},
				snapshotState() {
					return 1;
				},
			}));
		},
	};
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(60_000);
	environment.fromCheckpointableSource(source).sinkTo(collectSink());
	const runtime = coordinatorOnlyRuntime(
		new ExchangeNetwork(),
		groupSchedule(2),
		{
			broadcastTrigger() {
				triggerCalls += 1;
				throw triggerFailure;
			},
		},
	);
	await assert.rejects(
		environment.execute("distributed-trigger-notification-failure", {
			workerRuntime: runtime,
		}),
		(error) => error === triggerFailure,
	);
	assert.equal(triggerCalls, 1);
});

test("distributed checkpoint setup handles multiple owners for one sink", async () => {
	const registrationFailure = new Error("stop after checkpoint setup");
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(60_000);
	environment
		.fromElements("value")
		.sinkTo({
			createWriter() {
				return { async write() {} };
			},
		})
		.setParallelism(2);
	const taskSchedule = {
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 1, workerId: "worker-1" },
		],
	};
	const runtime = coordinatorOnlyRuntime(new ExchangeNetwork(), taskSchedule);
	runtime.checkpoints.registerAcknowledger = () => {
		throw registrationFailure;
	};
	await assert.rejects(
		environment.execute("distributed-multi-owner-sink-setup", {
			workerRuntime: runtime,
		}),
		(error) => error === registrationFailure,
	);
});

test("distributed checkpoint abort aggregates source and worker notification failures", async () => {
	const sinkFailure = new Error("checkpoint preparation failed");
	const sourceNotificationError = new Error("source abort notification failed");
	const workerNotificationError = new Error("worker abort notification failed");
	const source = {
		supportsRestore: true,
		async createSubtaskSources(parallelism) {
			return Array.from({ length: parallelism }, () => ({
				supportsRestore: true,
				checkpointMode: "request",
				restoreState() {},
				open(context) {
					return (async function* () {
						yield "value";
						await new Promise((resolve) =>
							context.signal.addEventListener("abort", resolve, { once: true }),
						);
					})();
				},
				snapshotState() {
					return 0;
				},
				notifyCheckpointAborted() {
					throw sourceNotificationError;
				},
			}));
		},
	};
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(1);
	environment.fromCheckpointableSource(source).sinkTo({
		stateKey: "sink:abort-notifications",
		async write(records) {
			for await (const _record of records) {
			}
		},
		prepareCheckpoint() {
			throw sinkFailure;
		},
	});
	const runtime = coordinatorOnlyRuntime(
		new ExchangeNetwork(),
		groupSchedule(2),
		{
			broadcastAborted() {
				throw workerNotificationError;
			},
		},
	);

	await assert.rejects(
		environment.execute("distributed-abort-notifications", {
			workerRuntime: runtime,
		}),
		(error) => error === sinkFailure,
	);
});

test("distributed checkpoint abort preserves its primary failure with one notification failure", async () => {
	const sinkFailure = new Error("checkpoint preparation failed");
	const workerNotificationError = new Error("worker abort notification failed");
	const source = {
		supportsRestore: true,
		async createSubtaskSources(parallelism) {
			return Array.from({ length: parallelism }, () => ({
				supportsRestore: true,
				checkpointMode: "request",
				restoreState() {},
				open(context) {
					return (async function* () {
						yield "value";
						await new Promise((resolve) =>
							context.signal.addEventListener("abort", resolve, { once: true }),
						);
					})();
				},
				snapshotState() {
					return 0;
				},
			}));
		},
	};
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(1);
	environment.fromCheckpointableSource(source).sinkTo({
		stateKey: "sink:single-abort-notification",
		async write(records) {
			for await (const _record of records) {
			}
		},
		prepareCheckpoint() {
			throw sinkFailure;
		},
	});
	const runtime = coordinatorOnlyRuntime(
		new ExchangeNetwork(),
		groupSchedule(2),
		{
			broadcastAborted() {
				throw workerNotificationError;
			},
		},
	);

	await assert.rejects(
		environment.execute("distributed-single-abort-notification", {
			workerRuntime: runtime,
		}),
		(error) => error === sinkFailure,
	);
});

test("worker-group checkpoint snapshots preserve the same worker layout", async () => {
	const storage = new MemoryCheckpointStorage();
	const taskSchedule = groupSchedule(2);
	const makeEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(60_000, { storage });
		environment.fromElements("row").sinkTo(collectSink());
		return environment;
	};
	const execute = () =>
		makeEnvironment().execute("unchanged-worker-layout", {
			workerRuntime: coordinatorOnlyRuntime(
				new ExchangeNetwork(),
				taskSchedule,
			),
		});

	await execute();
	assert.equal(
		(await storage.load("unchanged-worker-layout"))?.workerGroupWorkerCount,
		2,
	);
	await execute();
	assert.equal(
		(await storage.load("unchanged-worker-layout"))?.workerGroupWorkerCount,
		2,
	);
});

test("worker-group checkpoint sink IDs reject unsafe integer values", async () => {
	const workerCount = Math.floor(Number.MAX_SAFE_INTEGER / 2) + 1;
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(60_000);
	const source = environment.fromElements("row");
	source.sinkTo(collectSink());
	source.sinkTo(collectSink());
	const taskSchedule = {
		workerLoads: [{ workerId: "worker-0" }],
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 2, subtaskIndex: 0, workerId: "worker-0" },
		],
	};
	const runtime = workerRuntime(
		0,
		new ExchangeNetwork(),
		taskSchedule,
		workerCount,
	);
	runtime.checkpoints = groupCheckpointRuntime(0, workerCount);

	await assert.rejects(
		environment.execute("unsafe-checkpoint-sink-id", {
			workerRuntime: runtime,
		}),
		/Worker group checkpoint sink ID exceeds safe integer range/u,
	);
});

test("distributed checkpoint handlers reject unknown acknowledgements and committers", async () => {
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const acknowledgerReady = deferred();
	let acknowledger;
	const ackEnvironment = new StreamExecutionEnvironment();
	ackEnvironment.enableCheckpointing(60_000);
	ackEnvironment.fromElements(1).sinkTo(collectSink());
	const ackRuntime = coordinatorOnlyRuntime(
		new ExchangeNetwork(),
		groupSchedule(2),
		{
			registerAcknowledger(handler) {
				acknowledger = handler;
				acknowledgerReady.resolve();
			},
		},
	);
	const ackCompletion = ackEnvironment.execute("invalid-group-ack", {
		workerRuntime: ackRuntime,
	});
	await acknowledgerReady.promise;
	await assert.rejects(
		acknowledger(999, barrier, undefined),
		/Checkpoint sink 999 is unavailable on worker 0/u,
	);
	await ackCompletion;

	const committerReady = deferred();
	const releaseWrite = deferred();
	let committer;
	const commitEnvironment = new StreamExecutionEnvironment();
	commitEnvironment.enableCheckpointing(60_000);
	commitEnvironment.fromElements(1).sinkTo({
		async write(records) {
			for await (const _record of records) {
			}
			await releaseWrite.promise;
		},
	});
	const commitRuntime = coordinatorOnlyRuntime(
		new ExchangeNetwork(),
		groupSchedule(2),
		{
			registerCommitter(handler) {
				committer = handler;
				committerReady.resolve();
			},
		},
	);
	const commitCompletion = commitEnvironment.execute("invalid-group-commit", {
		workerRuntime: commitRuntime,
	});
	await committerReady.promise;
	await assert.rejects(
		committer(999, barrier, undefined),
		/Sink 999 is unavailable for checkpoint commit/u,
	);
	releaseWrite.resolve();
	await commitCompletion;
});

test("worker groups fail without per-worker restarts and explain an ignored restart strategy", async () => {
	const taskSchedule = {
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
		tasks: [
			{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "sink", id: 1, subtaskIndex: 0, workerId: "worker-0" },
		],
	};
	const run = async (
		restartStrategy,
		failure = new Error("transient worker failure"),
	) => {
		let writes = 0;
		const environment = new StreamExecutionEnvironment();
		if (restartStrategy) environment.setRestartStrategy(restartStrategy);
		environment.fromElements("value").sinkTo({
			async write(records) {
				writes += 1;
				if (writes === 1) throw failure;
				for await (const _record of records) {
				}
			},
		});
		const error = await environment
			.execute("worker-group-restart", {
				workerRuntime: workerRuntime(0, new ExchangeNetwork(), taskSchedule),
			})
			.then(
				() => assert.fail("a worker group attempt must not restart alone"),
				(caught) => caught,
			);
		assert.equal(writes, 1);
		return { error, failure };
	};

	const configured = await run({ maxAttempts: 2, delayMs: 0 });
	assert.match(
		configured.error.message,
		/^Restart strategies are not supported in worker groups yet, so the configured restart strategy was not applied: transient worker failure$/u,
	);
	assert.equal(configured.error.cause, configured.failure);
	const nonError = await run({ maxAttempts: 1, delayMs: 0 }, "plain failure");
	assert.match(nonError.error.message, /was not applied: plain failure$/u);
	assert.equal(nonError.error.cause, "plain failure");

	const unconfigured = await run(undefined);
	assert.equal(unconfigured.error, unconfigured.failure);
	const disabled = await run({ maxAttempts: 0, delayMs: 0 });
	assert.equal(disabled.error, disabled.failure);
});
