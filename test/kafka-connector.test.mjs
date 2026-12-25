import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
import { kafkaSink, kafkaSource } from "../dist/stream/kafka-connector.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import { readSourceInput } from "../dist/stream/source-runtime.js";
import { SourceReaderControlRouter } from "../dist/stream/source-reader-control.js";
import { generateSplitAwareWatermarks } from "../dist/stream/source-watermarks.js";
import { WatermarkStrategy } from "../dist/stream/watermarks.js";

function sourceContext(executionId, overrides = {}) {
	return {
		executionId,
		jobName: "kafka-test",
		signal: new AbortController().signal,
		restoredState: new Map(),
		...overrides,
	};
}

class FakeConsumer {
	subscriptions = [];
	commits = [];
	seeks = [];
	runOptions;
	stopped = 0;
	disconnected = 0;
	resolveRun;

	async connect() {}

	async subscribe(options) {
		this.subscriptions.push(options);
	}

	run(options) {
		this.runOptions = options;
		return new Promise((resolve, reject) => {
			this.resolveRun = resolve;
			this.rejectRun = reject;
		});
	}

	async commitOffsets(offsets) {
		this.commits.push(offsets);
	}

	seek(offset) {
		this.seeks.push(offset);
	}

	async stop() {
		this.stopped += 1;
		this.resolveRun?.();
	}

	async disconnect() {
		this.disconnected += 1;
	}

	async emit(messages, overrides = {}) {
		assert.ok(this.runOptions);
		const resolved = [];
		await this.runOptions.eachBatch({
			batch: {
				topic: "events",
				partition: 2,
				messages,
			},
			resolveOffset(offset) {
				resolved.push(offset);
			},
			async heartbeat() {},
			isRunning: () => true,
			isStale: () => false,
			...overrides,
		});
		return resolved;
	}
}

function kafkaMessage(offset, value, timestamp = "1700000000000") {
	return {
		offset: String(offset),
		value: Buffer.from(value),
		timestamp,
	};
}

test("Kafka source bounds buffering and commits the checkpointed next offsets", async () => {
	const consumer = new FakeConsumer();
	const context = sourceContext("kafka-source-checkpoint");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		maxBufferedRecords: 1,
		deserialize: ({ message }) => message.value.toString(),
	});

	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	assert.deepEqual(consumer.subscriptions, [{ topic: "events" }]);
	assert.equal(consumer.runOptions.autoCommit, false);
	assert.equal(consumer.runOptions.eachBatchAutoResolve, false);
	const iterator = input[Symbol.asyncIterator]();
	const batch = consumer.emit([
		kafkaMessage(4, "first"),
		kafkaMessage(5, "second"),
	]);

	const first = await iterator.next();
	assert.deepEqual(first, {
		value: {
			kind: "record",
			value: "first",
			splitId: '["events",2]',
			timestamp: 1_700_000_000_000,
		},
		done: false,
	});
	await batch;
	const second = await iterator.next();
	assert.equal(second.value?.value, "second");

	const state = source.snapshotState(context, 7n);
	assert.deepEqual(state.offsets, [
		{
			topic: "events",
			partition: 2,
			offset: "6",
		},
	]);
	await source.notifyCheckpointComplete(7n, context);
	assert.deepEqual(consumer.commits, [state.offsets]);
	source.notifyCheckpointAborted(8n, context);

	await iterator.return();
	await source.close(context);
	assert.equal(consumer.stopped, 1);
	assert.equal(consumer.disconnected, 1);
});

test("Kafka source keeps a backpressured consumer alive through recoverable heartbeats", async () => {
	const consumer = new FakeConsumer();
	const context = sourceContext("kafka-source-backpressure-heartbeat");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		maxBufferedRecords: 1,
		deserialize: ({ message }) => message.value.toString(),
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	const iterator = input[Symbol.asyncIterator]();
	const rebalance = Object.assign(new Error("rebalance during heartbeat"), {
		type: "REBALANCE_IN_PROGRESS",
	});
	let heartbeatStarted;
	const heartbeat = new Promise((resolve) => {
		heartbeatStarted = resolve;
	});
	let heartbeatCalls = 0;
	const batch = consumer.emit(
		[kafkaMessage(1, "first"), kafkaMessage(2, "retry")],
		{
			async heartbeat() {
				heartbeatCalls += 1;
				if (heartbeatCalls === 1) return;
				heartbeatStarted();
				throw rebalance;
			},
		},
	);

	await heartbeat;
	assert.equal(heartbeatCalls, 2);
	assert.deepEqual(await batch, ["1"]);
	assert.equal((await iterator.next()).value?.value, "first");
	assert.deepEqual(await consumer.emit([kafkaMessage(2, "retry")]), ["2"]);
	assert.equal((await iterator.next()).value?.value, "retry");
	await iterator.return();
	await source.close(context);
});

test("Kafka source restores offsets and skips records already in a checkpoint", async () => {
	const consumer = new FakeConsumer();
	const context = sourceContext("kafka-source-restore", {
		restoredCheckpointId: 3n,
	});
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	await source.restoreState(
		{
			kind: "flink-typescript.kafka-source.v1",
			offsets: [{ topic: "events", partition: 2, offset: "11" }],
		},
		context,
	);
	const input = await source.openWithCheckpoints(context);
	const iterator = input[Symbol.asyncIterator]();
	assert.deepEqual(
		await consumer.emit([kafkaMessage(15, "past-checkpoint")]),
		[],
	);
	assert.deepEqual(consumer.seeks, [
		{
			topic: "events",
			partition: 2,
			offset: "11",
		},
	]);
	const resolved = consumer.emit([
		kafkaMessage(10, "replayed"),
		kafkaMessage(11, "next"),
	]);
	const record = await iterator.next();
	assert.equal(record.value?.value, "next");
	assert.deepEqual(await resolved, ["10", "11"]);
	assert.deepEqual(source.snapshotState(context).offsets, [
		{
			topic: "events",
			partition: 2,
			offset: "12",
		},
	]);

	await iterator.return();
	await source.close(context);
});

test("Kafka source forwards deserialization and consumer-run failures", async () => {
	const decodeFailure = new Error("Kafka record could not be decoded");
	const consumer = new FakeConsumer();
	const context = sourceContext("kafka-source-decode-failure");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize() {
			throw decodeFailure;
		},
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	const iterator = input[Symbol.asyncIterator]();
	const batch = consumer.emit([kafkaMessage(1, "bad")]);
	await assert.rejects(iterator.next(), (error) => error === decodeFailure);
	await assert.rejects(batch, (error) => error === decodeFailure);
	await source.close(context);
	assert.equal(consumer.disconnected, 1);

	const runFailure = new Error("Kafka consumer run failed");
	const failedConsumer = new FakeConsumer();
	const failedContext = sourceContext("kafka-source-run-failure");
	const failedSource = kafkaSource({
		createConsumer: () => failedConsumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	await failedSource.restoreState(undefined, failedContext);
	const failedInput = await failedSource.openWithCheckpoints(failedContext);
	const failedIterator = failedInput[Symbol.asyncIterator]();
	failedConsumer.rejectRun(runFailure);
	await assert.rejects(failedIterator.next(), (error) => error === runFailure);
	await failedSource.close(failedContext);

	const invalidOffsetMessage = "Kafka offsets must be integer strings";
	const badOffsetConsumer = new FakeConsumer();
	const badOffsetContext = sourceContext("kafka-source-invalid-offset");
	const badOffsetSource = kafkaSource({
		createConsumer: () => badOffsetConsumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	await badOffsetSource.restoreState(undefined, badOffsetContext);
	const badOffsetInput =
		await badOffsetSource.openWithCheckpoints(badOffsetContext);
	const badOffsetIterator = badOffsetInput[Symbol.asyncIterator]();
	const badOffsetBatch = badOffsetConsumer.emit([kafkaMessage("bad", "bad")]);
	await assert.rejects(badOffsetIterator.next(), (error) => {
		assert.equal(error.message, invalidOffsetMessage);
		return true;
	});
	await assert.rejects(
		badOffsetBatch,
		(error) => error.message === invalidOffsetMessage,
	);
	await badOffsetSource.close(badOffsetContext);
});

test("Kafka checkpoint callbacks require context only when several sources are open", async () => {
	const consumers = [];
	const source = kafkaSource({
		createConsumer() {
			const consumer = new FakeConsumer();
			consumers.push(consumer);
			return consumer;
		},
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	const firstContext = sourceContext("kafka-source-context-one");
	const secondContext = sourceContext("kafka-source-context-two");
	await source.restoreState(undefined, firstContext);
	await source.restoreState(undefined, secondContext);
	await source.openWithCheckpoints(firstContext);
	await assert.rejects(
		source.openWithCheckpoints(firstContext),
		/already open/u,
	);
	await source.openWithCheckpoints(secondContext);
	assert.throws(
		() => source.notifyCheckpointAborted(1n),
		/requires its source context/u,
	);
	await source.close(firstContext);
	await source.close(secondContext);
	source.notifyCheckpointAborted(1n);

	const loneSource = kafkaSource({
		createConsumer: () => new FakeConsumer(),
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	const loneContext = sourceContext("kafka-source-context-lone");
	await loneSource.restoreState(undefined, loneContext);
	await loneSource.openWithCheckpoints(loneContext);
	loneSource.notifyCheckpointAborted(1n);
	await loneSource.close(loneContext);
});

/**
 * A consumer that reports crashes like KafkaJS 2.2.4: `run()` resolves once
 * the consumer joins, and later crashes only reach `consumer.crash` listeners.
 */
class CrashReportingConsumer extends FakeConsumer {
	listeners = new Map();
	subscribedEvents = [];

	run(options) {
		this.runOptions = options;
		return Promise.resolve();
	}

	on(eventName, listener) {
		this.subscribedEvents.push(eventName);
		const listeners = this.listeners.get(eventName) ?? new Set();
		this.listeners.set(eventName, listeners);
		listeners.add(listener);
		return () => listeners.delete(listener);
	}

	/** Listeners of every event that are still subscribed. */
	get listenerCount() {
		let count = 0;
		for (const listeners of this.listeners.values()) count += listeners.size;
		return count;
	}

	crash(error, restart) {
		for (const listener of this.listeners.get("consumer.crash") ?? []) {
			listener({ payload: { error, groupId: "group", restart } });
		}
	}

	/** Reports that the consumer joined its group again after a rebalance. */
	rejoin(memberAssignment) {
		for (const listener of this.listeners.get("consumer.group_join") ?? []) {
			listener({
				payload: { groupId: "group", memberId: "member", memberAssignment },
			});
		}
	}
}

test("Kafka partitions register watermark progress and route alignment controls", async () => {
	const consumer = new CrashReportingConsumer();
	const controls = [];
	let remoteControl;
	let remoteClosed = false;
	consumer.pause = (topics) => controls.push(["pause", topics]);
	consumer.resume = (topics) => controls.push(["resume", topics]);
	const router = new SourceReaderControlRouter();
	const context = sourceContext("kafka-partition-watermarks", {
		sourceReaderControl: router,
		workerRuntime: {
			workerIndex: 1,
			workerCount: 2,
			exchange: {
				registerSourceReader(id, index, handler) {
					assert.deepEqual([id, index], [7, 0]);
					remoteControl = handler;
					return () => {
						remoteClosed = true;
					};
				},
			},
		},
	});
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	const reader = readSourceInput(7, source, context)[Symbol.asyncIterator]();
	const first = reader.next();
	while (!consumer.runOptions)
		await new Promise((resolve) => setImmediate(resolve));
	consumer.rejoin({ events: [0, 1] });
	assert.deepEqual((await first).value, {
		kind: "watermark-status",
		status: "active",
		sourceSplitId: '["events",0]',
		sourceOperatorId: 7,
		sourceSubtaskIndex: 0,
	});
	assert.equal((await reader.next()).value.sourceSplitId, '["events",1]');
	await emitPartition(consumer, 1, [kafkaMessage(3, "slow")]);
	assert.deepEqual((await reader.next()).value, {
		value: "slow",
		timestamp: 1_700_000_000_000,
		sourceSplitId: '["events",1]',
		sourceOperatorId: 7,
		sourceSubtaskIndex: 0,
	});
	await router.pauseOrResumeSplits(
		7,
		0,
		['["events",1]', '["other",2]'],
		['["events",0]'],
	);
	assert.deepEqual(controls, [
		[
			"pause",
			[
				{ topic: "events", partitions: [1] },
				{ topic: "other", partitions: [2] },
			],
		],
		["resume", [{ topic: "events", partitions: [0] }]],
	]);
	await remoteControl({
		kind: "pause-resume",
		splitsToPause: [],
		splitsToResume: ['["events",2]'],
	});
	assert.deepEqual(controls.at(-1), [
		"resume",
		[{ topic: "events", partitions: [2] }],
	]);
	await assert.rejects(
		remoteControl({ kind: "event", event: null }),
		/Unexpected action/u,
	);
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, ["invalid"], []),
		SyntaxError,
	);
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, ['["events",-1]'], []),
		/Invalid Kafka split/u,
	);
	consumer.rejoin({ events: [1, 2] });
	assert.equal((await reader.next()).value.status, "idle");
	assert.equal((await reader.next()).value.sourceSplitId, '["events",2]');
	delete consumer.pause;
	delete consumer.resume;
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, ['["events",1]'], []),
		/pausing/u,
	);
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, [], ['["events",1]']),
		/resuming/u,
	);
	await reader.return();
	assert.equal(remoteClosed, true);
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, ['["events",1]'], []),
		/unavailable/u,
	);
});

test("a fast Kafka partition cannot advance past a quiet assigned partition", async () => {
	const consumer = new CrashReportingConsumer();
	const context = sourceContext("kafka-watermark-minimum");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	const input = readSourceInput(7, source, context);
	const reader = generateSplitAwareWatermarks(
		input,
		context,
		WatermarkStrategy.forBoundedOutOfOrderness(0),
		8,
	)[Symbol.asyncIterator]();
	const first = reader.next();
	while (!consumer.runOptions)
		await new Promise((resolve) => setImmediate(resolve));
	consumer.rejoin({ events: [0, 1] });
	await emitPartition(consumer, 0, [kafkaMessage(0, "fast", "100")]);
	assert.equal((await first).value.value, "fast");
	const second = reader.next();
	await emitPartition(consumer, 1, [kafkaMessage(0, "slow", "10")]);
	assert.equal((await second).value.value, "slow");
	assert.deepEqual((await reader.next()).value, {
		kind: "watermark",
		timestamp: 9,
	});
	await reader.return();
});

test("Kafka source keeps reading across a consumer crash that KafkaJS restarts", {
	timeout: 10_000,
}, async () => {
	const consumer = new CrashReportingConsumer();
	const context = sourceContext("kafka-source-crash-restart");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	assert.deepEqual(consumer.subscribedEvents, [
		"consumer.crash",
		"consumer.group_join",
	]);
	const iterator = input[Symbol.asyncIterator]();
	await consumer.emit([kafkaMessage(4, "before-crash")]);
	assert.equal((await iterator.next()).value?.value, "before-crash");

	consumer.crash(new Error("broker connection lost"), true);
	// The restarted consumer rejoins from the group's committed offsets, which
	// can trail the records already read. The source seeks past them instead.
	assert.deepEqual(await consumer.emit([kafkaMessage(2, "committed")]), []);
	assert.deepEqual(consumer.seeks, [
		{ topic: "events", partition: 2, offset: "5" },
	]);
	await consumer.emit([kafkaMessage(5, "after-restart")]);
	assert.equal((await iterator.next()).value?.value, "after-restart");

	await iterator.return();
	await source.close(context);
	assert.equal(consumer.listenerCount, 0);
});

/**
 * Delivers a batch of one partition, like KafkaJS `eachBatch`. Returns the
 * offsets the source resolved.
 */
async function emitPartition(consumer, partition, messages, overrides = {}) {
	const resolved = [];
	await consumer.runOptions.eachBatch({
		batch: { topic: "events", partition, messages },
		resolveOffset(offset) {
			resolved.push(offset);
		},
		async heartbeat() {},
		isRunning: () => true,
		isStale: () => false,
		...overrides,
	});
	return resolved;
}

test("Kafka source seeks back after a rebalance before its first offset commit", {
	timeout: 10_000,
}, async () => {
	const consumer = new CrashReportingConsumer();
	const context = sourceContext("kafka-source-rebalance");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	const iterator = input[Symbol.asyncIterator]();
	await emitPartition(consumer, 2, [kafkaMessage(4, "four")]);
	assert.equal((await iterator.next()).value?.value, "four");
	// A batch of partition 3 arrives just as a rebalance starts, so the
	// source queues none of its records.
	assert.deepEqual(
		await emitPartition(consumer, 3, [kafkaMessage(20, "twenty")], {
			isStale: () => true,
		}),
		[],
	);

	// No checkpoint completed, so the group has no committed offsets. After
	// the rebalance KafkaJS starts each partition at the latest offset
	// (`fromBeginning: false`), past records the source has not read.
	consumer.rejoin();
	assert.deepEqual(
		await emitPartition(consumer, 2, [kafkaMessage(9, "nine")]),
		[],
	);
	assert.deepEqual(
		await emitPartition(consumer, 3, [kafkaMessage(25, "twenty-five")]),
		[],
	);
	assert.deepEqual(consumer.seeks, [
		{ topic: "events", partition: 2, offset: "5" },
		{ topic: "events", partition: 3, offset: "20" },
	]);
	const resolved = emitPartition(consumer, 2, [
		kafkaMessage(5, "five"),
		kafkaMessage(6, "six"),
	]);
	assert.equal((await iterator.next()).value?.value, "five");
	assert.equal((await iterator.next()).value?.value, "six");
	assert.deepEqual(await resolved, ["5", "6"]);
	const fromStart = emitPartition(consumer, 3, [kafkaMessage(20, "twenty")]);
	assert.equal((await iterator.next()).value?.value, "twenty");
	assert.deepEqual(await fromStart, ["20"]);

	await iterator.return();
	await source.close(context);
	assert.equal(consumer.listenerCount, 0);
});

test("Kafka source fails with a consumer crash that KafkaJS will not restart", {
	timeout: 10_000,
}, async () => {
	const consumer = new CrashReportingConsumer();
	const context = sourceContext("kafka-source-crash-fatal");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	const iterator = input[Symbol.asyncIterator]();
	await consumer.emit([kafkaMessage(0, "buffered")]);
	const crash = new Error("Not authorized to access topics");
	consumer.crash(crash, false);
	// Records read before the crash still reach the job, then it fails.
	assert.equal((await iterator.next()).value?.value, "buffered");
	await assert.rejects(iterator.next(), (error) => error === crash);
	// A crash after the source failed or closed is ignored.
	consumer.crash(new Error("later crash"), false);
	await source.close(context);
	assert.equal(consumer.listenerCount, 0);
	assert.equal(consumer.stopped, 1);
	assert.equal(consumer.disconnected, 1);
});

test("Kafka source jobs fail when the consumer crashes after run() resolved", {
	timeout: 10_000,
}, async () => {
	const consumer = new CrashReportingConsumer();
	const crash = new Error("Not authorized to access topics");
	const originalRun = consumer.run.bind(consumer);
	consumer.run = (options) => {
		const running = originalRun(options);
		void consumer.emit([kafkaMessage(0, "only")]).then(() => {
			setTimeout(() => consumer.crash(crash, false), 30);
		});
		return running;
	};
	const stop = new AbortController();
	const gaveUp = setTimeout(
		() => stop.abort(new Error("Kafka job kept running after the crash")),
		3_000,
	);
	const seen = [];
	const env = new StreamExecutionEnvironment().enableCheckpointing(20);
	env
		.fromSource(
			kafkaSource({
				createConsumer: () => consumer,
				topics: ["events"],
				deserialize: ({ message }) => message.value.toString(),
			}),
		)
		.forEach((value) => {
			seen.push(value);
		});
	try {
		await assert.rejects(
			env.execute("kafka-consumer-crash", { signal: stop.signal }),
			(error) => error === crash,
		);
	} finally {
		clearTimeout(gaveUp);
	}
	assert.deepEqual(seen, ["only"]);
	assert.equal(consumer.listenerCount, 0);
});

test("Kafka source jobs cancel while the consumer is idle", {
	timeout: 10_000,
}, async () => {
	const consumer = new FakeConsumer();
	const stop = new AbortController();
	const reason = new Error("cancel idle Kafka job");
	const seen = [];
	const originalRun = consumer.run.bind(consumer);
	consumer.run = (options) => {
		const running = originalRun(options);
		void consumer.emit([kafkaMessage(1, "only")]);
		return running;
	};
	const env = new StreamExecutionEnvironment().enableCheckpointing(20);
	env
		.fromSource(
			kafkaSource({
				createConsumer: () => consumer,
				topics: ["events"],
				deserialize: ({ message }) => message.value.toString(),
			}),
		)
		.forEach((value) => {
			seen.push(value);
			setTimeout(() => stop.abort(reason), 50);
		});

	await assert.rejects(
		env.execute("kafka-idle-cancel", { signal: stop.signal }),
		(error) => error === reason,
	);
	assert.deepEqual(seen, ["only"]);
	assert.equal(consumer.stopped, 1);
	assert.equal(consumer.disconnected, 1);
});

test("Kafka source iterator return ends a pending read", {
	timeout: 10_000,
}, async () => {
	const consumer = new FakeConsumer();
	const context = sourceContext("kafka-iterator-return");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	assert.equal(input[Symbol.asyncIterator](), input);
	const pending = input.next();
	assert.deepEqual(await input.return(), { value: undefined, done: true });
	assert.deepEqual(await pending, { value: undefined, done: true });
	await source.close(context);
});

test("Kafka offset commit failures do not fail checkpoints or the job", {
	timeout: 10_000,
}, async () => {
	const failure = Object.assign(new Error("The group is rebalancing"), {
		type: "REBALANCE_IN_PROGRESS",
	});
	const stop = new AbortController();
	const reported = [];
	const seen = [];
	class FlakyCommitConsumer extends FakeConsumer {
		commitCalls = 0;

		run(options) {
			const running = super.run(options);
			void (async () => {
				for (let offset = 0; offset < 200 && !stop.signal.aborted; offset++) {
					await new Promise((resolve) => setTimeout(resolve, 5));
					await this.emit([kafkaMessage(offset, `v${offset}`)]);
				}
			})().catch(() => {});
			return running;
		}

		async commitOffsets(offsets) {
			this.commitCalls += 1;
			if (this.commitCalls === 1) throw failure;
			this.commits.push(offsets);
			if (this.commits.length === 2) stop.abort(new Error("stop job"));
		}
	}
	const consumer = new FlakyCommitConsumer();
	const env = new StreamExecutionEnvironment().enableCheckpointing(20);
	env
		.fromSource(
			kafkaSource({
				createConsumer: () => consumer,
				topics: ["events"],
				deserialize: ({ message }) => message.value.toString(),
				onCommitError: (error, details) => reported.push({ error, details }),
			}),
		)
		.forEach((value) => {
			seen.push(value);
		});

	await assert.rejects(
		env.execute("kafka-commit-failure", { signal: stop.signal }),
		/stop job/u,
	);
	assert.equal(reported.length, 1);
	assert.equal(reported[0].error, failure);
	assert.equal(typeof reported[0].details.checkpointId, "bigint");
	assert.equal(reported[0].details.offsets[0].topic, "events");
	assert.ok(consumer.commits.length >= 2);
	assert.ok(seen.length > 0);
});

test("Kafka source commits offsets in the background and keeps only the newest pending checkpoint", {
	timeout: 10_000,
}, async () => {
	const consumer = new FakeConsumer();
	const pendingCommits = [];
	consumer.commitOffsets = (offsets) => {
		consumer.commits.push(offsets);
		return new Promise((resolve, reject) => {
			pendingCommits.push({ resolve, reject });
		});
	};
	const registry = new MetricRegistry();
	const context = sourceContext("kafka-background-commit", {
		metricGroup: registry.rootGroup.addGroup("kafka"),
	});
	const reported = [];
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
		onCommitError: (error, details) => reported.push({ error, details }),
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	const iterator = input[Symbol.asyncIterator]();
	const offsetAfter = async (offset) => {
		const batch = consumer.emit([kafkaMessage(offset, `v${offset}`)]);
		await iterator.next();
		await batch;
	};

	await offsetAfter(1);
	source.snapshotState(context, 1n);
	await offsetAfter(2);
	source.snapshotState(context, 2n);
	await offsetAfter(3);
	source.snapshotState(context, 3n);
	await offsetAfter(4);
	source.snapshotState(context, 4n);

	// The broker never answers the first commit, yet completion returns.
	await source.notifyCheckpointComplete(1n, context);
	await source.notifyCheckpointComplete(2n, context);
	await source.notifyCheckpointComplete(3n, context);
	assert.deepEqual(
		consumer.commits.map(([offset]) => offset.offset),
		["2"],
	);

	const commitFailure = new Error("commit timed out");
	pendingCommits[0].reject(commitFailure);
	await new Promise((resolve) => setImmediate(resolve));
	assert.deepEqual(reported, [
		{
			error: commitFailure,
			details: {
				checkpointId: 1n,
				offsets: [{ topic: "events", partition: 2, offset: "2" }],
			},
		},
	]);
	// Checkpoint 2 was superseded while checkpoint 1 was in flight.
	assert.deepEqual(
		consumer.commits.map(([offset]) => offset.offset),
		["2", "4"],
	);

	await source.notifyCheckpointComplete(4n, context);
	const closing = source.close(context);
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(consumer.stopped, 0, "close waits for the in-flight commit");
	pendingCommits[1].resolve();
	await new Promise((resolve) => setImmediate(resolve));
	assert.deepEqual(
		consumer.commits.map(([offset]) => offset.offset),
		["2", "4", "5"],
	);
	pendingCommits[2].resolve();
	await closing;
	assert.equal(consumer.stopped, 1);
	const metrics = Object.assign(
		{},
		...registry.snapshot().map((group) => group.metrics),
	);
	assert.deepEqual(metrics.commitsSucceeded, { type: "counter", value: 2 });
	assert.deepEqual(metrics.commitsFailed, { type: "counter", value: 1 });
});

test("Kafka offset commit failures warn once until a commit succeeds", {
	timeout: 10_000,
}, async () => {
	const logs = [];
	const originalWarn = console.warn;
	const originalInfo = console.info;
	console.warn = (...args) => logs.push(["warn", ...args]);
	console.info = (...args) => logs.push(["info", ...args]);
	const brokerFailure = new Error("broker unavailable");
	const handlerFailure = new Error("handler failed");
	try {
		for (const onCommitError of [
			undefined,
			() => {
				throw handlerFailure;
			},
		]) {
			logs.push(["case", onCommitError ? "throwing handler" : "no handler"]);
			const consumer = new FakeConsumer();
			// Checkpoints 1-3 fail, 4 succeeds, and 5 fails again.
			consumer.commitOffsets = (offsets) => {
				consumer.commits.push(offsets);
				if (consumer.commits.length !== 4) throw brokerFailure;
			};
			const context = sourceContext("kafka-commit-warning");
			const source = kafkaSource({
				createConsumer: () => consumer,
				topics: ["events"],
				deserialize: ({ message }) => message.value.toString(),
				...(onCommitError && { onCommitError }),
			});
			await source.restoreState(undefined, context);
			const input = await source.openWithCheckpoints(context);
			const iterator = input[Symbol.asyncIterator]();
			const batch = consumer.emit([kafkaMessage(7, "row")]);
			await iterator.next();
			await batch;
			for (let checkpointId = 1n; checkpointId <= 5n; checkpointId++) {
				source.snapshotState(context, checkpointId);
				// A synchronous failure must not block later commits.
				await source.notifyCheckpointComplete(checkpointId, context);
				await new Promise((resolve) => setImmediate(resolve));
			}
			assert.equal(consumer.commits.length, 5);
			await iterator.return();
			await source.close(context);
		}
	} finally {
		console.warn = originalWarn;
		console.info = originalInfo;
	}
	const failed = (checkpointId) =>
		`Kafka offset commit for checkpoint ${checkpointId} failed; later failures are not logged until a commit succeeds (pass onCommitError or watch the commitsFailed metric to see each one):`;
	const recovered =
		"Kafka offset commit for checkpoint 4 succeeded after 3 failed commits";
	assert.deepEqual(logs, [
		["case", "no handler"],
		["warn", failed(1), brokerFailure],
		["info", recovered],
		["warn", failed(5), brokerFailure],
		["case", "throwing handler"],
		["warn", "Kafka offset commit error handler failed:", handlerFailure],
		["warn", failed(1), brokerFailure],
		["info", recovered],
		["warn", "Kafka offset commit error handler failed:", handlerFailure],
		["warn", failed(5), brokerFailure],
	]);
});

test("Kafka sink batches messages and flushes before checkpoint acknowledgement", async () => {
	const sends = [];
	const producer = {
		connected: 0,
		disconnected: 0,
		async connect() {
			this.connected += 1;
		},
		acknowledgement: "request",
		async send(request) {
			sends.push(request);
		},
		async disconnect() {
			this.disconnected += 1;
		},
	};
	const context = {
		executionId: "kafka-sink-test",
		jobName: "kafka-test",
		sinkName: "Kafka Sink",
		signal: new AbortController().signal,
		restoredState: new Map(),
		subtaskIndex: 0,
		getMetricGroup: () => ({}),
	};
	const sink = kafkaSink({
		createProducer: () => producer,
		topic: (value) => value.topic,
		batchSize: 10,
		serialize: (value, timestamp) => ({
			key: value.key,
			partition: 0,
			value: value.payload,
			...(timestamp !== undefined && { timestamp: String(timestamp) }),
		}),
	});
	const writer = sink.createWriter(context);
	await writer.open(context);
	const result = writer.write(
		(async function* () {
			yield {
				value: { topic: "orders", key: "a", payload: "first" },
				timestamp: 1,
			};
			yield {
				value: { topic: "orders", key: "b", payload: "second" },
				timestamp: 2,
			};
			await writer.prepareCheckpoint(
				{ checkpointId: 4n, states: new Map() },
				context,
			);
			assert.deepEqual(
				sends.map(({ topic, messages }) => [topic, messages.length]),
				[["orders", 2]],
			);
			yield {
				value: { topic: "archive", key: "c", payload: "third" },
				timestamp: 3,
			};
		})(),
		context,
	);

	assert.equal(await result, 3);
	assert.deepEqual(
		sends.map(({ topic, messages }) => [topic, messages.length]),
		[
			["orders", 2],
			["archive", 1],
		],
	);
	assert.equal(producer.connected, 1);
	await writer.close(context);
	assert.equal(producer.disconnected, 1);
});

test("source checkpoint notifications receive the execution context", async () => {
	let notification;
	const source = {
		checkpointMode: "request",
		openWithCheckpoints() {
			return [{ kind: "record", value: "row" }, { kind: "checkpoint" }];
		},
		snapshotState(context, checkpointId) {
			return { executionId: context.executionId, checkpointId };
		},
		restoreState() {},
		notifyCheckpointComplete(checkpointId, context) {
			notification = { checkpointId, context };
		},
	};
	const env = new StreamExecutionEnvironment().enableCheckpointing(60_000);
	env.fromSource(source, "Context Source").forEach(() => {});

	await env.execute("source-context-test");

	assert.equal(notification.checkpointId, 1n);
	assert.equal(notification.context.jobName, "source-context-test");
	assert.equal(
		notification.context.executionId.startsWith("source-context-test"),
		true,
	);
});

test("Kafka connectors reject invalid configuration and restored state", async () => {
	assert.throws(
		() =>
			kafkaSource({
				createConsumer: () => new FakeConsumer(),
				topics: [],
				deserialize: () => "row",
			}),
		/at least one non-empty topic/,
	);
	assert.throws(
		() =>
			kafkaSource({
				createConsumer: () => new FakeConsumer(),
				topics: ["events"],
				maxBufferedRecords: 0,
				deserialize: () => "row",
			}),
		/maxBufferedRecords/,
	);
	assert.throws(
		() =>
			kafkaSource({
				createConsumer: () => new FakeConsumer(),
				topics: ["events"],
				partitionsConsumedConcurrently: 0,
				deserialize: () => "row",
			}),
		/partitionsConsumedConcurrently/,
	);
	assert.throws(
		() =>
			kafkaSink({
				createProducer: () => ({
					connect() {},
					send() {},
					disconnect() {},
				}),
				topic: "",
				serialize: () => ({ value: "row" }),
			}),
		/topic must be non-empty/,
	);
	assert.throws(
		() =>
			kafkaSink({
				createProducer: () => ({
					connect() {},
					send() {},
					disconnect() {},
				}),
				topic: "events",
				batchSize: 0,
				serialize: () => ({ value: "row" }),
			}),
		/batchSize/,
	);

	const source = kafkaSource({
		createConsumer: () => new FakeConsumer(),
		topics: ["events"],
		deserialize: () => "row",
	});
	await assert.rejects(
		source.restoreState(
			{ kind: "unknown", offsets: [] },
			sourceContext("bad-state"),
		),
		/unsupported format/,
	);
	await assert.rejects(
		source.restoreState(
			{
				kind: "flink-typescript.kafka-source.v1",
				offsets: [{ topic: "events", partition: 2, offset: "not-an-offset" }],
			},
			sourceContext("bad-offset"),
		),
		/integer strings/,
	);
});

test("Kafka source rejects malformed checkpoint offsets and snapshots before open", async () => {
	const source = kafkaSource({
		createConsumer: () => new FakeConsumer(),
		topics: ["events"],
		deserialize: () => "row",
	});
	for (const offset of [
		null,
		{ topic: "events", partition: "2", offset: "1" },
		{ topic: "events", partition: 2, offset: 1 },
	]) {
		await assert.rejects(
			source.restoreState(
				{ kind: "flink-typescript.kafka-source.v1", offsets: [offset] },
				sourceContext(`bad-offset-shape-${String(offset)}`),
			),
			/invalid offset/,
		);
	}
	assert.throws(
		() => source.snapshotState(sourceContext("kafka-source-not-open"), 1n),
		/not open for execution/,
	);
});

test("Kafka source applies consumer settings, skips stale batches, and drops invalid timestamps", async () => {
	const consumer = new FakeConsumer();
	const context = sourceContext("kafka-source-batch-edges");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events", "archive"],
		fromBeginning: false,
		partitionsConsumedConcurrently: 3,
		deserialize: ({ message }) => message.value.toString(),
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);

	assert.deepEqual(consumer.subscriptions, [
		{ topic: "events", fromBeginning: false },
		{ topic: "archive", fromBeginning: false },
	]);
	assert.equal(consumer.runOptions.partitionsConsumedConcurrently, 3);
	assert.deepEqual(
		await consumer.emit([kafkaMessage(1, "not-running")], {
			isRunning: () => false,
		}),
		[],
	);
	assert.deepEqual(
		await consumer.emit([kafkaMessage(2, "stale")], { isStale: () => true }),
		[],
	);
	assert.deepEqual(
		await consumer.emit([
			{ offset: "3", value: Buffer.from("missing-timestamp") },
			{
				offset: "4",
				value: Buffer.from("invalid-timestamp"),
				timestamp: "not-a-timestamp",
			},
		]),
		["3", "4"],
	);

	const iterator = input[Symbol.asyncIterator]();
	assert.deepEqual(await iterator.next(), {
		value: {
			kind: "record",
			value: "missing-timestamp",
			splitId: '["events",2]',
		},
		done: false,
	});
	assert.deepEqual(await iterator.next(), {
		value: {
			kind: "record",
			value: "invalid-timestamp",
			splitId: '["events",2]',
		},
		done: false,
	});
	await iterator.return();
	await source.close(context);
});

test("Kafka source ignores each rebalance error and continues consuming", async () => {
	const consumer = new FakeConsumer();
	const context = sourceContext("kafka-source-rebalance-errors");
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize({ message }) {
			const value = message.value.toString();
			if (value !== "ready") {
				throw Object.assign(new Error(value), { type: value });
			}
			return value;
		},
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	const iterator = input[Symbol.asyncIterator]();

	for (const [offset, type] of [
		"REBALANCE_IN_PROGRESS",
		"NOT_COORDINATOR_FOR_GROUP",
		"ILLEGAL_GENERATION",
	].entries()) {
		assert.deepEqual(await consumer.emit([kafkaMessage(offset, type)]), []);
	}
	assert.deepEqual(await consumer.emit([kafkaMessage(4, "ready")]), ["4"]);
	assert.deepEqual(await iterator.next(), {
		value: {
			kind: "record",
			value: "ready",
			timestamp: 1_700_000_000_000,
			splitId: '["events",2]',
		},
		done: false,
	});

	await iterator.return();
	await source.close(context);
});

test("Kafka source closes a consumer when startup fails", async () => {
	for (const phase of ["connect", "subscribe"]) {
		const failure = new Error(`Kafka ${phase} failed`);
		const consumer = new FakeConsumer();
		if (phase === "connect") {
			consumer.connect = async () => {
				throw failure;
			};
		} else {
			consumer.subscribe = async () => {
				throw failure;
			};
		}
		const context = sourceContext(`kafka-source-${phase}-failure`);
		const source = kafkaSource({
			createConsumer: () => consumer,
			topics: ["events"],
			deserialize: () => "row",
		});

		await assert.rejects(source.openWithCheckpoints(context), (error) => {
			assert.equal(error, failure);
			return true;
		});
		assert.equal(consumer.stopped, 1);
		assert.equal(consumer.disconnected, 1);
		await source.close(context);
	}
});

test("Kafka sink uses fixed topics and disconnects after send failures", async () => {
	const failure = new Error("Kafka producer send failed");
	let disconnected = 0;
	const producer = {
		connect() {},
		async send() {
			throw failure;
		},
		disconnect() {
			disconnected += 1;
		},
	};
	const context = {
		executionId: "kafka-sink-send-failure",
		jobName: "kafka-test",
		sinkName: "Kafka Sink",
		signal: new AbortController().signal,
		restoredState: new Map(),
		subtaskIndex: 0,
		getMetricGroup: () => ({}),
	};
	const sink = kafkaSink({
		createProducer: () => producer,
		topic: "events",
		batchSize: 1,
		serialize: (value) => ({ value }),
	});
	const writer = sink.createWriter(context);
	await writer.open(context);
	await assert.rejects(
		writer.write(
			(async function* () {
				yield { value: "row" };
			})(),
			context,
		),
		(error) => error === failure,
	);
	await assert.rejects(
		writer.prepareCheckpoint({ checkpointId: 5n, states: new Map() }, context),
		(error) => error === failure,
	);
	await writer.close(context);
	assert.equal(disconnected, 1);
});

test("Kafka sink rejects a record with an empty dynamic topic", async () => {
	let disconnected = 0;
	const context = {
		executionId: "kafka-sink-empty-topic",
		jobName: "kafka-test",
		sinkName: "Kafka Sink",
		signal: new AbortController().signal,
		restoredState: new Map(),
		subtaskIndex: 0,
		getMetricGroup: () => ({}),
	};
	const sink = kafkaSink({
		createProducer: () => ({
			connect() {},
			send() {},
			disconnect() {
				disconnected += 1;
			},
		}),
		topic: () => " ",
		serialize: (value) => ({ value }),
	});
	const writer = sink.createWriter(context);
	await writer.open(context);
	await assert.rejects(
		writer.write(
			(async function* () {
				yield { value: "row" };
			})(),
			context,
		),
		/Kafka sink topic must be non-empty/u,
	);
	await writer.close(context);
	assert.equal(disconnected, 1);
});

/** Opens a source on the consumer and returns its records' iterator. */
async function openKafkaSource(consumer, executionId, options = {}) {
	const context = sourceContext(executionId);
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
		...options,
	});
	await source.restoreState(undefined, context);
	const input = await source.openWithCheckpoints(context);
	const iterator = input[Symbol.asyncIterator]();
	return {
		iterator,
		async close() {
			await iterator.return();
			await source.close(context);
		},
	};
}

test("Kafka source follows KafkaJS when it resets an offset that is out of range", {
	timeout: 10_000,
}, async (t) => {
	const warn = t.mock.method(console, "warn", () => {});
	const consumer = new CrashReportingConsumer();
	const { iterator, close } = await openKafkaSource(consumer, "kafka-reset");
	const emit = (fetchedOffset, messages, overrides) =>
		emitPartition(consumer, 2, messages, {
			batch: { topic: "events", partition: 2, messages, fetchedOffset },
			...overrides,
		});
	const before = emit("4", [kafkaMessage(4, "old")]);
	assert.equal((await iterator.next()).value?.value, "old");
	await before;

	// A batch fetched before a rebalance does not move the position back.
	await emit("0", [kafkaMessage(0, "stale")], { isStale: () => true });
	assert.equal(warn.mock.callCount(), 0);

	// The topic was recreated: position 5 no longer exists, so KafkaJS reads
	// from the start, and its first batch says so.
	const after = emit("0", [kafkaMessage(0, "new-0"), kafkaMessage(1, "new-1")]);
	assert.equal((await iterator.next()).value?.value, "new-0");
	assert.equal((await iterator.next()).value?.value, "new-1");
	assert.deepEqual(await after, ["0", "1"]);
	assert.deepEqual(consumer.seeks, []);
	assert.equal(warn.mock.callCount(), 1);
	assert.match(
		warn.mock.calls[0].arguments[0],
		/reset events\[2\] from offset 5 to 0/u,
	);
	await close();
});

test("Kafka source leaves heartbeat errors to a consumer that reports crashes", {
	timeout: 10_000,
}, async () => {
	const failure = new Error("broker connection closed");
	const heartbeat = async () => {
		throw failure;
	};
	const reporting = new CrashReportingConsumer();
	const source = await openKafkaSource(reporting, "kafka-heartbeat-events");
	// KafkaJS sees its own error, so it can retry, rejoin, or restart.
	await assert.rejects(
		emitPartition(reporting, 2, [kafkaMessage(4, "four")], { heartbeat }),
		(error) => error === failure,
	);
	assert.equal((await source.iterator.next()).value?.value, "four");
	const next = emitPartition(reporting, 2, [kafkaMessage(5, "five")]);
	assert.equal((await source.iterator.next()).value?.value, "five");
	await next;
	await source.close();

	// Without events nothing would report that the consumer gave up.
	const silent = new FakeConsumer();
	const plain = await openKafkaSource(silent, "kafka-heartbeat-silent");
	await silent.emit([kafkaMessage(4, "four")], { heartbeat }).catch(() => {});
	await assert.rejects(async () => {
		while (!(await plain.iterator.next()).done);
	}, /broker connection closed/u);
	await plain.close().catch(() => {});
});

test("Kafka source pauses aligned partitions again after the consumer restarts", async () => {
	const consumer = new CrashReportingConsumer();
	const pauses = [];
	consumer.pause = (topics) => pauses.push(topics);
	consumer.resume = () => {};
	const router = new SourceReaderControlRouter();
	const context = sourceContext("kafka-pause-restart", {
		sourceReaderControl: router,
	});
	const source = kafkaSource({
		createConsumer: () => consumer,
		topics: ["events"],
		deserialize: ({ message }) => message.value.toString(),
	});
	const reader = readSourceInput(7, source, context)[Symbol.asyncIterator]();
	const first = reader.next();
	while (!consumer.runOptions)
		await new Promise((resolve) => setImmediate(resolve));
	consumer.rejoin({ events: [0, 1] });
	await first;
	await router.pauseOrResumeSplits(7, 0, ['["events",0]', '["events",1]'], []);
	await router.pauseOrResumeSplits(7, 0, [], ['["events",0]']);
	pauses.length = 0;

	consumer.crash(new Error("connection lost"), true);
	consumer.rejoin({ events: [0, 1] });
	assert.deepEqual(pauses, [[{ topic: "events", partitions: [1] }]]);
	// A partition that another member owns now is not paused here.
	consumer.rejoin({ events: [0] });
	assert.equal(pauses.length, 1);
	await reader.return();
});

test("Kafka sink sends Uint8Array values as bytes and leaves out undefined headers", async () => {
	const sent = [];
	const env = new StreamExecutionEnvironment();
	const bytes = new TextEncoder().encode("-hi-").subarray(1, 3);
	env.fromElements(1).sinkTo(
		kafkaSink({
			createProducer: () => ({
				async connect() {},
				acknowledgement: "request",
				async send({ messages }) {
					sent.push(...messages);
				},
				async disconnect() {},
			}),
			topic: "events",
			serialize: () => ({
				key: bytes,
				value: bytes,
				headers: { one: bytes, many: [bytes, "text"], none: undefined },
			}),
		}),
	);
	await env.execute("kafka-bytes");
	const expected = Buffer.from("hi");
	assert.deepEqual(sent, [
		{
			key: expected,
			value: expected,
			headers: { one: expected, many: [expected, "text"] },
		},
	]);
	assert.ok(Buffer.isBuffer(sent[0].value));
});

test("Kafka sink rejects incomplete partition receipts and keeps the checkpoint failed", async () => {
	const context = { signal: new AbortController().signal };
	const records = Array.from({ length: 16 }, (_, partition) => ({
		value: { partition, value: "row" },
	}));
	for (const response of [
		undefined,
		{ invalid: true },
		[],
		records.map(() => ({ topicName: "orders", partition: 0 })),
		records.slice(0, 10).map(({ value }) => ({
			topicName: "orders",
			partition: value.partition,
			errorCode: 0,
		})),
		records.map(({ value }) => ({
			topicName: value.partition === 0 ? "other" : "orders",
			partition: value.partition,
		})),
		records.map(({ value }) => ({
			topicName: "orders",
			partition: value.partition,
			errorCode: value.partition === 2 ? 6 : 0,
		})),
	]) {
		let sends = 0;
		const writer = kafkaSink({
			topic: "orders",
			serialize: (value) => value,
			createProducer: () => ({
				connect() {},
				disconnect() {},
				send() {
					sends++;
					return response;
				},
			}),
		}).createWriter(context);
		await writer.open(context);
		await assert.rejects(writer.write(records, context), /Kafka.*receipt/i);
		await assert.rejects(
			writer.prepareCheckpoint({}, context),
			/Kafka.*receipt/i,
		);
		await writer.close(context);
		assert.equal(sends, 1);
	}
});

test("Kafka sink waits for in-flight writes and isolates automatic partition choices", async () => {
	const context = { signal: new AbortController().signal };
	const pending = Promise.withResolvers();
	const started = Promise.withResolvers();
	const sent = [];
	const writer = kafkaSink({
		topic: "orders",
		serialize: (value) => value,
		createProducer: () => ({
			connect() {},
			disconnect() {},
			async send({ messages }) {
				sent.push(messages.map((message) => message.value));
				started.resolve();
				await pending.promise;
				return [
					{
						topicName: "orders",
						partition: messages[0].partition ?? 1,
						errorCode: 0,
					},
				];
			},
		}),
	}).createWriter(context);
	await writer.open(context);
	const writing = writer.write(
		[{ value: { value: "a" } }, { value: { value: "b" } }],
		context,
	);
	await started.promise;
	let checkpointed = false;
	const checkpoint = writer.prepareCheckpoint({}, context).then(() => {
		checkpointed = true;
	});
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(checkpointed, false);
	pending.resolve();
	assert.equal(await writing, 2);
	await checkpoint;
	assert.deepEqual(sent, [["a"], ["b"]]);
	await writer.close(context);
});
