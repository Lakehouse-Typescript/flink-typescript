import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
import { kafkaSink, kafkaSource } from "../dist/stream/kafka-connector.js";
import { MetricRegistry } from "../dist/stream/metrics.js";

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

test("Kafka offset commit failures fall back to warnings", {
	timeout: 10_000,
}, async () => {
	const warnings = [];
	const originalWarn = console.warn;
	console.warn = (...args) => warnings.push(args);
	try {
		for (const onCommitError of [
			undefined,
			() => {
				throw new Error("handler failed");
			},
		]) {
			const consumer = new FakeConsumer();
			consumer.commitOffsets = () => {
				throw new Error("broker unavailable");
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
			source.snapshotState(context, 1n);
			await source.notifyCheckpointComplete(1n, context);
			// A synchronous failure must not block later commits.
			source.snapshotState(context, 2n);
			await source.notifyCheckpointComplete(2n, context);
			await iterator.return();
			await source.close(context);
		}
	} finally {
		console.warn = originalWarn;
	}
	assert.deepEqual(
		warnings.map(([message]) => String(message)),
		[
			"Kafka offset commit for checkpoint 1 failed:",
			"Kafka offset commit for checkpoint 2 failed:",
			"Kafka offset commit error handler failed:",
			"Kafka offset commit for checkpoint 1 failed:",
			"Kafka offset commit error handler failed:",
			"Kafka offset commit for checkpoint 2 failed:",
		],
	);
});

test("Kafka sink batches messages and flushes before checkpoint acknowledgement", async () => {
	const sends = [];
	const producer = {
		connected: 0,
		disconnected: 0,
		async connect() {
			this.connected += 1;
		},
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
