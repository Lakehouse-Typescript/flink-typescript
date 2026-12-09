import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
import { kafkaSink, kafkaSource } from "../dist/stream/kafka-connector.js";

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
