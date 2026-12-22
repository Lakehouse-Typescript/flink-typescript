import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { dirname, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { Kafka, logLevel } from "kafkajs";
import {
	kafkaParallelSource,
	OutputTag,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

const brokerPath = resolve(
	dirname(fileURLToPath(import.meta.url)),
	"../../kafka-platform/dist/testing/index.js",
);

test("a delayed Kafka partition holds back the parallel source watermark", {
	skip: !existsSync(brokerPath),
	timeout: 90_000,
}, async () => {
	const { createKafkaTestBroker } = await import(
		pathToFileURL(brokerPath).href
	);
	const broker = await createKafkaTestBroker();
	const kafka = new Kafka({
		brokers: broker.brokers,
		logLevel: logLevel.NOTHING,
	});
	const admin = kafka.admin();
	const producer = kafka.producer();
	const topic = `flink-watermarks-${randomUUID()}`;
	const observed = new Set();
	const windows = [];
	const late = [];
	const joined = new Set();
	let job;
	let failure;
	const waitFor = async (predicate, label) => {
		const deadline = Date.now() + 30_000;
		while (!predicate()) {
			if (failure) throw failure;
			if (Date.now() >= deadline)
				throw new Error(`Timed out waiting for ${label}`);
			await new Promise((resolve) => setTimeout(resolve, 25));
		}
	};
	const send = (partition, timestamps) =>
		producer.send({
			topic,
			messages: timestamps.map((at) => ({ partition, value: String(at) })),
		});
	try {
		await admin.connect();
		await producer.connect();
		await admin.createTopics({ topics: [{ topic, numPartitions: 2 }] });
		const source = kafkaParallelSource({
			groupId: topic,
			topics: [topic],
			fromBeginning: true,
			createAdmin: () => kafka.admin(),
			createConsumer(context, partitionAssigner) {
				const consumer = kafka.consumer({
					groupId: topic,
					partitionAssigners: [partitionAssigner],
				});
				consumer.on(consumer.events.GROUP_JOIN, () =>
					joined.add(context.subtaskIndex),
				);
				return consumer;
			},
			deserialize: ({ message }) => Number(message.value.toString()),
		});
		const env = new StreamExecutionEnvironment();
		const lateTag = new OutputTag("late");
		const result = env
			.fromSource(source, "Kafka")
			.setParallelism(2)
			.assignTimestampsAndWatermarks(
				(value) => value,
				WatermarkStrategy.forGenerator(() => ({
					onEvent(value, timestamp, output) {
						observed.add(value);
						output.emitWatermark(timestamp);
					},
					onPeriodicEmit() {},
				})),
			)
			.setParallelism(1)
			.keyBy(() => "all")
			.windowTumbling(10)
			.sideOutputLateData(lateTag)
			.aggregate({
				createAccumulator: () => 0,
				add: (_, count) => count + 1,
				getResult: (count) => count,
				merge: (a, b) => a + b,
			});
		result.forEach((count) => {
			windows.push(count);
		});
		result.getSideOutput(lateTag).forEach((value) => {
			late.push(value);
		});
		job = env.submit("parallel-kafka-watermarks");
		void job.completion.catch((error) => {
			failure = error;
		});
		await waitFor(() => joined.size === 2, "both readers to join");
		await send(
			0,
			Array.from({ length: 30 }, (_, index) => 100 + index),
		);
		await waitFor(() => observed.has(129), "the first partition");
		await send(
			1,
			Array.from({ length: 30 }, (_, index) => index),
		);
		await waitFor(() => observed.has(29), "the delayed partition");
		await Promise.all([send(0, [1000]), send(1, [1000])]);
		await waitFor(() => windows.length >= 6, "the completed windows");
		assert.deepEqual(late, []);
		assert.deepEqual(
			[...windows].sort((a, b) => a - b),
			[10, 10, 10, 10, 10, 10],
		);
	} finally {
		if (job) {
			job.cancel(new Error("Kafka watermark test complete"));
			await job.completion.catch(() => {});
		}
		await Promise.allSettled([producer.disconnect(), admin.disconnect()]);
		await broker.close();
	}
});
