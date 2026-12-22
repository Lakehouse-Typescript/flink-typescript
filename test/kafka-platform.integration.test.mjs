import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { LocalTable } from "iceberg-typescript/table";
import { Kafka, logLevel } from "kafkajs";
import {
	kafkaSink,
	kafkaSource,
	StreamExecutionEnvironment,
} from "../dist/index.js";
import { icebergCheckpointedAppendSink } from "../dist/iceberg/index.js";

const kafkaPlatformTestingPath = resolve(
	dirname(fileURLToPath(import.meta.url)),
	"../../kafka-platform/dist/testing/index.js",
);

function waitFor(promise, label, timeoutMs = 30_000) {
	let timer;
	return Promise.race([
		promise,
		new Promise((_, reject) => {
			timer = setTimeout(
				() => reject(new Error(`Timed out waiting for ${label}`)),
				timeoutMs,
			);
		}),
	]).finally(() => clearTimeout(timer));
}

test("Flink streams Kafka records through an embedded Kafka platform broker", {
	skip: !existsSync(kafkaPlatformTestingPath),
	timeout: 120_000,
}, async () => {
	const { createKafkaTestBroker } = await import(
		pathToFileURL(kafkaPlatformTestingPath).href
	);
	const broker = await createKafkaTestBroker();
	const tableDirectory = await mkdtemp(
		join(tmpdir(), "flink-kafka-iceberg-integration-"),
	);
	const kafka = new Kafka({
		brokers: broker.brokers,
		logLevel: logLevel.NOTHING,
	});
	const admin = kafka.admin();
	const inputProducer = kafka.producer();
	const outputConsumer = kafka.consumer({
		groupId: `flink-output-${randomUUID()}`,
	});
	const inputTopic = `flink-input-${randomUUID()}`;
	const outputTopic = `flink-output-${randomUUID()}`;
	let execution;
	let outputRun;
	let outputTimer;

	try {
		const table = await LocalTable.create(tableDirectory, {
			type: "struct",
			"schema-id": 0,
			"identifier-field-ids": [1],
			fields: [
				{ id: 1, name: "id", type: "string", required: true },
				{ id: 2, name: "amount", type: "int", required: true },
			],
		});
		await admin.connect();
		await admin.createTopics({
			topics: [
				{ topic: inputTopic, numPartitions: 1, replicationFactor: 1 },
				{ topic: outputTopic, numPartitions: 1, replicationFactor: 1 },
			],
		});
		await inputProducer.connect();
		await outputConsumer.connect();
		await outputConsumer.subscribe({ topic: outputTopic, fromBeginning: true });

		const outputRecords = [];
		let resolveOutput;
		let rejectOutput;
		const receivedOutput = new Promise((resolve, reject) => {
			resolveOutput = resolve;
			rejectOutput = reject;
		});
		outputTimer = setTimeout(
			() =>
				rejectOutput(
					new Error("Timed out waiting for Flink Kafka sink records"),
				),
			30_000,
		);
		outputRun = outputConsumer
			.run({
				eachMessage: async ({ message }) => {
					if (message.value === null) return;
					outputRecords.push(JSON.parse(message.value.toString("utf8")));
					if (outputRecords.length === 2) resolveOutput();
				},
			})
			.catch(rejectOutput);

		let resolveInputJoined;
		const inputJoined = new Promise((resolve) => {
			resolveInputJoined = resolve;
		});
		const environment = new StreamExecutionEnvironment();
		const source = kafkaSource({
			createConsumer() {
				const consumer = kafka.consumer({
					groupId: `flink-input-${randomUUID()}`,
				});
				consumer.on(consumer.events.GROUP_JOIN, resolveInputJoined);
				return consumer;
			},
			topics: [inputTopic],
			fromBeginning: true,
			deserialize: ({ message }) => {
				if (message.value === null) {
					throw new Error("Kafka input record has no value");
				}
				return JSON.parse(message.value.toString("utf8"));
			},
		});
		const sink = kafkaSink({
			createProducer: () => kafka.producer(),
			topic: outputTopic,
			batchSize: 1,
			serialize: (record) => ({
				key: record.id,
				value: JSON.stringify(record),
			}),
		});
		const mapped = environment
			.fromSource(source, "Kafka platform input")
			.map((record) => ({ ...record, amount: record.amount * 2 }));
		mapped.sinkTo(sink, "Kafka platform output");
		mapped.sinkTo(
			icebergCheckpointedAppendSink(table, {
				jobId: "embedded-kafka-round-trip",
				sinkId: "iceberg-output",
				checkpointEveryRecords: 1,
			}),
			{ name: "Iceberg platform output", deliveryGuarantee: "at-least-once" },
		);
		execution = environment.submit("embedded-kafka-round-trip");
		await waitFor(inputJoined, "Flink Kafka source group join");
		await inputProducer.send({
			topic: inputTopic,
			messages: [
				{ key: "a", value: JSON.stringify({ id: "a", amount: 2 }) },
				{ key: "b", value: JSON.stringify({ id: "b", amount: 7 }) },
			],
		});
		await waitFor(receivedOutput, "Flink Kafka sink output");
		assert.deepEqual(
			outputRecords.sort((left, right) => left.id.localeCompare(right.id)),
			[
				{ id: "a", amount: 4 },
				{ id: "b", amount: 14 },
			],
		);
		const deadline = Date.now() + 30_000;
		let icebergRecords = [];
		while (Date.now() < deadline && icebergRecords.length < 2) {
			icebergRecords = [];
			for await (const record of (await table.refresh()).scan()) {
				icebergRecords.push(record);
			}
			if (icebergRecords.length < 2) {
				await new Promise((resolve) => setTimeout(resolve, 25));
			}
		}
		assert.deepEqual(
			icebergRecords
				.map(({ id, amount }) => ({ id, amount }))
				.sort((left, right) => left.id.localeCompare(right.id)),
			[
				{ id: "a", amount: 4 },
				{ id: "b", amount: 14 },
			],
		);
	} finally {
		clearTimeout(outputTimer);
		if (execution) {
			execution.cancel(new Error("Kafka integration test complete"));
			await execution.completion.catch(() => undefined);
		}
		if (outputRun) {
			await outputConsumer.stop().catch(() => undefined);
			await outputRun;
		}
		await Promise.allSettled([
			outputConsumer.disconnect(),
			inputProducer.disconnect(),
			admin.disconnect(),
		]);
		await broker.close();
		await rm(tableDirectory, { recursive: true, force: true });
	}
});
