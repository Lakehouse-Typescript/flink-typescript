import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { Kafka, logLevel } from "kafkajs";
import {
	kafkaParallelSource,
	StreamExecutionEnvironment,
} from "../dist/index.js";

const NON_EMPTY_GROUP = 68;
const GROUP_ID_NOT_FOUND = 69;

async function deleteTestGroup(admin, groupId) {
	const deadline = Date.now() + 15_000;
	while (true) {
		try {
			await admin.deleteGroups([groupId]);
			return;
		} catch (error) {
			if (error?.name !== "KafkaJSDeleteGroupsError" || !error.groups?.length)
				throw error;
			if (
				error.groups.every(({ errorCode }) => errorCode === GROUP_ID_NOT_FOUND)
			)
				return;
			if (
				!error.groups.every(({ errorCode }) => errorCode === NON_EMPTY_GROUP) ||
				Date.now() >= deadline
			)
				throw error;
			await sleep(100);
		}
	}
}

test("Kafka broker restores a rescaled source behind committed offsets", {
	skip: !process.env.KAFKA_BROKERS,
	timeout: 120_000,
}, async () => {
	const kafka = new Kafka({
		brokers: process.env.KAFKA_BROKERS.split(","),
		logLevel: logLevel.ERROR,
	});
	const admin = kafka.admin();
	const producer = kafka.producer();
	const topic = `flink-source-test-${randomUUID()}`;
	const partitions = [0, 1, 2, 3, 4];
	const snapshots = new Map();
	const jobs = [];
	let created = false;
	const waitFor = async (predicate, label) => {
		const deadline = Date.now() + 45_000;
		while (!predicate()) {
			for (const job of jobs) if (job.failure) throw job.failure;
			if (Date.now() >= deadline)
				throw new Error(`Timed out waiting for ${label}`);
			await new Promise((resolve) => setTimeout(resolve, 25));
		}
	};
	const send = (round, selected = partitions) =>
		producer.send({
			topic,
			messages: selected.map((partition) => ({
				partition,
				value: `${round}:${partition}`,
			})),
		});
	const start = (parallelism, restore) => {
		const values = [];
		const joined = new Set();
		const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
		env.setSavepointStorage({
			async save(path, state) {
				snapshots.set(path, state);
			},
			async load(path) {
				return snapshots.get(path);
			},
		});
		if (restore) env.restoreFromSavepoint(restore);
		const source = kafkaParallelSource({
			groupId: topic,
			createAdmin: () => kafka.admin(),
			topics: [topic],
			fromBeginning: false,
			createConsumer: (context, partitionAssigner) => {
				const consumer = kafka.consumer({
					groupId: topic,
					partitionAssigners: [partitionAssigner],
				});
				consumer.on(consumer.events.GROUP_JOIN, () =>
					joined.add(context.subtaskIndex),
				);
				return consumer;
			},
			deserialize: ({ message }) => message.value.toString(),
		});
		env
			.fromSource(source, "Kafka")
			.setParallelism(parallelism)
			.uid("kafka")
			.forEach((value) => {
				values.push(value);
			});
		const job = env.submit("kafka-broker-test");
		const running = { job, failure: undefined };
		jobs.push(running);
		void job.completion.catch((error) => {
			running.failure = error;
		});
		return { job, values, joined };
	};
	try {
		await admin.connect();
		await producer.connect();
		await admin.createTopics({
			topics: [
				{ topic, numPartitions: partitions.length, replicationFactor: 1 },
			],
		});
		created = true;
		await send("history");
		const first = start(2);
		await waitFor(() => first.joined.size === 2, "initial group join");
		await send("first", partitions.slice(0, 4));
		await waitFor(() => first.values.length >= 4, "initial records");
		await first.job.triggerSavepoint("memory://kafka-broker-test");
		await send("second");
		await waitFor(() => first.values.length >= 9, "later records");
		first.job.cancel(new Error("first stopped"));
		await assert.rejects(first.job.completion, /first stopped/u);
		jobs[0].failure = undefined;
		await admin.setOffsets({
			groupId: topic,
			topic,
			partitions: partitions.map((partition) => ({
				partition,
				offset: partition === 4 ? "2" : "3",
			})),
		});
		const second = start(3, "memory://kafka-broker-test");
		await waitFor(
			() => second.values.length >= partitions.length,
			"restored records",
		);
		assert.deepEqual(
			[...second.values].sort(),
			partitions.map((p) => `second:${p}`).sort(),
		);
		second.job.cancel(new Error("second stopped"));
		await assert.rejects(second.job.completion, /second stopped/u);
	} finally {
		for (const { job } of jobs) job.cancel(new Error("cleanup"));
		await Promise.allSettled(jobs.map(({ job }) => job.completion));
		try {
			if (created) {
				try {
					await deleteTestGroup(admin, topic);
				} finally {
					await admin.deleteTopics({ topics: [topic] });
				}
			}
		} finally {
			await producer.disconnect();
			await admin.disconnect();
		}
	}
});
