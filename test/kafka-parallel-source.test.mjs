import assert from "node:assert/strict";
import test from "node:test";
import { AssignerProtocol } from "kafkajs";
import {
	kafkaParallelSource,
	OutputTag,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";
import {
	kafkaPartitionOwner,
	loadKafkaPartitionAssigner,
} from "../dist/stream/kafka-partition-assigner.js";

const topics = ["orders", "payments"];
const parallelOptions = {
	groupId: "parallel-kafka",
	createAdmin: () => ({
		async connect() {},
		async disconnect() {},
		async fetchOffsets() {
			return [];
		},
		async fetchTopicOffsets() {
			return [];
		},
	}),
};
const cluster = {
	findTopicPartitionMetadata: () =>
		[0, 1, 2, 3, 4].map((partitionId) => ({ partitionId })),
};

async function assigners(parallelism) {
	return Promise.all(
		Array.from({ length: parallelism }, async (_, index) =>
			(await loadKafkaPartitionAssigner(index, parallelism))({ cluster }),
		),
	);
}

function members(readers, subscriptions = topics) {
	return readers.map((reader, index) => ({
		memberId: `member-${index}`,
		memberMetadata: reader.protocol({ topics: subscriptions }).metadata,
	}));
}

function decode(assignments) {
	return Object.fromEntries(
		assignments.map(({ memberId, memberAssignment }) => [
			memberId,
			AssignerProtocol.MemberAssignment.decode(memberAssignment).assignment,
		]),
	);
}

test("Kafka assignment keeps partitions with their subtask through group changes", async () => {
	assert.equal(kafkaPartitionOwner("orders", 0, 2), 1);
	assert.equal(kafkaPartitionOwner("a", 0, 2), 1);
	assert.equal(kafkaPartitionOwner("b", 0, 2), 0);
	const readers = await assigners(3);
	const group = members(readers);
	assert.deepEqual(
		decode(await readers[0].assign({ members: group, topics })),
		{
			"member-0": { orders: [0, 3], payments: [0, 3] },
			"member-1": { orders: [1, 4], payments: [1, 4] },
			"member-2": { orders: [2], payments: [2] },
		},
	);
	assert.deepEqual(
		decode(await readers[1].assign({ members: [group[2], group[0]], topics })),
		{
			"member-2": { orders: [2], payments: [2] },
			"member-0": { orders: [0, 3], payments: [0, 3] },
		},
	);
	await assert.rejects(
		readers[0].assign({ members: [group[0], group[0]], topics }),
		/conflicting/u,
	);
	await assert.rejects(
		readers[0].assign({ members: group, topics: ["other"] }),
		/subscribe/u,
	);
	await assert.rejects(
		readers[0].assign({
			members: [
				{
					memberId: "bad",
					memberMetadata: AssignerProtocol.MemberMetadata.encode({
						version: 0,
						topics,
						userData: Buffer.from('{"index":-1,"parallelism":3}'),
					}),
				},
			],
			topics,
		}),
		/invalid/u,
	);
	await assert.rejects(loadKafkaPartitionAssigner(3, 3), RangeError);
	await assert.rejects(loadKafkaPartitionAssigner(0, 0), RangeError);
});

class Consumer {
	listeners = new Map();
	seeks = [];
	async connect() {}
	async subscribe() {}
	run(options) {
		this.options = options;
	}
	async stop() {}
	async disconnect() {}
	async commitOffsets() {}
	seek(offset) {
		this.seeks.push(offset);
	}
	on(name, listener) {
		this.listeners.set(name, listener);
		return () => this.listeners.delete(name);
	}
	join(
		memberAssignment,
		groupProtocol = "FlinkTypeScriptPartitionAssignment",
		groupId = parallelOptions.groupId,
	) {
		this.listeners.get("consumer.group_join")({
			payload: {
				memberAssignment,
				groupProtocol,
				groupId,
			},
		});
	}
	async emit(partition, offset) {
		await this.options.eachBatch({
			batch: {
				topic: "orders",
				partition,
				messages: [{ offset: String(offset), value: `v${offset}` }],
			},
			resolveOffset() {},
			async heartbeat() {},
			isRunning: () => true,
			isStale: () => false,
		});
	}
}

function context(index, parallelism) {
	return {
		executionId: "parallel-kafka",
		jobName: "parallel-kafka",
		subtaskIndex: index,
		operatorParallelism: parallelism,
		signal: new AbortController().signal,
		restoredState: new Map(),
	};
}

async function nextRecord(iterator) {
	while (true) {
		const event = (await iterator.next()).value;
		if (event.kind === "record") return event;
	}
}

test("parallel Kafka readers restore and rescale partition offsets", async () => {
	const consumers = [];
	const source = kafkaParallelSource({
		...parallelOptions,
		topics: ["orders"],
		createConsumer(ctx, assigner) {
			assert.equal(typeof assigner, "function");
			const consumer = new Consumer();
			consumers[ctx.subtaskIndex] = consumer;
			return consumer;
		},
		deserialize: ({ message }) => message.value,
	});
	const readers = await source.createSubtaskSources(2, context(0, 2), []);
	const contexts = [context(0, 2), context(1, 2)];
	const iterators = [];
	for (let i = 0; i < readers.length; i++) {
		await readers[i].restoreState(undefined, contexts[i]);
		iterators.push(
			(await readers[i].openWithCheckpoints(contexts[i]))[
				Symbol.asyncIterator
			](),
		);
	}
	consumers[0].join({ orders: [1, 3] });
	consumers[1].join({ orders: [0, 2, 4] });
	for (const partition of [0, 1, 2, 3]) {
		const owner = kafkaPartitionOwner("orders", partition, 2);
		await consumers[owner].emit(partition, partition + 10);
		assert.equal(
			(await nextRecord(iterators[owner])).value,
			`v${partition + 10}`,
		);
	}
	const states = new Map(
		readers.map((reader, index) => [
			index,
			reader.snapshotState(contexts[index], 1n),
		]),
	);
	for (let i = 0; i < readers.length; i++) await readers[i].close(contexts[i]);
	const rescaled = await source.rescaleSubtaskStates(
		2,
		3,
		states,
		context(0, 3),
	);
	assert.deepEqual(
		[...rescaled].map(([index, state]) => [
			index,
			state.offsets
				.map((o) => [o.partition, o.offset])
				.sort(([a], [b]) => a - b),
		]),
		[
			[
				0,
				[
					[0, "11"],
					[3, "14"],
				],
			],
			[1, [[1, "12"]]],
			[2, [[2, "13"]]],
		],
	);
	const restored = await source.createSubtaskSources(3, context(0, 3), []);
	const ctx = context(2, 3);
	await restored[2].restoreState(rescaled.get(2), ctx);
	const iterator = (await restored[2].openWithCheckpoints(ctx))[
		Symbol.asyncIterator
	]();
	consumers[2].join({ orders: [2] });
	await consumers[2].emit(2, 0);
	assert.deepEqual(consumers[2].seeks, [
		{ topic: "orders", partition: 2, offset: "13" },
	]);
	await consumers[2].emit(2, 13);
	assert.equal((await nextRecord(iterator)).value, "v13");
	await restored[2].close(ctx);
	assert.throws(
		() =>
			source.rescaleSubtaskStates(
				2,
				3,
				new Map([
					[0, states.get(1)],
					[1, states.get(0)],
				]),
				ctx,
			),
		/conflicting/u,
	);
});

test("parallel Kafka sources reject consumers with incorrect ownership", async () => {
	for (const assignment of [
		[{ orders: [0] }, "Other"],
		[{ orders: [0] }, "FlinkTypeScriptPartitionAssignment"],
		[{ unexpected: [0] }, "FlinkTypeScriptPartitionAssignment"],
		[{ orders: [1] }, "FlinkTypeScriptPartitionAssignment", "other-group"],
	]) {
		let consumer;
		const source = kafkaParallelSource({
			...parallelOptions,
			topics: ["orders"],
			createConsumer: () => (consumer = new Consumer()),
			deserialize: ({ message }) => message.value,
		});
		const reader = (await source.createSubtaskSources(2, context(0, 2), []))[0];
		const ctx = context(0, 2);
		const iterator = (await reader.openWithCheckpoints(ctx))[
			Symbol.asyncIterator
		]();
		consumer.join(...assignment);
		await assert.rejects(iterator.next(), /Kafka/u);
		await reader.close(ctx);
	}
});

test("parallel Kafka readers start partitions found later at their beginning", async () => {
	// The enumerator resolves where known partitions start, so the consumer's
	// own setting applies only to partitions created while the job runs.
	for (const fromBeginning of [undefined, false, true]) {
		const consumer = new Consumer();
		const subscriptions = [];
		consumer.subscribe = async (subscription) => {
			subscriptions.push(subscription);
		};
		const source = kafkaParallelSource({
			...parallelOptions,
			topics: ["orders"],
			...(fromBeginning !== undefined && { fromBeginning }),
			createConsumer: () => consumer,
			deserialize: ({ message }) => message.value,
		});
		const ctx = context(0, 2);
		const reader = (await source.createSubtaskSources(2, ctx, []))[0];
		await reader.restoreState(undefined, ctx);
		await reader.openWithCheckpoints(ctx);
		assert.deepEqual(subscriptions, [{ topic: "orders", fromBeginning: true }]);
		await reader.close(ctx);
	}
});

test("Kafka seeks restored partitions on assignment without waiting for a batch", async () => {
	for (const failure of [undefined, new Error("seek failed")]) {
		const consumer = new Consumer();
		if (failure)
			consumer.seek = async () => {
				throw failure;
			};
		const source = kafkaParallelSource({
			...parallelOptions,
			topics: ["orders"],
			createConsumer: () => consumer,
			deserialize: ({ message }) => message.value,
		});
		const reader = (await source.createSubtaskSources(2, context(0, 2), []))[0];
		const ctx = context(0, 2);
		await reader.restoreState(
			{
				kind: "flink-typescript.kafka-source.v1",
				offsets: [{ topic: "orders", partition: 1, offset: "17" }],
			},
			ctx,
		);
		const iterator = (await reader.openWithCheckpoints(ctx))[
			Symbol.asyncIterator
		]();
		consumer.join({ orders: [1] });
		if (failure)
			await assert.rejects(async () => {
				while (!(await iterator.next()).done) {}
			}, /seek failed/u);
		else
			assert.deepEqual(consumer.seeks, [
				{ topic: "orders", partition: 1, offset: "17" },
			]);
		await reader.close(ctx);
	}
});

test("parallel Kafka checkpoints include idle partitions before the first batch", async () => {
	const source = kafkaParallelSource({
		...parallelOptions,
		topics: ["orders"],
		createAdmin: () => ({
			async connect() {},
			async disconnect() {},
			async fetchOffsets() {
				return [];
			},
			async fetchTopicOffsets() {
				return [0, 1, 2, 3, 4].map((partition) => ({
					partition,
					low: "0",
					high: "9",
				}));
			},
		}),
		createConsumer: () => new Consumer(),
		deserialize: ({ message }) => message.value,
	});
	const readers = await source.createSubtaskSources(2, context(0, 2), []);
	const states = new Map();
	for (let index = 0; index < readers.length; index++) {
		const ctx = context(index, 2);
		await readers[index].openWithCheckpoints(ctx);
		states.set(index, readers[index].snapshotState(ctx, 1n));
		await readers[index].close(ctx);
	}
	const offsets = [...states.values()].flatMap((state) => state.offsets);
	assert.deepEqual(offsets.map((o) => o.partition).sort(), [0, 1, 2, 3, 4]);
	assert.ok(offsets.every((o) => o.offset === "9"));
	const rescaled = await source.rescaleSubtaskStates(
		2,
		3,
		states,
		context(0, 3),
	);
	const restored = await source.createSubtaskSources(3, context(0, 3), []);
	for (let index = 0; index < restored.length; index++) {
		const ctx = context(index, 3);
		await restored[index].restoreState(rescaled.get(index), ctx);
		await restored[index].openWithCheckpoints(ctx);
		assert.ok(
			restored[index]
				.snapshotState(ctx, 2n)
				.offsets.every((o) => o.offset === "9"),
		);
		await restored[index].close(ctx);
	}
});

test("new Kafka partitions keep their earliest position across a stale batch", async () => {
	let consumer;
	const source = kafkaParallelSource({
		...parallelOptions,
		topics: ["orders"],
		createConsumer: () => (consumer = new Consumer()),
		deserialize: ({ message }) => message.value,
	});
	const ctx = context(0, 2);
	const reader = (await source.createSubtaskSources(2, ctx, []))[0];
	await reader.openWithCheckpoints(ctx);
	consumer.join({ orders: [1] });
	await consumer.options.eachBatch({
		batch: {
			topic: "orders",
			partition: 1,
			messages: [{ offset: "30", value: "stale" }],
		},
		isRunning: () => true,
		isStale: () => true,
		resolveOffset() {},
		async heartbeat() {},
	});
	consumer.join({ orders: [1] });
	assert.deepEqual(
		consumer.seeks.map((seek) => seek.offset),
		["-2", "-2"],
	);
	await reader.close(ctx);
});

test("parallel Kafka source savepoints restore through the execution graph at new parallelism", {
	timeout: 30_000,
}, async () => {
	const savepoints = new Map();
	const running = [];
	const waitFor = async (predicate) => {
		const deadline = Date.now() + 15_000;
		while (!predicate()) {
			if (Date.now() > deadline)
				throw new Error("Timed out waiting for Kafka readers");
			await new Promise((resolve) => setTimeout(resolve, 10));
		}
	};
	const start = (parallelism, restore) => {
		const consumers = new Map();
		const values = [];
		const env = new StreamExecutionEnvironment().enableCheckpointing(50);
		env.setSavepointStorage({
			async save(path, snapshot) {
				savepoints.set(path, snapshot);
			},
			async load(path) {
				return savepoints.get(path);
			},
		});
		if (restore) env.restoreFromSavepoint(restore);
		const source = kafkaParallelSource({
			...parallelOptions,
			topics: ["orders"],
			createConsumer(ctx, assigner) {
				const index = ctx.subtaskIndex ?? 0;
				const consumer = new Consumer();
				const run = consumer.run.bind(consumer);
				consumer.run = (options) => {
					run(options);
					consumer.join(
						{
							orders: [0, 1, 2, 3, 4].filter(
								(p) => kafkaPartitionOwner("orders", p, parallelism) === index,
							),
						},
						assigner({ cluster }).name,
					);
				};
				consumers.set(index, consumer);
				return consumer;
			},
			deserialize: ({ message, partition }) => ({
				value: message.value,
				partition,
			}),
		});
		env
			.fromSource(source, "Kafka")
			.setParallelism(parallelism)
			.uid("kafka")
			.forEach((value) => {
				values.push(value);
			});
		const job = env.submit("parallel-kafka-savepoint");
		void job.completion.catch(() => {});
		running.push(job);
		return { job, consumers, values };
	};
	try {
		const first = start(2);
		await waitFor(
			() =>
				first.consumers.size === 2 &&
				[...first.consumers.values()].every((c) => c.options),
		);
		for (const partition of [0, 1, 2, 3])
			await first.consumers
				.get(kafkaPartitionOwner("orders", partition, 2))
				.emit(partition, 10 + partition);
		await waitFor(() => first.values.length === 4);
		assert.equal(
			await first.job.triggerSavepoint("memory://parallel-kafka"),
			"memory://parallel-kafka",
		);
		first.job.cancel(new Error("first stopped"));
		await assert.rejects(first.job.completion, /first stopped/u);
		const second = start(3, "memory://parallel-kafka");
		await waitFor(
			() =>
				second.consumers.size === 3 &&
				[...second.consumers.values()].every((c) => c.options),
		);
		for (const partition of [0, 1, 2, 3]) {
			const consumer = second.consumers.get(
				kafkaPartitionOwner("orders", partition, 3),
			);
			await consumer.emit(partition, 0);
			assert.ok(
				consumer.seeks.some(
					(seek) =>
						seek.topic === "orders" &&
						seek.partition === partition &&
						seek.offset === String(11 + partition),
				),
			);
			await consumer.emit(partition, 11 + partition);
		}
		await waitFor(() => second.values.length === 4);
		assert.deepEqual(
			second.values.map((v) => v.partition).sort(),
			[0, 1, 2, 3],
		);
		second.job.cancel(new Error("second stopped"));
		await assert.rejects(second.job.completion, /second stopped/u);
	} finally {
		for (const job of running) job.cancel(new Error("cleanup"));
		await Promise.allSettled(running.map((job) => job.completion));
	}
});

test("slow Kafka partitions hold back the watermark before their first record", {
	timeout: 90_000,
}, async () => {
	const consumers = new Map();
	const windows = [];
	const late = [];
	const seen = [];
	const waitFor = async (predicate) => {
		const deadline = Date.now() + 30_000;
		while (!predicate()) {
			if (Date.now() > deadline)
				throw new Error("Timed out waiting for Kafka records");
			await new Promise((resolve) => setTimeout(resolve, 10));
		}
	};
	const source = kafkaParallelSource({
		...parallelOptions,
		topics: ["orders"],
		createConsumer(ctx, assigner) {
			const consumer = new Consumer();
			const run = consumer.run.bind(consumer);
			consumer.run = (options) => {
				run(options);
				consumer.join(
					{
						orders: [0, 1].filter(
							(p) => kafkaPartitionOwner("orders", p, 2) === ctx.subtaskIndex,
						),
					},
					assigner({ cluster }).name,
				);
			};
			consumers.set(ctx.subtaskIndex, consumer);
			return consumer;
		},
		deserialize: ({ message }) => JSON.parse(message.value),
	});
	const env = new StreamExecutionEnvironment();
	const tag = new OutputTag("late");
	const result = env
		.fromSource(source, "Kafka")
		.setParallelism(2)
		.assignTimestampsAndWatermarks(
			(event) => event.at,
			WatermarkStrategy.forGenerator(() => ({
				onEvent(event, timestamp, output) {
					output.emitWatermark(timestamp);
					if (timestamp === 29 || timestamp === 129) seen.push(event.fast);
				},
				onPeriodicEmit() {},
			})),
		)
		.setParallelism(1)
		.keyBy(() => "all")
		.windowTumbling(10)
		.sideOutputLateData(tag)
		.aggregate({
			createAccumulator: () => 0,
			add: (_, n) => n + 1,
			getResult: (n) => n,
			merge: (a, b) => a + b,
		});
	result.forEach((value) => {
		windows.push(value);
	});
	result.getSideOutput(tag).forEach((value) => {
		late.push(value);
	});
	const job = env.submit("parallel-kafka-watermarks");
	void job.completion.catch(() => {});
	const emit = async (partition, start, fast) => {
		const consumer = consumers.get(kafkaPartitionOwner("orders", partition, 2));
		await consumer.options.eachBatch({
			batch: {
				topic: "orders",
				partition,
				messages: Array.from({ length: 30 }, (_, i) => ({
					offset: String(i),
					value: JSON.stringify({ at: start + i, fast }),
				})),
			},
			resolveOffset() {},
			async heartbeat() {},
			isRunning: () => true,
			isStale: () => false,
		});
	};
	try {
		await waitFor(
			() =>
				consumers.size === 2 && [...consumers.values()].every((c) => c.options),
		);
		await emit(0, 100, true);
		await waitFor(() => seen.includes(true));
		await emit(1, 0, false);
		await waitFor(() => windows.length >= 3);
		assert.deepEqual(late, []);
		assert.equal(
			windows.reduce((a, b) => a + b, 0),
			30,
		);
	} finally {
		job.cancel();
		await job.completion.catch(() => {});
	}
});
