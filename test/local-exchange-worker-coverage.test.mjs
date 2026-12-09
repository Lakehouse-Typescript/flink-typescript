import assert from "node:assert/strict";
import test from "node:test";
import {
	defaultMaxParallelism,
	FLINK_KEY_GROUP_HASH_ALGORITHM,
	keyPartitionForToken,
	MAX_PARALLELISM,
	partitionStream,
	readRoutedKey,
	validateKeyGroupParallelism,
	validateMaxParallelism,
	workerBroadcast,
	workerKeyedShuffle,
	workerPartition,
	workerSubtaskIndices,
} from "../dist/stream/local-exchange.js";
import { mergeStreamElements } from "../dist/stream/async-iterable.js";
import { withRoutedKey } from "../dist/stream/routed-key.js";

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
			if (this.failed) reader.reject(error);
			else reader.resolve({ value: undefined, done: true });
		}
	}

	next() {
		if (this.values.length > 0)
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

class MemoryWorkerExchange {
	channels = new Map();
	exchanges = [];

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

function schedule(targetId, parallelism = 2) {
	const tasks = Array.from({ length: parallelism }, (_, subtaskIndex) => ({
		kind: "operator",
		id: targetId,
		subtaskIndex,
		workerId: `worker-${subtaskIndex % 2}`,
	}));
	return {
		tasks,
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
	};
}

function runtime(workerIndex, memory, taskSchedule, workerCount = 2) {
	return {
		workerIndex,
		workerCount,
		workerId: `worker-${workerIndex}`,
		schedule: taskSchedule,
		exchange: {
			input(exchangeId, subtaskIndex, producers) {
				return mergeStreamElements(
					producers.map(({ workerIndex: sourceWorker }) =>
						memory.channel(exchangeId, sourceWorker, workerIndex, subtaskIndex),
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
				memory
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
				const channel = memory.channel(
					exchangeId,
					workerIndex,
					targetWorker,
					targetSubtask,
				);
				for (const element of elements) channel.push(element);
			},
			async end(exchangeId, _sourceSubtask, targetWorker, targetSubtask) {
				memory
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
				memory
					.channel(exchangeId, workerIndex, targetWorker, targetSubtask)
					.end(error);
			},
			trackExchange(promise) {
				memory.exchanges.push(promise);
			},
		},
	};
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

async function routeAcrossWorkers(
	factory,
	sourceValues,
	id = "edge",
	targetId = 7,
) {
	const memory = new MemoryWorkerExchange();
	const taskSchedule = schedule(targetId);
	const signal = new AbortController().signal;
	const sources = [
		(async function* () {
			yield* sourceValues[0];
		})(),
		(async function* () {
			yield* sourceValues[1];
		})(),
	];
	const outputs = sources.map((source, workerIndex) =>
		factory(
			source,
			signal,
			runtime(workerIndex, memory, taskSchedule),
			id,
			targetId,
		),
	);
	const local = await Promise.all(
		outputs.map((streams) => Promise.all(streams.map(collect))),
	);
	return { local, memory };
}

const row = (value) => ({ value, timestamp: undefined });

test("worker keyed shuffle routes records by key across assigned workers", async () => {
	const result = await routeAcrossWorkers(
		(input, signal, workerRuntime, exchangeId, targetId) =>
			workerKeyedShuffle(
				input,
				2,
				(value) => value.key,
				signal,
				workerRuntime,
				exchangeId,
				targetId,
				8,
			),
		[
			[row({ key: "a", from: 0 }), row({ key: "b", from: 0 })],
			[row({ key: "c", from: 1 }), row({ key: "d", from: 1 })],
		],
	);
	const records = result.local.flat(2).filter((element) => element.value?.key);
	assert.deepEqual(
		records
			.map(({ value }) => value)
			.sort((left, right) => left.key.localeCompare(right.key)),
		[
			{ key: "a", from: 0 },
			{ key: "b", from: 0 },
			{ key: "c", from: 1 },
			{ key: "d", from: 1 },
		],
	);
	assert.equal(result.memory.exchanges.length, 2);
	await Promise.all(result.memory.exchanges);
});

test("a worker keyed shuffle at parallelism 1 replaces routed keys of an earlier shuffle", async () => {
	const memory = new MemoryWorkerExchange();
	const taskSchedule = schedule(9, 1);
	const signal = new AbortController().signal;
	// Records that a keyed filter passed on with the key of its own shuffle.
	const staleInputs = [
		[withRoutedKey(row({ id: "o1", customer: "c1" }), "o1")],
		[withRoutedKey(row({ id: "o2", customer: "c1" }), "o2")],
	];
	const outputs = staleInputs.map((records, workerIndex) =>
		workerKeyedShuffle(
			(async function* () {
				yield* records;
			})(),
			1,
			(value) => value.customer,
			signal,
			runtime(workerIndex, memory, taskSchedule),
			"stale-keys",
			9,
		),
	);
	const records = (
		await Promise.all(
			outputs.map((streams) => Promise.all(streams.map(collect))),
		)
	).flat(2);
	assert.deepEqual(records.map(({ value }) => value.id).sort(), ["o1", "o2"]);
	for (const record of records) {
		assert.deepEqual(readRoutedKey(record), { found: true, key: "c1" });
	}
	await Promise.all(memory.exchanges);
});

test("worker broadcast and partition shuffles distribute controls and records", async () => {
	const broadcast = await routeAcrossWorkers(
		(input, signal, workerRuntime, exchangeId, targetId) =>
			workerBroadcast(input, 2, signal, workerRuntime, exchangeId, targetId),
		[[row("shared"), { kind: "watermark", timestamp: 5 }], []],
		"broadcast",
		8,
	);
	const broadcastRecords = broadcast.local
		.flat(2)
		.filter((element) => element.value === "shared");
	assert.equal(broadcastRecords.length, 2);
	assert.deepEqual(
		broadcast.local
			.flat(2)
			.filter(
				(element) => element.kind === "watermark" && element.timestamp === 5,
			),
		[
			{ kind: "watermark", timestamp: 5 },
			{ kind: "watermark", timestamp: 5 },
		],
	);

	const partitioned = await routeAcrossWorkers(
		(input, signal, workerRuntime, exchangeId, targetId) =>
			workerPartition(
				input,
				{ kind: "rebalance" },
				1,
				2,
				signal,
				workerRuntime,
				exchangeId,
				"operator",
				targetId,
			),
		[[row("left-a"), row("left-b")], []],
		"partitioned",
		8,
	);
	assert.deepEqual(
		partitioned.local
			.flat(2)
			.filter((element) => typeof element.value === "string")
			.map(({ value }) => value)
			.sort(),
		["left-a", "left-b"],
	);
});

test("single-worker exchange helpers use local partition and broadcast paths", async () => {
	const memory = new MemoryWorkerExchange();
	const signal = new AbortController().signal;
	const localRuntime = runtime(0, memory, schedule(70), 1);
	const input = () =>
		(async function* () {
			yield row({ key: "a", value: 1 });
			yield row({ key: "b", value: 2 });
		})();

	const localKeyed = workerKeyedShuffle(
		input(),
		2,
		(value) => value.key,
		signal,
		localRuntime,
		"local-keyed",
		70,
		2,
	);
	assert.equal((await Promise.all(localKeyed.map(collect))).flat().length, 2);

	const localPartitioned = workerPartition(
		input(),
		{ kind: "rebalance" },
		1,
		2,
		signal,
		localRuntime,
		"local-partition",
		"operator",
		70,
	);
	assert.equal(
		(await Promise.all(localPartitioned.map(collect))).flat().length,
		2,
	);

	const localBroadcast = workerBroadcast(
		input(),
		2,
		signal,
		localRuntime,
		"local-broadcast",
		70,
	);
	const broadcastValues = await Promise.all(localBroadcast.map(collect));
	assert.deepEqual(
		broadcastValues.map((values) => values.map(({ value }) => value.key)),
		[
			["a", "b"],
			["a", "b"],
		],
	);

	const broadcastPartition = partitionStream(
		input(),
		{ kind: "broadcast" },
		1,
		2,
		signal,
	);
	assert.equal(
		(await Promise.all(broadcastPartition.map(collect))).flat().length,
		4,
	);
	const singleBroadcast = workerBroadcast(
		input(),
		1,
		signal,
		localRuntime,
		"single-broadcast",
		70,
	);
	assert.equal((await collect(singleBroadcast[0])).length, 2);
});

test("worker task schedules reject missing, duplicate, and unknown assignments", () => {
	const valid = schedule(7);
	assert.deepEqual(workerSubtaskIndices(undefined, "operator", 7, 2), [0, 1]);
	assert.deepEqual(
		workerSubtaskIndices(
			runtime(1, new MemoryWorkerExchange(), valid),
			"operator",
			7,
			2,
		),
		[1],
	);
	assert.deepEqual(
		workerSubtaskIndices(
			runtime(0, new MemoryWorkerExchange(), undefined, 1),
			"operator",
			7,
			2,
		),
		[0, 1],
	);
	assert.throws(
		() =>
			workerSubtaskIndices(
				runtime(0, new MemoryWorkerExchange(), undefined),
				"operator",
				7,
				2,
			),
		/no runtime task schedule/u,
	);
	assert.throws(
		() =>
			workerSubtaskIndices(
				runtime(0, new MemoryWorkerExchange(), {
					tasks: [
						{ kind: "operator", id: 7, subtaskIndex: 0, workerId: "missing" },
					],
					workerLoads: [{ workerId: "worker-0" }],
				}),
				"operator",
				7,
				1,
			),
		/unknown worker/u,
	);
	assert.throws(
		() =>
			workerSubtaskIndices(
				runtime(0, new MemoryWorkerExchange(), {
					tasks: [
						{ kind: "operator", id: 7, subtaskIndex: 0, workerId: "worker-0" },
						{ kind: "operator", id: 7, subtaskIndex: 0, workerId: "worker-0" },
					],
					workerLoads: [{ workerId: "worker-0" }],
				}),
				"operator",
				7,
				1,
			),
		/invalid operator task/u,
	);
	assert.throws(
		() =>
			workerSubtaskIndices(
				runtime(0, new MemoryWorkerExchange(), {
					tasks: [
						{ kind: "operator", id: 7, subtaskIndex: 2, workerId: "worker-0" },
					],
					workerLoads: [{ workerId: "worker-0" }],
				}),
				"operator",
				7,
				2,
			),
		/invalid operator task/u,
	);
	assert.throws(
		() =>
			workerSubtaskIndices(
				runtime(0, new MemoryWorkerExchange(), {
					tasks: [
						{ kind: "operator", id: 7, subtaskIndex: 0, workerId: "worker-0" },
					],
					workerLoads: [{ workerId: "worker-0" }],
				}),
				"operator",
				7,
				2,
			),
		/missing operator 7 subtasks/u,
	);
});

test("key-group hashes cover token types and parallelism boundaries", () => {
	const tokens = [
		'string:"abc"',
		"string:broken-json",
		"boolean:true",
		"boolean:false",
		"number:12",
		"number:-0",
		"number:NaN",
		"number:+Infinity",
		"number:-Infinity",
		"number:3.25",
		"bigint:17",
		"bigint:-17",
		`bigint:${(1n << 80n).toString()}`,
		`bigint:${(-(1n << 80n)).toString()}`,
		"bigint:bad",
		"date:2024-01-01T00:00:00.000Z",
		"date:invalid",
		"object:anything",
	];
	for (const token of tokens) {
		assert.ok(keyPartitionForToken(token, 3, 8) >= 0);
		assert.ok(keyPartitionForToken(token, 3, 8, "token-fnv-v1") < 3);
	}
	assert.equal(FLINK_KEY_GROUP_HASH_ALGORITHM, "flink-murmur-v1");
	// This Java Long hash maps to INT_MIN before Murmur's absolute value.
	assert.equal(keyPartitionForToken("bigint:2205091669", 2, 8), 0);
	assert.equal(defaultMaxParallelism(1), 128);
	assert.equal(defaultMaxParallelism(MAX_PARALLELISM), MAX_PARALLELISM);
	assert.equal(defaultMaxParallelism(100), 256);
	assert.equal(validateMaxParallelism(128), 128);
	assert.throws(() => validateMaxParallelism(0), RangeError);
	assert.throws(
		() => validateKeyGroupParallelism(4, 2),
		/greater than or equal/u,
	);
	assert.equal(
		keyPartitionForToken("token", 2, 2, "unknown"),
		keyPartitionForToken("token", 2, 2),
	);
});

test("worker exchange propagates an invalid custom partition and closes every target", async () => {
	const memory = new MemoryWorkerExchange();
	const taskSchedule = schedule(9);
	const signal = new AbortController().signal;
	const inputs = [
		(async function* () {
			yield row("bad");
		})(),
		(async function* () {})(),
	];
	const streams = inputs.map((input, workerIndex) =>
		workerPartition(
			input,
			{ kind: "custom", selectKey: (value) => value, partition: () => 5 },
			1,
			2,
			signal,
			runtime(workerIndex, memory, taskSchedule),
			"bad-route",
			"operator",
			9,
		),
	);
	const outcomes = await Promise.all(
		streams.map((local) =>
			Promise.all(
				local.map(async (stream) => {
					try {
						await collect(stream);
						return undefined;
					} catch (error) {
						return error;
					}
				}),
			),
		),
	);
	assert.ok(
		outcomes
			.flat()
			.some((error) =>
				/Custom partitioner returned 5/u.test(error?.message ?? ""),
			),
	);
	for (const channel of memory.channels.values())
		assert.equal(channel.closed, true);
});
