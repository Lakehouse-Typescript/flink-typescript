import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	FileCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";
import { asyncWaitTransform } from "../dist/stream/async-io.js";
import {
	collector,
	sideOutputCollector,
} from "../dist/stream/keyed-process-function.js";
import { WorkerExchangeClient } from "../dist/stream/worker-exchange.js";

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

test("a record source can checkpoint while its first read is pending", {
	timeout: 5000,
}, async () => {
	const gate = deferred();
	let position = 0;
	const snapshots = [];
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 10,
		storage: {
			async load() {},
			async save(snapshot) {
				snapshots.push(snapshot);
				gate.resolve();
			},
		},
	});
	env
		.fromSource({
			checkpointMode: "read-boundary",
			restoreState(state) {
				position = state ?? 0;
			},
			snapshotState: () => position,
			open: () => ({
				async next() {
					if (position > 0) return { done: true };
					position += 1;
					await gate.promise;
					return { done: false, value: 42 };
				},
				async return() {
					return { done: true };
				},
				[Symbol.asyncIterator]() {
					return this;
				},
			}),
		})
		.sinkTo(collectSink());
	const result = await env.execute("record-boundary");
	assert.deepEqual(
		result.sinks[0].value.map(({ value }) => value),
		[42],
	);
	assert.equal(snapshots[0].states.get("source:1"), 0);
	assert.equal(snapshots.at(-1).states.get("source:1"), 1);
});

test("a pending source read cannot advance a boundary checkpoint", {
	timeout: 5000,
}, async () => {
	const gate = deferred();
	let position = 0;
	const snapshots = [];
	const storage = {
		async load() {},
		async save(snapshot) {
			snapshots.push(snapshot);
			gate.resolve();
		},
	};
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 10,
		storage,
	});
	env
		.fromSource({
			checkpointMode: "read-boundary",
			restoreState(state) {
				position = state ?? 0;
			},
			snapshotState() {
				return position;
			},
			openWithCheckpoints() {
				return {
					async next() {
						if (position > 0) return { done: true };
						position += 1;
						await gate.promise;
						return { done: false, value: { kind: "record", value: 0 } };
					},
					async return() {
						return { done: true };
					},
					[Symbol.asyncIterator]() {
						return this;
					},
				};
			},
		})
		.sinkTo(collectSink());
	const result = await env.execute("boundary");
	assert.deepEqual(
		result.sinks[0].value.map(({ value }) => value),
		[0],
	);
	assert.equal(snapshots[0].states.get("source:1"), 0);
	assert.equal(snapshots.at(-1).states.get("source:1"), 1);
});

test("keyBy replaces the preceding broadcast partitioner", async () => {
	const env = new StreamExecutionEnvironment();
	env
		.fromElements(1, 2, 3)
		.broadcast()
		.keyBy((value) => value)
		.setParallelism(2)
		.map((value) => value * 2)
		.sinkTo(collectSink());
	const result = await env.execute("broadcast-keyed");
	assert.deepEqual(
		result.sinks[0].value.map(({ value }) => value).sort((a, b) => a - b),
		[2, 4, 6],
	);
});

test("async requests overlap across watermarks while output stays ordered", {
	timeout: 5000,
}, async () => {
	const started = [];
	const transform = asyncWaitTransform(
		() => ({
			async asyncInvoke(value, future) {
				started.push(value);
				if (started.length === 2) release.resolve();
				await release.promise;
				future.complete([value]);
			},
		}),
		() => 1,
		"async",
		{ capacity: 2, timeoutMs: 2000 },
	);
	const release = deferred();
	async function* input() {
		yield { value: 1, timestamp: 1 };
		yield { kind: "watermark", timestamp: 2 };
		yield { value: 3, timestamp: 3 };
	}
	const output = [];
	for await (const item of transform(input(), {
		executionId: "async",
		jobName: "async",
		signal: new AbortController().signal,
		restoredState: new Map(),
	}))
		output.push(item);
	assert.deepEqual(started, [1, 3]);
	assert.deepEqual(
		output.map((item) => item.kind ?? item.value),
		[1, "watermark", 3],
	);
});

test("unordered async results respect watermark boundaries", {
	timeout: 5000,
}, async () => {
	const started = deferred();
	const futures = new Map();
	const transform = asyncWaitTransform(
		() => ({
			asyncInvoke(value, future) {
				futures.set(value, future);
				if (futures.size === 4) started.resolve();
			},
		}),
		() => 1,
		"unordered",
		{ capacity: 4, timeoutMs: 2000, outputMode: "unordered" },
	);
	async function* input() {
		yield { value: 1, timestamp: 1 };
		yield { kind: "watermark", timestamp: 2 };
		yield { value: 3, timestamp: 3 };
		yield { value: 4, timestamp: 4 };
		yield { kind: "watermark", timestamp: 5 };
		yield { value: 6, timestamp: 6 };
	}
	const output = [];
	const reading = (async () => {
		for await (const item of transform(input(), {
			executionId: "unordered",
			jobName: "unordered",
			signal: new AbortController().signal,
			restoredState: new Map(),
		}))
			output.push(item.kind ?? item.value);
	})();
	await started.promise;
	for (const value of [4, 3, 6, 1]) futures.get(value).complete([value]);
	await reading;
	assert.deepEqual(output, [1, "watermark", 4, 3, "watermark", 6]);
});

test("process collectors require integer timestamps", () => {
	assert.throws(() => collector([], undefined).collect("x", NaN), RangeError);
	assert.throws(
		() => sideOutputCollector([], undefined)({ id: "side" }, "x", 1.5),
		RangeError,
	);
});

test("closing an exchange fails a waiting input", async () => {
	const client = new WorkerExchangeClient(0, 1, { async send() {} });
	const input = client.input("edge", 0, [{ workerIndex: 0, subtaskIndex: 0 }]);
	const next = input[Symbol.asyncIterator]().next();
	client.close(new Error("closed by test"));
	await assert.rejects(next, /closed by test/u);
});

test("long job names use valid checkpoint paths", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-long-name-"));
	try {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "ä".repeat(200);
		const snapshot = {
			jobName,
			graphSignature: "graph",
			checkpointId: 1n,
			states: new Map(),
			pendingSinkCommits: new Map(),
		};
		await storage.save(snapshot);
		assert.equal((await storage.load(jobName)).jobName, jobName);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a failed coordinator waits for an already started sink commit", async () => {
	const { CheckpointCoordinator } = await import(
		"../dist/stream/checkpoint-coordinator.js"
	);
	const started = deferred();
	const release = deferred();
	const sink = {
		id: 1,
		stateKey: "sink:1",
		async commitCheckpoint() {
			started.resolve();
			await release.promise;
		},
	};
	const coordinator = new CheckpointCoordinator(
		"commit",
		"graph",
		{
			async load() {},
			async save() {},
		},
		[sink],
	);
	const acknowledgement = coordinator.acknowledge(
		sink,
		{
			kind: "checkpoint",
			checkpointId: 1n,
			states: new Map(),
		},
		"transaction",
		{},
	);
	const rejected = assert.rejects(acknowledgement, /failed/u);
	await started.promise;
	await coordinator.fail(new Error("failed"));
	let settled = false;
	const completion = coordinator.completionsSettled().then(() => {
		settled = true;
	});
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(settled, false);
	release.resolve();
	await completion;
	await rejected;
});

test("worker checkpoint notifications retain arrival order", async () => {
	const { WorkerCheckpointClient } = await import(
		"../dist/stream/worker-checkpoint.js"
	);
	const client = new WorkerCheckpointClient(1, 2, { async send() {} });
	const release = deferred();
	const events = [];
	await client.registerCompleteHandler(async (id) => {
		events.push(`complete ${id} start`);
		await release.promise;
		events.push(`complete ${id} end`);
	});
	await client.registerAbortHandler((id) => {
		events.push(`abort ${id}`);
	});
	const complete = client.handleMessage({
		type: "checkpoint-complete",
		checkpointId: 1n,
	});
	const abort = client.handleMessage({
		type: "checkpoint-aborted",
		checkpointId: 2n,
	});
	await new Promise((resolve) => setImmediate(resolve));
	assert.deepEqual(events, ["complete 1 start"]);
	release.resolve();
	await Promise.all([complete, abort]);
	assert.deepEqual(events, ["complete 1 start", "complete 1 end", "abort 2"]);
});

test("selective filters give timers a turn", { timeout: 30000 }, async () => {
	const env = new StreamExecutionEnvironment();
	let count = 0;
	let countAtTimer;
	const timer = setTimeout(() => {
		countAtTimer = count;
	}, 0);
	try {
		env
			.fromSequence(1n, 50000n)
			.filterSync(() => {
				count += 1;
				return false;
			})
			.sinkTo(collectSink());
		await env.execute("filter fairness");
		assert.ok(
			countAtTimer < 50000,
			"timer should run while the filter is reading",
		);
	} finally {
		clearTimeout(timer);
	}
});

test("legacy negative-zero key tokens are rejected before state is restored", async () => {
	const { assertCurrentKeyTokens } = await import(
		"../dist/stream/key-token-compatibility.js"
	);
	assert.throws(
		() =>
			assertCurrentKeyTokens({
				entries: new Map([["number:-0", { key: -0 }]]),
			}),
		/legacy negative-zero keys/u,
	);
	assert.throws(
		() =>
			assertCurrentKeyTokens(
				new Map([
					[
						'array:[number:-0,string:"number:-0"]',
						{
							key: [-0, "number:-0"],
						},
					],
				]),
			),
		/legacy negative-zero keys/u,
	);
	assert.doesNotThrow(() =>
		assertCurrentKeyTokens(
			new Map([
				['string:"number:-0"', { key: "number:-0" }],
				["number:0", { key: 0 }],
			]),
		),
	);
	assert.throws(
		() =>
			assertCurrentKeyTokens({
				descriptorKinds: new Map([["map", "map"]]),
				entries: new Map([
					[
						"number:1",
						{
							key: 1,
							values: new Map([["map", new Map([["number:-0", { key: -0 }]])]]),
						},
					],
				]),
			}),
		/legacy negative-zero keys/u,
	);
	assert.doesNotThrow(() =>
		assertCurrentKeyTokens({
			entries: new Map([
				[
					"number:1",
					{
						key: 1,
						values: new Map([["data", new Map([["number:-0", { key: -0 }]])]]),
					},
				],
			]),
			descriptorKinds: new Map([["data", "value"]]),
		}),
	);
});

test("map resolves thenables whose then method returns nothing", async () => {
	const env = new StreamExecutionEnvironment();
	env
		.fromElements(1)
		.map((value) => ({
			// biome-ignore lint/suspicious/noThenProperty: Exercise a custom thenable.
			then(resolve) {
				resolve(value + 1);
			},
		}))
		.sinkTo(collectSink());
	const result = await env.execute("thenable");
	assert.deepEqual(
		result.sinks[0].value.map(({ value }) => value),
		[2],
	);
});
