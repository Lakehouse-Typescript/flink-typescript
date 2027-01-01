import test from "node:test";
import assert from "node:assert/strict";
import { duplexPair } from "node:stream";
import {
	StreamExecutionEnvironment,
	collectSink,
	WatermarkStrategy,
	kafkaSource,
} from "../dist/index.js";
import { CheckpointCoordinator } from "../dist/stream/checkpoint-coordinator.js";
import { MemoryCheckpointStorage } from "../dist/stream/checkpoint-storage.js";
import {
	KeyedStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";
import { WorkerSocketChannel } from "../dist/stream/worker-network.js";
import { normalizeWorkerGroupCheckpointSnapshot } from "../dist/stream/worker-group-checkpoints.js";
import { generateSplitAwareWatermarks } from "../dist/stream/source-watermarks.js";

test("a successful run only fences its own checkpoint history", async () => {
	const storage = new MemoryCheckpointStorage();
	const env = new StreamExecutionEnvironment().enableCheckpointing(5, {
		storage,
	});
	let fail = false;
	let seen = [];
	env
		.fromCollection(Array.from({ length: 35 }, (_, i) => i))
		.map(async (n) => {
			seen.push(n);
			await new Promise((resolve) => setTimeout(resolve, 3));
			if (fail && n === 25) throw Error("planned failure");
			return n;
		})
		.sinkTo(collectSink());
	await env.execute("rerun");
	const floor = (await storage.load("rerun")).checkpointId;
	fail = true;
	await assert.rejects(env.execute("rerun"), /planned failure/);
	assert.ok((await storage.load("rerun")).checkpointId > floor);
	fail = false;
	seen = [];
	await env.execute("rerun");
	assert.ok(seen[0] > 0 && seen[0] <= 25);
	assert.equal(seen.at(-1), 34);
});

test("a late terminal acknowledgement retains nontransactional sink state", async () => {
	const storage = new MemoryCheckpointStorage();
	const sink = {
		id: 1,
		stateKey: "sink:a",
		checkpointStateWithoutCommit: () => ({ written: 10 }),
	};
	const c = new CheckpointCoordinator("job", "graph", storage, [sink]);
	await c.abortCheckpoint(1n);
	await c.acknowledge(
		sink,
		{
			kind: "checkpoint",
			checkpointId: 1n,
			isTerminal: true,
			states: new Map([["source:1", 10]]),
		},
		undefined,
		{},
	);
	c.finishSink(1);
	await c.completeFinalCheckpoint(() => 2n);
	const saved = await storage.load("job");
	assert.deepEqual(saved.states.get("sink:a"), { written: 10 });
	assert.equal(saved.states.get("source:1"), 10);
});

test("same worker count can assign a pending commit to a different owner", () => {
	const runtime = {
		workerCount: 2,
		schedule: {
			workerLoads: [{ workerId: "a" }, { workerId: "b" }],
			tasks: [{ kind: "sink", id: 5, subtaskIndex: 0, workerId: "b" }],
		},
	};
	const snapshot = normalizeWorkerGroupCheckpointSnapshot(
		{
			checkpointId: 1n,
			states: new Map(),
			workerGroupWorkerCount: 2,
			pendingSinkCommits: new Map([[10, "tx"]]),
		},
		[{ id: 5, parallelism: 1, supportsParallelism: false }],
		runtime,
	);
	assert.deepEqual([...snapshot.pendingSinkCommits], [[11, "tx"]]);
});

test("changing a callback key cannot corrupt recreated keyed state", async () => {
	const backend = new KeyedStateBackend(),
		desc = new ValueStateDescriptor("count");
	backend.setCurrentKey({ id: 1 });
	backend.getState(desc).update(10);
	backend.clearCurrentKey();
	await backend.applyToKeyedState(desc, (key, state) => {
		key.id = 2;
		state.clear();
		state.update(20);
	});
	const restored = new KeyedStateBackend(backend.snapshot());
	restored.setCurrentKey({ id: 1 });
	assert.equal(restored.getState(desc).value(), 20);
});

test("graceful close drains a fragmented checkpoint and queued messages", async () => {
	const [socket, peer] = duplexPair();
	const receiver = new WorkerSocketChannel(peer, { maxFrameBytes: 1024 });
	const channel = new WorkerSocketChannel(socket, { maxFrameBytes: 1024 });
	const received = [];
	const delivered = Promise.withResolvers();
	receiver.onMessage((message) => {
		received.push(message.type);
		if (message.type === "done") delivered.resolve();
	});
	receiver.onClose(delivered.reject);
	const first = channel.send({
		type: "checkpoint-snapshot",
		data: "a".repeat(8000),
	});
	const second = channel.send({ type: "done" });
	channel.closeGracefully();
	await assert.rejects(channel.send({ type: "late" }));
	await Promise.all([first, second]);
	await delivered.promise;
	receiver.close();
	assert.deepEqual(received, ["checkpoint-snapshot", "done"]);
});

test("rebalance preserves both parallelism targets", () => {
	const env = new StreamExecutionEnvironment();
	env
		.fromElements(1, 2)
		.assignTimestampsAndWatermarks(
			(x) => x,
			WatermarkStrategy.forMonotonousTimestamps(),
		)
		.rebalance()
		.setParallelism(2)
		.sinkTo(collectSink());
	assert.deepEqual(
		env
			.executionPlan()
			.nodes.slice(-2)
			.map((x) => x.parallelism),
		[2, 2],
	);
});

test("periodic emission does not cancel timeout idleness", async () => {
	const strategy = WatermarkStrategy.forGenerator(() => {
		let max;
		return {
			onEvent: (_, t) => {
				max = t;
			},
			onPeriodicEmit: (o) => {
				if (max !== undefined) o.emitWatermark(max - 1);
			},
		};
	}).withIdleness(20);
	async function* input() {
		yield { value: 1, timestamp: 100 };
		await new Promise((r) => setTimeout(r, 150));
	}
	const statuses = [];
	for await (const e of generateSplitAwareWatermarks(
		input(),
		{
			subtaskIndex: 0,
			restoredState: new Map(),
			signal: new AbortController().signal,
			autoWatermarkIntervalMs: 5,
		},
		strategy,
		1,
	))
		if (e.kind === "watermark-status") statuses.push(e.status);
	assert.deepEqual(statuses, ["idle", "active"]);
});

test("a Kafka rejoin fences the batch awaiting deserialization", async () => {
	const { promise, resolve } = Promise.withResolvers();
	let run,
		first = true;
	const handlers = {},
		seeks = [];
	const consumer = {
		connect() {},
		subscribe() {},
		seek(p) {
			seeks.push(p.offset);
		},
		stop() {},
		disconnect() {},
		commitOffsets() {},
		run(o) {
			run = o;
		},
		on(n, f) {
			handlers[n] = f;
			return () => {};
		},
	};
	const s = kafkaSource({
		topics: ["t"],
		createConsumer: () => consumer,
		deserialize: async ({ message }) => {
			if (first) {
				first = false;
				await promise;
			}
			return message.offset;
		},
	});
	const ctx = { executionId: "x", signal: new AbortController().signal };
	const events = await s.openWithCheckpoints(ctx);
	const batch = () =>
		run.eachBatch({
			batch: {
				topic: "t",
				partition: 0,
				fetchedOffset: "5",
				messages: [{ offset: "5", value: "v" }],
			},
			resolveOffset() {},
			heartbeat: async () => {},
			isRunning: () => true,
			isStale: () => false,
		});
	const old = batch();
	await new Promise(setImmediate);
	handlers["consumer.group_join"]({
		payload: { memberAssignment: { t: [0] } },
	});
	resolve();
	await old;
	await batch();
	await s.close(ctx);
	const values = [];
	for await (const e of events) if (e.kind === "record") values.push(e.value);
	assert.deepEqual(seeks, ["5"]);
	assert.deepEqual(values, ["5"]);
});
