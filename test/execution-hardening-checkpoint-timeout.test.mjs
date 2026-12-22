import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** A job whose checkpoints take about 80 ms because each record is slow. */
function slowJob(checkpointOptions) {
	const env = new StreamExecutionEnvironment();
	env.enableCheckpointing({
		intervalMs: 5,
		storage: new MemoryCheckpointStorage(),
		...checkpointOptions,
	});
	env
		.fromElements(1, 2, 3, 4)
		.map(async (value) => {
			await sleep(80);
			return value;
		})
		.sinkTo(collectSink(), "out");
	return env;
}

function failedCheckpoints(result) {
	for (const group of result.metrics) {
		const metric = group.metrics.numberOfFailedCheckpoints;
		if (metric) return metric.value;
	}
	return undefined;
}

test("a checkpoint that outlives checkpointTimeoutMs fails the job by default", async () => {
	await assert.rejects(
		slowJob({ checkpointTimeoutMs: 20 }).execute("checkpoint-timeout"),
		(error) => {
			assert.equal(error.name, "CheckpointExpiredError");
			assert.match(error.message, /expired before completing within 20 ms/u);
			return true;
		},
	);
});

test("tolerated checkpoint expiries let the job finish and are counted", async () => {
	const result = await slowJob({
		checkpointTimeoutMs: 20,
		tolerableCheckpointFailures: 100,
	}).execute("checkpoint-timeout-tolerated");
	assert.deepEqual(
		result.sinks[0].value.map(({ value }) => value),
		[1, 2, 3, 4],
	);
	assert.ok(failedCheckpoints(result) >= 1);
});

test("a slow branch can time out while a transactional sink retains its output", async () => {
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 10,
		checkpointTimeoutMs: 25,
		tolerableCheckpointFailures: 100,
	});
	const committed = [];
	const committedIds = new Set();
	let buffer = [];
	env.fromElements(1, 2, 3).sinkTo({
		open() {
			buffer = [];
		},
		async write(records) {
			for await (const { value } of records) buffer.push(value);
		},
		prepareCheckpoint() {
			const staged = buffer;
			buffer = [];
			return staged;
		},
		commitCheckpoint(barrier, staged) {
			if (committedIds.has(barrier.checkpointId)) return;
			committedIds.add(barrier.checkpointId);
			committed.push(...staged);
		},
	});
	env
		.fromElements(1, 2, 3)
		.map(async (value) => {
			await sleep(60);
			return value;
		})
		.sinkTo(collectSink());
	const result = await env.execute("transactional-timeouts");
	assert.deepEqual(committed, [1, 2, 3]);
	assert.ok(failedCheckpoints(result) >= 1);
});

test("checkpoint timeout options are validated and kept by setCheckpointStorage", async () => {
	const env = new StreamExecutionEnvironment();
	assert.throws(
		() => env.enableCheckpointing({ intervalMs: 10, checkpointTimeoutMs: 0 }),
		/checkpointTimeoutMs must be an integer/u,
	);
	assert.throws(
		() =>
			env.enableCheckpointing({
				intervalMs: 10,
				tolerableCheckpointFailures: -1,
			}),
		/tolerableCheckpointFailures must be a non-negative integer/u,
	);
	env.enableCheckpointing({ intervalMs: 5, checkpointTimeoutMs: 20 });
	env.setCheckpointStorage(new MemoryCheckpointStorage());
	env
		.fromElements(1, 2)
		.map(async (value) => {
			await sleep(80);
			return value;
		})
		.sinkTo(collectSink(), "out");
	await assert.rejects(env.execute("timeout-kept"), {
		name: "CheckpointExpiredError",
	});
});
