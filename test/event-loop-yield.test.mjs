import assert from "node:assert/strict";
import test from "node:test";
import {
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";

// A source that never waits keeps the job busy without a break. These tests
// stop such sources after this many records, so that a job that starves the
// event loop fails with a clear error instead of running forever.
const RECORD_LIMIT = 20_000_000;

function neverCancelled() {
	return new Error(`Read ${RECORD_LIMIT} records without being cancelled`);
}

const unboundedSources = {
	*sync() {
		for (let index = 0; index < RECORD_LIMIT; index += 1) yield index;
		throw neverCancelled();
	},
	async *async() {
		for (let index = 0; index < RECORD_LIMIT; index += 1) yield index;
		throw neverCancelled();
	},
};

for (const [kind, generate] of Object.entries(unboundedSources)) {
	test(`a timer can cancel a busy job with a ${kind} source that never waits`, async () => {
		const environment = new StreamExecutionEnvironment();
		let written = 0;
		environment
			.fromSource(() => generate())
			.mapSync((value) => value + 1)
			.forEach(() => {
				written += 1;
			});
		const job = environment.submit(`busy ${kind} source`);
		const cancelTimer = setTimeout(() => job.cancel(), 20);
		try {
			await assert.rejects(job.completion, /cancelled/u);
		} finally {
			clearTimeout(cancelTimer);
		}
		assert.ok(written > 0, "the job ran before it was cancelled");
		assert.ok(written < RECORD_LIMIT);
	});
}

test("periodic checkpoints complete while a busy job runs", async () => {
	class CountingStorage extends MemoryCheckpointStorage {
		saves = 0;
		async save(snapshot) {
			this.saves += 1;
			return super.save(snapshot);
		}
	}
	const storage = new CountingStorage();
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(5, { storage });
	const records = Array.from({ length: 200_000 }, (_, index) => ({
		key: index % 100,
		value: 1,
	}));
	const totals = new Map();
	environment
		.fromCollection(records)
		.keyBySync((record) => record.key)
		.reduce((left, right) => ({
			key: left.key,
			value: left.value + right.value,
		}))
		.forEach((record) => {
			totals.set(record.key, record.value);
		});
	let ticks = 0;
	const interval = setInterval(() => {
		ticks += 1;
	}, 1);
	const started = performance.now();
	try {
		await environment.execute("busy checkpointed job");
	} finally {
		clearInterval(interval);
	}
	const elapsed = performance.now() - started;
	assert.equal(totals.size, 100);
	assert.ok([...totals.values()].every((total) => total === 2_000));
	// The job takes far longer than one 5 ms slice, so timers must have run
	// and the coordinator must have saved checkpoints before the final one.
	assert.ok(elapsed > 30, `the job took ${elapsed.toFixed(0)} ms`);
	assert.ok(ticks > 0, "an interval timer fired during the job");
	assert.ok(storage.saves > 1, `saved ${storage.saves} checkpoints`);
});
