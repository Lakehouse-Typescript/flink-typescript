import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { scheduleExecutionPlan } from "../dist/stream/worker-scheduler.js";
import {
	keyCount,
	readCommitted,
	recordsPerKey as checkpointRecordsPerKey,
} from "./worker-fixture-keyed-checkpoint-job.mjs";
import {
	createStreamExecutionEnvironment as keyedReduceJob,
	recordsPerKey,
} from "./worker-fixture-keyed-reduce-job.mjs";
import {
	runWorkerGroup,
	singleSlotWorkers,
	writerResults,
} from "./worker-group-runner.mjs";

const keyedReduceModule = new URL(
	"./worker-fixture-keyed-reduce-job.mjs",
	import.meta.url,
);
const keyedCheckpointModule = new URL(
	"./worker-fixture-keyed-checkpoint-job.mjs",
	import.meta.url,
);

/** Where the scheduler puts each subtask, as "name index@worker". */
function placement(workers, env) {
	const previous = { ...process.env };
	Object.assign(process.env, env);
	try {
		return scheduleExecutionPlan(keyedReduceJob().executionPlan(), workers)
			.tasks.map((task) => `${task.name} ${task.subtaskIndex}@${task.workerId}`)
			.join(", ");
	} finally {
		for (const name of Object.keys(env)) {
			if (previous[name] === undefined) delete process.env[name];
			else process.env[name] = previous[name];
		}
	}
}

/**
 * Run the keyed reduce at source and keyed parallelism 1 and 2 on
 * `workerCount` single-slot workers, and check every key's final count.
 * Returns how many runs left a worker without a keyed subtask.
 */
async function runKeyedReducePlacements(workerCount) {
	const workers = singleSlotWorkers(workerCount);
	let unevenRuns = 0;
	for (const sourceParallelism of [1, 2]) {
		for (const keyedParallelism of [1, 2]) {
			const env = {
				FLINK_TYPESCRIPT_TEST_SOURCE_PARALLELISM: String(sourceParallelism),
				FLINK_TYPESCRIPT_TEST_KEYED_PARALLELISM: String(keyedParallelism),
			};
			const where = placement(workers, env);
			const keyedWorkers = new Set(
				[...where.matchAll(/Keyed Reduce \d+@([\w-]+)/gu)].map(
					([, worker]) => worker,
				),
			);
			if (keyedWorkers.size < workerCount) unevenRuns += 1;
			const result = await runWorkerGroup(
				keyedReduceModule,
				workers,
				"keyed-placement",
				{ env, timeoutMs: 15_000 },
			);
			const counts = {};
			for (const writerCounts of writerResults(result)) {
				for (const [key, count] of Object.entries(writerCounts)) {
					assert.equal(counts[key], undefined, `${key} reached two writers`);
					counts[key] = count;
				}
			}
			assert.deepEqual(
				counts,
				{
					k0: recordsPerKey,
					k1: recordsPerKey,
					k2: recordsPerKey,
					k3: recordsPerKey,
				},
				where,
			);
		}
	}
	return unevenRuns;
}

test("a keyed reduce finishes on two workers that run different numbers of its subtasks", {
	timeout: 90_000,
}, async () => {
	assert.equal(await runKeyedReducePlacements(2), 2);
});

test("a keyed reduce finishes on three workers that run different numbers of its subtasks", {
	timeout: 90_000,
}, async () => {
	assert.equal(await runKeyedReducePlacements(3), 4);
});

test("a checkpointed keyed job in a worker group commits each running count exactly once across a failure", {
	timeout: 60_000,
}, async () => {
	const directory = mkdtempSync(join(tmpdir(), "flink-keyed-checkpoint-"));
	const workers = singleSlotWorkers(2);
	const env = { FLINK_TYPESCRIPT_TEST_CHECKPOINT_DIRECTORY: directory };
	try {
		await assert.rejects(
			runWorkerGroup(keyedCheckpointModule, workers, "keyed-checkpoint", {
				env: { ...env, FLINK_TYPESCRIPT_TEST_FAIL_AFTER_COMMIT: "1" },
				timeoutMs: 15_000,
			}),
			/writer failed after a commit/u,
		);
		const beforeRestart = readCommitted(directory);
		assert.ok(
			beforeRestart.files.length > 0,
			"checkpoints must complete before the failure",
		);

		// The next run restores the latest completed checkpoint: keyed counts
		// continue from it, and records after it are processed once more.
		await runWorkerGroup(keyedCheckpointModule, workers, "keyed-checkpoint", {
			env,
			timeoutMs: 15_000,
		});
		const { files, countsByKey } = readCommitted(directory);
		assert.ok(files.length > beforeRestart.files.length);
		assert.equal(countsByKey.size, keyCount);
		const expected = Array.from(
			{ length: checkpointRecordsPerKey },
			(_, index) => index + 1,
		);
		for (const [key, counts] of countsByKey) {
			assert.deepEqual(
				counts.sort((left, right) => left - right),
				expected,
				`the committed running counts of key ${key}`,
			);
		}
	} finally {
		rmSync(directory, { recursive: true, force: true });
	}
});
