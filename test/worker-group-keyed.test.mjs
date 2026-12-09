import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	keyCount,
	readCommitted,
	recordsPerKey as checkpointRecordsPerKey,
} from "./worker-fixture-keyed-checkpoint-job.mjs";
import { runWorkerGroup, singleSlotWorkers } from "./worker-group-runner.mjs";

const keyedCheckpointModule = new URL(
	"./worker-fixture-keyed-checkpoint-job.mjs",
	import.meta.url,
);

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
