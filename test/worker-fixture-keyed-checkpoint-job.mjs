import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import {
	FileCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";

export const keyCount = 8;
export const recordsPerKey = 1_000;

/**
 * A checkpointed source(p2) -> keyed running count(p2) -> sink(p2) job that
 * keeps its checkpoints in FLINK_TYPESCRIPT_TEST_CHECKPOINT_DIRECTORY. Each
 * writer stages the running counts it reads and, when a checkpoint
 * completes, commits them to a file named after its subtask and the
 * checkpoint, so a repeated commit overwrites the same file. With
 * FLINK_TYPESCRIPT_TEST_FAIL_AFTER_COMMIT=1, the writer on worker 1 fails at
 * its first record after it committed records.
 */
export function createStreamExecutionEnvironment(runtime) {
	const directory = process.env.FLINK_TYPESCRIPT_TEST_CHECKPOINT_DIRECTORY;
	const failAfterCommit =
		process.env.FLINK_TYPESCRIPT_TEST_FAIL_AFTER_COMMIT === "1" &&
		runtime.workerIndex === 1;
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 10,
		// Fail instead of waiting forever for a checkpoint that cannot complete.
		checkpointTimeoutMs: 5_000,
		storage: new FileCheckpointStorage(join(directory, "checkpoints")),
	});
	env
		.fromSequence(1n, BigInt(keyCount * recordsPerKey))
		.setParallelism(2)
		.map(async (sequence) => {
			if (sequence % 64n === 0n) {
				await new Promise((resolve) => setTimeout(resolve, 1));
			}
			return { key: Number(sequence % BigInt(keyCount)), count: 1 };
		})
		.setParallelism(2)
		.keyBy((record) => record.key)
		.setParallelism(2)
		.reduce((total, record) => ({
			key: total.key,
			count: total.count + record.count,
		}))
		.sinkTo({
			stateKey: "committed-counts",
			createWriter: ({ subtaskIndex }) => {
				let staged = [];
				let committedRecords = 0;
				return {
					prepareCheckpoint() {
						const committable = staged;
						staged = [];
						return committable;
					},
					commitCheckpoint(barrier, committable) {
						writeFileSync(
							join(
								directory,
								`committed-${subtaskIndex}-${barrier.checkpointId}.json`,
							),
							JSON.stringify(committable),
						);
						committedRecords += committable.length;
					},
					async write(records) {
						for await (const { value } of records) {
							if (failAfterCommit && committedRecords > 0) {
								throw new Error("writer failed after a commit");
							}
							staged.push(value);
						}
					},
				};
			},
		})
		.setParallelism(2);
	return env;
}

/** The committed files and every running count they hold, by key. */
export function readCommitted(directory) {
	const files = readdirSync(directory).filter((file) =>
		file.startsWith("committed-"),
	);
	const countsByKey = new Map();
	for (const file of files) {
		for (const { key, count } of JSON.parse(
			readFileSync(join(directory, file), "utf8"),
		)) {
			if (!countsByKey.has(key)) countsByKey.set(key, []);
			countsByKey.get(key).push(count);
		}
	}
	return { files, countsByKey };
}
