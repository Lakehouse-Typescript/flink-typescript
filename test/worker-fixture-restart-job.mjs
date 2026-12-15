import { existsSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { StreamExecutionEnvironment } from "../dist/index.js";

export const keyCount = 4;
export const recordsPerKey = 200;

export function createStreamExecutionEnvironment(runtime) {
	const directory = process.env.FLINK_TYPESCRIPT_RESTART_DIRECTORY;
	const failed = join(directory, "failed");
	const crashLeader = process.env.FLINK_TYPESCRIPT_RESTART_CRASH === "1";
	const env = new StreamExecutionEnvironment()
		.enableCheckpointing({ intervalMs: 5, checkpointTimeoutMs: 5000 })
		.setRestartStrategy({ maxAttempts: 2, delayMs: 10 });
	env
		.fromSequence(1n, BigInt(keyCount * recordsPerKey))
		.setParallelism(2)
		.map(async (sequence) => {
			if (sequence % 8n === 0n) {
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
			stateKey: "restart-counts",
			createWriter: ({ subtaskIndex }) => {
				let staged = [];
				return {
					prepareCheckpoint() {
						const result = staged;
						staged = [];
						return result;
					},
					commitCheckpoint(barrier, committable) {
						writeFileSync(
							join(
								directory,
								`committed-${subtaskIndex}-${barrier.checkpointId}.json`,
							),
							JSON.stringify(committable),
						);
						if (
							runtime.workerIndex === (crashLeader ? 0 : 1) &&
							!existsSync(failed)
						) {
							writeFileSync(failed, "after commit", { flag: "wx" });
							if (crashLeader) process.exit(42);
							throw new Error("worker failed after a commit");
						}
					},
					async write(records) {
						for await (const { value } of records) {
							staged.push(value);
						}
					},
				};
			},
		})
		.setParallelism(2);
	return env;
}
