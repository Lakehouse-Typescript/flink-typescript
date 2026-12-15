import { appendFileSync, existsSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { StreamExecutionEnvironment } from "../dist/index.js";

export function createStreamExecutionEnvironment(runtime) {
	const directory = process.env.FLINK_TYPESCRIPT_RESTART_DIRECTORY;
	const marker = join(directory, "failed");
	const startupFailure = join(directory, "startup-failed");
	if (
		process.env.FLINK_TYPESCRIPT_RESTART_FAIL_START === "1" &&
		runtime.workerIndex === 0 &&
		existsSync(marker) &&
		!existsSync(startupFailure)
	) {
		writeFileSync(startupFailure, "failed");
		throw new Error("worker failed during startup");
	}
	const env = new StreamExecutionEnvironment().setRestartStrategy({
		maxAttempts: 2,
		delayMs: Number(process.env.FLINK_TYPESCRIPT_RESTART_DELAY ?? 0),
	});
	env
		.fromElements(1, 2, 3, 4, 5, 6)
		.setParallelism(2)
		.map(async (value) => {
			if (process.env.FLINK_TYPESCRIPT_RESTART_SLOW === "1") {
				await new Promise((resolve) => setTimeout(resolve, 40));
			}
			if (
				runtime.workerIndex === 1 &&
				(!existsSync(marker) ||
					process.env.FLINK_TYPESCRIPT_RESTART_ALWAYS === "1")
			) {
				appendFileSync(marker, "failure\n");
				throw new Error("failure before checkpoint");
			}
			return value;
		})
		.setParallelism(2)
		.sinkTo({
			createWriter: () => ({
				async write(records) {
					let sum = 0;
					for await (const { value } of records) sum += value;
					return sum;
				},
			}),
		})
		.setParallelism(2);
	return env;
}
