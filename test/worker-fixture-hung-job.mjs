import { appendFileSync } from "node:fs";
import { StreamExecutionEnvironment } from "../dist/index.js";

/**
 * A sink that ignores cancellation and keeps the process alive, like a
 * client library stuck on a network call. A worker with ID "stubborn" also
 * ignores SIGTERM. When FLINK_TYPESCRIPT_HUNG_MARKER names a file, each worker
 * appends a line to it once its sink hangs.
 */
export function createStreamExecutionEnvironment(runtime) {
	if (runtime.workerId === "stubborn") process.on("SIGTERM", () => {});
	const env = new StreamExecutionEnvironment();
	env.fromElements(1, 2).sinkTo({
		createWriter: () => ({
			async write(records) {
				for await (const _record of records) {
					// Drain the input, then hang.
				}
				setInterval(() => {}, 1_000);
				const marker = process.env.FLINK_TYPESCRIPT_HUNG_MARKER;
				if (marker) appendFileSync(marker, `${runtime.workerId}\n`);
				await new Promise(() => {});
			},
		}),
	});
	return env;
}
