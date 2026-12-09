import { StreamExecutionEnvironment } from "../dist/index.js";
import { detailedFailure } from "./worker-fixture-detailed-failure-job.mjs";

/**
 * Two workers each run a source reader, a map subtask, and a sink writer.
 * The map on worker 1 fails with `detailedFailure()`. Both writers read
 * that failure from the exchange and fail with their own error, which wraps
 * it, so both workers can report a different error than the one where the
 * failure began.
 */
export function createStreamExecutionEnvironment(runtime) {
	const env = new StreamExecutionEnvironment();
	env
		.fromCollection(Array.from({ length: 100 }, (_, index) => index))
		.setParallelism(2)
		.map((value) => {
			if (runtime.workerIndex === 1) throw detailedFailure();
			return value;
		})
		.setParallelism(2)
		.rebalance()
		.sinkTo({
			name: "Wrapping Sink",
			createWriter: () => ({
				async write(records) {
					try {
						for await (const _record of records) {
							// Read until the input fails.
						}
					} catch (error) {
						throw new Error("the sink read a failed input", { cause: error });
					}
				},
			}),
		})
		.setParallelism(2);
	return env;
}
