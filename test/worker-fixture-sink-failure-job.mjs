import { StreamExecutionEnvironment } from "../dist/index.js";

/**
 * Two source readers rebalance records across four sink writers on two
 * workers. A writer on worker 1 fails while records are still in flight, and
 * its close is slow, so late deliveries reach the failed input.
 */
export function createStreamExecutionEnvironment(runtime) {
	const env = new StreamExecutionEnvironment();
	env
		.fromSequence(1n, 400_000n)
		.setParallelism(2)
		.rebalance()
		.sinkTo({
			createWriter: () => ({
				async write(records) {
					let count = 0;
					for await (const _record of records) {
						count += 1;
						if (runtime.workerIndex === 1 && count > 2_000) {
							throw new Error("sink write failed on worker 1");
						}
					}
					return count;
				},
				async close() {
					await new Promise((resolve) => setTimeout(resolve, 300));
				},
			}),
		})
		.setParallelism(4);
	return env;
}
