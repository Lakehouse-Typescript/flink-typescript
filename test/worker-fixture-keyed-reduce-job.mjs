import { StreamExecutionEnvironment } from "../dist/index.js";

/** Number of records for each of the four keys. */
export const recordsPerKey = 5;

/**
 * A source -> keyed reduce -> sink job whose source and keyed parallelism
 * come from the environment, so a test can place the keyed subtasks
 * unevenly across workers. Each writer returns the highest running count
 * it saw for each key.
 */
export function createStreamExecutionEnvironment() {
	const sourceParallelism = Number(
		process.env.FLINK_TYPESCRIPT_TEST_SOURCE_PARALLELISM ?? 1,
	);
	const keyedParallelism = Number(
		process.env.FLINK_TYPESCRIPT_TEST_KEYED_PARALLELISM ?? 1,
	);
	const env = new StreamExecutionEnvironment();
	env
		.fromCollection(
			Array.from({ length: recordsPerKey * 4 }, (_, index) => ({
				key: `k${index % 4}`,
				count: 1,
			})),
		)
		.setParallelism(sourceParallelism)
		.keyBy((record) => record.key)
		.setParallelism(keyedParallelism)
		.reduce((total, record) => ({
			key: total.key,
			count: total.count + record.count,
		}))
		.sinkTo({
			createWriter: () => ({
				async write(records) {
					const counts = {};
					for await (const { value } of records) {
						counts[value.key] = Math.max(counts[value.key] ?? 0, value.count);
					}
					return counts;
				},
			}),
		})
		.setParallelism(keyedParallelism);
	return env;
}
