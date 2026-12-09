import { StreamExecutionEnvironment } from "../dist/index.js";

/**
 * A checkpointed source(p2) -> map(p2) -> sink(p2) pipeline across two worker
 * processes. Each map subtask merges barriers from both source subtasks, and
 * the source states reach it as separate structured clones.
 */
export function createStreamExecutionEnvironment() {
	const env = new StreamExecutionEnvironment().enableCheckpointing(5);
	env
		.fromElements(...Array.from({ length: 40 }, (_, index) => index))
		.setParallelism(2)
		.map(async (value) => {
			await new Promise((resolve) => setTimeout(resolve, 10));
			return value;
		})
		.setParallelism(2)
		.sinkTo({
			createWriter: () => {
				let checkpoints = 0;
				return {
					prepareCheckpoint() {
						checkpoints += 1;
					},
					async write(records) {
						let sum = 0;
						for await (const { value } of records) sum += value;
						return { sum, checkpoints };
					},
				};
			},
		})
		.setParallelism(2);
	return env;
}
