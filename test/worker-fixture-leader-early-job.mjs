import { StreamExecutionEnvironment } from "../dist/index.js";

/** Records that the source reader on worker 1 emits, one every 5 ms. */
export const slowRecords = 40;
/** Records that the source reader on worker 0 emits at once. */
export const fastRecords = 3;

/**
 * Worker 0 reads a few records and finishes long before worker 1, which reads
 * slowly and owns the only subtask of a transactional sink. Worker 0 still
 * coordinates the checkpoints, so the final checkpoint of worker 1's sink
 * must complete and commit after worker 0 has no work left.
 */
export function createStreamExecutionEnvironment() {
	const env = new StreamExecutionEnvironment().enableCheckpointing(10);
	let staged = 0;
	let committed = 0;
	env
		.fromSource(
			{
				supportsRestore: true,
				snapshotState: () => undefined,
				restoreState() {},
				open() {
					throw new Error("this source only runs in parallel");
				},
				createSubtaskSources(parallelism) {
					return Array.from({ length: parallelism }, (_, index) =>
						subtaskSource(index),
					);
				},
			},
			"skewed source",
		)
		.setParallelism(2)
		.rebalance()
		.sinkTo({
			name: "transactional sink",
			stateKey: "transactional sink",
			async write(records) {
				let seen = 0;
				for await (const _record of records) {
					seen += 1;
					staged += 1;
				}
				return { seen, committed };
			},
			prepareCheckpoint() {
				const batch = staged;
				staged = 0;
				return batch;
			},
			async commitCheckpoint(_barrier, batch) {
				committed += batch;
				return committed;
			},
		})
		.setParallelism(1);
	return env;
}

function subtaskSource(index) {
	let position = 0;
	const total = index === 0 ? fastRecords : slowRecords;
	return {
		supportsRestore: true,
		snapshotState: () => position,
		restoreState(state) {
			position = state ?? 0;
		},
		async *open() {
			while (position < total) {
				if (index === 1) await new Promise((resolve) => setTimeout(resolve, 5));
				position += 1;
				yield `${index}:${position}`;
			}
		},
	};
}
