import { StreamExecutionEnvironment } from "../dist/index.js";

/** The source emits the numbers from 1 to `total`. */
export const total = 2_000;

/**
 * A source that cannot split, chosen by FLINK_TYPESCRIPT_TEST_SOURCE, feeds a
 * rebalanced map(p2) and a sink(p2) across the workers of a group: a source
 * function, an async iterable, or, with checkpointing, a source object that
 * saves its position. Each writer returns the sum of the values it read and
 * the number of checkpoints it committed.
 */
export function createStreamExecutionEnvironment() {
	const kind = process.env.FLINK_TYPESCRIPT_TEST_SOURCE;
	const env = new StreamExecutionEnvironment();
	let stream;
	if (kind === "function") {
		stream = env.fromSource(numbers, "Function Source");
	} else if (kind === "async-iterable") {
		stream = env.fromAsyncIterable(numbers());
	} else {
		env.enableCheckpointing({ intervalMs: 5, checkpointTimeoutMs: 5_000 });
		stream = env.fromSource(countingSource(), "Counting Source");
	}
	stream
		.rebalance()
		.map((value) => value)
		.setParallelism(2)
		.sinkTo({
			createWriter: () => {
				let commits = 0;
				return {
					prepareCheckpoint() {},
					commitCheckpoint() {
						commits += 1;
					},
					async write(records) {
						let sum = 0;
						for await (const { value } of records) sum += value;
						return { sum, commits };
					},
				};
			},
		})
		.setParallelism(2);
	return env;
}

async function* numbers() {
	for (let value = 1; value <= total; value += 1) yield value;
}

/** A source that is not parallel: it saves and restores the next number. */
function countingSource() {
	let next = 1;
	return {
		restoreState(state) {
			next = state ?? 1;
		},
		snapshotState() {
			return next;
		},
		async *open() {
			while (next <= total) {
				// Pause now and then so that checkpoints complete mid-stream.
				if (next % 100 === 0) {
					await new Promise((resolve) => setTimeout(resolve, 1));
				}
				const value = next;
				next += 1;
				yield value;
			}
		},
	};
}
