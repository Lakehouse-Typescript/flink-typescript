/**
 * The job that benchmarks/remote-exchange.mjs runs on each remote worker.
 * The benchmark sets the library build, the orders, and the workload in
 * `globalThis.remoteExchangeBenchmark` before each run.
 *
 * - `keyed`: orders from a source with two subtasks, keyed by customer
 *   into a sink with two subtasks, so about half of the orders cross
 *   between workers.
 * - `exchange`: worker 0 publishes every order to worker 1 in batches
 *   through its exchange client, as a keyed exchange does, and worker 1
 *   reads them. This leaves out the operators.
 */
export function createStreamExecutionEnvironment(runtime) {
	const { flink, orders, workload } = globalThis.remoteExchangeBenchmark;
	if (workload === "exchange") return exchangeOnly(runtime, orders);
	const env = new flink.StreamExecutionEnvironment();
	env
		.fromCollection(orders)
		.setParallelism(2)
		.keyBy((order) => order.customer)
		.sinkTo({
			createWriter: () => ({
				async write(records) {
					let count = 0;
					let total = 0;
					for await (const { value } of records) {
						count += 1;
						total += value.amount;
					}
					return { count, total };
				},
			}),
		})
		.setParallelism(2);
	return env;
}

const batchSize = 1_024;

function exchangeOnly(runtime, orders) {
	const { exchange, workerIndex } = runtime;
	return {
		executionPlan() {
			return { nodes: [], sinks: [] };
		},
		submit(jobName) {
			const run = async () => {
				let count = 0;
				let total = 0;
				if (workerIndex === 0) {
					for (let start = 0; start < orders.length; start += batchSize) {
						const batch = orders
							.slice(start, start + batchSize)
							.map((value) => ({ value, timestamp: undefined }));
						await exchange.sendBatch("orders", 0, 1, 0, batch);
					}
					await exchange.end("orders", 0, 1, 0);
				} else {
					const producers = [{ workerIndex: 0, subtaskIndex: 0 }];
					for await (const { value } of exchange.input(
						"orders",
						0,
						producers,
					)) {
						count += 1;
						total += value.amount;
					}
				}
				return {
					jobName,
					executionId: "remote-exchange-benchmark",
					durationMs: 0,
					sinks: [{ value: { count, total } }],
					metrics: [],
				};
			};
			return {
				completion: run(),
				cancel() {},
				async triggerSavepoint(path) {
					return path;
				},
			};
		},
	};
}
