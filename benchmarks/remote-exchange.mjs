// Runs a keyed job on a remote worker group of two workers over loopback
// TCP, with the relay and both workers in this process, and reports the
// wall time and the process CPU time per run in milliseconds. CPU time
// covers the relay and both workers, and varies less with load from other
// processes than wall time.
//
//   node benchmarks/remote-exchange.mjs [candidate-dist] [baseline-dist]
//
// With a baseline, the builds run in interleaved pairs. FLINK_TS_REMOTE_ORDERS
// sets the order count (default 200,000), FLINK_TS_REMOTE_NOTE_BYTES the size
// of a text field in each order (default 40), and FLINK_TS_REMOTE_SAMPLES the
// pairs (default 9). FLINK_TS_REMOTE_WORKLOAD picks the job: `keyed` (the
// default) runs a keyBy between two workers, and `exchange` sends every
// order from worker 0 to worker 1 through the exchange alone, without
// operators (see remote-exchange-job.mjs).
import { loadBuilds, positiveInteger, runPairs } from "./ab-pairs.mjs";

const orderCount = positiveInteger(
	process.env.FLINK_TS_REMOTE_ORDERS,
	200_000,
	"FLINK_TS_REMOTE_ORDERS",
);
const noteBytes = positiveInteger(
	process.env.FLINK_TS_REMOTE_NOTE_BYTES,
	40,
	"FLINK_TS_REMOTE_NOTE_BYTES",
);
const workload = process.env.FLINK_TS_REMOTE_WORKLOAD ?? "keyed";
if (workload !== "keyed" && workload !== "exchange") {
	throw new RangeError("FLINK_TS_REMOTE_WORKLOAD must be keyed or exchange");
}
const samples = positiveInteger(
	process.env.FLINK_TS_REMOTE_SAMPLES,
	9,
	"FLINK_TS_REMOTE_SAMPLES",
);
const builds = await loadBuilds({
	flink: "index.js",
	worker: "worker.js",
});
const orders = Array.from({ length: orderCount }, (_, index) => ({
	id: index,
	customer: `customer-${index % 1_000}`,
	amount: index % 100,
	note: `order ${index} `.padEnd(noteBytes, "-"),
}));
const expectedTotal = orders.reduce((sum, order) => sum + order.amount, 0);
const jobModule = new URL("./remote-exchange-job.mjs", import.meta.url);
const workers = [
	{ id: "worker-a", slots: 1 },
	{ id: "worker-b", slots: 1 },
];

await runPairs(
	`remote worker group ${workload} (ms/run, ${orderCount} orders, ${noteBytes}-byte notes)`,
	builds,
	async ({ flink, worker }) => {
		globalThis.remoteExchangeBenchmark = { flink, orders, workload };
		const started = performance.now();
		const startedCpu = process.cpuUsage();
		const group = await worker.startRemoteWorkerGroup(workers, {
			jobName: "remote-exchange-benchmark",
		});
		const runs = workers.map(({ id }) =>
			worker.runRemoteWorkerModule(jobModule, {
				endpoint: group.endpoint,
				workerId: id,
			}),
		);
		const [{ workers: results }] = await Promise.all([
			group.completion,
			...runs,
		]);
		const wallMs = performance.now() - started;
		const cpu = process.cpuUsage(startedCpu);
		const cpuMs = (cpu.user + cpu.system) / 1_000;
		let count = 0;
		let total = 0;
		for (const { result } of results) {
			for (const sink of result.sinks) {
				count += sink.value.count;
				total += sink.value.total;
			}
		}
		if (count !== orderCount || total !== expectedTotal) {
			throw new Error(`The job saw ${count} orders totalling ${total}`);
		}
		return { wallMs, cpuMs };
	},
	{ warmups: 1, samples },
);
