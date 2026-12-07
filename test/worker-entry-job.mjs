import { parentPort } from "node:worker_threads";

export function createStreamExecutionEnvironment(runtime) {
	return {
		submit(jobName, options) {
			parentPort?.postMessage({
				kind: "submitted",
				jobName,
				workerIndex: runtime.workerIndex,
				workerCount: runtime.workerCount,
				runtimeMatches: options.workerRuntime === runtime,
			});
			return {
				completion: Promise.resolve({
					jobName,
					executionId: "entry-test",
					durationMs: 0,
					sinks: [],
					metrics: [],
				}),
				cancel() {},
				async triggerSavepoint(path) {
					return path;
				},
			};
		},
	};
}
