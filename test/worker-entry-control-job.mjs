import { parentPort } from "node:worker_threads";

export function createStreamExecutionEnvironment(runtime) {
	return {
		executionPlan() {
			return { nodes: [], sinks: [] };
		},
		checkpointIntervalMs: 20,
		submit(jobName, options) {
			parentPort?.postMessage({
				kind: "submitted",
				jobName,
				workerId: runtime.workerId,
				schedule: runtime.schedule,
				runtimeMatches: options.workerRuntime === runtime,
			});
			const completion = new Promise((resolve) => {
				setTimeout(
					() =>
						resolve({
							jobName,
							executionId: "controlled-entry",
							durationMs: 1,
							sinks: [],
							metrics: [],
						}),
					200,
				);
			});
			return {
				completion,
				cancel(reason) {
					parentPort?.postMessage({
						kind: "cancelled",
						reason: reason.message,
					});
				},
				async triggerSavepoint(path) {
					if (path === "/bad") throw new Error("savepoint refused");
					if (path === "/string") throw "string savepoint failure";
					return path;
				},
			};
		},
	};
}
