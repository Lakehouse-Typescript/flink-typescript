export function createStreamExecutionEnvironment(runtime) {
	return {
		executionPlan() {
			return { nodes: [], sinks: [] };
		},
		submit(jobName) {
			const schedule = runtime.schedule;
			const completion = runtime.exchange.requestSourceSplit(7, 0).then(() => ({
				jobName,
				executionId: "source-request",
				durationMs: 0,
				sinks: [],
				metrics: [{ schedule }],
			}));
			return {
				completion,
				cancel() {},
				async triggerSavepoint(path) {
					return path;
				},
			};
		},
	};
}
