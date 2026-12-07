export function createStreamExecutionEnvironment(runtime) {
	return {
		executionPlan() {
			return { nodes: [], sinks: [] };
		},
		submit() {
			let rejectCompletion;
			const completion = new Promise((_resolve, reject) => {
				rejectCompletion = reject;
			});
			void runtime.checkpoints
				.reportStatus("worker-1:0", "active")
				.catch(() => {});
			return {
				completion,
				cancel(reason) {
					rejectCompletion(reason);
				},
				async triggerSavepoint(path) {
					return path;
				},
			};
		},
	};
}
