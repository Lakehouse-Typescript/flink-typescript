const startedKey = Symbol.for("flink-ts.remote-worker.cancellable-job.started");

export function createStreamExecutionEnvironment(runtime) {
	return {
		executionPlan() {
			return { nodes: [], sinks: [] };
		},
		submit() {
			runtime.exchange.registerSourceEnumerator(7, () => {
				globalThis[
					Symbol.for("flink-ts.remote-worker.source-request.received")
				] = true;
			});
			runtime.exchange.registerSourceReader(7, 0, (action) => {
				globalThis[
					Symbol.for("flink-ts.remote-worker.source-delivery.received")
				] = action.kind;
			});
			runtime.exchange.registerSourceReaderFinished(7, () => {
				globalThis[
					Symbol.for("flink-ts.remote-worker.source-reader-finished")
				] = true;
			});
			let rejectCompletion;
			const completion = new Promise((_resolve, reject) => {
				rejectCompletion = reject;
			});
			globalThis[startedKey] = true;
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
