/**
 * Sends messages to worker 0 through this worker's own exchange and
 * checkpoint clients, as a job's exchanges and sinks do. The test runs
 * this module as remote worker 1 in the test's own process and plays
 * worker 0. It sets, in `globalThis.workerExchangeFixture`, the plan both
 * workers report and the sends: `{ batch }` and `{ element }` publish to
 * worker 0's subtask 0, `{ acknowledge }` acknowledges a checkpoint for a
 * sink, and `{ commit }` asks worker 0 to commit a sink.
 */
export function createStreamExecutionEnvironment(runtime) {
	const fixture = globalThis.workerExchangeFixture;
	return {
		executionPlan() {
			return fixture.plan;
		},
		submit(jobName) {
			const completion = (async () => {
				for (const send of fixture.sends) {
					if (send.batch) {
						await runtime.exchange.sendBatch("fixture", 0, 0, 0, send.batch);
					} else if (send.element) {
						await runtime.exchange.send("fixture", 0, 0, 0, send.element);
					} else if (send.acknowledge) {
						const { sinkId, barrier } = send.acknowledge;
						await runtime.checkpoints.acknowledge(sinkId, barrier, undefined);
					} else {
						const { sinkId, barrier } = send.commit;
						await runtime.checkpoints.commitSink(0, sinkId, barrier, undefined);
					}
				}
				return {
					jobName,
					executionId: "exchange-publish",
					durationMs: 0,
					sinks: [],
					metrics: [],
				};
			})();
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
