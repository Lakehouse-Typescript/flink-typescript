import { StreamExecutionEnvironment } from "../dist/index.js";
import {
	positionSource,
	sleep,
	transactionalSink,
} from "./checkpoint-regression-helpers.mjs";

/**
 * The follower's source ends more than a checkpoint timeout before the
 * leader's, and long before the next interval.
 */
export function createStreamExecutionEnvironment() {
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 60_000,
		checkpointTimeoutMs: 3_000,
		tolerableCheckpointFailures: 0,
	});
	env
		.fromSource(
			positionSource(900, () => sleep(5)),
			"long",
		)
		.sinkTo(transactionalSink([], undefined, "long-sink"));
	env
		.fromSource(
			positionSource(10, () => sleep(5)),
			"short",
		)
		.sinkTo(transactionalSink([], undefined, "short-sink"));
	return env;
}
