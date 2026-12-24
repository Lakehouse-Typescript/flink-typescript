import { existsSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import {
	FileCheckpointStorage,
	FileSpillStateBackend,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
} from "../dist/index.js";
import { positionSource, sleep } from "./checkpoint-regression-helpers.mjs";

/** Streams checkpoint state between workers and fails once on the way. */
export function createStreamExecutionEnvironment(runtime) {
	const directory = process.env.FLINK_TYPESCRIPT_REGRESSION_OUTPUT;
	const failed = join(directory, "failed");
	const env = new StreamExecutionEnvironment()
		.enableCheckpointing({
			intervalMs: 60,
			storage: new FileCheckpointStorage(join(directory, "checkpoints"), {
				streamSpillStates: true,
			}),
		})
		.setRestartStrategy({ maxAttempts: 3, delayMs: 0 })
		.setStateBackend(
			new FileSpillStateBackend({
				directory: join(directory, `state-${runtime.workerIndex}`),
			}),
		);
	env
		.fromSource(
			positionSource(300, () => sleep(3)),
			"numbers",
		)
		.uid("numbers")
		.keyBy((value) => value % 50)
		.setParallelism(2)
		.process(() => {
			let state;
			return {
				open(context) {
					state = context.getState(new ValueStateDescriptor("count", 0));
				},
				processElement(value, _context, out) {
					state.update(state.value() + 1);
					if (value >= 200 && !existsSync(failed)) {
						writeFileSync(failed, "");
						throw new Error("fail once");
					}
					out.collect(value);
				},
			};
		})
		.uid("counts")
		.forEach(() => {});
	return env;
}
