import { writeFileSync } from "node:fs";
import { StreamExecutionEnvironment } from "../dist/index.js";
import { positionSource, sleep } from "./checkpoint-regression-helpers.mjs";

/** Writes the last value that a parallel reduce saw for each key. */
export function createStreamExecutionEnvironment() {
	const env = new StreamExecutionEnvironment();
	env
		.fromSource(
			positionSource(200, (position) => sleep(position % 3 ? 0 : 1)),
			"numbers",
		)
		.map((value) => ({ key: value % 7, value }))
		.keyBy(({ key }) => key)
		.setParallelism(3)
		.reduce((_previous, latest) => latest)
		.sinkTo({
			name: "latest",
			async write(records) {
				const latest = {};
				for await (const { value } of records) latest[value.key] = value.value;
				if (Object.keys(latest).length > 0) {
					writeFileSync(
						process.env.FLINK_TYPESCRIPT_REGRESSION_OUTPUT,
						JSON.stringify(latest),
					);
				}
				return 0;
			},
		});
	return env;
}
