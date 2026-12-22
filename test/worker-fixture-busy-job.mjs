import { writeFileSync } from "node:fs";
import { StreamExecutionEnvironment } from "../dist/index.js";

export function createStreamExecutionEnvironment() {
	const env = new StreamExecutionEnvironment();
	env.fromElements(1).sinkTo({
		async write(records) {
			for await (const _record of records) {
			}
			writeFileSync(process.env.FLINK_TYPESCRIPT_BUSY_MARKER, "ready");
			for (;;) {}
		},
	});
	return env;
}
