import {
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

export function createStreamExecutionEnvironment() {
	const env = new StreamExecutionEnvironment();
	const keyed = env
		.fromCollection(
			Array.from({ length: 40 }, (_, index) => ({
				key: `k${index % 8}`,
				time: index,
				value: index + 1,
			})),
		)
		.assignTimestampsAndWatermarks(
			(row) => row.time,
			WatermarkStrategy.forMonotonousTimestamps(),
		)
		.keyBySync((row) => row.key)
		.setParallelism(2);
	const aggregate = {
		createAccumulator: () => ({ n: 0, sum: 0 }),
		add: (row, acc) => ({ n: acc.n + 1, sum: acc.sum + row.value }),
		getResult: (acc) => acc,
		merge: (left, right) => ({
			n: left.n + right.n,
			sum: left.sum + right.sum,
		}),
	};
	for (const [name, window] of [
		["tumbling", keyed.windowTumbling(10)],
		["sliding", keyed.windowSliding(10, 5)],
		["session", keyed.windowSession(20)],
		["count", keyed.countWindow(4)],
		["sliding-count", keyed.countWindow(4, 2)],
	]) {
		window.aggregate(aggregate).sinkTo({
			name,
			createWriter: () => ({
				async write(records) {
					const values = [];
					for await (const { value } of records) values.push(value);
					return values;
				},
			}),
		});
	}
	return env;
}
