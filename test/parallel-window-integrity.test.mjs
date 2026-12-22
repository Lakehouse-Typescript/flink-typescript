import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import {
	collectSink,
	OutputTag,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

test("four parallel event-time partitions preserve every window without a late-data sink", async () => {
	const records = Array.from({ length: 400 }, (_, value) => ({
		value,
		at: value * 10,
	}));
	for (const withLateOutput of [false, true, false]) {
		const environment =
			new StreamExecutionEnvironment().setAutoWatermarkInterval(1);
		const late = new OutputTag("late");
		const windowed = environment
			.fromCollection(records)
			.setParallelism(4)
			.map(async (record) => {
				if (record.value % 4 === 0) await delay(2);
				return record;
			})
			.setParallelism(4)
			.assignTimestampsAndWatermarks(
				(record) => record.at,
				WatermarkStrategy.forMonotonousTimestamps(),
			)
			.setParallelism(4)
			.keyBy(() => "all")
			.windowTumbling(100);
		if (withLateOutput) windowed.sideOutputLateData(late);
		const aggregated = windowed.aggregate({
			createAccumulator: () => [],
			add: (record, values) => [...values, record.value],
			getResult: (values) => values,
			merge: (left, right) => [...left, ...right],
		});
		const windows = aggregated.sinkTo(collectSink());
		const dropped = withLateOutput
			? aggregated.getSideOutput(late).sinkTo(collectSink())
			: undefined;
		const result = await environment.execute("parallel-window-integrity");
		const actual = windows
			.valueFrom(result)
			.map(({ value }) => [...value].sort((a, b) => a - b))
			.sort((a, b) => a[0] - b[0]);
		const expected = Array.from({ length: 40 }, (_, window) =>
			Array.from({ length: 10 }, (_, offset) => window * 10 + offset),
		);
		assert.deepEqual(actual, expected);
		if (dropped) assert.deepEqual(dropped.valueFrom(result), []);
	}
});
