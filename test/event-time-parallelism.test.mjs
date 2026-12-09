import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	OutputTag,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

function parallelismByName(environment) {
	return Object.fromEntries(
		environment
			.executionPlan()
			.nodes.map(({ name, parallelism }) => [name, parallelism]),
	);
}

test("setParallelism after assignTimestampsAndWatermarks reaches the timestamp assigner", () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements(1, 2, 3)
		.setParallelism(2)
		.map((value) => value, "Upstream")
		.setParallelism(2)
		.assignTimestampsAndWatermarks(
			(value) => value,
			WatermarkStrategy.forMonotonousTimestamps(),
			"Event Time",
		)
		.setParallelism(3)
		.sinkTo(collectSink());
	assert.deepEqual(parallelismByName(environment), {
		"Elements Source": 2,
		Upstream: 2,
		"Event Time Timestamp Assigner": 3,
		"Event Time Generator": 3,
	});
});

test("setParallelism on a watermark generator reaches the sync or async assigner before it", () => {
	for (const variant of ["assignTimestamps", "assignTimestampsSync"]) {
		const environment = new StreamExecutionEnvironment();
		environment
			.fromElements(1, 2, 3)
			.map((value) => value, "Upstream")
			.setParallelism(2)
			[variant]((value) => value, "Assigner")
			.withWatermarks(WatermarkStrategy.forMonotonousTimestamps(), "Generator")
			.setParallelism(4)
			.sinkTo(collectSink());
		assert.deepEqual(
			parallelismByName(environment),
			{
				"Elements Source": 1,
				Upstream: 2,
				Assigner: 4,
				Generator: 4,
			},
			variant,
		);
	}
});

test("setParallelism after fromSource with a watermark strategy keeps the source chain together", () => {
	const splitSource = { createEnumerator() {}, createReader() {} };
	const withAssigner = new StreamExecutionEnvironment();
	withAssigner
		.fromSource(
			splitSource,
			WatermarkStrategy.forMonotonousTimestamps().withTimestampAssigner(
				(value) => value,
			),
			"Splits",
		)
		.setParallelism(3)
		.sinkTo(collectSink());
	assert.deepEqual(parallelismByName(withAssigner), {
		Splits: 3,
		"Splits Timestamps and Watermarks Timestamp Assigner": 3,
		"Splits Timestamps and Watermarks Generator": 3,
	});

	const withoutAssigner = new StreamExecutionEnvironment();
	withoutAssigner
		.fromSource(splitSource, WatermarkStrategy.forMonotonousTimestamps(), "Raw")
		.setParallelism(2)
		.sinkTo(collectSink());
	assert.deepEqual(parallelismByName(withoutAssigner), {
		Raw: 2,
		"Raw Timestamps and Watermarks Generator": 2,
	});
});

test("parallel watermark generators keep a slow partition's records on time", async () => {
	const environment = new StreamExecutionEnvironment().setAutoWatermarkInterval(
		1,
	);
	const late = new OutputTag("late");
	const records = Array.from({ length: 40 }, (_, index) => ({
		value: index,
		at: index * 10,
	}));
	let releaseEven;
	const evenReleased = new Promise((resolve) => {
		releaseEven = resolve;
	});
	let oddSeen = 0;
	// The collection source sends even records to subtask 0 and odd records to
	// subtask 1. Subtask 0 waits until the odd partition has finished and its
	// watermarks have had time to reach the window.
	const counted = environment
		.fromCollection(records)
		.setParallelism(2)
		.map(async (record) => {
			if (record.value % 2 === 0) await evenReleased;
			return record;
		})
		.setParallelism(2)
		.assignTimestampsAndWatermarks((record) => {
			if (record.value % 2 === 1 && ++oddSeen === records.length / 2) {
				setTimeout(releaseEven, 100);
			}
			return record.at;
		}, WatermarkStrategy.forMonotonousTimestamps())
		.setParallelism(2)
		.keyBy(() => "all")
		.windowTumbling(100)
		.sideOutputLateData(late)
		.aggregate({
			createAccumulator: () => 0,
			add: (_record, count) => count + 1,
			getResult: (count) => count,
			merge: (left, right) => left + right,
		});
	const windows = counted.sinkTo(collectSink(), "windows");
	const dropped = counted.getSideOutput(late).sinkTo(collectSink(), "late");
	const result = await environment.execute("parallel-event-time");
	assert.deepEqual(
		dropped.valueFrom(result).map(({ value }) => value.value),
		[],
	);
	assert.equal(
		windows.valueFrom(result).reduce((sum, { value }) => sum + value, 0),
		records.length,
	);
});
