import assert from "node:assert/strict";
import test from "node:test";
import {
	AfterMatchSkipStrategy as Skip,
	OutputTag,
	Pattern,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

for (const strategy of [Skip.noSkip(), Skip.skipToNext()]) {
	for (const parallelism of [1, 2]) {
		test(`CEP ${strategy.kind} forwards late records at parallelism ${parallelism}`, async () => {
			const env = new StreamExecutionEnvironment();
			const late = new OutputTag("late");
			const other = new OutputTag("other");
			const strategyForWatermarks = WatermarkStrategy.forGenerator(() => ({
				onEvent(event, timestamp, output) {
					if (event.kind === "watermark") output.emitWatermark(timestamp);
				},
				onPeriodicEmit() {},
			}));
			const input = env
				.fromElements(
					{ key: "a", kind: "start", id: "start", time: 1 },
					{ key: "a", kind: "watermark", id: "wm", time: 5 },
					{ key: "a", kind: "late", id: "older", time: 4 },
					{ key: "b", kind: "late", id: "equal", time: 5 },
					{ key: "a", kind: "end", id: "end", time: 7 },
					{ key: "a", kind: "watermark", id: "wm2", time: 8 },
				)
				.assignTimestampsAndWatermarks(
					(event) => event.time,
					strategyForWatermarks,
				);
			const stream = input
				.keyBy((event) => event.key)
				.setParallelism(parallelism)
				.match(
					Pattern.begin("start", strategy)
						.where((event) => event.kind === "start")
						.followedBy("end")
						.where((event) => event.kind === "end")
						.within(10),
				)
				.sideOutputLateData(late);
			const selected = stream
				.select(async (match) => [match.start[0].id, match.end[0].id])
				.setParallelism(parallelism);
			const second = stream
				.select((match) => match.end[0].id)
				.setParallelism(parallelism);
			const matches = [];
			const lateRecords = [];
			const secondMatches = [];
			const secondLate = [];
			const unexpected = [];
			selected.forEach((value) => {
				matches.push(value);
			});
			selected.getSideOutput(late).forEach((value, time) => {
				lateRecords.push([value.id, time]);
			});
			selected.getSideOutput(other).forEach((value) => {
				unexpected.push(value);
			});
			second.forEach((value) => {
				secondMatches.push(value);
			});
			second.getSideOutput(late).forEach((value) => {
				secondLate.push(value.id);
			});
			await env.execute("cep-late-data");
			assert.deepEqual(matches, [["start", "end"]]);
			assert.deepEqual(secondMatches, ["end"]);
			assert.deepEqual(lateRecords.sort(), [
				["equal", 5],
				["older", 4],
			]);
			assert.deepEqual(secondLate.sort(), ["equal", "older"]);
			assert.deepEqual(unexpected, []);
		});
	}
}

test("CEP late output configuration precedes selection", () => {
	const env = new StreamExecutionEnvironment();
	const stream = env.fromElements(1).match(Pattern.begin("start"));
	assert.throws(() => stream.sideOutputLateData(null), /OutputTag/);
	stream.select((match) => match);
	assert.throws(
		() => stream.sideOutputLateData(new OutputTag("late")),
		/before select/,
	);
});
