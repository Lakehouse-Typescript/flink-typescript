import assert from "node:assert/strict";
import test from "node:test";
import {
	AfterMatchSkipStrategy as Skip,
	OutputTag,
	Pattern,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";
import { createPatternProcessFunction } from "../dist/stream/cep.js";
import {
	KeyedStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";

for (const strategy of [Skip.noSkip(), Skip.skipToNext()]) {
	for (const parallelism of [1, 2]) {
		test(`CEP ${strategy.kind} forwards timed-out matches at parallelism ${parallelism}`, async () => {
			const env = new StreamExecutionEnvironment();
			const timedOut = new OutputTag("timed-out");
			const late = new OutputTag("late");
			const watermarks = WatermarkStrategy.forGenerator(() => ({
				onEvent(event, timestamp, output) {
					if (event.kind === "watermark") output.emitWatermark(timestamp);
				},
				onPeriodicEmit() {},
			}));
			const input = env
				.fromElements(
					{ key: "a", kind: "start", id: "first", time: 1 },
					{ key: "a", kind: "watermark", id: "wm", time: 5 },
					{ key: "a", kind: "start", id: "late", time: 3 },
					{ key: "a", kind: "end", id: "end", time: 6 },
					{ key: "a", kind: "start", id: "a", time: 10 },
					{ key: "b", kind: "start", id: "b", time: 11 },
					{ key: "a", kind: "watermark", id: "wm2", time: 30 },
				)
				.assignTimestampsAndWatermarks((event) => event.time, watermarks);
			const selected = input
				.keyBy((event) => event.key)
				.setParallelism(parallelism)
				.match(
					Pattern.begin("start", strategy)
						.where((event) => event.kind === "start")
						.followedBy("end")
						.where((event) => event.kind === "end")
						.within(10),
				)
				.sideOutputLateData(late)
				.sideOutputTimedOut(timedOut)
				.select((match) => match.end[0].id)
				.setParallelism(parallelism);
			const matches = [];
			const timeouts = [];
			const lateRecords = [];
			selected.forEach((value) => {
				matches.push(value);
			});
			selected.getSideOutput(timedOut).forEach((match, time) => {
				timeouts.push([match.start[0].id, time]);
			});
			selected.getSideOutput(late).forEach((value, time) => {
				lateRecords.push([value.id, time]);
			});
			await env.execute("cep-timeouts");
			assert.deepEqual(matches, ["end"]);
			assert.deepEqual(timeouts.sort(), [
				["a", 20],
				["b", 21],
			]);
			assert.deepEqual(lateRecords, [["late", 3]]);
		});
	}

	test(`CEP ${strategy.kind} times out before matching the deadline record`, async () => {
		const env = new StreamExecutionEnvironment();
		const timedOut = new OutputTag("timeout");
		const selected = env
			.fromElements(
				{ kind: "end", time: 29 },
				{ kind: "start", time: 1 },
				{ kind: "end", time: 11 },
				{ kind: "start", time: 20 },
			)
			.assignTimestampsAndWatermarks(
				(event) => event.time,
				WatermarkStrategy.noWatermarks(),
			)
			.match(
				Pattern.begin("start", strategy)
					.where((event) => event.kind === "start")
					.followedBy("end")
					.where((event) => event.kind === "end")
					.within(10),
			)
			.sideOutputTimedOut(timedOut)
			.select((match) => [match.start[0].time, match.end[0].time]);
		const matches = [];
		const timeouts = [];
		selected.forEach((match) => {
			matches.push(match);
		});
		selected.getSideOutput(timedOut).forEach((match, time) => {
			timeouts.push([match.start[0].time, time]);
		});
		await env.execute("cep-deadlines");
		assert.deepEqual(matches, [[20, 29]]);
		assert.deepEqual(timeouts, [[1, 11]]);
	});

	test(`CEP ${strategy.kind} restores timeouts and completes terminal exclusions`, async () => {
		const tag = new OutputTag("timeout");
		const pattern = Pattern.begin("start", strategy)
			.where((event) => event === "a")
			.followedBy("end")
			.where((event) => event === "b")
			.within(10);
		const definition = pattern.compile();
		const timers = new Set();
		const timeouts = [];
		const context = (timestamp, currentWatermark = timestamp) => ({
			key: "key",
			timestamp,
			currentWatermark,
			timeDomain: "event-time",
			timerService: () => ({
				registerEventTimeTimer: (time) => timers.add(time),
				deleteEventTimeTimer: (time) => timers.delete(time),
			}),
			output: (outputTag, match, time) => {
				assert.equal(outputTag, tag);
				timeouts.push([match, time]);
			},
		});
		const output = { collect() {} };
		const backend = new KeyedStateBackend();
		const before = createPatternProcessFunction(definition, undefined, tag);
		before.open(backend);
		backend.setCurrentKey("key");
		await before.processElement("a", context(1, -Infinity), output);
		await before.onTimer(1, context(1), output);
		const state = structuredClone(
			backend.getState(new ValueStateDescriptor(definition.stateName)).value(),
		);
		const restored = new KeyedStateBackend();
		const after = createPatternProcessFunction(definition, undefined, tag);
		after.open(restored);
		restored.setCurrentKey("key");
		restored
			.getState(new ValueStateDescriptor(definition.stateName))
			.update(state);
		await after.onTimer(11, context(50), output);
		assert.deepEqual(timeouts, [[{ start: ["a"] }, 11]]);
		await after.onTimer(11, context(50), output);
		assert.equal(timeouts.length, 1);

		const negative = Pattern.begin("start", strategy)
			.where((event) => event === "a")
			.notFollowedBy("no")
			.where((event) => event === "n")
			.within(10);
		const operator = createPatternProcessFunction(
			negative.compile(),
			undefined,
			tag,
		);
		operator.open(restored);
		const matches = [];
		const collect = { collect: (match) => matches.push(match) };
		await operator.processElement("a", context(20, -Infinity), collect);
		await operator.onTimer(20, context(20), collect);
		await operator.onTimer(30, context(30), collect);
		assert.deepEqual(matches, [{ start: ["a"] }]);
		assert.equal(timeouts.length, 1);
	});
}

test("CEP timed-out output configuration precedes selection", () => {
	const env = new StreamExecutionEnvironment();
	const stream = env.fromElements("a").match(Pattern.begin("start"));
	assert.throws(() => stream.sideOutputTimedOut(null), /OutputTag/);
	stream.select((match) => match);
	assert.throws(
		() => stream.sideOutputTimedOut(new OutputTag("timeout")),
		/before select/,
	);
});

for (const strategy of [
	Skip.noSkip(),
	Skip.skipToNext(),
	Skip.skipPastLastEvent(),
]) {
	test(`CEP ${strategy.kind} releases completed matches before timeouts`, async () => {
		const pattern = Pattern.begin("start", strategy)
			.where((event) => event === "a")
			.followedByAny("middle")
			.where((event) => event === "b")
			.notFollowedBy("no")
			.where((event) => event === "n")
			.within(10);
		const tag = new OutputTag("timeout");
		const operator = createPatternProcessFunction(
			pattern.compile(),
			undefined,
			tag,
		);
		const backend = new KeyedStateBackend();
		operator.open(backend);
		backend.setCurrentKey("key");
		const timers = new Set();
		const outputs = [];
		const context = (timestamp, currentWatermark) => ({
			key: "key",
			timestamp,
			currentWatermark,
			timeDomain: "event-time",
			timerService: () => ({
				registerEventTimeTimer: (time) => timers.add(time),
				deleteEventTimeTimer: (time) => timers.delete(time),
			}),
			output: (_, match) => outputs.push(["timeout", match]),
		});
		const output = { collect: (match) => outputs.push(["match", match]) };
		await operator.processElement("a", context(1, -Infinity), output);
		await operator.processElement("b", context(2, -Infinity), output);
		while (timers.size > 0) {
			const time = Math.min(...timers);
			timers.delete(time);
			await operator.onTimer(time, context(time, Infinity), output);
		}
		assert.deepEqual(outputs, [
			["match", { start: ["a"], middle: ["b"] }],
			["timeout", { start: ["a"] }],
		]);
	});
}
