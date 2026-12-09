import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

function timestampedSource(records) {
	return {
		openWithCheckpoints() {
			return records.map(([value, timestamp]) => ({
				kind: "record",
				value,
				timestamp,
			}));
		},
		snapshotState() {
			return 0;
		},
		restoreState() {},
	};
}

function collected(result, index = 0) {
	return result.sinks[index]?.value.map(({ value, timestamp }) => ({
		value,
		timestamp,
	}));
}

test("a source timestamp assigner receives the timestamp the source set", async () => {
	const environment = new StreamExecutionEnvironment();
	const seen = [];
	environment
		.fromSource(
			timestampedSource([
				["a", 1_234],
				["b", 1_500],
			]),
			WatermarkStrategy.forMonotonousTimestamps().withTimestampAssigner(
				(event, previousTimestamp) => {
					seen.push([event, previousTimestamp]);
					return previousTimestamp + 1;
				},
			),
			"Timestamped",
		)
		.sinkTo(collectSink());
	const result = await environment.execute("source-timestamps");
	assert.deepEqual(seen, [
		["a", 1_234],
		["b", 1_500],
	]);
	assert.deepEqual(collected(result), [
		{ value: "a", timestamp: 1_235 },
		{ value: "b", timestamp: 1_501 },
	]);
});

test("a source watermark strategy without an assigner keeps source timestamps", async () => {
	const environment = new StreamExecutionEnvironment();
	const stream = environment.fromSource(
		timestampedSource([
			[1, 1_000],
			[2, 1_500],
			[3, 6_000],
		]),
		WatermarkStrategy.forBoundedOutOfOrderness(0),
		"Kafka-like",
	);
	stream.sinkTo(collectSink(), "records");
	stream
		.windowTumbling(5_000)
		.reduce((left, right) => left + right)
		.sinkTo(collectSink(), "windows");
	const result = await environment.execute("source-timestamps-no-assigner");
	assert.deepEqual(collected(result, 0), [
		{ value: 1, timestamp: 1_000 },
		{ value: 2, timestamp: 1_500 },
		{ value: 3, timestamp: 6_000 },
	]);
	assert.deepEqual(
		collected(result, 1).map(({ value }) => value),
		[3, 3],
	);
	assert.deepEqual(
		environment
			.executionPlan()
			.nodes.slice(0, 2)
			.map(({ name }) => name),
		["Kafka-like", "Kafka-like Timestamps and Watermarks Generator"],
	);
});

test("a source watermark strategy without an assigner rejects records without timestamps", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromSource(async function* () {
			yield "untimed";
		}, WatermarkStrategy.forMonotonousTimestamps())
		.sinkTo(collectSink());
	await assert.rejects(
		environment.execute("untimed-source"),
		/requires assigned event timestamps/u,
	);

	const none = new StreamExecutionEnvironment();
	none
		.fromSource(
			timestampedSource([["kept", 7]]),
			WatermarkStrategy.noWatermarks(),
			"Untouched",
		)
		.sinkTo(collectSink());
	assert.deepEqual(collected(await none.execute("no-watermarks")), [
		{ value: "kept", timestamp: 7 },
	]);
	assert.deepEqual(
		none.executionPlan().nodes.map(({ name }) => name),
		["Untouched"],
	);
});

test("stream timestamp assigners receive the previous record timestamp", async () => {
	const environment = new StreamExecutionEnvironment();
	const seen = { async: [], sync: [], keyed: [] };
	environment
		.fromElements(10, 20)
		.assignTimestamps((value) => value)
		.assignTimestamps(async (value, previousTimestamp) => {
			seen.async.push(previousTimestamp);
			return previousTimestamp + value;
		})
		.assignTimestampsSync((_value, previousTimestamp) => {
			seen.sync.push(previousTimestamp);
			return previousTimestamp + 1;
		})
		.keyBy((value) => value)
		.assignTimestamps((_value, previousTimestamp) => {
			seen.keyed.push(previousTimestamp);
			return new Date(previousTimestamp + 1);
		})
		.sinkTo(collectSink());
	const result = await environment.execute("previous-timestamps");
	assert.deepEqual(seen, {
		async: [10, 20],
		sync: [20, 40],
		keyed: [21, 41],
	});
	assert.deepEqual(
		collected(result)
			.map(({ timestamp }) => timestamp)
			.sort((left, right) => left - right),
		[22, 42],
	);
});
