import assert from "node:assert/strict";
import test from "node:test";
import {
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";
import {
	isSourceSplitFinished,
	mergeStreamElements,
	SOURCE_SPLIT_FINISHED_STATUS,
} from "../dist/stream/async-iterable.js";
import { generateSplitAwareWatermarks } from "../dist/stream/source-watermarks.js";
import { toParallelCheckpointableSource } from "../dist/stream/source-api.js";

function context(overrides = {}) {
	return {
		executionId: "sources-hardening",
		jobName: "sources-hardening",
		signal: new AbortController().signal,
		restoredState: new Map(),
		...overrides,
	};
}

async function collect(input) {
	const output = [];
	for await (const value of input) output.push(value);
	return output;
}

async function* from(values) {
	yield* values;
}

function record(value, timestamp, sourceSplitId, sourceSubtaskIndex = 0) {
	return {
		value,
		timestamp,
		sourceSplitId,
		sourceOperatorId: 3,
		sourceSubtaskIndex,
	};
}

function finished(sourceSplitId, sourceSubtaskIndex = 0) {
	return {
		kind: "watermark-status",
		status: "active",
		sourceSplitId,
		sourceOperatorId: 3,
		sourceSubtaskIndex,
		sourceSplitFinished: true,
	};
}

const perEventWatermarks = () =>
	WatermarkStrategy.forGenerator(() => ({
		onEvent(_value, timestamp, output) {
			output.emitWatermark(timestamp);
		},
		onPeriodicEmit() {},
	}));

test("a finished split stops holding back the combined watermark and leaves state", async () => {
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const output = await collect(
		generateSplitAwareWatermarks(
			from([
				record("a", 1_000, "A"),
				record("b1", 2_000, "B"),
				finished("A"),
				record("b2", 3_000, "B"),
				barrier,
			]),
			context({ autoWatermarkIntervalMs: 0 }),
			perEventWatermarks(),
			5,
		),
	);
	assert.deepEqual(
		output
			.filter((element) => element.kind === "watermark")
			.map(({ timestamp }) => timestamp),
		[1_000, 2_000, 3_000, Number.POSITIVE_INFINITY],
	);
	assert.equal(output.filter(isSplitFinishedMarker).length, 0);
	const snapshot = output
		.find((element) => element.kind === "checkpoint")
		.states.get("operator:5");
	assert.deepEqual(
		snapshot.splits.map(({ splitId }) => splitId),
		["B"],
	);
});

test("finishing the last active split idles the output until a split resumes", async () => {
	const output = await collect(
		generateSplitAwareWatermarks(
			from([
				record("a", 10, "A"),
				{
					kind: "watermark-status",
					status: "idle",
					sourceSplitId: "B",
					sourceOperatorId: 3,
					sourceSubtaskIndex: 0,
				},
				// Raw source form, as the reader stream carries it to the merge.
				{
					kind: "watermark-status",
					status: SOURCE_SPLIT_FINISHED_STATUS,
					sourceSplitId: "A",
					sourceOperatorId: 3,
					sourceSubtaskIndex: 0,
				},
				// A split owned by another source subtask is not tracked here.
				finished("A", 1),
				finished("missing"),
				record("c", 30, "C"),
			]),
			context({ autoWatermarkIntervalMs: 0 }),
			perEventWatermarks(),
			5,
		),
	);
	assert.deepEqual(
		output.filter((element) => "kind" in element),
		[
			{ kind: "watermark", timestamp: 10 },
			{ kind: "watermark-status", status: "idle" },
			{ kind: "watermark-status", status: "active" },
			{ kind: "watermark", timestamp: 30 },
			{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
		],
	);
});

test("split watermark state does not grow with every split ever seen", async () => {
	const splitCount = 1_000;
	const elements = [];
	for (let index = 0; index < splitCount; index += 1) {
		elements.push(record(index, index, `split-${index}`));
		elements.push(finished(`split-${index}`));
	}
	elements.push(record("live", splitCount, "live"));
	elements.push({ kind: "checkpoint", checkpointId: 1n, states: new Map() });
	const output = await collect(
		generateSplitAwareWatermarks(
			from(elements),
			context({ autoWatermarkIntervalMs: 0 }),
			perEventWatermarks(),
			6,
		),
	);
	const snapshot = output
		.find((element) => element.kind === "checkpoint")
		.states.get("operator:6");
	assert.deepEqual(
		snapshot.splits.map(({ splitId }) => splitId),
		["live"],
	);
	const watermarks = output.filter((element) => element.kind === "watermark");
	assert.equal(watermarks.at(-2).timestamp, splitCount);
});

test("merges forward finished-split markers without changing input status", async () => {
	const merged = await collect(
		mergeStreamElements([
			from([
				{ kind: "watermark", timestamp: 5 },
				{
					kind: "watermark-status",
					status: SOURCE_SPLIT_FINISHED_STATUS,
					sourceSplitId: "A",
					sourceOperatorId: 3,
					sourceSubtaskIndex: 0,
				},
				{ kind: "watermark-status", status: SOURCE_SPLIT_FINISHED_STATUS },
				{ kind: "watermark", timestamp: 9 },
			]),
			from([
				{ kind: "watermark", timestamp: 7 },
				{ kind: "watermark-status", status: "idle" },
				finished("B", 1),
			]),
		]),
	);
	const markers = merged.filter(isSplitFinishedMarker);
	assert.deepEqual(
		markers.map(({ sourceSplitId, status }) => [sourceSplitId, status]).sort(),
		[
			["A", "active"],
			["B", "active"],
		],
	);
	assert.ok(markers.every((marker) => isSourceSplitFinished(marker)));
	assert.deepEqual(
		merged
			.filter((element) => element.kind === "watermark")
			.map(({ timestamp }) => timestamp),
		[5, 9, Number.POSITIVE_INFINITY],
	);
	assert.equal(
		merged.filter(
			(element) =>
				element.kind === "watermark-status" && !isSplitFinishedMarker(element),
		).length,
		0,
	);
});

test("split readers announce finished splits so event time advances during input", async () => {
	for (const parallelism of [1, 2]) {
		const output = [];
		const environment = new StreamExecutionEnvironment()
			.setAutoWatermarkInterval(0)
			.enableCheckpointing(60_000);
		environment
			.fromSource(
				finishingSplitSource(),
				perEventWatermarks().withTimestampAssigner((event) => event.ts),
			)
			.setParallelism(parallelism)
			.keyBy((event) => event.key)
			.process(() => ({
				processElement(event, context) {
					context.timerService().registerEventTimeTimer(event.ts);
					output.push(`record:${event.ts}`);
				},
				onTimer(timestamp) {
					output.push(`timer:${timestamp}`);
				},
			}))
			.forEach(() => {});
		await environment.execute(`finished-splits-${parallelism}`);
		assert.deepEqual(
			output.filter((entry) => entry.startsWith("timer:")),
			[1, 2, 3, 4, 5, 6].map((second) => `timer:${second * 1_000}`),
		);
		if (parallelism === 1) {
			// Split A finished at 1000; B alone drives event time afterwards.
			assert.ok(
				output.indexOf("timer:2000") < output.indexOf("record:6000"),
				output.join(","),
			);
		}
	}
});

test("split readers reject finished-split events without a split ID", async () => {
	const source = toParallelCheckpointableSource({
		boundedness: "bounded",
		async createEnumerator() {
			return { start() {}, snapshotState: () => null };
		},
		async createReader() {
			return {
				addSplits() {},
				restoreState() {},
				snapshotState: () => [],
				read: () => [{ kind: "split-finished", splitId: "" }],
			};
		},
	});
	const sourceContext = context({ operatorId: 4 });
	const [reader] = await source.createSubtaskSources(1, sourceContext, [
		undefined,
	]);
	await assert.rejects(
		collect(await reader.openWithCheckpoints(sourceContext)),
		/non-empty strings/u,
	);
	await reader.close(sourceContext);
});

function finishingSplitSource() {
	return {
		boundedness: "bounded",
		async createEnumerator() {
			return {
				async start(enumeratorContext) {
					for (let index = 0; index < enumeratorContext.parallelism; index++) {
						await enumeratorContext.signalNoMoreSplits(index);
					}
				},
				snapshotState: () => null,
			};
		},
		async createReader(readerContext) {
			const subtask = readerContext.subtaskIndex;
			const events = [
				{
					kind: "record",
					value: { key: "k", ts: 1_000 },
					splitId: `A${subtask}`,
				},
				{ kind: "split-finished", splitId: `A${subtask}` },
			];
			for (let ts = 2_000; ts <= 6_000; ts += 1_000) {
				events.push({
					kind: "record",
					value: { key: "k", ts },
					splitId: `B${subtask}`,
				});
			}
			return {
				addSplits() {},
				restoreState() {},
				snapshotState: () => [],
				async *read() {
					yield* events;
				},
			};
		},
	};
}

function isSplitFinishedMarker(element) {
	return (
		element.kind === "watermark-status" && element.sourceSplitFinished === true
	);
}
