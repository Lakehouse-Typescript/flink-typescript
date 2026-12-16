import assert from "node:assert/strict";
import test from "node:test";
import {
	generateSplitAwareWatermarks,
	rescaleWatermarkGeneratorState,
} from "../dist/stream/source-watermarks.js";
import { WatermarkStrategy } from "../dist/stream/watermarks.js";

function context(overrides = {}) {
	return {
		executionId: "source-watermarks-test",
		jobName: "source-watermarks-test",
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

test("split-aware watermarks combine split progress and checkpoint split state", async () => {
	const sideOutput = {
		kind: "side-output",
		tagId: "late",
		value: "kept",
		timestamp: 1,
	};
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const terminal = {
		kind: "checkpoint",
		checkpointId: 2n,
		isTerminal: true,
		states: new Map(),
	};
	const input = from([
		{
			value: "a",
			timestamp: 10,
			sourceSplitId: "split-a",
			sourceOperatorId: 4,
			sourceSubtaskIndex: 1,
		},
		{
			value: "b",
			timestamp: 11,
			sourceSplitId: "split-b",
			sourceOperatorId: 4,
			sourceSubtaskIndex: 1,
		},
		{
			kind: "watermark",
			timestamp: 12,
			sourceSplitId: "split-a",
			sourceOperatorId: 4,
			sourceSubtaskIndex: 1,
		},
		{
			kind: "watermark",
			timestamp: 15,
			sourceSplitId: "split-b",
			sourceOperatorId: 4,
			sourceSubtaskIndex: 1,
		},
		{
			kind: "watermark-status",
			status: "idle",
			sourceSplitId: "split-b",
			sourceOperatorId: 4,
			sourceSubtaskIndex: 1,
		},
		{
			kind: "watermark-status",
			status: "idle",
			sourceSplitId: "split-a",
			sourceOperatorId: 4,
			sourceSubtaskIndex: 1,
		},
		sideOutput,
		barrier,
		terminal,
	]);
	const output = await collect(
		generateSplitAwareWatermarks(
			input,
			context(),
			WatermarkStrategy.forBoundedOutOfOrderness(0),
			7,
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[
			{ value: "a", timestamp: 10 },
			{ value: "b", timestamp: 11 },
		],
	);
	assert.deepEqual(
		output.filter((element) => element.kind === "watermark"),
		[
			{ kind: "watermark", timestamp: 9 },
			{ kind: "watermark", timestamp: 10 },
			{ kind: "watermark", timestamp: 12 },
			{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
		],
	);
	assert.deepEqual(
		output.filter((element) => element.kind === "watermark-status"),
		[
			{ kind: "watermark-status", status: "idle" },
			{ kind: "watermark-status", status: "active" },
		],
	);
	assert.ok(output.includes(sideOutput));
	const checkpoints = output.filter((element) => element.kind === "checkpoint");
	assert.equal(checkpoints.length, 2);
	const regularSnapshot = checkpoints[0].states.get("operator:7");
	assert.equal(regularSnapshot.splits.length, 3);
	assert.deepEqual(
		checkpoints[1].states
			.get("operator:7")
			.splits.map(({ splitId }) => splitId),
		["split-a", "split-b", undefined],
	);
});

test("a watermark received while a split is idle is applied when it resumes", async () => {
	const split = { sourceSplitId: "parked" };
	const output = await collect(
		generateSplitAwareWatermarks(
			from([
				{ kind: "watermark-status", status: "idle", ...split },
				{ kind: "watermark", timestamp: 12, ...split },
			]),
			context(),
			WatermarkStrategy.forBoundedOutOfOrderness(0),
			14,
		),
	);
	assert.ok(
		output.some(
			(element) =>
				element.kind === "watermark-status" && element.status === "active",
		),
	);
	assert.ok(
		output.some(
			(element) => element.kind === "watermark" && element.timestamp === 12,
		),
	);
});

test("split watermarks recompute after the slowest split becomes idle", async () => {
	const watermark = (sourceSplitId, timestamp) => ({
		kind: "watermark",
		timestamp,
		sourceSplitId,
	});
	const output = await collect(
		generateSplitAwareWatermarks(
			from([
				watermark("slow", 5),
				watermark("first", 10),
				watermark("second", 10),
				{
					kind: "watermark-status",
					status: "idle",
					sourceSplitId: "slow",
				},
			]),
			context(),
			WatermarkStrategy.forBoundedOutOfOrderness(0),
			15,
		),
	);
	assert.deepEqual(
		output
			.filter((element) => element.kind === "watermark")
			.map((element) => element.timestamp),
		[5, 10, Number.POSITIVE_INFINITY],
	);
});

test("active splits at the same watermark keep their shared minimum count", async () => {
	const splitStatus = (sourceSplitId) => ({
		kind: "watermark-status",
		status: "active",
		sourceSplitId,
	});
	const splitWatermark = (sourceSplitId, timestamp) => ({
		kind: "watermark",
		timestamp,
		sourceSplitId,
	});
	const output = await collect(
		generateSplitAwareWatermarks(
			from([
				splitStatus("first"),
				splitStatus("second"),
				splitWatermark("first", 5),
				splitWatermark("second", 5),
				{
					kind: "watermark-status",
					status: "idle",
					sourceSplitId: "first",
				},
				splitWatermark("second", 8),
			]),
			context(),
			WatermarkStrategy.forBoundedOutOfOrderness(0),
			16,
		),
	);
	assert.deepEqual(
		output
			.filter((element) => element.kind === "watermark")
			.map((element) => element.timestamp),
		[5, 8, Number.POSITIVE_INFINITY],
	);
});

test("custom generators emit event and periodic progress and restore split generators", async () => {
	let periodicCalls = 0;
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(_value, timestamp, output) {
			output.emitWatermark(timestamp);
			output.markIdle();
		},
		onPeriodicEmit(output) {
			periodicCalls += 1;
			output.markActive();
			output.emitWatermark(99);
		},
	}));
	const input = (async function* () {
		yield {
			value: "first",
			timestamp: 1,
			sourceSplitId: "routed",
			sourceOperatorId: 3,
			sourceSubtaskIndex: 0,
		};
		await new Promise((resolve) => setTimeout(resolve, 15));
	})();
	const output = await collect(
		generateSplitAwareWatermarks(
			input,
			context({ autoWatermarkIntervalMs: 4 }),
			strategy,
			8,
		),
	);
	assert.ok(periodicCalls > 0);
	assert.ok(
		output.some(
			(element) =>
				element.kind === "watermark-status" && element.status === "idle",
		),
	);
	assert.ok(
		output.some(
			(element) =>
				element.kind === "watermark-status" && element.status === "active",
		),
	);
	assert.ok(
		output.some(
			(element) => element.kind === "watermark" && element.timestamp === 99,
		),
	);
	assert.deepEqual(output[0], { value: "first", timestamp: 1 });
});

test("bounded watermark strategies emit periodic progress while input stays open", async () => {
	const delayedInput = (async function* () {
		yield { value: "bounded", timestamp: 20 };
		await new Promise((resolve) => setTimeout(resolve, 12));
	})();
	const output = await collect(
		generateSplitAwareWatermarks(
			delayedInput,
			context({ autoWatermarkIntervalMs: 2 }),
			WatermarkStrategy.forBoundedOutOfOrderness(0),
			12,
		),
	);
	assert.ok(
		output.some(
			(element) => element.kind === "watermark" && element.timestamp === 19,
		),
	);
});

test("idle input keeps receiving periodic callbacks until the next read completes", async () => {
	let release;
	let ticks = 0;
	const gate = new Promise((resolve) => {
		release = resolve;
	});
	const timeout = setTimeout(release, 2_000);
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent() {},
		onPeriodicEmit() {
			if (++ticks === 20) release();
		},
	}));
	const input = (async function* () {
		yield { value: "first", timestamp: 1 };
		await gate;
		yield { value: "last", timestamp: 2 };
	})();
	const output = await collect(
		generateSplitAwareWatermarks(
			input,
			context({ autoWatermarkIntervalMs: 2 }),
			strategy,
			13,
		),
	).finally(() => clearTimeout(timeout));
	assert.ok(ticks >= 20);
	assert.deepEqual(
		output.filter((element) => "value" in element),
		[
			{ value: "first", timestamp: 1 },
			{ value: "last", timestamp: 2 },
		],
	);
});

test("watermark alignment routes split pause and resume controls", async () => {
	let alignedWatermark = 0;
	const calls = [];
	const alignment = {
		reportWatermark(participantId, watermark) {
			calls.push(["watermark", participantId, watermark]);
		},
		reportStatus(participantId, status) {
			calls.push(["status", participantId, status]);
		},
		finish(participantId) {
			calls.push(["finish", participantId]);
		},
		waitUntilAllowed(participantId) {
			calls.push(["wait", participantId]);
		},
		getAlignmentState(participantId) {
			calls.push(["state", participantId]);
			return { alignedWatermark, maxAllowedDriftMs: 5 };
		},
	};
	const readerControl = {
		registerReader() {
			return () => {};
		},
		pauseOrResumeSplits(...args) {
			calls.push(["split-control", ...args.slice(0, 4)]);
		},
	};
	const strategy = WatermarkStrategy.forBoundedOutOfOrderness(
		0,
	).withWatermarkAlignment("aligned", 5, 2);
	const input = (async function* () {
		yield { value: "partial", timestamp: 15, sourceSplitId: "partial" };
		yield {
			kind: "watermark-status",
			status: "idle",
			sourceSplitId: "partial",
		};
		yield {
			value: "fast",
			timestamp: 20,
			sourceSplitId: "fast",
			sourceOperatorId: 9,
			sourceSubtaskIndex: 0,
		};
		alignedWatermark = 19;
		yield {
			kind: "watermark-status",
			status: "idle",
			sourceSplitId: "fast",
			sourceOperatorId: 9,
			sourceSubtaskIndex: 0,
		};
	})();
	await collect(
		generateSplitAwareWatermarks(
			input,
			context({
				subtaskIndex: 1,
				watermarkAlignment: alignment,
				sourceReaderControl: readerControl,
			}),
			strategy,
			6,
		),
	);
	assert.deepEqual(
		calls.filter(([kind]) => kind === "split-control"),
		[
			["split-control", 9, 0, ["fast"], []],
			["split-control", 9, 0, [], ["fast"]],
		],
	);
	assert.ok(
		calls.some(
			([kind, participantId]) => kind === "finish" && participantId === "6:1",
		),
	);

	const noSplitCalls = [];
	const noSplitAlignment = {
		...alignment,
		reportWatermark(id, watermark) {
			noSplitCalls.push(["watermark", id, watermark]);
		},
		waitUntilAllowed(id) {
			noSplitCalls.push(["wait", id]);
		},
	};
	await collect(
		generateSplitAwareWatermarks(
			from([{ value: "plain", timestamp: 4 }]),
			context({ watermarkAlignment: noSplitAlignment }),
			strategy,
			6,
		),
	);
	assert.ok(noSplitCalls.some(([kind]) => kind === "wait"));
	await assert.rejects(
		collect(generateSplitAwareWatermarks(from([]), context(), strategy, 6)),
		/coordinator is unavailable/u,
	);
});

test("watermark generators validate callback lifetime, restored alignment, and idleness", async () => {
	let savedOutput;
	const callbackOutput = WatermarkStrategy.forGenerator(() => ({
		onEvent(_value, timestamp, output) {
			savedOutput = output;
			output.emitWatermark(timestamp);
		},
		onPeriodicEmit() {},
	}));
	await collect(
		generateSplitAwareWatermarks(
			from([{ value: "row", timestamp: 7 }]),
			context(),
			callbackOutput,
			5,
		),
	);
	assert.throws(
		() => savedOutput.markActive(),
		/only available during generator callbacks/u,
	);
	assert.throws(
		() => savedOutput.emitWatermark(8),
		/only available during generator callbacks/u,
	);

	const callbackFailure = new Error("watermark callback failed");
	const failing = WatermarkStrategy.forGenerator(() => ({
		onEvent() {
			throw callbackFailure;
		},
		onPeriodicEmit() {},
	}));
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([{ value: "row", timestamp: 1 }]),
				context(),
				failing,
				6,
			),
		),
		(error) => error === callbackFailure,
	);

	const reports = [];
	const alignment = {
		reportWatermark(participant, timestamp) {
			reports.push([participant, timestamp]);
		},
		reportStatus() {},
		finish() {},
		waitUntilAllowed() {},
		getAlignmentState() {
			return { alignedWatermark: 10, maxAllowedDriftMs: 5 };
		},
	};
	await collect(
		generateSplitAwareWatermarks(
			from([]),
			context({
				watermarkAlignment: alignment,
				restoredState: new Map([
					["operator:7", { currentWatermark: 7, splits: [] }],
				]),
			}),
			WatermarkStrategy.forBoundedOutOfOrderness(0).withWatermarkAlignment(
				"restored-alignment",
				5,
			),
			7,
		),
	);
	assert.ok(
		reports.some(
			([participant, timestamp]) => participant === "7:0" && timestamp === 7,
		),
	);

	const idleStrategy =
		WatermarkStrategy.forBoundedOutOfOrderness(0).withIdleness(5);
	const delayedSplit = (async function* () {
		yield {
			value: "row",
			timestamp: 1,
			sourceSplitId: "idle",
			sourceOperatorId: 3,
			sourceSubtaskIndex: 0,
		};
		await new Promise((resolve) => setTimeout(resolve, 20));
	})();
	const idleOutput = await collect(
		generateSplitAwareWatermarks(
			delayedSplit,
			context({ autoWatermarkIntervalMs: 0 }),
			idleStrategy,
			8,
		),
	);
	assert.ok(
		idleOutput.some(
			(element) =>
				element.kind === "watermark-status" && element.status === "idle",
		),
	);
});

test("custom generator watermarks reactivate an idle split when it advances", async () => {
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(_value, timestamp, output) {
			output.emitWatermark(timestamp);
			if (timestamp === 1) output.markIdle();
		},
		onPeriodicEmit() {},
	}));
	const split = {
		sourceSplitId: "split-a",
		sourceOperatorId: 3,
		sourceSubtaskIndex: 0,
	};
	const output = await collect(
		generateSplitAwareWatermarks(
			from([
				{ value: "idle", timestamp: 1, ...split },
				{ value: "active", timestamp: 2, ...split },
			]),
			context({ autoWatermarkIntervalMs: 0 }),
			strategy,
			12,
		),
	);

	assert.ok(
		output.some(
			(element) =>
				element.kind === "watermark-status" && element.status === "idle",
		),
	);
	assert.ok(
		output.some(
			(element) =>
				element.kind === "watermark-status" && element.status === "active",
		),
	);
	assert.ok(
		output.some(
			(element) => element.kind === "watermark" && element.timestamp === 2,
		),
	);
});

test("periodic generator watermarks reactivate idle splits", async () => {
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(_value, _timestamp, output) {
			output.markIdle();
		},
		onPeriodicEmit(output) {
			output.emitWatermark(9);
		},
	}));
	const delayedInput = (async function* () {
		yield {
			value: "idle",
			timestamp: 1,
			sourceSplitId: "idle",
			sourceOperatorId: 2,
			sourceSubtaskIndex: 0,
		};
		await new Promise((resolve) => setTimeout(resolve, 15));
	})();
	const output = await collect(
		generateSplitAwareWatermarks(
			delayedInput,
			context({ autoWatermarkIntervalMs: 2 }),
			strategy,
			9,
		),
	);

	assert.ok(
		output.some(
			(element) =>
				element.kind === "watermark-status" && element.status === "active",
		),
	);
	assert.ok(
		output.some(
			(element) => element.kind === "watermark" && element.timestamp === 9,
		),
	);
});

test("watermark snapshots and timestamps reject invalid values and rescale valid state", async () => {
	const strategy = WatermarkStrategy.forBoundedOutOfOrderness(0);
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([{ value: "bad", timestamp: 1.5 }]),
				context(),
				strategy,
				1,
			),
		),
		/safe integer milliseconds/u,
	);
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([{ value: "missing", timestamp: undefined }]),
				context(),
				strategy,
				1,
			),
		),
		/requires assigned event timestamps/u,
	);
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([{ value: "bad", timestamp: 1, sourceSplitId: "" }]),
				context(),
				strategy,
				1,
			),
		),
		/non-empty strings/u,
	);
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([
					{
						value: "bad",
						timestamp: 1,
						sourceSplitId: "x",
						sourceOperatorId: 1,
					},
				]),
				context(),
				strategy,
				1,
			),
		),
		/metadata is invalid/u,
	);
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([{ kind: "watermark", timestamp: 1.5 }]),
				context(),
				strategy,
				1,
			),
		),
		/Watermarks must be safe integer/u,
	);
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([]),
				context({
					restoredState: new Map([
						["operator:1", { currentWatermark: 0, splits: "bad" }],
					]),
				}),
				strategy,
				1,
			),
		),
		/split state/u,
	);
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([]),
				context({ restoredState: new Map([["operator:1", null]]) }),
				strategy,
				1,
			),
		),
		/Invalid restored watermark generator state/u,
	);
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([]),
				context({
					restoredState: new Map([
						["operator:1", { currentWatermark: null, splits: [] }],
					]),
				}),
				strategy,
				1,
			),
		),
		/Invalid restored watermark generator state/u,
	);
	await assert.rejects(
		collect(
			generateSplitAwareWatermarks(
				from([]),
				context({
					restoredState: new Map([
						[
							"operator:1",
							{
								currentWatermark: 0,
								splits: [
									{ splitId: "same", currentWatermark: 0 },
									{ splitId: "same", currentWatermark: 1 },
								],
							},
						],
					]),
				}),
				strategy,
				1,
			),
		),
		/duplicate source splits/u,
	);

	const rescaled = rescaleWatermarkGeneratorState(
		new Map([
			[
				0,
				{
					currentWatermark: 7,
					splits: [{ splitId: "a", currentWatermark: 10 }],
				},
			],
			[
				1,
				{
					currentWatermark: 5,
					splits: [{ splitId: "b", currentWatermark: 8 }],
				},
			],
		]),
		2,
		3,
	);
	assert.deepEqual([...rescaled.keys()], [0, 1, 2]);
	assert.ok(
		[...rescaled.values()].every((snapshot) => snapshot.currentWatermark === 5),
	);
	assert.deepEqual(
		[
			...rescaleWatermarkGeneratorState(
				new Map([[undefined, undefined]]),
				1,
				1,
			).keys(),
		],
		[undefined],
	);
	assert.throws(
		() => rescaleWatermarkGeneratorState(new Map(), 0, 1),
		/parallelism/u,
	);
	assert.throws(
		() => rescaleWatermarkGeneratorState(new Map(), 1, 1),
		/every subtask/u,
	);
	assert.throws(
		() => rescaleWatermarkGeneratorState(new Map([[1, undefined]]), 1, 1),
		/invalid subtask index/u,
	);
});
