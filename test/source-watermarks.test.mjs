import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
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
			{ kind: "watermark", timestamp: 15 },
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

test("only ongoing jobs resume split watermarks and maximum timestamps", async () => {
	async function restoredWatermarks(snapshot, sourceSplitId) {
		const output = await collect(
			generateSplitAwareWatermarks(
				from(
					[10, 120].map((timestamp) => ({
						value: timestamp,
						timestamp,
						sourceSplitId,
					})),
				),
				context({ restoredState: new Map([["operator:7", snapshot]]) }),
				WatermarkStrategy.forBoundedOutOfOrderness(0),
				7,
			),
		);
		return output
			.filter((element) => element.kind === "watermark")
			.map(({ timestamp }) => timestamp);
	}
	const split = { splitId: "a", currentWatermark: 99, maximumTimestamp: 100 };
	const saved = { currentWatermark: 99, splits: [split] };
	assert.deepEqual(await restoredWatermarks(saved, "a"), [119, Infinity]);
	const terminal = { ...saved, currentWatermark: Infinity };
	assert.deepEqual(await restoredWatermarks(terminal, "a"), [9, 119, Infinity]);
	assert.deepEqual(await restoredWatermarks(terminal, "b"), [9, 119, Infinity]);

	// Before split-aware generation, a snapshot held one maximum timestamp.
	const legacy = { currentWatermark: -Infinity, maximumTimestamp: 100 };
	assert.deepEqual(await restoredWatermarks(legacy), [99, 119, Infinity]);
	assert.deepEqual(
		await restoredWatermarks({ ...legacy, currentWatermark: Infinity }),
		[9, 119, Infinity],
	);
});

test("periodic watermarks advance when a ready source keeps winning the timer race", async () => {
	async function* fastRecords() {
		for (const timestamp of [10, 20, 30, 40, 50]) {
			const deadline = Date.now() + 3;
			while (Date.now() < deadline) {}
			yield { value: timestamp, timestamp };
		}
	}
	const output = await collect(
		generateSplitAwareWatermarks(
			fastRecords(),
			context({ autoWatermarkIntervalMs: 1 }),
			WatermarkStrategy.forBoundedOutOfOrderness(0),
			19,
		),
	);
	// The first timestamp restarts the 1 ms interval, so its own watermark, 9,
	// appears only when the clock ticks before the next record is read.
	assert.deepEqual(
		output
			.filter((element) => element.kind === "watermark")
			.map(({ timestamp }) => timestamp)
			.filter((timestamp) => timestamp !== 9),
		[19, 29, 39, 49, Number.POSITIVE_INFINITY],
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

test("all idle splits flush their highest watermark before becoming idle", async () => {
	const watermark = (sourceSplitId, timestamp) => ({
		kind: "watermark",
		sourceSplitId,
		timestamp,
	});
	const idle = (sourceSplitId) => ({
		kind: "watermark-status",
		status: "idle",
		sourceSplitId,
	});
	const output = await collect(
		generateSplitAwareWatermarks(
			from([
				watermark("slow", 5),
				watermark("fast", 10),
				idle("fast"),
				idle("slow"),
			]),
			context(),
			WatermarkStrategy.forBoundedOutOfOrderness(0),
			17,
		),
	);
	assert.deepEqual(output, [
		{ kind: "watermark", timestamp: 5 },
		{ kind: "watermark", timestamp: 10 },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "watermark-status", status: "active" },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);
});

test("custom generator changes are emitted in order, including stale reactivation", async () => {
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(_value, _timestamp, output) {
			output.emitWatermark(5);
			output.emitWatermark(10);
			output.markIdle();
			output.emitWatermark(9);
			output.emitWatermark(15);
		},
		onPeriodicEmit() {},
	}));
	const output = await collect(
		generateSplitAwareWatermarks(
			from([{ value: "event", timestamp: 1 }]),
			context({ autoWatermarkIntervalMs: 0 }),
			strategy,
			18,
		),
	);
	assert.deepEqual(output, [
		{ value: "event", timestamp: 1 },
		{ kind: "watermark", timestamp: 5 },
		{ kind: "watermark", timestamp: 10 },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "watermark-status", status: "active" },
		{ kind: "watermark", timestamp: 15 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);
});

test("window functions observe each watermark emitted by a custom callback", async () => {
	const environment = new StreamExecutionEnvironment();
	const fired = [];
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(_value, timestamp, output) {
			if (timestamp === 11) {
				output.emitWatermark(9);
				output.emitWatermark(19);
			}
		},
		onPeriodicEmit() {},
	}));
	environment
		.fromElements({ at: 1 }, { at: 11 })
		.assignTimestampsAndWatermarks((event) => event.at, strategy)
		.keyBy(() => "key")
		.windowTumbling(10)
		.process({
			process(_key, context, _values, output) {
				output.collect([context.window().end, context.currentWatermark()]);
			},
		})
		.forEach((value) => {
			fired.push(value);
		});
	await environment.execute("ordered-watermarks");
	assert.deepEqual(fired, [
		[10, 9],
		[20, 19],
	]);
});

test("split watermark transitions match a reference model across callback sequences", async () => {
	for (let seed = 1; seed <= 12; seed += 1) {
		let randomState = seed;
		const random = (limit) => {
			randomState = (Math.imul(randomState, 1_664_525) + 1_013_904_223) >>> 0;
			return (randomState >>> 8) % limit;
		};
		const splitIds = ["a", "b", "c", "d"];
		const splits = splitIds.map(() => ({ active: true, watermark: -Infinity }));
		const expected = [];
		let active = true;
		let watermark = -Infinity;
		const publish = () => {
			const nextActive = splits.some((split) => split.active);
			if (nextActive && !active) {
				active = true;
				expected.push({ kind: "watermark-status", status: "active" });
			}
			const candidates = splits
				.filter((split) => !nextActive || split.active)
				.map((split) => split.watermark);
			const next = nextActive
				? Math.min(...candidates)
				: Math.max(...candidates);
			if (next > watermark) {
				watermark = next;
				expected.push({ kind: "watermark", timestamp: next });
			}
			if (!nextActive && active) {
				active = false;
				expected.push({ kind: "watermark-status", status: "idle" });
			}
		};
		const input = splitIds.map((sourceSplitId) => ({
			kind: "watermark-status",
			status: "active",
			sourceSplitId,
		}));
		for (let index = 0; index < 50; index += 1) {
			const splitIndex = random(splits.length);
			const split = splits[splitIndex];
			split.active = true;
			publish();
			const operations = [];
			for (let count = random(5) + 1; count > 0; count -= 1) {
				const operation = random(3);
				if (operation === 0) {
					const timestamp = random(80) - 20;
					operations.push(timestamp);
					split.active = true;
					split.watermark = Math.max(split.watermark, timestamp);
				} else {
					operations.push(operation === 1 ? "idle" : "active");
					split.active = operation === 2;
				}
				publish();
			}
			input.push({
				value: operations,
				timestamp: index,
				sourceSplitId: splitIds[splitIndex],
			});
		}
		if (!active) expected.push({ kind: "watermark-status", status: "active" });
		expected.push({ kind: "watermark", timestamp: Infinity });
		const strategy = WatermarkStrategy.forGenerator(() => ({
			onEvent(operations, _timestamp, output) {
				for (const operation of operations) {
					if (operation === "idle") output.markIdle();
					else if (operation === "active") output.markActive();
					else output.emitWatermark(operation);
				}
			},
			onPeriodicEmit() {},
		}));
		const output = await collect(
			generateSplitAwareWatermarks(
				from(input),
				context({ autoWatermarkIntervalMs: 0 }),
				strategy,
				19,
			),
		);
		assert.deepEqual(
			output.filter((element) => "kind" in element),
			expected,
			`seed ${seed}`,
		);
	}
});

test("alignment receives idle after all callback watermarks before waiting", async () => {
	const reports = [];
	let status = "active";
	const alignment = {
		reportWatermark(_id, timestamp) {
			reports.push(timestamp);
		},
		reportStatus(_id, next) {
			status = next;
			reports.push(next);
		},
		async waitUntilAllowed() {
			assert.equal(status, "idle");
		},
		async getAlignmentState() {
			return { alignedWatermark: 0, maxAllowedDriftMs: 0 };
		},
		finish() {},
	};
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(_value, _timestamp, output) {
			output.emitWatermark(5);
			output.emitWatermark(10);
			output.markIdle();
		},
		onPeriodicEmit() {},
	})).withWatermarkAlignment("group", 0);
	await collect(
		generateSplitAwareWatermarks(
			from([{ value: "event", timestamp: 1 }]),
			context({ autoWatermarkIntervalMs: 0, watermarkAlignment: alignment }),
			strategy,
			20,
		),
	);
	assert.deepEqual(reports, [5, 10, "idle", "active"]);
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
