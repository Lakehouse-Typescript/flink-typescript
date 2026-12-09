import assert from "node:assert/strict";
import test from "node:test";
import { WatermarkStrategy } from "../dist/stream/watermarks.js";

test("watermark strategies preserve assigners, idleness, and alignment options", () => {
	const assigner = (value, previous) =>
		previous === undefined
			? value.timestamp
			: Math.max(value.timestamp, previous);
	const strategy = WatermarkStrategy.forBoundedOutOfOrderness(7)
		.withTimestampAssigner(assigner)
		.withIdleness(100)
		.withWatermarkAlignment("  shared  ", 20, 25);

	assert.equal(strategy.maxOutOfOrdernessMs, 7);
	assert.equal(strategy.idleTimeoutMs, 100);
	assert.equal(strategy.kind, "bounded");
	assert.equal(strategy.timestampAssigner({ timestamp: 4 }), 4);
	assert.equal(strategy.timestampAssigner({ timestamp: 5 }, 8), 8);
	assert.deepEqual(strategy.watermarkAlignment, {
		group: "shared",
		maxAllowedDriftMs: 20,
		updateIntervalMs: 25,
	});
	assert.equal(strategy.createWatermarkGenerator(), undefined);
	assert.equal(
		WatermarkStrategy.forMonotonousTimestamps().maxOutOfOrdernessMs,
		0,
	);
	assert.equal(WatermarkStrategy.noWatermarks().kind, "none");
});

test("custom watermark generators are validated when instantiated", () => {
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent() {},
		onPeriodicEmit() {},
	}));
	assert.equal(strategy.kind, "custom");
	assert.deepEqual(Object.keys(strategy.createWatermarkGenerator()).sort(), [
		"onEvent",
		"onPeriodicEmit",
	]);
	assert.throws(
		() => WatermarkStrategy.forGenerator(null),
		/factory must be a function/u,
	);
	assert.throws(
		() => WatermarkStrategy.forGenerator(() => ({})).createWatermarkGenerator(),
		/invalid generator/u,
	);
	assert.throws(
		() =>
			WatermarkStrategy.forGenerator(() => ({
				onEvent() {},
			})).createWatermarkGenerator(),
		/invalid generator/u,
	);
});

test("watermark strategies reject invalid alignment, idleness, and timestamp assigners", () => {
	const bounded = WatermarkStrategy.forBoundedOutOfOrderness(0);
	for (const value of [-1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
		assert.throws(
			() => WatermarkStrategy.forBoundedOutOfOrderness(value),
			/out-of-orderness/u,
		);
	}
	for (const group of ["", "   ", undefined]) {
		assert.throws(
			() => bounded.withWatermarkAlignment(group, 1),
			/group must not be empty/u,
		);
	}
	for (const drift of [-1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
		assert.throws(
			() => bounded.withWatermarkAlignment("group", drift),
			/Maximum watermark drift/u,
		);
	}
	for (const interval of [0, -1, 1.5, Number.NaN, 2_147_483_648]) {
		assert.throws(
			() => bounded.withWatermarkAlignment("group", 0, interval),
			/update interval/u,
		);
	}
	for (const timeout of [0, -1, 1.5, Number.NaN, 2_147_483_648]) {
		assert.throws(() => bounded.withIdleness(timeout), /idle timeout/u);
	}
	assert.throws(
		() => bounded.withTimestampAssigner(null),
		/Timestamp assigner/u,
	);
	assert.throws(
		() => WatermarkStrategy.noWatermarks().withWatermarkAlignment("group", 1),
		/requires a watermark strategy/u,
	);
});

test("withWatermarks applies the strategy's timestamp assigner", async () => {
	const { collectSink, StreamExecutionEnvironment } = await import(
		"../dist/index.js"
	);
	const environment = new StreamExecutionEnvironment();
	const events = [
		{ key: "a", at: 1 },
		{ key: "a", at: 4 },
		{ key: "a", at: 12 },
	];
	const sink = environment
		.fromElements(...events)
		.withWatermarks(
			WatermarkStrategy.forMonotonousTimestamps().withTimestampAssigner(
				(event) => event.at,
			),
		)
		.keyBy((event) => event.key)
		.windowTumbling(10)
		.reduce((left, right) => ({ key: left.key, at: left.at + right.at }))
		.sinkTo(collectSink());
	const result = await environment.execute("strategy-assigner");
	assert.deepEqual(
		sink.valueFrom(result).map((record) => [record.value.at, record.timestamp]),
		[
			[5, 9],
			[12, 19],
		],
	);
	assert.deepEqual(
		environment
			.executionPlan()
			.nodes.map((node) => node.name)
			.filter((name) => name.startsWith("Watermark")),
		["Watermark Generator Timestamp Assigner", "Watermark Generator"],
	);
});

test("withIdleness marks a silent input idle after its timeout, not later", async () => {
	const { StreamExecutionEnvironment } = await import("../dist/index.js");
	// Long enough that scheduling delays of tens or hundreds of milliseconds
	// cannot blur going idle after one timeout with going idle after three.
	const idleTimeoutMs = 1_000;
	let release;
	const released = new Promise((resolve) => {
		release = resolve;
	});
	async function* active() {
		yield { key: "k", at: 1_000 };
		await released;
	}
	// biome-ignore lint/correctness/useYield: the input stays open without records.
	async function* silent() {
		await released;
	}
	let timerFired;
	const fired = new Promise((resolve) => {
		timerFired = resolve;
	});
	const environment = new StreamExecutionEnvironment();
	const strategy = WatermarkStrategy.forMonotonousTimestamps();
	const quiet = environment
		.fromAsyncIterable(silent)
		.assignTimestampsAndWatermarks(
			(event) => event.at,
			strategy.withIdleness(idleTimeoutMs),
		);
	environment
		.fromAsyncIterable(active)
		.assignTimestampsAndWatermarks((event) => event.at, strategy)
		.union(quiet)
		.keyBy((event) => event.key)
		.process({
			processElement(_event, context) {
				context.timerService().registerEventTimeTimer(500);
			},
			onTimer() {
				timerFired(Date.now());
			},
		})
		.forEach(() => {});

	// The silent input holds the combined watermark back until it is idle.
	const startedAt = Date.now();
	const job = environment.submit("idle-input");
	let deadline;
	try {
		const firedAt = await Promise.race([
			fired,
			new Promise((resolve) => {
				deadline = setTimeout(resolve, 2 * idleTimeoutMs);
			}),
		]);
		assert.ok(
			firedAt !== undefined,
			"the silent input should go idle within twice its timeout",
		);
		assert.ok(
			firedAt - startedAt >= idleTimeoutMs,
			`the silent input went idle after ${firedAt - startedAt} ms`,
		);
	} finally {
		clearTimeout(deadline);
		job.cancel(new Error("idle input checked"));
		release();
		await assert.rejects(job.completion, /idle input checked/u);
	}
});
