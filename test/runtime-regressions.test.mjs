import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FileSpillStateBackend,
	MapStateDescriptor,
	StreamExecutionEnvironment,
	TumblingEventTimeWindows,
	ValueStateDescriptor,
	WatermarkStrategy,
	collectSink,
} from "../dist/index.js";

/** Emits a watermark for each record that carries one. */
const watermarksFromRecords = () =>
	WatermarkStrategy.forGenerator(() => ({
		onEvent(record, _timestamp, output) {
			if (record.watermark !== undefined) {
				output.emitWatermark(record.watermark);
			}
		},
		onPeriodicEmit() {},
	}));

async function values(env, sink) {
	return sink.valueFrom(await env.execute()).map(({ value }) => value);
}

test("each window is cleaned up before a later window of the key fires", async () => {
	const seen = new ValueStateDescriptor("firings");
	for (const watermarkPerRecord of [true, false]) {
		const env = new StreamExecutionEnvironment();
		const sink = env
			.fromCollection([1, 11, 21])
			.assignTimestampsAndWatermarks(
				(value) => value,
				WatermarkStrategy.forGenerator(() => ({
					onEvent(value, _timestamp, output) {
						if (watermarkPerRecord) output.emitWatermark(value - 1);
					},
					onPeriodicEmit() {},
				})),
			)
			.keyBy(() => "key")
			.windowTumbling(10)
			.process({
				process(_key, context, _values, out) {
					const state = context.globalState().getState(seen);
					state.update((state.value() ?? 0) + 1);
					out.collect(state.value());
				},
				clear(context) {
					context.globalState().getState(seen).clear();
				},
			})
			.sinkTo(collectSink());
		assert.deepEqual(await values(env, sink), [1, 1, 1]);
	}
});

test("windows accept the largest allowed lateness", async () => {
	const env = new StreamExecutionEnvironment();
	const sink = env
		.fromElements(5)
		.assignTimestampsAndWatermarks(
			(value) => value,
			WatermarkStrategy.forMonotonousTimestamps(),
		)
		.keyBy(() => 1)
		.windowTumbling(10)
		.allowedLateness(Number.MAX_SAFE_INTEGER)
		.reduce((left, right) => left + right)
		.sinkTo(collectSink());
	assert.deepEqual(await values(env, sink), [5]);
});

test("MapState with a TTL iterates like MapState without one", async () => {
	const changes = {
		update(map) {
			for (const [key] of map.entries()) if (key === "a") map.put("b", 2);
		},
		remove(map) {
			for (const [key] of map.entries()) if (key === "a") map.remove("b");
		},
		clear(map) {
			for (const _key of map.keys()) map.clear();
		},
	};
	const expected = {
		update: [
			["a", 1],
			["b", 2],
		],
		remove: [["a", 1]],
		clear: [],
	};
	const directory = await mkdtemp(join(tmpdir(), "flink-ttl-map-"));
	try {
		for (const spill of [false, true]) {
			for (const ttl of [
				undefined,
				{ ttlMs: 60_000 },
				{ ttlMs: 60_000, updateOnRead: true },
			]) {
				for (const [name, change] of Object.entries(changes)) {
					const env = new StreamExecutionEnvironment();
					if (spill) {
						env.setStateBackend(new FileSpillStateBackend({ directory }));
					}
					const sink = env
						.fromElements(1)
						.keyBy(() => "key")
						.process(() => {
							let map;
							return {
								open(context) {
									const descriptor = new MapStateDescriptor("map");
									if (ttl) descriptor.enableTimeToLive(ttl);
									map = context.getMapState(descriptor);
								},
								processElement(_value, _context, out) {
									map.put("a", 1);
									map.put("b", 1);
									change(map);
									out.collect([...map.entries()]);
								},
							};
						})
						.sinkTo(collectSink());
					assert.deepEqual(
						await values(env, sink),
						[expected[name]],
						`${name}, spill: ${spill}, ttl: ${JSON.stringify(ttl)}`,
					);
				}
			}
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("checkpointing does not fire end-of-input timers a second time", async () => {
	const functions = (firings) => ({
		onTimer(timestamp, context) {
			firings.push(timestamp);
			// A timer set for the time that fires waits for the next watermark.
			if (firings.length < 5) {
				context.timerService().registerEventTimeTimer(timestamp);
			}
		},
	});
	const register = (_value, context) => {
		context.timerService().registerEventTimeTimer(10);
	};
	const input = (env, value) =>
		env
			.fromElements(value)
			.assignTimestampsAndWatermarks(() => 5, watermarksFromRecords());
	const jobs = {
		keyed: (env, firings) =>
			input(env, "key")
				.keyBy((key) => key)
				.process({ processElement: register, ...functions(firings) }),
		connected: (env, firings) =>
			input(env, "key")
				.connect(input(env, "key"))
				.keyBy(
					(key) => key,
					(key) => key,
				)
				.process({
					processElement1: register,
					processElement2: register,
					...functions(firings),
				}),
		broadcast: (env, firings) =>
			input(env, "key")
				.keyBy((key) => key)
				.connect(input(env, "rule").broadcast(new MapStateDescriptor("rules")))
				.process({
					processElement: register,
					processBroadcastElement() {},
					...functions(firings),
				}),
	};
	for (const [name, build] of Object.entries(jobs)) {
		for (const checkpointing of [false, true]) {
			const firings = [];
			const env = new StreamExecutionEnvironment();
			if (checkpointing) env.enableCheckpointing(1_000);
			build(env, firings).forEach(() => {});
			await env.execute();
			assert.deepEqual(
				firings,
				[10],
				`${name}, checkpointing: ${checkpointing}`,
			);
		}
	}
});

test("window joins count the late records they drop", async () => {
	const env = new StreamExecutionEnvironment();
	const records = [
		{ key: 1, timestamp: 50, watermark: 50 },
		{ key: 1, timestamp: 3 },
	];
	const input = () =>
		env
			.fromCollection(records)
			.assignTimestampsAndWatermarks(
				(record) => record.timestamp,
				watermarksFromRecords(),
			);
	// Both inputs must reach the watermark before a record is late.
	input()
		.join(input())
		.where((record) => record.key)
		.equalTo((record) => record.key)
		.window(TumblingEventTimeWindows.of(10))
		.apply({ join: (left) => left }, "late-join")
		.forEach(() => {});
	const { metrics } = await env.execute();
	const dropped = metrics
		.filter(({ scope }) => decodeURIComponent(scope).includes("late-join"))
		.map((group) => group.metrics.numLateRecordsDropped?.value ?? 0)
		.reduce((total, count) => total + count, 0);
	assert.ok(dropped >= 1, `${dropped} late records were counted`);
});

test("the final checkpoint does not wait for a scheduled async retry", {
	timeout: 20_000,
}, async () => {
	for (const checkpointing of [false, true]) {
		let attempts = 0;
		const env = new StreamExecutionEnvironment();
		if (checkpointing) env.enableCheckpointing(1_000);
		const sink = env
			.fromElements("value")
			.asyncWait(
				() => ({
					asyncInvoke(value, future) {
						attempts += 1;
						future.complete(attempts === 1 ? [] : [value]);
					},
				}),
				{
					capacity: 1,
					timeoutMs: 60_000,
					retryStrategy: {
						canRetry: () => true,
						getBackoffTimeMillis: () => 30_000,
						getRetryPredicate: () => ({
							resultPredicate: (result) => result.length === 0,
						}),
					},
				},
			)
			.sinkTo(collectSink());
		assert.deepEqual(await values(env, sink), ["value"]);
		assert.equal(attempts, 2);
	}
});
