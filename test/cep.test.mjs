import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { serialize } from "node:v8";
import {
	FileSpillStateBackend,
	Pattern,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";
import { createPatternProcessFunction } from "../dist/stream/cep.js";
import {
	KeyedStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";

async function runPattern(
	events,
	pattern,
	keySelector = (event) => event.account,
) {
	const matches = [];
	const env = new StreamExecutionEnvironment();
	env
		.fromElements(...events)
		.assignTimestampsAndWatermarks(
			(event) => event.timestamp,
			WatermarkStrategy.forMonotonousTimestamps(),
		)
		.keyBy(keySelector)
		.match(pattern)
		.select((match) => match)
		.forEach((match) => {
			matches.push(match);
		});
	await env.execute("cep-test");
	return matches;
}

test("CEP next uses strict contiguity and followedBy selects the first match", async () => {
	const events = [
		{ account: "a", id: "start-1", kind: "start", timestamp: 10 },
		{ account: "a", id: "noise", kind: "noise", timestamp: 11 },
		{ account: "a", id: "end-1", kind: "end", timestamp: 12 },
		{ account: "a", id: "start-2", kind: "start", timestamp: 13 },
		{ account: "a", id: "noise-2", kind: "noise", timestamp: 14 },
		{ account: "a", id: "end-2", kind: "end", timestamp: 15 },
		{ account: "a", id: "end-3", kind: "end", timestamp: 16 },
	];
	const pattern = Pattern.begin("start")
		.where((event) => event.kind === "start")
		.next("strict-end")
		.where((event) => event.kind === "end")
		.within(20);

	const strictMatches = await runPattern(events, pattern);
	assert.deepEqual(strictMatches, []);

	const relaxedPattern = Pattern.begin("start")
		.where((event) => event.kind === "start")
		.followedBy("end")
		.where((event) => event.kind === "end")
		.within(20);
	const relaxedMatches = await runPattern(events, relaxedPattern);
	assert.deepEqual(
		relaxedMatches.map((match) => [match.start?.[0]?.id, match.end?.[0]?.id]),
		[
			["start-1", "end-1"],
			["start-2", "end-2"],
		],
	);
});

test("CEP followedByAny emits each match per key within the event-time bound", async () => {
	const events = [
		{ account: "a", id: "start-a", kind: "start", timestamp: 100 },
		{ account: "b", id: "start-b", kind: "start", timestamp: 100 },
		{ account: "a", id: "noise", kind: "noise", timestamp: 101 },
		{ account: "a", id: "end-a1", kind: "end", timestamp: 105 },
		{ account: "b", id: "end-b", kind: "end", timestamp: 107 },
		{ account: "a", id: "end-a2", kind: "end", timestamp: 109 },
		{ account: "a", id: "too-late", kind: "end", timestamp: 111 },
	];
	const pattern = Pattern.begin("start")
		.where((event) => event.kind === "start")
		.followedByAny("end")
		.where(
			(event, matched) =>
				event.kind === "end" && event.account === matched.start?.[0]?.account,
		)
		.within(10);

	const matches = await runPattern(events, pattern);
	const pairs = matches.map((match) => [
		match.start?.[0]?.id,
		match.end?.[0]?.id,
	]);
	assert.deepEqual(
		pairs.filter(([start]) => start === "start-a"),
		[
			["start-a", "end-a1"],
			["start-a", "end-a2"],
		],
	);
	assert.deepEqual(
		pairs.filter(([start]) => start === "start-b"),
		[["start-b", "end-b"]],
	);
	assert.equal(pairs.length, 3);
});

test("CEP patterns without within match before the watermark advances", async () => {
	const environment = new StreamExecutionEnvironment();
	const matches = [];
	let matched;
	const firstMatch = new Promise((resolve) => {
		matched = resolve;
	});
	async function* events() {
		yield { account: "a", kind: "start", timestamp: 100 };
		yield { account: "a", kind: "end", timestamp: 105 };
		// Stays open like an unbounded source until the match arrives.
		await firstMatch;
	}
	environment
		.fromAsyncIterable(events())
		.assignTimestampsAndWatermarks(
			(event) => event.timestamp,
			WatermarkStrategy.forGenerator(() => ({
				onEvent() {},
				onPeriodicEmit() {},
			})),
		)
		.keyBy((event) => event.account)
		.match(
			Pattern.begin("start")
				.where((event) => event.kind === "start")
				.followedBy("end")
				.where((event) => event.kind === "end"),
		)
		.select((match) => `${match.start?.[0]?.kind}-${match.end?.[0]?.kind}`)
		.forEach((match) => {
			matches.push(match);
			matched();
		});

	const job = environment.submit("cep-without-watermarks");
	const timeout = setTimeout(
		() => job.cancel(new Error("CEP match waited for a watermark")),
		1_000,
	);
	try {
		await job.completion;
	} finally {
		clearTimeout(timeout);
	}
	assert.deepEqual(matches, ["start-end"]);
});

test("unbounded CEP matches decreasing timestamps in arrival order", async () => {
	for (const contiguity of ["next", "followedBy", "followedByAny"]) {
		const environment = new StreamExecutionEnvironment();
		const matches = [];
		const pattern = Pattern.begin("start").where(
			(event) => event.kind === "start",
		);
		pattern[contiguity]("end").where((event) => event.kind === "end");
		environment
			.fromElements(
				{ kind: "start", id: "a", at: 100 },
				{ kind: "end", id: "b", at: 5 },
				{ kind: "end", id: "c", at: 1 },
			)
			.assignTimestampsAndWatermarks(
				(event) => event.at,
				WatermarkStrategy.noWatermarks(),
			)
			.keyBy(() => "key")
			.match(pattern)
			.select((match) => [match.start[0].id, match.end[0].id])
			.forEach((match) => {
				matches.push(match);
			});
		await environment.execute(`cep-arrival-${contiguity}`);
		assert.deepEqual(
			matches,
			contiguity === "followedByAny"
				? [
						["a", "b"],
						["a", "c"],
					]
				: [["a", "b"]],
		);
	}
});

test("CEP within excludes events at the exact deadline", async () => {
	const events = [
		{ account: "a", id: "start", kind: "start", timestamp: 100 },
		{ account: "a", id: "end", kind: "end", timestamp: 110 },
	];
	const pattern = Pattern.begin("start")
		.where((event) => event.kind === "start")
		.followedBy("end")
		.where((event) => event.kind === "end")
		.within(10);

	assert.deepEqual(await runPattern(events, pattern), []);
});

test("CEP keeps the shortest bound when within() is called more than once", async () => {
	const events = [
		{ account: "a", id: "start", kind: "start", timestamp: 100 },
		{ account: "a", id: "end", kind: "end", timestamp: 120 },
	];
	const pattern = (first, second) =>
		Pattern.begin("start")
			.where((event) => event.kind === "start")
			.followedBy("end")
			.where((event) => event.kind === "end")
			.within(first)
			.within(second);

	// The events are 20 ms apart, so a 10 ms bound rejects them in either
	// order of the calls, and two bounds above 20 ms keep the match.
	assert.deepEqual(await runPattern(events, pattern(10, 50)), []);
	assert.deepEqual(await runPattern(events, pattern(50, 10)), []);
	assert.equal((await runPattern(events, pattern(50, 30))).length, 1);
});

test("CEP processes out-of-order input in event-time order", async () => {
	const matches = [];
	const environment = new StreamExecutionEnvironment();
	const watermarkStrategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(event, _timestamp, output) {
			if (event.id === "start") output.emitWatermark(200);
		},
		onPeriodicEmit() {},
	}));
	environment
		.fromElements(
			{ account: "a", id: "end", kind: "end", timestamp: 105 },
			{ account: "a", id: "start", kind: "start", timestamp: 100 },
		)
		.assignTimestampsAndWatermarks(
			(event) => event.timestamp,
			watermarkStrategy,
		)
		.keyBy((event) => event.account)
		.match(
			Pattern.begin("start")
				.where((event) => event.kind === "start")
				.followedBy("end")
				.where((event) => event.kind === "end")
				.within(10),
		)
		.select((match) => ({
			start: match.start?.[0]?.id,
			end: match.end?.[0]?.id,
		}))
		.forEach((match) => {
			matches.push(match);
		});

	await environment.execute("cep-event-time-order");
	assert.deepEqual(matches, [{ start: "start", end: "end" }]);
});

test("unbounded event-time CEP orders records and keeps partial matches across watermarks", async () => {
	const environment = new StreamExecutionEnvironment();
	const matches = [];
	const strategy = WatermarkStrategy.forGenerator(() => ({
		onEvent(event, timestamp, output) {
			if (event.kind === "watermark") output.emitWatermark(timestamp);
		},
		onPeriodicEmit() {},
	}));
	environment
		.fromElements(
			{ kind: "end", id: "first-end", at: 105 },
			{ kind: "start", id: "start", at: 100 },
			{ kind: "end", id: "same-time-end", at: 105 },
			{ kind: "watermark", at: 105 },
			{ kind: "start", id: "late-start", at: 103 },
			{ kind: "end", id: "later-end", at: 1_000_000 },
			{ kind: "watermark", at: 1_000_000 },
		)
		.assignTimestampsAndWatermarks((event) => event.at, strategy)
		.keyBy(() => "key")
		.match(
			Pattern.begin("start")
				.where((event) => event.kind === "start")
				.followedByAny("end")
				.where((event) => event.kind === "end")
				.inEventTime(),
		)
		.select((match) => [match.start[0].id, match.end[0].id])
		.forEach((match) => {
			matches.push(match);
		});
	await environment.execute("cep-unbounded-event-time");
	assert.deepEqual(matches, [
		["start", "first-end"],
		["start", "same-time-end"],
		["start", "later-end"],
	]);
});

test("CEP DataStream match treats input records as one key", async () => {
	const env = new StreamExecutionEnvironment();
	const matches = [];
	env
		.fromElements(
			{ account: "a", kind: "start", timestamp: 20 },
			{ account: "b", kind: "end", timestamp: 21 },
		)
		.assignTimestampsAndWatermarks(
			(event) => event.timestamp,
			WatermarkStrategy.forMonotonousTimestamps(),
		)
		.match(
			Pattern.begin("start")
				.where((event) => event.kind === "start")
				.followedBy("end")
				.where((event) => event.kind === "end")
				.within(5),
		)
		.select((match) => [match.start?.[0]?.account, match.end?.[0]?.account])
		.forEach((match) => {
			matches.push(match);
		});

	await env.execute("cep-unkeyed");

	assert.deepEqual(matches, [["a", "b"]]);
});

test("CEP requires event timestamps for event-time patterns", async () => {
	for (const pattern of [
		Pattern.begin("start").within(1),
		Pattern.begin("start").inEventTime(),
	]) {
		const env = new StreamExecutionEnvironment();
		env
			.fromElements({ account: "a", kind: "start" })
			.keyBy((event) => event.account)
			.match(pattern)
			.select((match) => match)
			.forEach(() => {});
		await assert.rejects(
			env.execute("cep-timestamp-required"),
			/timestamped records/,
		);
	}
});

async function checkCepSavepoint(mode) {
	let firstRecordReady;
	const started = new Promise((resolve) => {
		firstRecordReady = resolve;
	});
	const savepoints = new Map();
	const pattern = Pattern.begin("start")
		.where((event) => event.kind === "start")
		.followedBy("end")
		.where((event) => event.kind === "end");
	if (mode === "bounded") pattern.within(10);
	else pattern.inEventTime();
	const createSource = () => {
		const restoredExecutions = new Set();
		return {
			checkpointMode: "request",
			async restoreState(state, context) {
				if (state?.afterStart) restoredExecutions.add(context.executionId);
			},
			snapshotState() {
				return { afterStart: true };
			},
			openWithCheckpoints(context) {
				if (restoredExecutions.has(context.executionId)) {
					return [
						{
							kind: "record",
							value: { account: "a", kind: "end", id: "end", timestamp: 105 },
							timestamp: 105,
						},
					];
				}
				return (async function* () {
					yield {
						kind: "record",
						value: {
							account: "a",
							kind: "start",
							id: "start",
							timestamp: 100,
						},
						timestamp: 100,
					};
					yield { kind: "watermark", timestamp: 100 };
					yield {
						kind: "record",
						value: {
							account: "a",
							kind: "noise",
							id: "waiting",
							timestamp: 102,
						},
						timestamp: 102,
					};
					firstRecordReady();
					await new Promise((resolve) => {
						context.signal.addEventListener("abort", resolve, { once: true });
					});
					context.signal.throwIfAborted();
				})();
			},
		};
	};
	const configure = (env, source, matches) => {
		env
			.fromSource(source, "CEP Savepoint Source")
			.uid("cep-savepoint-source")
			.keyBy((event) => event.account)
			.match(pattern)
			.select((match) => ({
				start: match.start?.[0]?.id,
				end: match.end?.[0]?.id,
			}))
			.forEach((match) => {
				matches.push(match);
			});
	};
	const first = new StreamExecutionEnvironment().enableCheckpointing(20);
	first.setSavepointStorage({
		async save(path, snapshot) {
			savepoints.set(path, snapshot);
		},
		async load(path) {
			return savepoints.get(path);
		},
	});
	configure(first, createSource(), []);
	const running = first.submit("cep-savepoint");
	await started;
	assert.equal(await running.triggerSavepoint("memory://cep"), "memory://cep");
	const saved = savedEventIds(savepoints.get("memory://cep")?.operators);
	assert.ok(saved.has("start"));
	assert.ok(saved.has("waiting"));
	running.cancel(new Error("CEP savepoint captured"));
	await assert.rejects(running.completion, /CEP savepoint captured/);

	const restoredMatches = [];
	const restored = new StreamExecutionEnvironment().enableCheckpointing(20);
	restored.setSavepointStorage({
		async save(path, snapshot) {
			savepoints.set(path, snapshot);
		},
		async load(path) {
			return savepoints.get(path);
		},
	});
	restored.restoreFromSavepoint("memory://cep");
	configure(restored, createSource(), restoredMatches);
	await restored.execute("cep-savepoint");

	assert.deepEqual(restoredMatches, [{ start: "start", end: "end" }]);
}

for (const mode of ["bounded", "event-time"]) {
	test(`CEP ${mode} partial matches and pending events survive savepoint restore`, () =>
		checkCepSavepoint(mode));
}

/** Collects the `id` of every event held anywhere in saved state. */
function savedEventIds(value, ids = new Set()) {
	if (value instanceof Map) {
		for (const entry of value.values()) savedEventIds(entry, ids);
	} else if (Array.isArray(value) || value instanceof Set) {
		for (const entry of value) savedEventIds(entry, ids);
	} else if (value !== null && typeof value === "object") {
		if (typeof value.id === "string") ids.add(value.id);
		for (const entry of Object.values(value)) savedEventIds(entry, ids);
	}
	return ids;
}

test("CEP drops a partial match from state once the watermark reaches its deadline", async () => {
	const savepoints = new Map();
	let markWatermarkSent;
	const watermarkSent = new Promise((resolve) => {
		markWatermarkSent = resolve;
	});
	const record = (value) => ({ kind: "record", value, timestamp: value.at });
	const source = {
		checkpointMode: "request",
		restoreState() {},
		snapshotState() {
			return {};
		},
		openWithCheckpoints(context) {
			return (async function* () {
				// Within 10 ms, "a" must end before 110 and "c" before 115. At
				// watermark 110 no record before 110 can arrive, so "a" can
				// never complete.
				yield record({ account: "a", id: "a-start", kind: "start", at: 100 });
				yield record({ account: "c", id: "c-start", kind: "start", at: 105 });
				yield { kind: "watermark", timestamp: 110 };
				markWatermarkSent();
				await new Promise((resolve) => {
					context.signal.addEventListener("abort", resolve, { once: true });
				});
				context.signal.throwIfAborted();
			})();
		},
	};
	const env = new StreamExecutionEnvironment().enableCheckpointing(20);
	env.setSavepointStorage({
		async save(path, snapshot) {
			savepoints.set(path, snapshot);
		},
		async load(path) {
			return savepoints.get(path);
		},
	});
	const matches = [];
	env
		.fromSource(source, "CEP Expiry Source")
		.keyBy((event) => event.account)
		.match(
			Pattern.begin("start")
				.where((event) => event.kind === "start")
				.followedBy("end")
				.where((event) => event.kind === "end")
				.within(10),
		)
		.select((match) => match)
		.forEach((match) => {
			matches.push(match);
		});
	const running = env.submit("cep-expiry");
	await watermarkSent;
	// The savepoint barrier follows the watermark, so the expiry timers for
	// everything up to 110 have fired before the pattern state is saved.
	await running.triggerSavepoint("memory://cep-expiry");
	running.cancel(new Error("CEP expiry captured"));
	await assert.rejects(running.completion, /CEP expiry captured/);

	const saved = savedEventIds(savepoints.get("memory://cep-expiry")?.operators);
	assert.equal(saved.has("c-start"), true, "a live partial match stays");
	assert.equal(saved.has("a-start"), false, "an expired partial match leaves");
	assert.deepEqual(matches, []);
});

test("CEP pattern builders validate names, conditions, and intervals", () => {
	assert.throws(() => Pattern.begin(""), /stage names/);
	assert.throws(() => Pattern.begin("start").next("start"), /already in use/);
	assert.throws(() => Pattern.begin("start").next("middle:bad"), /stage names/);
	assert.throws(
		() => Pattern.begin("start").within(0),
		/positive safe integer/,
	);
	assert.throws(
		() => Pattern.begin("start").where(undefined),
		/condition must be a function/,
	);

	const pattern = Pattern.begin("start").where(() => true);
	const snapshot = pattern.compile();
	pattern.next("end").where(() => true);
	pattern.inEventTime();
	assert.equal(snapshot.timeDomain, undefined);
	assert.equal(pattern.compile().timeDomain, "event-time");
	assert.equal(
		Pattern.begin("start").within(10).compile().timeDomain,
		undefined,
	);
	assert.deepEqual(
		snapshot.stages.map((stage) => stage.name),
		["start"],
	);
});

test("CEP emits one-stage matches and validates bounded event timestamps", async () => {
	const singleStage = patternHarness(
		Pattern.begin("match").where(({ id }) => id === "match"),
	);
	await singleStage.processElement({ id: "match" }, 5);
	assert.deepEqual(singleStage.matches, [[["match"]]]);

	const bounded = patternHarness(Pattern.begin("start").within(10));
	await assert.rejects(
		bounded.processElement({ id: "missing-timestamp" }, undefined),
		/require timestamped records/u,
	);
	await assert.rejects(
		bounded.processElement(
			{ id: "unsafe-timestamp" },
			Number.MAX_SAFE_INTEGER + 1,
		),
		/require safe integer timestamps/u,
	);

	const overflowing = patternHarness(Pattern.begin("start").within(10));
	const timestamp = Number.MAX_SAFE_INTEGER - 5;
	await overflowing.processElement({ id: "overflow" }, timestamp);
	await assert.rejects(
		overflowing.onTimer(timestamp),
		/exceeds the event-time range/u,
	);
});

test("unbounded CEP restores partial matches and applies arrival contiguity", async () => {
	const partial = {
		nextStage: 1,
		events: { start: [{ id: "start" }] },
		startedAt: 10,
		expiresAt: undefined,
	};
	const relaxed = patternHarness(
		Pattern.begin("start")
			.where(({ id }) => id === "start")
			.followedBy("end")
			.where(({ id }) => id === "end"),
	);
	relaxed.saved.update([partial]);
	await relaxed.processElement({ id: "older" }, 5);
	assert.deepEqual(relaxed.saved.value().partialMatches, [partial]);
	await relaxed.processElement({ id: "end" }, 4);
	assert.deepEqual(relaxed.matches, [[["start"], ["end"]]]);
	assert.equal(relaxed.saved.value(), undefined);

	const strict = patternHarness(
		Pattern.begin("start")
			.where(({ id }) => id === "start")
			.next("end")
			.where(({ id }) => id === "end"),
	);
	strict.saved.update([partial]);
	await strict.processElement({ id: "older" }, 5);
	assert.equal(strict.saved.value(), undefined);
});

/** Runs `run` and returns the serialized bytes of every value it cloned. */
async function clonedBytes(run) {
	const clone = globalThis.structuredClone;
	let bytes = 0;
	globalThis.structuredClone = (value, options) => {
		bytes += serialize(value).byteLength;
		return clone(value, options);
	};
	try {
		await run();
	} finally {
		globalThis.structuredClone = clone;
	}
	return bytes;
}

test("CEP within buffers each record without copying the records already waiting", async (t) => {
	const pattern = Pattern.begin("a")
		.where((event) => event.kind === "a")
		.next("b")
		.where((event) => event.kind === "b")
		.within(10);
	// No watermark before the input ends, so every record waits in state
	// until then.
	const runBuffered = async (count, configure) => {
		const env = new StreamExecutionEnvironment();
		configure(env);
		let matches = 0;
		env
			.fromSequence(0n, BigInt(count - 1))
			.map((index) => ({
				account: "a",
				kind: index % 2n === 0n ? "a" : "b",
				timestamp: Number(index),
			}))
			.assignTimestampsAndWatermarks(
				(event) => event.timestamp,
				WatermarkStrategy.forGenerator(() => ({
					onEvent() {},
					onPeriodicEmit() {},
				})),
			)
			.keyBy((event) => event.account)
			.match(pattern)
			.select(() => 1)
			.forEach(() => {
				matches += 1;
			});
		await env.execute("cep-buffer-cost");
		assert.equal(matches, count / 2);
	};
	const directory = await mkdtemp(join(tmpdir(), "cep-spill-"));
	const backends = {
		heap: () => {},
		spill: (env) =>
			env.setStateBackend(new FileSpillStateBackend({ directory })),
	};
	try {
		for (const [name, configure] of Object.entries(backends)) {
			await t.test(name, async () => {
				const small = await clonedBytes(() => runBuffered(100, configure));
				const large = await clonedBytes(() => runBuffered(400, configure));
				// Four times the records copy about four times the bytes.
				// Copying the whole buffer for each record makes it about
				// sixteen.
				assert.ok(
					large / small < 8,
					`100 records cloned ${small} bytes, 400 cloned ${large}`,
				);
			});
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

/**
 * Runs a pattern's process function for key "a" directly on keyed state,
 * so a test can put state of earlier layouts in place first.
 */
function patternHarness(pattern) {
	const definition = pattern.compile();
	const backend = new KeyedStateBackend();
	const process = createPatternProcessFunction(definition);
	process.open(backend);
	backend.setCurrentKey("a");
	const timers = [];
	const matches = [];
	const context = (timestamp, currentWatermark = 0) => ({
		key: "a",
		timestamp,
		currentWatermark,
		timeDomain: "event-time",
		timerService: () => ({
			registerEventTimeTimer: (timer) => timers.push(timer),
		}),
	});
	const output = {
		collect: (match) =>
			matches.push(
				Object.values(match).map((records) => records.map(({ id }) => id)),
			),
	};
	return {
		saved: backend.getState(new ValueStateDescriptor(definition.stateName)),
		timers,
		matches,
		processElement: (value, timestamp) =>
			process.processElement(value, context(timestamp), output),
		onTimer: (timestamp) =>
			process.onTimer(timestamp, context(timestamp), output),
	};
}

test("CEP reads partial matches and waiting records saved in earlier layouts", async () => {
	const startEnd = () =>
		Pattern.begin("start")
			.where(({ id }) => id.startsWith("start"))
			.followedBy("end")
			.where(({ id }) => id.startsWith("end"));

	// The oldest layout is the array of partial matches.
	const oldest = patternHarness(startEnd());
	oldest.saved.update([
		{
			nextStage: 1,
			events: { start: [{ id: "start" }] },
			startedAt: undefined,
			expiresAt: undefined,
		},
	]);
	await oldest.processElement({ id: "end" });
	assert.deepEqual(oldest.matches, [[["start"], ["end"]]]);
	assert.equal(oldest.saved.value(), undefined);

	// Version 1 kept waiting records with the partial matches. They match
	// in timestamp and then arrival order, before records buffered since at
	// the same timestamp, when their timers fire.
	const pairs = patternHarness(
		Pattern.begin("first")
			.where(() => true)
			.next("second")
			.where(() => true)
			.within(100),
	);
	pairs.saved.update({
		kind: "cep",
		version: 1,
		partialMatches: [],
		pendingEvents: [
			{ timestamp: 5, sequence: 2n, value: { id: "b" } },
			{ timestamp: 5, sequence: 1n, value: { id: "a" } },
			{ timestamp: 3, sequence: 3n, value: { id: "c" } },
		],
		nextSequence: 4n,
	});
	await pairs.processElement({ id: "d" }, 5);
	assert.deepEqual(pairs.timers, [5]);
	await pairs.onTimer(3);
	await pairs.onTimer(5);
	assert.deepEqual(pairs.matches, [
		[["c"], ["a"]],
		[["a"], ["b"]],
		[["b"], ["d"]],
	]);
	assert.deepEqual(pairs.saved.value(), {
		kind: "cep",
		version: 2,
		partialMatches: [
			{
				nextStage: 1,
				events: { first: [{ id: "d" }] },
				startedAt: 5,
				expiresAt: 105,
			},
		],
	});

	// An unbounded pattern moves them too, and its timers match them.
	const unbounded = patternHarness(startEnd());
	unbounded.saved.update({
		kind: "cep",
		version: 1,
		partialMatches: [],
		pendingEvents: [{ timestamp: 7, sequence: 0n, value: { id: "start" } }],
		nextSequence: 1n,
	});
	await unbounded.processElement({ id: "other" }, 8);
	await unbounded.onTimer(7);
	await unbounded.processElement({ id: "end" }, 9);
	assert.deepEqual(unbounded.matches, [[["start"], ["end"]]]);

	for (const invalid of [
		"state",
		{ version: 2 },
		{ kind: "cep", version: 3, partialMatches: [] },
		{
			kind: "cep",
			version: 1,
			partialMatches: [],
			pendingEvents: [],
			nextSequence: -1n,
		},
	]) {
		const harness = patternHarness(startEnd());
		harness.saved.update(invalid);
		await assert.rejects(
			harness.processElement({ id: "start" }),
			/Invalid CEP checkpoint state/,
		);
	}
});
