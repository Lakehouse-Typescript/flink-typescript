import assert from "node:assert/strict";
import test from "node:test";
import {
	Pattern,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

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
		.forEach((match) => matches.push(match));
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
		{ account: "a", id: "end-a2", kind: "end", timestamp: 110 },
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
	assert.deepEqual(
		matches.map((match) => [match.start?.[0]?.id, match.end?.[0]?.id]),
		[
			["start-a", "end-a1"],
			["start-b", "end-b"],
			["start-a", "end-a2"],
		],
	);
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
		.forEach((match) => matches.push(match));

	await env.execute("cep-unkeyed");

	assert.deepEqual(matches, [["a", "b"]]);
});

test("CEP requires event timestamps for bounded patterns", async () => {
	const env = new StreamExecutionEnvironment();
	env
		.fromElements({ account: "a", kind: "start" })
		.keyBy((event) => event.account)
		.match(Pattern.begin("start").within(1))
		.select((match) => match)
		.forEach(() => {});

	await assert.rejects(
		env.execute("cep-timestamp-required"),
		/timestamped records/,
	);
});

test("CEP partial matches survive savepoint restore", async () => {
	let firstRecordReady;
	const started = new Promise((resolve) => {
		firstRecordReady = resolve;
	});
	const savepoints = new Map();
	const pattern = Pattern.begin("start")
		.where((event) => event.kind === "start")
		.followedBy("end")
		.where((event) => event.kind === "end")
		.within(10);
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
					firstRecordReady();
					yield {
						kind: "record",
						value: { account: "a", kind: "start", id: "start", timestamp: 100 },
						timestamp: 100,
					};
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
			.forEach((match) => matches.push(match));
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
	assert.deepEqual(
		snapshot.stages.map((stage) => stage.name),
		["start"],
	);
});
