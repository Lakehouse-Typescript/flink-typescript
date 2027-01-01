import assert from "node:assert/strict";
import test from "node:test";
import {
	AfterMatchSkipStrategy as Skip,
	Pattern,
	StreamExecutionEnvironment,
} from "../dist/index.js";
import { createPatternProcessFunction } from "../dist/stream/cep.js";
import {
	KeyedStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";

function harness(pattern, saved) {
	const definition = pattern.compile();
	const backend = new KeyedStateBackend();
	const operator = createPatternProcessFunction(definition);
	operator.open(backend);
	backend.setCurrentKey("key");
	const state = backend.getState(
		new ValueStateDescriptor(definition.stateName),
	);
	if (saved !== undefined) state.update(saved);
	const results = [];
	const matches = [];
	const timers = [];
	const context = (timestamp) => ({
		key: "key",
		timestamp,
		currentWatermark: Number.NEGATIVE_INFINITY,
		timeDomain: "event-time",
		timerService: () => ({
			registerEventTimeTimer: (time) => timers.push(time),
		}),
	});
	const output = {
		collect: (match, timestamp) => {
			matches.push(match);
			results.push({
				ids: Object.values(match).map((events) => events[0].id),
				timestamp,
			});
		},
	};
	return {
		state,
		results,
		matches,
		timers,
		add: (event, time) => operator.processElement(event, context(time), output),
		timer: (time) => operator.onTimer(time, context(time), output),
	};
}

const start = (strategy) =>
	Pattern.begin("start", strategy).where(({ kind }) => kind === "a");
const pair = (strategy) =>
	start(strategy)
		.followedByAny("end")
		.where(({ kind }) => kind === "b");
const event = (kind, id, group = "") => ({ kind, id, group });

test("CEP skip strategies prune overlapping starts according to the chosen boundary", async () => {
	const cases = [
		[
			Skip.noSkip(),
			[
				["a1", "b1"],
				["a2", "b1"],
				["a1", "b2"],
				["a2", "b2"],
			],
		],
		[
			Skip.skipToNext(),
			[
				["a1", "b1"],
				["a2", "b1"],
			],
		],
		[Skip.skipPastLastEvent(), [["a1", "b1"]]],
		[Skip.skipToFirst("end"), [["a1", "b1"]]],
		[Skip.skipToLast("end"), [["a1", "b1"]]],
	];
	for (const [strategy, expected] of cases) {
		const run = harness(pair(strategy));
		for (const item of [
			event("a", "a1"),
			event("a", "a2"),
			event("b", "b1"),
			event("b", "b2"),
		]) {
			await run.add(item);
		}
		assert.deepEqual(
			run.results.map(({ ids }) => ids),
			expected,
			strategy.kind,
		);
	}
});

test("CEP named boundaries retain starts at the boundary", async () => {
	for (const strategy of [
		Skip.skipToFirst("middle"),
		Skip.skipToLast("middle"),
	]) {
		const pattern = Pattern.begin("start", strategy)
			.where(({ kind }) => kind === "a" || kind === "am")
			.followedByAny("middle")
			.where(({ kind }) => kind === "m" || kind === "am")
			.followedByAny("end")
			.where(({ kind }) => kind === "b");
		const run = harness(pattern);
		for (const item of [
			event("a", "a1"),
			event("am", "am"),
			event("b", "b1"),
			event("m", "m2"),
			event("b", "b2"),
		])
			await run.add(item);
		assert.deepEqual(
			run.results.map(({ ids }) => ids),
			[
				["a1", "am", "b1"],
				["am", "m2", "b2"],
			],
		);
	}
});

function grouped(strategy) {
	return start(strategy)
		.followedBy("end")
		.where(
			(value, matched) =>
				value.kind === "b" && value.group === matched.start[0].group,
		);
}

async function buffered(run, items) {
	for (const [item, time] of items) {
		await run.add(item, time);
		await run.timer(time);
	}
}

test("CEP holds later completions until earlier starts finish and then prunes them", async () => {
	const items = [
		[event("a", "a1", "1"), 1],
		[event("a", "a2", "2"), 2],
		[event("b", "b2", "2"), 3],
		[event("b", "b1", "1"), 4],
	];
	for (const [strategy, expected] of [
		[
			Skip.skipToNext(),
			[
				{ ids: ["a1", "b1"], timestamp: 4 },
				{ ids: ["a2", "b2"], timestamp: 4 },
			],
		],
		[Skip.skipPastLastEvent(), [{ ids: ["a1", "b1"], timestamp: 4 }]],
	]) {
		const run = harness(grouped(strategy).inEventTime());
		await buffered(run, items.slice(0, 3));
		assert.deepEqual(run.results, []);
		assert.equal(run.state.value().completedMatches.length, 1);
		await buffered(run, items.slice(3));
		assert.deepEqual(run.results, expected);
	}
});

test("CEP timeouts release held completions and preserve them across state restore", async () => {
	const pattern = () => grouped(Skip.skipToNext()).within(10);
	const first = harness(pattern());
	await buffered(first, [
		[event("a", "a1", "1"), 1],
		[event("a", "a2", "2"), 2],
		[event("b", "b2", "2"), 3],
	]);
	assert.deepEqual(first.results, []);
	assert.deepEqual(first.timers, [1, 11, 2, 12, 3]);
	const saved = first.state.value();
	assert.equal(saved.version, 3);
	assert.equal(saved.completedMatches.length, 1);
	const restored = harness(pattern(), saved);
	await restored.timer(10);
	assert.deepEqual(restored.results, []);
	await restored.timer(11);
	assert.deepEqual(restored.results, [{ ids: ["a2", "b2"], timestamp: 11 }]);
	assert.equal(restored.state.value(), undefined);
	await restored.timer(12);
	assert.equal(restored.results.length, 1);
});

test("CEP releases held matches at the next event or watermark when time jumps", async () => {
	for (const [includeLaterEvent, expectedTime] of [
		[false, 30],
		[true, 20],
	]) {
		const env = new StreamExecutionEnvironment();
		const matches = [];
		const source = {
			snapshotState() {
				return null;
			},
			async *openWithCheckpoints() {
				for (const [value, timestamp] of [
					[event("a", "a1", "1"), 1],
					[event("a", "a2", "2"), 2],
					[event("b", "b2", "2"), 3],
				])
					yield { kind: "record", value, timestamp };
				if (includeLaterEvent)
					yield { kind: "record", value: event("noise", "n"), timestamp: 20 };
				yield { kind: "watermark", timestamp: 30 };
			},
		};
		env
			.fromSource(source)
			.keyBy(() => "key")
			.match(grouped(Skip.skipToNext()).within(10))
			.select((match) => [match.start[0].id, match.end[0].id])
			.forEach((ids, timestamp) => {
				matches.push({ ids, timestamp });
			});
		await env.execute("cep-skip-watermark-jump");
		assert.deepEqual(matches, [{ ids: ["a2", "b2"], timestamp: expectedTime }]);
	}
});

test("CEP skip identity distinguishes equal records and keys", async () => {
	const matches = [];
	const env = new StreamExecutionEnvironment();
	const a = { key: "one", kind: "a", id: "a" };
	env
		.fromElements(
			a,
			a,
			{ key: "two", kind: "a", id: "a" },
			{ key: "one", kind: "b", id: "b" },
			{ key: "two", kind: "b", id: "b" },
		)
		.keyBy((value) => value.key)
		.match(pair(Skip.skipToNext()))
		.select((match) => [match.start[0].key, match.end[0].key])
		.forEach((match) => {
			matches.push(match);
		});
	await env.execute("cep-skip-keys");
	assert.deepEqual(matches, [
		["one", "one"],
		["one", "one"],
		["two", "two"],
	]);
});

test("CEP validates named skip stages and can raise on the first event", async () => {
	assert.throws(
		() => pair(Skip.skipToFirst("missing")).compile(),
		/not in the pattern/,
	);
	const first = harness(pair(Skip.skipToFirst("start")));
	await first.add(event("a", "a"));
	await first.add(event("b", "b"));
	assert.deepEqual(
		first.results.map(({ ids }) => ids),
		[["a", "b"]],
	);
	const strict = harness(pair(Skip.skipToLast("start").throwExceptionOnMiss()));
	await strict.add(event("a", "a"));
	await assert.rejects(strict.add(event("b", "b")), /Cannot skip to CEP stage/);
	assert.throws(() => Skip.skipToFirst(" "), /non-empty/);
	assert.throws(() => Skip.skipToNext().throwExceptionOnMiss(), /Only named/);
	assert.throws(() => Pattern.begin("start", {}), /skip must be a strategy/);
	assert.ok(Object.isFrozen(Skip.skipToFirst("end")));
});

test("CEP restores repeated events and evaluates conditions against the current stage", async () => {
	const pattern = () =>
		Pattern.begin("toString", Skip.skipToLast("toString"))
			.where(
				(value, match) =>
					value.kind === "a" && (match.toString?.length ?? 0) < 3,
			)
			.times(3)
			.consecutive()
			.followedBy("hasOwnProperty")
			.where(({ kind }) => kind === "b");
	const first = harness(pattern());
	await first.add(event("a", "a1"));
	await first.add(event("a", "a2"));
	const restored = harness(pattern(), first.state.value());
	await restored.add(event("a", "a3"));
	await restored.add(event("b", "b"));
	assert.deepEqual(
		restored.matches.map((match) => ({
			start: match.toString.map(({ id }) => id),
			end: match.hasOwnProperty.map(({ id }) => id),
		})),
		[{ start: ["a1", "a2", "a3"], end: ["b"] }],
	);
});

test("CEP validates exact repetition settings", () => {
	for (const count of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
		assert.throws(() => Pattern.begin("a").times(count), /positive safe count/);
	}
	for (const [from, to] of [
		[-1, 2],
		[0, 0],
		[3, 2],
		[1, 1.5],
	]) {
		assert.throws(() => Pattern.begin("a").times(from, to), /valid range/);
	}
	assert.throws(() => Pattern.begin("a").times(2, 4, 6), /valid range/);
	assert.throws(
		() => Pattern.begin("a").optional().compile(),
		/empty sequence/,
	);
	assert.throws(() => Pattern.begin("a").greedy(), /repetition is not set/);
	assert.throws(
		() => Pattern.begin("a").oneOrMore().greedy().allowCombinations(),
		/cannot use combinations/,
	);
	assert.throws(() => Pattern.begin("a").times(2).times(3), /already set/);
	assert.throws(
		() => Pattern.begin("a").consecutive(),
		/repetition is not set/,
	);
	assert.throws(
		() => Pattern.begin("a").times(2).consecutive().allowCombinations(),
		/already set/,
	);
	assert.throws(
		() => Pattern.begin("a").times(Number.MAX_SAFE_INTEGER).next("b").compile(),
		/safe integer range/,
	);
});

test("CEP combines asynchronous stage conditions with AND and OR", async () => {
	const calls = [];
	const pattern = Pattern.begin("choice")
		.where(async ({ id }) => {
			calls.push(`a:${id}`);
			return id.startsWith("a");
		})
		.where(({ id }) => id.endsWith("1"))
		.or(async ({ id }) => {
			calls.push(`b:${id}`);
			return id.startsWith("b");
		})
		.where(({ group }) => group === "yes");
	const run = harness(pattern);
	for (const item of [
		event("x", "a1", "yes"),
		event("x", "a2", "yes"),
		event("x", "b2", "yes"),
		event("x", "b3", "no"),
	])
		await run.add(item);
	assert.deepEqual(
		run.results.map(({ ids }) => ids),
		[["a1"], ["b2"]],
	);
	assert.deepEqual(calls, [
		"a:a1",
		"a:a2",
		"b:a2",
		"a:b2",
		"b:b2",
		"a:b3",
		"b:b3",
	]);
	assert.throws(() => Pattern.begin("a").or(null), /must be a function/);
});

test("CEP restores a greedy loop after its stop condition releases the next stage", async () => {
	const pattern = () =>
		start(Skip.skipToNext())
			.followedByAny("middle")
			.where(({ kind }) => kind === "b")
			.oneOrMore()
			.greedy()
			.until(async ({ kind }) => kind === "stop")
			.followedByAny("end")
			.where(({ kind }) => kind === "b");
	const first = harness(pattern());
	for (const item of [event("a", "a"), event("b", "b1"), event("stop", "s")])
		await first.add(item);
	const saved = first.state.value();
	assert.ok(saved.partialMatches.some((match) => match.greedyReleased));
	const restored = harness(pattern(), saved);
	await restored.add(event("noise", "n"));
	await restored.add(event("b", "b2"));
	assert.deepEqual(
		restored.matches.map((match) =>
			Object.fromEntries(
				Object.entries(match).map(([name, values]) => [
					name,
					values.map(({ id }) => id),
				]),
			),
		),
		[{ start: ["a"], middle: ["b1"], end: ["b2"] }],
	);
	const malformed = structuredClone(saved);
	malformed.partialMatches.find(
		(match) => match.greedyReleased,
	).greedyReleased = "yes";
	await assert.rejects(
		harness(pattern(), malformed).add(event("b", "b3")),
		/Invalid CEP checkpoint state/,
	);
	assert.throws(
		() => Pattern.begin("a").until(() => true),
		/unbounded repetition/,
	);
	assert.throws(
		() =>
			Pattern.begin("a")
				.times(2)
				.until(() => true),
		/unbounded repetition/,
	);
	assert.throws(
		() => Pattern.begin("a").oneOrMore().until(null),
		/must be a function/,
	);
	assert.throws(
		() =>
			Pattern.begin("a")
				.oneOrMore()
				.until(() => true)
				.until(() => false),
		/already set/,
	);
});

test("CEP rejects incompatible or malformed live skip checkpoints", async () => {
	const first = harness(pair(Skip.skipToNext()));
	await first.add(event("a", "a"));
	const saved = first.state.value();
	const changed = harness(pair(Skip.skipPastLastEvent()), saved);
	await assert.rejects(
		changed.add(event("b", "b")),
		/different after-match skip strategy/,
	);
	const disabled = harness(pair(Skip.noSkip()), saved);
	await assert.rejects(disabled.add(event("b", "b")), /original strategy/);
	const malformed = structuredClone(saved);
	delete malformed.partialMatches[0].eventIds;
	await assert.rejects(
		harness(pair(Skip.skipToNext()), malformed).add(event("b", "b")),
		/Invalid CEP checkpoint state/,
	);
	const legacy = {
		kind: "cep",
		version: 2,
		partialMatches: [{ nextStage: 1, events: { start: [event("a", "a")] } }],
	};
	await assert.rejects(
		harness(pair(Skip.skipToNext()), legacy).add(event("b", "b")),
		/without event positions/,
	);
});

test("CEP savepoints restore held completions and buffered events", {
	timeout: 20_000,
}, async () => {
	let ready;
	const started = new Promise((resolve) => {
		ready = resolve;
	});
	const savepoints = new Map();
	const source = () => {
		const restored = new Set();
		return {
			checkpointMode: "request",
			async restoreState(state, context) {
				if (state?.started) restored.add(context.executionId);
			},
			snapshotState() {
				return { started: true };
			},
			openWithCheckpoints(context) {
				if (restored.has(context.executionId)) {
					return [{ kind: "watermark", timestamp: 4 }];
				}
				return (async function* () {
					for (const [value, timestamp] of [
						[event("a", "a1", "1"), 1],
						[event("a", "a2", "2"), 2],
						[event("b", "b2", "2"), 3],
					])
						yield { kind: "record", value, timestamp };
					yield { kind: "watermark", timestamp: 3 };
					yield { kind: "record", value: event("b", "b1", "1"), timestamp: 4 };
					ready();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	};
	const configure = (env, matches) => {
		env.setSavepointStorage({
			async save(path, snapshot) {
				savepoints.set(path, snapshot);
			},
			async load(path) {
				return savepoints.get(path);
			},
		});
		env
			.fromSource(source(), "Skip Source")
			.uid("skip-source")
			.keyBy(() => "key")
			.match(grouped(Skip.skipToNext()).within(10))
			.select((match) => [match.start[0].id, match.end[0].id])
			.forEach((match) => {
				matches.push(match);
			});
	};
	const first = new StreamExecutionEnvironment().enableCheckpointing(20);
	configure(first, []);
	const running = first.submit("cep-skip-savepoint");
	try {
		await started;
		await running.triggerSavepoint("memory://skip");
	} finally {
		running.cancel(new Error("skip savepoint captured"));
		await assert.rejects(running.completion, /skip savepoint captured/);
	}
	const matches = [];
	const restored = new StreamExecutionEnvironment().enableCheckpointing(20);
	configure(restored, matches);
	restored.restoreFromSavepoint("memory://skip");
	await restored.execute("cep-skip-savepoint");
	assert.deepEqual(matches, [
		["a1", "b1"],
		["a2", "b2"],
	]);
});

test("greedy until releases through a negative stage before a relaxed match", async () => {
	const run = harness(
		Pattern.begin("a", Skip.skipPastLastEvent())
			.where((v) => v === "a")
			.oneOrMore()
			.greedy()
			.until((v) => v === "end")
			.notFollowedBy("b")
			.where((v) => v === "b")
			.followedBy("c")
			.where((v) => v === "c"),
	);
	for (const [index, value] of ["a", "end", "c"].entries())
		await run.add(value, index);
	assert.deepEqual(run.matches, [{ a: ["a"], c: ["c"] }]);
});
