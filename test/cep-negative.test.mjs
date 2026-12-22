import assert from "node:assert/strict";
import test from "node:test";
import { AfterMatchSkipStrategy as Skip, Pattern } from "../dist/index.js";
import { createPatternProcessFunction } from "../dist/stream/cep.js";
import {
	KeyedStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";

const kind = (expected) => (event) => event.kind === expected;
const start = (strategy) => Pattern.begin("start", strategy).where(kind("a"));
const event = (kind, id) => ({ kind, id });

function harness(pattern, saved) {
	const definition = pattern.compile();
	const backend = new KeyedStateBackend();
	const operator = createPatternProcessFunction(definition);
	operator.open(backend);
	backend.setCurrentKey("key");
	const state = backend.getState(
		new ValueStateDescriptor(definition.stateName),
	);
	if (saved) state.update(structuredClone(saved.state));
	const timers = new Set(saved?.timers ?? []);
	const results = [];
	let watermark = Number.NEGATIVE_INFINITY;
	const context = (timestamp) => ({
		key: "key",
		timestamp,
		currentWatermark: watermark,
		timeDomain: "event-time",
		timerService: () => ({
			registerEventTimeTimer: (time) => timers.add(time),
			deleteEventTimeTimer: (time) => timers.delete(time),
		}),
	});
	const output = {
		collect: (match, timestamp) =>
			results.push({
				ids: Object.values(match)
					.flat()
					.map((item) => item.id),
				timestamp,
			}),
	};
	return {
		results,
		add: (item, time) => operator.processElement(item, context(time), output),
		async advance(time) {
			watermark = time;
			while (true) {
				const due = [...timers].filter((timer) => timer <= time);
				if (due.length === 0) break;
				const next = Math.min(...due);
				timers.delete(next);
				await operator.onTimer(next, context(next), output);
			}
		},
		save: () => ({
			state: structuredClone(state.value()),
			timers: [...timers],
		}),
	};
}

test("CEP negative stages validate their configuration", () => {
	assert.throws(() => start().optional().notNext("no"), /optional/);
	assert.throws(() => start().optional().notFollowedBy("no"), /optional/);
	assert.throws(() => start().notNext("no").times(2), /cannot be repeated/);
	assert.throws(() => start().notNext("no").optional(), /cannot be optional/);
	assert.throws(() => start().notFollowedBy("no").compile(), /within/);
	assert.throws(() => start().notNext("start"), /already in use/);
	assert.doesNotThrow(() => start().notNext("no").compile());
	assert.doesNotThrow(() =>
		start().notFollowedBy("no").followedBy("end").compile(),
	);
});

for (const strategy of [Skip.noSkip(), Skip.skipToNext()]) {
	test(`CEP ${strategy.kind} supports exclusions without a time bound`, async () => {
		const pattern = start(strategy)
			.notFollowedBy("no")
			.where(kind("n"))
			.followedBy("end")
			.where(kind("b"));
		const run = harness(pattern);
		await run.add(event("a", "a1"));
		await run.add(event("n", "n"));
		await run.add(event("b", "b1"));
		await run.add(event("a", "a2"));
		await run.add(event("b", "b2"));
		assert.deepEqual(run.results, [
			{ ids: ["a2", "b2"], timestamp: undefined },
		]);
	});

	test(`CEP ${strategy.kind} checks exclusions in event-time order`, async () => {
		const pattern = start(strategy)
			.notFollowedBy("no")
			.where(kind("n"))
			.followedBy("end")
			.where(kind("b"))
			.within(10);
		const run = harness(pattern);
		await run.add(event("b", "b"), 8);
		await run.add(event("a", "a"), 1);
		await run.add(event("n", "n"), 5);
		await run.advance(10);
		assert.deepEqual(run.results, []);
	});

	test(`CEP ${strategy.kind} preserves bounded exclusions after skipped records`, async () => {
		const cases = [
			["abbxnxb", [[0, 1, 2, 6]]],
			["abnxbx", [[0, 4]]],
			["abbnxb", []],
			["abxbnxb", []],
			["abxbxnb", [[0, 1, 3, 6]]],
			["abxxnxb", []],
		];
		for (const [input, expected] of cases) {
			const pattern = start(strategy)
				.followedByAny("middle")
				.where(kind("b"))
				.times(1, 3)
				.notFollowedBy("no")
				.where(kind("n"))
				.within(20);
			let run = harness(pattern);
			for (const [index, value] of [...input].entries()) {
				await run.add(event(value, index), index + 1);
				await run.advance(index + 1);
				if (index === 3) {
					const saved = run.save();
					const previous = run.results;
					run = harness(pattern, saved);
					assert.deepEqual(previous, []);
				}
			}
			await run.advance(100);
			assert.deepEqual(
				run.results.map((result) => result.ids),
				expected,
				input,
			);
		}
	});

	test(`CEP ${strategy.kind} checks exclusions before the repetition minimum`, async () => {
		const cases = [
			["abnxbxbx", [[0, 4, 6]]],
			["abbnxbx", []],
			["abxbnxbx", []],
			["abbxnxbx", [[0, 1, 2, 6]]],
			["abxbxbnx", []],
			["abxbxnbx", [[0, 1, 3, 6]]],
		];
		for (const [input, expected] of cases) {
			const pattern = start(strategy)
				.followedByAny("middle")
				.where(kind("b"))
				.times(2, 4)
				.notFollowedBy("no")
				.where(kind("n"))
				.within(20);
			let run = harness(pattern);
			const results = [];
			for (const [index, value] of [...input].entries()) {
				await run.add(event(value, index), index + 1);
				await run.advance(index + 1);
				if (index === 2) {
					results.push(...run.results);
					run = harness(pattern, run.save());
				}
			}
			await run.advance(100);
			results.push(...run.results);
			assert.deepEqual(
				results.map((result) => result.ids),
				expected,
				input,
			);
		}
	});

	test(`CEP ${strategy.kind} distinguishes immediate and interval exclusions`, async () => {
		for (const [method, expected] of [
			["notNext", [{ ids: ["a", "b"], timestamp: 4 }]],
			["notFollowedBy", []],
		]) {
			const pattern = start(strategy)
				[method]("no")
				.where(kind("n"))
				.followedBy("end")
				.where(kind("b"))
				.within(10);
			const run = harness(pattern);
			for (const [item, time] of [
				[event("a", "a"), 1],
				[event("x", "x"), 2],
				[event("n", "n"), 3],
				[event("b", "b"), 4],
			])
				await run.add(item, time);
			await run.advance(20);
			assert.deepEqual(run.results, expected, method);
		}
	});

	test(`CEP ${strategy.kind} releases a terminal exclusion at its deadline`, async () => {
		const pattern = start(strategy)
			.notFollowedBy("no")
			.where(kind("n"))
			.within(10);
		const run = harness(pattern);
		await run.add(event("a", "a1"), 1);
		await run.add(event("n", "n1"), 10);
		await run.add(event("a", "a2"), 20);
		await run.add(event("n", "n2"), 30);
		await run.advance(10);
		assert.deepEqual(run.results, []);
		await run.advance(30);
		assert.deepEqual(run.results, [{ ids: ["a2"], timestamp: 30 }]);
	});

	test(`CEP ${strategy.kind} advances exclusions in timestamp order on a watermark jump`, async () => {
		const pattern = start(strategy)
			.notFollowedBy("no")
			.where(kind("n"))
			.within(10);
		const run = harness(pattern);
		await run.add(event("a", "a1"), 1);
		await run.add(event("n", "late"), 12);
		await run.add(event("a", "a2"), 20);
		await run.advance(100);
		assert.deepEqual(run.results, [
			{ ids: ["a1"], timestamp: 12 },
			{ ids: ["a2"], timestamp: 100 },
		]);
	});

	test(`CEP ${strategy.kind} waits for a record after a terminal notNext`, async () => {
		const pattern = start(strategy).notNext("no").where(kind("n")).within(10);
		const run = harness(pattern);
		await run.add(event("a", "a1"), 1);
		await run.add(event("n", "n"), 2);
		await run.add(event("a", "a2"), 3);
		await run.add(event("x", "x"), 4);
		await run.add(event("a", "a3"), 5);
		await run.advance(20);
		assert.deepEqual(run.results, [{ ids: ["a2"], timestamp: 4 }]);
	});

	test(`CEP ${strategy.kind} restores active exclusions and deadlines`, async () => {
		for (const terminal of [false, true]) {
			const pattern = start(strategy).notFollowedBy("no").where(kind("n"));
			if (!terminal) pattern.followedByAny("end").where(kind("b"));
			pattern.within(10);
			const before = harness(pattern);
			await before.add(event("a", "a"), 1);
			await before.add(event("x", "x"), 2);
			await before.advance(2);
			const after = harness(pattern, before.save());
			await after.add(event("n", "n"), 3);
			await after.add(event("b", "b"), 4);
			await after.advance(20);
			assert.deepEqual(after.results, []);
		}
		const pattern = start(strategy)
			.notFollowedBy("no")
			.where(kind("n"))
			.within(10);
		const before = harness(pattern);
		await before.add(event("a", "a"), 1);
		await before.advance(1);
		const after = harness(pattern, before.save());
		await after.advance(11);
		assert.deepEqual(after.results, [{ ids: ["a"], timestamp: 11 }]);
	});
}
