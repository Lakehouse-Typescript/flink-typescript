import assert from "node:assert/strict";
import test from "node:test";
import { ValueStateDescriptor } from "../dist/index.js";
import {
	materializeCheckpointBarrier,
	PendingCheckpointState,
} from "../dist/stream/checkpoint-pending.js";
import { DataStream } from "../dist/stream/data-stream.js";
import { ProcessingTimeTimerScheduler } from "../dist/stream/processing-time.js";

function harness(build) {
	const registrations = [];
	const environment = {
		nextNodeId: 2,
		addTransform(_parentNodeId, name, transform, { parallelism = 1 } = {}) {
			registrations.push({ name, transform, parallelism });
			return this.nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
		markNodeKeyedStateful() {},
	};
	build(new DataStream(environment, 1));
	return registrations.at(-1);
}

function context(overrides = {}) {
	return {
		executionId: "windows-hardening-perf",
		jobName: "windows-hardening-perf",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		checkpointIntervalMs: 10,
		...overrides,
	};
}

async function* elements(values) {
	yield* values;
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

const barrier = (checkpointId) => ({
	kind: "checkpoint",
	checkpointId,
	states: new Map(),
});

const savedStates = (output) =>
	output
		.filter((element) => element.kind === "checkpoint")
		.map((element) => element.states.get("operator:2"));

const records = (output) =>
	output.filter((element) => !("kind" in element)).map(({ value }) => value);

function withFakeTimers(run) {
	const originalNow = Date.now;
	const originalSetTimeout = globalThis.setTimeout;
	const originalClearTimeout = globalThis.clearTimeout;
	const clock = { now: 100, armed: [], cleared: 0 };
	Date.now = () => clock.now;
	globalThis.setTimeout = (callback, delay) => {
		clock.armed.push({ callback, delay });
		return clock.armed.length;
	};
	globalThis.clearTimeout = () => {
		clock.cleared += 1;
	};
	return Promise.resolve()
		.then(() => run(clock))
		.finally(() => {
			Date.now = originalNow;
			globalThis.setTimeout = originalSetTimeout;
			globalThis.clearTimeout = originalClearTimeout;
		});
}

test("processing-time scheduler re-arms only when the deadline moves earlier", () =>
	withFakeTimers(async (clock) => {
		let deadline = 200;
		const scheduler = new ProcessingTimeTimerScheduler(() => deadline);
		let resolved = false;
		const waiting = scheduler.waitUntilDue().then(() => {
			resolved = true;
		});
		assert.deepEqual(
			clock.armed.map(({ delay }) => delay),
			[100],
		);

		for (let offset = 0; offset < 1_000; offset += 1) {
			deadline = 200 + offset;
			scheduler.update();
		}
		assert.equal(clock.armed.length, 1);
		assert.equal(clock.cleared, 0);

		deadline = 150;
		scheduler.update();
		assert.equal(clock.cleared, 1);
		assert.deepEqual(
			clock.armed.map(({ delay }) => delay),
			[100, 50],
		);

		// The deadline moved later without an update: the timeout re-arms.
		deadline = 400;
		clock.now = 150;
		clock.armed.at(-1).callback();
		await Promise.resolve();
		assert.equal(resolved, false);
		assert.equal(clock.armed.at(-1).delay, 250);

		// A removed deadline leaves the waiter pending until update() re-arms.
		deadline = Number.POSITIVE_INFINITY;
		clock.now = 400;
		const armedBeforeRemoval = clock.armed.length;
		clock.armed.at(-1).callback();
		assert.equal(clock.armed.length, armedBeforeRemoval);
		deadline = 400;
		scheduler.update();
		assert.equal(clock.armed.at(-1).delay, 0);
		clock.armed.at(-1).callback();
		await waiting;
		assert.equal(resolved, true);
		scheduler.close();
	}));

test("window checkpoints stay isolated from accumulators mutated after the barrier", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowTumbling(100)
			.reduce((accumulator, value) => {
				accumulator.total += value.total;
				return accumulator;
			}),
	);
	const output = await collect(
		registration.transform(
			elements([
				{ value: { key: "a", total: 1 }, timestamp: 1 },
				barrier(1n),
				{ value: { key: "a", total: 2 }, timestamp: 2 },
				barrier(2n),
				{ value: { key: "a", total: 4 }, timestamp: 3 },
			]),
			context(),
		),
	);
	const totals = savedStates(output).map(
		(state) => [...state.windows.values()][0].windows.get(0).value.total,
	);
	assert.deepEqual(totals, [1, 3]);
	assert.deepEqual(records(output), [{ key: "a", total: 7 }]);
});

test("process-window state snapshots are not changed by later firings", async () => {
	const fired = new ValueStateDescriptor("fired", 0);
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowTumbling(10)
			.process({
				process(key, context, _values, output) {
					const state = context.globalState().getState(fired);
					state.update(state.value() + 1);
					output.collect(`${key}:${state.value()}`);
				},
			}),
	);
	const output = await collect(
		registration.transform(
			elements([
				{ value: { key: "a" }, timestamp: 1 },
				{ kind: "watermark", timestamp: 10 },
				barrier(1n),
				{ value: { key: "a" }, timestamp: 11 },
				{ kind: "watermark", timestamp: 30 },
				barrier(2n),
			]),
			context(),
		),
	);
	const counts = savedStates(output).map((state) =>
		[...state.globalState.entries.values()][0].values.get("fired"),
	);
	assert.deepEqual(counts, [1, 2]);
	assert.deepEqual(
		savedStates(output).map((state) => state.currentWatermark),
		[10, 30],
	);
	assert.deepEqual(records(output), ["a:1", "a:2"]);
});

test("count-window checkpoints keep the last window values in order", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy(() => "all")
			.countWindow(3, 2)
			.reduce((left, right) => left + right),
	);
	const values = Array.from({ length: 11 }, (_, index) => index + 1);
	const timestamped = (items) =>
		items.map((value) => ({ value, timestamp: value }));
	const output = await collect(
		registration.transform(
			elements([
				...timestamped(values.slice(0, 7)),
				barrier(1n),
				...timestamped(values.slice(7)),
				barrier(2n),
			]),
			context(),
		),
	);
	assert.deepEqual(
		savedStates(output).map((state) => [...state.values()]),
		[
			[{ key: "all", count: 7n, nextWindowEnd: 8n, values: [6, 7] }],
			[{ key: "all", count: 11n, nextWindowEnd: 12n, values: [10, 11] }],
		],
	);
	assert.deepEqual(records(output), [3, 9, 15, 21, 27]);

	const restored = await collect(
		registration.transform(
			elements(timestamped([12, 13])),
			context({
				restoredState: new Map([["operator:2", savedStates(output)[1]]]),
			}),
		),
	);
	assert.deepEqual(records(restored), [33]);
});

test("completed tumbling count windows release their keyed state", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.countWindow(2)
			.reduce((left, right) => ({ key: left.key, n: left.n + right.n })),
	);
	const output = await collect(
		registration.transform(
			(async function* () {
				for (let key = 0; key < 1000; key++) {
					yield { value: { key, n: 1 }, timestamp: key };
					yield { value: { key, n: 2 }, timestamp: key };
				}
				yield barrier(1n);
			})(),
			context(),
		),
	);
	assert.equal(records(output).length, 1000);
	assert.equal(savedStates(output)[0].size, 0);
});

test("large count windows preserve captured records across callbacks and restore", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy(() => "all")
			.countWindow(600)
			.reduce((left, right) => {
				left.n += right.n;
				return left;
			}),
	);
	const values = Array.from({ length: 600 }, () => ({ n: 1 }));
	const input = (async function* () {
		for (const value of values.slice(0, 599)) yield { value };
		yield barrier(1n);
		yield { value: values[599] };
		yield barrier(2n);
	})();
	const reader = registration
		.transform(input, context())
		[Symbol.asyncIterator]();
	try {
		const first = (await reader.next()).value;
		assert.ok(first.states.get("operator:2") instanceof PendingCheckpointState);
		values[0].n = 100;
		assert.equal((await reader.next()).value.value.n, 600);
		const second = (await reader.next()).value;
		const saved = (await materializeCheckpointBarrier(first)).states.get(
			"operator:2",
		);
		const after = (await materializeCheckpointBarrier(second)).states.get(
			"operator:2",
		);
		assert.equal([...saved.values()][0].values.length, 599);
		assert.ok([...saved.values()][0].values.every(({ n }) => n === 1));
		assert.equal(after.size, 0);
		const restored = await collect(
			registration.transform(
				elements([{ value: { n: 1 } }]),
				context({ restoredState: new Map([["operator:2", saved]]) }),
			),
		);
		assert.equal(records(restored)[0].n, 600);
	} finally {
		await reader.return();
	}
});

test("count windows can process uncloneable records without checkpoints", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy(() => "all")
			.countWindow(2)
			.reduce((left, right) => ({ n: left.n + right.n })),
	);
	const output = await collect(
		registration.transform(
			elements([{ value: { n: 1, callback() {} } }, { value: { n: 2 } }]),
			context(),
		),
	);
	assert.deepEqual(records(output), [{ n: 3 }]);
});

test("restored count windows batch independent records and preserve shared references", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy(() => "all")
			.countWindow(600)
			.reduce((left, right) => ({ n: left.n + right.n })),
	);
	for (const mode of ["independent", "shared", "error"]) {
		const values = Array.from({ length: 599 }, () => ({ n: 1 }));
		if (mode === "shared") values[598] = values[0];
		if (mode === "error") values[0].error = new Error("saved");
		const state = new Map([
			[
				'string:"all"',
				{ key: "all", count: 599n, nextWindowEnd: 600n, values },
			],
		]);
		const reader = registration
			.transform(
				elements([barrier(1n), { value: { n: 1 } }]),
				context({ restoredState: new Map([["operator:2", state]]) }),
			)
			[Symbol.asyncIterator]();
		try {
			const checkpoint = (await reader.next()).value;
			assert.ok(
				checkpoint.states.get("operator:2") instanceof PendingCheckpointState,
			);
			assert.equal((await reader.next()).value.value.n, 600);
			const saved = (await materializeCheckpointBarrier(checkpoint)).states.get(
				"operator:2",
			);
			const records = [...saved.values()][0].values;
			assert.equal(records[0] === records[598], mode === "shared");
		} finally {
			await reader.return();
		}
	}
});
test("tumbling count windows emit every full window over many records", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value % 3)
			.countWindow(1_000)
			.aggregate({
				createAccumulator: () => 0,
				add: (value, total) => total + value,
				getResult: (total) => total,
				merge: (left, right) => left + right,
			}),
	);
	const count = 30_000;
	const output = await collect(
		registration.transform(
			(async function* () {
				for (let value = 0; value < count; value += 1) {
					yield { value, timestamp: value };
				}
				yield barrier(1n);
			})(),
			context(),
		),
	);
	const expected = [];
	const sums = [0, 0, 0];
	const seen = [0, 0, 0];
	for (let value = 0; value < count; value += 1) {
		const key = value % 3;
		sums[key] += value;
		seen[key] += 1;
		if (seen[key] % 1_000 === 0) {
			expected.push(sums[key]);
			sums[key] = 0;
		}
	}
	assert.deepEqual(records(output), expected);
	const checkpoint = await materializeCheckpointBarrier(
		output.find((element) => element.kind === "checkpoint"),
	);
	assert.equal(checkpoint.states.get("operator:2").size, 0);
});
