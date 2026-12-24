import assert from "node:assert/strict";
import test from "node:test";
import {
	DataStream,
	KeyedConnectedStreams,
} from "../dist/stream/data-stream.js";
import {
	KeyedStateBackend,
	ListStateDescriptor,
} from "../dist/stream/managed-state.js";
import { toParallelCheckpointableSource } from "../dist/stream/source-api.js";
import { EventTimeSessionWindows } from "../dist/stream/window-join.js";

// More values than a call can take as spread arguments (about 125,000 with
// Node's default stack size).
const LARGE = 150_000;

function context() {
	return {
		executionId: "large-array-appends",
		jobName: "large-array-appends",
		signal: new AbortController().signal,
		restoredState: new Map(),
		operatorId: 1,
	};
}

test("list state addAll appends any number of values", () => {
	const backend = new KeyedStateBackend();
	const items = backend.getListState(new ListStateDescriptor("items"));
	backend.setCurrentKey("key");
	items.add(-1);
	items.addAll(Array.from({ length: LARGE }, (_, index) => index));
	const stored = items.get();
	assert.equal(stored.length, LARGE + 1);
	assert.equal(stored[0], -1);
	assert.equal(stored.at(-1), LARGE - 1);
});

test("a session window join merges a session that buffers many records", async () => {
	const originalProcess = KeyedConnectedStreams.prototype.process;
	let operator;
	KeyedConnectedStreams.prototype.process = function (processorOrFactory) {
		operator = processorOrFactory;
		return this.firstStream.environment.stream(3);
	};
	try {
		const environment = {
			addTwoInputTransform: () => 3,
			stream(nodeId) {
				return new DataStream(this, nodeId);
			},
		};
		new DataStream(environment, 1)
			.coGroup(new DataStream(environment, 2))
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(EventTimeSessionWindows.withGap(5))
			.apply({
				coGroup(leftValues, rightValues, output) {
					output.collect([leftValues.length, rightValues.length]);
				},
			});
	} finally {
		KeyedConnectedStreams.prototype.process = originalProcess;
	}
	const states = [];
	await operator.open({
		getMetricGroup: () => ({ counter: () => ({ inc() {} }) }),
		getMapState() {
			const values = new Map();
			states.push(values);
			return {
				get: (key) => values.get(key),
				put: (key, value) => values.set(key, value),
				remove: (key) => values.delete(key),
				entries: () => values.entries(),
				entriesWhere: (predicate) =>
					[...values].filter(([key, value]) => predicate(key, value)),
			};
		},
	});
	const timers = new Set();
	const contextAt = (timestamp) => ({
		timestamp: () => timestamp,
		currentWatermark: () => Number.NEGATIVE_INFINITY,
		timerService: () => ({
			registerEventTimeTimer: (timer) => timers.add(timer),
			deleteEventTimeTimer: (timer) => timers.delete(timer),
		}),
	});
	const ignore = { collect() {} };
	await operator.processElement1(
		{ key: "a", index: 0 },
		contextAt(100),
		ignore,
	);
	// Fill the session [100, 105) directly: buffering this many records one
	// at a time through the operator would take minutes.
	const leftBuffer = states
		.find((values) => Array.isArray(values.get(100)))
		.get(100);
	for (let index = 1; index < LARGE; index += 1) {
		leftBuffer.push({ key: "a", index });
	}
	// An earlier record moves the session start to 98, merging the buffered
	// session into a new one.
	await operator.processElement1(
		{ key: "a", index: -1 },
		contextAt(98),
		ignore,
	);
	assert.deepEqual([...timers], [104]);
	const emitted = [];
	await operator.onTimer(
		104,
		{
			...contextAt(104),
			timeDomain: "event-time",
			currentWatermark: () => Number.POSITIVE_INFINITY,
		},
		{ collect: (value) => emitted.push(value) },
	);
	assert.deepEqual(emitted, [[LARGE + 1, 0]]);
});

test("an enumerator checkpoint keeps any number of assignments in flight", async () => {
	const splits = Array.from({ length: LARGE }, (_, index) => `s${index}`);
	let enumeratorContext;
	const source = {
		boundedness: "unbounded",
		createEnumerator() {
			return {
				start(started) {
					enumeratorContext = started;
				},
				snapshotState: () => ({}),
			};
		},
		createReader() {
			return {
				addSplits() {},
				restoreState() {},
				snapshotState: () => [],
				read: () => [],
			};
		},
	};
	const sources = await toParallelCheckpointableSource(
		source,
	).createSubtaskSources(2, context(), [undefined, undefined]);
	// Checkpoint 1 never reaches reader 1, so its assignments stay in flight.
	await sources[0].snapshotState(context(), 1n);
	await Promise.all(
		splits.map((split) => enumeratorContext.assignSplit(1, split)),
	);
	const snapshot = await sources[0].snapshotState(context(), 2n);
	assert.equal(snapshot.assignmentsInFlight.length, LARGE);
	assert.equal(snapshot.assignmentsInFlight.at(-1).split, splits.at(-1));
});
