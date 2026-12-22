import assert from "node:assert/strict";
import test from "node:test";
import { DataStream } from "../dist/stream/data-stream.js";
import { OutputTag } from "../dist/stream/types.js";

function harness() {
	const registrations = [];
	const environment = {
		nextNodeId: 2,
		addTransform(_parentNodeId, name, _transform, { parallelism = 1 } = {}) {
			registrations.push({ name, parallelism });
			return this.nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
		markNodeKeyedStateful() {},
	};
	return { stream: new DataStream(environment, 1), registrations };
}

const processor = {
	process(_key, _context, _values, output) {
		output.collect(1);
	},
};

test("window processors validate their lifecycle methods when building the graph", () => {
	const { stream, registrations } = harness();
	const window = stream.keyBy((value) => value).windowTumbling(10);
	const aggregate = {
		createAccumulator: () => 0,
		add: (value, accumulator) => value + accumulator,
		getResult: (accumulator) => accumulator,
		merge: (left, right) => left + right,
	};
	for (const invalid of [
		null,
		{},
		{ process: 1 },
		{ ...processor, clear: 1 },
	]) {
		assert.throws(() => window.process(invalid), TypeError);
		if (invalid !== null) {
			assert.throws(
				() => window.reduce((left, right) => left + right, invalid),
				TypeError,
			);
			assert.throws(() => window.aggregate(aggregate, invalid), TypeError);
		}
	}
	assert.equal(registrations.length, 0);
});

test("window setParallelism returns a new stream and leaves the original unchanged", () => {
	const { stream, registrations } = harness();
	const window = stream.keyBy((value) => value).windowTumbling(10);
	const parallel = window.setParallelism(2);
	assert.notEqual(parallel, window);

	// The original still has parallelism 1, as its type says, so it accepts a
	// shared processor.
	window.process(processor);
	parallel.process(() => processor);
	assert.throws(
		() => parallel.process(processor),
		/must be created by a factory/u,
	);
	assert.deepEqual(
		registrations.map(({ parallelism }) => parallelism),
		[1, 2],
	);
});

test("window setParallelism keeps lateness and the late-data tag", () => {
	const { stream, registrations } = harness();
	const late = new OutputTag("late");
	stream
		.keyBy((value) => value)
		.windowTumbling(10)
		.allowedLateness(5)
		.sideOutputLateData(late)
		.setParallelism(3)
		.reduce((left, right) => left + right);
	assert.equal(registrations[0].parallelism, 3);
	assert.match(registrations[0].name, /lateness=5; late-tag=late\]$/u);
	assert.throws(
		() => stream.windowTumbling(10).setParallelism(2),
		/Global windows require parallelism 1/u,
	);
});

test("keyed setParallelism returns a new stream and leaves the original unchanged", () => {
	const { stream, registrations } = harness();
	const keyed = stream.keyBy((value) => value);
	const parallel = keyed.setParallelism(3);
	assert.notEqual(parallel, keyed);

	// The original still has parallelism 1, as its type says, so its windows
	// accept a shared processor.
	keyed.windowTumbling(10).process(processor);
	parallel.windowTumbling(10).process(() => processor);
	assert.throws(
		() => parallel.windowTumbling(10).process(processor),
		/must be created by a factory/u,
	);
	keyed.reduce((left, right) => left + right);
	parallel.reduce((left, right) => left + right);
	keyed.countWindow(2).reduce((left, right) => left + right);
	parallel.countWindow(2).reduce((left, right) => left + right);
	parallel.keyBy((value) => `${value}`).reduce((left, right) => left + right);
	assert.deepEqual(
		registrations.map(({ parallelism }) => parallelism),
		[1, 3, 1, 3, 1, 3, 3],
	);
	assert.throws(() => keyed.setParallelism(0), RangeError);
});

test("count window setParallelism returns a new stream and leaves the original unchanged", () => {
	const { stream, registrations } = harness();
	const window = stream.keyBy((value) => value).countWindow(2);
	const parallel = window.setParallelism(2);
	assert.notEqual(parallel, window);

	window.reduce((left, right) => left + right);
	parallel.reduce((left, right) => left + right);
	parallel.aggregate({
		createAccumulator: () => 0,
		add: (value, accumulator) => accumulator + value,
		getResult: (accumulator) => accumulator,
		merge: (left, right) => left + right,
	});
	window.setParallelism(4).reduce((left, right) => left + right);
	assert.deepEqual(
		registrations.map(({ parallelism }) => parallelism),
		[1, 2, 2, 4],
	);
	assert.throws(() => window.setParallelism(0), RangeError);
});
