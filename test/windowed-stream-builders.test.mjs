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
