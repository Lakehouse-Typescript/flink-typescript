import assert from "node:assert/strict";
import test from "node:test";
import { ValueStateDescriptor } from "../dist/index.js";
import { DataStream } from "../dist/stream/data-stream.js";

// Builds one operator over a stub environment and returns its transform.
function operatorTransform(build) {
	const registrations = [];
	const environment = {
		nextNodeId: 2,
		addTransform(_parentNodeId, name, transform) {
			registrations.push({ name, transform });
			return this.nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
		markNodeKeyedStateful() {},
	};
	build(new DataStream(environment, 1));
	return registrations.at(-1).transform;
}

const context = {
	executionId: "operator-checkpoint-isolation",
	jobName: "operator-checkpoint-isolation",
	signal: new AbortController().signal,
	restoredState: new Map(),
	checkpointingEnabled: true,
	checkpointIntervalMs: 10,
};

const barrier = (checkpointId) => ({
	kind: "checkpoint",
	checkpointId,
	states: new Map(),
});

async function run(transform, elements) {
	const output = [];
	for await (const element of transform(
		(async function* () {
			yield* elements;
		})(),
		context,
	)) {
		output.push(element);
	}
	return output;
}

test("rich function checkpoints keep the state at their barrier", async () => {
	const totals = new ValueStateDescriptor("totals");
	const transform = operatorTransform((stream) =>
		stream.mapRich(() => ({
			open(runtime) {
				this.totals = runtime.getState(totals);
			},
			map(value) {
				const current = this.totals.value() ?? { sum: 0, values: [] };
				current.sum += value;
				current.values.push(value);
				this.totals.update(current);
				return current.sum;
			},
		})),
	);
	const output = await run(transform, [
		{ value: 1, timestamp: 1 },
		barrier(1n),
		{ value: 2, timestamp: 2 },
		barrier(2n),
		{ value: 4, timestamp: 3 },
	]);
	const saved = output
		.filter((element) => element.kind === "checkpoint")
		.map((element) => [...element.states.values()][0]);
	const totalsAt = (snapshot) =>
		[...snapshot.entries.values()][0].values.get("totals");
	assert.deepEqual(saved.map(totalsAt), [
		{ sum: 1, values: [1] },
		{ sum: 3, values: [1, 2] },
	]);
	assert.notEqual(totalsAt(saved[0]), totalsAt(saved[1]));
	assert.deepEqual(
		output.filter((element) => !("kind" in element)).map(({ value }) => value),
		[1, 3, 7],
	);
});
