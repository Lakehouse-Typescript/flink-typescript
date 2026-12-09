import assert from "node:assert/strict";
import test from "node:test";
import { collectSink, StreamExecutionEnvironment } from "../dist/index.js";

const values = (records) => records.map(({ value }) => value);

test("a sink reads only results of jobs its own environment ran", async () => {
	const first = new StreamExecutionEnvironment();
	const numbers = first.fromElements(1, 2, 3).sinkTo(collectSink());
	const second = new StreamExecutionEnvironment();
	const letters = second.fromElements("x", "y").sinkTo(collectSink());
	// Both sinks have the same id and name in their own environments.
	assert.equal(numbers.id, letters.id);
	assert.equal(numbers.name, letters.name);

	const secondResult = await second.execute("letters");
	assert.deepEqual(values(letters.valueFrom(secondResult)), ["x", "y"]);
	assert.throws(
		() => numbers.valueFrom(secondResult),
		/Sink Collect Sink belongs to another execution environment than job letters/u,
	);

	const running = first.submit("numbers");
	const firstResult = await running.completion;
	assert.deepEqual(values(numbers.valueFrom(firstResult)), [1, 2, 3]);
	assert.throws(() => letters.valueFrom(firstResult), /another execution/u);
});

test("results without a known environment match sinks by id and name", async () => {
	const environment = new StreamExecutionEnvironment();
	const collected = environment.fromElements(1, 2).sinkTo(collectSink());
	const result = await environment.execute("detached");
	// A result sent back by a worker process arrives as a structured clone.
	const cloned = structuredClone({ ...result, metrics: [] });
	assert.deepEqual(values(collected.valueFrom(cloned)), [1, 2]);

	const other = new StreamExecutionEnvironment();
	const renamed = other.fromElements(1).sinkTo(collectSink(), "Renamed");
	assert.equal(renamed.id, collected.id);
	assert.throws(() => renamed.valueFrom(cloned), /Sink Renamed has no value/u);
});

test("forEach sinks return the number of records each writer handled", async () => {
	const environment = new StreamExecutionEnvironment();
	const numbers = environment.fromElements(1, 2, 3, 4, 5);
	const single = numbers.forEach(() => {});
	const keyedSingle = numbers
		.keyBy((value) => value % 2)
		.forEach(() => {}, "keyed single");
	const keyedParallel = numbers
		.keyBy((value) => value % 2)
		.setParallelism(2)
		.forEach(() => {}, "keyed parallel");

	const result = await environment.execute("for-each-counts");
	assert.equal(single.valueFrom(result), 5);
	assert.equal(keyedSingle.valueFrom(result), 5);
	const counts = keyedParallel.valueFrom(result);
	assert.ok(Array.isArray(counts));
	assert.equal(counts.length, 2);
	assert.equal(
		counts.reduce((total, count) => total + count, 0),
		5,
	);
});
