import assert from "node:assert/strict";
import test from "node:test";
import { DataStream } from "../dist/stream/data-stream.js";

function harness(build) {
	const registrations = [];
	const environment = {
		nextNodeId: 2,
		addTransform(
			parentNodeId,
			name,
			transform,
			{
				parallelism = 1,
				parallelizable = false,
				rescaleState,
				inputPartitioner,
			} = {},
		) {
			registrations.push({
				parentNodeId,
				name,
				transform: (input, ...args) =>
					transform(asAsyncIterable(input), ...args),
				parallelism,
				parallelizable,
				rescaleState,
				inputPartitioner,
			});
			return this.nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
		markNodeKeyedStateful() {},
	};
	const input = new DataStream(environment, 1);
	const output = build(input);
	return { input, output, registration: registrations.at(-1) };
}

function asAsyncIterable(input) {
	if (typeof input?.[Symbol.asyncIterator] === "function") return input;
	return (async function* () {
		yield* input;
	})();
}

function context() {
	return {
		executionId: "keyed-aggregate-test",
		jobName: "keyed-aggregate-test",
		signal: new AbortController().signal,
		restoredState: new Map(),
	};
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

async function run(build, values) {
	const { registration } = harness(build);
	return collect(
		registration.transform(
			values.map((value, index) => ({ value, timestamp: index })),
			context(),
		),
	);
}

test("keyed sum, minimum, and maximum update records from their selected fields", async () => {
	const values = [
		{ key: "a", amount: 8 },
		{ key: "a", amount: 3 },
		{ key: "a", amount: 5 },
	];
	const sum = await run(
		(stream) =>
			stream
				.keyBy((value) => value.key)
				.sum(
					(value) => value.total ?? value.amount,
					(value, total) => ({ ...value, total }),
				),
		values,
	);
	assert.deepEqual(
		sum.map(({ value }) => value),
		[values[0], { ...values[1], total: 11 }, { ...values[2], total: 16 }],
	);

	const min = await run(
		(stream) =>
			stream
				.keyBy((value) => value.key)
				.min(
					(value) => value.aggregate ?? value.amount,
					(value, aggregate) => ({ ...value, aggregate }),
				),
		values,
	);
	assert.deepEqual(
		min.map(({ value }) => value.aggregate ?? value.amount),
		[8, 3, 3],
	);

	const max = await run(
		(stream) =>
			stream
				.keyBy((value) => value.key)
				.max(
					(value) => value.aggregate ?? value.amount,
					(value, aggregate) => ({ ...value, aggregate }),
				),
		values,
	);
	assert.deepEqual(
		max.map(({ value }) => value.aggregate ?? value.amount),
		[8, 8, 8],
	);

	const numbers = await run(
		(stream) => stream.keyBy((value) => value % 2).sum(),
		[1, 3, 2],
	);
	assert.deepEqual(
		numbers.map(({ value }) => value),
		[1, 4, 2],
	);
});

test("keyed reduceSync keeps running values for cached and fallback keys", async () => {
	const values = [
		{ key: 0, amount: 1 },
		{ key: 0, amount: 2 },
		{ key: 1_023, amount: 3 },
		{ key: 1_023, amount: 4 },
		{ key: 1_024, amount: 5 },
		{ key: 1_024, amount: 6 },
		{ key: -1, amount: 7 },
		{ key: -1, amount: 8 },
		{ key: 1.5, amount: 9 },
		{ key: 1.5, amount: 10 },
		{ key: "other", amount: 11 },
		{ key: "other", amount: 12 },
	];
	const output = await run(
		(stream) =>
			stream
				.keyBySync((value) => value.key)
				.reduceSync((previous, current) => ({
					...current,
					amount: previous.amount + current.amount,
				})),
		values,
	);
	assert.deepEqual(
		output.map(({ value }) => value.amount),
		[1, 3, 3, 7, 5, 11, 7, 15, 9, 19, 11, 23],
	);
});

test("keyed minBy and maxBy honor first-or-last ties and validate selector values", async () => {
	const values = [
		{ key: "a", id: "first", score: 2 },
		{ key: "a", id: "second", score: 2 },
		{ key: "a", id: "lower", score: 1 },
		{ key: "a", id: "last", score: 2 },
	];
	const minFirst = await run(
		(stream) =>
			stream.keyBy((value) => value.key).minBy((value) => value.score),
		values,
	);
	assert.deepEqual(
		minFirst.map(({ value }) => value.id),
		["first", "first", "lower", "lower"],
	);

	const minLast = await run(
		(stream) =>
			stream.keyBy((value) => value.key).minBy((value) => value.score, false),
		values,
	);
	assert.deepEqual(
		minLast.map(({ value }) => value.id),
		["first", "second", "lower", "lower"],
	);

	const maxLast = await run(
		(stream) =>
			stream.keyBy((value) => value.key).maxBy((value) => value.score, false),
		values,
	);
	assert.deepEqual(
		maxLast.map(({ value }) => value.id),
		["first", "second", "second", "last"],
	);

	await assert.rejects(
		run(
			(stream) =>
				stream
					.keyBy((value) => value.key)
					.sum(
						(value) => value.amount,
						(value, total) => ({ ...value, total }),
					),
			[
				{ key: "a", amount: 1 },
				{ key: "a", amount: "bad" },
			],
		),
		/require number selectors/u,
	);
	await assert.rejects(
		run(
			(stream) =>
				stream.keyBy((value) => value.key).maxBy((value) => value.score),
			[
				{ key: "a", score: 1 },
				{ key: "a", score: {} },
			],
		),
		/require number, string, bigint, or Date values/u,
	);
	assert.throws(
		() =>
			harness((stream) =>
				stream.keyBy((value) => value.key).sum((value) => value.amount),
			),
		/updater function/u,
	);
	assert.throws(
		() =>
			harness((stream) =>
				stream
					.keyBy((value) => value.key)
					.sum(undefined, (_value, aggregate) => aggregate),
			),
		/numeric selector/u,
	);
});
