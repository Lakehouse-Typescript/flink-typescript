import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/stream/execution-environment.js";
import { MetricRegistry } from "../dist/stream/metrics.js";

function sourceNode(environment, stream) {
	stream.sinkTo({
		async write() {
			return undefined;
		},
	});
	return environment.graph.executionGraph().nodes[0];
}

function sequenceState(splitFrom, splitTo, nextValue, completed = []) {
	return { version: 1, splitFrom, splitTo, nextValue, completed };
}

async function drain(input) {
	for await (const _value of input) {
	}
}

test("sequence sources validate bounds and redistribute completed ranges", async () => {
	assert.throws(
		() => new StreamExecutionEnvironment().fromSequence(1, 2n),
		/bounds must be bigints/u,
	);
	assert.throws(
		() => new StreamExecutionEnvironment().fromSequence(2n, 1n),
		/from.*<=.*to/u,
	);
	assert.throws(
		() => new StreamExecutionEnvironment().fromSequence(-(1n << 63n) - 1n, 0n),
		/signed 64-bit/u,
	);

	const environment = new StreamExecutionEnvironment();
	const source = environment.fromSequence(1n, 9n).setParallelism(2);
	const node = sourceNode(environment, source);
	const completed = [
		{ from: 1n, to: 1n },
		{ from: 2n, to: 2n },
		{ from: 3n, to: 4n },
	];
	const state = await node.rescaleState({
		states: new Map([
			[0, sequenceState(1n, 5n, 3n, completed)],
			[1, sequenceState(6n, 9n, 8n, completed)],
		]),
		oldParallelism: 2,
		newParallelism: 3,
	});
	assert.deepEqual([...state.keys()], [0, 1, 2]);
	assert.deepEqual(
		[...state.values()].map(
			({ splitFrom, splitTo, nextValue, completed: ranges }) => ({
				splitFrom,
				splitTo,
				nextValue,
				ranges,
			}),
		),
		[
			{
				splitFrom: 1n,
				splitTo: 3n,
				nextValue: 1n,
				ranges: [
					{ from: 1n, to: 4n },
					{ from: 6n, to: 7n },
				],
			},
			{
				splitFrom: 4n,
				splitTo: 6n,
				nextValue: 4n,
				ranges: [
					{ from: 1n, to: 4n },
					{ from: 6n, to: 7n },
				],
			},
			{
				splitFrom: 7n,
				splitTo: 9n,
				nextValue: 7n,
				ranges: [
					{ from: 1n, to: 4n },
					{ from: 6n, to: 7n },
				],
			},
		],
	);

	await assert.rejects(
		node.rescaleState({
			states: new Map(),
			oldParallelism: 2,
			newParallelism: 3,
		}),
		/every reader/u,
	);
	await assert.rejects(
		node.rescaleState({
			states: new Map([
				[0, sequenceState(1n, 5n, 2n)],
				[1, sequenceState(6n, 9n, 7n, [{ from: 1n, to: 1n }])],
			]),
			oldParallelism: 2,
			newParallelism: 2,
		}),
		/inconsistent completed ranges/u,
	);
	await assert.rejects(
		node.rescaleState({
			states: new Map([
				[0, sequenceState(1n, 5n, 0n)],
				[1, sequenceState(6n, 9n, 7n)],
			]),
			oldParallelism: 2,
			newParallelism: 2,
		}),
		/Invalid restored sequence source checkpoint/u,
	);
	await assert.rejects(
		node.rescaleState({
			states: new Map([
				[0, "not a sequence checkpoint"],
				[1, sequenceState(6n, 9n, 7n)],
			]),
			oldParallelism: 2,
			newParallelism: 2,
		}),
		/Invalid restored sequence source checkpoint/u,
	);
	await assert.rejects(
		node.rescaleState({
			states: new Map([
				[undefined, sequenceState(1n, 9n, 1n)],
				[1, sequenceState(1n, 9n, 1n)],
			]),
			oldParallelism: 2,
			newParallelism: 2,
		}),
		/invalid reader index/u,
	);
	const fromMissingCheckpoint = await node.rescaleState({
		states: new Map([[undefined, undefined]]),
		oldParallelism: 1,
		newParallelism: 2,
	});
	assert.deepEqual(
		[...fromMissingCheckpoint.values()].map(({ splitFrom, splitTo }) => ({
			splitFrom,
			splitTo,
		})),
		[
			{ splitFrom: 1n, splitTo: 5n },
			{ splitFrom: 6n, splitTo: 9n },
		],
	);
});

test("parallel sequence readers emit non-overlapping inclusive ranges, including idle readers", async () => {
	const environment = new StreamExecutionEnvironment();
	const values = [];
	environment
		.fromSequence(-2n, 2n)
		.setParallelism(8)
		.forEach((value) => {
			values.push(value);
		});
	await environment.execute("parallel-sequence-source");
	assert.deepEqual(
		values.sort((left, right) => (left < right ? -1 : 1)),
		[-2n, -1n, 0n, 1n, 2n],
	);
});

test("collection sources redistribute reader positions and merged completion models", async () => {
	const environment = new StreamExecutionEnvironment();
	const source = environment
		.fromCollection(["a", "b", "c", "d"])
		.setParallelism(2);
	const node = sourceNode(environment, source);
	const progress = { parallelism: 2, positions: [1, 2] };
	const widerProgress = { parallelism: 3, positions: [0, 2, 1] };
	const state = await node.rescaleState({
		states: new Map([
			[0, { version: 2, position: 2, completed: [progress, widerProgress] }],
			[
				1,
				{
					version: 2,
					position: 1,
					completed: [
						{ parallelism: 2, positions: [0, 1] },
						{ parallelism: 3, positions: [1, 0, 2] },
					],
				},
			],
		]),
		oldParallelism: 2,
		newParallelism: 3,
	});
	assert.deepEqual([...state.keys()], [0, 1, 2]);
	assert.deepEqual(
		[...state.values()].map(({ version, position, completed }) => ({
			version,
			position,
			completed,
		})),
		[
			{
				version: 2,
				position: 0,
				completed: [
					{ parallelism: 2, positions: [2, 2] },
					{ parallelism: 3, positions: [1, 2, 2] },
				],
			},
			{
				version: 2,
				position: 0,
				completed: [
					{ parallelism: 2, positions: [2, 2] },
					{ parallelism: 3, positions: [1, 2, 2] },
				],
			},
			{
				version: 2,
				position: 0,
				completed: [
					{ parallelism: 2, positions: [2, 2] },
					{ parallelism: 3, positions: [1, 2, 2] },
				],
			},
		],
	);

	await assert.rejects(
		node.rescaleState({
			states: new Map(),
			oldParallelism: 2,
			newParallelism: 3,
		}),
		/every reader/u,
	);
	await assert.rejects(
		node.rescaleState({
			states: new Map([
				[0, { version: 2, position: -1, completed: [] }],
				[1, { version: 2, position: 0, completed: [] }],
			]),
			oldParallelism: 2,
			newParallelism: 3,
		}),
		/Invalid restored collection source checkpoint/u,
	);
	await assert.rejects(
		node.rescaleState({
			states: new Map([
				[
					0,
					{
						version: 2,
						position: 0,
						completed: [{ parallelism: 2, positions: [0] }],
					},
				],
				[1, { version: 2, position: 0, completed: [] }],
			]),
			oldParallelism: 2,
			newParallelism: 3,
		}),
		/reader positions/u,
	);
	await assert.rejects(
		node.rescaleState({
			states: new Map([
				[
					0,
					{
						version: 2,
						position: 0,
						completed: [{ parallelism: 2, positions: [0, -1] }],
					},
				],
				[1, { version: 2, position: 0, completed: [] }],
			]),
			oldParallelism: 2,
			newParallelism: 3,
		}),
		/reader position/u,
	);
	await assert.rejects(
		node.rescaleState({
			states: new Map([
				[undefined, { version: 2, position: 0, completed: [] }],
				[1, { version: 2, position: 0, completed: [] }],
			]),
			oldParallelism: 2,
			newParallelism: 3,
		}),
		/invalid reader index/u,
	);
	await assert.rejects(
		node.rescaleState({
			states: new Map([
				[0, "not a collection checkpoint"],
				[1, { version: 2, position: 0, completed: [] }],
			]),
			oldParallelism: 2,
			newParallelism: 3,
		}),
		/Invalid restored collection source checkpoint/u,
	);

	const singleReaderEnvironment = new StreamExecutionEnvironment();
	const singleReaderSource = singleReaderEnvironment.fromCollection(["a", "b"]);
	const singleReaderNode = sourceNode(
		singleReaderEnvironment,
		singleReaderSource,
	);
	const singleReaderState = await singleReaderNode.rescaleState({
		states: new Map([[undefined, { version: 2, position: 1, completed: [] }]]),
		oldParallelism: 1,
		newParallelism: 2,
	});
	assert.deepEqual([...singleReaderState.keys()], [0, 1]);
});

test("parallel collection source partitions values across readers", async () => {
	const environment = new StreamExecutionEnvironment();
	const values = [];
	environment
		.fromCollection(["a", "b", "c", "d", "e"])
		.setParallelism(3)
		.forEach((value) => {
			values.push(value);
		});
	await environment.execute("parallel-collection-source");
	assert.deepEqual(values.sort(), ["a", "b", "c", "d", "e"]);
});

test("collection source rescaling rejects a single-use iterable", async () => {
	const environment = new StreamExecutionEnvironment();
	const source = environment.fromCollection(
		(function* () {
			yield "one";
			yield "two";
		})(),
	);
	const node = sourceNode(environment, source);
	await assert.rejects(
		node.rescaleState({
			states: new Map(),
			oldParallelism: 1,
			newParallelism: 2,
		}),
		/repeatable iterable/u,
	);
});

test("collection source rejects exhausted safe integer indexes while splitting and reading", async () => {
	const assertIndexFailure = async (failureOccurrence) => {
		const environment = new StreamExecutionEnvironment();
		const source = environment.fromCollection(["value"]);
		const node = sourceNode(environment, source);
		const metricGroup = new MetricRegistry().rootGroup;
		const context = {
			executionId: "collection-index-test",
			jobName: "collection-index-test",
			signal: new AbortController().signal,
			restoredState: new Map([
				["source:1:0", { version: 2, position: 0, completed: [] }],
			]),
			metricGroup,
			checkpointingEnabled: false,
		};
		const originalIsSafeInteger = Number.isSafeInteger;
		let zeroIndexChecks = 0;
		Number.isSafeInteger = (value) => {
			if (value === 0) {
				zeroIndexChecks += 1;
				if (zeroIndexChecks === failureOccurrence) return false;
			}
			return originalIsSafeInteger(value);
		};
		try {
			await assert.rejects(
				drain(node.create([], context)),
				/Collection source exceeds safe integer indexing/u,
			);
		} finally {
			Number.isSafeInteger = originalIsSafeInteger;
		}
	};

	await assertIndexFailure(1);
	await assertIndexFailure(3);
});
