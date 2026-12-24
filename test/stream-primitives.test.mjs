import assert from "node:assert/strict";
import test from "node:test";
import {
	asAsyncIterable,
	mergeStreamElements,
	recordsFromElements,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
} from "../dist/stream/async-iterable.js";
import {
	keyedShuffle,
	keyPartitionForToken,
	partitionStream,
	readRoutedKey,
	roundRobinShuffle,
	validateParallelism,
	withProducerSubtask,
} from "../dist/stream/local-exchange.js";
import {
	boundedOutOfOrdernessWatermark,
	WatermarkStrategy,
} from "../dist/stream/watermarks.js";
import {
	isStreamCheckpointBarrier,
	isStreamControlElement,
	isStreamSideOutput,
	isStreamWatermark,
	OutputTag,
} from "../dist/stream/types.js";

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

const barrier = (checkpointId, states = new Map()) => ({
	kind: "checkpoint",
	checkpointId: BigInt(checkpointId),
	states,
});

function synchronousInput(elements, useFastNext = false) {
	return {
		[Symbol.asyncIterator]() {
			let index = 0;
			const iterator = {
				next() {
					return index < elements.length
						? { value: elements[index++], done: false }
						: { value: undefined, done: true };
				},
			};
			if (useFastNext) {
				iterator[STREAM_FAST_NEXT] = () =>
					index < elements.length ? elements[index++] : STREAM_FAST_NEXT_DONE;
			}
			return iterator;
		},
	};
}

test("recordsFromElements handles records, controls, and checkpoint callbacks", async () => {
	const observed = [];
	const elements = [
		{ value: "first", timestamp: 1 },
		{ kind: "watermark", timestamp: 3 },
		{ kind: "side-output", tagId: "late", value: "late", timestamp: 0 },
		barrier(1),
		{ value: "second", timestamp: undefined },
	];
	const records = await collect(
		recordsFromElements(asAsyncIterable(elements), async (checkpoint) =>
			observed.push(checkpoint.checkpointId),
		),
	);
	assert.deepEqual(records, [
		{ value: "first", timestamp: 1 },
		{ value: "second", timestamp: undefined },
	]);
	assert.deepEqual(observed, [1n]);
});

test("control element guards distinguish records, watermarks, barriers, and side outputs", () => {
	const record = { value: "row", timestamp: 1 };
	const watermark = { kind: "watermark", timestamp: 2 };
	const checkpoint = barrier(1);
	const sideOutput = {
		kind: "side-output",
		tagId: "tag",
		value: "late",
		timestamp: 0,
	};
	assert.equal(isStreamWatermark(record), false);
	assert.equal(isStreamWatermark(watermark), true);
	assert.equal(isStreamCheckpointBarrier(checkpoint), true);
	assert.equal(isStreamSideOutput(sideOutput), true);
	assert.equal(isStreamControlElement(record), false);
	assert.equal(isStreamControlElement(watermark), true);
	assert.throws(() => new OutputTag("  "), /must be non-empty/u);
	assert.equal(new OutputTag("late").id, "late");
});

test("mergeStreamElements forwards records, side outputs, and advancing minimum watermarks", async () => {
	const inputs = [
		asAsyncIterable([
			{ value: "a1", timestamp: 1 },
			{ kind: "watermark", timestamp: 5 },
			{ kind: "watermark", timestamp: 4 },
			{ kind: "side-output", tagId: "late", value: "late-a", timestamp: 0 },
			{ value: "a2", timestamp: 6 },
		]),
		asAsyncIterable([
			{ value: "b1", timestamp: 2 },
			{ kind: "watermark", timestamp: 3 },
			{ kind: "watermark", timestamp: 7 },
			{ value: "b2", timestamp: 8 },
		]),
	];
	const output = await collect(mergeStreamElements(inputs));
	assert.ok(output.some((element) => element.kind === "side-output"));
	assert.deepEqual(output.filter(isStreamWatermark), [
		{ kind: "watermark", timestamp: 3 },
		{ kind: "watermark", timestamp: 5 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);
	assert.deepEqual(
		output
			.filter((element) => "value" in element)
			.map(({ value }) => value)
			.sort(),
		["a1", "b1", "late-a", "a2", "b2"].sort(),
	);
});

test("mergeStreamElements preserves the synchronous record fast path", async () => {
	const merged = await collect(
		mergeStreamElements([
			synchronousInput(
				[
					{ value: "left-1", timestamp: 1 },
					{ value: "left-2", timestamp: 2 },
				],
				true,
			),
			synchronousInput(
				[
					{ value: "right-1", timestamp: 1 },
					{ value: "right-2", timestamp: 2 },
				],
				true,
			),
		]),
	);

	assert.deepEqual(
		merged.map(({ value }) => value),
		["left-1", "right-1", "left-2", "right-2"],
	);

	const single = await collect(
		mergeStreamElements([
			synchronousInput([
				{ value: "single-1", timestamp: undefined },
				{ value: "single-2", timestamp: undefined },
			]),
		]),
	);
	assert.deepEqual(
		single.map(({ value }) => value),
		["single-1", "single-2"],
	);

	const mixed = await collect(
		mergeStreamElements([
			synchronousInput([{ value: "record", timestamp: undefined }]),
			synchronousInput([]),
		]),
	);
	assert.deepEqual(
		mixed.map(({ value }) => value),
		["record"],
	);
});

test("mergeStreamElements updates idle status and carries terminal checkpoints", async () => {
	const statusOutput = await collect(
		mergeStreamElements([
			synchronousInput([
				{ kind: "watermark-status", status: "idle" },
				{ kind: "watermark", timestamp: 5 },
				{ kind: "watermark-status", status: "active" },
				{ kind: "watermark", timestamp: 6 },
			]),
		]),
	);
	assert.deepEqual(
		statusOutput.filter((element) => element.kind === "watermark-status"),
		[
			{ kind: "watermark-status", status: "idle" },
			{ kind: "watermark-status", status: "active" },
		],
	);
	assert.deepEqual(statusOutput.filter(isStreamWatermark), [
		{ kind: "watermark", timestamp: 5 },
		{ kind: "watermark", timestamp: 6 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);

	const terminal = { ...barrier(9), isTerminal: true };
	const checkpoints = await collect(
		mergeStreamElements([
			synchronousInput([terminal]),
			synchronousInput([terminal]),
		]),
	);
	assert.deepEqual(checkpoints.filter(isStreamCheckpointBarrier), [terminal]);
});

test("mergeStreamElements flushes idle watermarks when the last active input ends", async () => {
	let markIdleRead;
	let resumeIdle;
	const idleRead = new Promise((resolve) => {
		markIdleRead = resolve;
	});
	const resume = new Promise((resolve) => {
		resumeIdle = resolve;
	});
	async function* idleInput() {
		yield { kind: "watermark", timestamp: 10 };
		yield { kind: "watermark-status", status: "idle" };
		markIdleRead();
		await resume;
	}
	async function* activeInput() {
		yield { kind: "watermark", timestamp: 5 };
		await idleRead;
	}
	const output = [];
	for await (const element of mergeStreamElements([
		idleInput(),
		activeInput(),
	])) {
		output.push(element);
		if (element.kind === "watermark-status" && element.status === "idle")
			resumeIdle();
	}
	assert.deepEqual(output, [
		{ kind: "watermark", timestamp: 5 },
		{ kind: "watermark", timestamp: 10 },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "watermark-status", status: "active" },
		{ kind: "watermark", timestamp: Infinity },
	]);
});

test("mergeStreamElements aligns checkpoints and carries the latest per-input state", async () => {
	const output = await collect(
		mergeStreamElements([
			asAsyncIterable([
				{ value: "a1", timestamp: 1 },
				barrier(1, new Map([["source:1", { offset: 1 }]])),
				{ value: "a2", timestamp: 2 },
				barrier(2, new Map([["source:1", { offset: 2 }]])),
			]),
			asAsyncIterable([
				{ value: "b1", timestamp: 1 },
				barrier(1, new Map([["source:2", { offset: 1 }]])),
				barrier(2, new Map([["source:2", { offset: 2 }]])),
			]),
		]),
	);
	const checkpoints = output.filter(isStreamCheckpointBarrier);
	assert.deepEqual(
		checkpoints.map(({ checkpointId }) => checkpointId),
		[1n, 2n],
	);
	assert.deepEqual(
		checkpoints[1]?.states,
		new Map([
			["source:1", { offset: 2 }],
			["source:2", { offset: 2 }],
		]),
	);
});

test("mergeStreamElements rejects invalid watermarks and regressing or conflicting checkpoints", async () => {
	await assert.rejects(
		collect(
			mergeStreamElements([
				asAsyncIterable([{ kind: "watermark", timestamp: 1.5 }]),
			]),
		),
		/safe integer/u,
	);
	await assert.rejects(
		collect(mergeStreamElements([asAsyncIterable([barrier(1), barrier(1)])])),
		/after 1/u,
	);
	await assert.rejects(
		collect(
			mergeStreamElements([
				asAsyncIterable([barrier(1, new Map([["shared", 1]]))]),
				asAsyncIterable([barrier(1, new Map([["shared", 2]]))]),
			]),
		),
		/conflicting state for shared/u,
	);
	await assert.rejects(
		collect(
			mergeStreamElements([
				asAsyncIterable([barrier(1, new Map([["shared", { offset: 1 }]]))]),
				asAsyncIterable([barrier(1, new Map([["shared", { offset: 2 }]]))]),
			]),
		),
		/conflicting state for shared/u,
	);
});

test("mergeStreamElements drops a checkpoint that one input skipped", async () => {
	// A source skips a checkpoint that expired before it could emit a barrier.
	const output = await collect(
		mergeStreamElements([
			asAsyncIterable([barrier(1), barrier(2), barrier(3)]),
			asAsyncIterable([barrier(1), barrier(3)]),
		]),
	);
	assert.deepEqual(
		output.map(({ checkpointId }) => checkpointId),
		[1n, 3n],
	);
});

test("mergeStreamElements merges equal states that arrive as separate clones", async () => {
	// Worker processes deliver structured clones, so the same upstream state
	// reaches each union input as a distinct but equal object.
	const sourceState = {
		splits: [{ id: "0", offset: 7n }],
		seen: new Map([["a", new Set([1, 2])]]),
	};
	const output = await collect(
		mergeStreamElements([
			asAsyncIterable([
				barrier(1, new Map([["source:1:0", structuredClone(sourceState)]])),
			]),
			asAsyncIterable([
				barrier(1, new Map([["source:1:0", structuredClone(sourceState)]])),
			]),
		]),
	);
	const checkpoints = output.filter(isStreamCheckpointBarrier);
	assert.equal(checkpoints.length, 1);
	assert.deepEqual(
		checkpoints[0]?.states,
		new Map([["source:1:0", sourceState]]),
	);
});

test("mergeStreamElements treats completed inputs as aligned and closes after early return", async () => {
	const ended = await collect(
		mergeStreamElements([asAsyncIterable([barrier(1)]), asAsyncIterable([])]),
	);
	assert.equal(ended.filter(isStreamCheckpointBarrier).length, 1);

	let closed = 0;
	const long = {
		[Symbol.asyncIterator]() {
			return {
				next: async () => ({
					value: { value: 1, timestamp: undefined },
					done: false,
				}),
				return: () => {
					closed += 1;
					return { value: undefined, done: true };
				},
			};
		},
	};
	for await (const element of mergeStreamElements([long])) {
		assert.equal(element.value, 1);
		break;
	}
	assert.equal(closed, 1);
});

test("mergeStreamElements releases a blocked input when its peer completes", async () => {
	const blocked = (async function* () {
		yield barrier(1, new Map([["source:1", { position: 1 }]]));
		yield { value: "after-checkpoint", timestamp: undefined };
	})();
	const finishing = (async function* () {
		await new Promise((resolve) => setImmediate(resolve));
	})();

	const output = await collect(mergeStreamElements([blocked, finishing]));

	assert.deepEqual(output, [
		barrier(1, new Map([["source:1", { position: 1 }]])),
		{ value: "after-checkpoint", timestamp: undefined },
	]);
});

test("local exchange validates parallelism and partitions stable key tokens", async () => {
	assert.equal(validateParallelism(1), 1);
	for (const value of [0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
		assert.throws(() => validateParallelism(value), RangeError);
		assert.throws(() => keyPartitionForToken("key", value), RangeError);
	}
	assert.equal(
		keyPartitionForToken("customer-a", 7),
		keyPartitionForToken("customer-a", 7),
	);
	assert.ok(keyPartitionForToken("customer-a", 7) < 7);
	// A consumer that never reads routed keys can opt out of them.
	const input = asAsyncIterable([]);
	const signal = new AbortController().signal;
	assert.equal(
		keyedShuffle(input, 1, (value) => value, signal, 1, false)[0],
		input,
	);
	assert.notEqual(keyedShuffle(input, 1, (value) => value, signal)[0], input);
});

test("keyed and round-robin shuffles route records and preserve controls", async () => {
	const signal = new AbortController().signal;
	const keyed = keyedShuffle(
		asAsyncIterable([
			{ value: { key: "same", n: 1 }, timestamp: 1 },
			{ kind: "watermark", timestamp: 5 },
			{ kind: "side-output", tagId: "late", value: "late", timestamp: 0 },
			barrier(1),
			{ value: { key: "same", n: 2 }, timestamp: 2 },
		]),
		2,
		(value) => value.key,
		signal,
	);
	const keyedRows = await Promise.all(keyed.map((input) => collect(input)));
	const records = keyedRows
		.flat()
		.filter((element) => "value" in element && element.value?.key);
	assert.equal(records.length, 2);
	assert.equal(records[0]?.value.key, "same");
	assert.equal(records[1]?.value.key, "same");
	assert.deepEqual(
		keyedRows.flat().filter((element) => element.kind === "watermark"),
		[
			{ kind: "watermark", timestamp: 5 },
			{ kind: "watermark", timestamp: 5 },
		],
	);
	assert.equal(
		keyedRows.flat().filter((element) => element.kind === "checkpoint").length,
		2,
	);
	assert.equal(
		keyedRows.flat().filter((element) => element.kind === "side-output").length,
		1,
	);
	assert.deepEqual(readRoutedKey(records[0], "same"), {
		found: true,
		key: "same",
	});
	assert.deepEqual(readRoutedKey({ value: 1, timestamp: undefined }), {
		found: false,
		key: undefined,
	});

	const roundRobin = roundRobinShuffle(
		asAsyncIterable([
			{ value: "a", timestamp: undefined },
			{ value: "b", timestamp: undefined },
			{ value: "c", timestamp: undefined },
		]),
		2,
		signal,
	);
	assert.deepEqual(
		await Promise.all(roundRobin.map((input) => collect(input))),
		[
			[
				{ value: "a", timestamp: undefined },
				{ value: "c", timestamp: undefined },
			],
			[{ value: "b", timestamp: undefined }],
		],
	);
});

test("physical edge partitioners route records with Flink distribution", async () => {
	const makeInput = () =>
		mergeStreamElements(
			[0, 1].map((origin) =>
				withProducerSubtask(
					asAsyncIterable(
						Array.from({ length: 4 }, (_, sequence) => ({
							value: { origin, sequence },
							timestamp: undefined,
						})),
					),
					40,
					2,
					origin,
				),
			),
		);
	const route = async (kind, downstreamParallelism) => {
		const outputs = partitionStream(
			makeInput(),
			kind,
			2,
			downstreamParallelism,
			new AbortController().signal,
		);
		return Promise.all(outputs.map((input) => collect(input)));
	};

	const rescaled = await route({ kind: "rescale" }, 4);
	assert.deepEqual(
		rescaled.map((records) => records.map(({ value }) => value.origin).sort()),
		[
			[0, 0],
			[0, 0],
			[1, 1],
			[1, 1],
		],
	);

	const forwarded = await route({ kind: "forward" }, 2);
	assert.deepEqual(
		forwarded.map((records) => records.map(({ value }) => value.origin)),
		[
			[0, 0, 0, 0],
			[1, 1, 1, 1],
		],
	);

	const globallyRouted = await route({ kind: "global" }, 3);
	assert.equal(globallyRouted[0]?.length, 8);
	assert.deepEqual(globallyRouted.slice(1), [[], []]);

	const rebalanced = await route({ kind: "rebalance" }, 2);
	assert.deepEqual(
		rebalanced.map((records) => records.length),
		[4, 4],
	);

	const shuffled = await route({ kind: "shuffle" }, 3);
	assert.equal(shuffled.flat().length, 8);

	const custom = await route(
		{
			kind: "custom",
			selectKey: (value) => value.sequence,
			partition: async (key, count) => (key + 1) % count,
		},
		3,
	);
	assert.deepEqual(
		custom.map((records) => records.map(({ value }) => value.sequence).sort()),
		[
			[2, 2],
			[0, 0, 3, 3],
			[1, 1],
		],
	);

	const badPartition = partitionStream(
		makeInput(),
		{
			kind: "custom",
			selectKey: (value) => value.sequence,
			partition: () => 3,
		},
		2,
		3,
		new AbortController().signal,
	);
	await assert.rejects(
		collect(mergeStreamElements(badPartition)),
		/Custom partitioner returned 3/u,
	);

	const mismatchedForward = partitionStream(
		makeInput(),
		{ kind: "forward" },
		2,
		3,
		new AbortController().signal,
	);
	await assert.rejects(
		collect(mergeStreamElements(mismatchedForward)),
		/matching upstream and downstream parallelism/u,
	);

	const singleInput = asAsyncIterable([{ value: 1, timestamp: undefined }]);
	assert.equal(
		partitionStream(
			singleInput,
			{ kind: "rebalance" },
			1,
			1,
			new AbortController().signal,
		)[0],
		singleInput,
	);
	assert.equal(
		partitionStream(
			singleInput,
			{ kind: "shuffle" },
			1,
			1,
			new AbortController().signal,
		)[0],
		singleInput,
	);
	assert.equal(
		partitionStream(
			singleInput,
			{ kind: "global" },
			1,
			1,
			new AbortController().signal,
		)[0],
		singleInput,
	);
	assert.equal(
		roundRobinShuffle(singleInput, 1, new AbortController().signal)[0],
		singleInput,
	);
	assert.throws(
		() => withProducerSubtask(singleInput, 9, 2, 2),
		/outside its parallelism/u,
	);

	const downscaledInput = mergeStreamElements(
		[0, 1, 2, 3].map((origin) =>
			withProducerSubtask(
				asAsyncIterable([{ value: { origin }, timestamp: undefined }]),
				41,
				4,
				origin,
			),
		),
	);
	const downscaled = await Promise.all(
		partitionStream(
			downscaledInput,
			{ kind: "rescale" },
			4,
			2,
			new AbortController().signal,
		).map((input) => collect(input)),
	);
	assert.deepEqual(
		downscaled.map((records) =>
			records.map(({ value }) => value.origin).sort(),
		),
		[
			[0, 1],
			[2, 3],
		],
	);

	const untaggedRescale = await Promise.all(
		partitionStream(
			asAsyncIterable([{ value: "fallback", timestamp: undefined }]),
			{ kind: "rescale" },
			4,
			2,
			new AbortController().signal,
		).map((input) => collect(input)),
	);
	assert.deepEqual(
		untaggedRescale.map((records) => records.length),
		[1, 0],
	);

	const sharedRecord = { value: "shared", timestamp: undefined };
	const firstProducer = await collect(
		withProducerSubtask(asAsyncIterable([sharedRecord]), 50, 2, 0),
	);
	const secondProducer = await collect(
		withProducerSubtask(asAsyncIterable([sharedRecord]), 51, 2, 1),
	);
	assert.notEqual(firstProducer[0], secondProducer[0]);
	const isolatedForward = await Promise.all(
		partitionStream(
			mergeStreamElements([
				asAsyncIterable(firstProducer),
				asAsyncIterable(secondProducer),
			]),
			{ kind: "forward" },
			2,
			2,
			new AbortController().signal,
		).map((input) => collect(input)),
	);
	assert.deepEqual(
		isolatedForward.map((records) => records.length),
		[1, 1],
	);
});

test("local exchange applies queue backpressure and closes early readers", async () => {
	let produced = 0;
	const recordCount = 10_000;
	const input = (async function* () {
		for (let index = 0; index < recordCount; index += 1) {
			produced += 1;
			yield { value: index, timestamp: index };
		}
	})();
	const controller = new AbortController();
	const [left, right] = roundRobinShuffle(input, 2, controller.signal);
	const leftIterator = left[Symbol.asyncIterator]();
	const rightIterator = right[Symbol.asyncIterator]();

	assert.deepEqual(await leftIterator.next(), {
		value: { value: 0, timestamp: 0 },
		done: false,
	});
	await new Promise((resolve) => setTimeout(resolve, 5));
	assert.ok(produced < recordCount);
	await Promise.all([leftIterator.return(), rightIterator.return()]);
});

test("local exchange reports producer failures to every subtask queue", async () => {
	const failure = new Error("exchange input failed");
	const input = (async function* () {
		yield { value: "first", timestamp: 1 };
		yield { value: "second", timestamp: 2 };
		throw failure;
	})();
	const [left, right] = roundRobinShuffle(
		input,
		2,
		new AbortController().signal,
	);
	const collectResult = async (stream) => {
		const values = [];
		try {
			for await (const value of stream) values.push(value);
			return { values };
		} catch (error) {
			return { values, error };
		}
	};
	const results = await Promise.all([
		collectResult(left),
		collectResult(right),
	]);

	assert.deepEqual(
		results.map(({ values }) => values.map(({ value }) => value)),
		[["first"], ["second"]],
	);
	assert.ok(results.every(({ error }) => error === failure));
});

test("local exchange observes cancellation during listener registration", async () => {
	const reason = new Error("exchange cancelled while starting");
	const signal = {
		aborted: false,
		reason,
		addEventListener(_type, listener) {
			this.aborted = true;
			listener();
		},
		removeEventListener() {},
	};
	const readers = roundRobinShuffle(
		asAsyncIterable([{ value: 1, timestamp: undefined }]),
		2,
		signal,
	);
	const results = await Promise.all(
		readers.map(async (reader) => {
			try {
				await collect(reader);
				return { error: undefined };
			} catch (error) {
				return { error };
			}
		}),
	);

	assert.ok(results.every(({ error }) => error === reason));
});

test("watermark strategies validate bounds and clamp underflow", () => {
	assert.equal(
		WatermarkStrategy.forMonotonousTimestamps().maxOutOfOrdernessMs,
		0,
	);
	assert.equal(
		WatermarkStrategy.forBoundedOutOfOrderness(3).maxOutOfOrdernessMs,
		3,
	);
	for (const value of [-1, 1.1, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
		assert.throws(
			() => WatermarkStrategy.forBoundedOutOfOrderness(value),
			RangeError,
		);
	}
	assert.equal(boundedOutOfOrdernessWatermark(10, 2), 7);
	assert.equal(
		boundedOutOfOrdernessWatermark(Number.MIN_SAFE_INTEGER, 1),
		Number.MIN_SAFE_INTEGER,
	);
});
