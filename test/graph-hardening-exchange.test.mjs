import assert from "node:assert/strict";
import test from "node:test";
import {
	keyedShuffle,
	partitionStream,
	readRoutedKey,
	withProducerSubtask,
	workerBroadcast,
} from "../dist/stream/local-exchange.js";
import {
	mergeStreamElements,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_NO_FALLBACK,
	STREAM_FAST_NEXT_READERS,
	STREAM_FAST_NEXT_RECORDS_ONLY,
} from "../dist/stream/async-iterable.js";
import { withRoutedKey } from "../dist/stream/routed-key.js";

const row = (value) => ({ value, timestamp: undefined });

async function* plainInput(elements) {
	yield* elements;
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

async function collectValues(outputs) {
	const collected = await Promise.all(outputs.map(collect));
	return collected.map((elements) => elements.map((element) => element.value));
}

/** Runs `run` and fails if a promise rejects without a handler meanwhile. */
async function withoutUnhandledRejections(run) {
	const unhandled = [];
	const onUnhandled = (reason) => unhandled.push(reason);
	process.on("unhandledRejection", onUnhandled);
	try {
		await run();
		await new Promise((resolve) => setImmediate(resolve));
		await new Promise((resolve) => setImmediate(resolve));
	} finally {
		process.off("unhandledRejection", onUnhandled);
	}
	assert.deepEqual(
		unhandled.map((reason) => reason?.message ?? reason),
		[],
	);
}

/** A records-only input that exposes one direct reader per source subtask. */
function directReaderInput(subtaskValues, prefetchedValues) {
	const positions = subtaskValues.map(() => 0);
	const prefetched = [...prefetchedValues];
	const readers = subtaskValues.map((values, index) => () => {
		const position = positions[index];
		if (position === values.length) return STREAM_FAST_NEXT_DONE;
		positions[index] = position + 1;
		return row(values[position]);
	});
	const iterator = {
		[STREAM_FAST_NEXT_NO_FALLBACK]: true,
		[STREAM_FAST_NEXT_READERS]: {
			readers,
			nextIndex: 0,
			prefetchedCount: prefetched.filter((value) => value !== undefined).length,
			takePrefetched(index) {
				const value = prefetched[index];
				prefetched[index] = undefined;
				return value === undefined ? undefined : row(value);
			},
		},
		next() {
			throw new Error("A direct reader input is read through its readers");
		},
		async return() {
			return { value: undefined, done: true };
		},
	};
	return { [Symbol.asyncIterator]: () => iterator };
}

/** A records-only input that turns on its no-fallback flag once it opens. */
function fastRecordInput(values) {
	let opened = false;
	let position = 0;
	const iterator = {
		get [STREAM_FAST_NEXT_NO_FALLBACK]() {
			return opened;
		},
		[STREAM_FAST_NEXT]() {
			opened = true;
			if (position === values.length) return STREAM_FAST_NEXT_DONE;
			return row(values[position++]);
		},
		next() {
			throw new Error("A fast record input is read through its fast path");
		},
		async return() {
			return { value: undefined, done: true };
		},
	};
	return { [Symbol.asyncIterator]: () => iterator };
}

function keyedPartitioner(selectKey) {
	return { kind: "keyed", selectKey, maxParallelism: 128 };
}

function sorted(partitions) {
	return partitions.map((values) =>
		[...values].sort((left, right) => left.id - right.id),
	);
}

const keyedValues = Array.from({ length: 48 }, (_, id) => ({
	id,
	key: id % 3 === 0 ? `key-${id % 7}` : id % 11,
}));

test("keyed exchanges route fast and direct-reader inputs like plain inputs", async () => {
	const signal = new AbortController().signal;
	const partition = (input, selectKey = (value) => value.key) =>
		partitionStream(input, keyedPartitioner(selectKey), 1, 4, signal);
	const expected = sorted(
		await collectValues(partition(plainInput(keyedValues.map(row)))),
	);

	const fast = partition(fastRecordInput(keyedValues));
	assert.deepEqual(sorted(await collectValues(fast)), expected);
	assert.equal(
		fast[0][Symbol.asyncIterator]()[STREAM_FAST_NEXT_RECORDS_ONLY],
		true,
	);

	const subtaskValues = [[], [], []];
	keyedValues.slice(3).forEach((value, index) => {
		subtaskValues[index % 3].push(value);
	});
	const direct = partition(
		directReaderInput(subtaskValues, keyedValues.slice(0, 3)),
		(value) => Promise.resolve(value.key),
	);
	assert.deepEqual(sorted(await collectValues(direct)), expected);
});

test("keyed exchanges reject a direct reader that returns no record", async () => {
	const input = directReaderInput([[]], []);
	input[Symbol.asyncIterator]()[STREAM_FAST_NEXT_READERS].readers[0] = () =>
		undefined;
	const [first] = partitionStream(
		input,
		keyedPartitioner((value) => value.key),
		1,
		2,
		new AbortController().signal,
	);
	await assert.rejects(collect(first), /returned no record/u);
});

test("keyed exchanges drain four direct readers after prefetched records", async () => {
	const values = Array.from({ length: 8 }, (_, id) => ({
		id,
		key: `key-${id % 3}`,
	}));
	const outputs = partitionStream(
		directReaderInput(
			[[], [values[4], values[7]], [values[5]], [values[6]]],
			values.slice(0, 4),
		),
		keyedPartitioner((value) => value.key),
		4,
		3,
		new AbortController().signal,
	);
	const records = (await Promise.all(outputs.map(collect))).flat();

	assert.deepEqual(
		records
			.map((record) => record.value.id)
			.sort((left, right) => left - right),
		values.map((value) => value.id),
	);
});

test("keyed shuffles attach the routed key on every path", async () => {
	const signal = new AbortController().signal;
	const values = keyedValues.slice(0, 12);
	for (const input of [plainInput(values.map(row)), fastRecordInput(values)]) {
		const outputs = keyedShuffle(input, 3, (value) => value.key, signal, 128);
		const records = (await Promise.all(outputs.map(collect))).flat();
		assert.equal(records.length, values.length);
		for (const record of records) {
			assert.deepEqual(readRoutedKey(record), {
				found: true,
				key: record.value.key,
			});
		}
	}
	const [single] = keyedShuffle(
		plainInput([row({ key: "a" }), { kind: "watermark", timestamp: 1 }]),
		1,
		async (value) => value.key,
		signal,
		1,
		true,
	);
	const [record, watermark] = await collect(single);
	assert.deepEqual(readRoutedKey(record), { found: true, key: "a" });
	assert.equal(watermark.kind, "watermark");
});

test("keyed shuffles replace the routed key of an earlier shuffle at any parallelism", async () => {
	const signal = new AbortController().signal;
	// A keyed filter passes on the records of its own keyed shuffle unchanged,
	// so they reach the next shuffle with the key the first one selected.
	const stale = withRoutedKey(row({ id: "o1", customer: "c1" }), "o1");
	for (const parallelism of [1, 3]) {
		const outputs = keyedShuffle(
			plainInput([stale, { kind: "watermark", timestamp: 1 }]),
			parallelism,
			(value) => value.customer,
			signal,
			128,
		);
		const elements = (await Promise.all(outputs.map(collect))).flat();
		const [record] = elements.filter((element) => !("kind" in element));
		assert.notEqual(record, stale);
		assert.deepEqual(record, stale);
		assert.deepEqual(readRoutedKey(record), { found: true, key: "c1" });
	}
	assert.deepEqual(readRoutedKey(stale), { found: true, key: "o1" });
});

test("a single keyed subtask tags records synchronously on its fast path", async () => {
	const signal = new AbortController().signal;
	const [single] = keyedShuffle(
		fastRecordInput([{ key: "a" }, { key: "b" }]),
		1,
		(value) => value.key,
		signal,
	);
	const iterator = single[Symbol.asyncIterator]();
	const fastNext = iterator[STREAM_FAST_NEXT];
	assert.deepEqual(readRoutedKey(fastNext()), { found: true, key: "a" });
	assert.deepEqual(readRoutedKey(fastNext()), { found: true, key: "b" });
	assert.equal(fastNext(), STREAM_FAST_NEXT_DONE);
	await iterator.return();
});

test("a single keyed subtask tags the records of an abort-safe exchange", async () => {
	const signal = new AbortController().signal;
	// Exchange outputs observe the abort themselves.
	const [first, second] = partitionStream(
		plainInput([row({ key: "a" }), row({ key: "b" })]),
		{ kind: "rebalance" },
		1,
		2,
		signal,
	);
	const [single] = keyedShuffle(first, 1, (value) => value.key, signal);
	const [records, rest] = await Promise.all([collect(single), collect(second)]);
	assert.equal(records.length + rest.length, 2);
	for (const record of records) {
		assert.deepEqual(readRoutedKey(record), {
			found: true,
			key: record.value.key,
		});
	}
});

test("routed keys stay off record copies but follow broadcast copies", async () => {
	const signal = new AbortController().signal;
	const [routed] = await collect(
		keyedShuffle(
			plainInput([row({ key: "a" })]),
			1,
			(value) => value.key,
			signal,
			1,
			true,
		)[0],
	);
	assert.deepEqual(routed, row({ key: "a" }));
	assert.deepEqual(Object.keys(routed), ["value", "timestamp"]);
	assert.deepEqual(readRoutedKey({ ...routed, value: "mapped" }), {
		found: false,
		key: undefined,
	});
	assert.deepEqual(readRoutedKey(structuredClone(routed)), {
		found: false,
		key: undefined,
	});

	const copies = (
		await Promise.all(
			partitionStream(
				plainInput([routed, row("untagged")]),
				{ kind: "broadcast" },
				1,
				2,
				signal,
			).map(collect),
		)
	).flat();
	assert.equal(copies.length, 4);
	// Each consumer gets a record of its own, and a copy keeps the key.
	const taggedCopies = copies.filter((copy) => copy.value !== "untagged");
	assert.equal(new Set(taggedCopies).size, 2);
	assert.ok(taggedCopies.some((copy) => copy !== routed));
	for (const copy of copies) {
		const tagged = copy.value !== "untagged";
		assert.deepEqual(
			readRoutedKey(copy),
			tagged ? { found: true, key: "a" } : { found: false, key: undefined },
		);
	}
});

/** Records from two producer subtasks of operator 5, tagged as such. */
function producerRecords(count) {
	return [0, 1].map((subtaskIndex) =>
		withProducerSubtask(
			plainInput(
				Array.from({ length: count }, (_, sequence) =>
					row({ subtaskIndex, sequence }),
				),
			),
			5,
			2,
			subtaskIndex,
		),
	);
}

function targetsByRecord(partitions) {
	const targets = new Map();
	partitions.forEach((values, target) => {
		for (const value of values) {
			targets.set(`${value.subtaskIndex ?? "-"}:${value.sequence}`, target);
		}
	});
	return targets;
}

test("rebalance cycles the targets separately for each producer subtask", async () => {
	const signal = new AbortController().signal;
	const tagged = partitionStream(
		mergeStreamElements(producerRecords(7)),
		{ kind: "rebalance" },
		2,
		3,
		signal,
	);
	const targets = targetsByRecord(await collectValues(tagged));
	for (const subtaskIndex of [0, 1]) {
		for (let sequence = 0; sequence < 7; sequence += 1) {
			assert.equal(targets.get(`${subtaskIndex}:${sequence}`), sequence % 3);
		}
	}

	// Records without a tag for the upstream parallelism share one counter.
	const [mismatched] = await collect(
		withProducerSubtask(plainInput([row({ sequence: 1 })]), 9, 4, 3),
	);
	const untagged = partitionStream(
		plainInput([row({ sequence: 0 }), mismatched, row({ sequence: 2 })]),
		{ kind: "rebalance" },
		2,
		2,
		signal,
	);
	const untaggedTargets = targetsByRecord(await collectValues(untagged));
	assert.deepEqual(
		[0, 1, 2].map((sequence) => untaggedTargets.get(`-:${sequence}`)),
		[0, 1, 0],
	);
});

test("rescale keeps each producer subtask within its target range", async () => {
	const signal = new AbortController().signal;
	const widened = targetsByRecord(
		await collectValues(
			partitionStream(
				mergeStreamElements(producerRecords(4)),
				{ kind: "rescale" },
				2,
				4,
				signal,
			),
		),
	);
	assert.deepEqual(
		[0, 1, 2, 3].map((sequence) => widened.get(`0:${sequence}`)),
		[0, 1, 0, 1],
	);
	assert.deepEqual(
		[0, 1, 2, 3].map((sequence) => widened.get(`1:${sequence}`)),
		[2, 3, 2, 3],
	);

	const narrowed = targetsByRecord(
		await collectValues(
			partitionStream(
				mergeStreamElements(producerRecords(2)),
				{ kind: "rescale" },
				2,
				1,
				signal,
			),
		),
	);
	assert.deepEqual([...new Set(narrowed.values())], [0]);
});

test("forward routes each producer subtask to the same target subtask", async () => {
	const signal = new AbortController().signal;
	const forwarded = targetsByRecord(
		await collectValues(
			partitionStream(
				mergeStreamElements(producerRecords(3)),
				{ kind: "forward" },
				2,
				2,
				signal,
			),
		),
	);
	for (const [record, target] of forwarded) {
		assert.equal(target, Number(record.split(":")[0]));
	}
	const [mismatched] = partitionStream(
		plainInput([row({ sequence: 0 })]),
		{ kind: "forward" },
		2,
		3,
		signal,
	);
	await assert.rejects(
		collect(mismatched),
		/matching upstream and downstream/u,
	);
});

/** An input whose read aborts the exchange and then fails. */
function abortingInput(controller) {
	return {
		[Symbol.asyncIterator]: () => ({
			next() {
				controller.abort(new Error("exchange cancelled"));
				return Promise.reject(new Error("read failed after abort"));
			},
			async return() {
				return { value: undefined, done: true };
			},
		}),
	};
}

test("a single keyed subtask observes an input read that fails after it aborts", async () => {
	await withoutUnhandledRejections(async () => {
		const controller = new AbortController();
		const [single] = keyedShuffle(
			abortingInput(controller),
			1,
			(value) => value,
			controller.signal,
			1,
			true,
		);
		await assert.rejects(collect(single), /exchange cancelled/u);
	});
});

test("a worker exchange observes an input read that fails after it aborts", async () => {
	await withoutUnhandledRejections(async () => {
		const controller = new AbortController();
		const tracked = [];
		const ignore = async () => {};
		workerBroadcast(
			abortingInput(controller),
			1,
			controller.signal,
			{
				workerIndex: 0,
				workerCount: 2,
				workerId: "worker-0",
				schedule: {
					tasks: [{ kind: "operator", id: 8, subtaskIndex: 0, workerId: "w0" }],
					workerLoads: [{ workerId: "w0" }, { workerId: "w1" }],
				},
				exchange: {
					input: () => plainInput([]),
					send: ignore,
					sendBatch: ignore,
					end: ignore,
					fail: ignore,
					trackExchange: (producer) => tracked.push(producer),
				},
			},
			"aborting-worker-exchange",
			8,
		);
		assert.equal(tracked.length, 1);
		await assert.rejects(tracked[0], /exchange cancelled/u);
	});
});
