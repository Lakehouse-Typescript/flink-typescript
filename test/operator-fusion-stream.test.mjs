import assert from "node:assert/strict";
import test from "node:test";
import {
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
} from "../dist/stream/async-iterable.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import { FusedRecordStream } from "../dist/stream/operator-fusion.js";

// Contract tests for FusedRecordStream, the stream that runs a fused operator
// chain. The stages here are written like the runtime's: processElement passes
// control elements through and may return a promise or undefined (to drop the
// element); processElementInPlace updates a record and may return a promise.
// Job-level fusion tests are in operator-fusion.test.mjs.

const watermark = (timestamp) => ({ kind: "watermark", timestamp });
const barrier = (checkpointId) => ({
	kind: "checkpoint",
	checkpointId,
	states: new Map(),
});
const sideOutput = (value) => ({
	kind: "side-output",
	tagId: "late",
	value,
	timestamp: 0,
});
const record = (value, timestamp = 0) => ({ value, timestamp });

function stage(id, process, inPlace, inPlaceSync = false) {
	return {
		id,
		name: `stage-${id}`,
		maxParallelism: 16,
		processElement: process,
		...(inPlace && { processElementInPlace: inPlace }),
		...(inPlaceSync && { processElementInPlaceSync: true }),
	};
}

/** Like mapSync(): updates records synchronously in place. */
function syncMap(id, mapper) {
	return stage(
		id,
		(element) =>
			"kind" in element
				? element
				: { ...element, value: mapper(element.value) },
		(element) => {
			element.value = mapper(element.value);
		},
		true,
	);
}

/** Like map() with a mapper that returns a promise. */
function asyncMap(id, mapper) {
	return stage(
		id,
		(element) =>
			"kind" in element
				? element
				: Promise.resolve(mapper(element.value)).then((value) => ({
						...element,
						value,
					})),
		(element) =>
			Promise.resolve(mapper(element.value)).then((value) => {
				element.value = value;
			}),
	);
}

/** Like map() with a synchronous mapper: in place, but not marked sync. */
function plainMap(id, mapper) {
	return stage(
		id,
		(element) =>
			"kind" in element
				? element
				: { ...element, value: mapper(element.value) },
		(element) => {
			element.value = mapper(element.value);
		},
	);
}

/** A stage without an in-place form that drops records synchronously. */
function syncFilter(id, predicate) {
	return stage(id, (element) =>
		"kind" in element || predicate(element.value) ? element : undefined,
	);
}

/** A stage without an in-place form that answers through promises. */
function asyncFilter(id, predicate) {
	return stage(id, async (element) =>
		"kind" in element || predicate(element.value) ? element : undefined,
	);
}

/**
 * A scripted upstream. `next()` answers synchronously or with promises;
 * `fast` adds the fast path, which reports "not ready" at the indexes in
 * `notReadyAt`.
 */
function upstream(elements, options = {}) {
	const {
		async = false,
		fast = false,
		recordsOnly = false,
		notReadyAt = [],
		nextError,
		returnError,
	} = options;
	const state = { closed: 0, index: 0, signals: [], results: [] };
	const notReady = new Set(notReadyAt);
	const iterator = {
		next() {
			if (nextError) {
				if (async) return Promise.reject(nextError);
				throw nextError;
			}
			const result =
				state.index < elements.length
					? { value: elements[state.index++], done: false }
					: { value: undefined, done: true };
			state.results.push(result);
			return async ? Promise.resolve(result) : result;
		},
		async return() {
			state.closed += 1;
			if (returnError) throw returnError;
			return { value: undefined, done: true };
		},
	};
	if (fast) {
		iterator[STREAM_FAST_NEXT] = (signal) => {
			state.signals.push(signal);
			if (notReady.delete(state.index)) return undefined;
			if (state.index >= elements.length) return STREAM_FAST_NEXT_DONE;
			return elements[state.index++];
		};
	}
	if (recordsOnly) iterator[STREAM_FAST_NEXT_RECORDS_ONLY] = true;
	return {
		state,
		iterable: { [Symbol.asyncIterator]: () => iterator },
	};
}

function fused(input, stages, registry = new MetricRegistry()) {
	const stream = new FusedRecordStream(input.iterable, stages, {
		metricGroup: registry.rootGroup,
	});
	return { stream, iterator: stream[Symbol.asyncIterator](), registry };
}

async function pullAll(iterator) {
	const values = [];
	while (true) {
		const result = await iterator.next();
		if (result.done) return values;
		values.push(result.value);
	}
}

/** Reads like an exchange: the fast path first, next() when it is not ready. */
async function fastAll(iterator) {
	const values = [];
	while (true) {
		const element = iterator[STREAM_FAST_NEXT]();
		if (element === STREAM_FAST_NEXT_DONE) return values;
		if (element !== undefined) {
			values.push(element);
			continue;
		}
		const result = await iterator.next();
		if (result.done) return values;
		values.push(result.value);
	}
}

function stageMetrics(registry, id) {
	const group = registry
		.snapshot()
		.find(({ scope }) => scope.includes(`operator-${id}-stage-${id}`));
	return Object.fromEntries(
		Object.entries(group.metrics)
			.filter(([name]) => !name.endsWith("PerSecond"))
			.map(([name, metric]) => [name, metric.value]),
	);
}

const mixedInput = [
	record(1, 10),
	watermark(10),
	record(2, 20),
	barrier(1n),
	record(3, 30),
	sideOutput("late"),
	record(4, 40),
	record(5, 50),
	watermark(50),
	record(6, 60),
];

// 1..6 doubled, without multiples of 3 or the value 8, plus one.
const mixedOutput = [
	record(3, 10),
	watermark(10),
	record(5, 20),
	barrier(1n),
	sideOutput("late"),
	record(11, 50),
	watermark(50),
];

function droppingChain() {
	return [
		syncMap(1, (value) => value * 2),
		syncFilter(2, (value) => value % 3 !== 0),
		asyncFilter(3, (value) => value !== 8),
		syncMap(4, (value) => value + 1),
	];
}

test("stages that drop records skip them and keep control elements in order on every read path", async () => {
	for (const read of [pullAll, fastAll]) {
		for (const async of [false, true]) {
			const input = upstream(structuredClone(mixedInput), {
				async,
				fast: true,
			});
			const { iterator } = fused(input, droppingChain());
			assert.deepEqual(
				await read(iterator),
				mixedOutput,
				`${read.name}, async upstream ${async}`,
			);
		}
	}
});

test("fused stages count records, not control elements, and track watermarks", async () => {
	const input = upstream(structuredClone(mixedInput), { fast: true });
	const { iterator, registry } = fused(input, droppingChain());
	await fastAll(iterator);
	// Side outputs count as input records, as for unfused operators.
	assert.deepEqual(stageMetrics(registry, 1), {
		numRecordsIn: 7,
		numRecordsOut: 7,
		currentInputWatermark: 50,
		currentOutputWatermark: 50,
	});
	assert.deepEqual(stageMetrics(registry, 2), {
		numRecordsIn: 7,
		numRecordsOut: 5,
		currentInputWatermark: 50,
		currentOutputWatermark: 50,
	});
	assert.deepEqual(stageMetrics(registry, 3), {
		numRecordsIn: 5,
		numRecordsOut: 4,
		currentInputWatermark: 50,
		currentOutputWatermark: 50,
	});
	assert.deepEqual(stageMetrics(registry, 4), {
		numRecordsIn: 4,
		numRecordsOut: 4,
		currentInputWatermark: 50,
		currentOutputWatermark: 50,
	});
});

test("asynchronous stages without an in-place form keep their order", async () => {
	const stages = [
		stage(1, async (element) =>
			"kind" in element ? element : { ...element, value: element.value * 3 },
		),
		syncMap(2, (value) => value + 1),
		stage(3, async (element) => element),
	];
	const elements = [record(1), watermark(5), barrier(2n), record(2)];
	for (const read of [pullAll, fastAll]) {
		const input = upstream(structuredClone(elements), { fast: true });
		assert.deepEqual(await read(fused(input, stages).iterator), [
			record(4),
			watermark(5),
			barrier(2n),
			record(7),
		]);
	}
});

test("each stage gets its own context with the node's max parallelism", async () => {
	const contexts = [];
	const capture = (id, maxParallelism) => ({
		...stage(id, (element, context) => {
			contexts.push([id, context.maxParallelism]);
			return element;
		}),
		maxParallelism,
	});
	const input = upstream([record(1)]);
	const { stream, iterator } = fused(input, [
		capture(1, 32),
		capture(2, undefined),
	]);
	assert.deepEqual(await pullAll(iterator), [record(1)]);
	assert.deepEqual(contexts, [
		[1, 32],
		[2, undefined],
	]);
	// Each iterator records the stages it opened, to report stuck work.
	assert.equal(stream.openedStages.length, 1);
	assert.deepEqual(
		stream.openedStages[0].map(({ node }) => node.id),
		[1, 2],
	);
});

test("synchronous in-place chains update upstream records without copying on the fast path", async () => {
	for (const stages of [
		[syncMap(1, (value) => value + 1), syncMap(2, (value) => value * 10)],
		[
			syncMap(1, (value) => value + 1),
			syncMap(2, (value) => value * 10),
			syncMap(3, (value) => value - 1),
		],
	]) {
		const elements = [record(1), record(2)];
		const input = upstream(elements, { fast: true, recordsOnly: true });
		const { iterator } = fused(input, stages);
		assert.equal(iterator[STREAM_FAST_NEXT_RECORDS_ONLY], true);
		const first = iterator[STREAM_FAST_NEXT]();
		const second = iterator[STREAM_FAST_NEXT]();
		assert.equal(first, elements[0]);
		assert.equal(second, elements[1]);
		const expected =
			stages.length === 2 ? [record(20), record(30)] : [record(19), record(29)];
		assert.deepEqual([first, second], expected);
		assert.equal(iterator[STREAM_FAST_NEXT](), STREAM_FAST_NEXT_DONE);
		assert.equal(iterator[STREAM_FAST_NEXT](), STREAM_FAST_NEXT_DONE);
		assert.deepEqual(await iterator.next(), { value: undefined, done: true });
	}
});

test("the fast path reports records-only input only when every stage works in place", () => {
	const recordsOnly = upstream([], { fast: true, recordsOnly: true });
	assert.equal(
		fused(recordsOnly, [syncMap(1, (v) => v), plainMap(2, (v) => v)]).iterator[
			STREAM_FAST_NEXT_RECORDS_ONLY
		],
		true,
	);
	assert.equal(
		fused(recordsOnly, [syncMap(1, (v) => v), syncFilter(2, () => true)])
			.iterator[STREAM_FAST_NEXT_RECORDS_ONLY],
		false,
	);
	assert.equal(
		fused(upstream([], { fast: true }), [syncMap(1, (v) => v)]).iterator[
			STREAM_FAST_NEXT_RECORDS_ONLY
		],
		false,
	);
});

test("the fast path falls back to next() while upstream or a stage is not ready", async () => {
	// No upstream fast path: the caller must use next().
	const slow = fused(upstream([record(1)]), [syncMap(1, (v) => v + 1)]);
	assert.equal(slow.iterator[STREAM_FAST_NEXT](), undefined);
	assert.deepEqual(await pullAll(slow.iterator), [record(2)]);

	// Upstream not ready: fastNext reports it and passes the signal on.
	const signal = new AbortController().signal;
	const input = upstream([record(1), record(2)], {
		fast: true,
		notReadyAt: [1],
	});
	const waiting = fused(input, [plainMap(1, (v) => v + 1)]);
	assert.deepEqual(waiting.iterator[STREAM_FAST_NEXT](signal), record(2));
	assert.equal(waiting.iterator[STREAM_FAST_NEXT](signal), undefined);
	assert.deepEqual(input.state.signals, [signal, signal]);
	assert.deepEqual(await fastAll(waiting.iterator), [record(3)]);

	// A stage returned a promise: fastNext hands its result to next().
	for (const [stages, expected] of [
		// In place: next() yields the upstream record itself.
		[[asyncMap(1, (v) => v * 5)], [record(5), record(10)]],
		// A new element from processElement.
		[[asyncFilter(1, () => true)], [record(1), record(2)]],
		// Dropped: next() reads on.
		[[asyncFilter(1, (v) => v === 2)], [record(2)]],
	]) {
		const elements = [record(1), record(2)];
		const pending = fused(upstream(elements, { fast: true }), stages);
		assert.equal(pending.iterator[STREAM_FAST_NEXT](), undefined);
		// Further fast reads wait for next() to take the pending result.
		assert.equal(pending.iterator[STREAM_FAST_NEXT](), undefined);
		const first = await pending.iterator.next();
		if (stages[0].processElementInPlace) assert.equal(first.value, elements[0]);
		const rest = await fastAll(pending.iterator);
		assert.deepEqual([first.value, ...rest], expected);
	}
});

test("next() returns the upstream result itself only for an unchanged element", async () => {
	const input = upstream([record(1), watermark(3)]);
	const { iterator } = fused(input, [syncFilter(1, () => true)]);
	assert.equal(await iterator.next(), input.state.results[0]);
	assert.equal(await iterator.next(), input.state.results[1]);
	const asyncInput = upstream([record(1)]);
	const asyncChain = fused(asyncInput, [asyncFilter(1, () => true)]);
	assert.equal(await asyncChain.iterator.next(), asyncInput.state.results[0]);
	// A stage that copies the record yields a new result.
	const copyInput = upstream([record(1)]);
	const copying = fused(copyInput, [
		stage(1, (element) => ({ ...element, value: element.value + 1 })),
	]);
	const copied = await copying.iterator.next();
	assert.notEqual(copied, copyInput.state.results[0]);
	assert.deepEqual(copied, { value: record(2), done: false });
});

test("an empty chain passes elements through", async () => {
	const elements = [record(1), watermark(2)];
	assert.deepEqual(
		await pullAll(fused(upstream(elements), []).iterator),
		elements,
	);
});

const failure = new Error("stage failed");

function throwingStage(id, async) {
	return stage(id, (element) => {
		if ("kind" in element || element.value !== 2) return element;
		if (async) return Promise.reject(failure);
		throw failure;
	});
}

test("an error in a stage fails next() once, closes upstream and ends the stream", async () => {
	for (const asyncStage of [false, true]) {
		for (const asyncUpstream of [false, true]) {
			const label = `async stage ${asyncStage}, async upstream ${asyncUpstream}`;
			const input = upstream([record(1), record(2), record(3)], {
				async: asyncUpstream,
			});
			const seen = [];
			const { iterator } = fused(input, [
				syncMap(1, (v) => v),
				throwingStage(2, asyncStage),
				syncMap(3, (v) => {
					seen.push(v);
					return v;
				}),
			]);
			assert.deepEqual((await iterator.next()).value, record(1), label);
			await assert.rejects(iterator.next(), failure, label);
			assert.equal(input.state.closed, 1, label);
			assert.deepEqual(seen, [1], label);
			assert.deepEqual(
				await iterator.next(),
				{ value: undefined, done: true },
				label,
			);
		}
	}
});

test("an error from upstream fails next() and closes upstream, keeping the first error", async () => {
	const upstreamFailure = new Error("upstream failed");
	for (const async of [false, true]) {
		const input = upstream([], {
			async,
			nextError: upstreamFailure,
			returnError: new Error("close failed"),
		});
		const { iterator } = fused(input, [syncMap(1, (v) => v)]);
		await assert.rejects(iterator.next(), upstreamFailure);
		assert.equal(input.state.closed, 1);
		assert.deepEqual(await iterator.next(), { value: undefined, done: true });
	}
});

test("an error in a stage on the fast path throws from fastNext and closes upstream", async () => {
	const input = upstream([record(1), record(2), record(3)], { fast: true });
	const { iterator } = fused(input, [
		plainMap(1, (v) => v),
		throwingStage(2, false),
	]);
	assert.deepEqual(iterator[STREAM_FAST_NEXT](), record(1));
	assert.throws(() => iterator[STREAM_FAST_NEXT](), failure);
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(input.state.closed, 1);
	assert.equal(iterator[STREAM_FAST_NEXT](), STREAM_FAST_NEXT_DONE);
	assert.deepEqual(await iterator.next(), { value: undefined, done: true });

	// A rejected stage promise from the fast path fails the next next().
	const asyncInput = upstream([record(2), record(3)], { fast: true });
	const asyncChain = fused(asyncInput, [throwingStage(1, true)]);
	assert.equal(asyncChain.iterator[STREAM_FAST_NEXT](), undefined);
	await assert.rejects(asyncChain.iterator.next(), failure);
	assert.equal(asyncInput.state.closed, 1);
});

test("return() and throw() close upstream once and end the stream", async () => {
	const returned = upstream([record(1), record(2)], { fast: true });
	const first = fused(returned, [syncMap(1, (v) => v)]);
	assert.deepEqual((await first.iterator.next()).value, record(1));
	assert.deepEqual(await first.iterator.return("stop"), {
		value: "stop",
		done: true,
	});
	await first.iterator.return();
	assert.equal(returned.state.closed, 1);
	assert.deepEqual(await first.iterator.next(), {
		value: undefined,
		done: true,
	});
	assert.equal(first.iterator[STREAM_FAST_NEXT](), STREAM_FAST_NEXT_DONE);

	const thrown = upstream([record(1)]);
	const second = fused(thrown, [syncMap(1, (v) => v)]);
	const reason = new Error("consumer failed");
	await assert.rejects(second.iterator.throw(reason), reason);
	assert.equal(thrown.state.closed, 1);
	assert.deepEqual(await second.iterator.next(), {
		value: undefined,
		done: true,
	});
});
