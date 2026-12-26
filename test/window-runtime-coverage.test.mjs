import assert from "node:assert/strict";
import test from "node:test";
import {
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
} from "../dist/stream/async-iterable.js";
import {
	appendWindowElement,
	bufferWindowElement,
	checkedWindowEnd,
	mergeWindowElementBuffers,
	windowElementValues,
	eventTimeWindowInput,
	fixedWindowsFor,
	timestampMilliseconds,
	windowCleanupTime,
	windowMaxTimestamp,
	WindowDeadlineQueue,
} from "../dist/stream/window-runtime.js";

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

function syncInput(values, onReturn = () => {}) {
	return {
		[Symbol.asyncIterator]() {
			let index = 0;
			return {
				next() {
					return index === values.length
						? { value: undefined, done: true }
						: { value: values[index++], done: false };
				},
				return() {
					onReturn();
					return { value: undefined, done: true };
				},
			};
		},
	};
}

test("event-time window input flushes its final watermark before terminal barriers", async () => {
	const terminal = {
		kind: "checkpoint",
		checkpointId: 3n,
		states: new Map([["source:1", 9]]),
		isTerminal: true,
	};
	const record = { value: "row", timestamp: 12 };
	const watermark = { kind: "watermark", timestamp: 12 };
	const observed = [];
	const output = await collect(
		eventTimeWindowInput(syncInput([record, watermark, terminal]), (element) =>
			observed.push(element),
		),
	);
	assert.deepEqual(output, [
		record,
		watermark,
		{ kind: "watermark", timestamp: Infinity },
		terminal,
	]);
	assert.deepEqual(observed, [record, watermark, terminal]);

	const asyncOutput = await collect(
		eventTimeWindowInput(
			(async function* () {
				yield { value: "async", timestamp: 2 };
				yield terminal;
			})(),
		),
	);
	assert.deepEqual(asyncOutput, [
		{ value: "async", timestamp: 2 },
		{ kind: "watermark", timestamp: Infinity },
		terminal,
	]);
});

test("event-time window input keeps fast record and control paths in order", () => {
	const terminal = {
		kind: "checkpoint",
		checkpointId: 1n,
		states: new Map(),
		isTerminal: true,
	};
	const record = { value: 4, timestamp: 6 };
	const watermark = { kind: "watermark", timestamp: 6 };
	const observed = [];
	const elements = [record, terminal, watermark];
	let index = 0;
	const input = {
		[Symbol.asyncIterator]() {
			return {
				[STREAM_FAST_NEXT]() {
					return index === elements.length
						? STREAM_FAST_NEXT_DONE
						: elements[index++];
				},
			};
		},
	};
	const reader = eventTimeWindowInput(input, (element) =>
		observed.push(element),
	)[Symbol.asyncIterator]();
	const fastNext = reader[STREAM_FAST_NEXT];
	assert.equal(fastNext(), record);
	assert.equal(fastNext(), watermark);
	assert.deepEqual(fastNext(), { kind: "watermark", timestamp: Infinity });
	assert.equal(fastNext(), terminal);
	assert.equal(fastNext(), STREAM_FAST_NEXT_DONE);
	assert.deepEqual(observed, [record, terminal, watermark]);

	let fastRecords = 0;
	let position = 0;
	const recordsOnly = {
		[Symbol.asyncIterator]() {
			return {
				get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
					return true;
				},
				[STREAM_FAST_NEXT]() {
					return position++ === 0
						? { value: "only", timestamp: undefined }
						: STREAM_FAST_NEXT_DONE;
				},
			};
		},
	};
	const recordsReader = eventTimeWindowInput(recordsOnly, undefined, () => {
		fastRecords += 1;
	})[Symbol.asyncIterator]();
	const recordsFastNext = recordsReader[STREAM_FAST_NEXT];
	assert.deepEqual(recordsFastNext(), { value: "only", timestamp: undefined });
	assert.equal(recordsReader[STREAM_FAST_NEXT_RECORDS_ONLY], true);
	assert.equal(recordsFastNext(), undefined);
	assert.deepEqual(recordsFastNext(), {
		kind: "watermark",
		timestamp: Infinity,
	});
	assert.equal(recordsFastNext(), STREAM_FAST_NEXT_DONE);
	assert.equal(fastRecords, 1);

	const fallbackObserved = [];
	let fallbackPosition = 0;
	const recordsOnlyFallback = {
		[Symbol.asyncIterator]() {
			return {
				get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
					return true;
				},
				[STREAM_FAST_NEXT]() {
					return fallbackPosition++ === 0
						? { value: "fallback", timestamp: undefined }
						: STREAM_FAST_NEXT_DONE;
				},
			};
		},
	};
	const fallbackReader = eventTimeWindowInput(recordsOnlyFallback, (element) =>
		fallbackObserved.push(element),
	)[Symbol.asyncIterator]();
	const fallbackFastNext = fallbackReader[STREAM_FAST_NEXT];
	assert.deepEqual(fallbackFastNext(), {
		value: "fallback",
		timestamp: undefined,
	});
	assert.equal(fallbackFastNext(), undefined);
	assert.deepEqual(fallbackObserved, [
		{ value: "fallback", timestamp: undefined },
	]);
});

test("event-time window input closes upstream on return, throw, and read errors", async () => {
	let closed = 0;
	const returning = eventTimeWindowInput(syncInput([], () => (closed += 1)))[
		Symbol.asyncIterator
	]();
	assert.deepEqual(await returning.return("stop"), {
		value: "stop",
		done: true,
	});
	assert.equal(closed, 1);

	const failure = new Error("window input failure");
	const throwing = eventTimeWindowInput(syncInput([], () => (closed += 1)))[
		Symbol.asyncIterator
	]();
	await assert.rejects(throwing.throw(failure), (error) => error === failure);
	assert.equal(closed, 2);

	const failed = eventTimeWindowInput({
		[Symbol.asyncIterator]() {
			return {
				next() {
					throw failure;
				},
				return() {
					closed += 1;
					throw new Error("close failure");
				},
			};
		},
	})[Symbol.asyncIterator]();
	await assert.rejects(failed.next(), (error) => error === failure);
	assert.equal(closed, 3);

	const fastFailure = new Error("window fast input failure");
	let fastClosed = 0;
	const failedFast = eventTimeWindowInput({
		[Symbol.asyncIterator]() {
			return {
				[STREAM_FAST_NEXT]() {
					throw fastFailure;
				},
				return() {
					fastClosed += 1;
					return { value: undefined, done: true };
				},
			};
		},
	})[Symbol.asyncIterator]();
	assert.throws(
		() => failedFast[STREAM_FAST_NEXT](),
		(error) => error === fastFailure,
	);
	assert.equal(fastClosed, 1);
});

test("session buffers reuse trees when extending either end across a checkpoint", () => {
	// A four-record buffer in the original checkpoint format.
	const pair = (a, b) => ({
		kind: "join",
		left: { kind: "value", value: a },
		right: { kind: "value", value: b },
	});
	const root = { kind: "join", left: pair(0, 1), right: pair(2, 3) };
	const saved = { length: 4, levels: [undefined, undefined, root] };
	let buffer = mergeWindowElementBuffers(bufferWindowElement(-1), saved);
	assert.ok(buffer.levels.includes(root));
	assert.deepEqual(windowElementValues(saved), [0, 1, 2, 3]);
	for (let i = 2; i <= 512; i++) {
		buffer = mergeWindowElementBuffers(bufferWindowElement(-i), buffer);
		buffer = appendWindowElement(buffer, i + 2);
		if (i === 257) buffer = structuredClone(buffer);
	}
	const tail = mergeWindowElementBuffers(
		bufferWindowElement(515),
		bufferWindowElement(516),
	);
	const merged = mergeWindowElementBuffers(buffer, tail);
	assert.deepEqual(
		windowElementValues(merged),
		Array.from({ length: 1029 }, (_, i) => i - 512),
	);
	assert.deepEqual(windowElementValues(tail), [515, 516]);
	assert.ok(merged.levels.length <= 2 * Math.ceil(Math.log2(merged.length)));
});

test("window deadline queue removes one window and restores the heap", () => {
	const queue = new WindowDeadlineQueue();
	queue.push({ kind: "fire", timestamp: 10, token: "key", start: 0, end: 20 });
	queue.push({
		kind: "cleanup",
		timestamp: 25,
		token: "key",
		start: 0,
		end: 20,
	});
	queue.push({ kind: "fire", timestamp: 5, token: "other", start: 0, end: 10 });
	queue.push({
		kind: "cleanup",
		timestamp: 15,
		token: "last",
		start: 10,
		end: 20,
	});
	assert.equal(queue.peek()?.timestamp, 5);
	queue.removeWindow("key", 0, 20);
	assert.deepEqual([queue.pop().timestamp, queue.pop().timestamp], [5, 15]);
	assert.equal(queue.peek(), undefined);

	const restoring = new WindowDeadlineQueue();
	for (const [token, timestamp] of [
		["moving", 1],
		["a", 2],
		["b", 3],
		["moving", 100],
		["c", 4],
		["d", 5],
	]) {
		restoring.push({
			kind: "fire",
			timestamp,
			token,
			start: 0,
			end: timestamp + 1,
		});
	}
	restoring.removeWindow("moving", 0, 2);
	assert.deepEqual(
		Array.from({ length: 5 }, () => restoring.pop().timestamp),
		[2, 3, 4, 5, 100],
	);
});

test("window boundary helpers cover date conversion and safe integer limits", () => {
	assert.equal(timestampMilliseconds(new Date(25)), 25);
	assert.equal(checkedWindowEnd(3, 5), 8);
	assert.throws(
		() => windowMaxTimestamp(Number.MIN_SAFE_INTEGER),
		/exceeds safe integer/u,
	);
	assert.equal(
		windowCleanupTime(Number.MAX_SAFE_INTEGER, 2),
		Number.MAX_SAFE_INTEGER,
	);
	assert.deepEqual(
		fixedWindowsFor(Number.MIN_SAFE_INTEGER, {
			kind: "sliding",
			sizeMs: 3,
			slideMs: 1,
			offsetMs: 0,
			descriptor: "3ms/1ms",
		}),
		[{ start: Number.MIN_SAFE_INTEGER, end: Number.MIN_SAFE_INTEGER + 3 }],
	);
});
