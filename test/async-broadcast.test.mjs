import assert from "node:assert/strict";
import test from "node:test";
import { asAsyncIterable } from "../dist/stream/async-iterable.js";
import { AsyncBroadcast } from "../dist/stream/async-broadcast.js";

async function collect(input) {
	const values = [];
	for await (const value of input) {
		values.push(value);
	}
	return values;
}

test("requires a positive safe subscriber count", () => {
	for (const count of [0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
		assert.throws(
			() => new AsyncBroadcast([], count, new AbortController().signal),
			RangeError,
		);
	}
});

test("broadcasts every value to all subscribers and finishes", async () => {
	const broadcast = new AsyncBroadcast(
		asAsyncIterable([1, 2, 3]),
		2,
		new AbortController().signal,
	);
	const first = broadcast.subscribe();
	const second = broadcast.subscribe();
	const firstValues = collect(first);
	const secondValues = collect(second);
	await broadcast.finish();
	assert.deepEqual(await firstValues, [1, 2, 3]);
	assert.deepEqual(await secondValues, [1, 2, 3]);
	assert.throws(() => broadcast.subscribe(), /more consumers/u);
});

test("finish is safe before subscriptions start the producer", async () => {
	const broadcast = new AsyncBroadcast([], 1, new AbortController().signal);
	await broadcast.finish();
});

test("reports an input failure to all subscribers and finish", async () => {
	const failure = new Error("source failed");
	const source = {
		async *[Symbol.asyncIterator]() {
			yield 1;
			throw failure;
		},
	};
	const broadcast = new AsyncBroadcast(source, 2, new AbortController().signal);
	const first = collect(broadcast.subscribe());
	const second = collect(broadcast.subscribe());
	await assert.rejects(first, (error) => error === failure);
	await assert.rejects(second, (error) => error === failure);
	await assert.rejects(broadcast.finish(), (error) => error === failure);
});

test("abort before subscription rejects readers and prevents buffered values", async () => {
	const controller = new AbortController();
	const reason = new Error("cancelled before start");
	controller.abort(reason);
	const broadcast = new AsyncBroadcast(
		asAsyncIterable([1]),
		1,
		controller.signal,
	);
	const iterator = broadcast.subscribe()[Symbol.asyncIterator]();
	await assert.rejects(iterator.next(), (error) => error === reason);
	await assert.rejects(broadcast.finish(), (error) => error === reason);
});

test("abort closes an active broadcast and discards queued values", async () => {
	const controller = new AbortController();
	let release;
	const gate = new Promise((resolve) => {
		release = resolve;
	});
	const source = {
		async *[Symbol.asyncIterator]() {
			yield 1;
			await gate;
			yield 2;
		},
	};
	const broadcast = new AsyncBroadcast(source, 1, controller.signal, 1);
	const iterator = broadcast.subscribe()[Symbol.asyncIterator]();
	assert.deepEqual(await iterator.next(), { value: 1, done: false });
	const pending = iterator.next();
	const reason = new Error("cancel active broadcast");
	controller.abort(reason);
	await assert.rejects(pending, (error) => error === reason);
	release();
	await assert.rejects(broadcast.finish(), (error) => error === reason);
});

test("waits for slow consumers and wakes producers when a reader closes", async () => {
	const broadcast = new AsyncBroadcast(
		asAsyncIterable([1, 2, 3]),
		2,
		new AbortController().signal,
		1,
	);
	const fast = broadcast.subscribe()[Symbol.asyncIterator]();
	const slow = broadcast.subscribe()[Symbol.asyncIterator]();
	assert.deepEqual(await fast.next(), { value: 1, done: false });
	const second = fast.next();
	assert.deepEqual(await second, { value: 2, done: false });
	await slow.return();
	assert.deepEqual(await collect({ [Symbol.asyncIterator]: () => fast }), [3]);
	await broadcast.finish();
});

test("handles source rejection with an undefined reason", async () => {
	const source = {
		[Symbol.asyncIterator]() {
			return {
				next: () => Promise.reject(undefined),
			};
		},
	};
	const broadcast = new AsyncBroadcast(source, 1, new AbortController().signal);
	const iterator = broadcast.subscribe()[Symbol.asyncIterator]();
	await iterator.next().then(
		() => assert.fail("expected a rejection"),
		(error) => assert.equal(error, undefined),
	);
	await broadcast.finish().then(
		() => assert.fail("expected finish to reject"),
		(error) => assert.equal(error, undefined),
	);
});

test("uses a fallback when an aborted broadcast signal has no reason", async () => {
	const signal = {
		aborted: true,
		reason: undefined,
		addEventListener() {},
		removeEventListener() {},
		throwIfAborted() {
			if (this.aborted) throw new Error("Stream execution aborted");
		},
	};
	const broadcast = new AsyncBroadcast(asAsyncIterable([1]), 1, signal);
	const reader = broadcast.subscribe()[Symbol.asyncIterator]();
	await assert.rejects(reader.next(), /Stream execution aborted/u);
	await assert.rejects(broadcast.finish(), /Stream execution aborted/u);
});
