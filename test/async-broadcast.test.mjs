import assert from "node:assert/strict";
import test from "node:test";
import { AsyncBroadcast } from "../dist/stream/async-broadcast.js";
import { asAsyncIterable } from "../dist/stream/async-iterable.js";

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

test("return resolves reads while the other consumers are still joining", async () => {
	const broadcast = new AsyncBroadcast(
		asAsyncIterable([1, 2]),
		2,
		new AbortController().signal,
	);
	const reader = broadcast.subscribe()[Symbol.asyncIterator]();
	const pending = reader.next();
	await reader.return();
	assert.deepEqual(await pending, { done: true, value: undefined });
	assert.deepEqual(await collect(broadcast.subscribe()), [1, 2]);
	await broadcast.finish();
});

test("a source that throws while opening rejects every reader", async () => {
	const failure = new Error("opening source");
	const source = {
		[Symbol.asyncIterator]() {
			throw failure;
		},
	};
	const broadcast = new AsyncBroadcast(source, 2, new AbortController().signal);
	const first = collect(broadcast.subscribe());
	const second = collect(broadcast.subscribe());
	for (const pending of [first, second, broadcast.finish()]) {
		await assert.rejects(pending, (error) => error === failure);
	}
});

test("the last reader releases a blocked input exactly once", async () => {
	let closes = 0;
	const source = {
		[Symbol.asyncIterator]: () => ({
			next: () => new Promise(() => {}),
			async return() {
				closes++;
				return { done: true };
			},
		}),
	};
	const broadcast = new AsyncBroadcast(source, 2, new AbortController().signal);
	const first = broadcast.subscribe()[Symbol.asyncIterator]();
	const second = broadcast.subscribe()[Symbol.asyncIterator]();
	await first.return();
	await first.return();
	assert.equal(closes, 0);
	await second.return();
	await broadcast.finish();
	assert.equal(closes, 1);
});

test("return discards buffered records and stops pulling the input", async () => {
	let reads = 0;
	const source = {
		async *[Symbol.asyncIterator]() {
			while (reads < 100) yield ++reads;
		},
	};
	const broadcast = new AsyncBroadcast(
		source,
		1,
		new AbortController().signal,
		1,
	);
	const reader = broadcast.subscribe()[Symbol.asyncIterator]();
	assert.equal((await reader.next()).value, 1);
	await reader.return();
	await broadcast.finish();
	assert.ok(reads <= 3);
	assert.equal((await reader.next()).done, true);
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

test("gives each subscriber its own exact copy of a record", async () => {
	class Row {
		constructor(value) {
			this.value = value;
		}
	}
	const symbol = Symbol("tag");
	const plain = { value: { shared: true }, timestamp: 1 };
	const records = [
		plain,
		new Row(2),
		Object.freeze({ value: 3, timestamp: 3 }),
		Object.defineProperty({ value: 4 }, "hidden", { value: "h" }),
		Object.defineProperty({ value: 5 }, "computed", {
			get: () => "got",
			enumerable: true,
		}),
		Object.defineProperty({ value: 6 }, "fixed", {
			value: "f",
			enumerable: true,
			writable: true,
		}),
		{ value: 7, [symbol]: "s" },
	];
	const control = { kind: "watermark", timestamp: 8 };
	const broadcast = new AsyncBroadcast(
		asAsyncIterable([...records, control]),
		3,
		new AbortController().signal,
	);
	const outputs = await Promise.all(
		[broadcast.subscribe(), broadcast.subscribe(), broadcast.subscribe()].map(
			collect,
		),
	);
	await broadcast.finish();
	const describe = (record) =>
		Reflect.ownKeys(record).map((key) => [
			key,
			Reflect.getOwnPropertyDescriptor(record, key),
		]);
	for (const [index, record] of records.entries()) {
		const copies = outputs.map((output) => output[index]);
		assert.equal(new Set(copies).size, 3);
		for (const copy of copies) {
			assert.equal(Object.getPrototypeOf(copy), Object.getPrototypeOf(record));
			assert.deepEqual(describe(copy), describe(record));
		}
	}
	// Copies are shallow, and controls are shared.
	assert.ok(outputs.every((output) => output[0].value === plain.value));
	assert.ok(outputs.every((output) => output.at(-1) === control));
	outputs[0][0].timestamp = 9;
	assert.deepEqual(
		outputs.map((output) => output[0].timestamp),
		[9, 1, 1],
	);
});
