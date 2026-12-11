import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import test from "node:test";
import {
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	asAsyncIterable,
	awaitWithAbort,
	closeAsyncIteratorWithoutWaiting,
	isAbortSafeForRead,
	markAbortSafe,
	mergeAsyncIterables,
	runWithDetachedCleanups,
	throwIfAborted,
	trackDetachedCleanup,
	transformAsyncIterable,
	transformSyncAsyncIterable,
	withAbort,
} from "../dist/stream/async-iterable.js";

async function collect(input) {
	const values = [];
	for await (const value of input) {
		values.push(value);
	}
	return values;
}

test("adapts sync and async iterables", async () => {
	assert.deepEqual(await collect(asAsyncIterable([1, 2])), [1, 2]);
	assert.deepEqual(
		await collect(
			asAsyncIterable(
				(async function* () {
					yield "a";
					yield "b";
				})(),
			),
		),
		["a", "b"],
	);
});

test("transformAsyncIterable filters sync and async undefined values", async () => {
	assert.deepEqual(
		await collect(
			transformAsyncIterable(asAsyncIterable([1, 2, 3]), (value) =>
				value === 2 ? undefined : value * 2,
			),
		),
		[2, 6],
	);
	assert.deepEqual(
		await collect(
			transformAsyncIterable(asAsyncIterable([1, 2, 3]), async (value) =>
				value === 2 ? undefined : value * 3,
			),
		),
		[3, 9],
	);
});

test("transformAsyncIterable preserves fast reads for synchronous and async maps", async () => {
	const fastInput = (values) => ({
		[Symbol.asyncIterator]() {
			let index = 0;
			return {
				next() {
					throw new Error("fast reads should not use iterator.next()");
				},
				[STREAM_FAST_NEXT]() {
					return index === values.length
						? STREAM_FAST_NEXT_DONE
						: values[index++];
				},
			};
		},
	});

	const synchronous = transformAsyncIterable(fastInput([1, 2, 3]), (value) =>
		value % 2 === 0 ? value * 2 : undefined,
	)[Symbol.asyncIterator]();
	const synchronousFastNext = synchronous[STREAM_FAST_NEXT];
	assert.equal(synchronousFastNext?.(), 4);
	assert.equal(synchronousFastNext?.(), STREAM_FAST_NEXT_DONE);

	const asynchronous = transformAsyncIterable(
		fastInput([2, 3]),
		async (value) => value * 10,
	)[Symbol.asyncIterator]();
	const asynchronousFastNext = asynchronous[STREAM_FAST_NEXT];
	assert.equal(asynchronousFastNext?.(), undefined);
	assert.deepEqual(await asynchronous.next(), { value: 20, done: false });
	assert.equal(asynchronousFastNext?.(), undefined);
	assert.deepEqual(await asynchronous.next(), { value: 30, done: false });
	assert.equal(asynchronousFastNext?.(), STREAM_FAST_NEXT_DONE);
});

test("transformAsyncIterable closes upstream and preserves sync and async failures", async () => {
	const makeInput = () => {
		let closed = 0;
		return {
			get closed() {
				return closed;
			},
			input: {
				[Symbol.asyncIterator]() {
					let index = 0;
					return {
						next: async () =>
							index++ === 0
								? { value: 1, done: false }
								: { value: 2, done: false },
						return: async () => {
							closed += 1;
							return { value: undefined, done: true };
						},
					};
				},
			},
		};
	};

	const syncFailure = new Error("sync transform failed");
	const syncInput = makeInput();
	await assert.rejects(
		collect(
			transformAsyncIterable(syncInput.input, () => {
				throw syncFailure;
			}),
		),
		(error) => error === syncFailure,
	);
	assert.equal(syncInput.closed, 1);

	const asyncFailure = new Error("async transform failed");
	const asyncInput = makeInput();
	await assert.rejects(
		collect(
			transformAsyncIterable(asyncInput.input, async () => {
				throw asyncFailure;
			}),
		),
		(error) => error === asyncFailure,
	);
	assert.equal(asyncInput.closed, 1);
});

test("transform helpers preserve fast reads, iterator controls, and failures", async () => {
	const makeFastInput = (values) => {
		let index = 0;
		let closed = 0;
		return {
			get closed() {
				return closed;
			},
			input: {
				[Symbol.asyncIterator]() {
					return {
						next() {
							throw new Error("fast path should not use next()");
						},
						[STREAM_FAST_NEXT]() {
							return index === values.length
								? STREAM_FAST_NEXT_DONE
								: values[index++];
						},
						async return() {
							closed += 1;
							return { value: undefined, done: true };
						},
						async throw(error) {
							closed += 1;
							throw error;
						},
					};
				},
			},
		};
	};

	const fastInput = makeFastInput([1, 2, 3]);
	const fastMapped = transformSyncAsyncIterable(fastInput.input, (value) =>
		value === 2 ? undefined : value * 10,
	)[Symbol.asyncIterator]();
	assert.equal(fastMapped[STREAM_FAST_NEXT](), 10);
	assert.equal(fastMapped[STREAM_FAST_NEXT](), 30);
	assert.equal(fastMapped[STREAM_FAST_NEXT](), STREAM_FAST_NEXT_DONE);
	assert.equal(fastInput.closed, 0);

	const returnInput = makeFastInput([1]);
	const returning = transformAsyncIterable(returnInput.input, (value) => value)[
		Symbol.asyncIterator
	]();
	assert.deepEqual(await returning.return("stopped"), {
		value: "stopped",
		done: true,
	});
	assert.equal(returnInput.closed, 1);

	const throwInput = makeFastInput([1]);
	const failure = new Error("transform iterator thrown");
	const throwing = transformSyncAsyncIterable(
		throwInput.input,
		(value) => value,
	)[Symbol.asyncIterator]();
	await assert.rejects(throwing.throw(failure), (error) => error === failure);
	assert.equal(throwInput.closed, 1);

	const fastFailure = new Error("fast mapper failed");
	const failedFastInput = makeFastInput([1]);
	const failedFast = transformAsyncIterable(failedFastInput.input, () => {
		throw fastFailure;
	})[Symbol.asyncIterator]();
	assert.throws(
		() => failedFast[STREAM_FAST_NEXT](),
		(error) => error === fastFailure,
	);
	assert.equal(failedFastInput.closed, 1);
});

test("transformSyncAsyncIterable reads sync and async iterators and closes on errors", async () => {
	const syncInput = (values, onClose = () => {}) => ({
		[Symbol.asyncIterator]() {
			let index = 0;
			return {
				next() {
					return index === values.length
						? { value: undefined, done: true }
						: { value: values[index++], done: false };
				},
				return() {
					onClose();
					return { value: undefined, done: true };
				},
			};
		},
	});
	const sync = transformSyncAsyncIterable(syncInput([1, 2, 3]), (value) =>
		value === 2 ? undefined : value * 2,
	)[Symbol.asyncIterator]();
	assert.deepEqual(sync.next(), { value: 2, done: false });
	assert.deepEqual(sync.next(), { value: 6, done: false });
	assert.deepEqual(sync.next(), { value: undefined, done: true });

	let asyncIndex = 0;
	const asyncInput = {
		[Symbol.asyncIterator]() {
			return {
				async next() {
					return asyncIndex === 2
						? { value: undefined, done: true }
						: { value: ++asyncIndex, done: false };
				},
			};
		},
	};
	const async = transformSyncAsyncIterable(asyncInput, (value) => value * 3)[
		Symbol.asyncIterator
	]();
	assert.deepEqual(await async.next(), { value: 3, done: false });
	assert.deepEqual(await async.next(), { value: 6, done: false });
	assert.deepEqual(await async.next(), { value: undefined, done: true });

	const failure = new Error("sync transform failure");
	let closed = 0;
	const failed = transformSyncAsyncIterable(
		syncInput([1], () => {
			closed += 1;
		}),
		() => {
			throw failure;
		},
	)[Symbol.asyncIterator]();
	await assert.rejects(failed.next(), (error) => error === failure);
	assert.equal(closed, 1);
});

test("transform iterators forward return and throw and close fast failures", async () => {
	let closed = 0;
	const input = {
		[Symbol.asyncIterator]() {
			return {
				next: async () => ({ value: 1, done: false }),
				return: async () => {
					closed += 1;
					return { value: undefined, done: true };
				},
			};
		},
	};
	const returningAsync = transformAsyncIterable(input, (value) => value)[
		Symbol.asyncIterator
	]();
	assert.deepEqual(await returningAsync.return("stop async"), {
		value: "stop async",
		done: true,
	});
	const asyncFailure = new Error("async transform iterator throw");
	const throwingAsync = transformAsyncIterable(input, (value) => value)[
		Symbol.asyncIterator
	]();
	await assert.rejects(
		throwingAsync.throw(asyncFailure),
		(error) => error === asyncFailure,
	);

	const returningSyncAsync = transformSyncAsyncIterable(
		input,
		(value) => value,
	)[Symbol.asyncIterator]();
	assert.deepEqual(await returningSyncAsync.return("stop sync async"), {
		value: "stop sync async",
		done: true,
	});
	const syncAsyncFailure = new Error("sync async transform iterator throw");
	const throwingSyncAsync = transformSyncAsyncIterable(input, (value) => value)[
		Symbol.asyncIterator
	]();
	await assert.rejects(
		throwingSyncAsync.throw(syncAsyncFailure),
		(error) => error === syncAsyncFailure,
	);
	assert.equal(closed, 4);

	const fastFailure = new Error("sync async fast read failed");
	let fastClosed = 0;
	const fastInput = {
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
	};
	await runWithDetachedCleanups(async () => {
		const fast = transformSyncAsyncIterable(fastInput, (value) => value)[
			Symbol.asyncIterator
		]();
		assert.throws(
			() => fast[STREAM_FAST_NEXT](),
			(error) => error === fastFailure,
		);
	});
	assert.equal(fastClosed, 1);
});

test("detached cleanup waits for settled closes and bounds hung closes", async () => {
	let closed = 0;
	await runWithDetachedCleanups(async () => {
		closeAsyncIteratorWithoutWaiting({
			async return() {
				closed += 1;
				return { value: undefined, done: true };
			},
		});
		trackDetachedCleanup(Promise.resolve("finished"));
		trackDetachedCleanup(Promise.reject(new Error("ignored cleanup failure")));
	});
	assert.equal(closed, 1);

	await runWithDetachedCleanups(async () => {
		closeAsyncIteratorWithoutWaiting({
			return() {
				return new Promise(() => {});
			},
		});
	}, 1);
});

test("abort helpers resolve, reject, and mark safe reads", async () => {
	const active = new AbortController();
	assert.equal(throwIfAborted(active.signal), undefined);
	const stopped = new AbortController();
	const stopReason = new Error("stop direct read");
	stopped.abort(stopReason);
	assert.throws(
		() => throwIfAborted(stopped.signal),
		(error) => error === stopReason,
	);

	const controller = new AbortController();
	assert.equal(
		await awaitWithAbort(Promise.resolve("ready"), controller.signal),
		"ready",
	);
	await assert.rejects(
		awaitWithAbort(Promise.reject(new Error("read failed")), controller.signal),
		/read failed/u,
	);

	const alreadyAborted = new AbortController();
	alreadyAborted.abort(new Error("stopped before read"));
	assert.throws(
		() => awaitWithAbort(Promise.resolve("unused"), alreadyAborted.signal),
		/stopped before read/u,
	);

	const pendingController = new AbortController();
	const pending = awaitWithAbort(
		new Promise(() => {}),
		pendingController.signal,
	);
	pendingController.abort(new Error("stop pending read"));
	await assert.rejects(pending, /stop pending read/u);

	// Reads waiting on one signal share a single abort listener.
	const shared = new AbortController();
	for (let index = 0; index < 3; index += 1) {
		assert.equal(
			await awaitWithAbort(Promise.resolve(index), shared.signal),
			index,
		);
	}
	const waiting = [
		awaitWithAbort(new Promise(() => {}), shared.signal),
		awaitWithAbort(new Promise(() => {}), shared.signal),
	];
	const settled = awaitWithAbort(Promise.resolve("settled"), shared.signal);
	assert.equal(getEventListeners(shared.signal, "abort").length, 1);
	assert.equal(await settled, "settled");
	shared.abort();
	for (const read of waiting) {
		await assert.rejects(read, (error) => error === shared.signal.reason);
	}

	const input = asAsyncIterable([]);
	assert.equal(isAbortSafeForRead(input), false);
	assert.equal(
		markAbortSafe(input, () => true),
		input,
	);
	assert.equal(isAbortSafeForRead(input), true);
});

/** Run `body` and return the rejections that no handler observed. */
async function unhandledRejectionsDuring(body) {
	const unhandled = [];
	const record = (reason) => unhandled.push(reason);
	process.on("unhandledRejection", record);
	try {
		await body();
		// Let late read rejections settle and unhandled ones be reported.
		await new Promise((resolve) => setTimeout(resolve, 10));
		await new Promise((resolve) => setImmediate(resolve));
	} finally {
		process.off("unhandledRejection", record);
	}
	return unhandled;
}

function lateRejection(message) {
	return new Promise((_resolve, reject) => {
		setTimeout(() => reject(new Error(message)), 1);
	});
}

test("abort helpers observe reads that reject after an abort", async () => {
	const unhandled = await unhandledRejectionsDuring(async () => {
		const aborted = new AbortController();
		aborted.abort(new Error("stopped as the read began"));
		assert.throws(
			() => awaitWithAbort(lateRejection("late read failure"), aborted.signal),
			/stopped as the read began/u,
		);

		// The read itself aborts the signal before withAbort can await it.
		const controller = new AbortController();
		const input = {
			[Symbol.asyncIterator]() {
				return {
					next() {
						controller.abort(new Error("aborted by the read"));
						return lateRejection("late iterator failure");
					},
				};
			},
		};
		await assert.rejects(
			collect(withAbort(input, controller.signal)),
			/aborted by the read/u,
		);
	});
	assert.deepEqual(
		unhandled.map((reason) => reason.message),
		[],
	);
});

test("withAbort completes normally without closing a completed iterator", async () => {
	let closed = 0;
	const input = {
		async *[Symbol.asyncIterator]() {
			yield 1;
			yield 2;
			closed += 1;
		},
	};
	const controller = new AbortController();
	assert.deepEqual(await collect(withAbort(input, controller.signal)), [1, 2]);
	assert.equal(closed, 1);
});

test("withAbort closes an iterator when its consumer stops early", async () => {
	let closed = 0;
	const input = {
		[Symbol.asyncIterator]() {
			return {
				next: async () => ({ value: 1, done: false }),
				return: () => {
					closed += 1;
					return { value: undefined, done: true };
				},
			};
		},
	};
	const controller = new AbortController();
	for await (const value of withAbort(input, controller.signal)) {
		assert.equal(value, 1);
		break;
	}
	assert.equal(closed, 1);
});

test("withAbort rejects a pending next with the abort reason and closes input", async () => {
	const reason = new Error("stop stream");
	let closed = 0;
	const input = {
		[Symbol.asyncIterator]() {
			return {
				next: () => new Promise(() => {}),
				return: () => {
					closed += 1;
					return { value: undefined, done: true };
				},
			};
		},
	};
	const controller = new AbortController();
	const iterator = withAbort(input, controller.signal)[Symbol.asyncIterator]();
	const pending = iterator.next();
	controller.abort(reason);
	await assert.rejects(pending, (error) => error === reason);
	assert.equal(closed, 1);
});

test("withAbort handles an already aborted signal and absent return method", async () => {
	const controller = new AbortController();
	controller.abort(new Error("already stopped"));
	const input = {
		[Symbol.asyncIterator]() {
			return { next: async () => ({ value: 1, done: false }) };
		},
	};
	const iterator = withAbort(input, controller.signal)[Symbol.asyncIterator]();
	await assert.rejects(iterator.next(), /already stopped/u);
});

test("withAbort uses a fallback error when an abort signal has no reason", async () => {
	let onAbort;
	const signal = {
		reason: undefined,
		throwIfAborted() {},
		addEventListener(_type, listener) {
			onAbort = listener;
		},
		removeEventListener() {},
	};
	const input = {
		[Symbol.asyncIterator]() {
			return { next: () => new Promise(() => {}) };
		},
	};
	const iterator = withAbort(input, signal)[Symbol.asyncIterator]();
	const pending = iterator.next();
	onAbort();
	await assert.rejects(pending, /Stream execution aborted/u);
});

test("withAbort preserves next failures and ignores a throwing return method", async () => {
	const failure = new Error("next failed");
	let closed = 0;
	const input = {
		[Symbol.asyncIterator]() {
			return {
				next: async () => {
					throw failure;
				},
				return: () => {
					closed += 1;
					throw new Error("close failed");
				},
			};
		},
	};
	const iterator = withAbort(input, new AbortController().signal)[
		Symbol.asyncIterator
	]();
	await assert.rejects(iterator.next(), (error) => error === failure);
	assert.equal(closed, 1);
});

test("merges inputs as they become ready and closes each iterator", async () => {
	const closed = [];
	const source = (label, delay) => ({
		async *[Symbol.asyncIterator]() {
			try {
				await new Promise((resolve) => setTimeout(resolve, delay));
				yield label;
				yield `${label}-again`;
			} finally {
				closed.push(label);
			}
		},
	});
	assert.deepEqual(
		(
			await collect(
				mergeAsyncIterables([source("slow", 10), source("fast", 0)]),
			)
		).sort(),
		["fast", "fast-again", "slow", "slow-again"],
	);
	assert.deepEqual(closed.sort(), ["fast", "slow"]);
	assert.deepEqual(await collect(mergeAsyncIterables([])), []);
});

test("mergeAsyncIterables propagates failures and tolerates close failures", async () => {
	const failure = new Error("input failed");
	let closed = 0;
	const input = {
		[Symbol.asyncIterator]() {
			return {
				next: async () => {
					throw failure;
				},
				return: () => {
					closed += 1;
					throw new Error("close failed");
				},
			};
		},
	};
	await assert.rejects(
		collect(mergeAsyncIterables([input])),
		(error) => error === failure,
	);
	assert.equal(closed, 1);
});
