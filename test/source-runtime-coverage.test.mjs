import assert from "node:assert/strict";
import test from "node:test";
import {
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_ABORT_NEUTRAL,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_NO_FALLBACK,
	STREAM_FAST_NEXT_READERS,
} from "../dist/stream/async-iterable.js";
import {
	readParallelSource,
	readSourceInput,
} from "../dist/stream/source-runtime.js";
import {
	attachCheckpointTriggers,
	CheckpointTriggerCoordinator,
} from "../dist/stream/checkpoint-triggers.js";

function sourceContext(executionId, overrides = {}) {
	return {
		executionId,
		jobName: executionId,
		signal: new AbortController().signal,
		restoredState: new Map(),
		...overrides,
	};
}

function synchronousFastIterator(values, options = {}) {
	let position = 0;
	const calls = { fast: 0, fallback: 0 };
	const iterator = {
		[Symbol.iterator]() {
			return this;
		},
		next() {
			calls.fallback += 1;
			return position < values.length
				? { value: values[position++], done: false }
				: { value: undefined, done: true };
		},
		[STREAM_FAST_NEXT](signal, abortChecked) {
			calls.fast += 1;
			options.onFastRead?.(signal, abortChecked);
			return position < values.length
				? values[position++]
				: STREAM_FAST_NEXT_DONE;
		},
		[STREAM_FAST_NEXT_NO_FALLBACK]: options.noFallback ?? true,
		...(options.abortNeutral && {
			[STREAM_FAST_NEXT_ABORT_NEUTRAL]: true,
		}),
	};
	return { iterator, calls };
}

test("uncheckpointed sources use their synchronous fast reader without fallback", async () => {
	const { iterator: inputIterator, calls } = synchronousFastIterator([4, 9]);
	const modes = [];
	const input = readSourceInput(
		3,
		() => inputIterator,
		sourceContext("uncheckpointed-fast"),
		undefined,
		(synchronous) => modes.push(synchronous),
	);
	const reader = input[Symbol.asyncIterator]();

	assert.equal(reader[STREAM_FAST_NEXT_NO_FALLBACK], false);
	assert.deepEqual(reader[STREAM_FAST_NEXT](), {
		value: 4,
		timestamp: undefined,
	});
	assert.equal(reader[STREAM_FAST_NEXT_NO_FALLBACK], true);
	assert.deepEqual(reader[STREAM_FAST_NEXT](), {
		value: 9,
		timestamp: undefined,
	});
	assert.equal(reader[STREAM_FAST_NEXT](), STREAM_FAST_NEXT_DONE);
	assert.deepEqual(await reader.next(), { value: undefined, done: true });
	assert.deepEqual(modes, [true]);
	assert.deepEqual(calls, { fast: 3, fallback: 0 });
});

test("uncheckpointed fast reads observe aborts and wait for asynchronous close", async () => {
	const controller = new AbortController();
	const failure = new Error("source aborted during a fast read");
	const abortingIterator = {
		[Symbol.iterator]() {
			return this;
		},
		next() {
			throw new Error("fast read should not fall back");
		},
		[STREAM_FAST_NEXT](_signal) {
			controller.abort(failure);
			return "discarded";
		},
		[STREAM_FAST_NEXT_NO_FALLBACK]: true,
	};
	const aborting = readSourceInput(
		21,
		() => abortingIterator,
		sourceContext("uncheckpointed-fast-abort", { signal: controller.signal }),
	)[Symbol.asyncIterator]();
	assert.throws(
		() => aborting[STREAM_FAST_NEXT](controller.signal),
		(error) => error === failure,
	);

	let finishClose;
	const close = new Promise((resolve) => {
		finishClose = resolve;
	});
	const source = {
		open() {
			return {
				[Symbol.iterator]() {
					return this;
				},
				next() {
					throw new Error("close path should use fast next");
				},
				[STREAM_FAST_NEXT]() {
					return STREAM_FAST_NEXT_DONE;
				},
			};
		},
		close() {
			return close;
		},
	};
	const closing = readSourceInput(
		22,
		source,
		sourceContext("uncheckpointed-async-close"),
	)[Symbol.asyncIterator]();
	assert.equal(closing[STREAM_FAST_NEXT](), undefined);
	const pending = closing.next();
	finishClose();
	assert.deepEqual(await pending, { value: undefined, done: true });
});

test("uncheckpointed failed opens close once and return cleanly", async () => {
	let opened = false;
	const unopened = readSourceInput(
		25,
		() => {
			opened = true;
			return [];
		},
		sourceContext("uncheckpointed-return-before-open"),
	)[Symbol.asyncIterator]();
	assert.deepEqual(await unopened.return(), {
		value: undefined,
		done: true,
	});
	assert.equal(opened, false);

	const failure = new Error("source open failed");
	let closed = 0;
	const source = {
		open() {
			return Promise.reject(failure);
		},
		close() {
			closed += 1;
		},
	};
	const reader = readSourceInput(
		23,
		source,
		sourceContext("uncheckpointed-open-failure"),
	)[Symbol.asyncIterator]();
	await assert.rejects(reader.next(), (error) => error === failure);
	assert.deepEqual(await reader.return(), { value: undefined, done: true });
	assert.equal(closed, 1);

	const missingOpen = readSourceInput(
		24,
		{ close() {} },
		sourceContext("uncheckpointed-missing-open"),
	)[Symbol.asyncIterator]();
	await assert.rejects(
		missingOpen.next(),
		/does not provide an open function/u,
	);
	assert.deepEqual(await missingOpen.return(), {
		value: undefined,
		done: true,
	});
});

test("an abort-neutral fast read returns the record that aborts its signal", () => {
	const controller = new AbortController();
	const failure = new Error("fast source aborted after reading");
	const { iterator: inputIterator } = synchronousFastIterator([12], {
		abortNeutral: true,
		onFastRead(signal) {
			if (!signal.aborted) controller.abort(failure);
		},
	});
	const input = readSourceInput(
		4,
		() => inputIterator,
		sourceContext("abort-neutral-fast", { signal: controller.signal }),
	);
	const reader = input[Symbol.asyncIterator]();

	assert.deepEqual(reader[STREAM_FAST_NEXT](controller.signal), {
		value: 12,
		timestamp: undefined,
	});
	assert.throws(
		() => reader[STREAM_FAST_NEXT](controller.signal),
		(error) => error === failure,
	);
});

test("async source read failures keep the original error when iterator return throws", async () => {
	const controller = new AbortController();
	const failure = new Error("source read failed");
	const closeFailure = new Error("source close failed");
	let returned = 0;
	const source = () => ({
		[Symbol.asyncIterator]() {
			return {
				next() {
					throw failure;
				},
				return() {
					returned += 1;
					throw closeFailure;
				},
			};
		},
	});
	const reader = readSourceInput(
		5,
		source,
		sourceContext("async-source-read-failure", { signal: controller.signal }),
	)[Symbol.asyncIterator]();

	await assert.rejects(reader.next(), (error) => error === failure);
	assert.equal(returned, 1);
	assert.deepEqual(await reader.next(), { value: undefined, done: true });
});

test("aborting an async source read closes its pending iterator", async () => {
	const controller = new AbortController();
	const failure = new Error("source read aborted");
	let returned = 0;
	const source = () => ({
		[Symbol.asyncIterator]() {
			return {
				next() {
					return new Promise(() => {});
				},
				return() {
					returned += 1;
					return { value: undefined, done: true };
				},
			};
		},
	});
	const reader = readSourceInput(
		8,
		source,
		sourceContext("async-source-abort", { signal: controller.signal }),
	)[Symbol.asyncIterator]();
	const pending = reader.next();
	controller.abort(failure);

	await assert.rejects(pending, (error) => error === failure);
	assert.equal(returned, 1);
});

test("an async source that aborts while starting next keeps the abort reason", async () => {
	const controller = new AbortController();
	const failure = new Error("source aborted during next");
	let returned = 0;
	const source = () => ({
		[Symbol.asyncIterator]() {
			return {
				next() {
					controller.abort(failure);
					return Promise.resolve({ value: "discarded", done: false });
				},
				return() {
					returned += 1;
					return { value: undefined, done: true };
				},
			};
		},
	});
	const reader = readSourceInput(
		9,
		source,
		sourceContext("async-source-abort-start", { signal: controller.signal }),
	)[Symbol.asyncIterator]();

	await assert.rejects(reader.next(), (error) => error === failure);
	assert.equal(returned, 1);
});

test("a synchronous parallel source merges readers round-robin after one ends", async () => {
	const reads = [];
	const source = {
		createSubtaskSources(parallelism) {
			assert.equal(parallelism, 2);
			return [
				{
					open() {
						const { iterator, calls } = synchronousFastIterator([1]);
						reads.push(calls);
						return iterator;
					},
				},
				{
					open() {
						const { iterator, calls } = synchronousFastIterator([2, 4, 6]);
						reads.push(calls);
						return iterator;
					},
				},
			];
		},
	};
	const input = readParallelSource(
		6,
		source,
		2,
		sourceContext("parallel-source-fast"),
		[0, 1],
		false,
	);
	const reader = input[Symbol.asyncIterator]();
	assert.equal(reader[STREAM_FAST_NEXT_READERS], undefined);
	const first = reader[STREAM_FAST_NEXT]();
	assert.notEqual(first, undefined);
	assert.equal(reader[STREAM_FAST_NEXT_NO_FALLBACK], true);
	const output = [first.value];
	const fastReaders = reader[STREAM_FAST_NEXT_READERS];
	assert.ok(fastReaders);
	assert.equal(fastReaders.nextIndex, 1);
	assert.equal(fastReaders.prefetchedCount, 1);
	assert.equal(fastReaders.takePrefetched(0), undefined);
	const prefetched = fastReaders.takePrefetched(1);
	assert.deepEqual(prefetched, { value: 2, timestamp: undefined });
	output.push(prefetched.value);
	assert.equal(fastReaders.prefetchedCount, 0);
	while (true) {
		const element = reader[STREAM_FAST_NEXT]();
		if (element === STREAM_FAST_NEXT_DONE) break;
		assert.notEqual(element, undefined);
		output.push(element.value);
	}

	assert.deepEqual(output, [1, 2, 4, 6]);
	assert.deepEqual(reads, [
		{ fast: 2, fallback: 0 },
		{ fast: 4, fallback: 0 },
	]);
	assert.deepEqual(await reader.next(), { value: undefined, done: true });
});

test("parallel source reads fall back when a reader opens asynchronously", async () => {
	const source = {
		createSubtaskSources() {
			return [
				{
					async open() {
						return ["first"];
					},
				},
			];
		},
	};
	const reader = readParallelSource(
		7,
		source,
		1,
		sourceContext("parallel-source-async-open"),
		[0],
		false,
	)[Symbol.asyncIterator]();

	assert.equal(reader[STREAM_FAST_NEXT](), undefined);
	assert.deepEqual(await reader.next(), {
		value: { value: "first", timestamp: undefined },
		done: false,
	});
	assert.deepEqual(await reader.next(), { value: undefined, done: true });
});

test("parallel source initialization handles invalid sources and failed setup", async () => {
	const noSources = readParallelSource(
		16,
		{ createSubtaskSources: () => [] },
		1,
		sourceContext("parallel-source-wrong-count"),
		[0],
		false,
	)[Symbol.asyncIterator]();
	await assert.rejects(
		noSources.next(),
		/created 0 reader sources for parallelism 1/u,
	);
	assert.deepEqual(await noSources.return(), { value: undefined, done: true });

	const missingReader = readParallelSource(
		17,
		{ createSubtaskSources: () => [undefined] },
		1,
		sourceContext("parallel-source-missing-reader"),
		[0],
		false,
	)[Symbol.asyncIterator]();
	await assert.rejects(missingReader.next(), /missing reader 0/u);

	const setupFailure = new Error("parallel source setup failed");
	const failedSetup = readParallelSource(
		18,
		{ createSubtaskSources: () => Promise.reject(setupFailure) },
		1,
		sourceContext("parallel-source-async-failure"),
		[0],
		false,
	)[Symbol.asyncIterator]();
	await assert.rejects(failedSetup.next(), (error) => error === setupFailure);
	assert.deepEqual(await failedSetup.return(), {
		value: undefined,
		done: true,
	});
});

test("parallel source initialization checks aborts and restore support", async () => {
	const failure = new Error("parallel source stopped");
	const controller = new AbortController();
	controller.abort(failure);
	let created = 0;
	const aborted = readParallelSource(
		19,
		{
			createSubtaskSources() {
				created += 1;
				return [];
			},
		},
		1,
		sourceContext("parallel-source-aborted", { signal: controller.signal }),
		[0],
		false,
	)[Symbol.asyncIterator]();
	await assert.rejects(aborted.next(), (error) => error === failure);
	assert.equal(created, 0);

	const noRestore = readParallelSource(
		20,
		{
			supportsRestore: false,
			createSubtaskSources() {
				created += 1;
				return [];
			},
		},
		1,
		sourceContext("parallel-source-no-restore", {
			checkpointingEnabled: true,
		}),
		[0],
		false,
	)[Symbol.asyncIterator]();
	await assert.rejects(
		noRestore.next(),
		/does not support checkpoint restoration/u,
	);
	assert.equal(created, 0);
});

test("checkpointed source iterators can return or throw before opening", async () => {
	let opens = 0;
	const source = {
		supportsRestore: true,
		restoreState() {},
		snapshotState() {
			return 0;
		},
		open() {
			opens += 1;
			return [1];
		},
	};
	const context = sourceContext("checkpointed-source-closed-before-open", {
		checkpointingEnabled: true,
	});
	const returned = readSourceInput(10, source, context)[Symbol.asyncIterator]();
	assert.deepEqual(await returned.return("stopped"), {
		value: "stopped",
		done: true,
	});

	const failure = new Error("source iterator rejected before opening");
	const thrown = readSourceInput(11, source, context)[Symbol.asyncIterator]();
	await assert.rejects(thrown.throw(failure), (error) => error === failure);
	assert.equal(opens, 0);
});

test("synchronous readers prepare or defer a pending checkpoint", async () => {
	for (const defer of [false, true]) {
		const triggers = new CheckpointTriggerCoordinator(0n, 60_000);
		const context = attachCheckpointTriggers(
			sourceContext("sync-prepare", { checkpointingEnabled: true }),
			triggers,
		);
		let position = 0;
		const prepared = [];
		const iterator = readSourceInput(
			1,
			{
				checkpointMode: "read-boundary",
				restoreState() {},
				snapshotState: () => position,
				prepareCheckpoint(state, id) {
					prepared.push([state, id]);
					return defer ? undefined : state;
				},
				open() {
					triggers.requestCheckpoint();
					return {
						*[Symbol.iterator]() {
							position = 1;
							yield 42;
						},
					};
				},
			},
			context,
		)[Symbol.asyncIterator]();
		try {
			const first = (await iterator.next()).value;
			assert.deepEqual(prepared, [[0, 1n]]);
			if (defer) {
				assert.equal(first.value, 42);
				assert.equal((await iterator.next()).value.states.get("source:1"), 1);
			} else {
				assert.equal(first.states.get("source:1"), 0);
			}
		} finally {
			await iterator.return();
			triggers.fail(new Error("test finished"));
		}
	}
});

test("synchronous checkpointed readers close after return and throw", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 60_000);
	const returned = [];
	const closed = [];
	const makeSource = (label) => ({
		supportsRestore: true,
		restoreState() {},
		snapshotState() {
			return label;
		},
		open() {
			let read = false;
			return {
				[Symbol.iterator]() {
					return this;
				},
				next() {
					if (read) return { value: undefined, done: true };
					read = true;
					return { value: label, done: false };
				},
				return() {
					returned.push(label);
					return { value: undefined, done: true };
				},
			};
		},
		close() {
			closed.push(label);
		},
	});
	const context = attachCheckpointTriggers(
		sourceContext("checkpointed-source-sync-close", {
			checkpointingEnabled: true,
		}),
		triggers,
	);
	try {
		const returning = readSourceInput(12, makeSource("return"), context)[
			Symbol.asyncIterator
		]();
		assert.deepEqual(await returning.next(), {
			value: { value: "return", timestamp: undefined },
			done: false,
		});
		assert.deepEqual(await returning.return("done"), {
			value: "done",
			done: true,
		});

		const failure = new Error("stop synchronous checkpointed source");
		const throwing = readSourceInput(13, makeSource("throw"), context)[
			Symbol.asyncIterator
		]();
		assert.deepEqual(await throwing.next(), {
			value: { value: "throw", timestamp: undefined },
			done: false,
		});
		await assert.rejects(throwing.throw(failure), (error) => error === failure);
		assert.deepEqual(returned, ["return", "throw"]);
		assert.deepEqual(closed, ["return", "throw"]);
	} finally {
		triggers.close();
	}
});

test("asynchronous checkpointed delegates forward return and throw cleanup", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 60_000);
	const returned = [];
	const closed = [];
	const makeSource = (label) => ({
		supportsRestore: true,
		restoreState() {},
		snapshotState() {
			return label;
		},
		open() {
			let read = false;
			return {
				async next() {
					if (read) return { value: undefined, done: true };
					read = true;
					return { value: label, done: false };
				},
				async return() {
					returned.push(label);
					return { value: undefined, done: true };
				},
				[Symbol.asyncIterator]() {
					return this;
				},
			};
		},
		close() {
			closed.push(label);
		},
	});
	const context = attachCheckpointTriggers(
		sourceContext("checkpointed-source-async-close", {
			checkpointingEnabled: true,
		}),
		triggers,
	);
	try {
		const returning = readSourceInput(14, makeSource("return"), context)[
			Symbol.asyncIterator
		]();
		assert.deepEqual(await returning.next(), {
			value: { value: "return", timestamp: undefined },
			done: false,
		});
		assert.deepEqual(await returning.return("done"), {
			value: "done",
			done: true,
		});

		const failure = new Error("stop asynchronous checkpointed source");
		const throwing = readSourceInput(15, makeSource("throw"), context)[
			Symbol.asyncIterator
		]();
		assert.deepEqual(await throwing.next(), {
			value: { value: "throw", timestamp: undefined },
			done: false,
		});
		await assert.rejects(throwing.throw(failure), (error) => error === failure);
		assert.deepEqual(returned, ["return", "throw"]);
		assert.deepEqual(closed, ["return", "throw"]);
	} finally {
		triggers.close();
	}
});
