import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
import {
	asyncWaitTransform,
	exponentialBackoffAsyncRetryStrategy,
	fixedDelayAsyncRetryStrategy,
	rescaleAsyncWaitState,
	validateAsyncWaitOptions,
} from "../dist/stream/async-io.js";
import {
	ListStateDescriptor,
	OperatorStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";

function context(overrides = {}) {
	return {
		executionId: "async-io-test",
		jobName: "async-io-test",
		signal: new AbortController().signal,
		restoredState: new Map(),
		...overrides,
	};
}

async function collect(input) {
	const output = [];
	for await (const value of input) output.push(value);
	return output;
}

async function* from(values) {
	yield* values;
}

/** Yields `values`, then ends only once `open` settles. */
async function* fromUntil(values, open) {
	yield* values;
	await open;
}

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

test("async wait validates settings and retry strategies", async () => {
	validateAsyncWaitOptions({ capacity: 2, timeoutMs: 10 });
	validateAsyncWaitOptions({
		capacity: 1,
		timeoutMs: 2_147_483_647,
		outputMode: "unordered",
		retryStrategy: {
			canRetry: () => false,
			getBackoffTimeMillis: () => 0,
			getRetryPredicate: () => ({}),
		},
	});
	assert.throws(
		() => validateAsyncWaitOptions(null),
		/options must be an object/u,
	);
	assert.throws(
		() => validateAsyncWaitOptions({ capacity: 0, timeoutMs: 1 }),
		/capacity/u,
	);
	assert.throws(
		() => validateAsyncWaitOptions({ capacity: 1.5, timeoutMs: 1 }),
		/capacity/u,
	);
	assert.throws(
		() => validateAsyncWaitOptions({ capacity: 1, timeoutMs: 0 }),
		/timeoutMs/u,
	);
	assert.throws(
		() => validateAsyncWaitOptions({ capacity: 1, timeoutMs: 2_147_483_648 }),
		/timeoutMs/u,
	);
	assert.throws(
		() =>
			validateAsyncWaitOptions({
				capacity: 1,
				timeoutMs: 1,
				outputMode: "other",
			}),
		/outputMode/u,
	);
	assert.throws(
		() =>
			validateAsyncWaitOptions({
				capacity: 1,
				timeoutMs: 1,
				retryStrategy: {},
			}),
		/Flink strategy methods/u,
	);
	const validRetryMethods = {
		canRetry: () => false,
		getBackoffTimeMillis: () => 0,
		getRetryPredicate: () => ({}),
	};
	for (const [predicate, pattern] of [
		[{ resultPredicate: true }, /resultPredicate/u],
		[{ exceptionPredicate: true }, /exceptionPredicate/u],
		[1, /retry predicate/u],
	]) {
		const transform = asyncWaitTransform(
			() => ({ asyncInvoke() {} }),
			() => 1,
			"invalid-retry-predicate",
			{
				capacity: 1,
				timeoutMs: 1,
				retryStrategy: {
					...validRetryMethods,
					getRetryPredicate: () => predicate,
				},
			},
		);
		await assert.rejects(collect(transform(from([]), context())), pattern);
	}

	const resultPredicate = (values) => values[0] === "retry";
	const exceptionPredicate = (error) => error === "transient";
	const fixed = fixedDelayAsyncRetryStrategy({
		maxAttempts: 2,
		backoffTimeMs: 5,
		resultPredicate,
		exceptionPredicate,
	});
	assert.equal(fixed.canRetry(1), true);
	assert.equal(fixed.canRetry(3), false);
	assert.equal(fixed.getBackoffTimeMillis(2), 5);
	assert.equal(fixed.getRetryPredicate().resultPredicate, resultPredicate);
	assert.equal(
		fixed.getRetryPredicate().exceptionPredicate,
		exceptionPredicate,
	);

	const exponentialResultPredicate = () => false;
	const exponential = exponentialBackoffAsyncRetryStrategy({
		maxAttempts: 4,
		initialDelayMs: 3,
		maxDelayMs: 10,
		multiplier: 2,
		resultPredicate: exponentialResultPredicate,
	});
	assert.deepEqual(
		[0, 1, 2, 3, 4].map(exponential.getBackoffTimeMillis),
		[3, 3, 6, 10, 10],
	);
	assert.equal(
		exponential.getRetryPredicate().resultPredicate,
		exponentialResultPredicate,
	);
	assert.throws(
		() => fixedDelayAsyncRetryStrategy(null),
		/options must be an object/u,
	);
	assert.throws(
		() => fixedDelayAsyncRetryStrategy({ maxAttempts: 0, backoffTimeMs: 1 }),
		/maxAttempts/u,
	);
	assert.throws(
		() => fixedDelayAsyncRetryStrategy({ maxAttempts: 1, backoffTimeMs: 0 }),
		/delay/u,
	);
	assert.throws(
		() => exponentialBackoffAsyncRetryStrategy(null),
		/options must be an object/u,
	);
	assert.throws(
		() =>
			exponentialBackoffAsyncRetryStrategy({
				maxAttempts: 1,
				initialDelayMs: 1,
				maxDelayMs: 0,
				multiplier: 2,
			}),
		/maxDelayMs/u,
	);
	assert.throws(
		() =>
			exponentialBackoffAsyncRetryStrategy({
				maxAttempts: 1,
				initialDelayMs: 1,
				maxDelayMs: 2,
				multiplier: 0,
			}),
		/multiplier/u,
	);
});

test("async wait preserves ordered results and snapshots requests at barriers", async () => {
	const releaseRequests = deferred();
	const checkpointEmitted = deferred();
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	let closed = false;
	const transform = asyncWaitTransform(
		() => ({
			open(runtime) {
				runtime
					.getListState(new ListStateDescriptor("requests"))
					.add("started");
			},
			asyncInvoke(value, future) {
				releaseRequests.promise.then(() => future.complete([`done-${value}`]));
			},
			close() {
				closed = true;
			},
		}),
		() => 5,
		"async-map",
		{ capacity: 3, timeoutMs: 1000 },
	);
	const task = (async () => {
		const output = [];
		for await (const element of transform(
			from([
				{ value: "first", timestamp: 3 },
				{ value: "second", timestamp: 4 },
				barrier,
				{ kind: "watermark", timestamp: 9 },
			]),
			context(),
		)) {
			output.push(element);
			if (element.kind === "checkpoint") checkpointEmitted.resolve();
		}
		return output;
	})();
	await checkpointEmitted.promise;
	releaseRequests.resolve();
	const output = await task;
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[
			{ value: "done-first", timestamp: 3 },
			{ value: "done-second", timestamp: 4 },
		],
	);
	const saved = output.find((element) => element.kind === "checkpoint");
	assert.ok(saved);
	const snapshot = saved.states.get("operator:5");
	assert.equal(snapshot.kind, "async-wait");
	assert.deepEqual(snapshot.pendingRecords, [
		{ value: "first", timestamp: 3 },
		{ value: "second", timestamp: 4 },
	]);
	assert.equal(snapshot.functionState.entries.size, 1);
	assert.deepEqual(output.at(-1), { kind: "watermark", timestamp: 9 });
	assert.equal(closed, true);
});

test("async wait checkpoints isolate pending records and function state", async () => {
	const release = deferred();
	const checkpointEmitted = deferred();
	const record = { value: { count: 1 } };
	const transform = asyncWaitTransform(
		() => ({
			open(runtime) {
				runtime
					.getListState(new ListStateDescriptor("requests"))
					.add({ count: 1 });
			},
			asyncInvoke(_value, future) {
				release.promise.then(() => future.complete([]));
			},
		}),
		() => 5,
		"async-map",
		{ capacity: 2, timeoutMs: 1000 },
	);
	const task = (async () => {
		let saved;
		for await (const element of transform(
			from([
				record,
				{ kind: "checkpoint", checkpointId: 1n, states: new Map() },
			]),
			context(),
		)) {
			if (element.kind === "checkpoint") {
				saved = element.states.get("operator:5");
				checkpointEmitted.resolve();
			}
		}
		return saved;
	})();
	await checkpointEmitted.promise;
	record.value.count = 2;
	release.resolve();
	const saved = await task;
	assert.deepEqual(saved.pendingRecords, [{ value: { count: 1 } }]);
	assert.deepEqual(
		[...saved.functionState.entries.values()][0].values.get("requests"),
		[{ count: 1 }],
	);
});

test("async wait emits results in input order by default when requests finish in reverse", async () => {
	async function run(options) {
		const env = new StreamExecutionEnvironment();
		const pending = [];
		const finished = [];
		const output = [];
		env
			.fromElements(1, 2, 3, 4)
			.asyncWait(
				() => ({
					asyncInvoke(value, result) {
						pending.push(() => {
							finished.push(value);
							result.complete([value * 10]);
						});
						// Once all four requests are in flight, finish them last first.
						if (pending.length === 4) {
							setImmediate(() => {
								for (const finish of pending.reverse()) finish();
							});
						}
					},
				}),
				{ capacity: 4, timeoutMs: 60_000, ...options },
			)
			.forEach((value) => {
				output.push(value);
			});
		await env.execute("async-wait-output-order");
		return { finished, output };
	}

	const ordered = await run({});
	assert.deepEqual(ordered.finished, [4, 3, 2, 1]);
	assert.deepEqual(ordered.output, [10, 20, 30, 40]);
	const unordered = await run({ outputMode: "unordered" });
	assert.deepEqual(unordered.finished, [4, 3, 2, 1]);
	assert.deepEqual(unordered.output, [40, 30, 20, 10]);
});

test("async wait supports unordered output, restore, and terminal checkpoint fences", async () => {
	const order = [];
	const transform = asyncWaitTransform(
		() => ({
			asyncInvoke(value, future) {
				if (value === 1)
					setTimeout(() => {
						order.push(1);
						future.complete([1]);
					}, 15);
				else {
					order.push(value);
					future.complete([value]);
				}
			},
		}),
		() => 7,
		"unordered-async-map",
		{ capacity: 2, timeoutMs: 1000, outputMode: "unordered" },
	);
	const terminal = {
		kind: "checkpoint",
		checkpointId: 2n,
		isTerminal: true,
		states: new Map(),
	};
	const output = await collect(
		transform(
			from([{ value: 1, timestamp: 1 }, { value: 2, timestamp: 2 }, terminal]),
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[
			{ value: 2, timestamp: 2 },
			{ value: 1, timestamp: 1 },
		],
	);
	assert.deepEqual(order, [2, 1]);
	assert.deepEqual(output.at(-1).states.get("operator:7").pendingRecords, []);

	const restored = asyncWaitTransform(
		() => ({
			asyncInvoke(value, future) {
				future.complete([`restored:${value}`]);
			},
		}),
		() => 7,
		"restored-async-map",
		{ capacity: 1, timeoutMs: 1000 },
	);
	const resumed = await collect(
		restored(
			from([]),
			context({
				restoredState: new Map([
					[
						"operator:7",
						{
							kind: "async-wait",
							version: 1,
							functionState: undefined,
							pendingRecords: [{ value: "pending", timestamp: 12 }],
						},
					],
				]),
			}),
		),
	);
	assert.deepEqual(resumed, [{ value: "restored:pending", timestamp: 12 }]);
});

test("async retry strategies retry maxAttempts times and then fail", async () => {
	const strategies = {
		fixed: fixedDelayAsyncRetryStrategy({
			maxAttempts: 2,
			backoffTimeMs: 1,
			exceptionPredicate: () => true,
		}),
		exponential: exponentialBackoffAsyncRetryStrategy({
			maxAttempts: 2,
			initialDelayMs: 1,
			maxDelayMs: 2,
			multiplier: 2,
			exceptionPredicate: () => true,
		}),
	};
	for (const [name, strategy] of Object.entries(strategies)) {
		// The first call is attempt 1; maxAttempts counts the retries after it.
		assert.equal(strategy.canRetry(2), true, name);
		assert.equal(strategy.canRetry(3), false, name);
		let attempts = 0;
		// The end of input stops retries, so keep the input open until the
		// last attempt.
		const exhausted = deferred();
		const transform = asyncWaitTransform(
			() => ({
				asyncInvoke(_value, future) {
					attempts += 1;
					if (attempts === 3) exhausted.resolve();
					future.completeExceptionally(new Error(`attempt ${attempts}`));
				},
			}),
			() => 1,
			`retry-until-exhausted-${name}`,
			{ capacity: 1, timeoutMs: 1_000, retryStrategy: strategy },
		);
		await assert.rejects(
			collect(
				transform(
					fromUntil([{ value: "x", timestamp: 1 }], exhausted.promise),
					context(),
				),
			),
			/attempt 3/,
			name,
		);
		assert.equal(attempts, 3, name);
	}
});

test("async wait retries results and exceptions, then handles timeout", async () => {
	const resultStrategy = fixedDelayAsyncRetryStrategy({
		maxAttempts: 2,
		backoffTimeMs: 1,
		resultPredicate: (values) => values[0] === "retry",
	});
	let resultAttempts = 0;
	const resultTransform = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				resultAttempts += 1;
				future.complete([resultAttempts === 1 ? "retry" : "accepted"]);
			},
		}),
		() => 1,
		"retry-result",
		{ capacity: 1, timeoutMs: 100, retryStrategy: resultStrategy },
	);
	assert.deepEqual(
		await collect(
			resultTransform(from([{ value: "x", timestamp: 1 }]), context()),
		),
		[{ value: "accepted", timestamp: 1 }],
	);
	assert.equal(resultAttempts, 2);

	const exceptionStrategy = exponentialBackoffAsyncRetryStrategy({
		maxAttempts: 2,
		initialDelayMs: 1,
		maxDelayMs: 2,
		multiplier: 2,
		exceptionPredicate: (error) => error === "temporary",
	});
	let exceptionAttempts = 0;
	const exceptionTransform = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				exceptionAttempts += 1;
				if (exceptionAttempts === 1) future.completeExceptionally("temporary");
				else future.complete(["recovered"]);
			},
		}),
		() => 2,
		"retry-exception",
		{ capacity: 1, timeoutMs: 100, retryStrategy: exceptionStrategy },
	);
	assert.deepEqual(
		await collect(
			exceptionTransform(from([{ value: "x", timestamp: 2 }]), context()),
		),
		[{ value: "recovered", timestamp: 2 }],
	);
	assert.equal(exceptionAttempts, 2);

	let timeoutClosed = false;
	const timeoutTransform = asyncWaitTransform(
		() => ({
			asyncInvoke() {},
			timeout(_value, future) {
				future.complete(["timeout-result"]);
			},
			close() {
				timeoutClosed = true;
			},
		}),
		() => 3,
		"timeout-async",
		{ capacity: 1, timeoutMs: 5 },
	);
	assert.deepEqual(
		await collect(
			timeoutTransform(from([{ value: "slow", timestamp: 5 }]), context()),
		),
		[{ value: "timeout-result", timestamp: 5 }],
	);
	assert.equal(timeoutClosed, true);

	const failureTransform = asyncWaitTransform(
		() => ({ asyncInvoke() {} }),
		() => 4,
		"timeout-failure",
		{ capacity: 1, timeoutMs: 5 },
	);
	await assert.rejects(
		collect(
			failureTransform(from([{ value: "slow", timestamp: 1 }]), context()),
		),
		/timed out after 5 ms/u,
	);
});

test("async wait closes retry timers at end of input and reports callback failures", async () => {
	let attempts = 0;
	const retryAtEnd = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				attempts += 1;
				future.complete([attempts === 1 ? "retry" : "accepted"]);
			},
		}),
		() => 10,
		"retry-at-end",
		{
			capacity: 2,
			timeoutMs: 1_000,
			retryStrategy: {
				canRetry: () => true,
				getBackoffTimeMillis: () => 60_000,
				getRetryPredicate: () => ({ resultPredicate: () => true }),
			},
		},
	);
	const delayedEnd = (async function* () {
		yield { value: "request", timestamp: 1 };
		await new Promise((resolve) => setImmediate(resolve));
	})();
	assert.deepEqual(await collect(retryAtEnd(delayedEnd, context())), [
		{ value: "accepted", timestamp: 1 },
	]);
	assert.equal(attempts, 2);

	const inputFailure = new Error("input iterator failed");
	const inputFailureTransform = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				future.complete([]);
			},
		}),
		() => 11,
		"input-failure",
		{ capacity: 1, timeoutMs: 1_000 },
	);
	// biome-ignore lint/correctness/useYield: the input fails before its first record.
	const brokenInput = (async function* () {
		throw inputFailure;
	})();
	await assert.rejects(
		collect(inputFailureTransform(brokenInput, context())),
		(error) => error === inputFailure,
	);

	const invalidPredicate = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				future.complete(["retry"]);
			},
		}),
		() => 12,
		"invalid-predicate",
		{
			capacity: 1,
			timeoutMs: 1_000,
			retryStrategy: {
				canRetry: () => true,
				getBackoffTimeMillis: () => 1,
				getRetryPredicate: () => ({ resultPredicate: true }),
			},
		},
	);
	await assert.rejects(
		collect(invalidPredicate(from([{ value: 1, timestamp: 1 }]), context())),
		/resultPredicate must be a function/u,
	);

	const missingPredicate = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				future.complete(["retry"]);
			},
		}),
		() => 121,
		"missing-retry-predicate",
		{
			capacity: 1,
			timeoutMs: 1_000,
			retryStrategy: {
				canRetry: () => true,
				getBackoffTimeMillis: () => 1,
				getRetryPredicate: () => undefined,
			},
		},
	);
	await assert.rejects(
		collect(missingPredicate(from([{ value: 1, timestamp: 1 }]), context())),
		/must provide a retry predicate/u,
	);

	const invalidExceptionPredicate = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				future.completeExceptionally("retry");
			},
		}),
		() => 122,
		"invalid-exception-predicate",
		{
			capacity: 1,
			timeoutMs: 1_000,
			retryStrategy: {
				canRetry: () => true,
				getBackoffTimeMillis: () => 1,
				getRetryPredicate: () => ({ exceptionPredicate: true }),
			},
		},
	);
	await assert.rejects(
		collect(
			invalidExceptionPredicate(from([{ value: 1, timestamp: 1 }]), context()),
		),
		/exceptionPredicate must be a function/u,
	);

	const sharedFunction = asyncWaitTransform(
		() => ({ asyncInvoke() {} }),
		() => 123,
		"shared-async-function",
		{ capacity: 1, timeoutMs: 1_000 },
		true,
	);
	await assert.rejects(
		collect(sharedFunction(from([]), context({ subtaskIndex: 1 }))),
		/created by a factory/u,
	);

	const invalidRetryResult = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				future.complete(["retry"]);
			},
		}),
		() => 13,
		"invalid-retry-result",
		{
			capacity: 1,
			timeoutMs: 1_000,
			retryStrategy: {
				canRetry: () => "yes",
				getBackoffTimeMillis: () => -1,
				getRetryPredicate: () => ({ resultPredicate: () => true }),
			},
		},
	);
	await assert.rejects(
		collect(invalidRetryResult(from([{ value: 1, timestamp: 1 }]), context())),
		/canRetry\(\) must return a boolean/u,
	);

	const invalidBackoff = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				future.complete(["retry"]);
			},
		}),
		() => 14,
		"invalid-backoff",
		{
			capacity: 1,
			timeoutMs: 1_000,
			retryStrategy: {
				canRetry: () => true,
				getBackoffTimeMillis: () => -1,
				getRetryPredicate: () => ({ resultPredicate: () => true }),
			},
		},
	);
	await assert.rejects(
		collect(invalidBackoff(from([{ value: 1, timestamp: 1 }]), context())),
		/backoff must be an integer/u,
	);

	const timeoutFailure = asyncWaitTransform(
		() => ({
			asyncInvoke() {},
			timeout() {
				throw new Error("timeout callback failed");
			},
		}),
		() => 15,
		"timeout-callback-failure",
		{ capacity: 1, timeoutMs: 5 },
	);
	await assert.rejects(
		collect(timeoutFailure(from([{ value: 1, timestamp: 1 }]), context())),
		/timeout callback failed/u,
	);

	const resultIterationFailure = new Error("result iteration failed");
	const invalidResults = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				future.complete({
					[Symbol.iterator]() {
						throw resultIterationFailure;
					},
				});
			},
		}),
		() => 124,
		"invalid-result-iterable",
		{ capacity: 1, timeoutMs: 1_000 },
	);
	await assert.rejects(
		collect(invalidResults(from([{ value: 1, timestamp: 1 }]), context())),
		(error) => error === resultIterationFailure,
	);

	const invokeFailure = new Error("async invoke failed");
	const synchronousFailure = asyncWaitTransform(
		() => ({
			asyncInvoke() {
				throw invokeFailure;
			},
		}),
		() => 125,
		"synchronous-invoke-failure",
		{ capacity: 1, timeoutMs: 1_000 },
	);
	await assert.rejects(
		collect(synchronousFailure(from([{ value: 1, timestamp: 1 }]), context())),
		(error) => error === invokeFailure,
	);

	const timedOut = deferred();
	const retryTimerTimeout = asyncWaitTransform(
		() => ({
			attempts: 0,
			asyncInvoke(_value, future) {
				this.attempts += 1;
				future.complete(["retry"]);
			},
			timeout(_value, future) {
				timedOut.resolve();
				future.complete(["timeout"]);
			},
		}),
		() => 126,
		"timeout-clears-retry-timer",
		{
			capacity: 1,
			timeoutMs: 10,
			retryStrategy: {
				canRetry: () => true,
				getBackoffTimeMillis: () => 1_000,
				getRetryPredicate: () => ({ resultPredicate: () => true }),
			},
		},
	);
	assert.deepEqual(
		await collect(
			retryTimerTimeout(
				fromUntil([{ value: 1, timestamp: 1 }], timedOut.promise),
				context(),
			),
		),
		[{ value: "timeout", timestamp: 1 }],
	);
});

test("async wait state rescaling repartitions pending records and function state", async () => {
	const backend0 = new OperatorStateBackend();
	backend0.getUnionListState(new ListStateDescriptor("shared")).add("left");
	const backend1 = new OperatorStateBackend();
	backend1.getUnionListState(new ListStateDescriptor("shared")).add("right");
	const record = (value) => ({ value, timestamp: value.length });
	const states = new Map([
		[
			0,
			{
				kind: "async-wait",
				version: 1,
				functionState: backend0.snapshot(),
				pendingRecords: [record("a"), record("b")],
			},
		],
		[
			1,
			{
				kind: "async-wait",
				version: 1,
				functionState: backend1.snapshot(),
				pendingRecords: [record("c")],
			},
		],
	]);
	const rescaled = await rescaleAsyncWaitState(
		() => ({}),
		states,
		2,
		2,
		context(),
		async (item, parallelism, maxParallelism, hash) => {
			assert.equal(parallelism, 2);
			assert.equal(maxParallelism, 4);
			assert.equal(hash, "flink-murmur-v1");
			return item.value === "b" ? 0 : 1;
		},
		4,
	);
	assert.deepEqual(rescaled.get(0).pendingRecords, [record("b")]);
	assert.deepEqual(rescaled.get(1).pendingRecords, [record("a"), record("c")]);
	assert.deepEqual(
		new OperatorStateBackend(rescaled.get(0).functionState)
			.getUnionListState(new ListStateDescriptor("shared"))
			.get(),
		["left", "right"],
	);
	const singleRescaled = await rescaleAsyncWaitState(
		() => ({
			rescaleState: (_oldParallelism, _newParallelism, state) => state,
		}),
		new Map([
			[
				undefined,
				{
					kind: "async-wait",
					version: 1,
					functionState: new OperatorStateBackend().snapshot(),
					pendingRecords: [],
				},
			],
		]),
		1,
		1,
		context(),
	);
	assert.deepEqual([...singleRescaled.keys()], [undefined]);
	await assert.rejects(
		rescaleAsyncWaitState(() => ({}), new Map(), 0, 1, context()),
		/parallelism/u,
	);
	await assert.rejects(
		rescaleAsyncWaitState(() => ({}), new Map(), 1, 2, context()),
		/every subtask/u,
	);
	await assert.rejects(
		rescaleAsyncWaitState(
			() => ({}),
			new Map([
				[
					0,
					{
						kind: "async-wait",
						version: 1,
						functionState: undefined,
						pendingRecords: [{ value: "x", timestamp: "bad" }],
					},
				],
			]),
			1,
			1,
			context(),
		),
		/Invalid async wait pending/u,
	);
	await assert.rejects(
		rescaleAsyncWaitState(
			() => ({}),
			new Map([
				[
					0,
					{
						kind: "async-wait",
						version: 2,
						functionState: undefined,
						pendingRecords: [],
					},
				],
			]),
			1,
			1,
			context(),
		),
		/Invalid async wait operator/u,
	);
	await assert.rejects(
		rescaleAsyncWaitState(
			() => ({}),
			new Map([
				[
					0,
					{
						kind: "async-wait",
						version: 1,
						functionState: undefined,
						pendingRecords: [record("x")],
					},
				],
			]),
			1,
			2,
			context(),
			() => 2,
		),
		/invalid subtask/u,
	);
	await assert.rejects(
		rescaleAsyncWaitState(
			() => ({}),
			new Map([
				[
					0,
					{
						kind: "async-wait",
						version: 1,
						functionState: undefined,
						pendingRecords: [],
					},
				],
				[
					2,
					{
						kind: "async-wait",
						version: 1,
						functionState: undefined,
						pendingRecords: [],
					},
				],
			]),
			2,
			2,
			context(),
		),
		/invalid saved subtask index/u,
	);

	const invalidRecords = [
		null,
		{ timestamp: 1 },
		{ value: "x", timestamp: "1" },
		{ value: "x", timestamp: 1, sourceSplitId: "" },
		{ value: "x", timestamp: 1, sourceOperatorId: 1 },
		{ value: "x", timestamp: 1, sourceOperatorId: 0, sourceSubtaskIndex: -1 },
		{ value: "x", timestamp: 1, sourceOperatorId: 1, sourceSubtaskIndex: -1 },
	];
	for (const invalidRecord of invalidRecords) {
		await assert.rejects(
			rescaleAsyncWaitState(
				() => ({}),
				new Map([
					[
						undefined,
						{
							kind: "async-wait",
							version: 1,
							functionState: undefined,
							pendingRecords: [invalidRecord],
						},
					],
				]),
				1,
				1,
				context(),
			),
			/Invalid async wait pending/u,
		);
	}
});

test("async wait rescaling delegates unsupported function state to its rich hook", async () => {
	const backend = new OperatorStateBackend();
	backend.getState(new ValueStateDescriptor("local-value")).update("kept");
	const saved = {
		kind: "async-wait",
		version: 1,
		functionState: backend.snapshot(),
		pendingRecords: [{ value: "pending", timestamp: 9 }],
	};
	let hookCalls = 0;
	const rescaled = await rescaleAsyncWaitState(
		() => ({
			rescaleState(_oldParallelism, _newParallelism, states) {
				hookCalls += 1;
				const state = states.get(undefined);
				return new Map([
					[0, state],
					[1, state],
				]);
			},
		}),
		new Map([[undefined, saved]]),
		1,
		2,
		context(),
	);
	assert.equal(hookCalls, 1);
	assert.deepEqual([...rescaled.keys()], [0, 1]);
	assert.deepEqual(rescaled.get(0).pendingRecords, [saved.pendingRecords[0]]);
	assert.deepEqual(rescaled.get(1).pendingRecords, []);

	await assert.rejects(
		rescaleAsyncWaitState(
			() => ({ rescaleState: () => new Map([[0, {}]]) }),
			new Map([[undefined, saved]]),
			1,
			2,
			context(),
		),
		/omitted a subtask/u,
	);
	await assert.rejects(
		rescaleAsyncWaitState(
			() => ({
				rescaleState: () =>
					new Map([
						[0, {}],
						[2, {}],
					]),
			}),
			new Map([[undefined, saved]]),
			1,
			2,
			context(),
		),
		/omitted a subtask/u,
	);
});

test("async wait cancellation closes the pending request and input iterator", async () => {
	const controller = new AbortController();
	let functionClosed = false;
	let inputClosed = false;
	// Like an upstream operator, the input stops reading when the job is
	// cancelled.
	const input = (async function* () {
		try {
			yield { value: "pending", timestamp: 1 };
			await new Promise((resolve) =>
				controller.signal.addEventListener("abort", resolve, { once: true }),
			);
		} finally {
			inputClosed = true;
		}
	})();
	const transform = asyncWaitTransform(
		() => ({
			asyncInvoke() {},
			close() {
				functionClosed = true;
			},
		}),
		() => 12,
		"cancelled-async-map",
		{ capacity: 1, timeoutMs: 1000 },
	);
	const running = collect(
		transform(input, context({ signal: controller.signal })),
	);
	await new Promise((resolve) => setImmediate(resolve));
	controller.abort(new Error("async wait cancelled"));
	await assert.rejects(running, /async wait cancelled/u);
	assert.equal(functionClosed, true);
	assert.equal(inputClosed, true);

	const alreadyAborted = new AbortController();
	alreadyAborted.abort(new Error("already stopped"));
	await assert.rejects(
		collect(transform(from([]), context({ signal: alreadyAborted.signal }))),
		/already stopped/u,
	);
});

test("async wait ignores duplicate result completion and uses abort fallback reasons", async () => {
	const duplicateCompletion = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				future.complete(["first"]);
				future.complete(["duplicate"]);
			},
		}),
		() => 99,
		"duplicate-result-completion",
		{ capacity: 1, timeoutMs: 1_000 },
	);
	assert.deepEqual(
		await collect(
			duplicateCompletion(
				from([{ value: "request", timestamp: 1 }]),
				context(),
			),
		),
		[{ value: "first", timestamp: 1 }],
	);

	const signal = {
		aborted: false,
		reason: undefined,
		throwIfAborted() {},
		addEventListener(_type, listener) {
			this.aborted = true;
			listener();
		},
		removeEventListener() {},
	};
	const aborted = asyncWaitTransform(
		() => ({ asyncInvoke() {} }),
		() => 100,
		"abort-without-reason",
		{ capacity: 1, timeoutMs: 1_000 },
	);
	await assert.rejects(
		collect(
			aborted(from([{ value: "request", timestamp: 1 }]), context({ signal })),
		),
		/Stream execution aborted/u,
	);
});

test("async wait discards late completions and cancels retries during abort", async () => {
	const completedController = new AbortController();
	const completedBeforeAbort = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				future.complete(["ready"]);
				completedController.abort(new Error("aborted after completion"));
			},
		}),
		() => 101,
		"abort-after-completion",
		{ capacity: 1, timeoutMs: 1_000 },
	);
	await assert.rejects(
		collect(
			completedBeforeAbort(
				from([{ value: "request", timestamp: 1 }]),
				context({ signal: completedController.signal }),
			),
		),
		/aborted after completion/u,
	);

	const retryController = new AbortController();
	let attempts = 0;
	const retryBeforeAbort = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				attempts += 1;
				future.complete(["retry"]);
				retryController.abort(new Error("aborted during retry wait"));
			},
		}),
		() => 102,
		"abort-during-retry-wait",
		{
			capacity: 1,
			timeoutMs: 1_000,
			retryStrategy: {
				canRetry: () => true,
				getBackoffTimeMillis: () => 60_000,
				getRetryPredicate: () => ({ resultPredicate: () => true }),
			},
		},
	);
	await assert.rejects(
		collect(
			retryBeforeAbort(
				from([{ value: "request", timestamp: 1 }]),
				context({ signal: retryController.signal }),
			),
		),
		/aborted during retry wait/u,
	);
	assert.equal(attempts, 1);

	let originalFuture;
	const timeout = asyncWaitTransform(
		() => ({
			asyncInvoke(_value, future) {
				originalFuture = future;
			},
			timeout(_value, future) {
				future.complete(["timed-out"]);
			},
		}),
		() => 103,
		"late-completion-after-timeout",
		{ capacity: 1, timeoutMs: 5 },
	);
	assert.deepEqual(
		await collect(
			timeout(from([{ value: "request", timestamp: 1 }]), context()),
		),
		[{ value: "timed-out", timestamp: 1 }],
	);
	originalFuture.complete(["too-late"]);
	await new Promise((resolve) => setImmediate(resolve));
});

test("async wait keeps a request pending when input ends before its result", async () => {
	const result = deferred();
	const started = deferred();
	const inputEnded = deferred();
	const transform = asyncWaitTransform(
		() => ({
			asyncInvoke(value, future) {
				started.resolve();
				result.promise.then(() => future.complete([`done:${value}`]));
			},
		}),
		() => 104,
		"input-ends-before-result",
		{ capacity: 2, timeoutMs: 1_000 },
	);
	const output = collect(
		transform(
			(async function* () {
				yield { value: "request", timestamp: 1 };
				inputEnded.resolve();
			})(),
			context(),
		),
	);
	await started.promise;
	await inputEnded.promise;
	await new Promise((resolve) => setImmediate(resolve));
	result.resolve();
	assert.deepEqual(await output, [{ value: "done:request", timestamp: 1 }]);
});

test("async wait rescaling fills missing subtask state and supports one-subtask restore", async () => {
	const savedBackend = new OperatorStateBackend();
	savedBackend.getState(new ValueStateDescriptor("non-union")).update("saved");
	let receivedEmptyState = false;
	const partial = await rescaleAsyncWaitState(
		() => ({
			rescaleState(_oldParallelism, _newParallelism, states) {
				receivedEmptyState = states.get(1)?.entries.size === 0;
				return new Map([
					[0, states.get(0)],
					[1, states.get(1)],
				]);
			},
		}),
		new Map([
			[
				0,
				{
					kind: "async-wait",
					version: 1,
					functionState: savedBackend.snapshot(),
					pendingRecords: [],
				},
			],
			[
				1,
				{
					kind: "async-wait",
					version: 1,
					functionState: undefined,
					pendingRecords: [],
				},
			],
		]),
		2,
		2,
		context(),
	);
	assert.equal(receivedEmptyState, true);
	assert.equal(partial.size, 2);

	const emptySingle = await rescaleAsyncWaitState(
		() => ({}),
		new Map([
			[
				undefined,
				{
					kind: "async-wait",
					version: 1,
					functionState: undefined,
					pendingRecords: [],
				},
			],
		]),
		1,
		1,
		context(),
	);
	assert.deepEqual([...emptySingle.keys()], [undefined]);
});
