import assert from "node:assert/strict";
import test from "node:test";
import { collectSink, StreamExecutionEnvironment } from "../dist/index.js";

function values(result) {
	return result.sinks[0]?.value.map(({ value }) => value);
}

function failOnceGenerator(state) {
	return (async function* () {
		yield 1;
		yield 2;
		if (!state.failed) {
			state.failed = true;
			throw new Error("transient source failure");
		}
		yield 3;
	})();
}

test("a restart fails instead of succeeding when a one-shot async iterable was already read", async () => {
	const environment = new StreamExecutionEnvironment();
	environment.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	environment
		.fromAsyncIterable(failOnceGenerator({ failed: false }))
		.sinkTo(collectSink());
	await assert.rejects(
		environment.execute("one-shot-async-restart"),
		/pass a factory to fromAsyncIterable to allow restarts/u,
	);
});

test("an async iterable factory or a repeatable async iterable replays input on restart", async () => {
	const state = { failed: false };
	const factory = new StreamExecutionEnvironment();
	factory.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	factory
		.fromAsyncIterable(() => failOnceGenerator(state))
		.sinkTo(collectSink());
	assert.deepEqual(values(await factory.execute("factory-restart")), [1, 2, 3]);

	const repeatableState = { failed: false };
	const repeatable = new StreamExecutionEnvironment();
	repeatable.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	repeatable
		.fromAsyncIterable({
			[Symbol.asyncIterator]: () =>
				failOnceGenerator(repeatableState)[Symbol.asyncIterator](),
		})
		.sinkTo(collectSink());
	assert.deepEqual(
		values(await repeatable.execute("repeatable-restart")),
		[1, 2, 3],
	);
	assert.deepEqual(
		values(await repeatable.execute("repeatable-second-execution")),
		[1, 2, 3],
	);
});

test("a one-shot async iterable that shares its iterator cannot be read by a second execution", async () => {
	const shared = (async function* () {
		yield "once";
	})();
	const environment = new StreamExecutionEnvironment();
	environment
		.fromAsyncIterable({ [Symbol.asyncIterator]: () => shared })
		.sinkTo(collectSink());
	assert.deepEqual(values(await environment.execute("first")), ["once"]);
	await assert.rejects(
		environment.execute("second"),
		/one-shot async iterable that an earlier execution attempt already read/u,
	);
});

test("a restart fails instead of succeeding when a one-shot collection was already read", async () => {
	let failed = false;
	const environment = new StreamExecutionEnvironment();
	environment.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	environment
		.fromCollection(
			(function* () {
				yield "a";
				yield "b";
			})(),
		)
		.map((value) => {
			if (!failed) {
				failed = true;
				throw new Error("transient operator failure");
			}
			return value;
		})
		.sinkTo(collectSink());
	await assert.rejects(
		environment.execute("one-shot-collection-restart"),
		/pass an array or another repeatable iterable to allow restarts/u,
	);

	let arrayFailed = false;
	const repeatable = new StreamExecutionEnvironment();
	repeatable.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	repeatable
		.fromCollection(["a", "b"])
		.map((value) => {
			if (!arrayFailed) {
				arrayFailed = true;
				throw new Error("transient operator failure");
			}
			return value;
		})
		.sinkTo(collectSink());
	assert.deepEqual(
		values(await repeatable.execute("array-collection-restart")),
		["a", "b"],
	);
});

test("a parallel one-shot collection cannot be split again by a second execution", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromCollection(
			(function* () {
				yield 1;
				yield 2;
				yield 3;
			})(),
		)
		.setParallelism(2)
		.sinkTo(collectSink());
	assert.deepEqual(
		values(await environment.execute("first")).sort(),
		[1, 2, 3],
	);
	await assert.rejects(
		environment.execute("second"),
		/one-shot iterable that an earlier execution attempt already read/u,
	);
});
