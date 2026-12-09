import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";

// Each job below waits out the 6 s stop grace period, so the tests run
// concurrently.
const options = { timeout: 30_000 };

const unhandled = [];
process.on("unhandledRejection", (error) => unhandled.push(error));

function forever() {
	return new Promise(() => {});
}

function deferred() {
	let resolve;
	let reject;
	const promise = new Promise((resolvePromise, rejectPromise) => {
		resolve = resolvePromise;
		reject = rejectPromise;
	});
	return { promise, resolve, reject };
}

/** Cancels the job once its work has started, and returns how it failed. */
async function cancelOnceStarted(env, started) {
	const job = env.submit("hung");
	await started;
	const reason = new Error("user cancelled");
	job.cancel(reason);
	const error = await job.completion.then(
		() => assert.fail("the job completed"),
		(failure) => failure,
	);
	assert.equal(error.cause, reason);
	return error;
}

function stoppedWaitingFor(subject) {
	return new RegExp(
		`^The job stopped waiting for ${subject}, which did not stop within ` +
			"6000 ms after the job was aborted",
		"u",
	);
}

describe("work that ignores its abort signal", { concurrency: true }, () => {
	test("cancelling stops waiting for an operator", options, async () => {
		const started = deferred();
		const env = new StreamExecutionEnvironment();
		env
			.fromCollection([1, 2, 3])
			.map(async () => {
				started.resolve();
				await forever();
			}, "hung map")
			.forEach(() => {});

		const error = await cancelOnceStarted(env, started.promise);

		assert.match(error.message, stoppedWaitingFor('operator "hung map"'));
	});

	test(
		"the error names only the stuck operator of a chain",
		options,
		async () => {
			const started = deferred();
			const env = new StreamExecutionEnvironment();
			env
				.fromCollection([1, 2, 3])
				.map((value) => value + 1, "first")
				.map(async () => {
					started.resolve();
					await forever();
				}, "second")
				.forEach(() => {});

			const error = await cancelOnceStarted(env, started.promise);

			assert.match(error.message, stoppedWaitingFor('operator "second"'));
		},
	);

	test(
		"cancelling stops waiting for a keyed process function",
		options,
		async () => {
			const started = deferred();
			const env = new StreamExecutionEnvironment();
			env
				.fromCollection([1, 2, 3])
				.keyBy((value) => value)
				.process(
					() => ({
						async processElement() {
							started.resolve();
							await forever();
						},
					}),
					"hung process",
				)
				.forEach(() => {});

			const error = await cancelOnceStarted(env, started.promise);

			assert.match(error.message, stoppedWaitingFor('operator "hung process"'));
		},
	);

	test(
		"the error names the stuck branch of a shared stream",
		options,
		async () => {
			const started = deferred();
			const env = new StreamExecutionEnvironment();
			const numbers = env.fromCollection([1, 2, 3]);
			numbers
				.map(async () => {
					started.resolve();
					await forever();
				}, "hung branch")
				.forEach(() => {});
			numbers.forEach(() => {}, "other branch");

			const error = await cancelOnceStarted(env, started.promise);

			assert.match(error.message, stoppedWaitingFor('operator "hung branch"'));
		},
	);

	test("cancelling stops waiting for a sink write", options, async () => {
		const started = deferred();
		const env = new StreamExecutionEnvironment();
		env.fromCollection([1, 2, 3]).sinkTo({
			name: "hung sink",
			async write(records) {
				for await (const _record of records) {
					started.resolve();
					await forever();
				}
				return 0;
			},
		});

		const error = await cancelOnceStarted(env, started.promise);

		assert.match(error.message, stoppedWaitingFor('sink "hung sink"'));
	});

	test("cancelling stops waiting for a sink that opens", options, async () => {
		const started = deferred();
		const env = new StreamExecutionEnvironment();
		env.fromCollection([1, 2, 3]).sinkTo({
			name: "hung open",
			open() {
				started.resolve();
				return forever();
			},
			async write(records) {
				for await (const _record of records);
				return 0;
			},
		});

		const error = await cancelOnceStarted(env, started.promise);

		assert.match(error.message, stoppedWaitingFor('sink "hung open"'));
	});

	test("a job stops waiting for a sink close", options, async () => {
		const env = new StreamExecutionEnvironment();
		env.fromCollection([1, 2, 3]).sinkTo({
			name: "hung close",
			async write(records) {
				for await (const _record of records);
				return 0;
			},
			close: forever,
		});

		await assert.rejects(env.execute("hung close"), {
			message:
				'The job stopped waiting for sink "hung close", which did not close ' +
				"within 6000 ms",
		});
	});

	test(
		"a job restarts when an expired checkpoint waits behind a stuck operator",
		options,
		async () => {
			let attempts = 0;
			let hung = false;
			const seen = new Set();
			const env = new StreamExecutionEnvironment()
				.enableCheckpointing({ intervalMs: 20, checkpointTimeoutMs: 300 })
				.setRestartStrategy({ maxAttempts: 1, delayMs: 10 });
			env
				.fromCollection(Array.from({ length: 100 }, (_, index) => index))
				.mapRich(() => ({
					open() {
						attempts += 1;
					},
					async map(value) {
						if (value === 5 && !hung) {
							hung = true;
							await forever();
						}
						return value;
					},
				}))
				.forEach((value) => {
					seen.add(value);
				});

			await env.execute("restart past a stuck operator");

			assert.equal(attempts, 2);
			assert.equal(seen.size, 100);
		},
	);

	test(
		"a failure after the job stopped waiting is still observed",
		options,
		async () => {
			const started = deferred();
			const late = deferred();
			const env = new StreamExecutionEnvironment();
			env
				.fromCollection([1, 2, 3])
				.map(async () => {
					started.resolve();
					await late.promise;
				}, "late failure")
				.forEach(() => {});

			await cancelOnceStarted(env, started.promise);
			late.reject(new Error("failed after the job stopped waiting"));
			await new Promise((resolve) => setTimeout(resolve, 100));

			assert.deepEqual(unhandled, []);
		},
	);
});
