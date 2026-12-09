import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment, collectSink } from "../dist/index.js";
import { DETACHED_CLEANUP_GRACE_MS } from "../dist/stream/async-iterable.js";

/**
 * Starts a job reading `source`, cancels it after the first record and
 * reports how the job settled.
 */
async function cancelAfterFirstRecord(source, firstRecord, checkpointing) {
	const environment = new StreamExecutionEnvironment();
	if (checkpointing) environment.enableCheckpointing(50);
	environment.fromSource(source, "source").sinkTo(collectSink(), "sink");
	const controller = new AbortController();
	const completion = environment.execute("teardown", {
		signal: controller.signal,
	});
	await firstRecord;
	const cancelledAt = performance.now();
	controller.abort(new Error("cancelled by test"));
	let timer;
	const timedOut = new Promise((resolve) => {
		timer = setTimeout(
			() => resolve("still running"),
			DETACHED_CLEANUP_GRACE_MS + 5_000,
		);
	});
	try {
		const outcome = await Promise.race([
			completion.then(
				() => "completed",
				(error) => error.message,
			),
			timedOut,
		]);
		return { outcome, elapsedMs: performance.now() - cancelledAt };
	} finally {
		clearTimeout(timer);
	}
}

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

/** A source whose generator stops on an await that never settles. */
function stuckSource() {
	const firstRecord = deferred();
	const source = {
		closedIterator: false,
		supportsRestore: true,
		restoreState() {},
		snapshotState: () => 0,
		async *open() {
			try {
				yield 1;
				firstRecord.resolve();
				await new Promise(() => {});
			} finally {
				source.closedIterator = true;
			}
		},
	};
	return { source, firstRecord: firstRecord.promise };
}

test("cancelling a job settles when its source generator never resumes", async () => {
	const runs = [false, true].map(async (checkpointing) => {
		const { source, firstRecord } = stuckSource();
		const result = await cancelAfterFirstRecord(
			source,
			firstRecord,
			checkpointing,
		);
		return { ...result, closedIterator: source.closedIterator };
	});
	for (const result of await Promise.all(runs)) {
		assert.equal(result.outcome, "cancelled by test");
		assert.ok(
			result.elapsedMs < DETACHED_CLEANUP_GRACE_MS + 2_000,
			`settled ${Math.round(result.elapsedMs)}ms after cancellation`,
		);
		// The generator is still paused, so its close runs in the background.
		assert.equal(result.closedIterator, false);
	}
});

test("cancelling a job still waits for a source generator that resumes", async () => {
	const firstRecord = deferred();
	const events = [];
	const source = {
		async *open(context) {
			try {
				yield 1;
				firstRecord.resolve();
				await new Promise((resolve) =>
					context.signal.addEventListener("abort", resolve, { once: true }),
				);
				await new Promise((resolve) => setTimeout(resolve, 20));
			} finally {
				events.push("iterator closed");
			}
		},
		close() {
			events.push("source closed");
		},
	};

	const { outcome, elapsedMs } = await cancelAfterFirstRecord(
		source,
		firstRecord.promise,
		false,
	);

	assert.equal(outcome, "cancelled by test");
	assert.ok(elapsedMs < DETACHED_CLEANUP_GRACE_MS, `took ${elapsedMs}ms`);
	assert.deepEqual(events, ["iterator closed", "source closed"]);
});
