import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";

// A source that waits for input must still send a barrier for every
// checkpoint, or the checkpoint expires and fails the job.

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * A source opened with `openWithCheckpoints()` that emits `records` values
 * and then waits for input until the job stops. Its checkpoint listener
 * takes real time, like a source that acknowledges checkpoints to an
 * external system, so the next checkpoint request arrives while the reader
 * waits to emit the previous barrier.
 */
function idleSource(records, options, onComplete) {
	let position = 0;
	return {
		...options,
		supportsRestore: true,
		restoreState(state) {
			position = state ?? 0;
		},
		openWithCheckpoints(context) {
			return {
				async next() {
					if (position < records) {
						await sleep(5);
						return {
							done: false,
							value: { kind: "record", value: position++ },
						};
					}
					await new Promise((_resolve, reject) => {
						context.signal.addEventListener(
							"abort",
							() => reject(context.signal.reason),
							{ once: true },
						);
					});
				},
				async return() {
					return { done: true, value: undefined };
				},
				[Symbol.asyncIterator]() {
					return this;
				},
			};
		},
		snapshotState() {
			return position;
		},
		async notifyCheckpointComplete() {
			onComplete();
			await sleep(25);
		},
	};
}

async function runUntilCheckpoints(source, checkpoints) {
	const stop = new AbortController();
	let completed = 0;
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 10,
		checkpointTimeoutMs: 300,
	});
	const seen = [];
	env
		.fromSource(
			source(() => {
				completed += 1;
				if (completed === checkpoints) {
					stop.abort(new Error("enough checkpoints"));
				}
			}),
			"idle",
		)
		.forEach((value) => {
			seen.push(value);
		});
	await assert.rejects(
		env.execute("idle-source", { signal: stop.signal }),
		/enough checkpoints/u,
	);
	return { completed, seen };
}

test("an idle request-mode source keeps completing checkpoints", {
	timeout: 20_000,
}, async () => {
	const { completed, seen } = await runUntilCheckpoints(
		(onComplete) => idleSource(3, { checkpointMode: "request" }, onComplete),
		12,
	);
	assert.ok(completed >= 12);
	assert.deepEqual(seen, [0, 1, 2]);
});

test("an idle source at a reported checkpoint position keeps completing checkpoints", {
	timeout: 20_000,
}, async () => {
	// Without `checkpointMode: "request"`, the source reports where its state
	// may be saved; after that position, barriers need no new events.
	const { completed, seen } = await runUntilCheckpoints((onComplete) => {
		const source = idleSource(3, {}, onComplete);
		const open = source.openWithCheckpoints;
		source.openWithCheckpoints = (context) => {
			const events = open(context);
			let reportPosition = false;
			return {
				// Each record is followed by a checkpoint position.
				async next() {
					if (reportPosition) {
						reportPosition = false;
						return { done: false, value: { kind: "checkpoint" } };
					}
					const result = await events.next();
					reportPosition = !result.done;
					return result;
				},
				return: () => events.return(),
				[Symbol.asyncIterator]() {
					return this;
				},
			};
		};
		return source;
	}, 12);
	assert.ok(completed >= 12);
	assert.deepEqual(seen, [0, 1, 2]);
});
