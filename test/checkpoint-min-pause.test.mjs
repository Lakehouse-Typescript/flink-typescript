import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
import { CheckpointTriggerCoordinator } from "../dist/stream/checkpoint-triggers.js";

// The interval timer fires every 5 ms in these tests. A slow machine only
// delays requests, so "no request within" assertions cannot pass by luck and
// "a request eventually" assertions get seconds of slack.

async function waitFor(condition, timeoutMs = 5_000) {
	const deadline = performance.now() + timeoutMs;
	while (!condition()) {
		if (performance.now() > deadline) throw new Error("Timed out waiting");
		await delay(5);
	}
}

test("the interval waits the minimum pause after a checkpoint completes", async () => {
	const requested = [];
	const triggers = new CheckpointTriggerCoordinator(
		0n,
		5,
		(checkpointId) => requested.push({ checkpointId, at: performance.now() }),
		{ minPauseBetweenCheckpointsMs: 400 },
	);
	try {
		triggers.start();
		await waitFor(() => requested.length === 1);
		// Read the clock before complete(), which records the completion
		// time itself, so the measured pause can only be too long.
		const completedAt = performance.now();
		await triggers.complete(1n);
		await delay(200);
		assert.equal(requested.length, 1, "no checkpoint during the pause");
		await waitFor(() => requested.length === 2);
		const pauseMs = requested[1].at - completedAt;
		assert.ok(pauseMs >= 400, `paused ${pauseMs} ms`);
		assert.equal(requested[1].checkpointId, 2n);
	} finally {
		triggers.close();
	}
});

test("the default pause is as long as the previous checkpoint took", async () => {
	const requested = [];
	const triggers = new CheckpointTriggerCoordinator(0n, 5, (checkpointId) =>
		requested.push({ checkpointId, at: performance.now() }),
	);
	try {
		triggers.start();
		await waitFor(() => requested.length === 1);
		await delay(400);
		// The checkpoint started before the request was recorded and ends
		// after this reading, so tookMs is at most its real duration.
		const completedAt = performance.now();
		const tookMs = completedAt - requested[0].at;
		await triggers.complete(1n);
		await delay(200);
		assert.equal(requested.length, 1, "no checkpoint during the pause");
		await waitFor(() => requested.length === 2);
		const pauseMs = requested[1].at - completedAt;
		assert.ok(pauseMs >= tookMs, `paused ${pauseMs} ms after ${tookMs} ms`);
	} finally {
		triggers.close();
	}
});

test("a zero pause triggers on every interval and explicit requests skip the pause", async () => {
	const requested = [];
	const triggers = new CheckpointTriggerCoordinator(
		0n,
		5,
		(checkpointId) => {
			requested.push(checkpointId);
			queueMicrotask(() => void triggers.complete(checkpointId));
		},
		{ minPauseBetweenCheckpointsMs: 0 },
	);
	try {
		triggers.start();
		await waitFor(() => requested.length >= 3);
	} finally {
		triggers.close();
	}

	const paused = new CheckpointTriggerCoordinator(0n, 5, undefined, {
		minPauseBetweenCheckpointsMs: 60_000,
	});
	try {
		assert.equal(paused.requestCheckpoint(), 1n);
		await paused.complete(1n);
		// Final checkpoints and savepoints ask directly and must not wait.
		assert.equal(paused.requestCheckpoint(), 2n);
	} finally {
		paused.close();
	}
});

test("minPauseBetweenCheckpointsMs is validated and reaches the job", async () => {
	for (const value of [-1, 1.5, Number.NaN, 2_147_483_648]) {
		assert.throws(
			() =>
				new StreamExecutionEnvironment().enableCheckpointing({
					intervalMs: 10,
					minPauseBetweenCheckpointsMs: value,
				}),
			{
				name: "RangeError",
				message:
					"Checkpoint minPauseBetweenCheckpointsMs must be an integer from 0 to 2147483647",
			},
		);
	}

	const run = async (minPauseBetweenCheckpointsMs) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing({
			intervalMs: 5,
			minPauseBetweenCheckpointsMs,
		});
		const checkpoints = new Set();
		env
			.fromCollection(Array.from({ length: 60 }, (_, index) => index))
			.map(async (value) => {
				await delay(5);
				return value;
			})
			.sinkTo({
				name: "checkpoints",
				async write(records) {
					for await (const _ of records);
				},
				prepareCheckpoint(barrier) {
					checkpoints.add(barrier.checkpointId);
				},
			});
		await env.execute(`min-pause-${minPauseBetweenCheckpointsMs}`);
		return checkpoints.size;
	};
	// About 300 ms of records: a 5 ms interval with no pause checkpoints many
	// times, while a one minute pause allows the first checkpoint and the
	// final one.
	assert.ok((await run(0)) >= 3);
	assert.ok((await run(60_000)) <= 2);
});
