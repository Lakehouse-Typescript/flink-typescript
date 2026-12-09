import assert from "node:assert/strict";
import test from "node:test";
import { ProcessingTimeTimerScheduler } from "../dist/stream/processing-time.js";

function withFakeTimers(run) {
	const originalNow = Date.now;
	const originalSetTimeout = globalThis.setTimeout;
	const originalClearTimeout = globalThis.clearTimeout;
	const clock = { now: 100, armed: [], cleared: 0 };
	Date.now = () => clock.now;
	globalThis.setTimeout = (callback, delay) => {
		clock.armed.push({ callback, delay });
		return clock.armed.length;
	};
	globalThis.clearTimeout = () => {
		clock.cleared += 1;
	};
	return Promise.resolve()
		.then(() => run(clock))
		.finally(() => {
			Date.now = originalNow;
			globalThis.setTimeout = originalSetTimeout;
			globalThis.clearTimeout = originalClearTimeout;
		});
}

test("processing-time scheduler re-arms only when the deadline moves earlier", () =>
	withFakeTimers(async (clock) => {
		let deadline = 200;
		const scheduler = new ProcessingTimeTimerScheduler(() => deadline);
		let resolved = false;
		const waiting = scheduler.waitUntilDue().then(() => {
			resolved = true;
		});
		assert.deepEqual(
			clock.armed.map(({ delay }) => delay),
			[100],
		);

		for (let offset = 0; offset < 1_000; offset += 1) {
			deadline = 200 + offset;
			scheduler.update();
		}
		assert.equal(clock.armed.length, 1);
		assert.equal(clock.cleared, 0);

		deadline = 150;
		scheduler.update();
		assert.equal(clock.cleared, 1);
		assert.deepEqual(
			clock.armed.map(({ delay }) => delay),
			[100, 50],
		);

		// The deadline moved later without an update: the timeout re-arms.
		deadline = 400;
		clock.now = 150;
		clock.armed.at(-1).callback();
		await Promise.resolve();
		assert.equal(resolved, false);
		assert.equal(clock.armed.at(-1).delay, 250);

		// A removed deadline leaves the waiter pending until update() re-arms.
		deadline = Number.POSITIVE_INFINITY;
		clock.now = 400;
		const armedBeforeRemoval = clock.armed.length;
		clock.armed.at(-1).callback();
		assert.equal(clock.armed.length, armedBeforeRemoval);
		deadline = 400;
		scheduler.update();
		assert.equal(clock.armed.at(-1).delay, 0);
		clock.armed.at(-1).callback();
		await waiting;
		assert.equal(resolved, true);
		scheduler.close();
	}));
