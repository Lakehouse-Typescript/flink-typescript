import assert from "node:assert/strict";
import test from "node:test";
import { ProcessingTimeTimerScheduler } from "../dist/stream/processing-time.js";

test("processing-time scheduler reuses pending waits and closes cleanly", async () => {
	const scheduler = new ProcessingTimeTimerScheduler(
		() => Number.POSITIVE_INFINITY,
	);
	const waiting = scheduler.waitUntilDue();
	assert.equal(scheduler.waitUntilDue(), waiting);
	scheduler.update();
	scheduler.close();
	scheduler.close();
	await waiting;
	await scheduler.waitUntilDue();
});

test("processing-time scheduler reschedules an updated deadline", async () => {
	let deadline = Date.now() + 5;
	const scheduler = new ProcessingTimeTimerScheduler(() => deadline);
	const waiting = scheduler.waitUntilDue();
	deadline = Date.now() + 10;
	scheduler.update();
	await waiting;
	scheduler.close();
});

test("processing-time scheduler retries a timer callback before its deadline", async () => {
	const originalNow = Date.now;
	const originalSetTimeout = globalThis.setTimeout;
	const originalClearTimeout = globalThis.clearTimeout;
	const callbacks = [];
	let now = 100;
	Date.now = () => now;
	globalThis.setTimeout = (callback) => {
		callbacks.push(callback);
		return callbacks.length;
	};
	globalThis.clearTimeout = () => {};

	const scheduler = new ProcessingTimeTimerScheduler(() => 110);
	try {
		const waiting = scheduler.waitUntilDue();
		callbacks.shift()();
		assert.equal(callbacks.length, 1);
		now = 110;
		callbacks.shift()();
		await waiting;
	} finally {
		scheduler.close();
		Date.now = originalNow;
		globalThis.setTimeout = originalSetTimeout;
		globalThis.clearTimeout = originalClearTimeout;
	}
});

test("processing-time scheduler ignores a timer callback queued before close", async () => {
	const originalNow = Date.now;
	const originalSetTimeout = globalThis.setTimeout;
	const originalClearTimeout = globalThis.clearTimeout;
	const callbacks = [];
	Date.now = () => 100;
	globalThis.setTimeout = (callback) => {
		callbacks.push(callback);
		return callbacks.length;
	};
	globalThis.clearTimeout = () => {};

	const scheduler = new ProcessingTimeTimerScheduler(() => 110);
	try {
		const waiting = scheduler.waitUntilDue();
		scheduler.close();
		callbacks.shift()();
		scheduler.update();
		await waiting;
	} finally {
		scheduler.close();
		Date.now = originalNow;
		globalThis.setTimeout = originalSetTimeout;
		globalThis.clearTimeout = originalClearTimeout;
	}
});
