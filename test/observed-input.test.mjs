import assert from "node:assert/strict";
import test from "node:test";
import { ObservedInput } from "../dist/stream/observed-input.js";
import {
	ProcessingTimeTimerScheduler,
	ProcessingTimerRace,
} from "../dist/stream/processing-time.js";

test("a pending read has one promise reaction across repeated timer wakes", async () => {
	let resolve;
	let subscriptions = 0;
	const promise = new Promise((done) => {
		resolve = done;
	});
	const input = {
		// biome-ignore lint/suspicious/noThenProperty: Count subscriptions to the pending read.
		then(...args) {
			subscriptions++;
			return promise.then(...args);
		},
	};
	const scheduler = new ProcessingTimeTimerScheduler(() => 0);
	const race = new ProcessingTimerRace(scheduler);
	try {
		for (let index = 0; index < 30; index++) {
			assert.deepEqual(await race.next(input), { kind: "timer" });
		}
		assert.equal(subscriptions, 1);
		resolve("record");
		assert.equal(await race.next(input), "record");
		assert.equal(subscriptions, 1);
	} finally {
		scheduler.close();
	}
});

test("observed reads release listeners and retain the outcome", async () => {
	let reject;
	const promise = new Promise((_resolve, fail) => {
		reject = fail;
	});
	const input = new ObservedInput(promise);
	const failure = new Error("read failed");
	const remove = input.listen(() => assert.fail("removed listener ran"));
	assert.throws(() => input.listen(() => {}), /waiting reader/u);
	remove();
	const seen = [];
	input.listen((outcome) => seen.push(outcome));
	reject(failure);
	await Promise.resolve();
	input.listen((outcome) => seen.push(outcome));
	assert.deepEqual(seen, [
		{ ok: false, error: failure },
		{ ok: false, error: failure },
	]);
});
