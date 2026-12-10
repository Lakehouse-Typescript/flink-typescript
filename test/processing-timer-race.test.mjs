import assert from "node:assert/strict";
import test from "node:test";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import {
	ProcessingTimeTimerScheduler,
	ProcessingTimerRace,
} from "../dist/stream/processing-time.js";
import { StreamExecutionEnvironment } from "../dist/index.js";

const never = () => Number.POSITIVE_INFINITY;

test("the timer race returns an input that is already settled before a due timer", async () => {
	const scheduler = new ProcessingTimeTimerScheduler(() => 0);
	const race = new ProcessingTimerRace(scheduler);
	assert.deepEqual(await race.next(new Promise(() => {})), { kind: "timer" });
	// The next timer is due at once, but the settled input still wins.
	assert.equal(await race.next(Promise.resolve("input")), "input");
	assert.deepEqual(await race.next(new Promise(() => {})), { kind: "timer" });
	scheduler.close();
});

test("the timer race hands a timer that fired between reads to the next read", async () => {
	let due = Number.POSITIVE_INFINITY;
	const scheduler = new ProcessingTimeTimerScheduler(() => due);
	const race = new ProcessingTimerRace(scheduler);
	let release;
	const input = new Promise((resolve) => {
		release = resolve;
	});
	const first = race.next(input);
	release("first");
	assert.equal(await first, "first");
	due = Date.now();
	scheduler.update();
	await new Promise((resolve) => setTimeout(resolve, 20));
	// No read was waiting when the timer fired; the next one gets it.
	assert.deepEqual(await race.next(new Promise(() => {})), { kind: "timer" });
	scheduler.close();
});

test("the timer race waits for the timer alone and passes input errors on", async () => {
	const scheduler = new ProcessingTimeTimerScheduler(never);
	const race = new ProcessingTimerRace(scheduler);
	await assert.rejects(race.next(Promise.reject(new Error("read failed"))), {
		message: "read failed",
	});
	const timerOnly = race.next();
	scheduler.close();
	assert.deepEqual(await timerOnly, { kind: "timer" });
});

test("keyed process() keeps no memory per record while no timer is due", async () => {
	setFlagsFromString("--expose-gc");
	const gc = runInNewContext("gc");
	const records = 300_000;
	const env = new StreamExecutionEnvironment();
	const heap = [];
	let seen = 0;
	env
		.fromCollection(Array.from({ length: records }, (_, index) => index))
		.keyBy((value) => value % 100)
		.process(() => ({
			processElement(value, _context, out) {
				out.collect(value);
			},
		}))
		.forEach(() => {
			seen += 1;
			if (seen === 50_000 || seen === records - 1) {
				gc();
				heap.push(process.memoryUsage().heapUsed);
			}
		});
	await env.execute("process-timer-race-heap");
	const growthMb = (heap[1] - heap[0]) / 1e6;
	// One leaked closure per record kept about 245 bytes, which is 61 MB
	// over these 250,000 records.
	assert.ok(growthMb < 20, `heap grew ${growthMb.toFixed(1)} MB`);
});
