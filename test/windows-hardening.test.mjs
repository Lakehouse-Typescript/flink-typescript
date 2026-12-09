import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { StreamExecutionEnvironment } from "../dist/index.js";

test("processing-time windows fail the job when upstream rejects during a busy reducer", async () => {
	let reducerStarted;
	const started = new Promise((resolve) => {
		reducerStarted = resolve;
	});
	const env = new StreamExecutionEnvironment();
	env
		.fromAsyncIterable(
			(async function* () {
				yield 1;
				yield 2;
				await started;
				throw new Error("source failed");
			})(),
		)
		.keyBy(() => "k")
		.windowTumblingProcessingTime(60_000)
		.reduce(async (left, right) => {
			reducerStarted();
			await sleep(50);
			return left + right;
		})
		.forEach(() => {});

	await assert.rejects(env.execute("pt-upstream-failure"), /source failed/u);
});
