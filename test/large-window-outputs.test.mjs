import assert from "node:assert/strict";
import test from "node:test";
import {
	advanceWindowWatermark,
	WindowDeadlineQueue,
} from "../dist/stream/window-runtime.js";
import { StreamExecutionEnvironment } from "../dist/index.js";

// More records than a call can take as spread arguments (about 125,000
// with Node's default stack size).
const LARGE = 500_000;
const EMITTED = 250_000;

function records(count, offset) {
	return Array.from({ length: count }, (_, index) => ({
		value: offset + index,
		timestamp: 9,
	}));
}

test("window firings and cleanups append any number of outputs", async () => {
	const state = new Map([
		[
			"key",
			{
				key: "key",
				windows: new Map([[0, { end: 10, value: 0, fired: false }]]),
			},
		],
	]);
	const runtime = {
		fire: async () => records(LARGE, 0),
		clear: async () => records(LARGE, LARGE),
	};
	const outputs = await advanceWindowWatermark(
		state,
		new WindowDeadlineQueue(),
		runtime,
		20,
		20,
		0,
		false,
	);
	assert.equal(outputs.length, 2 * LARGE);
	assert.equal(outputs[0].value, 0);
	assert.equal(outputs[LARGE].value, LARGE);
	assert.equal(outputs.at(-1).value, 2 * LARGE - 1);
	assert.equal(state.size, 0);
});

test("a window process function can emit more records than fit in a call", async () => {
	const env = new StreamExecutionEnvironment();
	let count = 0;
	env
		.fromElements({ key: 1, timestamp: 1 })
		.assignTimestampsSync((record) => record.timestamp)
		.keyBy((record) => record.key)
		.windowTumbling(1_000)
		.process({
			process(_key, _context, _values, output) {
				for (let index = 0; index < EMITTED; index += 1) {
					output.collect(index);
				}
			},
		})
		.forEach(() => {
			count += 1;
		});
	await env.execute("large-window-outputs");
	assert.equal(count, EMITTED);
});
