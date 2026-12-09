import assert from "node:assert/strict";
import test from "node:test";
import { submitWorkerGroup } from "../dist/stream/worker-process.js";

test("checkpointed worker groups align barriers whose source states arrive as clones", async () => {
	const group = submitWorkerGroup(
		new URL("./worker-fixture-checkpointed-map-job.mjs", import.meta.url),
		[
			{ id: "worker-a", slots: 1 },
			{ id: "worker-b", slots: 1 },
		],
		"checkpointed-map",
	);
	const { workers } = await group.completion;
	const writers = workers.flatMap(({ result }) =>
		result.sinks.flatMap(({ value }) => value),
	);
	assert.equal(writers.length, 2);
	assert.equal(
		writers.reduce((total, { sum }) => total + sum, 0),
		(39 * 40) / 2,
	);
	assert.ok(
		writers.some(({ checkpoints }) => checkpoints > 0),
		"the job must take at least one checkpoint",
	);
});
