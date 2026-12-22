import assert from "node:assert/strict";
import test from "node:test";
import { createStreamExecutionEnvironment } from "./worker-fixture-keyed-window-job.mjs";
import { runWorkerGroup, singleSlotWorkers } from "./worker-group-runner.mjs";

function resultsByName(sinks) {
	const results = new Map();
	for (const { name, value } of sinks) {
		const values = results.get(name) ?? [];
		values.push(...value.map((item) => JSON.stringify(item)));
		results.set(name, values.sort());
	}
	return results;
}

test("keyed windows preserve routed keys across workers", {
	timeout: 60_000,
}, async () => {
	const local = await createStreamExecutionEnvironment().execute();
	const group = await runWorkerGroup(
		new URL("./worker-fixture-keyed-window-job.mjs", import.meta.url),
		singleSlotWorkers(2),
		"keyed-windows",
	);
	assert.deepEqual(
		resultsByName(group.workers.flatMap(({ result }) => result.sinks)),
		resultsByName(local.sinks),
	);
});
