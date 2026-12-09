import assert from "node:assert/strict";
import test from "node:test";
import { scheduleExecutionPlan } from "../dist/stream/worker-scheduler.js";
import {
	createStreamExecutionEnvironment as unsplitSourceJob,
	total,
} from "./worker-fixture-unsplit-source-job.mjs";
import {
	runWorkerGroup,
	singleSlotWorkers,
	writerResults,
} from "./worker-group-runner.mjs";

const unsplitSourceModule = new URL(
	"./worker-fixture-unsplit-source-job.mjs",
	import.meta.url,
);
const workers = singleSlotWorkers(2);
const expectedSum = (total * (total + 1)) / 2;

for (const kind of ["function", "async-iterable"]) {
	test(`a ${kind} source runs on one worker of a group and feeds the others`, {
		timeout: 45_000,
	}, async () => {
		const result = await runWorkerGroup(unsplitSourceModule, workers, kind, {
			env: { FLINK_TYPESCRIPT_TEST_SOURCE: kind },
		});
		const writers = writerResults(result);
		assert.equal(writers.length, 2);
		assert.ok(
			writers.every(({ sum }) => sum > 0),
			"the source's records reach the writers on both workers",
		);
		assert.equal(
			writers.reduce((sum, writer) => sum + writer.sum, 0),
			expectedSum,
		);
	});
}

test("a checkpointed source that cannot split runs in a group and completes checkpoints", {
	timeout: 45_000,
}, async () => {
	const tasks = scheduleExecutionPlan(
		unsplitSourceJob().executionPlan(),
		workers,
	).tasks.filter(({ name }) => name === "Counting Source");
	assert.equal(tasks.length, 1, "the source has one subtask");
	const result = await runWorkerGroup(
		unsplitSourceModule,
		workers,
		"checkpointed-unsplit",
		{ env: { FLINK_TYPESCRIPT_TEST_SOURCE: "checkpointed" } },
	);
	const writers = writerResults(result);
	assert.equal(
		writers.reduce((sum, writer) => sum + writer.sum, 0),
		expectedSum,
	);
	assert.ok(
		writers.every(({ commits }) => commits > 1),
		"checkpoints complete while the source reads, not only at its end",
	);
});
