import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";

const values = Array.from({ length: 10_000 }, (_, index) => index);
const earlyReturn =
	/Sink first-100 returned from write\(\) before its input ended/u;

/** Reads 100 records, then returns, leaving the rest of the input unread. */
async function readHundred(records) {
	let count = 0;
	for await (const _ of records) {
		count += 1;
		if (count === 100) break;
	}
	return count;
}

for (const checkpointing of [false, true]) {
	test(`a sink that returns before its input ends fails the job (checkpointing ${checkpointing})`, async () => {
		const env = new StreamExecutionEnvironment();
		if (checkpointing) env.enableCheckpointing(10);
		env
			.fromCollection(values)
			.sinkTo({ name: "first-100", write: readHundred });
		await assert.rejects(env.execute("sink-early-return"), earlyReturn);
	});
}

test("a parallel sink writer that returns before its input ends fails the job", async () => {
	const env = new StreamExecutionEnvironment();
	env
		.fromCollection(values)
		.rebalance()
		.sinkTo({
			name: "first-100",
			createWriter: () => ({ write: readHundred }),
		})
		.setParallelism(2);
	await assert.rejects(env.execute("parallel-sink-early-return"), earlyReturn);
});

test("a sink that reads all of its input still succeeds", async () => {
	const env = new StreamExecutionEnvironment();
	env.fromCollection(values).sinkTo({
		name: "all",
		async write(records) {
			let count = 0;
			for await (const _ of records) count += 1;
			return count;
		},
	});
	const result = await env.execute("sink-reads-all");
	assert.equal(result.sinks[0].value, values.length);
});
