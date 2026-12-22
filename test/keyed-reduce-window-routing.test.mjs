import assert from "node:assert/strict";
import test from "node:test";
import { collectSink, StreamExecutionEnvironment } from "../dist/index.js";
import { keyPartitionForToken } from "../dist/stream/local-exchange.js";
import { keyedValueToken } from "../dist/stream/managed-state.js";
import { producerSubtaskOf } from "../dist/stream/producer-subtask.js";

const records = [
	{ id: 1, group: "a", time: 1, amount: 1 },
	{ id: 2, group: "b", time: 2, amount: 2 },
	{ id: 3, group: "a", time: 3, amount: 3 },
	{ id: 4, group: "b", time: 4, amount: 4 },
	{ id: 5, group: "a", time: 5, amount: 5 },
];

const add = (left, right) => ({ ...right, amount: left.amount + right.amount });

test("reductions and windows select the new key after a keyed filter", async () => {
	for (const parallelism of [1, 3]) {
		for (const operator of ["reduceSync", "reduce", "window"]) {
			const env = new StreamExecutionEnvironment();
			let selections = 0;
			const keyed = env
				.fromCollection(records)
				.assignTimestampsSync((row) => row.time)
				.keyBySync((row) => row.id)
				.filterSync(() => true)
				.keyBySync((row) => {
					selections += 1;
					return row.group;
				})
				.setParallelism(parallelism);
			const output =
				operator === "window"
					? keyed.windowTumbling(10).reduceSync(add)
					: operator === "reduceSync"
						? keyed.reduceSync(add)
						: keyed.reduce(async (left, right) => add(left, right));
			output.sinkTo(collectSink());
			const result = await env.execute();
			const actual = result.sinks[0].value
				.map(({ value }) => `${value.group}:${value.amount}`)
				.sort();
			const expected =
				operator === "window"
					? ["a:9", "b:6"]
					: ["a:1", "a:4", "a:9", "b:2", "b:6"];
			assert.deepEqual(
				actual,
				expected,
				`${operator}, parallelism ${parallelism}`,
			);
			assert.equal(selections, records.length);
		}
	}
});

test("asynchronous key selectors still run once per record", async () => {
	const env = new StreamExecutionEnvironment();
	let selections = 0;
	env
		.fromCollection(records)
		.assignTimestampsSync((row) => row.time)
		.keyBy(async (row) => {
			selections += 1;
			return row.group;
		})
		.windowTumbling(10)
		.reduceSync(add)
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		result.sinks[0].value
			.map(({ value }) => `${value.group}:${value.amount}`)
			.sort(),
		["a:9", "b:6"],
	);
	assert.equal(selections, records.length);
});

test("parallel keyed outputs track producers only when downstream routing uses them", async () => {
	const values = Array.from({ length: 64 }, (_, key) => ({ key, time: key }));
	for (const routing of ["none", "forward", "rescale"]) {
		const env = new StreamExecutionEnvironment();
		const output = env
			.fromCollection(values)
			.keyBySync((row) => row.key)
			.setParallelism(4)
			.reduceSync((left) => left)
			.setMaxParallelism(128);
		if (routing === "none") {
			const tags = [];
			output.sinkTo({
				name: "Inspect",
				async write(input) {
					for await (const record of input)
						tags.push(producerSubtaskOf(record));
				},
			});
			await env.execute();
			assert.equal(tags.length, values.length);
			assert.ok(tags.every((tag) => tag === undefined));
			continue;
		}
		output[routing]()
			.mapRich(() => {
				let subtask;
				return {
					open(context) {
						subtask = context.subtaskIndex;
					},
					map(value) {
						return { key: value.key, subtask };
					},
				};
			})
			.setParallelism(routing === "forward" ? 4 : 2)
			.sinkTo(collectSink());
		const result = await env.execute();
		assert.equal(result.sinks[0].value.length, values.length);
		for (const { value } of result.sinks[0].value) {
			const producer = keyPartitionForToken(keyedValueToken(value.key), 4, 128);
			assert.equal(
				value.subtask,
				routing === "forward" ? producer : Math.floor(producer / 2),
				`${routing}, key ${value.key}`,
			);
		}
	}
});
