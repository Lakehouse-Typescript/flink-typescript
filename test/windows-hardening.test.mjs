import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { StreamExecutionEnvironment } from "../dist/index.js";
import { DataStream } from "../dist/stream/data-stream.js";

function harness(build) {
	const registrations = [];
	const environment = {
		nextNodeId: 2,
		addTransform(parentNodeId, name, transform, parallelism) {
			registrations.push({ name, transform, parallelism });
			return this.nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
		markNodeKeyedStateful() {},
	};
	build(new DataStream(environment, 1));
	return registrations.at(-1);
}

function context(overrides = {}) {
	return {
		executionId: "windows-hardening",
		jobName: "windows-hardening",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		checkpointIntervalMs: 10,
		...overrides,
	};
}

async function* elements(values) {
	yield* values;
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

const records = (output) => output.filter((element) => !("kind" in element));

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

test("session windows merge sessions that touch at the gap boundary", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowSession(10)
			.process({
				process(_key, context, values, output) {
					output.collect({
						window: context.window(),
						values: [...values].map((value) => value.value),
					});
				},
			}),
	);
	const output = await collect(
		registration.transform(
			elements([
				{ value: { key: "a", value: 1 }, timestamp: 0 },
				{ value: { key: "a", value: 2 }, timestamp: 10 },
				{ value: { key: "a", value: 4 }, timestamp: 30 },
			]),
			context(),
		),
	);
	assert.deepEqual(
		records(output).map(({ value }) => value),
		[
			{ window: { start: 0, end: 20 }, values: [1, 2] },
			{ window: { start: 30, end: 40 }, values: [4] },
		],
	);
});

test("session reductions merge a late-arriving bridge that touches both sessions", async () => {
	const registration = harness((stream) =>
		stream
			.keyBy((value) => value.key)
			.windowSession(5)
			.reduce((left, right) => ({
				key: left.key,
				total: left.total + right.total,
			})),
	);
	const output = await collect(
		registration.transform(
			elements([
				{ value: { key: "a", total: 1 }, timestamp: 0 },
				{ value: { key: "a", total: 2 }, timestamp: 10 },
				{ value: { key: "a", total: 4 }, timestamp: 5 },
			]),
			context(),
		),
	);
	assert.deepEqual(records(output), [
		{ value: { key: "a", total: 7 }, timestamp: 14 },
	]);
});
