import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	DataStreamSink,
	forEachSink,
	StreamExecutionEnvironment,
} from "../dist/index.js";

async function collect(input) {
	const values = [];
	for await (const value of input) {
		values.push(value);
	}
	return values;
}

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

test("executes transforms, timestamps, unions, keyed reduction, and two sinks", async () => {
	const environment = StreamExecutionEnvironment.getExecutionEnvironment();
	const left = environment.fromElements(
		{ key: "a", value: 2 },
		{ key: "a", value: 3 },
		{ key: "b", value: 4 },
	);
	const right = environment.fromCollection([{ key: "c", value: 1 }], "right");
	const sameStream = left.union();
	assert.equal(sameStream, left);
	assert.throws(
		() =>
			left.union(
				new StreamExecutionEnvironment().fromElements({ key: "x", value: 1 }),
			),
		/same execution environment/u,
	);
	// JavaScript callers can pass a keyed stream, which is not a DataStream.
	assert.throws(() => left.connect(right.keyBy((item) => item.key)), {
		name: "TypeError",
		message: /connect the streams before keyBy\(\)/u,
	});
	assert.throws(
		() =>
			left.keyBy((item) => item.key).connect(right.keyBy((item) => item.key)),
		{ name: "TypeError", message: /connect the streams before keyBy\(\)/u },
	);
	const reduced = left
		.union(right)
		.keyBy(async (item) => item.key)
		.reduce(async (previous, current) => ({
			key: current.key,
			value: previous.value + current.value,
		}));
	const timestamped = reduced.assignTimestamps(
		(item) => new Date(item.value * 1000),
	);
	const expanded = timestamped.flatMap((item) =>
		item.value === 5
			? [item, { ...item, value: 50 }]
			: (async function* () {
					yield item;
				})(),
	);
	const selected = expanded
		.filter(async (item) => item.value >= 5)
		.map(async (item) => ({ total: item.value * 2 }));
	const collectRegistration = selected.sinkTo(collectSink("records"));
	const visited = [];
	const eachRegistration = selected.forEach((value, timestamp, context) => {
		visited.push({ value, timestamp, sinkName: context.sinkName });
	}, "observe");
	assert.ok(collectRegistration instanceof DataStreamSink);
	assert.equal(collectRegistration.name, "records");
	assert.deepEqual(environment.executionPlan().sinks, [
		{
			id: collectRegistration.id,
			name: "records",
			input: collectRegistration.nodeId,
			parallelism: 1,
			deliveryGuarantee: "at-least-once",
		},
		{
			id: eachRegistration.id,
			name: "observe",
			input: eachRegistration.nodeId,
			parallelism: 1,
			deliveryGuarantee: "at-least-once",
		},
	]);

	const result = await environment.execute("aggregate");
	const records = result.sinks[0]?.value;
	assert.deepEqual(records, [
		{ value: { total: 10 }, timestamp: 5000 },
		{ value: { total: 100 }, timestamp: 5000 },
	]);
	assert.equal(result.jobName, "aggregate");
	assert.equal(result.executionId, "aggregate-1");
	assert.ok(result.durationMs >= 0);
	assert.equal(result.sinks[1]?.value, 2);
	assert.deepEqual(visited, [
		{ value: { total: 10 }, timestamp: 5000, sinkName: "observe" },
		{ value: { total: 100 }, timestamp: 5000, sinkName: "observe" },
	]);
});

test("supports parallel factory sinks with isolated writer contexts and lifecycle", async () => {
	const environment = new StreamExecutionEnvironment();
	const created = [];
	const opened = [];
	const closed = [];
	const registration = environment
		.fromElements(1, 2, 3, 4)
		.sinkTo({
			name: "Parallel Sink",
			createWriter(context) {
				created.push(context.subtaskIndex);
				const index = context.subtaskIndex;
				return {
					open(writerContext) {
						opened.push(writerContext.subtaskIndex);
					},
					async write(records, writerContext) {
						assert.equal(writerContext.subtaskIndex, index);
						const values = [];
						for await (const record of records) values.push(record.value);
						return values;
					},
					close(writerContext) {
						closed.push(writerContext.subtaskIndex);
					},
				};
			},
		})
		.setParallelism(2);

	assert.deepEqual(environment.executionPlan().sinks, [
		{
			id: registration.id,
			name: "Parallel Sink",
			input: registration.nodeId,
			parallelism: 2,
		},
	]);
	const result = await environment.execute("parallel-sink");
	assert.deepEqual(created, [0, 1]);
	assert.deepEqual(opened, [0, 1]);
	assert.deepEqual(closed, [0, 1]);
	assert.deepEqual(result.sinks[0]?.value, [
		[1, 3],
		[2, 4],
	]);
});

test("routes parallel sink records with an explicit edge partitioner", async () => {
	const environment = new StreamExecutionEnvironment();
	const registration = environment
		.fromElements(0, 1, 2, 3)
		.partitionCustom(
			(key) => key % 2,
			(value) => value,
		)
		.sinkTo({
			createWriter(context) {
				const writerIndex = context.subtaskIndex;
				return {
					async write(records) {
						const values = [];
						for await (const record of records) values.push(record.value);
						return { writerIndex, values };
					},
				};
			},
		})
		.setParallelism(2);
	assert.equal(
		environment.executionPlan().sinks[0]?.inputPartitioning,
		"custom",
	);
	const result = await environment.execute("custom-parallel-sink");
	assert.deepEqual(result.sinks[0]?.value, [
		{ writerIndex: 0, values: [0, 2] },
		{ writerIndex: 1, values: [1, 3] },
	]);
	assert.equal(registration.name, "Sink");
});

test("surfaces parallel sink close errors after execution", async () => {
	const environment = new StreamExecutionEnvironment();
	const failure = new Error("parallel writer close failed");
	environment
		.fromElements(1)
		.sinkTo({
			createWriter() {
				return {
					async write(records) {
						for await (const _ of records);
					},
					close() {
						throw failure;
					},
				};
			},
		})
		.setParallelism(2);
	await assert.rejects(
		environment.execute("parallel-sink-close-failure"),
		(error) => error === failure,
	);
});

test("keeps object sinks at parallelism one", () => {
	const environment = new StreamExecutionEnvironment();
	const registration = environment.fromElements(1).sinkTo(collectSink());
	assert.equal(registration.setParallelism(1), registration);
	assert.throws(
		() => registration.setParallelism(2),
		/requires a writer factory/u,
	);
	assert.throws(
		() => registration.setParallelism(0),
		/integer from 1 to 32768/u,
	);
	assert.throws(
		() => new DataStreamSink(1, 1, "detached").setParallelism(1),
		/not attached to an execution environment/u,
	);
});

test("supports direct and factory async iterable sources and default names", async () => {
	const environment = new StreamExecutionEnvironment();
	const direct = environment.fromAsyncIterable(
		(async function* () {
			yield "direct";
		})(),
	);
	const factory = environment.fromAsyncIterable(async (context) => {
		assert.equal(context.executionId, "sources-1");
		return (async function* () {
			yield "factory";
		})();
	}, "factory");
	const values = direct.union(factory).sinkTo(collectSink());
	assert.equal(values.name, "Collect Sink");
	const result = await environment.execute("sources");
	assert.deepEqual(result.sinks[0]?.value, [
		{ value: "direct", timestamp: undefined },
		{ value: "factory", timestamp: undefined },
	]);
	assert.deepEqual(
		environment.executionPlan().nodes.map(({ name }) => name),
		["Async Iterable Source", "factory", "Union"],
	);
});

test("supports a custom source and the forEach sink helper", async () => {
	const environment = new StreamExecutionEnvironment();
	const values = [];
	environment
		.fromSource((context) => {
			assert.equal(context.jobName, "custom");
			return [10, 20];
		}, "custom source")
		.sinkTo(
			forEachSink((value, timestamp) => {
				values.push({ value, timestamp });
			}),
		);
	const result = await environment.execute("custom");
	assert.equal(result.sinks[0]?.value, 2);
	assert.deepEqual(values, [
		{ value: 10, timestamp: undefined },
		{ value: 20, timestamp: undefined },
	]);
});

test("restores sink state before starting sources and exposes it to sinks", async () => {
	const environment = new StreamExecutionEnvironment();
	const observed = [];
	environment
		.fromSource((context) => {
			observed.push([...context.restoredState]);
			return [1];
		})
		.sinkTo({
			name: "stateful",
			stateKey: "cursor",
			async restoreState(context) {
				assert.equal(context.sinkName, "stateful");
				return { offset: 7 };
			},
			async write(records, context) {
				assert.deepEqual(context.restoredState.get("cursor"), { offset: 7 });
				return collect(records);
			},
		});
	environment.fromElements(2).sinkTo({
		name: "empty state",
		async restoreState() {
			return undefined;
		},
		async write(records, context) {
			assert.equal(context.restoredState.has("empty state"), false);
			return collect(records);
		},
	});

	const result = await environment.execute("restore");
	assert.deepEqual(observed, [[["cursor", { offset: 7 }]]]);
	assert.deepEqual(
		result.sinks.map(({ value }) => value),
		[
			[{ value: 1, timestamp: undefined }],
			[{ value: 2, timestamp: undefined }],
		],
	);
});

test("rejects sinks that restore the same state key", async () => {
	const environment = new StreamExecutionEnvironment();
	const stream = environment.fromElements(1);
	stream.sinkTo(
		{
			stateKey: "duplicate",
			restoreState: () => 0,
			async write() {},
		},
		"first",
	);
	stream.sinkTo(
		{
			stateKey: "duplicate",
			restoreState: () => 0,
			async write() {},
		},
		"second",
	);
	await assert.rejects(
		environment.execute(),
		/Duplicate sink state key duplicate/u,
	);
	await assert.rejects(
		environment.execute(),
		/Duplicate sink state key duplicate/u,
	);
});

test("rejects sink state keys outside the sink namespace", async () => {
	for (const stateKey of ["", "source:1", "operator:2:0"]) {
		const environment = new StreamExecutionEnvironment();
		environment
			.fromSource(() => [])
			.sinkTo(
				{
					stateKey,
					restoreState() {},
					async write() {},
				},
				"invalid-state-key",
			);
		await assert.rejects(
			environment.execute(`invalid-state-key-${stateKey}`),
			/stateKey outside the source: and operator: namespaces/u,
		);
	}
});

test("handles numeric timestamps and rejects unsafe timestamps", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements("a")
		.assignTimestamps(() => 42)
		.sinkTo(collectSink());
	const result = await environment.execute();
	assert.equal(result.jobName, "typescript-flink-job");
	assert.deepEqual(result.sinks[0]?.value, [{ value: "a", timestamp: 42 }]);

	for (const timestamp of [1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
		const invalid = new StreamExecutionEnvironment();
		invalid
			.fromElements("bad")
			.assignTimestamps(() => timestamp)
			.sinkTo(collectSink());
		await assert.rejects(invalid.execute(), RangeError);
	}
});

test("rejects execution without a sink and permits a later valid execution", async () => {
	const environment = new StreamExecutionEnvironment();
	const stream = environment.fromCollection([1]);
	await assert.rejects(environment.execute(), /at least one sink/u);
	stream.sinkTo(collectSink());
	const result = await environment.execute();
	assert.equal(result.executionId, "typescript-flink-job-1");
	assert.equal(
		(await environment.execute()).executionId,
		"typescript-flink-job-2",
	);
});

test("rejects concurrent execution while a source is still starting", async () => {
	const environment = new StreamExecutionEnvironment();
	const started = deferred();
	const release = deferred();
	environment
		.fromSource(async () => {
			started.resolve();
			await release.promise;
			return [1];
		})
		.sinkTo(collectSink());
	const execution = environment.execute("first");
	await started.promise;
	await assert.rejects(environment.execute("second"), /already running/u);
	release.resolve();
	assert.equal((await execution).executionId, "first-1");
});

test("propagates the first sink failure and aborts upstream iteration", async () => {
	const environment = new StreamExecutionEnvironment();
	const failure = new Error("sink rejected the row");
	let closed = 0;
	const close = deferred();
	const release = deferred();
	const source = {
		async *[Symbol.asyncIterator]() {
			try {
				yield 1;
				await release.promise;
			} finally {
				closed += 1;
				close.resolve();
			}
		},
	};
	environment.fromAsyncIterable(source).sinkTo(
		{
			async write(records) {
				for await (const record of records) {
					assert.equal(record.value, 1);
					throw failure;
				}
			},
		},
		"failing",
	);
	await assert.rejects(environment.execute(), (error) => error === failure);
	release.resolve();
	await close.promise;
	assert.equal(closed, 1);
});

test("keeps the first of multiple simultaneous sink failures", async () => {
	const environment = new StreamExecutionEnvironment();
	const first = new Error("first sink");
	const second = new Error("second sink");
	const stream = environment.fromElements(1);
	stream.sinkTo(
		{
			async write() {
				throw first;
			},
		},
		"first",
	);
	stream.sinkTo(
		{
			async write() {
				throw second;
			},
		},
		"second",
	);
	await assert.rejects(environment.execute(), (error) => error === first);
});

test("stops forEach sinks when their execution signal is aborted", async () => {
	const controller = new AbortController();
	controller.abort(new Error("cancel sink"));
	const sink = forEachSink(() => assert.fail("consumer must not run"));
	await assert.rejects(
		sink.write(
			(async function* () {
				yield { value: 1, timestamp: undefined };
			})(),
			{
				executionId: "sink-1",
				jobName: "sink-test",
				sinkName: "cancelled",
				signal: controller.signal,
			},
		),
		/cancel sink/u,
	);
	const collected = collectSink();
	await assert.rejects(
		collected.write(
			(async function* () {
				yield { value: 1, timestamp: undefined };
			})(),
			{
				executionId: "sink-1",
				jobName: "sink-test",
				sinkName: "cancelled",
				signal: controller.signal,
			},
		),
		/cancel sink/u,
	);
});
