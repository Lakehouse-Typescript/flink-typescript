import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

test("environment source constructors cover names, strategies, and async iterable forms", async () => {
	const environment = StreamExecutionEnvironment.getExecutionEnvironment();
	assert.equal(environment.checkpointIntervalMs, undefined);
	const storageFallback = new StreamExecutionEnvironment();
	storageFallback.setCheckpointStorage(new MemoryCheckpointStorage());
	assert.equal(storageFallback.checkpointIntervalMs, 1_000);
	storageFallback.enableCheckpointing(9);
	assert.equal(storageFallback.checkpointIntervalMs, 9);
	assert.equal(environment.getAutoWatermarkInterval(), 200);
	assert.equal(environment.setAutoWatermarkInterval(0), environment);
	assert.equal(environment.getAutoWatermarkInterval(), 0);
	for (const interval of [-1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
		assert.throws(
			() => environment.setAutoWatermarkInterval(interval),
			RangeError,
		);
	}

	const sourceTimestampStrategy = WatermarkStrategy.forMonotonousTimestamps();
	assert.ok(
		environment.fromSource(async function* () {}, sourceTimestampStrategy),
	);

	environment
		.fromElements("parallelism")
		.setParallelism(2)
		.setMaxParallelism(4);

	const strategy = WatermarkStrategy.forBoundedOutOfOrderness(
		0,
	).withTimestampAssigner(({ timestamp }) => timestamp);
	const values = environment.fromSource(
		async function* () {
			yield { id: "timed", timestamp: 5 };
		},
		strategy,
		"Clocked Source",
	);
	values.sinkTo(collectSink());
	const result = await environment.execute("source-strategy");
	assert.equal(environment.executionPlan().nodes[0]?.name, "Clocked Source");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value, timestamp }) => ({
			value,
			timestamp,
		})),
		[{ value: { id: "timed", timestamp: 5 }, timestamp: 5 }],
	);

	const direct = new StreamExecutionEnvironment();
	direct
		.fromAsyncIterable(
			(async function* () {
				yield "factory";
			})(),
		)
		.sinkTo(collectSink());
	assert.deepEqual(
		(await direct.execute("async-iterable-direct")).sinks[0]?.value.map(
			({ value }) => value,
		),
		["factory"],
	);

	const factory = new StreamExecutionEnvironment();
	factory
		.fromAsyncIterable(
			async () =>
				(async function* () {
					yield "created";
				})(),
			"Factory Source",
		)
		.sinkTo(collectSink());
	assert.deepEqual(
		(await factory.execute("async-iterable-factory")).sinks[0]?.value.map(
			({ value }) => value,
		),
		["created"],
	);
});

test("environment metric reporters are registered, called, and closed around execution", async () => {
	const environment = new StreamExecutionEnvironment();
	assert.throws(
		() => environment.addMetricReporter(null),
		/factory must be a function/u,
	);
	assert.throws(
		() => environment.addMetricReporter(() => ({}), { intervalMs: 0 }),
		/intervalMs/u,
	);

	const events = [];
	environment.addMetricReporter(
		({ jobName }) => {
			events.push(["factory", jobName]);
			return {
				open(context) {
					events.push(["open", context.jobName]);
				},
				report(snapshot) {
					events.push(["report", snapshot.length > 0]);
				},
				close() {
					events.push(["close"]);
				},
			};
		},
		{ intervalMs: 1 },
	);
	environment.fromElements(1).sinkTo({
		async write(records) {
			await new Promise((resolve) => setTimeout(resolve, 5));
			for await (const _record of records) {
			}
			return "done";
		},
	});

	const result = await environment.execute("reporter-job");
	assert.equal(result.sinks[0]?.value, "done");
	assert.deepEqual(events[0], ["factory", "reporter-job"]);
	assert.deepEqual(events[1], ["open", "reporter-job"]);
	assert.ok(events.some(([kind]) => kind === "report"));
	assert.deepEqual(events.at(-1), ["close"]);
});

test("metric reporters can omit optional lifecycle hooks", async () => {
	const environment = new StreamExecutionEnvironment();
	environment.addMetricReporter(() => ({ report() {} }));
	environment.fromElements(1).sinkTo(collectSink());
	const result = await environment.execute("reporter-without-lifecycle-hooks");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value),
		[1],
	);
});

test("metric reporters skip overlapping report calls", async () => {
	const environment = new StreamExecutionEnvironment();
	let reports = 0;
	let startReport;
	let finishReport;
	const reportStarted = new Promise((resolve) => {
		startReport = resolve;
	});
	const reportGate = new Promise((resolve) => {
		finishReport = resolve;
	});
	environment.addMetricReporter(
		() => ({
			async report() {
				reports += 1;
				if (reports === 1) {
					startReport();
					await reportGate;
				}
			},
		}),
		{ intervalMs: 1 },
	);
	environment.fromElements(1).sinkTo({
		async write(records) {
			await reportStarted;
			await new Promise((resolve) => setTimeout(resolve, 10));
			finishReport();
			for await (const _record of records) {
			}
		},
	});
	await environment.execute("reporter-overlap");
	assert.ok(reports >= 1);
});

test("sequence source snapshots checkpointed reader positions and restores completion", async () => {
	const storage = new MemoryCheckpointStorage();
	const createEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(100, { storage });
		environment.fromSequence(-2n, 3n).setParallelism(2).sinkTo(collectSink());
		return environment;
	};

	const first = await createEnvironment().execute("sequence-checkpoint");
	assert.deepEqual(
		first.sinks[0]?.value
			.map(({ value }) => value)
			.sort((a, b) => (a < b ? -1 : 1)),
		[-2n, -1n, 0n, 1n, 2n, 3n],
	);
	const snapshot = await storage.load("sequence-checkpoint");
	assert.ok(snapshot?.checkpointId !== undefined);
	assert.equal(snapshot?.states.get("source:1:0")?.nextValue, 1n);
	assert.equal(snapshot?.states.get("source:1:1")?.nextValue, 4n);

	const restored = await createEnvironment().execute("sequence-checkpoint");
	assert.deepEqual(restored.sinks[0]?.value, []);
	// The restored run completes at least one more checkpoint. A subtask may
	// answer a pending checkpoint before it finds its input empty, and then
	// takes the next checkpoint for its final barrier.
	const restoredSnapshot = await storage.load("sequence-checkpoint");
	assert.ok(restoredSnapshot.checkpointId > snapshot.checkpointId);
	assert.equal(restoredSnapshot.states.get("source:1:0")?.nextValue, 1n);
	assert.equal(restoredSnapshot.states.get("source:1:1")?.nextValue, 4n);

	const sparse = new StreamExecutionEnvironment();
	sparse.fromSequence(1n, 2n).setParallelism(3).sinkTo(collectSink());
	assert.deepEqual(
		(await sparse.execute("sparse-sequence")).sinks[0]?.value.map(
			({ value }) => value,
		),
		[1n, 2n],
	);
	for (const [from, to, expected] of [
		[1, 2n, TypeError],
		[2n, 1n, /from.*<=.*to/u],
		[-(1n << 63n) - 1n, 0n, /signed 64-bit/u],
	]) {
		assert.throws(
			() => new StreamExecutionEnvironment().fromSequence(from, to),
			expected,
		);
	}
});

test("sequence source restore validates completed intervals", async () => {
	const storage = new MemoryCheckpointStorage();
	const createEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(100, { storage });
		environment.fromSequence(1n, 4n).sinkTo(collectSink());
		return environment;
	};
	await createEnvironment().execute("invalid-sequence-interval");
	const saved = await storage.load("invalid-sequence-interval");
	assert.ok(saved);

	for (const [completed, expected] of [
		["invalid", /Invalid restored sequence source checkpoint/u],
		[[{ from: 0n, to: 1n }], /Invalid completed sequence source range/u],
	]) {
		const states = new Map(saved.states);
		states.set("source:1", {
			...states.get("source:1"),
			completed,
		});
		await storage.save({ ...saved, states });
		await assert.rejects(
			createEnvironment().execute("invalid-sequence-interval"),
			expected,
		);
	}
});

test("one-shot collection sources run without checkpoints and reject checkpoint restoration", async () => {
	const environment = new StreamExecutionEnvironment();
	const source = environment.fromCollection(
		(function* () {
			yield "once";
		})(),
	);
	source.sinkTo(collectSink());
	const result = await environment.execute("one-shot-collection");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value),
		["once"],
	);

	const checkpointed = new StreamExecutionEnvironment();
	checkpointed.enableCheckpointing(100);
	checkpointed
		.fromCollection(
			(function* () {
				yield "once";
			})(),
		)
		.sinkTo(collectSink());
	await assert.rejects(
		checkpointed.execute("one-shot-collection-checkpointed"),
		/must implement checkpoint snapshot and restore support/u,
	);
});

test("a sink reads its own value from the job result", async () => {
	const environment = new StreamExecutionEnvironment();
	const numbers = environment.fromElements(1, 2, 3, 4);
	const collected = numbers.map((value) => value * 10).sinkTo(collectSink());
	const counting = {
		name: "Counting Sink",
		createWriter() {
			return {
				async write(records) {
					let count = 0;
					for await (const _record of records) count += 1;
					return count;
				},
			};
		},
	};
	const counted = numbers
		.keyBy((value) => value % 2)
		.setParallelism(2)
		.sinkTo(counting);
	const result = await environment.execute("sink-values");

	assert.deepEqual(
		collected.valueFrom(result).map(({ value }) => value),
		[10, 20, 30, 40],
	);
	const counts = counted.valueFrom(result);
	assert.equal(counts.length, 2);
	assert.equal(
		counts.reduce((total, count) => total + count, 0),
		4,
	);

	const other = new StreamExecutionEnvironment();
	const unrun = other.fromElements(1).sinkTo(collectSink(), "Unrun");
	assert.throws(
		() => unrun.valueFrom({ ...result, sinks: [] }),
		/Sink Unrun has no value in job sink-values/u,
	);
});

test("the package exports its named error classes", async () => {
	const api = await import("../dist/index.js");
	for (const name of [
		"CheckpointExpiredError",
		"InvalidCheckpointFileError",
		"TableQueryError",
		"UnsupportedOperatorStateRedistributionError",
	]) {
		assert.equal(typeof api[name], "function", `${name} is exported`);
		assert.ok(api[name].prototype instanceof Error, `${name} is an Error`);
	}
	const expired = new api.CheckpointExpiredError(3n, 50);
	assert.equal(expired.name, "CheckpointExpiredError");
	assert.equal(expired.checkpointId, 3n);
});
