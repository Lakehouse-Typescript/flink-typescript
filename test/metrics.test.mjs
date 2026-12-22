import assert from "node:assert/strict";
import test from "node:test";
import { collectSink, StreamExecutionEnvironment } from "../dist/index.js";
import {
	MetricRegistry,
	createOperatorInputMetrics,
	createOperatorIoMetrics,
	observeOperatorInput,
	observeOperatorOutput,
	operatorMetricGroup,
	registerProcessMetrics,
	sinkMetricGroup,
	subtaskMetricGroup,
} from "../dist/stream/metrics.js";

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

async function* from(values) {
	yield* values;
}

test("keyed reductions count each input once", async () => {
	for (const parallelism of [1, 2]) {
		for (const sync of [false, true]) {
			const env = new StreamExecutionEnvironment();
			const keyed = env
				.fromElements(1, 2, 3, 4)
				.keyBySync((value) => value % 2)
				.setParallelism(parallelism);
			const reduced = sync
				? keyed.reduceSync((a, b) => a + b)
				: keyed.reduce((a, b) => a + b);
			reduced.sinkTo(collectSink());
			const result = await env.execute();
			const metrics = result.metrics.filter(({ scope }) =>
				scope.includes("-Keyed%20Reduce/subtask-"),
			);
			assert.equal(metrics.length, parallelism);
			assert.equal(
				metrics.reduce(
					(sum, group) => sum + group.metrics.numRecordsIn.value,
					0,
				),
				4,
			);
		}
	}
});

test("metric groups register reusable metrics and snapshot values or gauge errors", () => {
	const registry = new MetricRegistry();
	assert.deepEqual(registry.snapshot(), []);
	assert.equal(
		registry.rootGroup.getMetricIdentifier("root-metric"),
		"root-metric",
	);
	const group = registry.rootGroup.addGroup("job scope");
	assert.equal(registry.rootGroup.addGroup("job scope"), group);
	assert.deepEqual(group.getScopeComponents(), ["job scope"]);
	assert.equal(
		group.getMetricIdentifier("record-count"),
		"job scope.record-count",
	);
	assert.throws(() => group.addGroup("  "), /must be non-empty/u);
	assert.throws(() => group.getMetricIdentifier(""), /must be non-empty/u);

	const counter = group.counter("records");
	assert.equal(group.counter("records"), counter);
	counter.inc(3);
	counter.dec(1);
	assert.equal(counter.getCount(), 2);
	assert.throws(() => counter.inc(-1), /non-negative safe integers/u);
	assert.throws(() => counter.dec(1.5), /non-negative safe integers/u);
	assert.throws(
		() => counter.inc(Number.MAX_SAFE_INTEGER),
		/exceeded the safe integer range/u,
	);

	const gauge = group.gauge("queue-size", () => 7);
	assert.equal(group.gauge("queue-size", gauge), gauge);
	group.gauge("failing-gauge", () => {
		throw new Error("gauge failed");
	});
	group.gauge("non-error-gauge", () => {
		throw "not an Error";
	});
	assert.throws(
		() => group.gauge("invalid-gauge", {}),
		/must provide getValue/u,
	);
	assert.throws(
		() => group.gauge("records", () => 1),
		/already registered as a counter/u,
	);

	const meter = group.meter("events");
	assert.equal(group.meter("events"), meter);
	meter.markEvent(4);
	assert.equal(meter.getCount(), 4);
	assert.ok(meter.getRate() > 0);
	assert.throws(() => meter.markEvent(-1), /non-negative safe integers/u);

	const emptyMeter = group.meter("empty-meter");
	assert.equal(emptyMeter.getRate(), 0);
	const now = Date.now;
	try {
		const expiringMeter = group.meter("expiring-meter");
		Date.now = () => 100_000;
		expiringMeter.markEvent(2);
		Date.now = () => 161_000;
		assert.equal(expiringMeter.getRate(), 0);
		assert.equal(expiringMeter.getCount(), 2);
	} finally {
		Date.now = now;
	}

	const snapshot = registry.snapshot();
	assert.equal(snapshot.length, 1);
	assert.equal(snapshot[0].scope, "job%20scope");
	assert.deepEqual(snapshot[0].metrics.records, { type: "counter", value: 2 });
	assert.deepEqual(snapshot[0].metrics["queue-size"], {
		type: "gauge",
		value: 7,
	});
	assert.deepEqual(snapshot[0].metrics["failing-gauge"], {
		type: "gauge",
		error: "gauge failed",
	});
	assert.deepEqual(snapshot[0].metrics["non-error-gauge"], {
		type: "gauge",
		error: "not an Error",
	});
	assert.equal(snapshot[0].metrics.events.type, "meter");
	assert.equal(snapshot[0].metrics.events.count, 4);

	const orderedRegistry = new MetricRegistry();
	orderedRegistry.rootGroup.addGroup("z").counter("records");
	orderedRegistry.rootGroup.addGroup("a").counter("records");
	assert.deepEqual(
		orderedRegistry.snapshot().map(({ scope }) => scope),
		["a", "z"],
	);
});

test("histograms retain bounded samples and report empty and populated statistics", () => {
	const registry = new MetricRegistry();
	const group = registry.rootGroup.addGroup("histograms");
	const histogram = group.histogram("latency");
	const empty = histogram.getStatistics();
	assert.ok(Number.isNaN(empty.getMin()));
	assert.ok(Number.isNaN(empty.getMax()));
	assert.ok(Number.isNaN(empty.getMean()));
	assert.ok(Number.isNaN(empty.getStdDev()));
	assert.ok(Number.isNaN(empty.getQuantile(0.5)));
	assert.deepEqual(empty.getValues(), []);
	assert.equal(empty.size(), 0);
	assert.deepEqual(registry.snapshot()[0].metrics.latency.statistics, {
		count: 0,
		sampleSize: 0,
		min: undefined,
		max: undefined,
		mean: undefined,
		stdDev: undefined,
		median: undefined,
		p95: undefined,
		p99: undefined,
	});

	histogram.update(4);
	histogram.update(1);
	histogram.update(3);
	const populatedSnapshot = registry.snapshot()[0].metrics.latency.statistics;
	assert.equal(populatedSnapshot.sampleSize, 3);
	assert.equal(populatedSnapshot.median, 3);
	const statistics = histogram.getStatistics();
	assert.equal(histogram.getCount(), 3);
	assert.equal(statistics.getMin(), 1);
	assert.equal(statistics.getMax(), 4);
	assert.equal(statistics.getMean(), 8 / 3);
	assert.equal(statistics.getQuantile(0), 1);
	assert.equal(statistics.getQuantile(1), 4);
	assert.equal(statistics.getQuantile(0.5), 3);
	assert.equal(statistics.size(), 3);
	const copied = statistics.getValues();
	assert.deepEqual(copied, [4, 1, 3]);
	assert.throws(() => statistics.getQuantile(-0.1), /between 0 and 1/u);
	assert.throws(() => statistics.getQuantile(1.1), /between 0 and 1/u);
	assert.throws(() => statistics.getQuantile(Number.NaN), /between 0 and 1/u);
	assert.throws(
		() => histogram.update(Number.POSITIVE_INFINITY),
		/finite numbers/u,
	);

	for (let value = 0; value < 2_050; value += 1) histogram.update(value);
	const bounded = histogram.getStatistics();
	assert.equal(histogram.getCount(), 2_053);
	assert.equal(bounded.size(), 2_048);
	assert.equal(bounded.getMin(), 2);
	assert.equal(bounded.getMax(), 2_049);
});

test("operator metrics track records, watermarks, statuses, and late drops", async () => {
	const registry = new MetricRegistry();
	const group = registry.rootGroup.addGroup("operator");
	const input = createOperatorInputMetrics(group, 2);
	const output = createOperatorIoMetrics(group, 2, {
		trackLateRecordsDropped: true,
	});
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	input.recordInput({ value: "a", timestamp: 1 }, 0);
	input.recordInput(barrier, 0);
	input.recordInput({ kind: "watermark-status", status: "idle" }, 1);
	input.recordInput({ kind: "watermark", timestamp: 5 }, 0);
	input.recordInput({ kind: "watermark", timestamp: 8 }, 1);
	input.recordInput({ kind: "watermark-status", status: "idle" }, 0);
	input.recordInput({ kind: "watermark-status", status: "active" }, 1);
	input.recordInput({ kind: "watermark-status", status: "active" }, -1);
	input.recordInput({ value: "ignored-index", timestamp: 2 }, 2);

	output.recordOutput(barrier);
	output.recordOutput({ kind: "watermark-status", status: "idle" });
	output.recordOutput({ kind: "watermark", timestamp: 12 });
	output.recordOutput({
		kind: "side-output",
		tagId: "late",
		value: "b",
		timestamp: 2,
	});
	output.recordLateRecordDropped();

	const snapshots = registry.snapshot();
	const metrics = snapshots[0].metrics;
	assert.equal(metrics.numRecordsIn.value, 2);
	assert.equal(metrics.numRecordsOut.value, 1);
	assert.equal(metrics.numLateRecordsDropped.value, 1);
	assert.equal(metrics.currentInputWatermark.value, 8);
	assert.equal(metrics.currentInput1Watermark.value, 5);
	assert.equal(metrics.currentInput2Watermark.value, 8);
	assert.equal(metrics.currentOutputWatermark.value, 12);

	const zeroInput = createOperatorInputMetrics(group, 0);
	zeroInput.recordInput({ value: "unused", timestamp: 0 });
	assert.throws(
		() => createOperatorInputMetrics(group, -1),
		/non-negative integer/u,
	);
	assert.throws(
		() => createOperatorInputMetrics(group, 1.5),
		/non-negative integer/u,
	);
	const noLateMetric = createOperatorIoMetrics(group);
	noLateMetric.recordLateRecordDropped();
	noLateMetric.recordInput({ value: "tracked", timestamp: 0 });

	const observedInput = await collect(
		observeOperatorInput(
			from([{ value: 2, timestamp: 2 }]),
			createOperatorInputMetrics(group),
		),
	);
	assert.deepEqual(observedInput, [{ value: 2, timestamp: 2 }]);
	const observedOutput = await collect(
		observeOperatorOutput(
			from([{ value: 3, timestamp: 3 }]),
			createOperatorIoMetrics(group),
		),
	);
	assert.deepEqual(observedOutput, [{ value: 3, timestamp: 3 }]);
});

test("operator record rates count each record in the second it arrived", () => {
	const registry = new MetricRegistry();
	const now = Date.now;
	try {
		let clock = 0;
		let clockReads = 0;
		// Every reading is 2 ms after the last, so records never share one.
		Date.now = () => {
			clockReads += 1;
			clock += 2;
			return clock;
		};
		// Use up any reading that earlier records still share.
		const warmup = createOperatorInputMetrics(
			registry.rootGroup.addGroup("warmup"),
		);
		for (let index = 0; index < 64; index += 1) warmup.recordRecordInput();

		const stepped = createOperatorInputMetrics(
			registry.rootGroup.addGroup("stepped"),
		);
		clock = 99_998;
		for (let index = 0; index < 1_500; index += 1) {
			stepped.recordRecordInput();
		}
		const steppedRate = () =>
			registry.snapshot().find(({ scope }) => scope === "stepped").metrics
				.numRecordsInPerSecond;
		// 500 records each in seconds 100 and 101, and 500 more after them.
		Date.now = () => 103_000;
		assert.deepEqual(steppedRate(), { type: "meter", count: 1_500, rate: 500 });
		// Second 100 has left the 60 second window.
		Date.now = () => 161_500;
		assert.deepEqual(steppedRate(), {
			type: "meter",
			count: 1_500,
			rate: 1_000_000 / 60_500,
		});

		// Records that arrive in the same millisecond share clock readings.
		clockReads = 0;
		Date.now = () => {
			clockReads += 1;
			return 200_000;
		};
		const burst = createOperatorInputMetrics(
			registry.rootGroup.addGroup("burst"),
		);
		for (let index = 0; index < 1_000; index += 1) burst.recordRecordInput();
		assert.ok(clockReads < 50, `read the clock ${clockReads} times`);
		Date.now = () => 200_500;
		assert.deepEqual(
			registry.snapshot().find(({ scope }) => scope === "burst").metrics
				.numRecordsInPerSecond,
			{ type: "meter", count: 1_000, rate: 1_000 },
		);
	} finally {
		Date.now = now;
	}
});

test("metric scopes can be derived for operators, subtasks, and sinks", () => {
	const registry = new MetricRegistry();
	const root = registry.rootGroup;
	assert.deepEqual(operatorMetricGroup(root, 5, "Map").getScopeComponents(), [
		"operator-5-Map",
	]);
	assert.deepEqual(subtaskMetricGroup(root, undefined).getScopeComponents(), [
		"subtask-0",
	]);
	assert.deepEqual(subtaskMetricGroup(root, 2).getScopeComponents(), [
		"subtask-2",
	]);
	assert.deepEqual(sinkMetricGroup(root, 9, "Iceberg").getScopeComponents(), [
		"sink-9-Iceberg",
	]);
	assert.deepEqual(subtaskMetricGroup(undefined, 2).getScopeComponents(), [
		"subtask-2",
	]);
	assert.deepEqual(
		sinkMetricGroup(undefined, 9, "Iceberg").getScopeComponents(),
		["sink-9-Iceberg"],
	);
	const fallback = operatorMetricGroup(undefined, 1, "Filter");
	fallback.counter("records").inc();
	assert.equal(
		fallback.getMetricIdentifier("records"),
		"operator-1-Filter.records",
	);

	const processMetrics = registry.rootGroup.addGroup("process");
	registerProcessMetrics(processMetrics);
	const processSnapshot = registry
		.snapshot()
		.find(({ scope }) => scope === "process");
	assert.equal(processSnapshot.metrics.residentMemoryBytes.type, "gauge");
	assert.equal(typeof processSnapshot.metrics.heapUsedBytes.value, "number");
});
