import process from "node:process";
import { transformAsyncIterable } from "./async-iterable.js";
import {
	isStreamCheckpointBarrier,
	isStreamWatermark,
	isStreamWatermarkStatus,
} from "./types.js";
import type { StreamElement } from "./types.js";

/**
 * A count that goes up and down. The built-in counter starts at 0, and
 * throws a `RangeError` for an amount that is not a non-negative safe
 * integer.
 */
export interface Counter {
	/** Adds `amount`, 1 by default. */
	inc(amount?: number): void;
	/** Subtracts `amount`, 1 by default. */
	dec(amount?: number): void;
	/** Returns the current count. */
	getCount(): number;
}

/** A metric whose value is read when metrics are reported. */
export interface Gauge<T> {
	/** Returns the current value. A thrown error is reported as the gauge's error. */
	getValue(): T;
}

/** Counts events and their rate. */
export interface Meter {
	/**
	 * Records `events` events, 1 by default. The built-in meter throws a
	 * `RangeError` when it is not a non-negative safe integer.
	 */
	markEvent(events?: number): void;
	/** Returns the number of events recorded in total. */
	getCount(): number;
	/** Returns the average events per second over at most the last 60 seconds. */
	getRate(): number;
}

/**
 * Statistics over a histogram's samples, which for the built-in histogram
 * are its last 2048 values. Each method returns `NaN` when there are none.
 */
export interface HistogramStatistics {
	/** Returns the largest sample. */
	getMax(): number;
	/** Returns the mean of the samples. */
	getMean(): number;
	/** Returns the smallest sample. */
	getMin(): number;
	/**
	 * Returns the sample at `quantile`, from 0 to 1.
	 *
	 * @throws RangeError when `quantile` is outside 0 to 1.
	 */
	getQuantile(quantile: number): number;
	/** Returns the population standard deviation of the samples. */
	getStdDev(): number;
	/** Returns a copy of the samples, oldest first. */
	getValues(): readonly number[];
	/** Returns the number of samples. */
	size(): number;
}

/**
 * Histogram statistics in a metric snapshot. The sample statistics are
 * `undefined` when there are no samples.
 */
export interface HistogramStatisticsSnapshot {
	/** Number of values recorded in total. */
	readonly count: number;
	/** Number of samples the statistics cover. */
	readonly sampleSize: number;
	/** The smallest sample. */
	readonly min: number | undefined;
	/** The largest sample. */
	readonly max: number | undefined;
	/** The mean of the samples. */
	readonly mean: number | undefined;
	/** The population standard deviation of the samples. */
	readonly stdDev: number | undefined;
	/** The 0.5 quantile. */
	readonly median: number | undefined;
	/** The 0.95 quantile. */
	readonly p95: number | undefined;
	/** The 0.99 quantile. */
	readonly p99: number | undefined;
}

/** Records a distribution of values. */
export interface Histogram {
	/**
	 * Records `value`. The built-in histogram keeps the last 2048 values and
	 * throws a `RangeError` for a value that is not finite.
	 */
	update(value: number): void;
	/** Returns the number of values recorded in total. */
	getCount(): number;
	/** Returns statistics over the current samples. */
	getStatistics(): HistogramStatistics;
}

/**
 * A named scope of metrics, such as a job, an operator, or a subtask. Names
 * must not be empty or only whitespace, or the methods throw a `TypeError`.
 * Registering a name that already holds a metric of the same type returns
 * the existing metric; one of another type throws.
 */
export interface MetricGroup {
	/** Registers a counter, by default a new built-in one, and returns it. */
	counter(name: string, counter?: Counter): Counter;
	/** Registers a gauge, or a function used as one, and returns it. */
	gauge<T>(name: string, gauge: Gauge<T> | (() => T)): Gauge<T>;
	/** Registers a meter, by default a new built-in one, and returns it. */
	meter(name: string, meter?: Meter): Meter;
	/** Registers a histogram, by default a new built-in one, and returns it. */
	histogram(name: string, histogram?: Histogram): Histogram;
	/** Returns the subgroup `name`, creating it when it does not exist. */
	addGroup(name: string): MetricGroup;
	/** Returns the group's scope components and `metricName`, joined with dots. */
	getMetricIdentifier(metricName: string): string;
	/** Returns the names of the group and its parents, outermost first. */
	getScopeComponents(): readonly string[];
}

/** The value of one metric in a snapshot. A gauge that threw reports `error`. */
export type MetricSnapshotValue =
	| { readonly type: "counter"; readonly value: number }
	| { readonly type: "gauge"; readonly value: unknown }
	| { readonly type: "gauge"; readonly error: string }
	| { readonly type: "meter"; readonly count: number; readonly rate: number }
	| {
			readonly type: "histogram";
			readonly statistics: HistogramStatisticsSnapshot;
	  };

/** The metrics of one group at one moment. */
export interface MetricGroupSnapshot {
	/** The group's scope components, URI-encoded and joined with `/`. */
	readonly scope: string;
	/** The value of each metric, by name. */
	readonly metrics: Readonly<Record<string, MetricSnapshotValue>>;
}

/** Identifies the job run a metric reporter reports for. */
export interface MetricReporterContext {
	/** The name of the job. */
	readonly jobName: string;
	/** The run's execution ID; see `SourceContext.executionId`. */
	readonly executionId: string;
}

/**
 * Sends metric snapshots somewhere. In each execution attempt the runtime
 * creates a reporter, calls `open()`, then `report()` every interval, and
 * `close()` when the attempt ends. Errors go to the `onError` option, or
 * to `console.warn`, and never fail the job.
 */
export interface MetricReporter {
	/** Called once after the reporter is created. If it fails, `close()` follows. */
	open?(context: MetricReporterContext): void | Promise<void>;
	/**
	 * Receives snapshots of every group that has metrics, sorted by scope.
	 * A report is skipped while the previous one is still running.
	 */
	report(metrics: readonly MetricGroupSnapshot[]): void | Promise<void>;
	/**
	 * Called once when the attempt ends, after a running report finishes.
	 * No final report is sent first.
	 */
	close?(): void | Promise<void>;
}

/** Creates a metric reporter for an execution attempt. */
export type MetricReporterFactory = (
	context: MetricReporterContext,
) => MetricReporter | Promise<MetricReporter>;

/** The reporter step that failed: creating, opening, reporting, or closing. */
export type MetricReporterErrorPhase = "factory" | "open" | "report" | "close";

/** Options for `StreamExecutionEnvironment.addMetricReporter()`. */
export interface MetricReporterOptions {
	/** Milliseconds between reports. Defaults to 10000. */
	readonly intervalMs?: number;
	/** Receives reporter errors. Without it they are logged with `console.warn`. */
	readonly onError?: (error: unknown, phase: MetricReporterErrorPhase) => void;
}

export interface OperatorInputMetrics {
	recordInput(element: StreamElement<unknown>, inputIndex?: number): void;
	recordRecordInput(): void;
}

export interface OperatorIoMetrics extends OperatorInputMetrics {
	recordOutput(element: StreamElement<unknown>): void;
	recordRecordOutput(): void;
	recordLateRecordDropped(): void;
}

type RegisteredMetric =
	| { readonly type: "counter"; readonly metric: Counter }
	| { readonly type: "gauge"; readonly metric: Gauge<unknown> }
	| { readonly type: "meter"; readonly metric: Meter }
	| { readonly type: "histogram"; readonly metric: Histogram };

const METER_WINDOW_MS = 60_000;
const METER_FLUSH_THRESHOLD = 1_024;
const MAX_HISTOGRAM_SAMPLES = 2_048;
const METER_CLOCK_MAX_STRIDE = 64;

// Meter buckets are whole seconds, and reading the clock costs more than the
// rest of recording a record. While records arrive within a millisecond of
// each other, they share clock readings: each such reading doubles how many
// records share the next one, up to METER_CLOCK_MAX_STRIDE. A reading that is
// further apart, or earlier, goes back to one reading per record.
let meterClockBucket = 0;
let meterClockReadAt = Number.NEGATIVE_INFINITY;
let meterClockStride = 1;
let meterClockUses = 0;

function currentMeterBucket(): number {
	if (meterClockUses > 0) {
		meterClockUses -= 1;
		return meterClockBucket;
	}
	const now = Date.now();
	meterClockStride =
		now >= meterClockReadAt && now - meterClockReadAt <= 1
			? Math.min(meterClockStride * 2, METER_CLOCK_MAX_STRIDE)
			: 1;
	meterClockReadAt = now;
	meterClockUses = meterClockStride - 1;
	meterClockBucket = Math.floor(now / 1_000);
	return meterClockBucket;
}

export class MetricRegistry {
	private readonly groups = new Map<string, MetricGroupImpl>();
	readonly rootGroup: MetricGroup;

	constructor() {
		this.rootGroup = this.createGroup([]);
	}

	snapshot(): readonly MetricGroupSnapshot[] {
		return [...this.groups.values()]
			.filter((group) => group.scope.length > 0 && group.size > 0)
			.sort((left, right) => left.scope.localeCompare(right.scope))
			.map((group) => group.snapshot());
	}

	private createGroup(components: readonly string[]): MetricGroupImpl {
		const key = JSON.stringify(components);
		const group = new MetricGroupImpl(components, this.groups);
		this.groups.set(key, group);
		return group;
	}
}

export function registerProcessMetrics(group: MetricGroup): void {
	group.gauge("residentMemoryBytes", () => process.memoryUsage().rss);
	group.gauge("heapTotalBytes", () => process.memoryUsage().heapTotal);
	group.gauge("heapUsedBytes", () => process.memoryUsage().heapUsed);
	group.gauge("externalMemoryBytes", () => process.memoryUsage().external);
	group.gauge("arrayBuffersBytes", () => process.memoryUsage().arrayBuffers);
	group.gauge("cpuUserMicros", () => process.cpuUsage().user);
	group.gauge("cpuSystemMicros", () => process.cpuUsage().system);
	group.gauge("uptimeSeconds", () => process.uptime());
}

export function operatorMetricGroup(
	base: MetricGroup | undefined,
	operatorId: number,
	operatorName: string,
): MetricGroup {
	const root = base ?? new MetricRegistry().rootGroup;
	return root.addGroup(`operator-${operatorId}-${operatorName}`);
}

export function subtaskMetricGroup(
	base: MetricGroup | undefined,
	subtaskIndex: number | undefined,
): MetricGroup {
	const root = base ?? new MetricRegistry().rootGroup;
	return root.addGroup(`subtask-${subtaskIndex ?? 0}`);
}

export function sinkMetricGroup(
	base: MetricGroup | undefined,
	sinkId: number,
	sinkName: string,
): MetricGroup {
	const root = base ?? new MetricRegistry().rootGroup;
	return root.addGroup(`sink-${sinkId}-${sinkName}`);
}

export function createOperatorIoMetrics(
	group: MetricGroup,
	inputCount = 1,
	options: { readonly trackLateRecordsDropped?: boolean } = {},
): OperatorIoMetrics {
	const inputMetrics = createOperatorInputMetrics(group, inputCount);
	const outputMetricBuffer = new BufferedRecordMetrics();
	const recordsOut = group.counter("numRecordsOut", outputMetricBuffer.counter);
	const recordsOutRate = group.meter(
		"numRecordsOutPerSecond",
		outputMetricBuffer.meter,
	);
	const canBufferOutputMetrics =
		recordsOut === outputMetricBuffer.counter &&
		recordsOutRate === outputMetricBuffer.meter;
	const lateRecordsDropped = options.trackLateRecordsDropped
		? group.counter("numLateRecordsDropped")
		: undefined;
	let outputWatermark = Number.NEGATIVE_INFINITY;

	group.gauge("currentOutputWatermark", () => outputWatermark);

	const recordRecordOutput = canBufferOutputMetrics
		? () => outputMetricBuffer.record()
		: () => {
				recordsOut.inc();
				recordsOutRate.markEvent();
			};
	return {
		recordInput: inputMetrics.recordInput,
		recordRecordInput: inputMetrics.recordRecordInput,
		recordOutput(element) {
			if (
				isStreamCheckpointBarrier(element) ||
				isStreamWatermarkStatus(element)
			) {
				return;
			}
			if (isStreamWatermark(element)) {
				outputWatermark = element.timestamp;
				return;
			}
			recordRecordOutput();
		},
		recordRecordOutput,
		recordLateRecordDropped() {
			lateRecordsDropped?.inc();
		},
	};
}

export function createOperatorInputMetrics(
	group: MetricGroup,
	inputCount = 1,
): OperatorInputMetrics {
	if (!Number.isSafeInteger(inputCount) || inputCount < 0) {
		throw new RangeError("Operator input count must be a non-negative integer");
	}
	const inputWatermarks = Array.from(
		{ length: inputCount },
		() => Number.NEGATIVE_INFINITY,
	);
	const inputStatuses = Array.from(
		{ length: inputCount },
		(): "active" | "idle" => "active",
	);
	let currentInputWatermark = Number.NEGATIVE_INFINITY;
	const inputMetricBuffer =
		inputCount > 0 ? new BufferedRecordMetrics() : undefined;
	const recordsIn = inputMetricBuffer
		? group.counter("numRecordsIn", inputMetricBuffer.counter)
		: undefined;
	const recordsInRate =
		inputCount > 0
			? group.meter("numRecordsInPerSecond", inputMetricBuffer!.meter)
			: undefined;
	const canBufferInputMetrics =
		inputMetricBuffer !== undefined &&
		recordsIn === inputMetricBuffer.counter &&
		recordsInRate === inputMetricBuffer.meter;
	const recordRecordInput = canBufferInputMetrics
		? () => inputMetricBuffer!.record()
		: recordsIn && recordsInRate
			? () => {
					recordsIn.inc();
					recordsInRate.markEvent();
				}
			: () => {};

	if (inputCount > 0) {
		group.gauge("currentInputWatermark", () => currentInputWatermark);
	}
	if (inputCount > 1) {
		inputWatermarks.forEach((_, index) => {
			group.gauge(
				`currentInput${index + 1}Watermark`,
				() => inputWatermarks[index]!,
			);
		});
	}

	return {
		recordInput(element, inputIndex = 0) {
			if (
				isStreamCheckpointBarrier(element) ||
				isStreamWatermarkStatus(element)
			) {
				if (
					isStreamWatermarkStatus(element) &&
					inputIndex >= 0 &&
					inputIndex < inputStatuses.length
				) {
					inputStatuses[inputIndex] = element.status;
					updateCurrentInputWatermark();
				}
				return;
			}
			if (isStreamWatermark(element)) {
				if (inputIndex >= 0 && inputIndex < inputWatermarks.length) {
					inputWatermarks[inputIndex] = Math.max(
						inputWatermarks[inputIndex]!,
						element.timestamp,
					);
					updateCurrentInputWatermark();
				}
				return;
			}
			recordRecordInput();
		},
		recordRecordInput,
	};

	function updateCurrentInputWatermark(): void {
		let minimum = Number.POSITIVE_INFINITY;
		let hasActiveInput = false;
		for (const [index, status] of inputStatuses.entries()) {
			if (status !== "active") continue;
			minimum = Math.min(minimum, inputWatermarks[index]!);
			hasActiveInput = true;
		}
		if (hasActiveInput) {
			currentInputWatermark = Math.max(currentInputWatermark, minimum);
		}
	}
}

export function observeOperatorInput<T>(
	input: AsyncIterable<StreamElement<T>>,
	metrics: OperatorInputMetrics,
	inputIndex = 0,
): AsyncIterable<StreamElement<T>> {
	return transformAsyncIterable(input, (element) => {
		if ("kind" in element) metrics.recordInput(element, inputIndex);
		else metrics.recordRecordInput();
		return element;
	});
}

export function observeOperatorOutput<T>(
	input: AsyncIterable<StreamElement<T>>,
	metrics: OperatorIoMetrics,
): AsyncIterable<StreamElement<T>> {
	return transformAsyncIterable(input, (element) => {
		if ("kind" in element) metrics.recordOutput(element);
		else metrics.recordRecordOutput();
		return element;
	});
}

class MetricGroupImpl implements MetricGroup {
	private readonly metrics = new Map<string, RegisteredMetric>();

	constructor(
		private readonly components: readonly string[],
		private readonly groups: Map<string, MetricGroupImpl>,
	) {}

	get scope(): string {
		return this.components
			.map((component) => encodeURIComponent(component))
			.join("/");
	}

	get size(): number {
		return this.metrics.size;
	}

	counter(name: string, counter?: Counter): Counter {
		return this.register(name, "counter", () => counter ?? new LocalCounter());
	}

	gauge<T>(name: string, gauge: Gauge<T> | (() => T)): Gauge<T> {
		const value: Gauge<T> =
			typeof gauge === "function" ? { getValue: gauge } : gauge;
		if (!value || typeof value.getValue !== "function") {
			throw new TypeError(`Gauge ${name} must provide getValue()`);
		}
		return this.register(name, "gauge", () => value) as Gauge<T>;
	}

	meter(name: string, meter?: Meter): Meter {
		return this.register(name, "meter", () => meter ?? new LocalMeter());
	}

	histogram(name: string, histogram?: Histogram): Histogram {
		return this.register(
			name,
			"histogram",
			() => histogram ?? new LocalHistogram(),
		);
	}

	addGroup(name: string): MetricGroup {
		validateMetricName(name, "Metric group name");
		const components = [...this.components, name];
		const key = JSON.stringify(components);
		const existing = this.groups.get(key);
		if (existing) return existing;
		const group = new MetricGroupImpl(components, this.groups);
		this.groups.set(key, group);
		return group;
	}

	getMetricIdentifier(metricName: string): string {
		validateMetricName(metricName, "Metric name");
		const prefix = this.components.join(".");
		return prefix.length === 0 ? metricName : `${prefix}.${metricName}`;
	}

	getScopeComponents(): readonly string[] {
		return [...this.components];
	}

	snapshot(): MetricGroupSnapshot {
		const metrics = Object.create(null) as Record<string, MetricSnapshotValue>;
		for (const [name, entry] of this.metrics) {
			if (entry.type === "counter") {
				metrics[name] = { type: "counter", value: entry.metric.getCount() };
			} else if (entry.type === "gauge") {
				try {
					metrics[name] = {
						type: "gauge",
						value: entry.metric.getValue(),
					};
				} catch (error) {
					metrics[name] = {
						type: "gauge",
						error: error instanceof Error ? error.message : String(error),
					};
				}
			} else if (entry.type === "meter") {
				metrics[name] = {
					type: "meter",
					count: entry.metric.getCount(),
					rate: entry.metric.getRate(),
				};
			} else {
				metrics[name] = {
					type: "histogram",
					statistics: histogramStatisticsSnapshot(
						entry.metric.getCount(),
						entry.metric.getStatistics(),
					),
				};
			}
		}
		return { scope: this.scope, metrics };
	}

	private register<T extends RegisteredMetric["metric"]>(
		name: string,
		type: RegisteredMetric["type"],
		create: () => T | RegisteredMetric,
	): T {
		validateMetricName(name, "Metric name");
		const existing = this.metrics.get(name);
		if (existing) {
			if (existing.type !== type) {
				throw new Error(
					`Metric ${name} is already registered as a ${existing.type}`,
				);
			}
			return existing.metric as T;
		}
		const value = create();
		const registered = { type, metric: value } as RegisteredMetric;
		this.metrics.set(name, registered);
		return registered.metric as T;
	}
}

class LocalCounter implements Counter {
	private count = 0;

	inc(amount = 1): void {
		if (amount === 1) {
			if (this.count === Number.MAX_SAFE_INTEGER) {
				throw new RangeError("Metric count exceeded the safe integer range");
			}
			this.count += 1;
			return;
		}
		this.count = checkedCounterValue(this.count + checkedCounterDelta(amount));
	}

	dec(amount = 1): void {
		this.count = checkedCounterValue(this.count - checkedCounterDelta(amount));
	}

	getCount(): number {
		return this.count;
	}
}

class LocalMeter implements Meter {
	private count = 0;
	private readonly events = new Map<number, number>();
	private readonly pendingEventsByBucket = new Map<number, number>();
	private pendingEvents = 0;
	private lastPrunedBucket = Number.NEGATIVE_INFINITY;

	markEvent(events = 1): void {
		const amount = events === 1 ? 1 : checkedCounterDelta(events);
		this.markEventsAtBucket(Math.floor(Date.now() / 1_000), amount);
	}

	markEventsAtBucket(bucket: number, amount: number): void {
		this.count = checkedCounterValue(this.count + amount);
		this.pendingEvents += amount;
		this.pendingEventsByBucket.set(
			bucket,
			(this.pendingEventsByBucket.get(bucket) ?? 0) + amount,
		);
		if (this.pendingEvents >= METER_FLUSH_THRESHOLD) {
			this.flush();
		}
	}

	getCount(): number {
		return this.count;
	}

	getRate(): number {
		const now = Date.now();
		this.flush(now);
		this.prune(now);
		if (this.events.size === 0) return 0;
		const firstBucket = Math.min(...this.events.keys());
		const elapsedMs = Math.max(1_000, now - firstBucket * 1_000);
		const recentCount = [...this.events.values()].reduce(
			(sum, events) => sum + events,
			0,
		);
		return (recentCount * 1_000) / elapsedMs;
	}

	private prune(now: number): void {
		const currentBucket = Math.floor(now / 1_000);
		if (currentBucket === this.lastPrunedBucket) return;
		this.lastPrunedBucket = currentBucket;
		const oldestBucket = Math.floor((now - METER_WINDOW_MS) / 1_000);
		for (const bucket of this.events.keys()) {
			if (bucket < oldestBucket) this.events.delete(bucket);
		}
	}

	private flush(now = Date.now()): void {
		if (this.pendingEvents === 0) return;
		for (const [bucket, events] of this.pendingEventsByBucket) {
			this.events.set(bucket, (this.events.get(bucket) ?? 0) + events);
		}
		this.pendingEventsByBucket.clear();
		this.pendingEvents = 0;
		this.prune(now);
	}
}

class BufferedRecordMetrics {
	private readonly counterMetric = new LocalCounter();
	private readonly meterMetric = new LocalMeter();
	private counterCount = 0;
	private meterCount = 0;
	private pendingRecords = 0;
	// Records of the latest bucket are counted here and moved to the map only
	// when the bucket changes, so most records skip the map.
	private pendingBucket = Number.NaN;
	private pendingBucketRecords = 0;
	private readonly pendingRecordBuckets = new Map<number, number>();
	private safeCountLimit = Number.MAX_SAFE_INTEGER;

	readonly counter: Counter = {
		inc: (amount = 1) => {
			this.flush();
			this.counterMetric.inc(amount);
			this.counterCount = this.counterMetric.getCount();
			this.updateSafeCountLimit();
		},
		dec: (amount = 1) => {
			this.flush();
			this.counterMetric.dec(amount);
			this.counterCount = this.counterMetric.getCount();
			this.updateSafeCountLimit();
		},
		getCount: () =>
			checkedCounterValue(this.counterCount + this.pendingRecords),
	};

	readonly meter: Meter = {
		markEvent: (events = 1) => {
			this.flush();
			this.meterMetric.markEvent(events);
			this.meterCount = this.meterMetric.getCount();
			this.updateSafeCountLimit();
		},
		getCount: () => checkedCounterValue(this.meterCount + this.pendingRecords),
		getRate: () => {
			this.flush();
			return this.meterMetric.getRate();
		},
	};

	record(): void {
		if (
			this.safeCountLimit < METER_FLUSH_THRESHOLD &&
			this.pendingRecords >= this.safeCountLimit
		) {
			throw new RangeError("Metric count exceeded the safe integer range");
		}
		this.pendingRecords += 1;
		const bucket = currentMeterBucket();
		if (bucket !== this.pendingBucket) {
			this.stashPendingBucket();
			this.pendingBucket = bucket;
		}
		this.pendingBucketRecords += 1;
		if (this.pendingRecords === METER_FLUSH_THRESHOLD) this.flush();
	}

	private stashPendingBucket(): void {
		const records = this.pendingBucketRecords;
		if (records === 0) return;
		const bucket = this.pendingBucket;
		this.pendingRecordBuckets.set(
			bucket,
			(this.pendingRecordBuckets.get(bucket) ?? 0) + records,
		);
		this.pendingBucketRecords = 0;
	}

	private flush(): void {
		const pending = this.pendingRecords;
		if (pending === 0) return;
		this.stashPendingBucket();
		this.counterMetric.inc(pending);
		for (const [bucket, events] of this.pendingRecordBuckets) {
			this.meterMetric.markEventsAtBucket(bucket, events);
		}
		this.counterCount += pending;
		this.meterCount += pending;
		this.pendingRecords = 0;
		this.pendingRecordBuckets.clear();
		this.safeCountLimit -= pending;
	}

	private updateSafeCountLimit(): void {
		this.safeCountLimit =
			Number.MAX_SAFE_INTEGER - Math.max(this.counterCount, this.meterCount);
	}
}

class LocalHistogram implements Histogram {
	private count = 0;
	private readonly samples: number[] = [];

	update(value: number): void {
		if (!Number.isFinite(value)) {
			throw new RangeError("Histogram values must be finite numbers");
		}
		this.count = checkedCounterValue(this.count + 1);
		if (this.samples.length === MAX_HISTOGRAM_SAMPLES) {
			this.samples.shift();
		}
		this.samples.push(value);
	}

	getCount(): number {
		return this.count;
	}

	getStatistics(): HistogramStatistics {
		return new LocalHistogramStatistics(this.samples);
	}
}

class LocalHistogramStatistics implements HistogramStatistics {
	private readonly ordered: readonly number[];
	private readonly mean: number;
	private readonly stdDev: number;

	constructor(private readonly values: readonly number[]) {
		this.ordered = [...values].sort((left, right) => left - right);
		if (values.length === 0) {
			this.mean = Number.NaN;
			this.stdDev = Number.NaN;
			return;
		}
		this.mean =
			values.reduce((total, value) => total + value, 0) / values.length;
		const squaredDifferences = values.reduce(
			(total, value) => total + (value - this.mean) ** 2,
			0,
		);
		this.stdDev = Math.sqrt(squaredDifferences / values.length);
	}

	getMax(): number {
		return this.ordered.at(-1) ?? Number.NaN;
	}

	getMean(): number {
		return this.mean;
	}

	getMin(): number {
		return this.ordered[0] ?? Number.NaN;
	}

	getQuantile(value: number): number {
		if (!Number.isFinite(value) || value < 0 || value > 1) {
			throw new RangeError("Histogram quantiles must be between 0 and 1");
		}
		return quantile(this.ordered, value) ?? Number.NaN;
	}

	getStdDev(): number {
		return this.stdDev;
	}

	getValues(): readonly number[] {
		return [...this.values];
	}

	size(): number {
		return this.values.length;
	}
}

function histogramStatisticsSnapshot(
	count: number,
	statistics: HistogramStatistics,
): HistogramStatisticsSnapshot {
	const min = statistics.getMin();
	const max = statistics.getMax();
	const mean = statistics.getMean();
	const stdDev = statistics.getStdDev();
	const size = statistics.size();
	return {
		count,
		sampleSize: size,
		min: size === 0 ? undefined : min,
		max: size === 0 ? undefined : max,
		mean: size === 0 ? undefined : mean,
		stdDev: size === 0 ? undefined : stdDev,
		median: size === 0 ? undefined : statistics.getQuantile(0.5),
		p95: size === 0 ? undefined : statistics.getQuantile(0.95),
		p99: size === 0 ? undefined : statistics.getQuantile(0.99),
	};
}

function quantile(
	ordered: readonly number[],
	percentile: number,
): number | undefined {
	if (ordered.length === 0) return undefined;
	const index = Math.ceil(percentile * ordered.length) - 1;
	return ordered[Math.min(ordered.length - 1, Math.max(0, index))];
}

function checkedCounterDelta(amount: number): number {
	if (!Number.isSafeInteger(amount) || amount < 0) {
		throw new RangeError("Metric counts must be non-negative safe integers");
	}
	return amount;
}

function checkedCounterValue(value: number): number {
	if (!Number.isSafeInteger(value)) {
		throw new RangeError("Metric count exceeded the safe integer range");
	}
	return value;
}

function validateMetricName(value: string, label: string): void {
	if (typeof value !== "string" || value.trim().length === 0) {
		throw new TypeError(`${label} must be non-empty`);
	}
}
