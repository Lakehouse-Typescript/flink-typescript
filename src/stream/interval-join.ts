import type { DataStream, KeyedConnectedStreams } from "./data-stream.js";
import type {
	KeyedCoProcessContext,
	KeyedCoProcessFunction,
	KeyedCoProcessOnTimerContext,
} from "./co-process-function.js";
import type { StreamCollector } from "./keyed-process-function.js";
import {
	appendMapListValue,
	keyedValueToken,
	MapStateDescriptor,
} from "./managed-state.js";
import type { KeyedStateContext, MapState } from "./managed-state.js";
import type { MaybePromise, OutputTag } from "./types.js";

/** The pair a {@link ProcessJoinFunction} gets, with its timestamps. */
export interface IntervalJoinContext {
	/** Returns the left record's timestamp. */
	leftTimestamp(): number;
	/** Returns the right record's timestamp. */
	rightTimestamp(): number;
	/** Returns the later of the two timestamps, which outputs get by default. */
	timestamp(): number;
	/** Emits `value` to the side output `tag`, with the pair's timestamp. */
	output<T>(tag: OutputTag<T>, value: T): void;
}

/** Emits output for each pair of records that an interval join matches. */
export interface ProcessJoinFunction<IN1, IN2, OUT> {
	/** Called when a join subtask starts, before its first pair. */
	open?(): MaybePromise<void>;
	/**
	 * Called once per matching pair. Outputs collected without a timestamp
	 * get the later of the two record timestamps.
	 */
	processElement(
		left: IN1,
		right: IN2,
		context: IntervalJoinContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/** Called when the join subtask stops. */
	close?(): MaybePromise<void>;
}

/**
 * Two keyed streams to join by time interval, made by
 * `KeyedStream.intervalJoin()`. Set the interval with `between()`.
 */
export class IntervalJoinedStreams<K, IN1, IN2> {
	/** @internal Created by the stream API, not by callers. */
	constructor(private readonly streams: KeyedConnectedStreams<K, IN1, IN2>) {}

	/**
	 * Matches each left record with the right records of the same key whose
	 * timestamps lie from `lowerBoundMs` to `upperBoundMs` after its own, both
	 * bounds included. Bounds can be negative.
	 *
	 * @throws RangeError if a bound is not a safe integer, or the lower bound
	 * exceeds the upper bound.
	 */
	between(
		lowerBoundMs: number,
		upperBoundMs: number,
	): IntervalJoinWindow<K, IN1, IN2> {
		validateBounds(lowerBoundMs, upperBoundMs);
		return new IntervalJoinWindow(this.streams, lowerBoundMs, upperBoundMs);
	}
}

/**
 * The event-time interval of an interval join, set by `between()`. Choose
 * whether each bound is included, then join the pairs with `process()`.
 */
export class IntervalJoinWindow<K, IN1, IN2> {
	private lowerIsExclusive = false;
	private upperIsExclusive = false;
	private leftLateOutputTag: OutputTag<IN1> | undefined;
	private rightLateOutputTag: OutputTag<IN2> | undefined;

	/** @internal Created by the stream API, not by callers. */
	constructor(
		private readonly streams: KeyedConnectedStreams<K, IN1, IN2>,
		private readonly lowerBoundMs: number,
		private readonly upperBoundMs: number,
	) {}

	/**
	 * Excludes the lower bound from the interval, or includes it again when
	 * `exclusive` is false.
	 */
	lowerBoundExclusive(exclusive = true): this {
		this.lowerIsExclusive = exclusive;
		return this;
	}

	/**
	 * Excludes the upper bound from the interval, or includes it again when
	 * `exclusive` is false.
	 */
	upperBoundExclusive(exclusive = true): this {
		this.upperIsExclusive = exclusive;
		return this;
	}

	/** Send late left records to this side output on the joined stream. */
	sideOutputLeftLateData(tag: OutputTag<IN1>): this {
		this.leftLateOutputTag = tag;
		return this;
	}

	/** Send late right records to this side output on the joined stream. */
	sideOutputRightLateData(tag: OutputTag<IN2>): this {
		this.rightLateOutputTag = tag;
		return this;
	}

	/**
	 * Calls `joinFunction` for each matching pair when the second record of
	 * the pair arrives. Records wait in keyed state until the watermark reaches the
	 * last time they can match. Records behind the watermark go to their
	 * configured side outputs, or are dropped when no output is configured.
	 * Both inputs need timestamps; execution fails otherwise. The join runs at
	 * parallelism 1 until `setParallelism()` is called on the returned stream.
	 * Pass a factory to give each subtask its own function; a single one
	 * works only at parallelism 1. The default operator name is
	 * `"Interval Join"`.
	 *
	 * @throws TypeError if a single function has no `processElement()`.
	 */
	process<OUT>(
		joinFunction: ProcessJoinFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		createJoinFunction: () => ProcessJoinFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		joinFunctionOrFactory:
			| ProcessJoinFunction<IN1, IN2, OUT>
			| (() => ProcessJoinFunction<IN1, IN2, OUT>),
		name = "Interval Join",
	): DataStream<OUT> {
		const lowerBound = effectiveBound(
			this.lowerBoundMs,
			this.lowerIsExclusive ? 1 : 0,
		);
		const upperBound = effectiveBound(
			this.upperBoundMs,
			this.upperIsExclusive ? -1 : 0,
		);
		if (lowerBound > upperBound) {
			throw new RangeError(
				`Interval join bounds [${this.lowerBoundMs}, ${this.upperBoundMs}] ` +
					"with their exclusive ends left out match no records",
			);
		}
		const leftBufferDescriptor = new MapStateDescriptor<number, IN1[]>(
			"interval-join-left-buffer",
		);
		const rightBufferDescriptor = new MapStateDescriptor<number, IN2[]>(
			"interval-join-right-buffer",
		);
		const isFactory = typeof joinFunctionOrFactory === "function";
		const settings: IntervalJoinSettings<IN1, IN2> = {
			lowerBound,
			upperBound,
			leftBufferDescriptor,
			rightBufferDescriptor,
			leftLateOutputTag: this.leftLateOutputTag,
			rightLateOutputTag: this.rightLateOutputTag,
		};
		const createOperator = (): KeyedCoProcessFunction<K, IN1, IN2, OUT> =>
			createIntervalJoinOperator(
				isFactory
					? (
							joinFunctionOrFactory as () => ProcessJoinFunction<IN1, IN2, OUT>
						)()
					: (joinFunctionOrFactory as ProcessJoinFunction<IN1, IN2, OUT>),
				settings,
			);

		return isFactory
			? this.streams.process(createOperator, name)
			: this.streams.process(createOperator(), name);
	}
}

interface IntervalJoinSettings<IN1, IN2> {
	readonly lowerBound: number;
	readonly upperBound: number;
	readonly leftBufferDescriptor: MapStateDescriptor<number, IN1[]>;
	readonly rightBufferDescriptor: MapStateDescriptor<number, IN2[]>;
	readonly leftLateOutputTag: OutputTag<IN1> | undefined;
	readonly rightLateOutputTag: OutputTag<IN2> | undefined;
}

function createIntervalJoinOperator<K, IN1, IN2, OUT>(
	joinFunction: ProcessJoinFunction<IN1, IN2, OUT>,
	settings: IntervalJoinSettings<IN1, IN2>,
): KeyedCoProcessFunction<K, IN1, IN2, OUT> {
	if (!joinFunction || typeof joinFunction.processElement !== "function") {
		throw new TypeError("Interval join requires a processElement function");
	}
	const { lowerBound, upperBound } = settings;
	const timestampIndexes = new Map<string, IntervalJoinTimestampIndexes>();
	let leftBuffer: MapState<number, IN1[]> | undefined;
	let rightBuffer: MapState<number, IN2[]> | undefined;
	const openRecord = (context: KeyedCoProcessContext<K>) => {
		const timestamp = requireTimestamp(context.timestamp());
		if (isLate(timestamp, context.currentWatermark())) return undefined;
		if (!leftBuffer || !rightBuffer) {
			throw new Error("Interval join state is not open");
		}
		const indexes = intervalJoinTimestampIndexes(
			timestampIndexes,
			context.getCurrentKey(),
			leftBuffer,
			rightBuffer,
		);
		return { timestamp, leftBuffer, rightBuffer, indexes };
	};

	return {
		open: async (state: KeyedStateContext<K>) => {
			// A shared operator instance is reopened for every restart attempt.
			// Drop cached indexes so they are rebuilt from the restored buffers.
			timestampIndexes.clear();
			leftBuffer = state.getMapState(settings.leftBufferDescriptor);
			rightBuffer = state.getMapState(settings.rightBufferDescriptor);
			await joinFunction.open?.();
		},
		processElement1: async (left, context, output) => {
			const record = openRecord(context);
			if (!record) {
				if (settings.leftLateOutputTag)
					context.output(settings.leftLateOutputTag, left);
				return;
			}
			const { timestamp, leftBuffer, rightBuffer, indexes } = record;
			appendBuffer(leftBuffer, timestamp, left);
			indexes.left.add(timestamp);
			const lower = addTimestamp(timestamp, lowerBound);
			const upper = addTimestamp(timestamp, upperBound);
			for (const rightTimestamp of indexes.right.inRange(lower, upper)) {
				for (const right of rightBuffer.get(rightTimestamp) ?? []) {
					await emitIntervalJoinPair(joinFunction, context, output, {
						left,
						right,
						leftTimestamp: timestamp,
						rightTimestamp,
					});
				}
			}
			context
				.timerService()
				.registerEventTimeTimer(cleanupDeadline(timestamp, upperBound));
		},
		processElement2: async (right, context, output) => {
			const record = openRecord(context);
			if (!record) {
				if (settings.rightLateOutputTag)
					context.output(settings.rightLateOutputTag, right);
				return;
			}
			const { timestamp, leftBuffer, rightBuffer, indexes } = record;
			appendBuffer(rightBuffer, timestamp, right);
			indexes.right.add(timestamp);
			const lower = addTimestamp(timestamp, -upperBound);
			const upper = addTimestamp(timestamp, -lowerBound);
			for (const leftTimestamp of indexes.left.inRange(lower, upper)) {
				for (const left of leftBuffer.get(leftTimestamp) ?? []) {
					await emitIntervalJoinPair(joinFunction, context, output, {
						left,
						right,
						leftTimestamp,
						rightTimestamp: timestamp,
					});
				}
			}
			context
				.timerService()
				.registerEventTimeTimer(cleanupDeadline(timestamp, -lowerBound));
		},
		onTimer: async (
			timestamp: number,
			context: KeyedCoProcessOnTimerContext<K>,
		) => {
			if (!leftBuffer || !rightBuffer) {
				throw new Error("Interval join state is not open");
			}
			const indexes = timestampIndexes.get(
				keyedValueToken(context.getCurrentKey()),
			);
			removeJoinBuckets(leftBuffer, indexes?.left, timestamp, upperBound);
			removeJoinBuckets(rightBuffer, indexes?.right, timestamp, -lowerBound);
		},
		close: () => joinFunction.close?.(),
	};
}

async function emitIntervalJoinPair<K, IN1, IN2, OUT>(
	joinFunction: ProcessJoinFunction<IN1, IN2, OUT>,
	context: KeyedCoProcessContext<K>,
	output: StreamCollector<OUT>,
	pair: {
		readonly left: IN1;
		readonly right: IN2;
		readonly leftTimestamp: number;
		readonly rightTimestamp: number;
	},
): Promise<void> {
	const { leftTimestamp, rightTimestamp } = pair;
	const outputTimestamp = Math.max(leftTimestamp, rightTimestamp);
	const joinContext: IntervalJoinContext = {
		leftTimestamp: () => leftTimestamp,
		rightTimestamp: () => rightTimestamp,
		timestamp: () => outputTimestamp,
		output: (tag, value) => context.output(tag, value, outputTimestamp),
	};
	const pairOutput: StreamCollector<OUT> = {
		collect(value, timestamp = outputTimestamp) {
			output.collect(value, timestamp);
		},
	};
	await joinFunction.processElement(
		pair.left,
		pair.right,
		joinContext,
		pairOutput,
	);
}

interface IntervalJoinTimestampIndexes {
	readonly left: SortedTimestampIndex;
	readonly right: SortedTimestampIndex;
}

class SortedTimestampIndex {
	private timestamps: number[];
	private readonly active: Set<number>;
	private inactiveCount = 0;

	constructor(timestamps: Iterable<number>) {
		this.timestamps = [...new Set(timestamps)].sort(
			(left, right) => left - right,
		);
		this.active = new Set(this.timestamps);
	}

	add(timestamp: number): void {
		if (this.active.has(timestamp)) return;
		const index = this.lowerBound(timestamp);
		if (this.timestamps[index] === timestamp) {
			this.inactiveCount -= 1;
		} else {
			this.timestamps.splice(index, 0, timestamp);
		}
		this.active.add(timestamp);
	}

	remove(timestamp: number): void {
		if (!this.active.delete(timestamp)) return;
		this.inactiveCount += 1;
		if (
			this.inactiveCount >= 128 &&
			this.inactiveCount * 2 >= this.timestamps.length
		) {
			this.timestamps = this.timestamps.filter((value) =>
				this.active.has(value),
			);
			this.inactiveCount = 0;
		}
	}

	inRange(lower: number, upper: number): readonly number[] {
		const matches: number[] = [];
		for (
			let index = this.lowerBound(lower);
			index < this.timestamps.length;
			index += 1
		) {
			const timestamp = this.timestamps[index]!;
			if (timestamp > upper) break;
			if (this.active.has(timestamp)) matches.push(timestamp);
		}
		return matches;
	}

	private lowerBound(timestamp: number): number {
		let low = 0;
		let high = this.timestamps.length;
		while (low < high) {
			const middle = low + Math.floor((high - low) / 2);
			if (this.timestamps[middle]! < timestamp) low = middle + 1;
			else high = middle;
		}
		return low;
	}
}

function intervalJoinTimestampIndexes<K>(
	cache: Map<string, IntervalJoinTimestampIndexes>,
	key: K,
	leftBuffer: MapState<number, unknown[]>,
	rightBuffer: MapState<number, unknown[]>,
): IntervalJoinTimestampIndexes {
	const token = keyedValueToken(key);
	const cached = cache.get(token);
	if (cached) {
		cache.delete(token);
		cache.set(token, cached);
		return cached;
	}
	const indexes = {
		left: new SortedTimestampIndex(leftBuffer.keys()),
		right: new SortedTimestampIndex(rightBuffer.keys()),
	};
	cache.set(token, indexes);
	while (cache.size > 8) {
		const oldestToken = cache.keys().next().value;
		if (oldestToken === undefined) break;
		cache.delete(oldestToken);
	}
	return indexes;
}

function appendBuffer<T>(
	buffer: MapState<number, T[]>,
	timestamp: number,
	value: T,
): void {
	appendMapListValue(buffer, timestamp, value);
}

function cleanupDeadline(
	timestamp: number,
	relativeUpperBound: number,
): number {
	return addTimestamp(timestamp, Math.max(0, relativeUpperBound));
}

function removeJoinBuckets<T>(
	buffer: MapState<number, T[]>,
	index: SortedTimestampIndex | undefined,
	timer: number,
	relativeUpperBound: number,
): void {
	const timestamp = timer - Math.max(0, relativeUpperBound);
	// Older checkpoints scheduled cleanup one millisecond after the deadline.
	// Records at the current watermark also wait for the next one.
	for (const candidate of [timestamp, timestamp - 1]) {
		if (!Number.isSafeInteger(candidate)) continue;
		const normalized = candidate === 0 ? 0 : candidate;
		buffer.remove(normalized);
		index?.remove(normalized);
	}
}

function effectiveBound(bound: number, adjustment: -1 | 0 | 1): number {
	const effective = bound + adjustment;
	if (!Number.isSafeInteger(effective)) {
		throw new RangeError(
			"Exclusive interval join bounds exceed safe integer range",
		);
	}
	return effective;
}

function addTimestamp(timestamp: number, offset: number): number {
	const result = timestamp + offset;
	if (!Number.isSafeInteger(result)) {
		throw new RangeError("Interval join timestamp exceeds safe integer range");
	}
	return result;
}

function isLate(timestamp: number, currentWatermark: number): boolean {
	return timestamp < currentWatermark;
}

function requireTimestamp(timestamp: number | undefined): number {
	if (timestamp === undefined) {
		throw new Error(
			"Interval joins require event-time timestamps on both inputs",
		);
	}
	if (!Number.isSafeInteger(timestamp)) {
		throw new RangeError(
			"Interval joins require safe integer millisecond timestamps",
		);
	}
	// Buffers are map state, whose keys tell -0 from 0, while the timestamp
	// index treats them as one timestamp. Store both under 0, or records
	// buffered under the one the index does not hold are never matched.
	return timestamp === 0 ? 0 : timestamp;
}

function validateBounds(lowerBoundMs: number, upperBoundMs: number): void {
	if (
		!Number.isSafeInteger(lowerBoundMs) ||
		!Number.isSafeInteger(upperBoundMs)
	) {
		throw new RangeError(
			"Interval join bounds must be safe integer milliseconds",
		);
	}
	if (lowerBoundMs > upperBoundMs) {
		throw new RangeError(
			"Interval join lower bound must not exceed the upper bound",
		);
	}
}
