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
	let leftBuffer: IntervalJoinBuffer<IN1> | undefined;
	let rightBuffer: IntervalJoinBuffer<IN2> | undefined;
	const indexKey = (context: KeyedCoProcessContext<K>) =>
		lowerBound === upperBound
			? undefined
			: keyedValueToken(context.getCurrentKey());
	const openRecord = (context: KeyedCoProcessContext<K>) => {
		const timestamp = requireTimestamp(context.timestamp());
		if (isLate(timestamp, context.currentWatermark())) return undefined;
		if (!leftBuffer || !rightBuffer) {
			throw new Error("Interval join state is not open");
		}
		return { timestamp, leftBuffer, rightBuffer, token: indexKey(context) };
	};

	return {
		open: async (state: KeyedStateContext<K>) => {
			// Each attempt builds its own indexes from the restored buffers.
			leftBuffer = new IntervalJoinBuffer(
				state.getMapState(settings.leftBufferDescriptor),
			);
			rightBuffer = new IntervalJoinBuffer(
				state.getMapState(settings.rightBufferDescriptor),
			);
			await joinFunction.open?.();
		},
		processElement1: async (left, context, output) => {
			const record = openRecord(context);
			if (!record) {
				if (settings.leftLateOutputTag)
					context.output(settings.leftLateOutputTag, left);
				return;
			}
			const { timestamp, leftBuffer, rightBuffer, token } = record;
			leftBuffer.append(token, timestamp, left);
			const lower = addTimestamp(timestamp, lowerBound);
			const upper = addTimestamp(timestamp, upperBound);
			for (const rightTimestamp of rightBuffer.timestamps(
				token,
				lower,
				upper,
			)) {
				for (const right of rightBuffer.get(rightTimestamp)) {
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
			const { timestamp, leftBuffer, rightBuffer, token } = record;
			rightBuffer.append(token, timestamp, right);
			const lower = addTimestamp(timestamp, -upperBound);
			const upper = addTimestamp(timestamp, -lowerBound);
			for (const leftTimestamp of leftBuffer.timestamps(token, lower, upper)) {
				for (const left of leftBuffer.get(leftTimestamp)) {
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
			const token = indexKey(context);
			leftBuffer.expire(token, timestamp, upperBound);
			rightBuffer.expire(token, timestamp, -lowerBound);
		},
		close: () => {
			leftBuffer = undefined;
			rightBuffer = undefined;
			return joinFunction.close?.();
		},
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

/** One side of the join. Only range probes need an index of buffered timestamps. */
class IntervalJoinBuffer<T> {
	private readonly indexes = new Map<string, SortedTimestampIndex>();

	constructor(private readonly state: MapState<number, T[]>) {}

	append(token: string | undefined, timestamp: number, value: T): void {
		// Check before appending so the first lookup never needs to scan
		// records that this attempt has already written to spill storage.
		const index = token === undefined ? undefined : this.indexFor(token);
		appendMapListValue(this.state, timestamp, value);
		if (index) {
			index.add(timestamp);
		} else if (token !== undefined) {
			this.indexes.set(token, new SortedTimestampIndex([timestamp]));
		}
	}

	get(timestamp: number): readonly T[] {
		return this.state.get(timestamp) ?? [];
	}

	timestamps(
		token: string | undefined,
		lower: number,
		upper: number,
	): Iterable<number> {
		// Equal effective bounds identify a single MapState bucket.
		if (token === undefined) {
			return [lower];
		}
		return this.indexFor(token)?.inRange(lower, upper) ?? [];
	}

	private indexFor(token: string): SortedTimestampIndex | undefined {
		const index = this.indexes.get(token);
		if (index || this.state.isEmpty()) {
			return index;
		}
		// Only a previously checkpointed key can have state without an index.
		const restored = new SortedTimestampIndex(this.state.keys());
		this.indexes.set(token, restored);
		return restored;
	}

	expire(
		token: string | undefined,
		timer: number,
		relativeUpperBound: number,
	): void {
		const timestamp = timer - Math.max(0, relativeUpperBound);
		const index = token === undefined ? undefined : this.indexes.get(token);
		// Older checkpoints scheduled cleanup one millisecond after the deadline.
		// Records at the current watermark also wait for the next one.
		for (const candidate of [timestamp - 1, timestamp]) {
			if (!Number.isSafeInteger(candidate)) {
				continue;
			}
			const normalized = candidate === 0 ? 0 : candidate;
			this.state.remove(normalized);
			index?.remove(normalized);
		}
		if (token !== undefined && index?.empty) {
			this.indexes.delete(token);
		}
	}
}

class SortedTimestampIndex {
	private timestamps: number[];
	private first = 0;

	constructor(timestamps: Iterable<number>) {
		this.timestamps = [...timestamps].sort((left, right) => left - right);
	}

	get empty(): boolean {
		return this.first === this.timestamps.length;
	}

	add(timestamp: number): void {
		if (
			this.empty ||
			timestamp > this.timestamps[this.timestamps.length - 1]!
		) {
			this.timestamps.push(timestamp);
			return;
		}
		const index = this.lowerBound(timestamp);
		if (this.timestamps[index] !== timestamp) {
			this.timestamps.splice(index, 0, timestamp);
		}
	}

	remove(timestamp: number): void {
		if (this.empty || timestamp < this.timestamps[this.first]!) {
			return;
		}
		// Timers normally expire buckets in timestamp order. Move the start
		// instead of shifting the whole array or storing a second set of keys.
		if (timestamp === this.timestamps[this.first]) {
			this.first++;
			if (!this.empty && this.first * 2 >= this.timestamps.length) {
				this.timestamps = this.timestamps.slice(this.first);
				this.first = 0;
			}
			return;
		}
		const index = this.lowerBound(timestamp);
		if (this.timestamps[index] === timestamp) {
			this.timestamps.splice(index, 1);
		}
	}

	*inRange(lower: number, upper: number): Iterable<number> {
		for (let i = this.lowerBound(lower); i < this.timestamps.length; i++) {
			const timestamp = this.timestamps[i]!;
			if (timestamp > upper) {
				break;
			}
			yield timestamp;
		}
	}

	private lowerBound(timestamp: number): number {
		let low = this.first;
		let high = this.timestamps.length;
		while (low < high) {
			const middle = low + Math.floor((high - low) / 2);
			if (this.timestamps[middle]! < timestamp) low = middle + 1;
			else high = middle;
		}
		return low;
	}
}

function cleanupDeadline(
	timestamp: number,
	relativeUpperBound: number,
): number {
	return addTimestamp(timestamp, Math.max(0, relativeUpperBound));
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
