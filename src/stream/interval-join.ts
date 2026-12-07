import type { DataStream, KeyedConnectedStreams } from "./data-stream.js";
import type {
	KeyedCoProcessContext,
	KeyedCoProcessFunction,
	KeyedCoProcessOnTimerContext,
} from "./co-process-function.js";
import type { StreamCollector } from "./keyed-process-function.js";
import { MapStateDescriptor } from "./managed-state.js";
import type { KeyedStateContext, MapState } from "./managed-state.js";
import type { MaybePromise, OutputTag } from "./types.js";

export interface IntervalJoinContext {
	leftTimestamp(): number;
	rightTimestamp(): number;
	timestamp(): number;
	output<T>(tag: OutputTag<T>, value: T): void;
}

export interface ProcessJoinFunction<IN1, IN2, OUT> {
	open?(): MaybePromise<void>;
	processElement(
		left: IN1,
		right: IN2,
		context: IntervalJoinContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	close?(): MaybePromise<void>;
}

export class IntervalJoinedStreams<K, IN1, IN2> {
	constructor(private readonly streams: KeyedConnectedStreams<K, IN1, IN2>) {}

	between(
		lowerBoundMs: number,
		upperBoundMs: number,
	): IntervalJoinWindow<K, IN1, IN2> {
		validateBounds(lowerBoundMs, upperBoundMs);
		return new IntervalJoinWindow(this.streams, lowerBoundMs, upperBoundMs);
	}
}

export class IntervalJoinWindow<K, IN1, IN2> {
	private lowerIsExclusive = false;
	private upperIsExclusive = false;

	constructor(
		private readonly streams: KeyedConnectedStreams<K, IN1, IN2>,
		private readonly lowerBoundMs: number,
		private readonly upperBoundMs: number,
	) {}

	lowerBoundExclusive(exclusive = true): this {
		this.lowerIsExclusive = exclusive;
		return this;
	}

	upperBoundExclusive(exclusive = true): this {
		this.upperIsExclusive = exclusive;
		return this;
	}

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
		const leftBufferDescriptor = new MapStateDescriptor<number, IN1[]>(
			"interval-join-left-buffer",
		);
		const rightBufferDescriptor = new MapStateDescriptor<number, IN2[]>(
			"interval-join-right-buffer",
		);
		const isFactory = typeof joinFunctionOrFactory === "function";

		const createOperator = (): KeyedCoProcessFunction<K, IN1, IN2, OUT> => {
			const joinFunction = isFactory
				? (joinFunctionOrFactory as () => ProcessJoinFunction<IN1, IN2, OUT>)()
				: (joinFunctionOrFactory as ProcessJoinFunction<IN1, IN2, OUT>);
			if (!joinFunction || typeof joinFunction.processElement !== "function") {
				throw new TypeError("Interval join requires a processElement function");
			}

			let leftBuffer: MapState<number, IN1[]> | undefined;
			let rightBuffer: MapState<number, IN2[]> | undefined;
			const requireBuffers = () => {
				if (!leftBuffer || !rightBuffer) {
					throw new Error("Interval join state is not open");
				}
				return { leftBuffer, rightBuffer };
			};

			const emitPair = async (
				left: IN1,
				right: IN2,
				leftTimestamp: number,
				rightTimestamp: number,
				context: KeyedCoProcessContext<K>,
				output: StreamCollector<OUT>,
			) => {
				const outputTimestamp = Math.max(leftTimestamp, rightTimestamp);
				const joinContext: IntervalJoinContext = {
					leftTimestamp: () => leftTimestamp,
					rightTimestamp: () => rightTimestamp,
					timestamp: () => outputTimestamp,
					output: (tag, value) => context.output(tag, value, outputTimestamp),
				};
				const pairOutput: StreamCollector<OUT> = {
					collect(value) {
						output.collect(value, outputTimestamp);
					},
				};
				await joinFunction.processElement(left, right, joinContext, pairOutput);
			};

			return {
				open: async (state: KeyedStateContext<K>) => {
					leftBuffer = state.getMapState(leftBufferDescriptor);
					rightBuffer = state.getMapState(rightBufferDescriptor);
					await joinFunction.open?.();
				},
				processElement1: async (left, context, output) => {
					const timestamp = requireTimestamp(context.timestamp());
					if (isLate(timestamp, context.currentWatermark())) return;
					const { leftBuffer, rightBuffer } = requireBuffers();
					appendBuffer(leftBuffer, timestamp, left);
					const lower = addTimestamp(timestamp, lowerBound);
					const upper = addTimestamp(timestamp, upperBound);
					for (const [rightTimestamp, rightValues] of rightBuffer.entries()) {
						if (rightTimestamp < lower || rightTimestamp > upper) continue;
						for (const right of rightValues) {
							await emitPair(
								left,
								right,
								timestamp,
								rightTimestamp,
								context,
								output,
							);
						}
					}
					context
						.timerService()
						.registerEventTimeTimer(cleanupDeadline(timestamp, upperBound));
				},
				processElement2: async (right, context, output) => {
					const timestamp = requireTimestamp(context.timestamp());
					if (isLate(timestamp, context.currentWatermark())) return;
					const { leftBuffer, rightBuffer } = requireBuffers();
					appendBuffer(rightBuffer, timestamp, right);
					const lower = addTimestamp(timestamp, -upperBound);
					const upper = addTimestamp(timestamp, -lowerBound);
					for (const [leftTimestamp, leftValues] of leftBuffer.entries()) {
						if (leftTimestamp < lower || leftTimestamp > upper) continue;
						for (const left of leftValues) {
							await emitPair(
								left,
								right,
								leftTimestamp,
								timestamp,
								context,
								output,
							);
						}
					}
					context
						.timerService()
						.registerEventTimeTimer(cleanupDeadline(timestamp, -lowerBound));
				},
				onTimer: async (
					timestamp: number,
					_context: KeyedCoProcessOnTimerContext<K>,
				) => {
					const { leftBuffer, rightBuffer } = requireBuffers();
					leftBuffer.remove(
						upperBound > 0 ? addTimestamp(timestamp, -upperBound) : timestamp,
					);
					rightBuffer.remove(
						lowerBound < 0 ? addTimestamp(timestamp, lowerBound) : timestamp,
					);
				},
				close: () => joinFunction.close?.(),
			};
		};

		return isFactory
			? this.streams.process(createOperator, name)
			: this.streams.process(createOperator(), name);
	}
}

function appendBuffer<T>(
	buffer: MapState<number, T[]>,
	timestamp: number,
	value: T,
): void {
	buffer.put(timestamp, [...(buffer.get(timestamp) ?? []), value]);
}

function cleanupDeadline(
	timestamp: number,
	relativeUpperBound: number,
): number {
	return relativeUpperBound > 0
		? addTimestamp(timestamp, relativeUpperBound)
		: timestamp;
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
	return timestamp;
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
