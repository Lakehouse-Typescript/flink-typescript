import type { DataStream, KeyedConnectedStreams } from "./data-stream.js";
import type {
	KeyedCoProcessContext,
	KeyedCoProcessFunction,
	KeyedCoProcessOnTimerContext,
} from "./co-process-function.js";
import type { StreamCollector } from "./keyed-process-function.js";
import { appendMapListValue, MapStateDescriptor } from "./managed-state.js";
import type { KeyedStateContext, MapState } from "./managed-state.js";
import { fixedWindowsFor, sessionsConnect } from "./window-runtime.js";
import type { MaybePromise } from "./types.js";

export interface JoinWindowAssigner {
	readonly kind: "tumbling" | "sliding" | "session";
	readonly timeDomain?: "event-time" | "processing-time";
	readonly sizeMs: number;
	readonly slideMs: number;
	readonly offsetMs: number;
	readonly descriptor: string;
}

interface NormalizedJoinWindowAssigner extends JoinWindowAssigner {
	readonly timeDomain: "event-time" | "processing-time";
}

export class TumblingEventTimeWindows implements JoinWindowAssigner {
	readonly kind = "tumbling" as const;
	readonly timeDomain = "event-time" as const;
	readonly slideMs: number;
	readonly descriptor: string;

	private constructor(
		readonly sizeMs: number,
		readonly offsetMs: number,
	) {
		this.slideMs = sizeMs;
		this.descriptor = `tumbling:${sizeMs}:${offsetMs}`;
	}

	static of(sizeMs: number, offsetMs = 0): TumblingEventTimeWindows {
		validateWindow(sizeMs, offsetMs);
		return new TumblingEventTimeWindows(sizeMs, offsetMs);
	}
}

export class TumblingProcessingTimeWindows implements JoinWindowAssigner {
	readonly kind = "tumbling" as const;
	readonly timeDomain = "processing-time" as const;
	readonly slideMs: number;
	readonly descriptor: string;

	private constructor(
		readonly sizeMs: number,
		readonly offsetMs: number,
	) {
		this.slideMs = sizeMs;
		this.descriptor = `processing-tumbling:${sizeMs}:${offsetMs}`;
	}

	static of(sizeMs: number, offsetMs = 0): TumblingProcessingTimeWindows {
		validateWindow(sizeMs, offsetMs);
		return new TumblingProcessingTimeWindows(sizeMs, offsetMs);
	}
}

export class SlidingEventTimeWindows implements JoinWindowAssigner {
	readonly kind = "sliding" as const;
	readonly timeDomain = "event-time" as const;
	readonly descriptor: string;

	private constructor(
		readonly sizeMs: number,
		readonly slideMs: number,
		readonly offsetMs: number,
	) {
		this.descriptor = `sliding:${sizeMs}:${slideMs}:${offsetMs}`;
	}

	static of(
		sizeMs: number,
		slideMs: number,
		offsetMs = 0,
	): SlidingEventTimeWindows {
		validateWindow(sizeMs, offsetMs);
		if (!Number.isSafeInteger(slideMs) || slideMs < 1) {
			throw new RangeError("Window slide must be a positive safe integer");
		}
		return new SlidingEventTimeWindows(sizeMs, slideMs, offsetMs);
	}
}

export class SlidingProcessingTimeWindows implements JoinWindowAssigner {
	readonly kind = "sliding" as const;
	readonly timeDomain = "processing-time" as const;
	readonly descriptor: string;

	private constructor(
		readonly sizeMs: number,
		readonly slideMs: number,
		readonly offsetMs: number,
	) {
		this.descriptor = `processing-sliding:${sizeMs}:${slideMs}:${offsetMs}`;
	}

	static of(
		sizeMs: number,
		slideMs: number,
		offsetMs = 0,
	): SlidingProcessingTimeWindows {
		validateWindow(sizeMs, offsetMs);
		if (!Number.isSafeInteger(slideMs) || slideMs < 1) {
			throw new RangeError("Window slide must be a positive safe integer");
		}
		return new SlidingProcessingTimeWindows(sizeMs, slideMs, offsetMs);
	}
}

export class EventTimeSessionWindows implements JoinWindowAssigner {
	readonly kind = "session" as const;
	readonly timeDomain = "event-time" as const;
	readonly slideMs: number;
	readonly offsetMs = 0;
	readonly descriptor: string;

	private constructor(readonly sizeMs: number) {
		this.slideMs = sizeMs;
		this.descriptor = `event-session:${sizeMs}`;
	}

	static withGap(gapMs: number): EventTimeSessionWindows {
		validateWindow(gapMs, 0);
		return new EventTimeSessionWindows(gapMs);
	}
}

export class ProcessingTimeSessionWindows implements JoinWindowAssigner {
	readonly kind = "session" as const;
	readonly timeDomain = "processing-time" as const;
	readonly slideMs: number;
	readonly offsetMs = 0;
	readonly descriptor: string;

	private constructor(readonly sizeMs: number) {
		this.slideMs = sizeMs;
		this.descriptor = `processing-session:${sizeMs}`;
	}

	static withGap(gapMs: number): ProcessingTimeSessionWindows {
		validateWindow(gapMs, 0);
		return new ProcessingTimeSessionWindows(gapMs);
	}
}

export interface JoinFunction<IN1, IN2, OUT> extends WindowPairLifecycle {
	join(left: IN1, right: IN2): MaybePromise<OUT>;
}

export interface FlatJoinFunction<IN1, IN2, OUT> extends WindowPairLifecycle {
	join(left: IN1, right: IN2, output: StreamCollector<OUT>): MaybePromise<void>;
}

export interface CoGroupFunction<IN1, IN2, OUT> extends WindowPairLifecycle {
	coGroup(
		leftValues: Iterable<IN1>,
		rightValues: Iterable<IN2>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
}

interface WindowPairLifecycle {
	open?(): MaybePromise<void>;
	close?(): MaybePromise<void>;
}

interface WindowInfo {
	readonly start: number;
	readonly end: number;
	readonly maxTimestamp: number;
}

export class JoinedStreams<IN1, IN2> {
	constructor(
		private readonly first: DataStream<IN1>,
		private readonly second: DataStream<IN2>,
	) {}

	where<K>(
		selector: (value: IN1) => MaybePromise<K>,
	): JoinedWhere<K, IN1, IN2> {
		return new JoinedWhere(this.first, this.second, selector);
	}
}

class JoinedWhere<K, IN1, IN2> {
	constructor(
		private readonly first: DataStream<IN1>,
		private readonly second: DataStream<IN2>,
		private readonly firstSelector: (value: IN1) => MaybePromise<K>,
	) {}

	equalTo(
		selector: (value: IN2) => MaybePromise<K>,
	): JoinedEqualTo<K, IN1, IN2> {
		const keyed = this.first
			.connect(this.second)
			.keyBy(this.firstSelector, selector);
		return new JoinedEqualTo(keyed);
	}
}

class JoinedEqualTo<K, IN1, IN2> {
	constructor(private readonly streams: KeyedConnectedStreams<K, IN1, IN2>) {}

	window(assigner: JoinWindowAssigner): WindowedJoin<K, IN1, IN2> {
		return new WindowedJoin(this.streams, assigner);
	}
}

class WindowedJoin<K, IN1, IN2> {
	private readonly assigner: NormalizedJoinWindowAssigner;

	constructor(
		private readonly streams: KeyedConnectedStreams<K, IN1, IN2>,
		assigner: JoinWindowAssigner,
	) {
		this.assigner = validateJoinWindowAssigner(assigner);
	}

	apply<OUT>(
		joinFunction: JoinFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	apply<OUT>(
		flatJoinFunction: FlatJoinFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	apply<OUT>(
		createJoinFunction: () => JoinFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	apply<OUT>(
		createFlatJoinFunction: () => FlatJoinFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	apply<OUT>(
		joinFunctionOrFactory:
			| JoinFunction<IN1, IN2, OUT>
			| FlatJoinFunction<IN1, IN2, OUT>
			| (() => JoinFunction<IN1, IN2, OUT> | FlatJoinFunction<IN1, IN2, OUT>),
		name = "Window Join",
	): DataStream<OUT> {
		return applyWindowedPair(
			this.streams,
			this.assigner,
			joinFunctionOrFactory,
			name,
			async (joinFunction, leftValues, rightValues, window, output) => {
				if (leftValues.length === 0 || rightValues.length === 0) return;
				if (joinFunction.join.length >= 3) {
					const flatJoinFunction = joinFunction as FlatJoinFunction<
						IN1,
						IN2,
						OUT
					>;
					const timestampedOutput = windowTimestampedCollector(
						output,
						window.maxTimestamp,
					);
					for (const left of leftValues) {
						for (const right of rightValues) {
							await flatJoinFunction.join(left, right, timestampedOutput);
						}
					}
					return;
				}
				const singleJoinFunction = joinFunction as JoinFunction<IN1, IN2, OUT>;
				for (const left of leftValues) {
					for (const right of rightValues) {
						output.collect(
							await singleJoinFunction.join(left, right),
							window.maxTimestamp,
						);
					}
				}
			},
		);
	}

	flatApply<OUT>(
		joinFunction: FlatJoinFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	flatApply<OUT>(
		createJoinFunction: () => FlatJoinFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	flatApply<OUT>(
		joinFunctionOrFactory:
			| FlatJoinFunction<IN1, IN2, OUT>
			| (() => FlatJoinFunction<IN1, IN2, OUT>),
		name = "Window Flat Join",
	): DataStream<OUT> {
		return applyWindowedPair(
			this.streams,
			this.assigner,
			joinFunctionOrFactory,
			name,
			async (joinFunction, leftValues, rightValues, window, output) => {
				if (leftValues.length === 0 || rightValues.length === 0) return;
				const timestampedOutput = windowTimestampedCollector(
					output,
					window.maxTimestamp,
				);
				for (const left of leftValues) {
					for (const right of rightValues) {
						await joinFunction.join(left, right, timestampedOutput);
					}
				}
			},
		);
	}
}

export class CoGroupedStreams<IN1, IN2> {
	constructor(
		private readonly first: DataStream<IN1>,
		private readonly second: DataStream<IN2>,
	) {}

	where<K>(
		selector: (value: IN1) => MaybePromise<K>,
	): CoGroupWhere<K, IN1, IN2> {
		return new CoGroupWhere(this.first, this.second, selector);
	}
}

class CoGroupWhere<K, IN1, IN2> {
	constructor(
		private readonly first: DataStream<IN1>,
		private readonly second: DataStream<IN2>,
		private readonly firstSelector: (value: IN1) => MaybePromise<K>,
	) {}

	equalTo(
		selector: (value: IN2) => MaybePromise<K>,
	): CoGroupEqualTo<K, IN1, IN2> {
		const keyed = this.first
			.connect(this.second)
			.keyBy(this.firstSelector, selector);
		return new CoGroupEqualTo(keyed);
	}
}

class CoGroupEqualTo<K, IN1, IN2> {
	constructor(private readonly streams: KeyedConnectedStreams<K, IN1, IN2>) {}

	window(assigner: JoinWindowAssigner): WindowedCoGroup<K, IN1, IN2> {
		return new WindowedCoGroup(this.streams, assigner);
	}
}

class WindowedCoGroup<K, IN1, IN2> {
	private readonly assigner: NormalizedJoinWindowAssigner;

	constructor(
		private readonly streams: KeyedConnectedStreams<K, IN1, IN2>,
		assigner: JoinWindowAssigner,
	) {
		this.assigner = validateJoinWindowAssigner(assigner);
	}

	apply<OUT>(
		coGroupFunction: CoGroupFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	apply<OUT>(
		createCoGroupFunction: () => CoGroupFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	apply<OUT>(
		coGroupFunctionOrFactory:
			| CoGroupFunction<IN1, IN2, OUT>
			| (() => CoGroupFunction<IN1, IN2, OUT>),
		name = "Window CoGroup",
	): DataStream<OUT> {
		return applyWindowedPair(
			this.streams,
			this.assigner,
			coGroupFunctionOrFactory,
			name,
			async (coGroupFunction, leftValues, rightValues, window, output) => {
				await coGroupFunction.coGroup(
					leftValues,
					rightValues,
					windowTimestampedCollector(output, window.maxTimestamp),
				);
			},
		);
	}
}

function applyWindowedPair<K, IN1, IN2, OUT, F extends WindowPairLifecycle>(
	streams: KeyedConnectedStreams<K, IN1, IN2>,
	assigner: NormalizedJoinWindowAssigner,
	functionOrFactory: F | (() => F),
	name: string,
	applyWindow: (
		fn: F,
		leftValues: readonly IN1[],
		rightValues: readonly IN2[],
		window: WindowInfo,
		output: StreamCollector<OUT>,
	) => MaybePromise<void>,
): DataStream<OUT> {
	const leftBufferDescriptor = new MapStateDescriptor<number, IN1[]>(
		"window-pair-left-buffer",
	);
	const rightBufferDescriptor = new MapStateDescriptor<number, IN2[]>(
		"window-pair-right-buffer",
	);
	const sessionEndDescriptor = new MapStateDescriptor<number, number>(
		"window-pair-session-ends",
	);
	const isFactory = typeof functionOrFactory === "function";

	const createOperator = (): KeyedCoProcessFunction<K, IN1, IN2, OUT> => {
		const fn = isFactory
			? (functionOrFactory as () => F)()
			: (functionOrFactory as F);
		if (!fn)
			throw new TypeError("Window function factory returned no function");
		let buffers: WindowPairBuffers<IN1, IN2> | undefined;
		const requireBuffers = (): WindowPairBuffers<IN1, IN2> => {
			if (!buffers) throw new Error("Window join state is not open");
			return buffers;
		};
		const addRecord = (
			record: WindowPairRecord<IN1, IN2>,
			context: KeyedCoProcessContext<K>,
		) => {
			const timestamp =
				assigner.timeDomain === "event-time"
					? requireTimestamp(context.timestamp())
					: requireProcessingTimestamp(
							context.timerService().currentProcessingTime(),
						);
			if (assigner.kind === "session") {
				addSessionRecord(
					assigner,
					requireBuffers(),
					record,
					timestamp,
					context,
				);
			} else {
				addFixedWindowRecord(
					assigner as FixedJoinWindowAssigner,
					requireBuffers(),
					record,
					timestamp,
					context,
				);
			}
		};

		return {
			open: async (state: KeyedStateContext<K>) => {
				buffers = {
					leftBuffer: state.getMapState(leftBufferDescriptor),
					rightBuffer: state.getMapState(rightBufferDescriptor),
					sessionEnds: state.getMapState(sessionEndDescriptor),
				};
				await fn.open?.();
			},
			processElement1(value, context) {
				addRecord({ side: "left", value }, context);
			},
			processElement2(value, context) {
				addRecord({ side: "right", value }, context);
			},
			onTimer: async (
				timestamp: number,
				timerContext: KeyedCoProcessOnTimerContext<K>,
				output,
			) => {
				if (timerContext.timeDomain !== assigner.timeDomain) return;
				const window = takeFiredWindow(assigner, requireBuffers(), timestamp);
				if (!window) return;
				await applyWindow(
					fn,
					window.leftValues,
					window.rightValues,
					window.info,
					windowTimestampedCollector(output, timestamp),
				);
			},
			close: () => fn.close?.(),
		};
	};

	return isFactory
		? streams.process(createOperator, name)
		: streams.process(createOperator(), name);
}

interface WindowPairBuffers<IN1, IN2> {
	readonly leftBuffer: MapState<number, IN1[]>;
	readonly rightBuffer: MapState<number, IN2[]>;
	/** Session window ends by session start. */
	readonly sessionEnds: MapState<number, number>;
}

type WindowPairRecord<IN1, IN2> =
	| { readonly side: "left"; readonly value: IN1 }
	| { readonly side: "right"; readonly value: IN2 };

type FixedJoinWindowAssigner = NormalizedJoinWindowAssigner & {
	readonly kind: "tumbling" | "sliding";
};

type WindowTimerService = ReturnType<
	KeyedCoProcessContext<unknown>["timerService"]
>;

function appendWindowPairRecord<IN1, IN2>(
	buffers: WindowPairBuffers<IN1, IN2>,
	start: number,
	record: WindowPairRecord<IN1, IN2>,
): void {
	if (record.side === "left") {
		appendWindowBuffer(buffers.leftBuffer, start, record.value);
	} else {
		appendWindowBuffer(buffers.rightBuffer, start, record.value);
	}
}

function registerWindowTimer(
	assigner: NormalizedJoinWindowAssigner,
	timestamp: number,
	timerService: WindowTimerService,
): void {
	if (assigner.timeDomain === "event-time") {
		timerService.registerEventTimeTimer(timestamp);
	} else {
		timerService.registerProcessingTimeTimer(timestamp);
	}
}

function deleteWindowTimer(
	assigner: NormalizedJoinWindowAssigner,
	timestamp: number,
	timerService: WindowTimerService,
): void {
	if (assigner.timeDomain === "event-time") {
		timerService.deleteEventTimeTimer(timestamp);
	} else {
		timerService.deleteProcessingTimeTimer(timestamp);
	}
}

function addFixedWindowRecord<K, IN1, IN2>(
	assigner: FixedJoinWindowAssigner,
	buffers: WindowPairBuffers<IN1, IN2>,
	record: WindowPairRecord<IN1, IN2>,
	timestamp: number,
	context: KeyedCoProcessContext<K>,
): void {
	for (const window of windowsForTimestamp(timestamp, assigner)) {
		if (
			assigner.timeDomain === "event-time" &&
			window.maxTimestamp <= context.currentWatermark()
		)
			continue;
		appendWindowPairRecord(buffers, window.start, record);
		registerWindowTimer(assigner, window.maxTimestamp, context.timerService());
	}
}

/**
 * Find the buffered sessions that a new session `[start, end)` connects,
 * directly or through other merged sessions, and the merged bounds.
 */
function connectedSessions(
	sessionEnds: MapState<number, number>,
	initialStart: bigint,
	initialEnd: bigint,
): {
	readonly merged: ReadonlyMap<number, number>;
	readonly start: bigint;
	readonly end: bigint;
} {
	let start = initialStart;
	let end = initialEnd;
	const merged = new Map<number, number>();
	let changed = true;
	while (changed) {
		changed = false;
		for (const [existingStart, existingEnd] of sessionEnds.entriesWhere(
			(existingStart) => BigInt(existingStart) <= end,
		)) {
			if (merged.has(existingStart)) continue;
			if (
				!sessionsConnect(Number(start), Number(end), existingStart, existingEnd)
			) {
				continue;
			}
			merged.set(existingStart, existingEnd);
			const existingStartValue = BigInt(existingStart);
			const existingEndValue = BigInt(existingEnd);
			if (existingStartValue < start) start = existingStartValue;
			if (existingEndValue > end) end = existingEndValue;
			safeWindowBoundary(start, "start");
			safeWindowBoundary(end, "end");
			changed = true;
		}
	}
	return { merged, start, end };
}

function addSessionRecord<K, IN1, IN2>(
	assigner: NormalizedJoinWindowAssigner,
	buffers: WindowPairBuffers<IN1, IN2>,
	record: WindowPairRecord<IN1, IN2>,
	timestamp: number,
	context: KeyedCoProcessContext<K>,
): void {
	const initialStart = BigInt(timestamp);
	const initialEnd = initialStart + BigInt(assigner.sizeMs);
	safeWindowBoundary(initialEnd, "end");
	const currentWatermark = context.currentWatermark();
	const { merged, start, end } = connectedSessions(
		buffers.sessionEnds,
		initialStart,
		initialEnd,
	);

	const sessionStart = safeWindowBoundary(start, "start");
	const sessionEnd = safeWindowBoundary(end, "end");
	const sessionMaxTimestamp = safeWindowBoundary(end - 1n, "max timestamp");
	if (
		assigner.timeDomain === "event-time" &&
		sessionMaxTimestamp <= currentWatermark
	) {
		return;
	}
	const timerService = context.timerService();
	if (merged.size === 0) {
		appendWindowPairRecord(buffers, sessionStart, record);
		buffers.sessionEnds.put(sessionStart, sessionEnd);
		registerWindowTimer(assigner, sessionEnd - 1, timerService);
		return;
	}

	if (merged.size === 1) {
		const [existingStart, existingEnd] = merged.entries().next().value!;
		if (sessionStart === existingStart) {
			appendWindowPairRecord(buffers, sessionStart, record);
			if (sessionEnd !== existingEnd) {
				buffers.sessionEnds.put(sessionStart, sessionEnd);
				deleteWindowTimer(assigner, existingEnd - 1, timerService);
				registerWindowTimer(assigner, sessionEnd - 1, timerService);
			}
			return;
		}
	}

	const leftValues: IN1[] = [];
	const rightValues: IN2[] = [];
	for (const [existingStart, existingEnd] of [...merged].sort(
		([a], [b]) => a - b,
	)) {
		// Loops, not push(...values): spread arguments overflow the stack for
		// large sessions.
		for (const value of buffers.leftBuffer.get(existingStart) ?? []) {
			leftValues.push(value);
		}
		for (const value of buffers.rightBuffer.get(existingStart) ?? []) {
			rightValues.push(value);
		}
		buffers.leftBuffer.remove(existingStart);
		buffers.rightBuffer.remove(existingStart);
		buffers.sessionEnds.remove(existingStart);
		deleteWindowTimer(assigner, existingEnd - 1, timerService);
	}

	if (record.side === "left") leftValues.push(record.value);
	else rightValues.push(record.value);
	buffers.leftBuffer.put(sessionStart, leftValues);
	buffers.rightBuffer.put(sessionStart, rightValues);
	buffers.sessionEnds.put(sessionStart, sessionEnd);
	registerWindowTimer(assigner, sessionEnd - 1, timerService);
}

/** Remove and return the buffered window whose timer fired at `timestamp`. */
function takeFiredWindow<IN1, IN2>(
	assigner: NormalizedJoinWindowAssigner,
	buffers: WindowPairBuffers<IN1, IN2>,
	timestamp: number,
):
	| {
			readonly leftValues: readonly IN1[];
			readonly rightValues: readonly IN2[];
			readonly info: WindowInfo;
	  }
	| undefined {
	const session =
		assigner.kind === "session"
			? [
					...buffers.sessionEnds.entriesWhere(
						(_start, end) => end - 1 === timestamp,
					),
				][0]
			: undefined;
	if (assigner.kind === "session" && !session) return undefined;
	const end = session
		? session[1]
		: safeWindowBoundary(BigInt(timestamp) + 1n, "end");
	const start = session
		? session[0]
		: safeWindowBoundary(BigInt(end) - BigInt(assigner.sizeMs), "start");
	const leftValues = buffers.leftBuffer.get(start) ?? [];
	const rightValues = buffers.rightBuffer.get(start) ?? [];
	buffers.leftBuffer.remove(start);
	buffers.rightBuffer.remove(start);
	buffers.sessionEnds.remove(start);
	return {
		leftValues,
		rightValues,
		info: { start, end, maxTimestamp: timestamp },
	};
}

function windowTimestampedCollector<T>(
	output: StreamCollector<T>,
	timestamp: number,
): StreamCollector<T> {
	return {
		collect(value, outputTimestamp = timestamp) {
			output.collect(value, outputTimestamp);
		},
	};
}

function appendWindowBuffer<T>(
	buffer: MapState<number, T[]>,
	start: number,
	value: T,
): void {
	appendMapListValue(buffer, start, value);
}

function windowsForTimestamp(
	timestamp: number,
	assigner: JoinWindowAssigner & { readonly kind: "tumbling" | "sliding" },
): readonly WindowInfo[] {
	return fixedWindowsFor(timestamp, assigner).map(({ start, end }) => ({
		start,
		end,
		maxTimestamp: end - 1,
	}));
}

function safeWindowBoundary(value: bigint, edge: string): number {
	if (
		value < BigInt(Number.MIN_SAFE_INTEGER) ||
		value > BigInt(Number.MAX_SAFE_INTEGER)
	) {
		throw new RangeError(`Window ${edge} exceeds safe integer range`);
	}
	return Number(value);
}

function requireTimestamp(timestamp: number | undefined): number {
	if (timestamp === undefined) {
		throw new Error(
			"Window joins require event-time timestamps on both inputs",
		);
	}
	if (!Number.isSafeInteger(timestamp)) {
		throw new RangeError(
			"Window joins require safe integer millisecond timestamps",
		);
	}
	return timestamp;
}

function requireProcessingTimestamp(timestamp: number): number {
	if (!Number.isSafeInteger(timestamp)) {
		throw new RangeError(
			"Processing-time windows require safe integer timestamps",
		);
	}
	return timestamp;
}

function validateWindow(sizeMs: number, offsetMs: number): void {
	if (!Number.isSafeInteger(sizeMs) || sizeMs < 1) {
		throw new RangeError("Window size must be a positive safe integer");
	}
	if (!Number.isSafeInteger(offsetMs)) {
		throw new RangeError("Window offset must be a safe integer");
	}
}

function validateJoinWindowAssigner(
	assigner: JoinWindowAssigner,
): NormalizedJoinWindowAssigner {
	if (!assigner || typeof assigner !== "object") {
		throw new TypeError("Window join requires a window assigner");
	}
	validateWindow(assigner.sizeMs, assigner.offsetMs);
	const timeDomain = assigner.timeDomain ?? "event-time";
	if (timeDomain !== "event-time" && timeDomain !== "processing-time") {
		throw new TypeError(
			"Window join requires an event-time or processing-time assigner",
		);
	}
	if (assigner.kind === "session") {
		if (assigner.slideMs !== assigner.sizeMs || assigner.offsetMs !== 0) {
			throw new RangeError(
				"Session windows use their gap as the size and slide",
			);
		}
	} else if (assigner.kind === "tumbling") {
		if (assigner.slideMs !== assigner.sizeMs) {
			throw new RangeError("Tumbling windows use their size as the slide");
		}
	} else if (assigner.kind !== "sliding") {
		throw new TypeError(
			"Window assigner must be tumbling, sliding, or session",
		);
	}
	if (
		assigner.kind !== "tumbling" &&
		(!Number.isSafeInteger(assigner.slideMs) || assigner.slideMs < 1)
	) {
		throw new RangeError("Window slide must be a positive safe integer");
	}
	return timeDomain === assigner.timeDomain
		? (assigner as NormalizedJoinWindowAssigner)
		: { ...assigner, timeDomain };
}
