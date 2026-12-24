import type {
	MaybePromise,
	StreamCheckpointBarrier,
	StreamElement,
	StreamRecord,
	StreamWatermark,
	OutputTag,
	TimeWindow,
} from "./types.js";
import {
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
} from "./async-iterable.js";
import type { StreamFastNextIterator } from "./async-iterable.js";
import {
	isStreamCheckpointBarrier,
	isStreamControlElement,
	isPromiseLike,
	resumedWatermark,
} from "./types.js";
import {
	checkpointStateKey,
	withIsolatedCheckpointState,
} from "./checkpoint-storage.js";
import {
	canCloneCheckpointBatchItem,
	cloneCheckpointState,
	isImmutableCheckpointValue,
} from "./checkpoint-values.js";
import {
	mapCheckpointState,
	PendingCheckpointState,
} from "./checkpoint-pending.js";
import { closeUserFunction } from "./rich-functions.js";
import { ProcessingTimeTimerScheduler } from "./processing-time.js";
import { EventLoopSlicer } from "./event-loop-slicer.js";
import { keyedValueToken } from "./managed-state.js";
import type { StateValueStorage } from "./managed-state.js";
import { readRoutedKeyOr, validateParallelism } from "./local-exchange.js";
import { routedKeyRequired } from "./routed-key.js";
import type { AggregateFunction } from "./aggregate-function.js";
import {
	type ProcessWindowFunction,
	validateProcessWindowFunction,
} from "./window-function.js";
import type { MetricGroup, OperatorIoMetrics } from "./metrics.js";
import { subtaskMetricGroup } from "./metrics.js";
import {
	advanceWindowWatermark,
	appendWindowElement,
	assertEventTimestamp,
	bufferWindowElement,
	checkedWindowEnd,
	cloneWindows,
	copyAggregateResult,
	cumulatingWindowsFor,
	createAggregateResultRuntime,
	restoreProcessWindowRuntime,
	createWindowValueRuntime,
	eventTimeWindowInput,
	fixedWindowsFor,
	isProcessingTimeTick,
	mergeWindowElementBuffers,
	processingTimeWindowInput,
	recordElement,
	scheduleWindowDeadlines,
	sessionsConnect,
	tumblingWindowStart,
	validateCountWindow,
	validateDuration,
	validateSessionGap,
	windowCleanupTime,
	windowCheckpoint,
	windowCheckpointAsync,
	windowMaxTimestamp,
	windowProcessName,
	windowReduceName,
	windowElementValues,
	WindowDeadlineQueue,
} from "./window-runtime.js";
import type {
	FixedWindowAssigner,
	SessionWindowAssigner,
	WindowAccumulator,
	WindowAssigner,
	WindowFiring,
	WindowCheckpoint,
	WindowElementBuffer,
	KeyedWindowState,
	WindowFunctionState,
	WindowRuntime,
	WindowTimeDomain,
} from "./window-runtime.js";
import { readStreamIteratorNext } from "./async-iterable.js";
import type { DataStream } from "./data-stream.js";
import { parallelKeyedOperator } from "./parallel-keyed-operator.js";
import {
	rescaleKeyedCountWindowState,
	rescaleWindowState,
} from "./state-rescaling.js";
import type { CountWindowAccumulator } from "./state-rescaling.js";
export type { CountWindowAccumulator } from "./state-rescaling.js";

const SMALL_KEY_LIMIT = 4_096;
const SMALL_INTEGER_WINDOW_STATE_CACHE_LIMIT = 1_024;
const SLIDING_WINDOW_CACHE_KEY_LIMIT = 1_024;
const SLIDING_WINDOW_CACHE_WINDOW_LIMIT = 16;

function smallIntegerKey(key: unknown): number | undefined {
	return typeof key === "number" &&
		key >= 0 &&
		key < SMALL_KEY_LIMIT &&
		(key | 0) === key &&
		(key !== 0 || !Object.is(key, -0))
		? key
		: undefined;
}

/**
 * Latest values of one key's count window. `head` marks the oldest value still
 * inside the window so appending is O(1) instead of Array#shift's O(size).
 */
class CountWindowBuffer<K, T> {
	head = 0;
	private shared = false;
	private hasUncloneable = false;

	constructor(
		readonly key: K,
		public count: bigint,
		public nextWindowEnd: bigint,
		private values: T[],
		private readonly restoredValues = false,
	) {}

	/** Appends a value and keeps at most the latest `size` values. */
	push(value: T, size: number): void {
		if (this.shared) {
			this.values = this.values.slice();
			this.shared = false;
		}
		try {
			this.values.push(cloneCheckpointState(value));
		} catch (error) {
			if (!(error instanceof Error) || error.name !== "DataCloneError")
				throw error;
			// Uncloneable records can still be processed until a checkpoint is requested.
			this.hasUncloneable = true;
			this.values.push(value);
		}
		if (this.values.length - this.head <= size) return;
		this.head += 1;
		// Compact once the dead prefix is a full window long, so each value is
		// moved at most once.
		if (this.head >= size) this.compact();
	}

	/** Captures the current buffer until the next write detaches it. */
	capture() {
		this.shared = true;
		return {
			key: this.key,
			count: this.count,
			nextWindowEnd: this.nextWindowEnd,
			values: this.values,
			head: this.head,
			validateGraph: this.restoredValues,
			copyTogether: this.hasUncloneable,
		};
	}

	/** User callbacks receive records they can safely modify. */
	evaluationValues(): T[] {
		const values = this.values.slice(this.head);
		if (!this.hasUncloneable) {
			return values.every(isImmutableCheckpointValue)
				? values
				: cloneCheckpointState(values);
		}
		return values.map((value) => {
			try {
				return cloneCheckpointState(value);
			} catch (error) {
				if (!(error instanceof Error) || error.name !== "DataCloneError")
					throw error;
				return value;
			}
		});
	}

	/** Retains only records that can belong to the next sliding window. */
	discardBeforeNextWindow(retained: number, size: number): void {
		this.head = Math.max(this.head, this.values.length - retained);
		if (this.head >= size && !this.shared) this.compact();
	}

	private compact(): void {
		if (this.head === 0) return;
		this.values.copyWithin(0, this.head);
		this.values.length -= this.head;
		this.head = 0;
	}
}

function restoreCountWindows<K, T>(
	restored: unknown,
): Map<string, CountWindowBuffer<K, T>> {
	const state = new Map<string, CountWindowBuffer<K, T>>();
	if (restored === undefined) return state;
	if (!(restored instanceof Map)) {
		throw new Error("Count window checkpoint state must be a map");
	}
	const saved = cloneCheckpointState(
		restored as Map<string, CountWindowAccumulator<K, T>>,
	);
	for (const [token, window] of saved) {
		state.set(
			token,
			new CountWindowBuffer(
				window.key,
				window.count,
				window.nextWindowEnd,
				window.values,
				true,
			),
		);
	}
	return state;
}

/** Captures count windows at the barrier and copies owned records in batches. */
function captureCountWindows<K, T>(
	state: ReadonlyMap<string, CountWindowBuffer<K, T>>,
	signal?: AbortSignal,
):
	| Map<string, CountWindowAccumulator<K, T>>
	| PendingCheckpointState<Map<string, CountWindowAccumulator<K, T>>> {
	signal?.throwIfAborted();
	const captured = [...state].map(
		([token, window]) => [token, window.capture()] as const,
	);
	const total = captured.reduce(
		(sum, [, window]) => sum + window.values.length - window.head,
		0,
	);
	const copyTogether = () => {
		return cloneCheckpointState(
			new Map(
				captured.map(([token, window]) => [
					token,
					{
						key: window.key,
						count: window.count,
						nextWindowEnd: window.nextWindowEnd,
						values: window.values.slice(window.head),
					},
				]),
			),
		);
	};
	if (total < 256 || captured.some(([, window]) => window.copyTogether))
		return copyTogether();
	const copy = async () => {
		const result = new Map<string, CountWindowAccumulator<K, T>>();
		const seen = captured.some(([, window]) => window.validateGraph)
			? new WeakMap<object, number>()
			: undefined;
		if (seen) for (const [, window] of captured) seen.set(window.values, -1);
		let batchNumber = 0;
		let copied = 0;
		let batchStarted = performance.now();
		for (const [token, window] of captured) {
			const values: T[] = [];
			if (seen && !canCloneCheckpointBatchItem(window.key, batchNumber++, seen))
				return copyTogether();
			for (let start = window.head; start < window.values.length; ) {
				const end = Math.min(start + 256, window.values.length);
				const items = window.values.slice(start, end);
				if (
					seen &&
					items.some(
						(item) => !canCloneCheckpointBatchItem(item, batchNumber, seen),
					)
				)
					return copyTogether();
				batchNumber++;
				const batch = cloneCheckpointState(items);
				for (const value of batch) values.push(value);
				copied += end - start;
				start = end;
				if (copied >= 256 || performance.now() - batchStarted >= 4) {
					await new Promise<void>((resolve) => setImmediate(resolve));
					signal?.throwIfAborted();
					copied = 0;
					batchStarted = performance.now();
				}
			}
			result.set(token, {
				key: cloneCheckpointState(window.key),
				count: window.count,
				nextWindowEnd: window.nextWindowEnd,
				values,
			});
		}
		return result;
	};
	return new PendingCheckpointState(copy());
}

async function* runCountWindowTask<K, T, OUT>(
	input: AsyncIterable<StreamElement<T>>,
	restored: unknown,
	stateKey: string,
	size: number,
	slide: number,
	evaluate: (values: readonly T[], start: number) => MaybePromise<OUT>,
	signal?: AbortSignal,
): AsyncGenerator<StreamElement<OUT>> {
	const state = restoreCountWindows<K, T>(restored);
	const slideCount = BigInt(slide);
	const slicer = new EventLoopSlicer();
	for await (const element of input) {
		if (slicer.due()) await slicer.yield();
		if (isStreamCheckpointBarrier(element)) {
			yield withIsolatedCheckpointState(
				element,
				stateKey,
				captureCountWindows(state, signal),
			);
			continue;
		}
		if (isStreamControlElement(element)) {
			yield element;
			continue;
		}
		const key = routedKeyRequired(element) as K;
		const token = keyedValueToken(key);
		let window = state.get(token);
		if (!window) {
			window = new CountWindowBuffer<K, T>(
				cloneCheckpointState(key),
				0n,
				slideCount,
				[],
			);
			state.set(token, window);
		}
		window.count += 1n;
		window.nextWindowEnd = ((window.count - 1n) / slideCount + 1n) * slideCount;
		window.push(element.value, size);
		if (window.count === window.nextWindowEnd) {
			// The result can be a record the window still buffers.
			const value = copyAggregateResult(
				await evaluate(window.evaluationValues(), 0),
			);
			window.nextWindowEnd += slideCount;
			if (slide >= size) state.delete(token);
			else window.discardBeforeNextWindow(size - slide, size);
			yield recordElement({ ...element, value });
		}
	}
}

/**
 * A keyed stream's records grouped into count windows by
 * `KeyedStream.countWindow()`. Each key's latest records are keyed state,
 * saved with checkpoints and moved with their key on rescale.
 */
export class CountWindowedStream<K, T> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		private readonly input: DataStream<T>,
		private readonly selector: (value: T) => MaybePromise<K>,
		private readonly size: number,
		private readonly slide: number,
		private readonly parallelism = 1,
		private readonly selectorIsSync = false,
	) {
		validateCountWindow(size, slide);
		validateParallelism(parallelism);
	}

	/**
	 * Returns a copy of this window stream whose `reduce()` and `aggregate()`
	 * operators run at `parallelism`. This stream keeps its own parallelism,
	 * so use the stream it returns.
	 *
	 * @throws RangeError if `parallelism` is not an integer from 1 to 32768.
	 */
	setParallelism(parallelism: number): CountWindowedStream<K, T> {
		return new CountWindowedStream(
			this.input,
			this.selector,
			this.size,
			this.slide,
			parallelism,
			this.selectorIsSync,
		);
	}

	/**
	 * Emits, after every `slide` records of a key, `reducer` folded over the
	 * records in that key's window, oldest first. The result has the timestamp
	 * of the record that completed the window. The default operator name is
	 * `"Keyed Count Window Reduce"`.
	 */
	reduce(
		reducer: (previous: T, current: T) => MaybePromise<T>,
		name = "Keyed Count Window Reduce",
	): DataStream<T> {
		return this.runWindow(name, async (values, start) => {
			let result = values[start] as T;
			for (let index = start + 1; index < values.length; index += 1) {
				result = await reducer(result, values[index] as T);
			}
			return result;
		});
	}

	/**
	 * Emits, after every `slide` records of a key, the result of a new
	 * accumulator that adds the records in that key's window, oldest first;
	 * `merge()` is not used. The result has the timestamp of the record that
	 * completed the window. The default operator name is
	 * `"Keyed Count Window Aggregate"`.
	 */
	aggregate<ACC, OUT>(
		aggregateFunction: AggregateFunction<T, ACC, OUT>,
		name = "Keyed Count Window Aggregate",
	): DataStream<OUT> {
		return this.runWindow(name, async (values, start) => {
			let accumulator = await aggregateFunction.createAccumulator();
			for (let index = start; index < values.length; index += 1) {
				accumulator = await aggregateFunction.add(
					values[index] as T,
					accumulator,
				);
			}
			return await aggregateFunction.getResult(accumulator);
		});
	}

	private runWindow<OUT>(
		name: string,
		evaluate: (values: readonly T[], start: number) => MaybePromise<OUT>,
	): DataStream<OUT> {
		const { selector, parallelism, size, slide, selectorIsSync } = this;
		let nodeId = 0;
		nodeId = this.input.environment.addTransform<T, OUT>(
			this.input.nodeId,
			name,
			(input, context) =>
				parallelKeyedOperator(
					input,
					context,
					nodeId,
					parallelism,
					selector,
					(taskInput, subtaskIndex) => {
						const stateKey = checkpointStateKey(
							"operator",
							nodeId,
							subtaskIndex,
						);
						return runCountWindowTask(
							taskInput,
							context.restoredState.get(stateKey),
							stateKey,
							size,
							slide,
							evaluate,
							context.signal,
						);
					},
					false,
					false,
					selectorIsSync,
				),
			{
				parallelism,
				partitionsInputByKey: true,
				rescaleState: rescaleKeyedCountWindowState<K, T>,
				manualIoMetrics: true,
			},
		);
		this.input.environment.markNodeKeyedStateful(nodeId);
		return this.input.environment.stream<OUT>(nodeId);
	}
}

type SingleParallelismProcessor<PARALLELISM extends number, IN, OUT, KEY> = [
	PARALLELISM,
] extends [1]
	? ProcessWindowFunction<IN, OUT, KEY>
	: never;

/**
 * Records grouped into time windows by a window method of `DataStream` or
 * `KeyedStream`. Choose how each window emits with `reduce()`, `aggregate()`,
 * or `process()`; results get the timestamp `end - 1`. Window contents are
 * saved with checkpoints. Windows over a `DataStream` run at parallelism 1.
 * `PARALLELISM` is the parallelism of the windows, so a single shared
 * process function is accepted only when it is 1.
 *
 * Operator names end with the window settings in brackets, and default
 * names include `"Processing Time"` for processing-time windows.
 */
export class TimeWindowedStream<K, T, PARALLELISM extends number = 1> {
	private latenessMs = 0;
	private lateOutputTag: OutputTag<T> | undefined;

	/** @internal Created by the stream API, not by callers. */
	constructor(
		private readonly input: DataStream<T>,
		private readonly selector: ((value: T) => MaybePromise<K>) | undefined,
		sizeMs: number,
		offsetMs: number,
		private readonly assigner: WindowAssigner<T> = {
			kind: "tumbling",
			sizeMs,
			slideMs: sizeMs,
			offsetMs,
			descriptor: `tumbling:${sizeMs}:${offsetMs}`,
		},
		private readonly parallelism = 1,
		private readonly timeDomain: WindowTimeDomain = "event-time",
		private readonly selectorIsSync = false,
	) {}

	/**
	 * Returns a copy of this window stream with another parallelism. This
	 * stream keeps its own parallelism, so its type stays accurate: a stream
	 * typed for parallelism 1 still runs with parallelism 1.
	 */
	setParallelism<NEXT_PARALLELISM extends number>(
		parallelism: NEXT_PARALLELISM,
	): TimeWindowedStream<K, T, NEXT_PARALLELISM> {
		const validated = validateParallelism(parallelism);
		if (this.selector === undefined && validated > 1) {
			throw new Error("Global windows require parallelism 1");
		}
		// The size and offset arguments only build a default assigner.
		const next = new TimeWindowedStream<K, T, NEXT_PARALLELISM>(
			this.input,
			this.selector,
			0,
			0,
			this.assigner,
			validated,
			this.timeDomain,
			this.selectorIsSync,
		);
		next.latenessMs = this.latenessMs;
		next.lateOutputTag = this.lateOutputTag;
		return next;
	}

	/**
	 * Keeps event-time windows for `latenessMs` after they fire. A late
	 * record that still reaches a window fires it again with the updated
	 * result; records later than that are dropped, or sent to the tag of
	 * `sideOutputLateData()`. The default is 0. Call it before `reduce()`,
	 * `aggregate()`, or `process()`.
	 *
	 * @throws RangeError if `latenessMs` is not a non-negative safe integer.
	 * @throws Error if `latenessMs` is above 0 for processing-time windows.
	 */
	allowedLateness(latenessMs: number): this {
		validateDuration(latenessMs, "Allowed lateness");
		if (this.timeDomain === "processing-time" && latenessMs > 0) {
			throw new Error("Processing-time windows do not use allowed lateness");
		}
		this.latenessMs = latenessMs;
		return this;
	}

	/**
	 * Sends records that arrive after all their windows were cleaned up to
	 * the side output `tag` of the stream that `reduce()`, `aggregate()`, or
	 * `process()` returns, instead of dropping them. Call it before those
	 * methods.
	 *
	 * @throws Error for processing-time windows.
	 */
	sideOutputLateData(tag: OutputTag<T>): this {
		if (this.timeDomain === "processing-time") {
			throw new Error("Processing-time windows do not produce late records");
		}
		this.lateOutputTag = tag;
		return this;
	}

	/**
	 * Emits one result per window and key: `reducer` folded over the window's
	 * records as they arrive, so a window keeps one value. The default
	 * operator name names the window, such as
	 * `"Tumbling Event Time Window Reduce"`.
	 */
	reduce(
		reducer: (previous: T, current: T) => MaybePromise<T>,
		name?: string,
	): DataStream<T>;
	/**
	 * Reduces each window as `reduce(reducer)` does, then passes the result to
	 * `processor` with the key and the window context when the window fires.
	 * A single processor is accepted only when the windows run at parallelism
	 * 1; pass a factory otherwise. The default operator name is
	 * `"Window Reduce Process Function"`.
	 *
	 * @throws Error if a single processor is given at parallelism above 1.
	 */
	reduce<OUT>(
		reducer: (previous: T, current: T) => MaybePromise<T>,
		processor: SingleParallelismProcessor<PARALLELISM, T, OUT, K>,
		name?: string,
	): DataStream<OUT>;
	reduce<OUT>(
		reducer: (previous: T, current: T) => MaybePromise<T>,
		createProcessor: () => ProcessWindowFunction<T, OUT, K>,
		name?: string,
	): DataStream<OUT>;
	reduce<OUT>(
		reducer: (previous: T, current: T) => MaybePromise<T>,
		processorOrName?:
			| string
			| ProcessWindowFunction<T, OUT, K>
			| (() => ProcessWindowFunction<T, OUT, K>),
		name?: string,
	): DataStream<T> | DataStream<OUT> {
		if (processorOrName === undefined || typeof processorOrName === "string") {
			const operatorName = windowReduceName(
				processorOrName,
				this.assigner,
				this.latenessMs,
				this.lateOutputTag?.id,
				this.timeDomain,
			);
			return this.runWindowOperator<T, T>(
				operatorName,
				(value) => value,
				reducer,
				reducer,
				() => createWindowValueRuntime<K, T>(),
			);
		}

		const isFactory = typeof processorOrName === "function";
		if (!isFactory) validateProcessWindowFunction(processorOrName);
		if (this.parallelism > 1 && !isFactory) {
			throw new Error(
				"Parallel window process functions must be created by a factory",
			);
		}
		const operatorName = windowProcessName(
			name,
			"Window Reduce Process Function",
			this.assigner,
			this.latenessMs,
			this.lateOutputTag?.id,
			this.timeDomain,
		);
		return this.runWindowOperator<T, OUT>(
			operatorName,
			(value) => value,
			reducer,
			reducer,
			(restored, metricGroup, createStateStorage, signal) =>
				restoreProcessWindowRuntime(
					processorOrName,
					isFactory,
					restored,
					(value) => [copyAggregateResult(value)],
					metricGroup,
					createStateStorage("window-global-state"),
					createStateStorage("window-local-state"),
					signal,
				),
		);
	}

	/**
	 * Same as `reduce(reducer)`, but typed to accept only a reducer that
	 * returns its result itself rather than a promise.
	 */
	reduceSync(
		reducer: (previous: T, current: T) => T,
		name?: string,
	): DataStream<T> {
		const operatorName = windowReduceName(
			name,
			this.assigner,
			this.latenessMs,
			this.lateOutputTag?.id,
			this.timeDomain,
		);
		return this.runWindowOperator<T, T>(
			operatorName,
			(value) => value,
			reducer,
			reducer,
			() => createWindowValueRuntime<K, T>(),
			true,
		);
	}

	/**
	 * Keeps every record of each window and key, and passes them to
	 * `processor` when the window fires, with the key and a context for the
	 * window bounds, watermark, state, and side outputs. A single processor is
	 * accepted only when the windows run at parallelism 1; pass a factory
	 * otherwise. The default operator name is `"Window Process Function"`.
	 *
	 * @throws Error if a single processor is given at parallelism above 1.
	 */
	process<OUT>(
		processor: SingleParallelismProcessor<PARALLELISM, T, OUT, K>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		createProcessor: () => ProcessWindowFunction<T, OUT, K>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		processorOrFactory:
			| ProcessWindowFunction<T, OUT, K>
			| (() => ProcessWindowFunction<T, OUT, K>),
		name?: string,
	): DataStream<OUT> {
		const isFactory = typeof processorOrFactory === "function";
		if (!isFactory) validateProcessWindowFunction(processorOrFactory);
		if (this.parallelism > 1 && !isFactory) {
			throw new Error(
				"Parallel window process functions must be created by a factory",
			);
		}
		const operatorName = windowProcessName(
			name,
			"Window Process Function",
			this.assigner,
			this.latenessMs,
			this.lateOutputTag?.id,
			this.timeDomain,
		);
		return this.runWindowOperator<WindowElementBuffer<T>, OUT>(
			operatorName,
			(value) => bufferWindowElement(value),
			appendWindowElement,
			mergeWindowElementBuffers,
			(restored, metricGroup, createStateStorage, signal) =>
				restoreProcessWindowRuntime(
					processorOrFactory,
					isFactory,
					restored,
					windowElementValues,
					metricGroup,
					createStateStorage("window-global-state"),
					createStateStorage("window-local-state"),
					signal,
				),
		);
	}

	/**
	 * Emits one result per window and key: records are added to the window's
	 * accumulator as they arrive, merging session windows combine theirs
	 * with `merge()`, and `getResult()` gives the output. The default operator
	 * name is `"Window Aggregate"`.
	 */
	aggregate<ACC, AGG_OUT>(
		aggregateFunction: AggregateFunction<T, ACC, AGG_OUT>,
		name?: string,
	): DataStream<AGG_OUT>;
	/**
	 * Aggregates each window as `aggregate(aggregateFunction)` does, then
	 * passes the result to `processor` with the key and the window context
	 * when the window fires. A single processor is accepted only when the
	 * windows run at parallelism 1; pass a factory otherwise. The default
	 * operator name is `"Window Aggregate Process Function"`.
	 *
	 * @throws Error if a single processor is given at parallelism above 1.
	 */
	aggregate<ACC, AGG_OUT, OUT>(
		aggregateFunction: AggregateFunction<T, ACC, AGG_OUT>,
		processor: SingleParallelismProcessor<PARALLELISM, AGG_OUT, OUT, K>,
		name?: string,
	): DataStream<OUT>;
	aggregate<ACC, AGG_OUT, OUT>(
		aggregateFunction: AggregateFunction<T, ACC, AGG_OUT>,
		createProcessor: () => ProcessWindowFunction<AGG_OUT, OUT, K>,
		name?: string,
	): DataStream<OUT>;
	aggregate<ACC, AGG_OUT, OUT>(
		aggregateFunction: AggregateFunction<T, ACC, AGG_OUT>,
		processorOrName?:
			| string
			| ProcessWindowFunction<AGG_OUT, OUT, K>
			| (() => ProcessWindowFunction<AGG_OUT, OUT, K>),
		name?: string,
	): DataStream<AGG_OUT> | DataStream<OUT> {
		const initialize = async (value: T) =>
			aggregateFunction.add(value, await aggregateFunction.createAccumulator());
		const addValue = (previous: ACC, current: T) =>
			aggregateFunction.add(current, previous);
		const mergeValues = (previous: ACC, current: ACC) =>
			aggregateFunction.merge(previous, current);

		if (processorOrName === undefined || typeof processorOrName === "string") {
			const operatorName = windowProcessName(
				processorOrName,
				"Window Aggregate",
				this.assigner,
				this.latenessMs,
				this.lateOutputTag?.id,
				this.timeDomain,
			);
			return this.runWindowOperator<ACC, AGG_OUT>(
				operatorName,
				initialize,
				addValue,
				mergeValues,
				() => createAggregateResultRuntime(aggregateFunction),
			);
		}

		const isFactory = typeof processorOrName === "function";
		if (!isFactory) validateProcessWindowFunction(processorOrName);
		if (this.parallelism > 1 && !isFactory) {
			throw new Error(
				"Parallel window process functions must be created by a factory",
			);
		}
		const operatorName = windowProcessName(
			name,
			"Window Aggregate Process Function",
			this.assigner,
			this.latenessMs,
			this.lateOutputTag?.id,
			this.timeDomain,
		);
		return this.runWindowOperator<ACC, OUT>(
			operatorName,
			initialize,
			addValue,
			mergeValues,
			(restored, metricGroup, createStateStorage, signal) =>
				restoreProcessWindowRuntime(
					processorOrName,
					isFactory,
					restored,
					async (value) => [
						copyAggregateResult(await aggregateFunction.getResult(value)),
					],
					metricGroup,
					createStateStorage("window-global-state"),
					createStateStorage("window-local-state"),
					signal,
				),
		);
	}

	private runWindowOperator<ACC, OUT>(
		operatorName: string,
		initialize: (value: T) => MaybePromise<ACC>,
		addValue: (previous: ACC, current: T) => MaybePromise<ACC>,
		mergeValues: (previous: ACC, current: ACC) => MaybePromise<ACC>,
		createRuntime: (
			restored: WindowFunctionState<K> | undefined,
			metricGroup: MetricGroup,
			createStateStorage: (storeName: string) => StateValueStorage | undefined,
			signal: AbortSignal,
		) => MaybePromise<WindowRuntime<K, ACC, OUT>>,
		accumulatorFunctionsAreSync = false,
	): DataStream<OUT> {
		const { selector, timeDomain, parallelism, selectorIsSync } = this;
		const spec: WindowOperatorSpec<K, T, ACC> = {
			assigner: this.assigner,
			timeDomain,
			latenessMs: this.latenessMs,
			lateOutputTag: this.lateOutputTag,
			selector,
			routedKeysAlwaysPresent: true,
			initialize,
			addValue,
			mergeValues,
			accumulatorFunctionsAreSync,
		};
		let nodeId = 0;
		nodeId = this.input.environment.addTransform<T, OUT>(
			this.input.nodeId,
			operatorName,
			(input, context) =>
				parallelKeyedOperator(
					input,
					context,
					nodeId,
					parallelism,
					selector ?? (() => undefined as K),
					(taskInput, subtaskIndex, metrics, keysRouted) => {
						const stateKey = checkpointStateKey(
							"operator",
							nodeId,
							subtaskIndex,
						);
						return runWindowTask(taskInput, context.signal, () =>
							createWindowOperatorAsync<K, T, ACC, OUT>(
								{
									spec: keysRouted
										? spec
										: {
												...spec,
												routedKeysAlwaysPresent: false,
												selectKeyFromRecord: true,
											},
									restored: context.restoredState.get(stateKey),
									stateKey,
									metrics,
									createRuntime: (restored) =>
										createRuntime(
											restored,
											subtaskMetricGroup(context.metricGroup, subtaskIndex),
											// The node context is shared by in-process subtasks, so the
											// subtask index must come from the keyed operator.
											(storeName) =>
												context.createStateValueStorage?.(
													nodeId,
													subtaskIndex,
													storeName,
												),
											context.signal,
										),
								},
								context.signal,
							),
						);
					},
					true,
					true,
					selectorIsSync,
					selector !== undefined,
				),
			{
				parallelism,
				partitionsInputByKey: true,
				rescaleState: (request) =>
					rescaleWindowState<K, ACC>(request, timeDomain === "processing-time"),
				manualIoMetrics: true,
				sideOutputMode: "emit",
			},
		);
		this.input.environment.markNodeKeyedStateful(nodeId);
		return this.input.environment.stream<OUT>(nodeId);
	}
}

const EMPTY: readonly never[] = Object.freeze([]);
const GLOBAL_WINDOW_START = Number.MIN_SAFE_INTEGER;

/** How one time-window operator assigns and folds records. */
export interface WindowOperatorSpec<K, T, ACC> {
	readonly assigner: WindowAssigner<T>;
	readonly timeDomain: WindowTimeDomain;
	readonly latenessMs: number;
	readonly lateOutputTag: OutputTag<T> | undefined;
	readonly selector: ((value: T) => MaybePromise<K>) | undefined;
	readonly routedKeysAlwaysPresent?: boolean;
	readonly selectKeyFromRecord?: boolean;
	readonly initialize: (value: T) => MaybePromise<ACC>;
	readonly addValue: (previous: ACC, current: T) => MaybePromise<ACC>;
	readonly mergeValues: (previous: ACC, current: ACC) => MaybePromise<ACC>;
	readonly accumulatorFunctionsAreSync?: boolean;
}

export interface WindowOperatorSetup<K, T, ACC, OUT> {
	readonly spec: WindowOperatorSpec<K, T, ACC>;
	/** This subtask's checkpointed operator state, when restoring. */
	readonly restored: unknown;
	/** The validated checkpoint, when the runtime was prepared asynchronously. */
	readonly validatedRestored?: WindowCheckpoint<K, ACC>;
	readonly stateKey: string;
	readonly metrics: OperatorIoMetrics;
	readonly createRuntime: (
		restored: WindowFunctionState<K> | undefined,
	) => WindowRuntime<K, ACC, OUT>;
}

async function createWindowOperatorAsync<K, T, ACC, OUT>(
	setup: Omit<WindowOperatorSetup<K, T, ACC, OUT>, "createRuntime"> & {
		createRuntime: (
			restored: WindowFunctionState<K> | undefined,
		) => MaybePromise<WindowRuntime<K, ACC, OUT>>;
	},
	signal: AbortSignal,
): Promise<WindowOperator<K, T, ACC, OUT>> {
	const restored =
		setup.restored === undefined
			? undefined
			: await windowCheckpointAsync<K, ACC>(setup.restored, signal);
	const runtime = await setup.createRuntime(
		restored?.globalState !== undefined && restored.windowState !== undefined
			? { globalState: restored.globalState, windowState: restored.windowState }
			: undefined,
	);
	return createWindowOperator({
		...setup,
		...(restored && { validatedRestored: restored }),
		createRuntime: () => runtime,
	});
}

export function createWindowOperator<K, T, ACC, OUT>(
	setup: WindowOperatorSetup<K, T, ACC, OUT>,
): WindowOperator<K, T, ACC, OUT> {
	const assigner = setup.spec.assigner;
	switch (assigner.kind) {
		case "global":
			return new GlobalWindowOperator(setup);
		case "session":
			return new SessionWindowOperator(setup, assigner);
		default:
			return new FixedWindowOperator(setup, assigner);
	}
}

/**
 * Runs one time-window subtask: reads its input (synchronously when upstream
 * supports fast-next), hands every element to the operator and yields the
 * outputs. The operator is created lazily, on the first read.
 */
export async function* runWindowTask<K, T, ACC, OUT>(
	input: AsyncIterable<StreamElement<T>>,
	signal: AbortSignal,
	createOperator: () => MaybePromise<WindowOperator<K, T, ACC, OUT>>,
): AsyncGenerator<StreamElement<OUT>> {
	const operator = await createOperator();
	const timerScheduler = operator.timerScheduler;
	let opened = false;
	let failing = false;
	let iterator: AsyncIterator<StreamElement<T>> | undefined;
	let inputDone = false;
	try {
		opened = true;
		await operator.runtime.open();
		iterator = operator.windowInput(input, signal)[Symbol.asyncIterator]();
		const fastIterator = iterator as StreamFastNextIterator<StreamElement<T>>;
		const fastNext = fastIterator[STREAM_FAST_NEXT];
		let recordsOnly = false;
		const slicer = new EventLoopSlicer();
		while (true) {
			if (slicer.due()) await slicer.yield();
			const fastElement = fastNext?.(signal);
			// A records-only upstream never returns control elements from fast-next.
			if (
				!recordsOnly &&
				fastIterator[STREAM_FAST_NEXT_RECORDS_ONLY] === true
			) {
				recordsOnly = true;
			}
			if (fastElement === STREAM_FAST_NEXT_DONE) {
				inputDone = true;
				break;
			}
			let pending: MaybePromise<readonly StreamElement<OUT>[]>;
			if (fastElement !== undefined) {
				pending = recordsOnly
					? operator.processRecord(fastElement as StreamRecord<T>)
					: operator.processElement(fastElement, signal);
			} else {
				const next = readStreamIteratorNext(iterator);
				const result = isPromiseLike(next) ? await next : next;
				if (result.done) {
					inputDone = true;
					break;
				}
				pending = operator.processElement(result.value, signal);
			}
			if (pending !== EMPTY) {
				const outputs = isPromiseLike(pending) ? await pending : pending;
				for (const output of outputs) yield output;
			}
			timerScheduler?.update();
		}
	} catch (error) {
		failing = true;
		throw error;
	} finally {
		if (!inputDone) await iterator?.return?.();
		timerScheduler?.close();
		if (opened) {
			await closeUserFunction(() => operator.runtime.close(), failing);
		}
	}
}

/**
 * State of one time-window subtask with the handling every window kind
 * shares: watermarks and processing-time timers, late records, late firings
 * and checkpoints. Subclasses assign records to windows. Record and watermark
 * methods only return a promise when a user callback does.
 */
export abstract class WindowOperator<K, T, ACC, OUT> {
	readonly state: Map<string, KeyedWindowState<K, ACC>>;
	readonly deadlines = new WindowDeadlineQueue();
	readonly runtime: WindowRuntime<K, ACC, OUT>;
	readonly timerScheduler: ProcessingTimeTimerScheduler | undefined;
	/** Firing clock: the event-time watermark, or the processing time. */
	currentWatermark: number;
	/** Upstream event-time watermark, seen by window functions and saved. */
	eventTimeWatermark: number;
	/** Deadlines are queued once the first watermark scans every window. */
	hasSeenWatermark: boolean;
	protected readonly spec: WindowOperatorSpec<K, T, ACC>;
	private readonly stateKey: string;
	private readonly metrics: OperatorIoMetrics;
	private readonly routedKeysAlwaysPresent: boolean;

	constructor(setup: WindowOperatorSetup<K, T, ACC, OUT>) {
		const spec = setup.spec;
		this.spec = spec;
		this.routedKeysAlwaysPresent = spec.routedKeysAlwaysPresent ?? false;
		this.stateKey = setup.stateKey;
		this.metrics = setup.metrics;
		const restored =
			setup.validatedRestored ??
			(setup.restored === undefined
				? undefined
				: windowCheckpoint<K, ACC>(setup.restored));
		this.state = cloneWindows<K, ACC>(restored?.windows);
		const runtime = setup.createRuntime(
			restored?.globalState !== undefined && restored.windowState !== undefined
				? {
						globalState: restored.globalState,
						windowState: restored.windowState,
					}
				: undefined,
		);
		const assigner = spec.assigner;
		if (assigner.kind === "cumulating") {
			// Storage uses the start of each step as its key. Window functions
			// receive the start of the aligned cycle and the step's end.
			const logicalWindow = (window: TimeWindow): TimeWindow => ({
				start: tumblingWindowStart(
					window.end - 1,
					assigner.sizeMs,
					assigner.offsetMs,
				),
				end: window.end,
			});
			this.runtime = {
				...runtime,
				fire: (key, window, value, watermark) =>
					runtime.fire(key, logicalWindow(window), value, watermark),
				clear: (key, window, watermark) =>
					runtime.clear(key, logicalWindow(window), watermark),
			};
		} else {
			this.runtime = runtime;
		}
		// Global windows never fire, so they never queue deadlines.
		if (spec.assigner.kind !== "global") {
			for (const [token, keyedWindows] of this.state) {
				for (const [start, window] of keyedWindows.windows) {
					scheduleWindowDeadlines(
						this.deadlines,
						token,
						start,
						window,
						spec.latenessMs,
					);
				}
			}
		}
		const processingTime = spec.timeDomain === "processing-time";
		this.currentWatermark = processingTime
			? Number.NEGATIVE_INFINITY
			: resumedWatermark(restored?.currentWatermark);
		this.eventTimeWatermark = processingTime
			? Number.NEGATIVE_INFINITY
			: this.currentWatermark;
		this.hasSeenWatermark =
			processingTime ||
			spec.assigner.kind === "global" ||
			this.currentWatermark !== Number.NEGATIVE_INFINITY ||
			restored !== undefined;
		this.timerScheduler = processingTime
			? new ProcessingTimeTimerScheduler(() => {
					const next = this.deadlines.peek();
					return next ? next.timestamp + 1 : Number.POSITIVE_INFINITY;
				})
			: undefined;
	}

	/** Adds end-of-input handling and, for processing time, timer ticks. */
	windowInput(
		input: AsyncIterable<StreamElement<T>>,
		signal: AbortSignal,
	): AsyncIterable<StreamElement<T>> {
		const metrics = this.metrics;
		const recordInput = (element: StreamElement<T>): void =>
			"kind" in element
				? metrics.recordInput(element)
				: metrics.recordRecordInput();
		if (!this.timerScheduler) return eventTimeWindowInput(input, recordInput);
		return processingTimeWindowInput(
			input,
			signal,
			this.timerScheduler,
			() => this.deadlines.peek() !== undefined,
			recordInput,
		);
	}

	processElement(
		element: StreamElement<T>,
		signal?: AbortSignal,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		if (!("kind" in element)) return this.processRecord(element);
		if (element.kind === "watermark") return this.processWatermark(element);
		if (element.kind === "checkpoint")
			return [this.checkpoint(element, signal)];
		return [element];
	}

	processRecord(
		record: StreamRecord<T>,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		if (this.spec.selectKeyFromRecord) {
			const selector = this.spec.selector!;
			const key = selector(record.value) as K;
			return this.addRecord(record, this.recordTimestamp(record), key);
		}
		const timestamp = this.recordTimestamp(record);
		if (this.routedKeysAlwaysPresent) {
			return this.addRecord(
				record,
				timestamp,
				routedKeyRequired(record) as K | undefined,
			);
		}
		const key = readRoutedKeyOr(record, this.spec.selector);
		if (isPromiseLike(key)) {
			return Promise.resolve(key).then((ready) =>
				this.addRecord(record, timestamp, ready),
			);
		}
		return this.addRecord(record, timestamp, key);
	}

	/**
	 * Event-time watermarks and processing-time ticks advance the firing clock.
	 * Processing-time windows forward upstream watermarks unchanged, like
	 * Flink's WindowOperator, and never emit their ticks.
	 */
	processWatermark(
		element: StreamWatermark,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const processingTime = this.spec.timeDomain === "processing-time";
		const isTick = processingTime && isProcessingTimeTick(element);
		if (processingTime && !isTick) {
			if (element.timestamp <= this.eventTimeWatermark) return EMPTY;
			this.eventTimeWatermark = element.timestamp;
			return [element];
		}
		if (element.timestamp <= this.currentWatermark) return EMPTY;
		this.currentWatermark = element.timestamp;
		if (!isTick) this.eventTimeWatermark = element.timestamp;
		const stateSize = this.state.size;
		const outputs = advanceWindowWatermark(
			this.state,
			this.deadlines,
			this.runtime,
			this.currentWatermark,
			this.eventTimeWatermark,
			this.spec.latenessMs,
			this.hasSeenWatermark,
		);
		if (this.state.size !== stateSize) this.onWatermarkAdvanced();
		this.hasSeenWatermark = true;
		if (isTick) return outputs;
		if (isPromiseLike(outputs)) {
			return Promise.resolve(outputs).then((ready) => [...ready, element]);
		}
		return [...outputs, element];
	}

	/** Saves the windows with one copy; the runtime snapshot is already one. */
	checkpoint(
		barrier: StreamCheckpointBarrier,
		signal?: AbortSignal,
	): StreamCheckpointBarrier {
		const runtimeSnapshot = this.runtime.captureSnapshot
			? this.runtime.captureSnapshot(signal)
			: this.runtime.snapshot();
		const windows = cloneCheckpointState(this.state);
		const currentWatermark = this.eventTimeWatermark;
		return withIsolatedCheckpointState(
			barrier,
			this.stateKey,
			mapCheckpointState(
				runtimeSnapshot,
				(state) =>
					({
						version: 2,
						windows,
						currentWatermark,
						...(state && {
							globalState: state.globalState,
							windowState: state.windowState,
						}),
					}) satisfies WindowCheckpoint<K, ACC>,
			),
		);
	}

	protected abstract addRecord(
		record: StreamRecord<T>,
		timestamp: number,
		key: K | undefined,
	): MaybePromise<readonly StreamElement<OUT>[]>;

	protected recordTimestamp(record: StreamRecord<T>): number {
		const timestamp =
			this.spec.timeDomain === "processing-time"
				? Date.now()
				: record.timestamp;
		if (timestamp === undefined) {
			throw new Error(
				"Event-time windows require timestamps; " +
					"call assignTimestampsAndWatermarks first",
			);
		}
		assertEventTimestamp(timestamp);
		return timestamp;
	}

	protected windowsFor(
		token: string,
		key: K | undefined,
		_smallKey?: number,
	): KeyedWindowState<K, ACC> {
		let keyedWindows = this.state.get(token);
		if (!keyedWindows) {
			keyedWindows = {
				key: cloneCheckpointState(key),
				windows: new Map<number, WindowAccumulator<ACC>>(),
			};
			this.state.set(token, keyedWindows);
		}
		return keyedWindows;
	}

	/** Drops subclass caches when watermark cleanup removes a key. */
	protected onWatermarkAdvanced(): void {}

	/** Drops subclass caches when a record removes its last active window. */
	protected onWindowStateRemoved(_token: string): void {}

	/** Whether a window ending at `end` still accepts records. */
	protected isLive(end: number): boolean {
		const currentWatermark = this.currentWatermark;
		const latenessMs = this.spec.latenessMs;
		if (
			currentWatermark === Number.NEGATIVE_INFINITY &&
			latenessMs === 0 &&
			Number.isSafeInteger(end - 1)
		) {
			return true;
		}
		return windowCleanupTime(end, latenessMs) > currentWatermark;
	}

	/** Whether a window has fired, avoiding timestamp validation before time advances. */
	protected hasWindowFired(end: number): boolean {
		const currentWatermark = this.currentWatermark;
		if (
			currentWatermark === Number.NEGATIVE_INFINITY &&
			Number.isSafeInteger(end - 1)
		) {
			return false;
		}
		return windowMaxTimestamp(end) <= currentWatermark;
	}

	/**
	 * Ends a record: drops an emptied key, reports a late record, then emits
	 * the outputs of cleared windows and re-fires windows that were already
	 * fired (allowed lateness), earliest end first.
	 */
	protected finishRecord(
		record: StreamRecord<T>,
		timestamp: number,
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
		accepted: boolean,
		cleared: readonly StreamElement<OUT>[],
		firings: readonly WindowFiring<K, ACC>[],
	): MaybePromise<readonly StreamElement<OUT>[]> {
		if (accepted && cleared === EMPTY && firings === EMPTY) {
			return EMPTY;
		}
		if (keyedWindows.windows.size === 0) this.removeWindowState(token);
		const late = accepted ? EMPTY : this.lateRecord(record, timestamp);
		if (cleared.length === 0 && firings.length === 0) return late;
		return this.fireLateWindows([...late, ...cleared], firings);
	}

	private removeWindowState(token: string): void {
		if (this.state.delete(token)) this.onWindowStateRemoved(token);
	}

	private lateRecord(
		record: StreamRecord<T>,
		timestamp: number,
	): readonly StreamElement<OUT>[] {
		if (timestamp > this.currentWatermark - this.spec.latenessMs) return EMPTY;
		const tag = this.spec.lateOutputTag;
		if (!tag) {
			this.metrics.recordLateRecordDropped();
			return EMPTY;
		}
		return [
			{ kind: "side-output", tagId: tag.id, value: record.value, timestamp },
		];
	}

	private async fireLateWindows(
		outputs: StreamElement<OUT>[],
		firings: readonly WindowFiring<K, ACC>[],
	): Promise<StreamElement<OUT>[]> {
		const ordered = [...firings].sort(
			(left, right) => left.window.end - right.window.end,
		);
		for (const { key, window, value } of ordered) {
			const fired = await this.runtime.fire(
				key,
				window,
				value,
				this.eventTimeWatermark,
			);
			for (const output of fired) outputs.push(output);
		}
		return outputs;
	}
}

/** Global windows never fire: records only fold into one value per key. */
class GlobalWindowOperator<K, T, ACC, OUT> extends WindowOperator<
	K,
	T,
	ACC,
	OUT
> {
	/** Accumulators by key token; small integer keys skip the token. */
	private readonly accumulators = new Map<string, WindowAccumulator<ACC>>();
	private readonly smallKeyAccumulators = new Array<
		WindowAccumulator<ACC> | undefined
	>(SMALL_KEY_LIMIT).fill(undefined);

	constructor(setup: WindowOperatorSetup<K, T, ACC, OUT>) {
		super(setup);
		for (const [token, keyedWindows] of this.state) {
			const accumulator = keyedWindows.windows.get(GLOBAL_WINDOW_START);
			if (accumulator) {
				this.cache(token, smallIntegerKey(keyedWindows.key), accumulator);
			}
		}
	}

	protected override recordTimestamp(): number {
		return 0;
	}

	protected addRecord(
		record: StreamRecord<T>,
		_timestamp: number,
		key: K | undefined,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const smallKey = smallIntegerKey(key);
		const token = smallKey === undefined ? keyedValueToken(key) : undefined;
		const accumulator =
			token === undefined
				? this.smallKeyAccumulators[smallKey!]
				: this.accumulators.get(token);
		if (accumulator) {
			const updated = this.spec.addValue(accumulator.value, record.value);
			if (this.spec.accumulatorFunctionsAreSync) {
				accumulator.value = updated as ACC;
				return EMPTY;
			}
			if (!isPromiseLike(updated)) {
				accumulator.value = updated;
				return EMPTY;
			}
			return Promise.resolve(updated).then((value) => {
				accumulator.value = value;
				return EMPTY;
			});
		}
		const fullToken = token ?? keyedValueToken(key);
		const keyedWindows = this.windowsFor(fullToken, key);
		const initial = this.spec.initialize(record.value);
		if (this.spec.accumulatorFunctionsAreSync) {
			this.start(keyedWindows, fullToken, smallKey, initial as ACC);
			return EMPTY;
		}
		if (!isPromiseLike(initial)) {
			this.start(keyedWindows, fullToken, smallKey, initial);
			return EMPTY;
		}
		return Promise.resolve(initial).then((value) => {
			this.start(keyedWindows, fullToken, smallKey, value);
			return EMPTY;
		});
	}

	private start(
		keyedWindows: KeyedWindowState<K, ACC>,
		token: string,
		smallKey: number | undefined,
		value: ACC,
	): void {
		const accumulator = { end: Number.MAX_SAFE_INTEGER, value, fired: false };
		keyedWindows.windows.set(GLOBAL_WINDOW_START, accumulator);
		this.cache(token, smallKey, accumulator);
	}

	private cache(
		token: string,
		smallKey: number | undefined,
		accumulator: WindowAccumulator<ACC>,
	): void {
		if (smallKey === undefined) this.accumulators.set(token, accumulator);
		else this.smallKeyAccumulators[smallKey] = accumulator;
	}
}

/** Tumbling and sliding windows: fixed-size windows aligned to the epoch. */
class FixedWindowOperator<K, T, ACC, OUT> extends WindowOperator<
	K,
	T,
	ACC,
	OUT
> {
	private readonly maximumWindows: number;
	private smallIntegerWindowStates:
		| Array<KeyedWindowState<K, ACC> | undefined>
		| undefined;
	private smallIntegerSlidingWindowCaches:
		| Array<Array<WindowAccumulator<ACC> | undefined> | undefined>
		| undefined;
	private readonly slidingWindowCaches = new Map<
		string,
		Array<WindowAccumulator<ACC> | undefined>
	>();

	constructor(
		setup: WindowOperatorSetup<K, T, ACC, OUT>,
		private readonly assigner: FixedWindowAssigner,
	) {
		super(setup);
		this.maximumWindows =
			assigner.kind === "sliding"
				? Math.ceil(assigner.sizeMs / assigner.slideMs)
				: 1;
	}

	protected override onWatermarkAdvanced(): void {
		const smallIntegerWindowStates = this.smallIntegerWindowStates;
		const smallIntegerSlidingWindowCaches =
			this.smallIntegerSlidingWindowCaches;
		if (smallIntegerWindowStates || smallIntegerSlidingWindowCaches) {
			for (
				let smallKey = 0;
				smallKey < SMALL_INTEGER_WINDOW_STATE_CACHE_LIMIT;
				smallKey += 1
			) {
				if (
					(smallIntegerWindowStates?.[smallKey] ||
						smallIntegerSlidingWindowCaches?.[smallKey]) &&
					!this.state.has(keyedValueToken(smallKey))
				) {
					if (smallIntegerWindowStates) {
						smallIntegerWindowStates[smallKey] = undefined;
					}
					if (smallIntegerSlidingWindowCaches) {
						smallIntegerSlidingWindowCaches[smallKey] = undefined;
					}
				}
			}
		}
		for (const token of this.slidingWindowCaches.keys()) {
			if (!this.state.has(token)) this.slidingWindowCaches.delete(token);
		}
	}

	protected override onWindowStateRemoved(token: string): void {
		this.slidingWindowCaches.delete(token);
		if (!token.startsWith("number:")) return;
		const smallKey = smallIntegerKey(Number(token.slice("number:".length)));
		if (
			smallKey !== undefined &&
			smallKey < SMALL_INTEGER_WINDOW_STATE_CACHE_LIMIT
		) {
			if (this.smallIntegerWindowStates) {
				this.smallIntegerWindowStates[smallKey] = undefined;
			}
			if (this.smallIntegerSlidingWindowCaches) {
				this.smallIntegerSlidingWindowCaches[smallKey] = undefined;
			}
		}
	}

	protected override windowsFor(
		token: string,
		key: K | undefined,
		smallKey = smallIntegerKey(key),
	): KeyedWindowState<K, ACC> {
		if (
			smallKey === undefined ||
			smallKey >= SMALL_INTEGER_WINDOW_STATE_CACHE_LIMIT
		) {
			return super.windowsFor(token, key);
		}
		let smallIntegerWindowStates = this.smallIntegerWindowStates;
		const cached = smallIntegerWindowStates?.[smallKey];
		if (cached) return cached;
		const keyedWindows = super.windowsFor(token, key);
		if (!smallIntegerWindowStates) {
			smallIntegerWindowStates = new Array<
				KeyedWindowState<K, ACC> | undefined
			>(SMALL_INTEGER_WINDOW_STATE_CACHE_LIMIT);
			this.smallIntegerWindowStates = smallIntegerWindowStates;
		}
		smallIntegerWindowStates[smallKey] = keyedWindows;
		return keyedWindows;
	}

	protected addRecord(
		record: StreamRecord<T>,
		timestamp: number,
		key: K | undefined,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const smallKey = smallIntegerKey(key);
		const token = keyedValueToken(key);
		const keyedWindows = this.windowsFor(token, key, smallKey);
		if (this.assigner.kind === "cumulating") {
			return this.addToCumulatingWindows(
				record,
				timestamp,
				token,
				keyedWindows,
			);
		}
		if (this.assigner.kind === "sliding") {
			return this.addToSlidingWindows(
				record,
				timestamp,
				token,
				keyedWindows,
				smallKey,
			);
		}
		// Tumbling windows hold one window per record, so skip the list.
		const { sizeMs, offsetMs } = this.assigner;
		const start = tumblingWindowStart(timestamp, sizeMs, offsetMs);
		const end = checkedWindowEnd(start, sizeMs);
		if (!this.isLive(end)) {
			return this.finishRecord(
				record,
				timestamp,
				token,
				keyedWindows,
				false,
				EMPTY,
				EMPTY,
			);
		}
		if (this.spec.accumulatorFunctionsAreSync) {
			const firing = this.addToWindowSync(
				record.value,
				token,
				keyedWindows,
				start,
				end,
			);
			return this.finishRecord(
				record,
				timestamp,
				token,
				keyedWindows,
				true,
				EMPTY,
				firing ? [firing] : EMPTY,
			);
		}
		const firing = this.addToWindow(
			record.value,
			token,
			keyedWindows,
			start,
			end,
		);
		if (isPromiseLike(firing)) {
			return Promise.resolve(firing).then((ready) =>
				this.finishRecord(
					record,
					timestamp,
					token,
					keyedWindows,
					true,
					EMPTY,
					ready ? [ready] : EMPTY,
				),
			);
		}
		return this.finishRecord(
			record,
			timestamp,
			token,
			keyedWindows,
			true,
			EMPTY,
			firing ? [firing] : EMPTY,
		);
	}

	private addToCumulatingWindows(
		record: StreamRecord<T>,
		timestamp: number,
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const windows = cumulatingWindowsFor(timestamp, this.assigner);
		if (!this.spec.accumulatorFunctionsAreSync) {
			return this.addToCumulatingWindowsAsync(
				record,
				timestamp,
				token,
				keyedWindows,
				windows,
			);
		}
		let accepted = false;
		const firings: WindowFiring<K, ACC>[] = [];
		for (const { start, end } of windows) {
			if (!this.isLive(end)) continue;
			accepted = true;
			const firing = this.addToWindowSync(
				record.value,
				token,
				keyedWindows,
				start,
				end,
			);
			if (firing) firings.push(firing);
		}
		return this.finishRecord(
			record,
			timestamp,
			token,
			keyedWindows,
			accepted,
			EMPTY,
			firings,
		);
	}

	private async addToCumulatingWindowsAsync(
		record: StreamRecord<T>,
		timestamp: number,
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
		windows: readonly TimeWindow[],
	): Promise<readonly StreamElement<OUT>[]> {
		let accepted = false;
		const firings: WindowFiring<K, ACC>[] = [];
		for (const { start, end } of windows) {
			if (!this.isLive(end)) continue;
			accepted = true;
			const firing = await this.addToWindow(
				record.value,
				token,
				keyedWindows,
				start,
				end,
			);
			if (firing) firings.push(firing);
		}
		return this.finishRecord(
			record,
			timestamp,
			token,
			keyedWindows,
			accepted,
			EMPTY,
			firings,
		);
	}

	/** Adds a record to its sliding windows without allocating a window list. */
	private addToSlidingWindows(
		record: StreamRecord<T>,
		timestamp: number,
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
		smallKey: number | undefined,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		if (this.spec.accumulatorFunctionsAreSync) {
			return this.addToSlidingWindowsSync(
				record,
				timestamp,
				token,
				keyedWindows,
				smallKey,
			);
		}
		const { sizeMs, slideMs, offsetMs } = this.assigner as FixedWindowAssigner;
		let start = tumblingWindowStart(timestamp, slideMs, offsetMs);
		let accepted = false;
		let firings: WindowFiring<K, ACC>[] | undefined;
		for (let index = 0; index < this.maximumWindows; index += 1) {
			const end = checkedWindowEnd(start, sizeMs);
			if (end <= timestamp) break;
			if (this.isLive(end)) {
				accepted = true;
				const firing = this.addToWindow(
					record.value,
					token,
					keyedWindows,
					start,
					end,
				);
				if (isPromiseLike(firing)) {
					if (firings === undefined) firings = [];
					const update = {
						record,
						timestamp,
						token,
						keyedWindows,
						windows: fixedWindowsFor(timestamp, this.assigner),
						accepted,
						firings,
					};
					const nextIndex = index + 1;
					return Promise.resolve(firing).then((ready) => {
						if (ready) update.firings.push(ready);
						return this.addToWindows(update, nextIndex);
					});
				}
				if (firing) {
					if (firings === undefined) firings = [];
					firings.push(firing);
				}
			}
			const nextStart = start - slideMs;
			if (!Number.isSafeInteger(nextStart)) break;
			start = nextStart;
		}
		return this.finishRecord(
			record,
			timestamp,
			token,
			keyedWindows,
			accepted,
			EMPTY,
			firings ?? EMPTY,
		);
	}

	/** Folds a synchronous reducer into sliding windows without thenable checks. */
	private addToSlidingWindowsSync(
		record: StreamRecord<T>,
		timestamp: number,
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
		smallKey: number | undefined,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const { sizeMs, slideMs, offsetMs } = this.assigner;
		let start = tumblingWindowStart(timestamp, slideMs, offsetMs);
		if (
			this.currentWatermark === Number.NEGATIVE_INFINITY &&
			this.spec.latenessMs === 0 &&
			!this.hasSeenWatermark
		) {
			const span = (this.maximumWindows - 1) * slideMs;
			const earliestStart = start - span;
			const earliestEnd = earliestStart + sizeMs;
			if (
				Number.isSafeInteger(span) &&
				Number.isSafeInteger(earliestStart) &&
				Number.isSafeInteger(start + sizeMs) &&
				Number.isSafeInteger(earliestEnd - 1)
			) {
				return this.addToSlidingWindowsBeforeWatermarkSync(
					record,
					timestamp,
					token,
					keyedWindows,
					smallKey,
					start,
				);
			}
		}
		const cache = this.slidingWindowCacheFor(token, smallKey);
		let cacheSlot = 0;
		if (cache) {
			cacheSlot = Math.floor(start / slideMs) % this.maximumWindows;
			if (cacheSlot < 0) cacheSlot += this.maximumWindows;
		}
		let accepted = false;
		let firings: WindowFiring<K, ACC>[] | undefined;
		for (let index = 0; index < this.maximumWindows; index += 1) {
			const end = checkedWindowEnd(start, sizeMs);
			if (end <= timestamp) break;
			if (this.isLive(end)) {
				accepted = true;
				const firing = this.addToWindowSync(
					record.value,
					token,
					keyedWindows,
					start,
					end,
					cache,
					cacheSlot,
				);
				if (firing) {
					if (firings === undefined) firings = [];
					firings.push(firing);
				}
			}
			const nextStart = start - slideMs;
			if (!Number.isSafeInteger(nextStart)) break;
			start = nextStart;
			if (cache && --cacheSlot < 0) {
				cacheSlot = this.maximumWindows - 1;
			}
		}
		return this.finishRecord(
			record,
			timestamp,
			token,
			keyedWindows,
			accepted,
			EMPTY,
			firings ?? EMPTY,
		);
	}

	/** Folds windows before the first watermark without per-window time checks. */
	private addToSlidingWindowsBeforeWatermarkSync(
		record: StreamRecord<T>,
		timestamp: number,
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
		smallKey: number | undefined,
		firstStart: number,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const { sizeMs, slideMs } = this.assigner;
		const cache = this.slidingWindowCacheFor(token, smallKey);
		let start = firstStart;
		let cacheSlot = 0;
		if (cache) {
			cacheSlot = Math.floor(start / slideMs) % this.maximumWindows;
			if (cacheSlot < 0) cacheSlot += this.maximumWindows;
		}
		for (let index = 0; index < this.maximumWindows; index += 1) {
			// Both ends of the range were checked before entering this loop.
			const end = start + sizeMs;
			if (end <= timestamp) break;
			let accumulator = cache?.[cacheSlot];
			if (accumulator?.end === end) {
				accumulator.value = this.spec.addValue(
					accumulator.value,
					record.value,
				) as ACC;
				accumulator.fired = false;
			} else {
				const previous = keyedWindows.windows.get(start);
				const value = previous
					? (this.spec.addValue(previous.value, record.value) as ACC)
					: (this.spec.initialize(record.value) as ACC);
				if (previous && previous.end === end) {
					previous.value = value;
					previous.fired = false;
					accumulator = previous;
				} else {
					accumulator = { end, value, fired: false };
					keyedWindows.windows.set(start, accumulator);
				}
				if (cache) cache[cacheSlot] = accumulator;
			}
			start -= slideMs;
			if (cache && --cacheSlot < 0) {
				cacheSlot = this.maximumWindows - 1;
			}
		}
		return EMPTY;
	}

	/** Adds the record to `update.windows[index..]` in order. */
	private addToWindows(
		update: FixedWindowUpdate<K, T, ACC>,
		index = 0,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const { record, token, keyedWindows, windows } = update;
		for (; index < windows.length; index += 1) {
			const { start, end } = windows[index]!;
			if (!this.isLive(end)) continue;
			update.accepted = true;
			const firing = this.addToWindow(
				record.value,
				token,
				keyedWindows,
				start,
				end,
			);
			if (isPromiseLike(firing)) {
				const next = index + 1;
				return Promise.resolve(firing).then((ready) => {
					if (ready) update.firings.push(ready);
					return this.addToWindows(update, next);
				});
			}
			if (firing) update.firings.push(firing);
		}
		return this.finishRecord(
			record,
			update.timestamp,
			token,
			keyedWindows,
			update.accepted,
			EMPTY,
			update.firings,
		);
	}

	/** Folds `value` into one window; returns it if it must fire again. */
	private addToWindow(
		value: T,
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
		start: number,
		end: number,
	): MaybePromise<WindowFiring<K, ACC> | undefined> {
		const previous = keyedWindows.windows.get(start);
		const updated = previous
			? this.spec.addValue(previous.value, value)
			: this.spec.initialize(value);
		if (isPromiseLike(updated)) {
			return Promise.resolve(updated).then((ready) =>
				this.storeWindow(token, keyedWindows, start, end, previous, ready),
			);
		}
		return this.storeWindow(token, keyedWindows, start, end, previous, updated);
	}

	/** Adds one accumulator to a window when its reducer is declared synchronous. */
	private addToWindowSync(
		value: T,
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
		start: number,
		end: number,
		cache?: Array<WindowAccumulator<ACC> | undefined>,
		cacheSlot = 0,
	): WindowFiring<K, ACC> | undefined {
		const cached = cache?.[cacheSlot];
		const previous =
			cached?.end === end ? cached : keyedWindows.windows.get(start);
		const updated = previous
			? this.spec.addValue(previous.value, value)
			: this.spec.initialize(value);
		const firing = this.storeWindow(
			token,
			keyedWindows,
			start,
			end,
			previous,
			updated as ACC,
		);
		if (cache && cached?.end !== end) {
			cache[cacheSlot] =
				previous?.end === end ? previous : keyedWindows.windows.get(start);
		}
		return firing;
	}

	private slidingWindowCacheFor(
		token: string,
		smallKey: number | undefined,
	): Array<WindowAccumulator<ACC> | undefined> | undefined {
		if (
			this.maximumWindows < 2 ||
			this.maximumWindows > SLIDING_WINDOW_CACHE_WINDOW_LIMIT
		) {
			return undefined;
		}
		if (
			smallKey !== undefined &&
			smallKey < SMALL_INTEGER_WINDOW_STATE_CACHE_LIMIT
		) {
			let smallIntegerSlidingWindowCaches =
				this.smallIntegerSlidingWindowCaches;
			const cached = smallIntegerSlidingWindowCaches?.[smallKey];
			if (cached) return cached;
			if (!smallIntegerSlidingWindowCaches) {
				smallIntegerSlidingWindowCaches = new Array<
					Array<WindowAccumulator<ACC> | undefined> | undefined
				>(SMALL_INTEGER_WINDOW_STATE_CACHE_LIMIT);
				this.smallIntegerSlidingWindowCaches = smallIntegerSlidingWindowCaches;
			}
			const cache = new Array<WindowAccumulator<ACC> | undefined>(
				this.maximumWindows,
			);
			smallIntegerSlidingWindowCaches[smallKey] = cache;
			return cache;
		}
		let cache = this.slidingWindowCaches.get(token);
		if (cache) return cache;
		if (this.slidingWindowCaches.size >= SLIDING_WINDOW_CACHE_KEY_LIMIT) {
			return undefined;
		}
		cache = new Array<WindowAccumulator<ACC> | undefined>(this.maximumWindows);
		this.slidingWindowCaches.set(token, cache);
		return cache;
	}

	private storeWindow(
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
		start: number,
		end: number,
		previous: WindowAccumulator<ACC> | undefined,
		value: ACC,
	): WindowFiring<K, ACC> | undefined {
		const fired = this.hasWindowFired(end);
		if (previous && previous.end === end) {
			previous.value = value;
			previous.fired = fired;
		} else {
			if (previous && this.hasSeenWatermark) {
				this.deadlines.removeWindow(token, start, previous.end);
			}
			const accumulator = { end, value, fired };
			keyedWindows.windows.set(start, accumulator);
			if (this.hasSeenWatermark) {
				scheduleWindowDeadlines(
					this.deadlines,
					token,
					start,
					accumulator,
					this.spec.latenessMs,
				);
			}
		}
		return fired
			? { key: keyedWindows.key, window: { start, end }, value }
			: undefined;
	}
}

interface FixedWindowUpdate<K, T, ACC> {
	readonly record: StreamRecord<T>;
	readonly timestamp: number;
	readonly token: string;
	readonly keyedWindows: KeyedWindowState<K, ACC>;
	readonly windows: readonly TimeWindow[];
	accepted: boolean;
	readonly firings: WindowFiring<K, ACC>[];
}

interface SessionUpdate<K, T, ACC> {
	readonly record: StreamRecord<T>;
	readonly timestamp: number;
	readonly token: string;
	readonly keyedWindows: KeyedWindowState<K, ACC>;
	/** The record's own session, `[timestamp, timestamp + gap)`. */
	readonly incoming: TimeWindow;
	/** Live sessions of the key that connect to `incoming`. */
	readonly merged: readonly (readonly [number, WindowAccumulator<ACC>])[];
}

/** Session windows: each record's session merges with sessions it touches. */
class SessionWindowOperator<K, T, ACC, OUT> extends WindowOperator<
	K,
	T,
	ACC,
	OUT
> {
	constructor(
		setup: WindowOperatorSetup<K, T, ACC, OUT>,
		private readonly assigner: SessionWindowAssigner<T>,
	) {
		super(setup);
	}

	protected addRecord(
		record: StreamRecord<T>,
		timestamp: number,
		key: K | undefined,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const gap = this.assigner.gapForValue(record.value);
		return andThen(gap, (gapMs) =>
			this.addToSessions(record, timestamp, key, validateSessionGap(gapMs)),
		);
	}

	private addToSessions(
		record: StreamRecord<T>,
		timestamp: number,
		key: K | undefined,
		gapMs: number,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const token = keyedValueToken(key);
		const keyedWindows = this.windowsFor(token, key);
		const incoming = {
			start: timestamp,
			end: checkedWindowEnd(timestamp, gapMs),
		};
		if (
			this.spec.accumulatorFunctionsAreSync &&
			this.runtime.merge === undefined &&
			keyedWindows.windows.size === 1
		) {
			const only = keyedWindows.windows.entries().next().value as
				| [number, WindowAccumulator<ACC>]
				| undefined;
			if (only) {
				const [start, window] = only;
				if (
					start <= incoming.start &&
					this.isLive(window.end) &&
					sessionsConnect(start, window.end, incoming.start, incoming.end)
				) {
					return this.extendSingleSessionSync(
						record,
						timestamp,
						token,
						keyedWindows,
						incoming,
						start,
						window,
					);
				}
			}
		}
		const expired: TimeWindow[] = [];
		const merged: Array<[number, WindowAccumulator<ACC>]> = [];
		for (const [start, window] of keyedWindows.windows) {
			if (!this.isLive(window.end)) {
				expired.push({ start, end: window.end });
				keyedWindows.windows.delete(start);
				if (this.hasSeenWatermark) {
					this.deadlines.removeWindow(token, start, window.end);
				}
			} else if (
				sessionsConnect(start, window.end, incoming.start, incoming.end)
			) {
				merged.push([start, window]);
			}
		}
		const update = { record, timestamp, token, keyedWindows, incoming, merged };
		if (expired.length === 0) return this.mergeSessions(update, EMPTY);
		return this.clearWindows(keyedWindows.key, expired).then((cleared) =>
			this.mergeSessions(update, cleared),
		);
	}

	private extendSingleSessionSync(
		record: StreamRecord<T>,
		timestamp: number,
		token: string,
		keyedWindows: KeyedWindowState<K, ACC>,
		incoming: TimeWindow,
		start: number,
		window: WindowAccumulator<ACC>,
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const value = this.spec.addValue(window.value, record.value) as ACC;
		const previousEnd = window.end;
		const end = Math.max(previousEnd, incoming.end);
		const fired = this.hasWindowFired(end);
		window.end = end;
		window.value = value;
		window.fired = fired;
		if (end !== previousEnd && this.hasSeenWatermark) {
			this.deadlines.removeWindow(token, start, previousEnd);
			scheduleWindowDeadlines(
				this.deadlines,
				token,
				start,
				window,
				this.spec.latenessMs,
			);
		}
		const firing = fired
			? { key: keyedWindows.key, window: { start, end }, value }
			: undefined;
		return this.finishRecord(
			record,
			timestamp,
			token,
			keyedWindows,
			true,
			EMPTY,
			firing ? [firing] : EMPTY,
		);
	}

	private mergeSessions(
		update: SessionUpdate<K, T, ACC>,
		cleared: readonly StreamElement<OUT>[],
	): MaybePromise<readonly StreamElement<OUT>[]> {
		const { record, timestamp, token, keyedWindows, incoming, merged } = update;
		if (merged.length === 0 && !this.isLive(incoming.end)) {
			return this.finishRecord(
				record,
				timestamp,
				token,
				keyedWindows,
				false,
				cleared,
				EMPTY,
			);
		}
		if (
			this.spec.accumulatorFunctionsAreSync &&
			this.runtime.merge === undefined
		) {
			const initial = this.spec.initialize(record.value) as ACC;
			const value = this.combineSessions(update, initial) as ACC;
			const ready = this.storeSessionSync(update, value);
			return this.finishRecord(
				record,
				timestamp,
				token,
				keyedWindows,
				true,
				cleared,
				ready ? [ready] : EMPTY,
			);
		}
		const value = andThen(this.spec.initialize(record.value), (initial) =>
			this.combineSessions(update, initial),
		);
		const firing = andThen(value, (ready) => this.storeSession(update, ready));
		return andThen(firing, (ready) =>
			this.finishRecord(
				record,
				timestamp,
				token,
				keyedWindows,
				true,
				cleared,
				ready ? [ready] : EMPTY,
			),
		);
	}

	/** Folds the merged sessions and the record in start order. */
	private combineSessions(
		update: SessionUpdate<K, T, ACC>,
		initial: ACC,
	): MaybePromise<ACC> {
		if (update.merged.length === 0) return initial;
		if (update.merged.length === 1) {
			const [start, window] = update.merged[0]!;
			return start <= update.incoming.start
				? this.spec.addValue(window.value, update.record.value)
				: this.spec.mergeValues(initial, window.value);
		}
		const pieces = update.merged.map(([start, window]) => ({
			start,
			value: window.value,
			incoming: false,
		}));
		pieces.push({
			start: update.incoming.start,
			value: initial,
			incoming: true,
		});
		pieces.sort((left, right) => left.start - right.start);
		if (this.spec.accumulatorFunctionsAreSync) {
			let value = pieces[0]!.value;
			for (let index = 1; index < pieces.length; index += 1) {
				const piece = pieces[index]!;
				value = piece.incoming
					? (this.spec.addValue(value, update.record.value) as ACC)
					: (this.spec.mergeValues(value, piece.value) as ACC);
			}
			return value;
		}
		return foldInOrder(
			pieces,
			pieces[0]!.value,
			(value, piece) =>
				piece.incoming
					? this.spec.addValue(value, update.record.value)
					: this.spec.mergeValues(value, piece.value),
			1,
		);
	}

	private storeSession(
		update: SessionUpdate<K, T, ACC>,
		value: ACC,
	): MaybePromise<WindowFiring<K, ACC> | undefined> {
		const { keyedWindows, incoming, merged } = update;
		let start = incoming.start;
		let end = incoming.end;
		for (const [previousStart, window] of merged) {
			start = Math.min(start, previousStart);
			end = Math.max(end, window.end);
			keyedWindows.windows.delete(previousStart);
		}
		const window = { start, end };
		const runtime = this.runtime;
		if (runtime.merge === undefined) {
			return this.commitSession(update, window, value);
		}
		const sources = merged
			.map(([previousStart, previous]) => ({
				start: previousStart,
				end: previous.end,
			}))
			.sort((left, right) => left.start - right.start);
		return andThen(runtime.merge(keyedWindows.key, window, sources), () =>
			this.commitSession(update, window, value),
		);
	}

	/** Commits a session when its synchronous value runtime has no merge hook. */
	private storeSessionSync(
		update: SessionUpdate<K, T, ACC>,
		value: ACC,
	): WindowFiring<K, ACC> | undefined {
		const { keyedWindows, incoming, merged } = update;
		let start = incoming.start;
		let end = incoming.end;
		for (const [previousStart, window] of merged) {
			start = Math.min(start, previousStart);
			end = Math.max(end, window.end);
			keyedWindows.windows.delete(previousStart);
		}
		return this.commitSession(update, { start, end }, value);
	}

	private commitSession(
		update: SessionUpdate<K, T, ACC>,
		window: TimeWindow,
		value: ACC,
	): WindowFiring<K, ACC> | undefined {
		const { token, keyedWindows, merged } = update;
		const { start, end } = window;
		const only = merged.length === 1 ? merged[0] : undefined;
		const unchangedBounds = only?.[0] === start && only[1].end === end;
		const fired = this.hasWindowFired(end);
		const accumulator =
			unchangedBounds && only ? only[1] : { end, value, fired };
		accumulator.end = end;
		accumulator.value = value;
		accumulator.fired = fired;
		keyedWindows.windows.set(start, accumulator);
		if (!unchangedBounds && this.hasSeenWatermark) {
			for (const [previousStart, previous] of merged) {
				this.deadlines.removeWindow(token, previousStart, previous.end);
			}
			scheduleWindowDeadlines(
				this.deadlines,
				token,
				start,
				accumulator,
				this.spec.latenessMs,
			);
		}
		return fired ? { key: keyedWindows.key, window, value } : undefined;
	}

	private async clearWindows(
		key: K | undefined,
		windows: readonly TimeWindow[],
	): Promise<StreamElement<OUT>[]> {
		const outputs: StreamElement<OUT>[] = [];
		for (const window of windows) {
			const cleared = await this.runtime.clear(
				key,
				window,
				this.eventTimeWatermark,
			);
			for (const output of cleared) outputs.push(output);
		}
		return outputs;
	}
}

/** Continues with `next` at once when `value` is ready, else after it settles. */
function andThen<A, B>(
	value: MaybePromise<A>,
	next: (ready: A) => MaybePromise<B>,
): MaybePromise<B> {
	return isPromiseLike(value) ? Promise.resolve(value).then(next) : next(value);
}

/** Left fold that stays synchronous until a step returns a promise. */
function foldInOrder<A, B>(
	items: readonly B[],
	initial: A,
	step: (accumulator: A, item: B) => MaybePromise<A>,
	from: number,
): MaybePromise<A> {
	let accumulator = initial;
	for (let index = from; index < items.length; index += 1) {
		const next = step(accumulator, items[index]!);
		if (isPromiseLike(next)) {
			const resume = index + 1;
			return Promise.resolve(next).then((ready) =>
				foldInOrder(items, ready, step, resume),
			);
		}
		accumulator = next;
	}
	return accumulator;
}
