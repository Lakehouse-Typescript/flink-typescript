import type {
	MaybePromise,
	StreamCheckpointBarrier,
	StreamElement,
	StreamRecord,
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
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
	isPromiseLike,
} from "./types.js";
import {
	cloneCheckpointState,
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import { closeUserFunction } from "./rich-functions.js";
import { ProcessingTimeTimerScheduler } from "./processing-time.js";
import { keyedValueToken } from "./managed-state.js";
import type { StateValueStorage } from "./managed-state.js";
import {
	FLINK_KEY_GROUP_HASH_ALGORITHM,
	readRoutedKeyOr,
	validateParallelism,
} from "./local-exchange.js";
import type { AggregateFunction } from "./aggregate-function.js";
import type { ProcessWindowFunction } from "./window-function.js";
import type { MetricGroup } from "./metrics.js";
import { subtaskMetricGroup } from "./metrics.js";
import {
	advanceWindowWatermark,
	appendWindowElement,
	assertEventTimestamp,
	bufferWindowElement,
	checkedWindowEnd,
	cloneWindows,
	createAggregateResultRuntime,
	createProcessWindowRuntime,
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
	windowMaxTimestamp,
	windowProcessName,
	windowReduceName,
	windowElementValues,
	WindowDeadlineQueue,
} from "./window-runtime.js";
import type {
	WindowAccumulator,
	WindowAssigner,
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

/**
 * Attaches checkpoint state that the caller already copied, so later operator
 * updates cannot reach it, without withCheckpointState's second clone.
 */
function withIsolatedCheckpointState(
	barrier: StreamCheckpointBarrier,
	key: string,
	state: unknown,
): StreamCheckpointBarrier {
	const states = new Map(barrier.states);
	states.set(key, state);
	return { ...barrier, states };
}

function smallIntegerKey(key: unknown): number | undefined {
	return typeof key === "number" &&
		Number.isSafeInteger(key) &&
		key >= 0 &&
		key < 4_096 &&
		!Object.is(key, -0)
		? key
		: undefined;
}

/**
 * Latest values of one key's count window. `head` marks the oldest value still
 * inside the window so appending is O(1) instead of Array#shift's O(size).
 */
class CountWindowBuffer<K, T> {
	head = 0;

	constructor(
		readonly key: K,
		public count: bigint,
		public nextWindowEnd: bigint,
		readonly values: T[],
	) {}

	/** Appends a value and keeps at most the latest `size` values. */
	push(value: T, size: number): void {
		this.values.push(value);
		if (this.values.length - this.head <= size) return;
		this.head += 1;
		// Compact once the dead prefix is a full window long, so each value is
		// moved at most once.
		if (this.head >= size) this.compact();
	}

	checkpoint(): CountWindowAccumulator<K, T> {
		this.compact();
		return {
			key: this.key,
			count: this.count,
			nextWindowEnd: this.nextWindowEnd,
			values: this.values,
		};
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
			),
		);
	}
	return state;
}

async function* runCountWindowTask<K, T, OUT>(
	input: AsyncIterable<StreamElement<T>>,
	restored: unknown,
	stateKey: string,
	selector: (value: T) => MaybePromise<K>,
	size: number,
	slide: number,
	evaluate: (values: readonly T[], start: number) => MaybePromise<OUT>,
): AsyncGenerator<StreamElement<OUT>> {
	const state = restoreCountWindows<K, T>(restored);
	const slideCount = BigInt(slide);
	for await (const element of input) {
		if (isStreamCheckpointBarrier(element)) {
			const checkpoint = new Map<string, CountWindowAccumulator<K, T>>();
			for (const [token, window] of state) {
				checkpoint.set(token, window.checkpoint());
			}
			// withCheckpointState clones the live values synchronously.
			yield withCheckpointState(element, stateKey, checkpoint);
			continue;
		}
		if (isStreamControlElement(element)) {
			yield element;
			continue;
		}
		const selected = readRoutedKeyOr(element, selector);
		const key = (isPromiseLike(selected) ? await selected : selected) as K;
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
			const value = await evaluate(window.values, window.head);
			window.nextWindowEnd += slideCount;
			yield recordElement({ ...element, value });
		}
	}
}

export class CountWindowedStream<K, T> {
	constructor(
		private readonly input: DataStream<T>,
		private readonly selector: (value: T) => MaybePromise<K>,
		private readonly size: number,
		private readonly slide: number,
		private parallelism = 1,
	) {
		validateCountWindow(size, slide);
		this.parallelism = validateParallelism(parallelism);
	}

	setParallelism(parallelism: number): this {
		this.parallelism = validateParallelism(parallelism);
		return this;
	}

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
		const { selector, parallelism, size, slide } = this;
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
							selector,
							size,
							slide,
							evaluate,
						);
					},
				),
			parallelism,
			false,
			(
				states,
				oldParallelism,
				newParallelism,
				_context,
				oldMaxParallelism,
				newMaxParallelism,
				oldHash,
				newHash,
			) =>
				rescaleKeyedCountWindowState<K, T>(
					states,
					oldParallelism,
					newParallelism,
					oldMaxParallelism ?? oldParallelism,
					newMaxParallelism ?? newParallelism,
					oldHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
					newHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
				),
			this.input.inputPartitioner,
			true,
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

export class TimeWindowedStream<K, T, PARALLELISM extends number = 1> {
	private latenessMs = 0;
	private lateOutputTag: OutputTag<T> | undefined;

	constructor(
		private readonly input: DataStream<T>,
		private readonly selector: ((value: T) => MaybePromise<K>) | undefined,
		private readonly sizeMs: number,
		private readonly offsetMs: number,
		private readonly assigner: WindowAssigner<T> = {
			kind: "tumbling",
			sizeMs,
			slideMs: sizeMs,
			offsetMs,
			descriptor: `tumbling:${sizeMs}:${offsetMs}`,
		},
		private parallelism = 1,
		private readonly timeDomain: WindowTimeDomain = "event-time",
		private readonly selectorIsSynchronous = false,
	) {}

	setParallelism<NEXT_PARALLELISM extends number>(
		parallelism: NEXT_PARALLELISM,
	): TimeWindowedStream<K, T, NEXT_PARALLELISM> {
		const validated = validateParallelism(parallelism);
		if (this.selector === undefined && validated > 1) {
			throw new Error("Global windows require parallelism 1");
		}
		this.parallelism = validated;
		return this as unknown as TimeWindowedStream<K, T, NEXT_PARALLELISM>;
	}

	allowedLateness(latenessMs: number): this {
		validateDuration(latenessMs, "Allowed lateness");
		if (this.timeDomain === "processing-time" && latenessMs > 0) {
			throw new Error("Processing-time windows do not use allowed lateness");
		}
		this.latenessMs = latenessMs;
		return this;
	}

	sideOutputLateData(tag: OutputTag<T>): this {
		if (this.timeDomain === "processing-time") {
			throw new Error("Processing-time windows do not produce late records");
		}
		this.lateOutputTag = tag;
		return this;
	}

	reduce(
		reducer: (previous: T, current: T) => MaybePromise<T>,
		name?: string,
	): DataStream<T>;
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
			(restored, metricGroup, createStateStorage) =>
				createProcessWindowRuntime(
					processorOrName,
					isFactory,
					restored,
					(value) => [value],
					metricGroup,
					createStateStorage("window-global-state"),
					createStateStorage("window-local-state"),
				),
		);
	}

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
			(restored, metricGroup, createStateStorage) =>
				createProcessWindowRuntime(
					processorOrFactory,
					isFactory,
					restored,
					windowElementValues,
					metricGroup,
					createStateStorage("window-global-state"),
					createStateStorage("window-local-state"),
				),
		);
	}

	aggregate<ACC, AGG_OUT>(
		aggregateFunction: AggregateFunction<T, ACC, AGG_OUT>,
		name?: string,
	): DataStream<AGG_OUT>;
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
			(restored, metricGroup, createStateStorage) =>
				createProcessWindowRuntime(
					processorOrName,
					isFactory,
					restored,
					async (value) => [await aggregateFunction.getResult(value)],
					metricGroup,
					createStateStorage("window-global-state"),
					createStateStorage("window-local-state"),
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
		) => WindowRuntime<K, ACC, OUT>,
		synchronousCallbacks = false,
	): DataStream<OUT> {
		const selector = this.selector;
		const keySelector: (value: T) => MaybePromise<K> =
			selector ?? (() => undefined as K);
		const assigner = this.assigner;
		const latenessMs = this.latenessMs;
		const lateOutputTag = this.lateOutputTag;
		const timeDomain = this.timeDomain;
		const parallelism = this.parallelism;
		const selectorIsSynchronous =
			this.selector === undefined || this.selectorIsSynchronous;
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
					keySelector,
					(taskInput, subtaskIndex, metrics) =>
						(async function* () {
							const stateKey = checkpointStateKey(
								"operator",
								nodeId,
								subtaskIndex,
							);
							const restoredValue = context.restoredState.get(stateKey);
							const restored =
								restoredValue === undefined
									? undefined
									: windowCheckpoint<K, ACC>(restoredValue);
							const state = cloneWindows<K, ACC>(restored?.windows);
							const globalAccumulators = new Map<
								string,
								WindowAccumulator<ACC>
							>();
							const integerGlobalAccumulators =
								assigner.kind === "global"
									? new Array<WindowAccumulator<ACC> | undefined>(4_096).fill(
											undefined,
										)
									: [];
							const rebuildGlobalAccumulatorCache = (): void => {
								globalAccumulators.clear();
								integerGlobalAccumulators.fill(undefined);
								for (const [token, keyedWindows] of state) {
									const accumulator = keyedWindows.windows.get(
										Number.MIN_SAFE_INTEGER,
									);
									if (!accumulator) continue;
									const integerKey = smallIntegerKey(keyedWindows.key);
									if (integerKey === undefined) {
										globalAccumulators.set(token, accumulator);
									} else {
										integerGlobalAccumulators[integerKey] = accumulator;
									}
								}
							};
							if (assigner.kind === "global") {
								rebuildGlobalAccumulatorCache();
							}
							const runtimeState =
								restored?.globalState !== undefined &&
								restored.windowState !== undefined
									? {
											globalState: restored.globalState,
											windowState: restored.windowState,
										}
									: undefined;
							const runtime = createRuntime(
								runtimeState,
								subtaskMetricGroup(context.metricGroup, subtaskIndex),
								// The node context is shared by in-process subtasks, so the
								// subtask index must come from the keyed operator.
								(storeName) =>
									context.createStateValueStorage?.(
										nodeId,
										subtaskIndex,
										storeName,
									),
							);
							const deadlines = new WindowDeadlineQueue();
							if (assigner.kind !== "global") {
								for (const [token, keyedWindows] of state) {
									for (const [start, window] of keyedWindows.windows) {
										scheduleWindowDeadlines(
											deadlines,
											token,
											start,
											window,
											latenessMs,
										);
									}
								}
							}
							let currentWatermark =
								timeDomain === "processing-time"
									? Number.NEGATIVE_INFINITY
									: (restored?.currentWatermark ?? Number.NEGATIVE_INFINITY);
							// Event-time watermark seen by window functions. For processing-time
							// windows it is the upstream watermark forwarded downstream; the
							// firing clock above is driven by processing-time timer ticks.
							let eventTimeWatermark =
								timeDomain === "processing-time"
									? Number.NEGATIVE_INFINITY
									: currentWatermark;
							let hasSeenWatermark =
								timeDomain === "processing-time" ||
								currentWatermark !== Number.NEGATIVE_INFINITY ||
								restored?.windows !== undefined;
							const timerScheduler =
								timeDomain === "processing-time"
									? new ProcessingTimeTimerScheduler(() => {
											const nextDeadline = deadlines.peek();
											return nextDeadline
												? nextDeadline.timestamp + 1
												: Number.POSITIVE_INFINITY;
										})
									: undefined;
							let opened = false;
							let failing = false;
							let operatorIterator: AsyncIterator<StreamElement<T>> | undefined;
							let fastNextRecordsOnly = false;
							let operatorInputDone = false;
							try {
								opened = true;
								await runtime.open();
								const operatorInput = timerScheduler
									? processingTimeWindowInput(
											taskInput,
											context.signal,
											timerScheduler,
											() => deadlines.peek() !== undefined,
											(element) =>
												"kind" in element
													? metrics.recordInput(element)
													: metrics.recordRecordInput(),
										)
									: eventTimeWindowInput(taskInput, (element) =>
											"kind" in element
												? metrics.recordInput(element)
												: metrics.recordRecordInput(),
										);
								operatorIterator = operatorInput[Symbol.asyncIterator]();
								const fastNext = (
									operatorIterator as StreamFastNextIterator<StreamElement<T>>
								)[STREAM_FAST_NEXT];
								while (true) {
									const fastElement = fastNext?.(context.signal);
									if (
										!fastNextRecordsOnly &&
										operatorIterator &&
										(
											operatorIterator as StreamFastNextIterator<
												StreamElement<T>
											>
										)[STREAM_FAST_NEXT_RECORDS_ONLY] === true
									) {
										fastNextRecordsOnly = true;
									}
									if (fastElement === STREAM_FAST_NEXT_DONE) {
										operatorInputDone = true;
										break;
									}
									const knownRecord =
										fastElement !== undefined && fastNextRecordsOnly;
									if (
										fastElement !== undefined &&
										fastNextRecordsOnly &&
										synchronousCallbacks &&
										selectorIsSynchronous
									) {
										const record = fastElement as StreamRecord<T>;
										if (assigner.kind === "global") {
											const key = readRoutedKeyOr(record, selector) as
												| K
												| undefined;
											const integerKey = smallIntegerKey(key);
											let token: string | undefined;
											const previous =
												integerKey === undefined
													? globalAccumulators.get(
															(token = keyedValueToken(key)),
														)
													: integerGlobalAccumulators[integerKey];
											let keyedWindows: KeyedWindowState<K, ACC> | undefined;
											if (!previous) {
												token ??= keyedValueToken(key);
												keyedWindows = state.get(token);
												if (!keyedWindows) {
													keyedWindows = {
														key: cloneCheckpointState(key),
														windows: new Map<number, WindowAccumulator<ACC>>(),
													};
													state.set(token, keyedWindows);
												}
											}
											const updated = previous
												? addValue(previous.value, record.value)
												: initialize(record.value);
											if (previous) {
												previous.value = updated as ACC;
											} else {
												const accumulator = {
													end: Number.MAX_SAFE_INTEGER,
													value: updated as ACC,
													fired: false,
												};
												keyedWindows!.windows.set(
													Number.MIN_SAFE_INTEGER,
													accumulator,
												);
												if (integerKey === undefined) {
													globalAccumulators.set(token!, accumulator);
												} else {
													integerGlobalAccumulators[integerKey] = accumulator;
												}
											}
											continue;
										}
										if (
											assigner.kind === "tumbling" &&
											timeDomain === "event-time" &&
											currentWatermark === Number.NEGATIVE_INFINITY &&
											!hasSeenWatermark
										) {
											const timestamp = record.timestamp;
											if (timestamp === undefined) {
												throw new Error(
													"Event-time windows require timestamps; " +
														"call assignTimestampsAndWatermarks first",
												);
											}
											assertEventTimestamp(timestamp);
											const key = readRoutedKeyOr(record, selector) as
												| K
												| undefined;
											const token = keyedValueToken(key);
											let keyedWindows = state.get(token);
											if (!keyedWindows) {
												keyedWindows = {
													key: cloneCheckpointState(key),
													windows: new Map<number, WindowAccumulator<ACC>>(),
												};
												state.set(token, keyedWindows);
											}
											const start = tumblingWindowStart(
												timestamp,
												assigner.sizeMs,
												assigner.offsetMs,
											);
											const end = checkedWindowEnd(start, assigner.sizeMs);
											const previous = keyedWindows.windows.get(start);
											const updated = previous
												? addValue(previous.value, record.value)
												: initialize(record.value);
											if (previous && previous.end === end) {
												previous.value = updated as ACC;
												previous.fired = false;
											} else {
												keyedWindows.windows.set(start, {
													end,
													value: updated as ACC,
													fired: false,
												});
											}
											continue;
										}
									}
									let element: StreamElement<T>;
									if (fastElement !== undefined) {
										element = fastElement;
									} else {
										const next = readStreamIteratorNext(operatorIterator);
										const result = isPromiseLike(next) ? await next : next;
										if (result.done) {
											operatorInputDone = true;
											break;
										}
										element = result.value;
									}
									if (!knownRecord && isStreamCheckpointBarrier(element)) {
										const runtimeSnapshot = runtime.snapshot();
										// Clone the windows once; the runtime snapshot is already a copy.
										yield withIsolatedCheckpointState(element, stateKey, {
											version: 2,
											windows: cloneCheckpointState(state),
											currentWatermark: eventTimeWatermark,
											...(runtimeSnapshot && {
												globalState: runtimeSnapshot.globalState,
												windowState: runtimeSnapshot.windowState,
											}),
										} satisfies WindowCheckpoint<K, ACC>);
										continue;
									}
									if (!knownRecord && isStreamSideOutput(element)) {
										yield element;
										continue;
									}
									if (!knownRecord && isStreamWatermark(element)) {
										const isTick =
											timeDomain === "processing-time" &&
											isProcessingTimeTick(element);
										if (timeDomain === "processing-time" && !isTick) {
											// Like Flink's WindowOperator, forward upstream watermarks.
											if (element.timestamp > eventTimeWatermark) {
												eventTimeWatermark = element.timestamp;
												yield element;
											}
											continue;
										}
										if (element.timestamp <= currentWatermark) {
											continue;
										}
										const previousGlobalStateSize =
											assigner.kind === "global" ? state.size : 0;
										currentWatermark = element.timestamp;
										if (!isTick) eventTimeWatermark = currentWatermark;
										if (assigner.kind === "global") {
											hasSeenWatermark = true;
										}
										const transition = advanceWindowWatermark(
											state,
											deadlines,
											runtime,
											currentWatermark,
											eventTimeWatermark,
											latenessMs,
											hasSeenWatermark,
										);
										const outputs = isPromiseLike(transition)
											? await transition
											: transition;
										hasSeenWatermark = true;
										if (
											assigner.kind === "global" &&
											state.size !== previousGlobalStateSize
										) {
											rebuildGlobalAccumulatorCache();
										}
										for (const output of outputs) yield output;
										if (!isTick) yield element;
										timerScheduler?.update();
										continue;
									}
									if (!knownRecord && isStreamWatermarkStatus(element)) {
										yield element;
										continue;
									}

									const record = element as StreamRecord<T>;
									const timestamp =
										assigner.kind === "global"
											? 0
											: timeDomain === "processing-time"
												? Date.now()
												: record.timestamp;
									if (timestamp === undefined) {
										throw new Error(
											"Event-time windows require timestamps; " +
												"call assignTimestampsAndWatermarks first",
										);
									}
									assertEventTimestamp(timestamp);
									const selected = readRoutedKeyOr(record, selector);
									const key = isPromiseLike(selected)
										? await selected
										: selected;
									if (assigner.kind === "global") {
										const integerKey = smallIntegerKey(key);
										let token: string | undefined;
										const previous =
											integerKey === undefined
												? globalAccumulators.get((token = keyedValueToken(key)))
												: integerGlobalAccumulators[integerKey];
										let keyedWindows: KeyedWindowState<K, ACC> | undefined;
										if (!previous) {
											token ??= keyedValueToken(key);
											keyedWindows = state.get(token);
											if (!keyedWindows) {
												keyedWindows = {
													key: cloneCheckpointState(key),
													windows: new Map<number, WindowAccumulator<ACC>>(),
												};
												state.set(token, keyedWindows);
											}
										}
										const updated = previous
											? addValue(previous.value, record.value)
											: initialize(record.value);
										const value = isPromiseLike(updated)
											? await updated
											: updated;
										if (previous) {
											previous.value = value;
										} else {
											const accumulator = {
												end: Number.MAX_SAFE_INTEGER,
												value,
												fired: false,
											};
											keyedWindows!.windows.set(
												Number.MIN_SAFE_INTEGER,
												accumulator,
											);
											if (integerKey === undefined) {
												globalAccumulators.set(token!, accumulator);
											} else {
												integerGlobalAccumulators[integerKey] = accumulator;
											}
										}
										continue;
									}
									const token = keyedValueToken(key);
									let keyedWindows = state.get(token);
									if (!keyedWindows) {
										keyedWindows = {
											key: cloneCheckpointState(key),
											windows: new Map<number, WindowAccumulator<ACC>>(),
										};
										state.set(token, keyedWindows);
									}
									if (assigner.kind === "tumbling") {
										const start = tumblingWindowStart(
											timestamp,
											assigner.sizeMs,
											assigner.offsetMs,
										);
										const end = checkedWindowEnd(start, assigner.sizeMs);
										const accepted =
											windowCleanupTime(end, latenessMs) > currentWatermark;
										if (accepted) {
											const previous = keyedWindows.windows.get(start);
											const updated = previous
												? addValue(previous.value, record.value)
												: initialize(record.value);
											const value = isPromiseLike(updated)
												? await updated
												: updated;
											const fired = windowMaxTimestamp(end) <= currentWatermark;
											if (previous && previous.end === end) {
												previous.value = value;
												previous.fired = fired;
											} else {
												if (previous && hasSeenWatermark) {
													deadlines.removeWindow(token, start, previous.end);
												}
												const accumulator = { end, value, fired };
												keyedWindows.windows.set(start, accumulator);
												if (hasSeenWatermark) {
													scheduleWindowDeadlines(
														deadlines,
														token,
														start,
														accumulator,
														latenessMs,
													);
												}
											}
											if (fired) {
												for (const output of await runtime.fire(
													keyedWindows.key,
													{ start, end },
													value,
													eventTimeWatermark,
												)) {
													yield output;
												}
											}
										} else if (timestamp <= currentWatermark) {
											if (lateOutputTag) {
												yield {
													kind: "side-output",
													tagId: lateOutputTag.id,
													value: record.value,
													timestamp,
												};
											} else {
												metrics.recordLateRecordDropped();
											}
										}
										if (keyedWindows.windows.size === 0) {
											state.delete(token);
										}
										timerScheduler?.update();
										continue;
									}
									const lateFirings: Array<{
										readonly key: K | undefined;
										readonly window: TimeWindow;
										readonly value: ACC;
									}> = [];
									const discardedWindowOutputs: StreamElement<OUT>[] = [];
									let accepted = false;
									if (assigner.kind === "session") {
										const gapValue = assigner.gapForValue(record.value);
										const gap = validateSessionGap(
											isPromiseLike(gapValue) ? await gapValue : gapValue,
										);
										const incoming = {
											start: timestamp,
											end: checkedWindowEnd(timestamp, gap),
										};
										const merged: Array<[number, WindowAccumulator<ACC>]> = [];
										for (const [start, window] of keyedWindows.windows) {
											if (
												windowCleanupTime(window.end, latenessMs) <=
												currentWatermark
											) {
												discardedWindowOutputs.push(
													...(await runtime.clear(
														keyedWindows.key,
														{ start, end: window.end },
														eventTimeWatermark,
													)),
												);
												keyedWindows.windows.delete(start);
												if (hasSeenWatermark) {
													deadlines.removeWindow(token, start, window.end);
												}
												continue;
											}
											if (
												sessionsConnect(
													start,
													window.end,
													incoming.start,
													incoming.end,
												)
											) {
												merged.push([start, window]);
											}
										}
										if (
											merged.length > 0 ||
											windowCleanupTime(incoming.end, latenessMs) >
												currentWatermark
										) {
											accepted = true;
											const pieces = merged.map(([start, window]) => ({
												start,
												value: window.value,
												incoming: false,
											}));
											const initial = initialize(record.value);
											pieces.push({
												start: incoming.start,
												value: isPromiseLike(initial) ? await initial : initial,
												incoming: true,
											});
											pieces.sort((left, right) => left.start - right.start);
											const first = pieces[0]!;
											let value = first.value;
											for (const piece of pieces.slice(1)) {
												const combined = piece.incoming
													? addValue(value, record.value)
													: mergeValues(value, piece.value);
												value = isPromiseLike(combined)
													? await combined
													: combined;
											}
											let start = incoming.start;
											let end = incoming.end;
											for (const [previousStart, window] of merged) {
												start = Math.min(start, previousStart);
												end = Math.max(end, window.end);
												keyedWindows.windows.delete(previousStart);
											}
											const range = { start, end };
											const mergeResult = runtime.merge(
												keyedWindows.key,
												range,
												merged
													.map(([previousStart, window]) => ({
														start: previousStart,
														end: window.end,
													}))
													.sort((left, right) => left.start - right.start),
											);
											if (isPromiseLike(mergeResult)) await mergeResult;
											const unchangedBounds =
												merged.length === 1 &&
												merged[0]?.[0] === start &&
												merged[0]?.[1].end === end;
											const fired = windowMaxTimestamp(end) <= currentWatermark;
											const accumulator = unchangedBounds
												? merged[0]![1]
												: { end, value, fired };
											accumulator.end = end;
											accumulator.value = value;
											accumulator.fired = fired;
											keyedWindows.windows.set(start, accumulator);
											if (!unchangedBounds && hasSeenWatermark) {
												for (const [previousStart, window] of merged) {
													deadlines.removeWindow(
														token,
														previousStart,
														window.end,
													);
												}
												scheduleWindowDeadlines(
													deadlines,
													token,
													start,
													accumulator,
													latenessMs,
												);
											}
											if (fired) {
												lateFirings.push({
													key: keyedWindows.key,
													window: range,
													value,
												});
											}
										}
									} else {
										for (const { start, end } of fixedWindowsFor(
											timestamp,
											assigner,
										)) {
											if (
												windowCleanupTime(end, latenessMs) <= currentWatermark
											) {
												continue;
											}
											accepted = true;
											const previous = keyedWindows.windows.get(start);
											const updated = previous
												? addValue(previous.value, record.value)
												: initialize(record.value);
											const value = isPromiseLike(updated)
												? await updated
												: updated;
											const fired = windowMaxTimestamp(end) <= currentWatermark;
											if (previous && previous.end === end) {
												previous.value = value;
												previous.fired = fired;
											} else {
												if (previous && hasSeenWatermark) {
													deadlines.removeWindow(token, start, previous.end);
												}
												const accumulator = { end, value, fired };
												keyedWindows.windows.set(start, accumulator);
												if (hasSeenWatermark) {
													scheduleWindowDeadlines(
														deadlines,
														token,
														start,
														accumulator,
														latenessMs,
													);
												}
											}
											if (fired) {
												lateFirings.push({
													key: keyedWindows.key,
													window: { start, end },
													value,
												});
											}
										}
									}

									if (keyedWindows.windows.size === 0) {
										state.delete(token);
									}
									if (!accepted && timestamp <= currentWatermark) {
										if (lateOutputTag) {
											yield {
												kind: "side-output",
												tagId: lateOutputTag.id,
												value: record.value,
												timestamp,
											};
										} else {
											metrics.recordLateRecordDropped();
										}
									}
									yield* discardedWindowOutputs;
									lateFirings.sort(
										(left, right) => left.window.end - right.window.end,
									);
									for (const item of lateFirings) {
										yield* await runtime.fire(
											item.key,
											item.window,
											item.value,
											eventTimeWatermark,
										);
									}
									timerScheduler?.update();
								}
							} catch (error) {
								failing = true;
								throw error;
							} finally {
								if (!operatorInputDone) await operatorIterator?.return?.();
								timerScheduler?.close();
								if (opened) {
									await closeUserFunction(() => runtime.close(), failing);
								}
							}
						})(),
					true,
					true,
				),
			parallelism,
			false,
			(
				states,
				oldParallelism,
				newParallelism,
				_context,
				oldMaxParallelism,
				newMaxParallelism,
				oldHash,
				newHash,
			) =>
				rescaleWindowState<K, ACC>(
					states,
					oldParallelism,
					newParallelism,
					timeDomain === "processing-time",
					oldMaxParallelism ?? oldParallelism,
					newMaxParallelism ?? newParallelism,
					oldHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
					newHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
				),
			this.input.inputPartitioner,
			true,
			undefined,
			undefined,
			undefined,
			false,
			"emit",
		);
		this.input.environment.markNodeKeyedStateful(nodeId);
		return this.input.environment.stream<OUT>(nodeId);
	}
}
