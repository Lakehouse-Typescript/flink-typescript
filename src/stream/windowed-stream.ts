import type {
	MaybePromise,
	SourceContext,
	StreamElement,
	OutputTag,
	TimeWindow,
} from "./types.js";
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
import { ProcessingTimeTimerScheduler } from "./processing-time.js";
import { keyedValueToken } from "./managed-state.js";
import {
	FLINK_KEY_GROUP_HASH_ALGORITHM,
	readRoutedKey,
	validateParallelism,
} from "./local-exchange.js";
import type { AggregateFunction } from "./aggregate-function.js";
import type { ProcessWindowFunction } from "./window-function.js";
import type { MetricGroup } from "./metrics.js";
import { subtaskMetricGroup } from "./metrics.js";
import {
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
	globalWindowOperator,
	isProcessingTimeWindowWatermark,
	mergeWindowElementBuffers,
	processingTimeWindowInput,
	recordElement,
	scheduleWindowDeadlines,
	sessionsConnect,
	tumblingWindowOperator,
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
		return this.runWindow(name, async (values) => {
			let result = values[0] as T;
			for (const value of values.slice(1)) {
				result = await reducer(result, value);
			}
			return result;
		});
	}

	aggregate<ACC, OUT>(
		aggregateFunction: AggregateFunction<T, ACC, OUT>,
		name = "Keyed Count Window Aggregate",
	): DataStream<OUT> {
		return this.runWindow(name, async (values) => {
			let accumulator = await aggregateFunction.createAccumulator();
			for (const value of values) {
				accumulator = await aggregateFunction.add(value, accumulator);
			}
			return await aggregateFunction.getResult(accumulator);
		});
	}

	private runWindow<OUT>(
		name: string,
		evaluate: (values: readonly T[]) => MaybePromise<OUT>,
	): DataStream<OUT> {
		const selector = this.selector;
		const parallelism = this.parallelism;
		const size = this.size;
		const slide = this.slide;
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
					(taskInput, subtaskIndex) =>
						(async function* () {
							const stateKey = checkpointStateKey(
								"operator",
								nodeId,
								subtaskIndex,
							);
							const restored = context.restoredState.get(stateKey);
							if (restored !== undefined && !(restored instanceof Map)) {
								throw new Error("Count window checkpoint state must be a map");
							}
							const state =
								restored === undefined
									? new Map<string, CountWindowAccumulator<K, T>>()
									: new Map(
											cloneCheckpointState(
												restored as Map<string, CountWindowAccumulator<K, T>>,
											),
										);
							const sizeCount = BigInt(size);
							const slideCount = BigInt(slide);

							for await (const element of taskInput) {
								if (isStreamCheckpointBarrier(element)) {
									yield withCheckpointState(
										element,
										stateKey,
										cloneCheckpointState(state),
									);
									continue;
								}
								if (isStreamControlElement(element)) {
									yield element;
									continue;
								}

								const routed = readRoutedKey<T, K>(element);
								const selected = routed.found
									? (routed.key as K)
									: selector(element.value);
								const key = isPromiseLike(selected) ? await selected : selected;
								const token = keyedValueToken(key);
								let accumulator = state.get(token);
								if (!accumulator) {
									accumulator = {
										key: cloneCheckpointState(key),
										count: 0n,
										nextWindowEnd: sizeCount,
										values: [],
									};
									state.set(token, accumulator);
								}
								accumulator.count += 1n;
								accumulator.values.push(element.value);
								if (accumulator.values.length > size) {
									accumulator.values.shift();
								}
								if (accumulator.count === accumulator.nextWindowEnd) {
									const value = await evaluate(accumulator.values);
									accumulator.nextWindowEnd += slideCount;
									yield recordElement({ ...element, value });
								}
							}
						})(),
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
			(restored, metricGroup, context, operatorId) =>
				createProcessWindowRuntime(
					processorOrName,
					isFactory,
					restored,
					(value) => [value],
					metricGroup,
					context.createStateValueStorage?.(
						operatorId,
						context.subtaskIndex,
						"window-global-state",
					),
					context.createStateValueStorage?.(
						operatorId,
						context.subtaskIndex,
						"window-local-state",
					),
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
			(restored, metricGroup, context, operatorId) =>
				createProcessWindowRuntime(
					processorOrFactory,
					isFactory,
					restored,
					windowElementValues,
					metricGroup,
					context.createStateValueStorage?.(
						operatorId,
						context.subtaskIndex,
						"window-global-state",
					),
					context.createStateValueStorage?.(
						operatorId,
						context.subtaskIndex,
						"window-local-state",
					),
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
			(restored, metricGroup, context, operatorId) =>
				createProcessWindowRuntime(
					processorOrName,
					isFactory,
					restored,
					async (value) => [await aggregateFunction.getResult(value)],
					metricGroup,
					context.createStateValueStorage?.(
						operatorId,
						context.subtaskIndex,
						"window-global-state",
					),
					context.createStateValueStorage?.(
						operatorId,
						context.subtaskIndex,
						"window-local-state",
					),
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
			context: SourceContext,
			operatorId: number,
		) => WindowRuntime<K, ACC, OUT>,
		synchronousCallbacks = false,
	): DataStream<OUT> {
		const selector = this.selector;
		const assigner = this.assigner;
		const latenessMs = this.latenessMs;
		const lateOutputTag = this.lateOutputTag;
		const timeDomain = this.timeDomain;
		const parallelism = this.parallelism;
		const selectorIsSynchronous =
			this.selector === undefined || this.selectorIsSynchronous;
		let nodeId = 0;
		const createRuntimeForNode = (
			restored: WindowFunctionState<K> | undefined,
			metricGroup: MetricGroup,
			context: SourceContext,
		) => createRuntime(restored, metricGroup, context, nodeId);
		nodeId = this.input.environment.addTransform<T, OUT>(
			this.input.nodeId,
			operatorName,
			(input, context) =>
				parallelKeyedOperator(
					input,
					context,
					nodeId,
					parallelism,
					selector!,
					(taskInput, subtaskIndex, metrics) =>
						assigner.kind === "global" && timeDomain === "event-time"
							? globalWindowOperator(
									taskInput,
									checkpointStateKey("operator", nodeId, subtaskIndex),
									context,
									subtaskIndex,
									selector,
									initialize,
									addValue,
									createRuntimeForNode,
									metrics,
									synchronousCallbacks,
									selectorIsSynchronous,
								)
							: assigner.kind === "tumbling" && timeDomain === "event-time"
								? tumblingWindowOperator(
										taskInput,
										checkpointStateKey("operator", nodeId, subtaskIndex),
										context,
										subtaskIndex,
										selector,
										assigner.sizeMs,
										assigner.offsetMs,
										latenessMs,
										lateOutputTag,
										initialize,
										addValue,
										createRuntimeForNode,
										metrics,
										synchronousCallbacks,
										selectorIsSynchronous,
									)
								: (async function* () {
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
											context,
											nodeId,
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
												: (restored?.currentWatermark ??
													Number.NEGATIVE_INFINITY);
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
										let operatorIterator:
											| AsyncIterator<StreamElement<T>>
											| undefined;
										let operatorInputDone = false;
										try {
											await runtime.open();
											opened = true;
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
											while (true) {
												const next = readStreamIteratorNext(operatorIterator);
												const result = isPromiseLike(next) ? await next : next;
												if (result.done) {
													operatorInputDone = true;
													break;
												}
												const element = result.value;
												if (isStreamCheckpointBarrier(element)) {
													const runtimeSnapshot = runtime.snapshot();
													yield withCheckpointState(element, stateKey, {
														version: 2,
														windows: cloneWindows(state),
														currentWatermark,
														...(runtimeSnapshot && {
															globalState: runtimeSnapshot.globalState,
															windowState: runtimeSnapshot.windowState,
														}),
													} satisfies WindowCheckpoint<K, ACC>);
													continue;
												}
												if (isStreamSideOutput(element)) {
													yield element;
													continue;
												}
												if (isStreamWatermark(element)) {
													if (
														timeDomain === "processing-time" &&
														!isProcessingTimeWindowWatermark(element)
													) {
														continue;
													}
													if (element.timestamp <= currentWatermark) {
														continue;
													}
													currentWatermark = element.timestamp;
													const ready: Array<{
														readonly key: K | undefined;
														readonly window: TimeWindow;
														readonly value: ACC;
													}> = [];
													const cleanup: Array<{
														readonly key: K | undefined;
														readonly window: TimeWindow;
													}> = [];
													if (assigner.kind === "global") {
														hasSeenWatermark = true;
													}
													if (!hasSeenWatermark) {
														for (const [token, activeWindows] of state) {
															for (const [
																start,
																activeWindow,
															] of activeWindows.windows) {
																const range = { start, end: activeWindow.end };
																if (
																	!activeWindow.fired &&
																	windowMaxTimestamp(activeWindow.end) <=
																		currentWatermark
																) {
																	ready.push({
																		key: activeWindows.key,
																		window: range,
																		value: activeWindow.value,
																	});
																	activeWindow.fired = true;
																}
																if (
																	windowCleanupTime(
																		activeWindow.end,
																		latenessMs,
																	) <= currentWatermark
																) {
																	cleanup.push({
																		key: activeWindows.key,
																		window: range,
																	});
																	activeWindows.windows.delete(start);
																} else {
																	scheduleWindowDeadlines(
																		deadlines,
																		token,
																		start,
																		activeWindow,
																		latenessMs,
																	);
																}
															}
															if (activeWindows.windows.size === 0) {
																state.delete(token);
															}
														}
														hasSeenWatermark = true;
													} else {
														while (true) {
															const deadline = deadlines.peek();
															if (
																!deadline ||
																deadline.timestamp > currentWatermark
															) {
																break;
															}
															deadlines.pop();
															const activeWindows = state.get(deadline.token)!;
															const activeWindow = activeWindows.windows.get(
																deadline.start,
															)!;
															const range = {
																start: deadline.start,
																end: activeWindow.end,
															};
															if (deadline.kind === "fire") {
																if (!activeWindow.fired) {
																	ready.push({
																		key: activeWindows.key,
																		window: range,
																		value: activeWindow.value,
																	});
																	activeWindow.fired = true;
																}
															} else {
																cleanup.push({
																	key: activeWindows.key,
																	window: range,
																});
																activeWindows.windows.delete(deadline.start);
																deadlines.removeWindow(
																	deadline.token,
																	deadline.start,
																	activeWindow.end,
																);
																if (activeWindows.windows.size === 0) {
																	state.delete(deadline.token);
																}
															}
														}
													}
													ready.sort(
														(left, right) =>
															left.window.end - right.window.end ||
															left.window.start - right.window.start,
													);
													for (const item of ready) {
														yield* await runtime.fire(
															item.key,
															item.window,
															item.value,
															currentWatermark,
														);
													}
													for (const item of cleanup) {
														yield* await runtime.clear(
															item.key,
															item.window,
															currentWatermark,
														);
													}
													timerScheduler?.update();
													yield element;
													continue;
												}
												if (isStreamWatermarkStatus(element)) {
													yield element;
													continue;
												}

												const timestamp =
													assigner.kind === "global"
														? 0
														: timeDomain === "processing-time"
															? Date.now()
															: element.timestamp;
												if (timestamp === undefined) {
													throw new Error(
														"Event-time windows require timestamps; " +
															"call assignTimestampsAndWatermarks first",
													);
												}
												assertEventTimestamp(timestamp);
												const routed = readRoutedKey<T, K>(element);
												const selected =
													selector === undefined
														? undefined
														: routed.found
															? (routed.key as K)
															: selector(element.value);
												const key = isPromiseLike(selected)
													? await selected
													: selected;
												const token = keyedValueToken(key);
												let keyedWindows = state.get(token);
												if (!keyedWindows) {
													keyedWindows = {
														key: cloneCheckpointState(key),
														windows: new Map<number, WindowAccumulator<ACC>>(),
													};
													state.set(token, keyedWindows);
												}
												if (assigner.kind === "global") {
													const start = Number.MIN_SAFE_INTEGER;
													const previous = keyedWindows.windows.get(start);
													const updated = previous
														? addValue(previous.value, element.value)
														: initialize(element.value);
													const value = isPromiseLike(updated)
														? await updated
														: updated;
													if (previous) {
														previous.value = value;
													} else {
														keyedWindows.windows.set(start, {
															end: Number.MAX_SAFE_INTEGER,
															value,
															fired: false,
														});
													}
													continue;
												}
												if (assigner.kind === "tumbling") {
													const start = tumblingWindowStart(
														timestamp,
														assigner.sizeMs,
														assigner.offsetMs,
													);
													const end = checkedWindowEnd(start, assigner.sizeMs);
													const accepted =
														windowCleanupTime(end, latenessMs) >
														currentWatermark;
													if (accepted) {
														const previous = keyedWindows.windows.get(start);
														const updated = previous
															? addValue(previous.value, element.value)
															: initialize(element.value);
														const value = isPromiseLike(updated)
															? await updated
															: updated;
														const fired =
															windowMaxTimestamp(end) <= currentWatermark;
														if (previous && previous.end === end) {
															previous.value = value;
															previous.fired = fired;
														} else {
															if (previous && hasSeenWatermark) {
																deadlines.removeWindow(
																	token,
																	start,
																	previous.end,
																);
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
																currentWatermark,
															)) {
																yield output;
															}
														}
													} else if (timestamp <= currentWatermark) {
														if (lateOutputTag) {
															yield {
																kind: "side-output",
																tagId: lateOutputTag.id,
																value: element.value,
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
													const gapValue = assigner.gapForValue(element.value);
													const gap = validateSessionGap(
														isPromiseLike(gapValue) ? await gapValue : gapValue,
													);
													const incoming = {
														start: timestamp,
														end: checkedWindowEnd(timestamp, gap),
													};
													const merged: Array<
														[number, WindowAccumulator<ACC>]
													> = [];
													for (const [start, window] of keyedWindows.windows) {
														if (
															windowCleanupTime(window.end, latenessMs) <=
															currentWatermark
														) {
															discardedWindowOutputs.push(
																...(await runtime.clear(
																	keyedWindows.key,
																	{ start, end: window.end },
																	currentWatermark,
																)),
															);
															keyedWindows.windows.delete(start);
															if (hasSeenWatermark) {
																deadlines.removeWindow(
																	token,
																	start,
																	window.end,
																);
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
														const initial = initialize(element.value);
														pieces.push({
															start: incoming.start,
															value: isPromiseLike(initial)
																? await initial
																: initial,
															incoming: true,
														});
														pieces.sort(
															(left, right) => left.start - right.start,
														);
														const first = pieces[0]!;
														let value = first.value;
														for (const piece of pieces.slice(1)) {
															const combined = piece.incoming
																? addValue(value, element.value)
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
																.sort(
																	(left, right) => left.start - right.start,
																),
														);
														if (isPromiseLike(mergeResult)) await mergeResult;
														const unchangedBounds =
															merged.length === 1 &&
															merged[0]?.[0] === start &&
															merged[0]?.[1].end === end;
														const fired =
															windowMaxTimestamp(end) <= currentWatermark;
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
															windowCleanupTime(end, latenessMs) <=
															currentWatermark
														) {
															continue;
														}
														accepted = true;
														const previous = keyedWindows.windows.get(start);
														const updated = previous
															? addValue(previous.value, element.value)
															: initialize(element.value);
														const value = isPromiseLike(updated)
															? await updated
															: updated;
														const fired =
															windowMaxTimestamp(end) <= currentWatermark;
														if (previous && previous.end === end) {
															previous.value = value;
															previous.fired = fired;
														} else {
															if (previous && hasSeenWatermark) {
																deadlines.removeWindow(
																	token,
																	start,
																	previous.end,
																);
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
															value: element.value,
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
														currentWatermark,
													);
												}
												timerScheduler?.update();
											}
										} finally {
											if (!operatorInputDone)
												await operatorIterator?.return?.();
											timerScheduler?.close();
											if (opened) {
												await runtime.close();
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
		);
		this.input.environment.markNodeKeyedStateful(nodeId);
		return this.input.environment.stream<OUT>(nodeId);
	}
}
