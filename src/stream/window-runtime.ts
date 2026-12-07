import {
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	withAbort,
	readStreamIteratorNext,
} from "./async-iterable.js";
import type { StreamFastNextIterator } from "./async-iterable.js";
import {
	isStreamCheckpointBarrier,
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
	isPromiseLike,
} from "./types.js";
import type {
	MaybePromise,
	OutputTag,
	SourceContext,
	StreamCheckpointBarrier,
	StreamElement,
	StreamRecord,
	StreamWatermark,
	TimeWindow,
} from "./types.js";
import {
	cloneCheckpointState,
	withCheckpointState,
} from "./checkpoint-storage.js";
import {
	isKeyedStateSnapshot,
	KeyedStateBackend,
	keyedValueToken,
} from "./managed-state.js";
import type { KeyedStateSnapshot } from "./managed-state.js";
import { ProcessingTimeTimerScheduler } from "./processing-time.js";
import type { AggregateFunction } from "./aggregate-function.js";
import type {
	ProcessWindowContext,
	ProcessWindowFunction,
} from "./window-function.js";
import { subtaskMetricGroup } from "./metrics.js";
import type { MetricGroup, OperatorIoMetrics } from "./metrics.js";
import { readRoutedKeyOr } from "./local-exchange.js";

export type KeyedComparableValue = number | string | bigint | Date;

export function recordElement<T>(record: StreamRecord<T>): StreamElement<T> {
	return record;
}

function watermarkElement(timestamp: number): StreamWatermark {
	return { kind: "watermark", timestamp };
}

export function eventTimeWindowInput<T>(
	input: AsyncIterable<StreamElement<T>>,
	onInput?: (element: StreamElement<T>) => void,
	onFastRecordInput?: () => void,
): AsyncIterable<StreamElement<T>> {
	return {
		[Symbol.asyncIterator]() {
			const iterator = input[Symbol.asyncIterator]();
			const upstreamFastNext = (
				iterator as AsyncIterator<StreamElement<T>> &
					StreamFastNextIterator<StreamElement<T>>
			)[STREAM_FAST_NEXT];
			let fastRecordsOnly = false;
			const terminalCheckpoints: StreamCheckpointBarrier[] = [];
			let sourceDone = false;
			let watermarkPending = true;
			let checkpointIndex = 0;
			let completed = false;
			const done = (value?: unknown): IteratorResult<StreamElement<T>> => ({
				value: value as StreamElement<T> | undefined,
				done: true,
			});
			const flush = (): IteratorResult<StreamElement<T>> => {
				if (watermarkPending) {
					watermarkPending = false;
					return {
						value: watermarkElement(Number.POSITIVE_INFINITY),
						done: false,
					};
				}
				if (checkpointIndex < terminalCheckpoints.length) {
					return {
						value: terminalCheckpoints[checkpointIndex++]!,
						done: false,
					};
				}
				completed = true;
				return done();
			};
			const closeInput = async (): Promise<void> => {
				try {
					await iterator.return?.();
				} catch {
					// Preserve the original stream result.
				}
			};
			const fail = (
				error: unknown,
			): Promise<IteratorResult<StreamElement<T>>> => {
				completed = true;
				return closeInput().then(() => {
					throw error;
				});
			};
			const consume = (
				result: IteratorResult<StreamElement<T>>,
			): IteratorResult<StreamElement<T>> | undefined => {
				if (result.done) {
					sourceDone = true;
					return flush();
				}
				const element = result.value;
				onInput?.(element);
				if (
					"kind" in element &&
					element.kind === "checkpoint" &&
					element.isTerminal
				) {
					terminalCheckpoints.push(element);
					return undefined;
				}
				return result;
			};
			const next = ():
				| IteratorResult<StreamElement<T>>
				| Promise<IteratorResult<StreamElement<T>>> => {
				if (completed) return done();
				if (sourceDone) return flush();
				try {
					while (true) {
						const result = readStreamIteratorNext(iterator);
						if (isPromiseLike(result)) {
							return Promise.resolve(result)
								.then((ready) => {
									const output = consume(ready);
									return output === undefined ? next() : output;
								})
								.catch(fail);
						}
						if (!result.done && !("kind" in result.value)) {
							onInput?.(result.value);
							return result;
						}
						const output = consume(result);
						if (output !== undefined) return output;
						if (sourceDone) return flush();
					}
				} catch (error) {
					return fail(error);
				}
			};
			const fastNext = (signal?: AbortSignal) => {
				if (completed) return STREAM_FAST_NEXT_DONE;
				if (sourceDone) {
					const output = flush();
					return output.done ? STREAM_FAST_NEXT_DONE : output.value!;
				}
				if (!upstreamFastNext) return undefined;
				try {
					while (true) {
						const element = upstreamFastNext(signal);
						if (
							!fastRecordsOnly &&
							(iterator as StreamFastNextIterator<StreamElement<T>>)[
								STREAM_FAST_NEXT_RECORDS_ONLY
							] === true
						) {
							fastRecordsOnly = true;
						}
						if (fastRecordsOnly) {
							if (element === STREAM_FAST_NEXT_DONE) {
								sourceDone = true;
								return undefined;
							}
							if (element === undefined) return undefined;
							if (onFastRecordInput) onFastRecordInput();
							else onInput?.(element);
							return element;
						}
						if (element === STREAM_FAST_NEXT_DONE) {
							sourceDone = true;
							const output = flush();
							return output.done ? STREAM_FAST_NEXT_DONE : output.value!;
						}
						if (element === undefined) return undefined;
						onInput?.(element);
						if (
							"kind" in element &&
							element.kind === "checkpoint" &&
							element.isTerminal
						) {
							terminalCheckpoints.push(element);
							continue;
						}
						return element;
					}
				} catch (error) {
					void fail(error).catch(() => {});
					throw error;
				}
			};
			return {
				next: next as AsyncIterator<StreamElement<T>>["next"],
				get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
					return fastRecordsOnly;
				},
				[STREAM_FAST_NEXT]: fastNext,
				async return(
					value?: unknown,
				): Promise<IteratorResult<StreamElement<T>>> {
					completed = true;
					await iterator.return?.();
					return done(value);
				},
				async throw(
					error?: unknown,
				): Promise<IteratorResult<StreamElement<T>>> {
					completed = true;
					await closeInput();
					throw error;
				},
			};
		},
	} as unknown as AsyncIterable<StreamElement<T>>;
}

export function tumblingWindowOperator<T, K, ACC, OUT>(
	input: AsyncIterable<StreamElement<T>>,
	stateKey: string,
	context: SourceContext,
	subtaskIndex: number | undefined,
	selector: ((value: T) => MaybePromise<K>) | undefined,
	sizeMs: number,
	offsetMs: number,
	latenessMs: number,
	lateOutputTag: OutputTag<T> | undefined,
	initialize: (value: T) => MaybePromise<ACC>,
	addValue: (previous: ACC, current: T) => MaybePromise<ACC>,
	createRuntime: (
		restored: WindowFunctionState<K> | undefined,
		metricGroup: MetricGroup,
		context: SourceContext,
	) => WindowRuntime<K, ACC, OUT>,
	metrics: OperatorIoMetrics,
	synchronousCallbacks = false,
	selectorIsSynchronous = false,
): AsyncIterable<StreamElement<OUT>> {
	return {
		[Symbol.asyncIterator]() {
			let started = false;
			let opened = false;
			let completed = false;
			let opening: void | Promise<void>;
			let iterator: AsyncIterator<StreamElement<T>> | undefined;
			let fastNext: StreamFastNextIterator<
				StreamElement<T>
			>[typeof STREAM_FAST_NEXT];
			let fastNextRecordsOnly = false;
			let state: Map<string, KeyedWindowState<K, ACC>>;
			let runtime: WindowRuntime<K, ACC, OUT>;
			let deadlines: WindowDeadlineQueue;
			let currentWatermark = Number.NEGATIVE_INFINITY;
			let hasSeenWatermark = false;
			let pendingOutputs: StreamElement<OUT>[] | undefined;
			let pendingIndex = 0;

			const done = (value?: unknown): IteratorResult<StreamElement<OUT>> => ({
				value: value as StreamElement<OUT> | undefined,
				done: true,
			});
			const yielded = (
				value: StreamElement<OUT>,
			): IteratorResult<StreamElement<OUT>> => ({ value, done: false });
			const takePending = (): StreamElement<OUT> | undefined => {
				if (!pendingOutputs) return undefined;
				const value = pendingOutputs[pendingIndex++];
				if (pendingIndex === pendingOutputs.length) {
					pendingOutputs = undefined;
					pendingIndex = 0;
				}
				return value;
			};
			const queueOutputs = (
				outputs: StreamElement<OUT>[] | undefined,
			): StreamElement<OUT> | undefined => {
				if (!outputs || outputs.length === 0) return undefined;
				pendingOutputs = outputs;
				pendingIndex = 0;
				return takePending();
			};
			const finish = async (returnInput: boolean): Promise<void> => {
				if (completed) return;
				completed = true;
				if (opening) {
					try {
						await opening;
					} catch {
						// Keep the original stream result.
					}
				}
				if (returnInput) await iterator?.return?.();
				if (opened) {
					opened = false;
					await runtime.close();
				}
			};
			const fail = (
				error: unknown,
			): Promise<IteratorResult<StreamElement<OUT>>> =>
				finish(true).then(() => {
					throw error;
				});
			const start = (): void | Promise<void> => {
				if (started) return opening;
				started = true;
				const restoredValue = context.restoredState.get(stateKey);
				const restored =
					restoredValue === undefined
						? undefined
						: windowCheckpoint<K, ACC>(restoredValue);
				state = cloneWindows<K, ACC>(restored?.windows);
				deadlines = new WindowDeadlineQueue();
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
				currentWatermark =
					restored?.currentWatermark ?? Number.NEGATIVE_INFINITY;
				hasSeenWatermark =
					currentWatermark !== Number.NEGATIVE_INFINITY ||
					restored?.windows !== undefined;
				const runtimeState =
					restored?.globalState !== undefined &&
					restored.windowState !== undefined
						? {
								globalState: restored.globalState,
								windowState: restored.windowState,
							}
						: undefined;
				runtime = createRuntime(
					runtimeState,
					subtaskMetricGroup(context.metricGroup, subtaskIndex),
					context,
				);
				const openedRuntime = runtime.open();
				if (isPromiseLike(openedRuntime)) {
					opening = Promise.resolve(openedRuntime)
						.then(async () => {
							opened = true;
							if (completed) {
								opened = false;
								await runtime.close();
								return;
							}
							iterator = eventTimeWindowInput(
								input,
								(element) =>
									"kind" in element
										? metrics.recordInput(element)
										: metrics.recordRecordInput(),
								() => metrics.recordRecordInput(),
							)[Symbol.asyncIterator]();
							fastNext = (iterator as StreamFastNextIterator<StreamElement<T>>)[
								STREAM_FAST_NEXT
							];
						})
						.finally(() => {
							opening = undefined;
						});
					return opening;
				}
				opened = true;
				iterator = eventTimeWindowInput(
					input,
					(element) =>
						"kind" in element
							? metrics.recordInput(element)
							: metrics.recordRecordInput(),
					() => metrics.recordRecordInput(),
				)[Symbol.asyncIterator]();
				fastNext = (iterator as StreamFastNextIterator<StreamElement<T>>)[
					STREAM_FAST_NEXT
				];
			};
			const storeWindowValue = (
				token: string,
				keyedWindows: KeyedWindowState<K, ACC>,
				previous: WindowAccumulator<ACC> | undefined,
				start: number,
				end: number,
				value: ACC,
			):
				| StreamElement<OUT>[]
				| undefined
				| PromiseLike<StreamElement<OUT>[] | undefined> => {
				const fired =
					currentWatermark !== Number.NEGATIVE_INFINITY &&
					windowMaxTimestamp(end) <= currentWatermark;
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
				if (!fired) return undefined;
				return runtime.fire(
					keyedWindows.key,
					{ start, end },
					value,
					currentWatermark,
				);
			};
			const updateRecord = (
				element: StreamRecord<T>,
				timestamp: number,
				key: K | undefined,
			):
				| StreamElement<OUT>[]
				| undefined
				| PromiseLike<StreamElement<OUT>[] | undefined> => {
				const token = keyedValueToken(key);
				let keyedWindows = state.get(token);
				if (!keyedWindows) {
					keyedWindows = {
						key: cloneCheckpointState(key),
						windows: new Map<number, WindowAccumulator<ACC>>(),
					};
					state.set(token, keyedWindows);
				}
				const start = tumblingWindowStart(timestamp, sizeMs, offsetMs);
				const end = checkedWindowEnd(start, sizeMs);
				if (
					currentWatermark !== Number.NEGATIVE_INFINITY &&
					windowCleanupTime(end, latenessMs) <= currentWatermark
				) {
					if (keyedWindows.windows.size === 0) state.delete(token);
					if (timestamp <= currentWatermark) {
						if (lateOutputTag) {
							return [
								{
									kind: "side-output",
									tagId: lateOutputTag.id,
									value: element.value,
									timestamp,
								} as StreamElement<OUT>,
							];
						}
						metrics.recordLateRecordDropped();
					}
					return undefined;
				}
				const previous = keyedWindows.windows.get(start);
				const updated = previous
					? addValue(previous.value, element.value)
					: initialize(element.value);
				return isPromiseLike(updated)
					? Promise.resolve(updated).then((value) =>
							storeWindowValue(
								token,
								keyedWindows!,
								previous,
								start,
								end,
								value,
							),
						)
					: storeWindowValue(
							token,
							keyedWindows,
							previous,
							start,
							end,
							updated,
						);
			};
			const processRecord = (
				element: StreamRecord<T>,
			):
				| StreamElement<OUT>[]
				| undefined
				| PromiseLike<StreamElement<OUT>[] | undefined> => {
				const timestamp = element.timestamp;
				if (timestamp === undefined) {
					throw new Error(
						"Event-time windows require timestamps; " +
							"call assignTimestampsAndWatermarks first",
					);
				}
				assertEventTimestamp(timestamp);
				const selected = readRoutedKeyOr(element, selector);
				return isPromiseLike(selected)
					? Promise.resolve(selected).then((key) =>
							updateRecord(element, timestamp, key),
						)
					: updateRecord(element, timestamp, selected);
			};
			const processWatermark = (
				element: Extract<StreamElement<T>, { kind: "watermark" }>,
			):
				| StreamElement<OUT>[]
				| PromiseLike<StreamElement<OUT>[]>
				| undefined => {
				if (element.timestamp <= currentWatermark) return undefined;
				currentWatermark = element.timestamp;
				const transition = advanceWindowWatermark(
					state,
					deadlines,
					runtime,
					element,
					currentWatermark,
					latenessMs,
					hasSeenWatermark,
				);
				if (isPromiseLike(transition)) {
					return Promise.resolve(transition).then((result) => {
						hasSeenWatermark = result.hasSeenWatermark;
						return result.outputs;
					});
				}
				hasSeenWatermark = transition.hasSeenWatermark;
				return transition.outputs;
			};
			const processElement = (
				element: StreamElement<T>,
			):
				| StreamElement<OUT>[]
				| undefined
				| PromiseLike<StreamElement<OUT>[] | undefined> => {
				if (isStreamCheckpointBarrier(element)) {
					const runtimeSnapshot = runtime.snapshot();
					return [
						withCheckpointState(element, stateKey, {
							version: 2,
							windows: cloneWindows(state),
							currentWatermark,
							...(runtimeSnapshot && {
								globalState: runtimeSnapshot.globalState,
								windowState: runtimeSnapshot.windowState,
							}),
						} satisfies WindowCheckpoint<K, ACC>),
					];
				}
				if (isStreamSideOutput(element)) {
					return [element as StreamElement<OUT>];
				}
				if (isStreamWatermark(element)) {
					return processWatermark(element);
				}
				if (isStreamWatermarkStatus(element)) {
					return [element as StreamElement<OUT>];
				}
				return processRecord(element as StreamRecord<T>);
			};
			const advance = ():
				| IteratorResult<StreamElement<OUT>>
				| Promise<IteratorResult<StreamElement<OUT>>> => {
				if (completed) return done();
				const pending = takePending();
				if (pending !== undefined) return yielded(pending);
				try {
					while (true) {
						const fastElement = fastNext?.(context.signal);
						if (
							!fastNextRecordsOnly &&
							iterator &&
							(iterator as StreamFastNextIterator<StreamElement<T>>)[
								STREAM_FAST_NEXT_RECORDS_ONLY
							] === true
						) {
							fastNextRecordsOnly = true;
						}
						if (fastElement === STREAM_FAST_NEXT_DONE) {
							return finish(false).then(() => done());
						}
						if (
							fastElement !== undefined &&
							fastNextRecordsOnly &&
							synchronousCallbacks &&
							selectorIsSynchronous &&
							currentWatermark === Number.NEGATIVE_INFINITY &&
							!hasSeenWatermark
						) {
							const record = fastElement as StreamRecord<T>;
							const timestamp = record.timestamp;
							if (timestamp === undefined) {
								throw new Error(
									"Event-time windows require timestamps; " +
										"call assignTimestampsAndWatermarks first",
								);
							}
							assertEventTimestamp(timestamp);
							const key = readRoutedKeyOr(record, selector) as K;
							const token = keyedValueToken(key);
							let keyedWindows = state.get(token);
							if (!keyedWindows) {
								keyedWindows = {
									key: cloneCheckpointState(key),
									windows: new Map<number, WindowAccumulator<ACC>>(),
								};
								state.set(token, keyedWindows);
							}
							const start = tumblingWindowStart(timestamp, sizeMs, offsetMs);
							const end = checkedWindowEnd(start, sizeMs);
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
						let element: StreamElement<T>;
						if (fastElement !== undefined) {
							element = fastElement;
						} else {
							const next = readStreamIteratorNext(iterator!);
							if (isPromiseLike(next)) {
								return Promise.resolve(next)
									.then((result) => {
										if (result.done) return finish(false).then(() => done());
										const processed = processElement(result.value);
										if (isPromiseLike(processed)) {
											return Promise.resolve(processed).then((outputs) => {
												const output = queueOutputs(outputs);
												return output === undefined
													? advance()
													: yielded(output);
											});
										}
										const output = queueOutputs(processed);
										return output === undefined ? advance() : yielded(output);
									})
									.catch(fail);
							}
							if (next.done) return finish(false).then(() => done());
							element = next.value;
						}
						if (
							(fastElement !== undefined && fastNextRecordsOnly) ||
							!("kind" in element)
						) {
							const record = element as StreamRecord<T>;
							const timestamp = record.timestamp;
							if (timestamp === undefined) {
								throw new Error(
									"Event-time windows require timestamps; " +
										"call assignTimestampsAndWatermarks first",
								);
							}
							assertEventTimestamp(timestamp);
							const selected = readRoutedKeyOr(record, selector);
							if (isPromiseLike(selected)) {
								return Promise.resolve(selected)
									.then((key) => updateRecord(record, timestamp, key))
									.then((outputs) => {
										const output = queueOutputs(outputs);
										return output === undefined ? advance() : yielded(output);
									})
									.catch(fail);
							}
							let processed:
								| StreamElement<OUT>[]
								| undefined
								| PromiseLike<StreamElement<OUT>[] | undefined>;
							if (
								currentWatermark === Number.NEGATIVE_INFINITY &&
								!hasSeenWatermark
							) {
								const key = selected;
								const token = keyedValueToken(key);
								let keyedWindows = state.get(token);
								if (!keyedWindows) {
									keyedWindows = {
										key: cloneCheckpointState(key),
										windows: new Map<number, WindowAccumulator<ACC>>(),
									};
									state.set(token, keyedWindows);
								}
								const start = tumblingWindowStart(timestamp, sizeMs, offsetMs);
								const end = checkedWindowEnd(start, sizeMs);
								const previous = keyedWindows.windows.get(start);
								const updated = previous
									? addValue(previous.value, record.value)
									: initialize(record.value);
								if (isPromiseLike(updated)) {
									processed = Promise.resolve(updated).then((value) =>
										storeWindowValue(
											token,
											keyedWindows!,
											previous,
											start,
											end,
											value,
										),
									);
								} else if (previous && previous.end === end) {
									previous.value = updated;
									previous.fired = false;
								} else {
									keyedWindows.windows.set(start, {
										end,
										value: updated,
										fired: false,
									});
								}
							} else {
								processed = updateRecord(record, timestamp, selected);
							}
							if (isPromiseLike(processed)) {
								return Promise.resolve(processed)
									.then((outputs) => {
										const output = queueOutputs(outputs);
										return output === undefined ? advance() : yielded(output);
									})
									.catch(fail);
							}
							const output = queueOutputs(processed);
							if (output !== undefined) return yielded(output);
							continue;
						}
						const processed = processElement(element);
						if (isPromiseLike(processed)) {
							return Promise.resolve(processed)
								.then((outputs) => {
									const output = queueOutputs(outputs);
									return output === undefined ? advance() : yielded(output);
								})
								.catch(fail);
						}
						const output = queueOutputs(processed);
						if (output !== undefined) return yielded(output);
					}
				} catch (error) {
					return fail(error);
				}
			};
			const next = ():
				| IteratorResult<StreamElement<OUT>>
				| Promise<IteratorResult<StreamElement<OUT>>> => {
				if (completed) return done();
				try {
					const openedInput = start();
					return isPromiseLike(openedInput)
						? Promise.resolve(openedInput).then(advance).catch(fail)
						: advance();
				} catch (error) {
					return fail(error);
				}
			};
			return {
				next: next as AsyncIterator<StreamElement<OUT>>["next"],
				async return(
					value?: unknown,
				): Promise<IteratorResult<StreamElement<OUT>>> {
					if (!started) {
						completed = true;
						return done(value);
					}
					await finish(true);
					return done(value);
				},
				async throw(
					error?: unknown,
				): Promise<IteratorResult<StreamElement<OUT>>> {
					if (!started) {
						completed = true;
						throw error;
					}
					await finish(true);
					throw error;
				},
			} as AsyncIterator<StreamElement<OUT>>;
		},
	} as unknown as AsyncIterable<StreamElement<OUT>>;
}

export function globalWindowOperator<T, K, ACC, OUT>(
	input: AsyncIterable<StreamElement<T>>,
	stateKey: string,
	context: SourceContext,
	subtaskIndex: number | undefined,
	selector: ((value: T) => MaybePromise<K>) | undefined,
	initialize: (value: T) => MaybePromise<ACC>,
	addValue: (previous: ACC, current: T) => MaybePromise<ACC>,
	createRuntime: (
		restored: WindowFunctionState<K> | undefined,
		metricGroup: MetricGroup,
		context: SourceContext,
	) => WindowRuntime<K, ACC, OUT>,
	metrics: OperatorIoMetrics,
	synchronousCallbacks = false,
	selectorIsSynchronous = false,
): AsyncIterable<StreamElement<OUT>> {
	return {
		[Symbol.asyncIterator]() {
			let started = false;
			let opened = false;
			let completed = false;
			let opening: void | Promise<void>;
			let iterator: AsyncIterator<StreamElement<T>> | undefined;
			let fastNext: StreamFastNextIterator<
				StreamElement<T>
			>[typeof STREAM_FAST_NEXT];
			let fastNextRecordsOnly = false;
			let state: Map<string, KeyedWindowState<K, ACC>>;
			let globalAccumulators: Map<string, WindowAccumulator<ACC>>;
			let integerAccumulators: (WindowAccumulator<ACC> | undefined)[];
			let runtime: WindowRuntime<K, ACC, OUT>;
			let currentWatermark = Number.NEGATIVE_INFINITY;

			const done = (value?: unknown): IteratorResult<StreamElement<OUT>> => ({
				value: value as StreamElement<OUT> | undefined,
				done: true,
			});
			const yielded = (
				value: StreamElement<OUT>,
			): IteratorResult<StreamElement<OUT>> => ({ value, done: false });
			const finish = async (returnInput: boolean): Promise<void> => {
				if (completed) return;
				completed = true;
				if (opening) {
					try {
						await opening;
					} catch {
						// Keep the original execution result.
					}
				}
				if (returnInput) await iterator?.return?.();
				if (opened) {
					opened = false;
					await runtime.close();
				}
			};
			const fail = (
				error: unknown,
			): Promise<IteratorResult<StreamElement<OUT>>> =>
				finish(true).then(() => {
					throw error;
				});
			const start = (): void | Promise<void> => {
				if (started) return opening;
				started = true;
				const restoredValue = context.restoredState.get(stateKey);
				const restored =
					restoredValue === undefined
						? undefined
						: windowCheckpoint<K, ACC>(restoredValue);
				state = cloneWindows<K, ACC>(restored?.windows);
				globalAccumulators = new Map();
				integerAccumulators = new Array<WindowAccumulator<ACC> | undefined>(
					4_096,
				).fill(undefined);
				for (const [token, keyedWindows] of state) {
					const accumulator = keyedWindows.windows.get(Number.MIN_SAFE_INTEGER);
					if (accumulator) {
						const key = keyedWindows.key;
						if (
							typeof key === "number" &&
							Number.isSafeInteger(key) &&
							key >= 0 &&
							key < 4_096 &&
							!Object.is(key, -0)
						) {
							integerAccumulators[key] = accumulator;
						} else {
							globalAccumulators.set(token, accumulator);
						}
					}
				}
				const runtimeState =
					restored?.globalState !== undefined &&
					restored.windowState !== undefined
						? {
								globalState: restored.globalState,
								windowState: restored.windowState,
							}
						: undefined;
				runtime = createRuntime(
					runtimeState,
					subtaskMetricGroup(context.metricGroup, subtaskIndex),
					context,
				);
				const openedRuntime = runtime.open();
				if (isPromiseLike(openedRuntime)) {
					opening = Promise.resolve(openedRuntime)
						.then(async () => {
							opened = true;
							if (completed) {
								opened = false;
								await runtime.close();
								return;
							}
							iterator = eventTimeWindowInput(
								input,
								(element) =>
									"kind" in element
										? metrics.recordInput(element)
										: metrics.recordRecordInput(),
								() => metrics.recordRecordInput(),
							)[Symbol.asyncIterator]();
							fastNext = (iterator as StreamFastNextIterator<StreamElement<T>>)[
								STREAM_FAST_NEXT
							];
						})
						.finally(() => {
							opening = undefined;
						});
					return opening;
				}
				opened = true;
				iterator = eventTimeWindowInput(
					input,
					(element) =>
						"kind" in element
							? metrics.recordInput(element)
							: metrics.recordRecordInput(),
					() => metrics.recordRecordInput(),
				)[Symbol.asyncIterator]();
				fastNext = (iterator as StreamFastNextIterator<StreamElement<T>>)[
					STREAM_FAST_NEXT
				];
			};
			const storeGlobalValue = (
				token: string | undefined,
				integerKey: number | undefined,
				keyedWindows: KeyedWindowState<K, ACC> | undefined,
				previous: WindowAccumulator<ACC> | undefined,
				value: ACC,
			): void => {
				if (previous) {
					previous.value = value;
				} else {
					const accumulator = {
						end: Number.MAX_SAFE_INTEGER,
						value,
						fired: false,
					};
					keyedWindows!.windows.set(Number.MIN_SAFE_INTEGER, accumulator);
					if (integerKey === undefined) {
						globalAccumulators.set(token!, accumulator);
					} else {
						integerAccumulators[integerKey] = accumulator;
					}
				}
			};
			const updateRecord = (
				element: StreamRecord<T>,
				key: K | undefined,
			): void | PromiseLike<void> => {
				const integerKey =
					typeof key === "number" &&
					Number.isSafeInteger(key) &&
					key >= 0 &&
					key < 4_096 &&
					!Object.is(key, -0)
						? key
						: undefined;
				let token: string | undefined;
				const previous =
					integerKey === undefined
						? globalAccumulators.get((token = keyedValueToken(key)))
						: integerAccumulators[integerKey];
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
					? addValue(previous.value, element.value)
					: initialize(element.value);
				if (isPromiseLike(updated)) {
					return Promise.resolve(updated).then((value) => {
						storeGlobalValue(token, integerKey, keyedWindows, previous, value);
					});
				}
				storeGlobalValue(token, integerKey, keyedWindows, previous, updated);
			};
			const processElement = (
				element: StreamElement<T>,
				knownRecord = false,
			):
				| StreamElement<OUT>
				| undefined
				| PromiseLike<StreamElement<OUT> | undefined> => {
				if (knownRecord || !("kind" in element)) {
					const record = element as StreamRecord<T>;
					const selected = readRoutedKeyOr(record, selector);
					if (isPromiseLike(selected)) {
						return Promise.resolve(selected)
							.then((key) => updateRecord(record, key))
							.then(() => undefined);
					}
					const key = selected;
					const integerKey =
						typeof key === "number" &&
						Number.isSafeInteger(key) &&
						key >= 0 &&
						key < 4_096 &&
						!Object.is(key, -0)
							? key
							: undefined;
					let token: string | undefined;
					const previous =
						integerKey === undefined
							? globalAccumulators.get((token = keyedValueToken(key)))
							: integerAccumulators[integerKey];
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
					if (isPromiseLike(updated)) {
						return Promise.resolve(updated)
							.then((value) => {
								storeGlobalValue(
									token,
									integerKey,
									keyedWindows,
									previous,
									value,
								);
							})
							.then(() => undefined);
					}
					if (previous) {
						previous.value = updated;
					} else {
						const accumulator = {
							end: Number.MAX_SAFE_INTEGER,
							value: updated,
							fired: false,
						};
						keyedWindows!.windows.set(Number.MIN_SAFE_INTEGER, accumulator);
						if (integerKey === undefined) {
							globalAccumulators.set(token!, accumulator);
						} else {
							integerAccumulators[integerKey] = accumulator;
						}
					}
					return undefined;
				}
				switch (element.kind) {
					case "checkpoint": {
						const runtimeSnapshot = runtime.snapshot();
						return withCheckpointState(element, stateKey, {
							version: 2,
							windows: cloneWindows(state),
							currentWatermark,
							...(runtimeSnapshot && {
								globalState: runtimeSnapshot.globalState,
								windowState: runtimeSnapshot.windowState,
							}),
						} satisfies WindowCheckpoint<K, ACC>);
					}
					case "side-output":
						return element;
					case "watermark":
						if (element.timestamp <= currentWatermark) return undefined;
						currentWatermark = element.timestamp;
						return element;
					case "watermark-status":
						return element;
				}
			};
			const advance = ():
				| IteratorResult<StreamElement<OUT>>
				| Promise<IteratorResult<StreamElement<OUT>>> => {
				if (completed) return done();
				try {
					while (true) {
						const fastElement = fastNext?.(context.signal);
						if (
							!fastNextRecordsOnly &&
							iterator &&
							(iterator as StreamFastNextIterator<StreamElement<T>>)[
								STREAM_FAST_NEXT_RECORDS_ONLY
							] === true
						) {
							fastNextRecordsOnly = true;
						}
						if (fastElement === STREAM_FAST_NEXT_DONE) {
							return finish(false).then(() => done());
						}
						if (
							fastElement !== undefined &&
							fastNextRecordsOnly &&
							synchronousCallbacks &&
							selectorIsSynchronous
						) {
							const record = fastElement as StreamRecord<T>;
							const key = readRoutedKeyOr(record, selector) as K;
							const integerKey =
								typeof key === "number" &&
								Number.isSafeInteger(key) &&
								key >= 0 &&
								key < 4_096 &&
								!Object.is(key, -0)
									? key
									: undefined;
							let token: string | undefined;
							const previous =
								integerKey === undefined
									? globalAccumulators.get((token = keyedValueToken(key)))
									: integerAccumulators[integerKey];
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
							storeGlobalValue(
								token,
								integerKey,
								keyedWindows,
								previous,
								updated as ACC,
							);
							continue;
						}
						if (fastElement !== undefined) {
							const output = processElement(fastElement, fastNextRecordsOnly);
							if (isPromiseLike(output)) {
								return Promise.resolve(output)
									.then((value) =>
										value === undefined ? advance() : yielded(value),
									)
									.catch(fail);
							}
							if (output !== undefined) return yielded(output);
							continue;
						}
						const next = readStreamIteratorNext(iterator!);
						if (isPromiseLike(next)) {
							return Promise.resolve(next)
								.then((result) => {
									if (result.done) return finish(false).then(() => done());
									const output = processElement(result.value);
									if (isPromiseLike(output)) {
										return Promise.resolve(output).then((value) =>
											value === undefined ? advance() : yielded(value),
										);
									}
									return output === undefined ? advance() : yielded(output);
								})
								.catch(fail);
						}
						if (next.done) return finish(false).then(() => done());
						const element = next.value;
						if (!("kind" in element)) {
							const record = element as StreamRecord<T>;
							const selected = readRoutedKeyOr(record, selector);
							if (isPromiseLike(selected)) {
								return Promise.resolve(selected)
									.then((key) => updateRecord(record, key))
									.then(advance)
									.catch(fail);
							}
							const key = selected;
							const integerKey =
								typeof key === "number" &&
								key >= 0 &&
								key < 4_096 &&
								Number.isInteger(key) &&
								(key !== 0 || !Object.is(key, -0))
									? key
									: undefined;
							let token: string | undefined;
							const previous =
								integerKey === undefined
									? globalAccumulators.get((token = keyedValueToken(key)))
									: integerAccumulators[integerKey];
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
							if (isPromiseLike(updated)) {
								return Promise.resolve(updated)
									.then((value) => {
										storeGlobalValue(
											token,
											integerKey,
											keyedWindows,
											previous,
											value,
										);
									})
									.then(advance)
									.catch(fail);
							}
							if (previous) {
								previous.value = updated;
							} else {
								const accumulator = {
									end: Number.MAX_SAFE_INTEGER,
									value: updated,
									fired: false,
								};
								keyedWindows!.windows.set(Number.MIN_SAFE_INTEGER, accumulator);
								if (integerKey === undefined) {
									globalAccumulators.set(token!, accumulator);
								} else {
									integerAccumulators[integerKey] = accumulator;
								}
							}
							continue;
						}
						const output = processElement(element);
						if (isPromiseLike(output)) {
							return Promise.resolve(output)
								.then((value) =>
									value === undefined ? advance() : yielded(value),
								)
								.catch(fail);
						}
						if (output !== undefined) return yielded(output);
					}
				} catch (error) {
					return fail(error);
				}
			};
			const next = ():
				| IteratorResult<StreamElement<OUT>>
				| Promise<IteratorResult<StreamElement<OUT>>> => {
				if (completed) return done();
				try {
					const openedInput = start();
					return isPromiseLike(openedInput)
						? Promise.resolve(openedInput).then(advance).catch(fail)
						: advance();
				} catch (error) {
					return fail(error);
				}
			};
			return {
				next: next as AsyncIterator<StreamElement<OUT>>["next"],
				async return(
					value?: unknown,
				): Promise<IteratorResult<StreamElement<OUT>>> {
					if (!started) {
						completed = true;
						return done(value);
					}
					await finish(true);
					return done(value);
				},
				async throw(
					error?: unknown,
				): Promise<IteratorResult<StreamElement<OUT>>> {
					if (!started) {
						completed = true;
						throw error;
					}
					await finish(true);
					throw error;
				},
			};
		},
	} as unknown as AsyncIterable<StreamElement<OUT>>;
}

export function timestampMilliseconds(value: number | Date): number {
	if (typeof value === "number") {
		assertEventTimestamp(value);
		return value;
	}
	const timestamp = value instanceof Date ? value.getTime() : value;
	assertEventTimestamp(timestamp);
	return timestamp;
}

function isWatermarkValue(value: unknown): value is number {
	return (
		typeof value === "number" &&
		!Number.isNaN(value) &&
		(Number.isSafeInteger(value) ||
			value === Number.POSITIVE_INFINITY ||
			value === Number.NEGATIVE_INFINITY)
	);
}

export function assertEventTimestamp(timestamp: number): void {
	if (
		timestamp >= -0x8000_0000 &&
		timestamp <= 0x7fff_ffff &&
		(timestamp | 0) === timestamp
	)
		return;
	if (!Number.isSafeInteger(timestamp)) {
		throw new RangeError("Stream timestamps must be safe integer milliseconds");
	}
}

interface FixedWindowAssigner {
	readonly kind: "tumbling" | "sliding";
	readonly sizeMs: number;
	readonly slideMs: number;
	readonly offsetMs: number;
	readonly descriptor: string;
}

interface SessionWindowAssigner<T> {
	readonly kind: "session";
	readonly gapForValue: (value: T) => MaybePromise<number>;
	readonly descriptor: string;
}

interface GlobalWindowAssigner {
	readonly kind: "global";
	readonly descriptor: "global";
}

export type WindowAssigner<T> =
	| FixedWindowAssigner
	| SessionWindowAssigner<T>
	| GlobalWindowAssigner;
export type WindowTimeDomain = "event-time" | "processing-time";

export interface WindowAccumulator<T> {
	end: number;
	value: T;
	fired: boolean;
}

export interface KeyedWindowState<K, T> {
	readonly key: K | undefined;
	readonly windows: Map<number, WindowAccumulator<T>>;
}

export interface WindowStateKey<K> {
	readonly key: K | undefined;
	readonly start: number;
	readonly end: number;
}

export interface WindowFunctionState<K> {
	readonly globalState: KeyedStateSnapshot<K | undefined>;
	readonly windowState: KeyedStateSnapshot<WindowStateKey<K>>;
}

export interface WindowCheckpoint<K, T> {
	readonly version: 2;
	readonly windows: Map<string, KeyedWindowState<K, T>>;
	readonly currentWatermark: number;
	readonly globalState?: KeyedStateSnapshot<K | undefined>;
	readonly windowState?: KeyedStateSnapshot<WindowStateKey<K>>;
}

export interface WindowRuntime<K, ACC, OUT> {
	readonly lazyDeadlines?: boolean;
	open(): MaybePromise<void>;
	fire(
		key: K | undefined,
		window: TimeWindow,
		value: ACC,
		currentWatermark: number,
	): Promise<StreamElement<OUT>[]>;
	clear(
		key: K | undefined,
		window: TimeWindow,
		currentWatermark: number,
	): Promise<StreamElement<OUT>[]>;
	merge(
		key: K | undefined,
		target: TimeWindow,
		sources: readonly TimeWindow[],
	): MaybePromise<void>;
	snapshot(): WindowFunctionState<K> | undefined;
	close(): MaybePromise<void>;
}

type WindowElementRope<T> =
	| { readonly kind: "value"; readonly value: T }
	| {
			readonly kind: "join";
			readonly left: WindowElementRope<T>;
			readonly right: WindowElementRope<T>;
	  };

export interface WindowElementBuffer<T> {
	readonly levels: readonly (WindowElementRope<T> | undefined)[];
	readonly length: number;
}

interface WindowDeadline {
	readonly kind: "fire" | "cleanup";
	readonly timestamp: number;
	readonly token: string;
	readonly start: number;
	readonly end: number;
	readonly sequence: number;
}

export class WindowDeadlineQueue {
	private readonly entries: WindowDeadline[] = [];
	private readonly indices = new Map<string, number>();
	private sequence = 0;

	push(entry: Omit<WindowDeadline, "sequence">): void {
		const scheduled = { ...entry, sequence: this.sequence++ };
		const key = windowDeadlineKey(scheduled);
		let index = this.entries.length;
		this.entries.push(scheduled);
		this.indices.set(key, index);
		while (index > 0) {
			const parent = Math.floor((index - 1) / 2);
			const parentEntry = this.entries[parent];
			if (compareWindowDeadlines(parentEntry!, scheduled) <= 0) {
				break;
			}
			this.entries[index] = parentEntry!;
			this.indices.set(windowDeadlineKey(parentEntry!), index);
			index = parent;
		}
		this.entries[index] = scheduled;
		this.indices.set(key, index);
	}

	peek(): WindowDeadline | undefined {
		return this.entries[0];
	}

	pop(): WindowDeadline {
		const first = this.entries[0]!;
		const last = this.entries.pop()!;
		this.indices.delete(windowDeadlineKey(first));
		if (this.entries.length === 0) {
			return first;
		}
		let index = 0;
		while (true) {
			const leftIndex = index * 2 + 1;
			const rightIndex = leftIndex + 1;
			const left = this.entries[leftIndex];
			const right = this.entries[rightIndex];
			if (!left) {
				break;
			}
			const childIndex =
				right && compareWindowDeadlines(right, left) < 0
					? rightIndex
					: leftIndex;
			const child = this.entries[childIndex]!;
			if (compareWindowDeadlines(last, child) <= 0) {
				break;
			}
			this.entries[index] = child;
			this.indices.set(windowDeadlineKey(child), index);
			index = childIndex;
		}
		this.entries[index] = last;
		this.indices.set(windowDeadlineKey(last), index);
		return first;
	}

	removeWindow(token: string, start: number, end: number): void {
		this.removeKey(windowDeadlineKey({ kind: "fire", token, start, end }));
		this.removeKey(windowDeadlineKey({ kind: "cleanup", token, start, end }));
	}

	private removeKey(key: string): void {
		const index = this.indices.get(key);
		if (index === undefined) {
			return;
		}
		const last = this.entries.pop()!;
		this.indices.delete(key);
		if (index === this.entries.length) {
			return;
		}
		this.entries[index] = last;
		this.indices.set(windowDeadlineKey(last), index);
		this.restoreHeap(index);
	}

	private restoreHeap(startIndex: number): void {
		let index = startIndex;
		const entry = this.entries[index]!;
		while (index > 0) {
			const parent = Math.floor((index - 1) / 2);
			const parentEntry = this.entries[parent]!;
			if (compareWindowDeadlines(parentEntry, entry) <= 0) {
				break;
			}
			this.entries[index] = parentEntry;
			this.indices.set(windowDeadlineKey(parentEntry), index);
			index = parent;
		}
		this.entries[index] = entry;
		this.indices.set(windowDeadlineKey(entry), index);
		while (true) {
			const leftIndex = index * 2 + 1;
			const rightIndex = leftIndex + 1;
			const left = this.entries[leftIndex];
			const right = this.entries[rightIndex];
			if (!left) {
				break;
			}
			const childIndex =
				right && compareWindowDeadlines(right, left) < 0
					? rightIndex
					: leftIndex;
			const child = this.entries[childIndex]!;
			const current = this.entries[index]!;
			if (compareWindowDeadlines(current, child) <= 0) {
				break;
			}
			this.entries[index] = child;
			this.indices.set(windowDeadlineKey(child), index);
			this.entries[childIndex] = current;
			this.indices.set(windowDeadlineKey(current), childIndex);
			index = childIndex;
		}
	}
}

export function advanceWindowWatermark<K, ACC, OUT>(
	state: Map<string, KeyedWindowState<K, ACC>>,
	deadlines: WindowDeadlineQueue,
	runtime: WindowRuntime<K, ACC, OUT>,
	element: StreamWatermark,
	currentWatermark: number,
	latenessMs: number,
	hasSeenWatermark: boolean,
):
	| {
			readonly hasSeenWatermark: true;
			readonly outputs: StreamElement<OUT>[];
	  }
	| PromiseLike<{
			readonly hasSeenWatermark: true;
			readonly outputs: StreamElement<OUT>[];
	  }> {
	const ready: Array<{
		readonly key: K | undefined;
		readonly window: TimeWindow;
		readonly value: ACC;
	}> = [];
	const cleanup: Array<{
		readonly key: K | undefined;
		readonly window: TimeWindow;
	}> = [];
	if (!hasSeenWatermark) {
		for (const [token, activeWindows] of state) {
			for (const [start, activeWindow] of activeWindows.windows) {
				const window = { start, end: activeWindow.end };
				if (
					!activeWindow.fired &&
					windowMaxTimestamp(activeWindow.end) <= currentWatermark
				) {
					ready.push({
						key: activeWindows.key,
						window,
						value: activeWindow.value,
					});
					activeWindow.fired = true;
				}
				if (
					windowCleanupTime(activeWindow.end, latenessMs) <= currentWatermark
				) {
					cleanup.push({ key: activeWindows.key, window });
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
			if (activeWindows.windows.size === 0) state.delete(token);
		}
	} else {
		while (true) {
			const deadline = deadlines.peek();
			if (!deadline || deadline.timestamp > currentWatermark) break;
			deadlines.pop();
			const activeWindows = state.get(deadline.token);
			const activeWindow = activeWindows?.windows.get(deadline.start);
			if (
				!activeWindows ||
				!activeWindow ||
				activeWindow.end !== deadline.end
			) {
				continue;
			}
			const window = { start: deadline.start, end: activeWindow.end };
			if (deadline.kind === "fire") {
				if (!activeWindow.fired) {
					ready.push({
						key: activeWindows.key,
						window,
						value: activeWindow.value,
					});
					activeWindow.fired = true;
				}
			} else {
				cleanup.push({ key: activeWindows.key, window });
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
	if (ready.length === 0 && cleanup.length === 0) {
		return { hasSeenWatermark: true, outputs: [element] };
	}
	ready.sort(
		(left, right) =>
			left.window.end - right.window.end ||
			left.window.start - right.window.start,
	);
	const fireAndClear = async (): Promise<{
		hasSeenWatermark: true;
		outputs: StreamElement<OUT>[];
	}> => {
		const outputs: StreamElement<OUT>[] = [];
		for (const item of ready) {
			outputs.push(
				...(await runtime.fire(
					item.key,
					item.window,
					item.value,
					currentWatermark,
				)),
			);
		}
		for (const item of cleanup) {
			outputs.push(
				...(await runtime.clear(item.key, item.window, currentWatermark)),
			);
		}
		outputs.push(element);
		return { hasSeenWatermark: true, outputs };
	};
	return fireAndClear();
}

const processingTimeWindowWatermarks = new WeakSet<object>();

export async function* processingTimeWindowInput<T>(
	input: AsyncIterable<StreamElement<T>>,
	signal: AbortSignal,
	timerScheduler: ProcessingTimeTimerScheduler,
	hasPendingDeadline: () => boolean,
	onInput?: (element: StreamElement<T>) => void,
): AsyncGenerator<StreamElement<T>, void, unknown> {
	const iterator = withAbort(input, signal)[Symbol.asyncIterator]();
	type InputEvent = {
		readonly kind: "input";
		readonly result: IteratorResult<StreamElement<T>>;
	};
	let nextInput: Promise<InputEvent> = Promise.resolve(iterator.next()).then(
		(result) => ({ kind: "input" as const, result }),
	);
	let nextTimer: Promise<{ readonly kind: "timer" }> | undefined;
	let inputCompleted = false;
	let finalWatermarkEmitted = false;
	let terminalCheckpoint: StreamElement<T> | undefined;

	try {
		while (true) {
			signal.throwIfAborted();
			if (inputCompleted && !hasPendingDeadline()) {
				if (!finalWatermarkEmitted) {
					const watermark = watermarkElement(Number.POSITIVE_INFINITY);
					processingTimeWindowWatermarks.add(watermark);
					finalWatermarkEmitted = true;
					yield watermark;
				}
				if (terminalCheckpoint) {
					const completion = await nextInput;
					if (completion && !completion.result.done) {
						throw new Error(
							"Stream emitted elements after its terminal checkpoint",
						);
					}
					yield terminalCheckpoint;
				}
				break;
			}
			if (!nextTimer) {
				nextTimer = timerScheduler.waitUntilDue().then(() => ({
					kind: "timer" as const,
				}));
			}
			const next = inputCompleted
				? await nextTimer
				: await Promise.race([nextInput, nextTimer]);
			if (next.kind === "timer") {
				nextTimer = undefined;
				const watermark = watermarkElement(Date.now() - 1);
				processingTimeWindowWatermarks.add(watermark);
				yield watermark;
				continue;
			}
			if (next.result.done) {
				inputCompleted = true;
				continue;
			}
			nextInput = Promise.resolve(iterator.next()).then((result) => ({
				kind: "input" as const,
				result,
			}));
			onInput?.(next.result.value);
			if (
				isStreamCheckpointBarrier(next.result.value) &&
				next.result.value.isTerminal
			) {
				terminalCheckpoint = next.result.value;
				inputCompleted = true;
				continue;
			}
			yield next.result.value;
		}
	} finally {
		timerScheduler.close();
		if (!inputCompleted) {
			await iterator.return?.();
		}
	}
}

export function isProcessingTimeWindowWatermark(
	element: StreamWatermark,
): boolean {
	return processingTimeWindowWatermarks.has(element);
}

function windowDeadlineKey(
	entry: Pick<WindowDeadline, "kind" | "token" | "start" | "end">,
): string {
	return JSON.stringify([entry.kind, entry.token, entry.start, entry.end]);
}

export function scheduleWindowDeadlines(
	queue: WindowDeadlineQueue,
	token: string,
	start: number,
	window: WindowAccumulator<unknown>,
	latenessMs: number,
): void {
	if (!window.fired) {
		queue.push({
			kind: "fire",
			timestamp: windowMaxTimestamp(window.end),
			token,
			start,
			end: window.end,
		});
	}
	queue.push({
		kind: "cleanup",
		timestamp: windowCleanupTime(window.end, latenessMs),
		token,
		start,
		end: window.end,
	});
}

function compareWindowDeadlines(
	left: WindowDeadline,
	right: WindowDeadline,
): number {
	return left.timestamp - right.timestamp || left.sequence - right.sequence;
}

export function sessionWindowAssigner<T>(
	gap: number | ((value: T) => MaybePromise<number>),
): SessionWindowAssigner<T> {
	if (typeof gap === "number") {
		validateSessionGap(gap);
		return {
			kind: "session",
			gapForValue: () => gap,
			descriptor: `session:${gap}`,
		};
	}
	return {
		kind: "session",
		gapForValue: gap,
		descriptor: "session:dynamic-gap",
	};
}

export function validateWindow(sizeMs: number, offsetMs: number): void {
	if (!Number.isSafeInteger(sizeMs) || sizeMs < 1) {
		throw new RangeError("Window size must be a positive safe integer");
	}
	if (!Number.isSafeInteger(offsetMs)) {
		throw new RangeError("Window offset must be a safe integer");
	}
}

export function validateCountWindow(size: number, slide: number): void {
	if (!Number.isSafeInteger(size) || size < 1) {
		throw new RangeError("Count window size must be a positive safe integer");
	}
	if (!Number.isSafeInteger(slide) || slide < 1) {
		throw new RangeError("Count window slide must be a positive safe integer");
	}
}

export function validateSlidingWindow(
	sizeMs: number,
	slideMs: number,
	offsetMs: number,
): void {
	validateWindow(sizeMs, offsetMs);
	if (!Number.isSafeInteger(slideMs) || slideMs < 1) {
		throw new RangeError("Window slide must be a positive safe integer");
	}
}

export function validateDuration(value: number, label: string): void {
	if (!Number.isSafeInteger(value) || value < 0) {
		throw new RangeError(`${label} must be a non-negative safe integer`);
	}
}

export function validateSessionGap(gapMs: number): number {
	if (!Number.isSafeInteger(gapMs) || gapMs < 1) {
		throw new RangeError("Session gap must be a positive safe integer");
	}
	return gapMs;
}

export function tumblingWindow(
	timestamp: number,
	sizeMs: number,
	offsetMs: number,
): { start: number; end: number } {
	const start = tumblingWindowStart(timestamp, sizeMs, offsetMs);
	return { start, end: checkedWindowEnd(start, sizeMs) };
}

export function tumblingWindowStart(
	timestamp: number,
	sizeMs: number,
	offsetMs: number,
): number {
	const distance = timestamp - offsetMs;
	if (Number.isSafeInteger(distance)) {
		const remainder = distance % sizeMs;
		const start = timestamp - (remainder < 0 ? remainder + sizeMs : remainder);
		if (Number.isSafeInteger(start)) return start;
	}
	const time = BigInt(timestamp);
	const size = BigInt(sizeMs);
	const offset = BigInt(offsetMs);
	const unnormalized = (time - offset) % size;
	const remainder = unnormalized < 0n ? unnormalized + size : unnormalized;
	const start = time - remainder;
	return safeWindowBoundary(start, "start");
}

export function checkedWindowEnd(start: number, sizeMs: number): number {
	const end = start + sizeMs;
	if (Number.isSafeInteger(end)) return end;
	return safeWindowBoundary(BigInt(start) + BigInt(sizeMs), "end");
}

export function windowMaxTimestamp(end: number): number {
	const timestamp = end - 1;
	if (Number.isSafeInteger(timestamp)) return timestamp;
	return safeWindowBoundary(BigInt(end) - 1n, "max timestamp");
}

export function windowCleanupTime(end: number, latenessMs: number): number {
	const cleanupTime = end - 1 + latenessMs;
	if (Number.isSafeInteger(cleanupTime)) return cleanupTime;
	return safeWindowBoundary(
		BigInt(end) - 1n + BigInt(latenessMs),
		"cleanup time",
	);
}

export function fixedWindowsFor(
	timestamp: number,
	assigner: FixedWindowAssigner,
): { readonly start: number; readonly end: number }[] {
	const latestStart = tumblingWindow(
		timestamp,
		assigner.slideMs,
		assigner.offsetMs,
	).start;
	const maximumWindows = Math.ceil(assigner.sizeMs / assigner.slideMs);
	const windows: { start: number; end: number }[] = [];
	for (let index = 0; index < maximumWindows; index += 1) {
		const offset = index * assigner.slideMs;
		const numericStart = latestStart - offset;
		if (Number.isSafeInteger(offset) && Number.isSafeInteger(numericStart)) {
			if (numericStart < Number.MIN_SAFE_INTEGER) break;
			windows.push({
				start: numericStart,
				end: checkedWindowEnd(numericStart, assigner.sizeMs),
			});
			continue;
		}
		const startValue =
			BigInt(latestStart) - BigInt(index) * BigInt(assigner.slideMs);
		if (startValue < BigInt(Number.MIN_SAFE_INTEGER)) {
			break;
		}
		const start = safeWindowBoundary(startValue, "start");
		const end = checkedWindowEnd(start, assigner.sizeMs);
		if (end <= timestamp) {
			break;
		}
		if (start <= timestamp) {
			windows.push({ start, end });
		}
	}
	return windows;
}

export function sessionsConnect(
	leftStart: number,
	leftEnd: number,
	rightStart: number,
	rightEnd: number,
): boolean {
	return leftStart < rightEnd && rightStart < leftEnd;
}

export function windowReduceName<T>(
	name: string | undefined,
	assigner: WindowAssigner<T>,
	latenessMs: number,
	lateOutputTag: string | undefined,
	timeDomain: WindowTimeDomain,
): string {
	const timeName =
		timeDomain === "processing-time" ? "Processing Time" : "Event Time";
	const defaultName =
		assigner.kind === "global"
			? `Global ${timeName} Window Reduce`
			: assigner.kind === "tumbling"
				? `Tumbling ${timeName} Window Reduce`
				: assigner.kind === "sliding"
					? `Sliding ${timeName} Window Reduce`
					: `Session ${timeName} Window Reduce`;
	const timeDomainDescription =
		timeDomain === "processing-time" ? "; time-domain=processing-time" : "";
	return `${name ?? defaultName} [${assigner.descriptor}${timeDomainDescription}; lateness=${latenessMs}; late-tag=${lateOutputTag ?? "none"}]`;
}

export function windowProcessName<T>(
	name: string | undefined,
	defaultName: string,
	assigner: WindowAssigner<T>,
	latenessMs: number,
	lateOutputTag: string | undefined,
	timeDomain: WindowTimeDomain,
): string {
	const processingDefaultName =
		timeDomain === "processing-time"
			? `Processing Time ${defaultName}`
			: defaultName;
	const timeDomainDescription =
		timeDomain === "processing-time" ? "; time-domain=processing-time" : "";
	return `${name ?? processingDefaultName} [${assigner.descriptor}${timeDomainDescription}; lateness=${latenessMs}; late-tag=${lateOutputTag ?? "none"}]`;
}

export function createWindowValueRuntime<K, T>(): WindowRuntime<K, T, T> {
	return {
		lazyDeadlines: true,
		open: () => {},
		fire: async (_key, window, value) => [
			recordElement({
				value,
				timestamp: window.end - 1,
			}),
		],
		clear: async () => [],
		merge: () => {},
		snapshot: () => undefined,
		close: () => {},
	};
}

export function createAggregateResultRuntime<K, T, ACC, OUT>(
	aggregateFunction: AggregateFunction<T, ACC, OUT>,
): WindowRuntime<K, ACC, OUT> {
	return {
		lazyDeadlines: true,
		open: () => {},
		fire: async (_key, window, accumulator) => [
			recordElement({
				value: await aggregateFunction.getResult(accumulator),
				timestamp: window.end - 1,
			}),
		],
		clear: async () => [],
		merge: () => {},
		snapshot: () => undefined,
		close: () => {},
	};
}

export function createProcessWindowRuntime<K, IN, ACC, OUT>(
	processorOrFactory:
		| ProcessWindowFunction<IN, OUT, K>
		| (() => ProcessWindowFunction<IN, OUT, K>),
	isFactory: boolean,
	restored: WindowFunctionState<K> | undefined,
	elements: (value: ACC) => MaybePromise<Iterable<IN>>,
	metricGroup: MetricGroup,
	globalStateStorage?: import("./managed-state.js").StateValueStorage,
	windowStateStorage?: import("./managed-state.js").StateValueStorage,
): WindowRuntime<K, ACC, OUT> {
	const processor = isFactory
		? (processorOrFactory as () => ProcessWindowFunction<IN, OUT, K>)()
		: (processorOrFactory as ProcessWindowFunction<IN, OUT, K>);
	const globalBackend = new KeyedStateBackend<K | undefined>(
		restored?.globalState,
		metricGroup,
		globalStateStorage,
	);
	const windowBackend = new KeyedStateBackend<WindowStateKey<K>>(
		restored?.windowState,
		metricGroup.addGroup("window-state"),
		windowStateStorage,
	);
	let opened = false;

	const withContext = async <TResult>(
		key: K | undefined,
		window: TimeWindow,
		currentWatermark: number,
		emitted: StreamElement<OUT>[],
		callback: (context: ProcessWindowContext<K>) => MaybePromise<TResult>,
	): Promise<TResult> => {
		globalBackend.setCurrentKey(key);
		windowBackend.setCurrentKey(windowStateKey(key, window));
		const context: ProcessWindowContext<K> = {
			window: () => ({ start: window.start, end: window.end }),
			currentProcessingTime: () => Date.now(),
			currentWatermark: () => currentWatermark,
			windowState: () => windowBackend,
			globalState: () => globalBackend,
			output: <T>(tag: OutputTag<T>, value: T) => {
				emitted.push({
					kind: "side-output",
					tagId: tag.id,
					value,
					timestamp: window.end - 1,
				});
			},
		};
		try {
			return await callback(context);
		} finally {
			globalBackend.clearCurrentKey();
			windowBackend.clearCurrentKey();
		}
	};

	return {
		open: async () => {
			await processor.open?.(globalBackend);
			opened = true;
		},
		fire: async (key, window, value, currentWatermark) => {
			const emitted: StreamElement<OUT>[] = [];
			const inputElements = await elements(value);
			await withContext(key, window, currentWatermark, emitted, (context) =>
				processor.process(key as K, context, inputElements, {
					collect: (item) =>
						emitted.push(
							recordElement({
								value: item,
								timestamp: window.end - 1,
							}),
						),
				}),
			);
			return emitted;
		},
		clear: async (key, window, currentWatermark) => {
			const emitted: StreamElement<OUT>[] = [];
			try {
				if (processor.clear) {
					await withContext(key, window, currentWatermark, emitted, (context) =>
						processor.clear?.(context),
					);
				}
				return emitted;
			} finally {
				windowBackend.clearKey(windowStateKey(key, window));
			}
		},
		merge: (key, target, sources) => {
			windowBackend.mergeKeys(
				windowStateKey(key, target),
				sources.map((window) => windowStateKey(key, window)),
			);
		},
		snapshot: () => ({
			globalState: globalBackend.snapshot(),
			windowState: windowBackend.snapshot(),
		}),
		close: async () => {
			if (opened) {
				await processor.close?.();
			}
		},
	};
}

export function windowStateKey<K>(
	key: K | undefined,
	window: TimeWindow,
): WindowStateKey<K> {
	return { key, start: window.start, end: window.end };
}

export function bufferWindowElement<T>(value: T): WindowElementBuffer<T> {
	return {
		levels: [{ kind: "value", value }],
		length: 1,
	};
}

export function appendWindowElement<T>(
	buffer: WindowElementBuffer<T>,
	value: T,
): WindowElementBuffer<T> {
	const levels = [...buffer.levels];
	let level = 0;
	let node: WindowElementRope<T> = { kind: "value", value };
	let previous = levels[level];
	while (previous) {
		levels[level] = undefined;
		node = { kind: "join", left: previous, right: node };
		level += 1;
		previous = levels[level];
	}
	levels[level] = node;
	return {
		levels,
		length: buffer.length + 1,
	};
}

export function mergeWindowElementBuffers<T>(
	previous: WindowElementBuffer<T>,
	current: WindowElementBuffer<T>,
): WindowElementBuffer<T> {
	const values = [
		...windowElementValues(previous),
		...windowElementValues(current),
	];
	let result = bufferWindowElement(values[0] as T);
	for (const value of values.slice(1)) {
		result = appendWindowElement(result, value);
	}
	return result;
}

export function windowElementValues<T>(
	buffer: WindowElementBuffer<T>,
): Iterable<T> {
	const values: T[] = [];
	const stack: WindowElementRope<T>[] = [];
	for (let index = 0; index < buffer.levels.length; index += 1) {
		const root = buffer.levels[index];
		if (root) stack.push(root);
	}
	while (stack.length > 0) {
		const node = stack.pop()!;
		if (node.kind === "value") {
			values.push(node.value);
		} else {
			stack.push(node.right, node.left);
		}
	}
	if (values.length !== buffer.length) {
		throw new Error("Window element buffer has an invalid length");
	}
	return values;
}

function safeWindowBoundary(value: bigint, edge: string): number {
	if (
		value < BigInt(Number.MIN_SAFE_INTEGER) ||
		value > BigInt(Number.MAX_SAFE_INTEGER)
	) {
		throw new RangeError(
			`Event-time window ${edge} exceeds safe integer milliseconds`,
		);
	}
	return Number(value);
}

export function windowCheckpoint<K, T>(value: unknown): WindowCheckpoint<K, T> {
	if (!value || typeof value !== "object") {
		throw new Error("Invalid restored event-time window checkpoint");
	}
	const snapshot = value as Partial<WindowCheckpoint<K, T>>;
	const hasGlobalState = snapshot.globalState !== undefined;
	const hasWindowState = snapshot.windowState !== undefined;
	if (
		snapshot.version !== 2 ||
		!(snapshot.windows instanceof Map) ||
		!isWatermarkValue(snapshot.currentWatermark) ||
		hasGlobalState !== hasWindowState ||
		(hasGlobalState &&
			(!isKeyedStateSnapshot<K | undefined>(snapshot.globalState) ||
				!isKeyedStateSnapshot<WindowStateKey<K>>(snapshot.windowState)))
	) {
		throw new Error("Invalid restored event-time window checkpoint");
	}
	const checkpoint = snapshot as WindowCheckpoint<K, T>;
	for (const entry of checkpoint.windowState?.entries.values() ?? []) {
		windowStateOwnerKey(entry.key);
	}
	return checkpoint;
}

export function cloneWindows<K, T>(
	windows: ReadonlyMap<string, KeyedWindowState<K, T>> | undefined,
): Map<string, KeyedWindowState<K, T>> {
	const cloned = new Map<string, KeyedWindowState<K, T>>();
	for (const [token, entry] of windows ?? []) {
		if (
			typeof token !== "string" ||
			!entry ||
			typeof entry !== "object" ||
			!(entry.windows instanceof Map)
		) {
			throw new Error("Invalid event-time window key state");
		}
		if (keyedValueToken(entry.key) !== token) {
			throw new Error("Event-time window key does not match its saved token");
		}
		const clonedWindows = new Map<number, WindowAccumulator<T>>();
		for (const [start, window] of entry.windows) {
			if (
				!Number.isSafeInteger(start) ||
				!window ||
				typeof window !== "object" ||
				!("value" in window) ||
				!Number.isSafeInteger(window.end) ||
				window.end <= start ||
				typeof window.fired !== "boolean"
			) {
				throw new Error("Invalid event-time window accumulator");
			}
			clonedWindows.set(start, {
				end: window.end,
				value: cloneCheckpointState(window.value),
				fired: window.fired,
			});
		}
		cloned.set(token, {
			key: cloneCheckpointState(entry.key),
			windows: clonedWindows,
		});
	}
	return cloned;
}

export function numericAggregateValue(value: unknown): number {
	if (typeof value !== "number") {
		throw new TypeError("Keyed numeric aggregations require number selectors");
	}
	return value;
}

export function keyedComparableValue(value: unknown): KeyedComparableValue {
	if (
		typeof value === "number" ||
		typeof value === "string" ||
		typeof value === "bigint" ||
		value instanceof Date
	) {
		return value;
	}
	throw new TypeError(
		"Keyed comparisons require number, string, bigint, or Date values",
	);
}

export function compareKeyedComparableValues(
	left: KeyedComparableValue,
	right: KeyedComparableValue,
): number {
	if (left instanceof Date || right instanceof Date) {
		if (!(left instanceof Date) || !(right instanceof Date)) {
			throw new TypeError(
				"Keyed comparison selectors must return matching types",
			);
		}
		const leftTime = left.getTime();
		const rightTime = right.getTime();
		if (Number.isNaN(leftTime) || Number.isNaN(rightTime)) {
			throw new RangeError(
				"Keyed comparison selectors must return valid dates",
			);
		}
		return compareNumericAggregateValues(leftTime, rightTime);
	}
	if (typeof left !== typeof right) {
		throw new TypeError(
			"Keyed comparison selectors must return matching types",
		);
	}
	const leftPrimitive = left as number | string | bigint;
	const rightPrimitive = right as number | string | bigint;
	switch (typeof leftPrimitive) {
		case "number":
			return compareNumericAggregateValues(
				leftPrimitive,
				rightPrimitive as number,
			);
		case "string":
			return leftPrimitive < (rightPrimitive as string)
				? -1
				: leftPrimitive > (rightPrimitive as string)
					? 1
					: 0;
		case "bigint":
			return leftPrimitive < (rightPrimitive as bigint)
				? -1
				: leftPrimitive > (rightPrimitive as bigint)
					? 1
					: 0;
	}
}

export function compareNumericAggregateValues(
	left: number,
	right: number,
): number {
	if (left < right) return -1;
	if (left > right) return 1;
	if (Number.isNaN(left)) return Number.isNaN(right) ? 0 : 1;
	if (Number.isNaN(right)) return -1;
	if (left === 0 && right === 0 && !Object.is(left, right)) {
		return Object.is(left, -0) ? -1 : 1;
	}
	return 0;
}

export function windowStateOwnerKey<K>(key: WindowStateKey<K>): K | undefined {
	if (
		!key ||
		typeof key !== "object" ||
		!Number.isSafeInteger(key.start) ||
		!Number.isSafeInteger(key.end) ||
		key.end <= key.start
	) {
		throw new Error("Window state contains an invalid window namespace");
	}
	return key.key;
}
