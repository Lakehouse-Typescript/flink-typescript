import {
	closeAsyncIteratorWithoutWaiting,
	mergeStreamElements,
	withAbort,
} from "./async-iterable.js";
import {
	checkpointStateKey,
	cloneCheckpointState,
	withCheckpointState,
} from "./checkpoint-storage.js";
import {
	isOperatorStateSnapshot,
	OperatorStateBackend,
	rescaleOperatorState,
} from "./managed-state.js";
import type { OperatorStateSnapshot } from "./managed-state.js";
import type { StreamCollector } from "./keyed-process-function.js";
import {
	closeUserFunction,
	createOperatorRuntimeContext,
	type OperatorRuntimeContext,
} from "./rich-functions.js";
import {
	keyedProcessTransform,
	type KeyedOnTimerContext,
	type KeyedProcessContext,
	type KeyedProcessFunction,
} from "./keyed-process-function.js";
import type { KeyedStateContext } from "./managed-state.js";
import type { KeyedTimerService } from "./keyed-process-function.js";
import { ProcessingTimeTimerScheduler } from "./processing-time.js";
import type {
	MaybePromise,
	SourceContext,
	StreamElement,
	StreamRecord,
} from "./types.js";
import {
	isStreamCheckpointBarrier,
	isStreamControlElement,
	isStreamSideOutput,
	isStreamWatermark,
	OutputTag,
} from "./types.js";
import { readRoutedKey, validateParallelism } from "./local-exchange.js";

export interface CoProcessTimerService {
	currentProcessingTime(): number;
	currentWatermark(): number;
	registerEventTimeTimer(timestamp: number): void;
	deleteEventTimeTimer(timestamp: number): void;
	registerProcessingTimeTimer(timestamp: number): void;
	deleteProcessingTimeTimer(timestamp: number): void;
}

export interface CoProcessContext {
	timestamp(): number | undefined;
	currentWatermark(): number;
	timerService(): CoProcessTimerService;
	output<T>(tag: OutputTag<T>, value: T): void;
}

export interface CoProcessOnTimerContext extends CoProcessContext {
	timestamp(): number;
	readonly timeDomain: "event-time" | "processing-time";
}

export interface CoProcessFunction<IN1, IN2, OUT> {
	open?(context: OperatorRuntimeContext): MaybePromise<void>;
	processElement1(
		value: IN1,
		context: CoProcessContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	processElement2(
		value: IN2,
		context: CoProcessContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	onTimer?(
		timestamp: number,
		context: CoProcessOnTimerContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	close?(): MaybePromise<void>;
}

export interface CoMapFunction<IN1, IN2, OUT> {
	map1(value: IN1): MaybePromise<OUT>;
	map2(value: IN2): MaybePromise<OUT>;
}

export interface CoFlatMapFunction<IN1, IN2, OUT> {
	flatMap1(value: IN1, output: StreamCollector<OUT>): MaybePromise<void>;
	flatMap2(value: IN2, output: StreamCollector<OUT>): MaybePromise<void>;
}

export interface KeyedCoProcessContext<K> {
	getCurrentKey(): K;
	timestamp(): number | undefined;
	currentWatermark(): number;
	timerService(): KeyedTimerService;
	output<T>(tag: OutputTag<T>, value: T, timestamp?: number): void;
}

export interface KeyedCoProcessOnTimerContext<K>
	extends KeyedCoProcessContext<K> {
	timestamp(): number;
	readonly timeDomain: "event-time" | "processing-time";
}

export interface KeyedCoProcessFunction<K, IN1, IN2, OUT> {
	open?(context: KeyedStateContext<K>): MaybePromise<void>;
	processElement1(
		value: IN1,
		context: KeyedCoProcessContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	processElement2(
		value: IN2,
		context: KeyedCoProcessContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	onTimer?(
		timestamp: number,
		context: KeyedCoProcessOnTimerContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	close?(): MaybePromise<void>;
}

interface TaggedInput<IN1, IN2> {
	readonly side: "first" | "second";
	readonly value: IN1 | IN2;
	readonly routedKeyFound?: boolean;
	readonly routedKey?: unknown;
}

type CoProcessInputEvent<IN1, IN2> =
	| {
			readonly kind: "input";
			readonly result: IteratorResult<
				StreamElement<TaggedInput<IN1, IN2>>,
				unknown
			>;
	  }
	| { readonly kind: "error"; readonly error: unknown };

export function coMapTransform<IN1, IN2, OUT>(
	createFunction: () => CoMapFunction<IN1, IN2, OUT>,
	operatorName: string,
	usesSharedInstance = false,
): (
	inputs: readonly AsyncIterable<StreamElement<unknown>>[],
	context: SourceContext,
) => AsyncIterable<StreamElement<OUT>> {
	return async function* (inputs, context) {
		if (
			usesSharedInstance &&
			context.subtaskIndex !== undefined &&
			context.operatorParallelism !== 1
		) {
			throw new Error("Parallel co-map functions must be created by a factory");
		}
		const firstInput = inputs[0];
		const secondInput = inputs[1];
		if (!firstInput || !secondInput) {
			throw new Error(`Operator ${operatorName} requires two input streams`);
		}

		const operator = createFunction();
		const input = withAbort(
			mergeStreamElements<TaggedInput<IN1, IN2>>([
				tagInput<IN1, IN2>(firstInput, "first"),
				tagInput<IN1, IN2>(secondInput, "second"),
			]),
			context.signal,
		);
		for await (const element of input) {
			context.signal.throwIfAborted();
			if (isStreamControlElement(element)) {
				yield element as StreamElement<OUT>;
				continue;
			}

			const record = element as StreamRecord<TaggedInput<IN1, IN2>>;
			const value =
				record.value.side === "first"
					? await operator.map1(record.value.value as IN1)
					: await operator.map2(record.value.value as IN2);
			yield { value, timestamp: record.timestamp };
		}
	};
}

export function coFlatMapTransform<IN1, IN2, OUT>(
	createFunction: () => CoFlatMapFunction<IN1, IN2, OUT>,
	operatorName: string,
	usesSharedInstance = false,
): (
	inputs: readonly AsyncIterable<StreamElement<unknown>>[],
	context: SourceContext,
) => AsyncIterable<StreamElement<OUT>> {
	return async function* (inputs, context) {
		if (
			usesSharedInstance &&
			context.subtaskIndex !== undefined &&
			context.operatorParallelism !== 1
		) {
			throw new Error(
				"Parallel co-flat-map functions must be created by a factory",
			);
		}
		const firstInput = inputs[0];
		const secondInput = inputs[1];
		if (!firstInput || !secondInput) {
			throw new Error(`Operator ${operatorName} requires two input streams`);
		}

		const operator = createFunction();
		const input = withAbort(
			mergeStreamElements<TaggedInput<IN1, IN2>>([
				tagInput<IN1, IN2>(firstInput, "first"),
				tagInput<IN1, IN2>(secondInput, "second"),
			]),
			context.signal,
		);
		for await (const element of input) {
			context.signal.throwIfAborted();
			if (isStreamControlElement(element)) {
				yield element as StreamElement<OUT>;
				continue;
			}

			const record = element as StreamRecord<TaggedInput<IN1, IN2>>;
			const emitted: StreamElement<OUT>[] = [];
			const output = collector(emitted, record.timestamp);
			if (record.value.side === "first") {
				await operator.flatMap1(record.value.value as IN1, output);
			} else {
				await operator.flatMap2(record.value.value as IN2, output);
			}
			yield* emitted;
		}
	};
}

export function keyedCoProcessTransform<K, IN1, IN2, OUT>(
	createFunction: () => KeyedCoProcessFunction<K, IN1, IN2, OUT>,
	firstKeySelector: (value: IN1) => MaybePromise<K>,
	secondKeySelector: (value: IN2) => MaybePromise<K>,
	getOperatorId: () => number,
	operatorName: string,
	usesSharedInstance = false,
): (
	inputs: readonly AsyncIterable<StreamElement<unknown>>[],
	context: SourceContext,
) => AsyncIterable<StreamElement<OUT>> {
	return async function* (inputs, context) {
		if (
			usesSharedInstance &&
			context.subtaskIndex !== undefined &&
			context.operatorParallelism !== 1
		) {
			throw new Error(
				"Parallel keyed co-process functions must be created by a factory",
			);
		}
		const firstInput = inputs[0];
		const secondInput = inputs[1];
		if (!firstInput || !secondInput) {
			throw new Error(`Operator ${operatorName} requires two input streams`);
		}

		const operator = createFunction();
		const keyedProcessor: KeyedProcessFunction<
			K,
			TaggedInput<IN1, IN2>,
			OUT
		> = {
			open: (runtimeContext) => operator.open?.(runtimeContext),
			processElement(value, context, output) {
				const callbackContext = keyedCoProcessContext(context);
				if (value.side === "first") {
					return operator.processElement1(
						value.value as IN1,
						callbackContext,
						output,
					);
				}
				return operator.processElement2(
					value.value as IN2,
					callbackContext,
					output,
				);
			},
			onTimer(timestamp, context, output) {
				return operator.onTimer?.(
					timestamp,
					keyedCoProcessOnTimerContext(context),
					output,
				);
			},
			close: () => operator.close?.(),
		};
		const selector = async (value: TaggedInput<IN1, IN2>): Promise<K> => {
			if (value.routedKeyFound) return value.routedKey as K;
			return value.side === "first"
				? firstKeySelector(value.value as IN1)
				: secondKeySelector(value.value as IN2);
		};
		const inputsWithSide = mergeStreamElements<TaggedInput<IN1, IN2>>([
			tagInput<IN1, IN2>(firstInput, "first"),
			tagInput<IN1, IN2>(secondInput, "second"),
		]);
		yield* keyedProcessTransform(
			selector,
			keyedProcessor,
			getOperatorId,
			context.subtaskIndex,
		)(inputsWithSide, context);
	};
}

interface CoProcessSnapshot {
	readonly version: 1;
	readonly state: OperatorStateSnapshot;
	readonly eventTimeTimers: ReadonlyMap<number, number>;
	readonly processingTimeTimers: ReadonlyMap<number, number>;
	readonly currentWatermark: number;
}

class CoProcessTimerQueue {
	private readonly entries: number[] = [];
	private readonly indices = new Map<number, number>();

	push(timestamp: number): void {
		if (this.indices.has(timestamp)) return;
		let index = this.entries.length;
		this.entries.push(timestamp);
		while (index > 0) {
			const parent = Math.floor((index - 1) / 2);
			const parentTimestamp = this.entries[parent]!;
			if (parentTimestamp <= timestamp) break;
			this.entries[index] = parentTimestamp;
			this.indices.set(parentTimestamp, index);
			index = parent;
		}
		this.entries[index] = timestamp;
		this.indices.set(timestamp, index);
	}

	peek(): number | undefined {
		return this.entries[0];
	}

	pop(): number {
		const first = this.entries[0]!;
		const last = this.entries.pop()!;
		this.indices.delete(first);
		if (this.entries.length === 0) return first;
		this.entries[0] = last;
		this.indices.set(last, 0);
		this.siftDown(0);
		return first;
	}

	remove(timestamp: number): void {
		const index = this.indices.get(timestamp);
		if (index === undefined) return;
		const last = this.entries.pop()!;
		this.indices.delete(timestamp);
		if (index === this.entries.length) return;
		this.entries[index] = last;
		this.indices.set(last, index);
		this.siftUp(index);
		const restoredIndex = this.indices.get(last);
		if (restoredIndex !== undefined) this.siftDown(restoredIndex);
	}

	private siftUp(start: number): void {
		let index = start;
		const timestamp = this.entries[index]!;
		while (index > 0) {
			const parent = Math.floor((index - 1) / 2);
			const parentTimestamp = this.entries[parent]!;
			if (parentTimestamp <= timestamp) break;
			this.entries[index] = parentTimestamp;
			this.indices.set(parentTimestamp, index);
			index = parent;
		}
		this.entries[index] = timestamp;
		this.indices.set(timestamp, index);
	}

	private siftDown(start: number): void {
		let index = start;
		const timestamp = this.entries[index]!;
		while (true) {
			const left = index * 2 + 1;
			const right = left + 1;
			if (left >= this.entries.length) break;
			const child =
				right < this.entries.length &&
				this.entries[right]! < this.entries[left]!
					? right
					: left;
			const childTimestamp = this.entries[child]!;
			if (timestamp <= childTimestamp) break;
			this.entries[index] = childTimestamp;
			this.indices.set(childTimestamp, index);
			index = child;
		}
		this.entries[index] = timestamp;
		this.indices.set(timestamp, index);
	}
}

export function coProcessTransform<IN1, IN2, OUT>(
	createFunction: () => CoProcessFunction<IN1, IN2, OUT>,
	getOperatorId: () => number,
	operatorName: string,
	usesSharedInstance = false,
): (
	inputs: readonly AsyncIterable<StreamElement<unknown>>[],
	context: SourceContext,
) => AsyncIterable<StreamElement<OUT>> {
	return async function* (inputs, context) {
		if (
			usesSharedInstance &&
			context.subtaskIndex !== undefined &&
			context.operatorParallelism !== 1
		) {
			throw new Error(
				"Parallel co-process functions must be created by a factory",
			);
		}
		const firstInput = inputs[0];
		const secondInput = inputs[1];
		if (!firstInput || !secondInput) {
			throw new Error(`Operator ${operatorName} requires two input streams`);
		}

		const operatorId = getOperatorId();
		const stateKey = checkpointStateKey(
			"operator",
			operatorId,
			context.subtaskIndex,
		);
		const restored = readCoProcessSnapshot(context.restoredState.get(stateKey));
		const stateBackend = new OperatorStateBackend(
			restored?.state,
			context.createStateValueStorage?.(
				operatorId,
				context.subtaskIndex,
				"operator-state",
			),
		);
		const eventTimeTimers = new Map(restored?.eventTimeTimers ?? []);
		const processingTimeTimers = new Map(restored?.processingTimeTimers ?? []);
		const eventTimeTimerQueue = new CoProcessTimerQueue();
		const processingTimeTimerQueue = new CoProcessTimerQueue();
		for (const timestamp of eventTimeTimers.keys()) {
			eventTimeTimerQueue.push(timestamp);
		}
		for (const timestamp of processingTimeTimers.keys()) {
			processingTimeTimerQueue.push(timestamp);
		}
		let currentWatermark =
			restored?.currentWatermark ?? Number.NEGATIVE_INFINITY;
		const operator = createFunction();
		let opened = false;
		let failing = false;
		let inputCompleted = false;
		const inputsWithSide = mergeStreamElements<TaggedInput<IN1, IN2>>([
			tagInput<IN1, IN2>(firstInput, "first"),
			tagInput<IN1, IN2>(secondInput, "second"),
		]);
		const inputIterator = withAbort(inputsWithSide, context.signal)[
			Symbol.asyncIterator
		]();
		const processingTimerScheduler = new ProcessingTimeTimerScheduler(() => {
			return processingTimeTimerQueue.peek() ?? Number.POSITIVE_INFINITY;
		});
		let nextInput: Promise<CoProcessInputEvent<IN1, IN2>> | undefined;
		let nextProcessingTimer:
			| Promise<{ readonly kind: "processing-timer" }>
			| undefined;

		try {
			opened = true;
			await operator.open?.(
				createOperatorRuntimeContext(
					context,
					operatorId,
					operatorName,
					stateBackend,
				),
			);
			nextInput = readCoProcessInput(inputIterator);

			while (!inputCompleted) {
				context.signal.throwIfAborted();
				if (!nextProcessingTimer) {
					nextProcessingTimer = processingTimerScheduler
						.waitUntilDue()
						.then(() => ({ kind: "processing-timer" as const }));
				}
				const next = await Promise.race([nextInput!, nextProcessingTimer]);
				if (next.kind === "processing-timer") {
					nextProcessingTimer = undefined;
					yield* fireDueTimers(
						Date.now(),
						"processing-time",
						operator,
						eventTimeTimers,
						eventTimeTimerQueue,
						processingTimeTimers,
						processingTimeTimerQueue,
						() => currentWatermark,
						processingTimerScheduler,
					);
					continue;
				}
				if (next.kind === "error") throw next.error;
				if (next.result.done) {
					inputCompleted = true;
					break;
				}
				nextInput = readCoProcessInput(inputIterator);
				const element = next.result.value;
				if (isStreamCheckpointBarrier(element)) {
					if (element.isTerminal) {
						currentWatermark = Number.POSITIVE_INFINITY;
						yield* fireDueTimers(
							currentWatermark,
							"event-time",
							operator,
							eventTimeTimers,
							eventTimeTimerQueue,
							processingTimeTimers,
							processingTimeTimerQueue,
							() => currentWatermark,
							processingTimerScheduler,
						);
						yield { kind: "watermark", timestamp: currentWatermark };
					}
					yield withCheckpointState(element, stateKey, {
						version: 1,
						state: stateBackend.snapshot(),
						eventTimeTimers: new Map(eventTimeTimers),
						processingTimeTimers: new Map(processingTimeTimers),
						currentWatermark,
					} satisfies CoProcessSnapshot);
					continue;
				}
				if (isStreamSideOutput(element)) {
					yield element;
					continue;
				}
				if (isStreamWatermark(element)) {
					if (element.timestamp <= currentWatermark) {
						continue;
					}
					currentWatermark = element.timestamp;
					yield* fireDueTimers(
						currentWatermark,
						"event-time",
						operator,
						eventTimeTimers,
						eventTimeTimerQueue,
						processingTimeTimers,
						processingTimeTimerQueue,
						() => currentWatermark,
						processingTimerScheduler,
					);
					yield element;
					continue;
				}
				if (isStreamControlElement(element)) {
					yield element as StreamElement<OUT>;
					continue;
				}

				const record = element as StreamRecord<TaggedInput<IN1, IN2>>;
				const emitted: StreamElement<OUT>[] = [];
				const output = collector(emitted, record.timestamp);
				const callbackContext = createContext(
					record.timestamp,
					currentWatermark,
					eventTimeTimers,
					eventTimeTimerQueue,
					processingTimeTimers,
					processingTimeTimerQueue,
					processingTimerScheduler,
					emitted,
				);
				if (record.value.side === "first") {
					await operator.processElement1(
						record.value.value as IN1,
						callbackContext,
						output,
					);
				} else {
					await operator.processElement2(
						record.value.value as IN2,
						callbackContext,
						output,
					);
				}
				yield* emitted;
				yield* fireDueTimers(
					currentWatermark,
					"event-time",
					operator,
					eventTimeTimers,
					eventTimeTimerQueue,
					processingTimeTimers,
					processingTimeTimerQueue,
					() => currentWatermark,
					processingTimerScheduler,
				);
			}

			if (currentWatermark < Number.POSITIVE_INFINITY) {
				currentWatermark = Number.POSITIVE_INFINITY;
				yield* fireDueTimers(
					currentWatermark,
					"event-time",
					operator,
					eventTimeTimers,
					eventTimeTimerQueue,
					processingTimeTimers,
					processingTimeTimerQueue,
					() => currentWatermark,
					processingTimerScheduler,
				);
				yield { kind: "watermark", timestamp: currentWatermark };
			}
		} catch (error) {
			failing = true;
			throw error;
		} finally {
			processingTimerScheduler.close();
			if (!inputCompleted) {
				closeAsyncIteratorWithoutWaiting(inputIterator);
			}
			if (opened) {
				await closeUserFunction(() => operator.close?.(), failing);
			}
		}
	};
}

export function rescaleCoProcessState(
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
): ReadonlyMap<number | undefined, unknown> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error(
			"Co-process rescaling requires state from every saved subtask",
		);
	}

	const ordered: CoProcessSnapshot[] = [];
	for (const [subtaskIndex, value] of states) {
		validateSubtaskIndex(subtaskIndex, oldParallelism);
		const snapshot = readCoProcessSnapshot(value);
		if (!snapshot) {
			throw new Error(
				"Co-process rescaling requires a snapshot for every saved subtask",
			);
		}
		ordered[subtaskIndex ?? 0] = snapshot;
	}

	const watermarks = new Set(
		ordered.map(({ currentWatermark }) => currentWatermark),
	);
	if (watermarks.size !== 1) {
		throw new Error("Co-process subtasks have different saved watermarks");
	}
	const stateBySubtask = new Map<number | undefined, unknown>();
	const eventTimerBuckets = Array.from(
		{ length: newParallelism },
		() => new Map<number, number>(),
	);
	const processingTimerBuckets = Array.from(
		{ length: newParallelism },
		() => new Map<number, number>(),
	);
	let nextSubtask = 0;
	for (let index = 0; index < oldParallelism; index += 1) {
		const snapshot = ordered[index]!;
		stateBySubtask.set(
			oldParallelism === 1 ? undefined : index,
			snapshot.state,
		);
		for (const [timers, buckets] of [
			[snapshot.eventTimeTimers, eventTimerBuckets],
			[snapshot.processingTimeTimers, processingTimerBuckets],
		] as const) {
			for (const [timestamp, count] of timers) {
				validateTimerTimestamp(timestamp);
				validateTimerCount(count);
				for (let timerIndex = 0; timerIndex < count; timerIndex += 1) {
					const bucket = buckets[nextSubtask]!;
					bucket.set(timestamp, (bucket.get(timestamp) ?? 0) + 1);
					nextSubtask = (nextSubtask + 1) % newParallelism;
				}
			}
		}
	}
	const rescaledState = rescaleOperatorState(
		stateBySubtask,
		oldParallelism,
		newParallelism,
	);
	const result = new Map<number | undefined, unknown>();
	const currentWatermark = ordered[0]!.currentWatermark;
	for (let index = 0; index < newParallelism; index += 1) {
		const subtaskIndex = newParallelism === 1 ? undefined : index;
		const state = rescaledState.get(subtaskIndex);
		const eventTimers = eventTimerBuckets[index];
		const processingTimers = processingTimerBuckets[index];
		result.set(subtaskIndex, {
			version: 1,
			state: state as OperatorStateSnapshot,
			eventTimeTimers: eventTimers!,
			processingTimeTimers: processingTimers!,
			currentWatermark,
		} satisfies CoProcessSnapshot);
	}
	return cloneCheckpointState(result);
}

async function* tagInput<IN1, IN2>(
	input: AsyncIterable<StreamElement<unknown>>,
	side: "first" | "second",
): AsyncGenerator<StreamElement<TaggedInput<IN1, IN2>>, void, unknown> {
	for await (const element of input) {
		if (isStreamControlElement(element)) {
			yield element;
		} else {
			const routed = readRoutedKey<unknown, unknown>(element);
			yield {
				...element,
				value: {
					side,
					value: element.value as IN1 | IN2,
					routedKeyFound: routed.found,
					...(routed.found && { routedKey: routed.key }),
				},
			};
		}
	}
}

function keyedCoProcessContext<K>(
	context: KeyedProcessContext<K>,
): KeyedCoProcessContext<K> {
	return {
		getCurrentKey: () => context.key,
		timestamp: () => context.timestamp,
		currentWatermark: () => context.currentWatermark,
		timerService: context.timerService,
		output: (tag, value, timestamp) => context.output(tag, value, timestamp),
	};
}

function keyedCoProcessOnTimerContext<K>(
	context: KeyedOnTimerContext<K>,
): KeyedCoProcessOnTimerContext<K> {
	return {
		...keyedCoProcessContext(context),
		timestamp: () => context.timestamp,
		timeDomain: context.timeDomain,
	};
}

function readCoProcessInput<IN1, IN2>(
	iterator: AsyncIterator<StreamElement<TaggedInput<IN1, IN2>>>,
): Promise<CoProcessInputEvent<IN1, IN2>> {
	return Promise.resolve()
		.then(() => iterator.next())
		.then(
			(result) => ({ kind: "input" as const, result }),
			(error: unknown) => ({ kind: "error" as const, error }),
		);
}

function createContext<OUT>(
	timestamp: number | undefined,
	currentWatermark: number,
	eventTimeTimers: Map<number, number>,
	eventTimeTimerQueue: CoProcessTimerQueue,
	processingTimeTimers: Map<number, number>,
	processingTimeTimerQueue: CoProcessTimerQueue,
	scheduler: ProcessingTimeTimerScheduler,
	emitted: StreamElement<OUT>[],
): CoProcessContext {
	return {
		timestamp: () => timestamp,
		currentWatermark: () => currentWatermark,
		timerService: () =>
			createTimerService(
				eventTimeTimers,
				eventTimeTimerQueue,
				processingTimeTimers,
				processingTimeTimerQueue,
				currentWatermark,
				scheduler,
			),
		output: <T>(tag: OutputTag<T>, value: T) => {
			emitted.push({
				kind: "side-output",
				tagId: tag.id,
				value,
				timestamp,
			});
		},
	};
}

function createTimerService(
	eventTimeTimers: Map<number, number>,
	eventTimeTimerQueue: CoProcessTimerQueue,
	processingTimeTimers: Map<number, number>,
	processingTimeTimerQueue: CoProcessTimerQueue,
	currentWatermark: number,
	scheduler: ProcessingTimeTimerScheduler,
): CoProcessTimerService {
	return {
		currentProcessingTime: () => Date.now(),
		currentWatermark: () => currentWatermark,
		registerEventTimeTimer(timestamp) {
			validateTimerTimestamp(timestamp);
			if (!eventTimeTimers.has(timestamp)) {
				eventTimeTimers.set(timestamp, 1);
				eventTimeTimerQueue.push(timestamp);
			}
		},
		deleteEventTimeTimer(timestamp) {
			validateTimerTimestamp(timestamp);
			if (eventTimeTimers.delete(timestamp)) {
				eventTimeTimerQueue.remove(timestamp);
			}
		},
		registerProcessingTimeTimer(timestamp) {
			validateTimerTimestamp(timestamp);
			if (!processingTimeTimers.has(timestamp)) {
				processingTimeTimers.set(timestamp, 1);
				processingTimeTimerQueue.push(timestamp);
				scheduler.update();
			}
		},
		deleteProcessingTimeTimer(timestamp) {
			validateTimerTimestamp(timestamp);
			if (processingTimeTimers.delete(timestamp)) {
				processingTimeTimerQueue.remove(timestamp);
				scheduler.update();
			}
		},
	};
}

async function* fireDueTimers<IN1, IN2, OUT>(
	time: number,
	timeDomain: "event-time" | "processing-time",
	operator: CoProcessFunction<IN1, IN2, OUT>,
	eventTimeTimers: Map<number, number>,
	eventTimeTimerQueue: CoProcessTimerQueue,
	processingTimeTimers: Map<number, number>,
	processingTimeTimerQueue: CoProcessTimerQueue,
	getCurrentWatermark: () => number,
	scheduler: ProcessingTimeTimerScheduler,
): AsyncGenerator<StreamElement<OUT>, void, unknown> {
	const timers =
		timeDomain === "event-time" ? eventTimeTimers : processingTimeTimers;
	const timerQueue =
		timeDomain === "event-time"
			? eventTimeTimerQueue
			: processingTimeTimerQueue;
	const fired = new Set<number>();
	while (true) {
		const timestamp = timerQueue.peek();
		if (timestamp === undefined || timestamp > time) return;
		if (fired.has(timestamp)) {
			throw new Error(
				`Co-process function re-registered ${timeDomain} timer ${timestamp} while it was firing`,
			);
		}
		fired.add(timestamp);
		timerQueue.pop();
		const count = timers.get(timestamp)!;
		timers.delete(timestamp);
		if (timeDomain === "processing-time") scheduler.update();
		for (let index = 0; index < count; index += 1) {
			const emitted: StreamElement<OUT>[] = [];
			const context: CoProcessOnTimerContext = {
				timestamp: () => timestamp,
				currentWatermark: getCurrentWatermark,
				timeDomain,
				timerService: () =>
					createTimerService(
						eventTimeTimers,
						eventTimeTimerQueue,
						processingTimeTimers,
						processingTimeTimerQueue,
						getCurrentWatermark(),
						scheduler,
					),
				output: <T>(tag: OutputTag<T>, value: T) => {
					emitted.push({
						kind: "side-output",
						tagId: tag.id,
						value,
						timestamp,
					});
				},
			};
			await operator.onTimer?.(
				timestamp,
				context,
				collector(emitted, timestamp),
			);
			yield* emitted;
		}
	}
}

function collector<T>(
	emitted: StreamElement<T>[],
	timestamp: number | undefined,
): StreamCollector<T> {
	return {
		collect(value, outputTimestamp = timestamp) {
			emitted.push({ value, timestamp: outputTimestamp });
		},
	};
}

function readCoProcessSnapshot(value: unknown): CoProcessSnapshot | undefined {
	if (value === undefined) return undefined;
	if (!value || typeof value !== "object") {
		throw new Error("Invalid restored co-process snapshot");
	}
	const snapshot = value as Partial<CoProcessSnapshot>;
	const processingTimeTimers = snapshot.processingTimeTimers ?? new Map();
	if (
		snapshot.version !== 1 ||
		!isOperatorStateSnapshot(snapshot.state) ||
		!(snapshot.eventTimeTimers instanceof Map) ||
		!(processingTimeTimers instanceof Map) ||
		!isValidWatermark(snapshot.currentWatermark)
	) {
		throw new Error("Invalid restored co-process snapshot");
	}
	for (const timers of [snapshot.eventTimeTimers, processingTimeTimers]) {
		for (const [timestamp, count] of timers) {
			validateTimerTimestamp(timestamp);
			validateTimerCount(count);
		}
	}
	return {
		version: 1,
		state: snapshot.state,
		eventTimeTimers: snapshot.eventTimeTimers,
		processingTimeTimers,
		currentWatermark: snapshot.currentWatermark,
	};
}

function validateTimerCount(count: number): void {
	if (!Number.isSafeInteger(count) || count < 1) {
		throw new Error("Invalid co-process timer count");
	}
}

function validateTimerTimestamp(timestamp: number): void {
	if (!Number.isSafeInteger(timestamp)) {
		throw new RangeError("Timer timestamps require safe integer milliseconds");
	}
}

function isValidWatermark(value: unknown): value is number {
	return (
		typeof value === "number" &&
		!Number.isNaN(value) &&
		(Number.isSafeInteger(value) ||
			value === Number.POSITIVE_INFINITY ||
			value === Number.NEGATIVE_INFINITY)
	);
}

function validateSubtaskIndex(
	subtaskIndex: number | undefined,
	parallelism: number,
): void {
	if (
		(parallelism === 1 && subtaskIndex !== undefined) ||
		(parallelism > 1 &&
			(subtaskIndex === undefined ||
				!Number.isSafeInteger(subtaskIndex) ||
				subtaskIndex < 0 ||
				subtaskIndex >= parallelism))
	) {
		throw new Error("Co-process state has an invalid saved subtask index");
	}
}
