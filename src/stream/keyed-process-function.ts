import {
	closeAsyncIteratorWithoutWaiting,
	withAbort,
} from "./async-iterable.js";
import {
	cloneCheckpointState,
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import {
	closeUserFunction,
	createKeyedRuntimeContext,
} from "./rich-functions.js";
import type { KeyedRichFunction } from "./rich-functions.js";
import {
	isKeyedStateSnapshot,
	isOperatorStateSnapshot,
	KeyedStateBackend,
	keyedValueToken,
} from "./managed-state.js";
import type {
	KeyedStateContext,
	KeyedStateKind,
	KeyedStateSnapshot,
} from "./managed-state.js";
import {
	isStreamCheckpointBarrier,
	isStreamControlElement,
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
	OutputTag,
} from "./types.js";
import { subtaskMetricGroup } from "./metrics.js";
import { ProcessingTimeTimerScheduler } from "./processing-time.js";
import {
	keyPartitionForToken,
	readRoutedKey,
	FLINK_KEY_GROUP_HASH_ALGORITHM,
	validateKeyGroupParallelism,
	validateParallelism,
} from "./local-exchange.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import type {
	MaybePromise,
	SourceContext,
	StreamElement,
	StreamRecord,
} from "./types.js";

export interface EventTimeTimerService {
	currentWatermark(): number;
	registerEventTimeTimer(timestamp: number): void;
	deleteEventTimeTimer(timestamp: number): void;
}

export interface KeyedTimerService extends EventTimeTimerService {
	currentProcessingTime(): number;
	registerProcessingTimeTimer(timestamp: number): void;
	deleteProcessingTimeTimer(timestamp: number): void;
}

export interface KeyedProcessContext<K> {
	readonly key: K;
	readonly timestamp: number | undefined;
	readonly currentWatermark: number;
	timerService(): KeyedTimerService;
	output<T>(tag: OutputTag<T>, value: T, timestamp?: number): void;
}

export interface KeyedOnTimerContext<K> extends KeyedProcessContext<K> {
	readonly timestamp: number;
	readonly timeDomain: "event-time" | "processing-time";
}

export interface StreamCollector<T> {
	collect(value: T, timestamp?: number): void;
}

export interface KeyedProcessFunction<K, I, O> {
	open?(runtimeContext: KeyedStateContext<K>): MaybePromise<void>;
	processElement(
		value: I,
		context: KeyedProcessContext<K>,
		output: StreamCollector<O>,
	): MaybePromise<void>;
	onTimer?(
		timestamp: number,
		context: KeyedOnTimerContext<K>,
		output: StreamCollector<O>,
	): MaybePromise<void>;
	close?(): MaybePromise<void>;
}

interface TimerBucket<K> {
	readonly key: K;
	readonly timestamps: Set<number>;
}

interface ScheduledTimer {
	readonly token: string;
	readonly timestamp: number;
}

class EventTimeTimerQueue {
	private readonly entries: ScheduledTimer[] = [];
	private readonly indices = new Map<string, number>();

	push(entry: ScheduledTimer): void {
		const key = scheduledTimerKey(entry);
		let index = this.entries.length;
		this.entries.push(entry);
		this.indices.set(key, index);
		while (index > 0) {
			const parent = Math.floor((index - 1) / 2);
			const parentEntry = this.entries[parent]!;
			if (compareTimers(parentEntry, entry) <= 0) {
				break;
			}
			this.entries[index] = parentEntry;
			this.indices.set(scheduledTimerKey(parentEntry), index);
			index = parent;
		}
		this.entries[index] = entry;
		this.indices.set(key, index);
	}

	peek(): ScheduledTimer | undefined {
		return this.entries[0];
	}

	pop(): ScheduledTimer {
		const first = this.entries[0]!;
		const last = this.entries.pop()!;
		this.indices.delete(scheduledTimerKey(first));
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
				right && compareTimers(right, left) < 0 ? rightIndex : leftIndex;
			const child = this.entries[childIndex]!;
			if (compareTimers(last, child) <= 0) {
				break;
			}
			this.entries[index] = child;
			this.indices.set(scheduledTimerKey(child), index);
			index = childIndex;
		}
		this.entries[index] = last;
		this.indices.set(scheduledTimerKey(last), index);
		return first;
	}

	remove(token: string, timestamp: number): void {
		const key = scheduledTimerKey({ token, timestamp });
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
		this.indices.set(scheduledTimerKey(last), index);
		this.restoreHeap(index);
	}

	private restoreHeap(startIndex: number): void {
		let index = startIndex;
		const entry = this.entries[index]!;
		while (index > 0) {
			const parent = Math.floor((index - 1) / 2);
			const parentEntry = this.entries[parent]!;
			if (compareTimers(parentEntry, entry) <= 0) {
				break;
			}
			this.entries[index] = parentEntry;
			this.indices.set(scheduledTimerKey(parentEntry), index);
			index = parent;
		}
		this.entries[index] = entry;
		this.indices.set(scheduledTimerKey(entry), index);
		while (true) {
			const leftIndex = index * 2 + 1;
			const rightIndex = leftIndex + 1;
			const left = this.entries[leftIndex];
			const right = this.entries[rightIndex];
			if (!left) {
				break;
			}
			const childIndex =
				right && compareTimers(right, left) < 0 ? rightIndex : leftIndex;
			const child = this.entries[childIndex]!;
			const current = this.entries[index]!;
			if (compareTimers(current, child) <= 0) {
				break;
			}
			this.entries[index] = child;
			this.indices.set(scheduledTimerKey(child), index);
			this.entries[childIndex] = current;
			this.indices.set(scheduledTimerKey(current), childIndex);
			index = childIndex;
		}
	}
}

function scheduledTimerKey(entry: ScheduledTimer): string {
	return JSON.stringify([entry.token, entry.timestamp]);
}

interface KeyedProcessSnapshot<K> {
	readonly version: 1;
	readonly state: KeyedStateSnapshot<K>;
	readonly timers: ReadonlyMap<string, TimerBucket<K>>;
	readonly processingTimers?: ReadonlyMap<string, TimerBucket<K>>;
	readonly additionalState?: unknown;
	readonly currentWatermark: number;
}

export interface KeyedProcessStateExtension {
	restore(snapshot: unknown): unknown;
	snapshot(state: unknown): unknown;
}

export type KeyedProcessAdditionalStateRescaler = (
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
) => ReadonlyMap<number | undefined, unknown>;

export function keyedProcessTransform<K, I, O>(
	selector: (value: I) => MaybePromise<K>,
	processor: KeyedProcessFunction<K, I, O>,
	getOperatorId: () => number,
	subtaskIndex?: number,
	stateExtension?: KeyedProcessStateExtension,
): (
	input: AsyncIterable<StreamElement<I>>,
	context: SourceContext,
) => AsyncIterable<StreamElement<O>> {
	return async function* (input, context) {
		const stateKey = checkpointStateKey(
			"operator",
			getOperatorId(),
			subtaskIndex,
		);
		const restored = context.restoredState.get(stateKey);
		const snapshot = readSnapshot<K>(restored);
		const additionalState = stateExtension?.restore(snapshot?.additionalState);
		const stateBackend = new KeyedStateBackend<K>(
			snapshot?.state,
			subtaskMetricGroup(context.metricGroup, subtaskIndex),
			// Use this subtask's index, not the operator context's: parallel keyed
			// subtasks share one context, and a shared index would make them
			// share (and wipe) one spill directory.
			context.createStateValueStorage?.(
				getOperatorId(),
				subtaskIndex,
				"keyed-state",
			),
		);
		const timers = cloneTimers(snapshot?.timers);
		const processingTimers = cloneTimers(snapshot?.processingTimers);
		const timerQueue = new EventTimeTimerQueue();
		const processingTimerQueue = new EventTimeTimerQueue();
		for (const [token, bucket] of timers) {
			for (const timestamp of bucket.timestamps) {
				timerQueue.push({ token, timestamp });
			}
		}
		for (const [token, bucket] of processingTimers) {
			for (const timestamp of bucket.timestamps) {
				processingTimerQueue.push({ token, timestamp });
			}
		}
		let currentWatermark =
			snapshot?.currentWatermark ?? Number.NEGATIVE_INFINITY;
		const processingTimerScheduler = new ProcessingTimeTimerScheduler(() => {
			return processingTimerQueue.peek()?.timestamp ?? Number.POSITIVE_INFINITY;
		});
		const inputIterator = withAbort(input, context.signal)[
			Symbol.asyncIterator
		]();
		let nextInput = readKeyedProcessInput(inputIterator);
		let nextProcessingTimer: Promise<{ readonly kind: "timer" }> | undefined;
		let inputCompleted = false;
		let opened = false;
		let failing = false;

		try {
			opened = true;
			await processor.open?.(stateBackend);

			while (!inputCompleted) {
				context.signal.throwIfAborted();
				if (!nextProcessingTimer) {
					nextProcessingTimer = processingTimerScheduler
						.waitUntilDue()
						.then(() => ({ kind: "timer" as const }));
				}
				const next = await Promise.race([nextInput, nextProcessingTimer]);
				if (next.kind === "timer") {
					nextProcessingTimer = undefined;
					yield* fireDueTimers(
						Date.now(),
						"processing-time",
						processor,
						stateBackend,
						timers,
						timerQueue,
						processingTimerQueue,
						processingTimers,
						processingTimerScheduler,
						() => currentWatermark,
					);
					continue;
				}
				if (next.kind === "error") throw next.error;
				if (next.result.done) {
					inputCompleted = true;
					break;
				}
				nextInput = readKeyedProcessInput(inputIterator);
				const element = next.result.value;
				if (isStreamCheckpointBarrier(element)) {
					if (element.isTerminal) {
						currentWatermark = Number.POSITIVE_INFINITY;
						yield* fireDueTimers(
							currentWatermark,
							"event-time",
							processor,
							stateBackend,
							timers,
							timerQueue,
							processingTimerQueue,
							processingTimers,
							processingTimerScheduler,
							() => currentWatermark,
						);
						yield { kind: "watermark", timestamp: currentWatermark };
					}
					yield withCheckpointState(element, stateKey, {
						version: 1,
						state: stateBackend.snapshot(),
						timers,
						processingTimers,
						...(stateExtension && {
							additionalState: stateExtension.snapshot(additionalState),
						}),
						currentWatermark,
					} satisfies KeyedProcessSnapshot<K>);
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
						processor,
						stateBackend,
						timers,
						timerQueue,
						processingTimerQueue,
						processingTimers,
						processingTimerScheduler,
						() => currentWatermark,
					);
					yield element;
					continue;
				}
				if (isStreamWatermarkStatus(element)) {
					yield element;
					continue;
				}

				const routed = readRoutedKey<I, K>(element);
				const key = routed.found
					? (routed.key as K)
					: await selector(element.value);
				stateBackend.setCurrentKey(key);
				const emitted: StreamElement<O>[] = [];
				const timerService = createTimerService(
					key,
					timers,
					timerQueue,
					processingTimerQueue,
					processingTimers,
					processingTimerScheduler,
					() => currentWatermark,
				);
				try {
					await processor.processElement(
						element.value,
						{
							key,
							timestamp: element.timestamp,
							currentWatermark,
							timerService: () => timerService,
							output: <T>(
								tag: OutputTag<T>,
								value: T,
								outputTimestamp = element.timestamp,
							) => {
								emitted.push({
									kind: "side-output",
									tagId: tag.id,
									value,
									timestamp: outputTimestamp,
								});
							},
						},
						collector(emitted, element.timestamp),
					);
				} finally {
					stateBackend.clearCurrentKey();
				}
				yield* emitted;
				yield* fireDueTimers(
					currentWatermark,
					"event-time",
					processor,
					stateBackend,
					timers,
					timerQueue,
					processingTimerQueue,
					processingTimers,
					processingTimerScheduler,
					() => currentWatermark,
				);
			}
			if (currentWatermark < Number.POSITIVE_INFINITY) {
				currentWatermark = Number.POSITIVE_INFINITY;
				yield* fireDueTimers(
					currentWatermark,
					"event-time",
					processor,
					stateBackend,
					timers,
					timerQueue,
					processingTimerQueue,
					processingTimers,
					processingTimerScheduler,
					() => currentWatermark,
				);
				yield { kind: "watermark", timestamp: currentWatermark };
			}
		} catch (error) {
			failing = true;
			throw error;
		} finally {
			processingTimerScheduler.close();
			stateBackend.clearCurrentKey();
			if (!inputCompleted) {
				closeAsyncIteratorWithoutWaiting(inputIterator);
			}
			if (opened) {
				await closeUserFunction(() => processor.close?.(), failing);
			}
		}
	};
}

/**
 * Runs a rich function on a keyed stream. Its runtime context exposes keyed
 * state scoped to each record's key. Snapshots use the keyed process format
 * (without timers), so savepoint rescaling moves state with its key group.
 */
export function keyedRichOperatorTransform<
	K,
	T,
	U,
	F extends KeyedRichFunction<K>,
>(
	createFunction: () => F,
	selector: (value: T) => MaybePromise<K>,
	getOperatorId: () => number,
	operatorName: string,
	transformRecord: (
		operator: F,
		record: StreamRecord<T>,
	) => AsyncIterable<StreamElement<U>>,
): (
	input: AsyncIterable<StreamElement<T>>,
	context: SourceContext,
) => AsyncIterable<StreamElement<U>> {
	return async function* (input, context) {
		context.signal.throwIfAborted();
		const operatorId = getOperatorId();
		const stateKey = checkpointStateKey(
			"operator",
			operatorId,
			context.subtaskIndex,
		);
		const restored = context.restoredState.get(stateKey);
		if (isOperatorStateSnapshot(restored)) {
			throw new Error(
				`Operator ${operatorName} has operator state from a checkpoint taken ` +
					"before keyed rich functions used keyed state; restore it without " +
					"that state",
			);
		}
		const stateBackend = new KeyedStateBackend<K>(
			readSnapshot<K>(restored)?.state,
			subtaskMetricGroup(context.metricGroup, context.subtaskIndex),
			context.createStateValueStorage?.(
				operatorId,
				context.subtaskIndex,
				"keyed-state",
			),
		);
		const operator = createFunction();
		let failing = false;
		try {
			await operator.open?.(
				createKeyedRuntimeContext(
					context,
					operatorId,
					operatorName,
					stateBackend,
				),
			);
			for await (const element of input) {
				context.signal.throwIfAborted();
				if (isStreamCheckpointBarrier(element)) {
					yield withCheckpointState(element, stateKey, {
						version: 1,
						state: stateBackend.snapshot(),
						timers: new Map(),
						currentWatermark: Number.NEGATIVE_INFINITY,
					} satisfies KeyedProcessSnapshot<K>);
					continue;
				}
				if (isStreamControlElement(element)) {
					yield element;
					continue;
				}
				const routed = readRoutedKey<T, K>(element);
				stateBackend.setCurrentKey(
					routed.found ? (routed.key as K) : await selector(element.value),
				);
				try {
					yield* transformRecord(operator, element);
				} finally {
					stateBackend.clearCurrentKey();
				}
			}
		} catch (error) {
			failing = true;
			throw error;
		} finally {
			await closeUserFunction(() => operator.close?.(), failing);
		}
	};
}

type KeyedProcessInputEvent<I> =
	| {
			readonly kind: "input";
			readonly result: IteratorResult<StreamElement<I>>;
	  }
	| { readonly kind: "error"; readonly error: unknown };

function readKeyedProcessInput<I>(
	iterator: AsyncIterator<StreamElement<I>>,
): Promise<KeyedProcessInputEvent<I>> {
	return Promise.resolve()
		.then(() => iterator.next())
		.then(
			(result) => ({ kind: "input" as const, result }),
			(error: unknown) => ({ kind: "error" as const, error }),
		);
}

export function rescaleKeyedProcessState<K>(
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
	rescaleAdditionalState?: KeyedProcessAdditionalStateRescaler,
	oldMaxParallelism = oldParallelism,
	newMaxParallelism = newParallelism,
	oldKeyGroupHashAlgorithm: KeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
	newKeyGroupHashAlgorithm: KeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
): ReadonlyMap<number | undefined, unknown> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	validateKeyGroupParallelism(oldParallelism, oldMaxParallelism);
	validateKeyGroupParallelism(newParallelism, newMaxParallelism);
	if (states.size !== oldParallelism) {
		throw new Error(
			"Keyed process rescaling requires state from every saved subtask",
		);
	}
	const entries = new Map<
		string,
		{ readonly key: K; readonly values: Map<string, unknown> }
	>();
	const descriptorKinds = new Map<string, KeyedStateKind>();
	const timers = new Map<string, TimerBucket<K>>();
	const processingTimers = new Map<string, TimerBucket<K>>();
	const additionalStates = new Map<number | undefined, unknown>();
	let currentWatermark: number | undefined;

	for (const [subtaskIndex, value] of states) {
		validateSavedSubtaskIndex(subtaskIndex, oldParallelism);
		const snapshot = readSnapshot<K>(value);
		if (!snapshot) {
			throw new Error(
				"Keyed process rescaling requires a state snapshot for every saved subtask",
			);
		}
		if ("additionalState" in snapshot) {
			additionalStates.set(subtaskIndex, snapshot.additionalState);
		}
		if (currentWatermark === undefined) {
			currentWatermark = snapshot.currentWatermark;
		} else if (!Object.is(currentWatermark, snapshot.currentWatermark)) {
			throw new Error("Keyed process subtasks have different saved watermarks");
		}
		for (const [name, kind] of snapshot.state.descriptorKinds) {
			const previousKind = descriptorKinds.get(name);
			if (previousKind !== undefined && previousKind !== kind) {
				throw new Error(
					`Keyed state ${name} has inconsistent descriptor kinds`,
				);
			}
			descriptorKinds.set(name, kind);
		}
		for (const [token, entry] of snapshot.state.entries) {
			validateKeyedStateOwner(
				token,
				entry.key,
				subtaskIndex,
				oldParallelism,
				oldMaxParallelism,
				oldKeyGroupHashAlgorithm,
			);
			entries.set(token, cloneCheckpointState(entry));
		}
		for (const [token, bucket] of cloneTimers(snapshot.timers)) {
			validateKeyedStateOwner(
				token,
				bucket.key,
				subtaskIndex,
				oldParallelism,
				oldMaxParallelism,
				oldKeyGroupHashAlgorithm,
			);
			if (timers.has(token)) {
				throw new Error(
					`Keyed process timers contain duplicate key token ${token}`,
				);
			}
			timers.set(token, bucket);
		}
		for (const [token, bucket] of cloneTimers(snapshot.processingTimers)) {
			validateKeyedStateOwner(
				token,
				bucket.key,
				subtaskIndex,
				oldParallelism,
				oldMaxParallelism,
				oldKeyGroupHashAlgorithm,
			);
			if (processingTimers.has(token)) {
				throw new Error(
					`Keyed process timers contain duplicate key token ${token}`,
				);
			}
			processingTimers.set(token, bucket);
		}
	}

	const entryBuckets = Array.from(
		{ length: newParallelism },
		() =>
			new Map<
				string,
				{ readonly key: K; readonly values: Map<string, unknown> }
			>(),
	);
	const timerBuckets = Array.from(
		{ length: newParallelism },
		() => new Map<string, TimerBucket<K>>(),
	);
	const processingTimerBuckets = Array.from(
		{ length: newParallelism },
		() => new Map<string, TimerBucket<K>>(),
	);
	for (const [token, entry] of entries) {
		entryBuckets[
			keyPartitionForToken(
				token,
				newParallelism,
				newMaxParallelism,
				newKeyGroupHashAlgorithm,
			)
		]?.set(token, entry);
	}
	for (const [token, bucket] of timers) {
		timerBuckets[
			keyPartitionForToken(
				token,
				newParallelism,
				newMaxParallelism,
				newKeyGroupHashAlgorithm,
			)
		]?.set(token, bucket);
	}
	for (const [token, bucket] of processingTimers) {
		processingTimerBuckets[
			keyPartitionForToken(
				token,
				newParallelism,
				newMaxParallelism,
				newKeyGroupHashAlgorithm,
			)
		]?.set(token, bucket);
	}

	let redistributedAdditionalState:
		| ReadonlyMap<number | undefined, unknown>
		| undefined;
	if (additionalStates.size > 0) {
		if (!rescaleAdditionalState) {
			throw new Error("Keyed process additional state requires a rescaler");
		}
		redistributedAdditionalState = rescaleAdditionalState(
			additionalStates,
			oldParallelism,
			newParallelism,
		);
		if (redistributedAdditionalState.size !== newParallelism) {
			throw new Error(
				"Keyed process additional state rescaler omitted a subtask",
			);
		}
	}

	const result = new Map<number | undefined, unknown>();
	for (let index = 0; index < newParallelism; index += 1) {
		const subtaskIndex = newParallelism === 1 ? undefined : index;
		result.set(subtaskIndex, {
			version: 1,
			state: {
				version: 1,
				entries: entryBuckets[index]!,
				descriptorKinds,
			},
			timers: timerBuckets[index]!,
			processingTimers: processingTimerBuckets[index]!,
			...(redistributedAdditionalState && {
				additionalState: redistributedAdditionalState.get(subtaskIndex),
			}),
			currentWatermark: currentWatermark!,
		} satisfies KeyedProcessSnapshot<K>);
	}
	return result;
}

function validateSavedSubtaskIndex(
	subtaskIndex: number | undefined,
	parallelism: number,
): void {
	if (
		(parallelism === 1 && subtaskIndex !== undefined) ||
		(parallelism > 1 &&
			(subtaskIndex === undefined ||
				subtaskIndex < 0 ||
				subtaskIndex >= parallelism ||
				!Number.isSafeInteger(subtaskIndex)))
	) {
		throw new Error("Keyed state snapshot has an invalid saved subtask index");
	}
}

function validateKeyedStateOwner<K>(
	token: string,
	key: K,
	subtaskIndex: number | undefined,
	parallelism: number,
	maxParallelism = parallelism,
	keyGroupHashAlgorithm: KeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
): void {
	const expected =
		parallelism === 1
			? undefined
			: keyPartitionForToken(
					token,
					parallelism,
					maxParallelism,
					keyGroupHashAlgorithm,
				);
	if (subtaskIndex !== expected) {
		throw new Error(
			`Keyed state token ${token} is saved under the wrong subtask`,
		);
	}
}

function createTimerService<K>(
	key: K,
	timers: Map<string, TimerBucket<K>>,
	timerQueue: EventTimeTimerQueue,
	processingTimerQueue: EventTimeTimerQueue,
	processingTimers: Map<string, TimerBucket<K>>,
	processingTimerScheduler: ProcessingTimeTimerScheduler,
	getCurrentWatermark: () => number,
): KeyedTimerService {
	const token = keyedValueToken(key);
	const stableKey = cloneCheckpointState(key);
	return {
		currentProcessingTime: () => Date.now(),
		currentWatermark: getCurrentWatermark,
		registerEventTimeTimer(timestamp) {
			validateTimerTimestamp(timestamp);
			let bucket = timers.get(token);
			if (!bucket) {
				bucket = { key: stableKey, timestamps: new Set() };
				timers.set(token, bucket);
			}
			if (!bucket.timestamps.has(timestamp)) {
				bucket.timestamps.add(timestamp);
				timerQueue.push({ token, timestamp });
			}
		},
		deleteEventTimeTimer(timestamp) {
			validateTimerTimestamp(timestamp);
			const bucket = timers.get(token);
			bucket?.timestamps.delete(timestamp);
			timerQueue.remove(token, timestamp);
			if (bucket?.timestamps.size === 0) {
				timers.delete(token);
			}
		},
		registerProcessingTimeTimer(timestamp) {
			validateTimerTimestamp(timestamp);
			let bucket = processingTimers.get(token);
			if (!bucket) {
				bucket = { key: stableKey, timestamps: new Set() };
				processingTimers.set(token, bucket);
			}
			if (!bucket.timestamps.has(timestamp)) {
				bucket.timestamps.add(timestamp);
				processingTimerQueue.push({ token, timestamp });
				processingTimerScheduler.update();
			}
		},
		deleteProcessingTimeTimer(timestamp) {
			validateTimerTimestamp(timestamp);
			const bucket = processingTimers.get(token);
			if (bucket?.timestamps.delete(timestamp)) {
				if (bucket.timestamps.size === 0) processingTimers.delete(token);
				processingTimerQueue.remove(token, timestamp);
				processingTimerScheduler.update();
			}
		},
	};
}

async function* fireDueTimers<K, I, O>(
	time: number,
	timeDomain: "event-time" | "processing-time",
	processor: KeyedProcessFunction<K, I, O>,
	stateBackend: KeyedStateBackend<K>,
	timers: Map<string, TimerBucket<K>>,
	timerQueue: EventTimeTimerQueue,
	processingTimerQueue: EventTimeTimerQueue,
	processingTimers: Map<string, TimerBucket<K>>,
	processingTimerScheduler: ProcessingTimeTimerScheduler,
	getCurrentWatermark: () => number,
): AsyncGenerator<StreamElement<O>, void, unknown> {
	const fired = new Set<string>();
	while (true) {
		let next:
			| { readonly token: string; readonly key: K; readonly timestamp: number }
			| undefined;
		if (timeDomain === "event-time") {
			const candidate = timerQueue.peek();
			if (!candidate || candidate.timestamp > time) return;
			timerQueue.pop();
			const bucket = timers.get(candidate.token)!;
			next = {
				token: candidate.token,
				key: bucket.key,
				timestamp: candidate.timestamp,
			};
		} else {
			const candidate = processingTimerQueue.peek();
			if (!candidate || candidate.timestamp > time) return;
			processingTimerQueue.pop();
			const bucket = processingTimers.get(candidate.token);
			if (!bucket?.timestamps.has(candidate.timestamp)) continue;
			next = {
				token: candidate.token,
				key: bucket.key,
				timestamp: candidate.timestamp,
			};
		}

		const firedKey = JSON.stringify([next.token, next.timestamp]);
		if (fired.has(firedKey)) {
			throw new Error(
				`Keyed process function re-registered ${timeDomain} timer ${next.timestamp} ` +
					"while that timer was firing",
			);
		}
		fired.add(firedKey);
		const domainTimers =
			timeDomain === "event-time" ? timers : processingTimers;
		const bucket = domainTimers.get(next.token);
		bucket?.timestamps.delete(next.timestamp);
		if (bucket?.timestamps.size === 0) {
			domainTimers.delete(next.token);
		}
		if (timeDomain === "processing-time") processingTimerScheduler.update();

		stateBackend.setCurrentKey(next.key);
		const emitted: StreamElement<O>[] = [];
		const timerService = createTimerService(
			next.key,
			timers,
			timerQueue,
			processingTimerQueue,
			processingTimers,
			processingTimerScheduler,
			getCurrentWatermark,
		);
		try {
			await processor.onTimer?.(
				next.timestamp,
				{
					key: next.key,
					timestamp: next.timestamp,
					timeDomain,
					currentWatermark: getCurrentWatermark(),
					timerService: () => timerService,
					output: <T>(
						tag: OutputTag<T>,
						value: T,
						outputTimestamp = next.timestamp,
					) => {
						emitted.push({
							kind: "side-output",
							tagId: tag.id,
							value,
							timestamp: outputTimestamp,
						});
					},
				},
				collector(emitted, next.timestamp),
			);
		} finally {
			stateBackend.clearCurrentKey();
		}
		yield* emitted;
	}
}

function compareTimers(left: ScheduledTimer, right: ScheduledTimer): number {
	return (
		left.timestamp - right.timestamp ||
		(left.token < right.token ? -1 : left.token > right.token ? 1 : 0)
	);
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

function validateTimerTimestamp(timestamp: number): void {
	if (!Number.isSafeInteger(timestamp)) {
		throw new RangeError("Timers require safe integer millisecond timestamps");
	}
}

function readSnapshot<K>(value: unknown): KeyedProcessSnapshot<K> | undefined {
	if (value === undefined) {
		return undefined;
	}
	if (!value || typeof value !== "object") {
		throw new Error("Invalid restored keyed process snapshot");
	}
	const snapshot = value as Partial<KeyedProcessSnapshot<K>>;
	if (
		snapshot.processingTimers !== undefined &&
		!(snapshot.processingTimers instanceof Map)
	) {
		throw new Error("Invalid restored keyed process snapshot");
	}
	if (
		snapshot.version !== 1 ||
		!isKeyedStateSnapshot<K>(snapshot.state) ||
		!(snapshot.timers instanceof Map) ||
		!isValidWatermark(snapshot.currentWatermark)
	) {
		throw new Error("Invalid restored keyed process snapshot");
	}
	return {
		...snapshot,
		processingTimers: cloneTimers(snapshot.processingTimers),
	} as KeyedProcessSnapshot<K>;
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

function cloneTimers<K>(
	timers: ReadonlyMap<string, TimerBucket<K>> | undefined,
): Map<string, TimerBucket<K>> {
	const cloned = new Map<string, TimerBucket<K>>();
	for (const [token, bucket] of timers ?? []) {
		if (
			typeof token !== "string" ||
			!bucket ||
			typeof bucket !== "object" ||
			!(bucket.timestamps instanceof Set)
		) {
			throw new Error("Invalid restored keyed timers");
		}
		const keyToken = keyedValueToken(bucket.key);
		if (keyToken !== token) {
			throw new Error("Restored keyed timer key does not match its token");
		}
		const timestamps = new Set<number>();
		for (const timestamp of bucket.timestamps) {
			validateTimerTimestamp(timestamp);
			timestamps.add(timestamp);
		}
		cloned.set(token, { key: bucket.key, timestamps });
	}
	return cloned;
}
