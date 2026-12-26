import {
	awaitWithAbort,
	closeAsyncIteratorWithoutWaiting,
	withAbort,
} from "./async-iterable.js";
import {
	checkpointStateKey,
	withIsolatedCheckpointState,
} from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import {
	captureCheckpointState,
	mapCheckpointState,
} from "./checkpoint-pending.js";
import { EventLoopSlicer } from "./event-loop-slicer.js";
import {
	closeUserFunction,
	createKeyedRuntimeContext,
} from "./rich-functions.js";
import type { KeyedRichFunction } from "./rich-functions.js";
import {
	isKeyedStateSnapshot,
	isKeyedStateSnapshotHeader,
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
	enabledTtlConfigurations,
	mergeStateTtlConfigurations,
	type ResolvedStateTtlConfig,
} from "./state-ttl.js";
import {
	isStreamCheckpointBarrier,
	isStreamControlElement,
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
	type OutputTag,
	resumedWatermark,
} from "./types.js";
import { subtaskMetricGroup } from "./metrics.js";
import {
	ProcessingTimerRace,
	ProcessingTimeTimerScheduler,
} from "./processing-time.js";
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

/**
 * Event-time timers for the current key. Timers are kept per key and
 * timestamp, so registering one twice has no extra effect. They are
 * included in checkpoints.
 */
export interface EventTimeTimerService {
	/** Returns the operator's current watermark, `-Infinity` before the first. */
	currentWatermark(): number;
	/**
	 * Registers a timer that fires once the watermark reaches `timestamp`.
	 * A timer at or before the current watermark fires on the next advancing watermark.
	 * When the input ends, all remaining timers fire.
	 *
	 * @throws RangeError when `timestamp` is not a safe integer.
	 */
	registerEventTimeTimer(timestamp: number): void;
	/**
	 * Deletes the timer at `timestamp`, if there is one.
	 *
	 * @throws RangeError when `timestamp` is not a safe integer.
	 */
	deleteEventTimeTimer(timestamp: number): void;
}

/** Event-time and processing-time timers for the current key. */
export interface KeyedTimerService extends EventTimeTimerService {
	/** Returns the current time, `Date.now()`. */
	currentProcessingTime(): number;
	/**
	 * Registers a timer that fires once `Date.now()` reaches `timestamp`,
	 * while the input is still being read. It does not fire after the input
	 * ends.
	 *
	 * @throws RangeError when `timestamp` is not a safe integer.
	 */
	registerProcessingTimeTimer(timestamp: number): void;
	/**
	 * Deletes the processing-time timer at `timestamp`, if there is one.
	 *
	 * @throws RangeError when `timestamp` is not a safe integer.
	 */
	deleteProcessingTimeTimer(timestamp: number): void;
}

const terminalEventTimeTimer = Symbol("terminalEventTimeTimer");

type InternalKeyedTimerService = KeyedTimerService & {
	[terminalEventTimeTimer](enabled: boolean): void;
};

/** @internal Schedule or remove a timer for the terminal watermark. */
export function setTerminalEventTimeTimer(
	service: KeyedTimerService,
	enabled: boolean,
): void {
	const setTimer = (service as InternalKeyedTimerService)[
		terminalEventTimeTimer
	];
	if (!setTimer) throw new Error("Terminal event-time timers are unavailable");
	setTimer(enabled);
}

/** Context of one `KeyedProcessFunction.processElement()` call. */
export interface KeyedProcessContext<K> {
	/** The key of the record being processed. */
	readonly key: K;
	/** The timestamp of the record, if it has one. */
	readonly timestamp: number | undefined;
	/** The operator's watermark when the call started. */
	readonly currentWatermark: number;
	/** Returns the timers of the current key. */
	timerService(): KeyedTimerService;
	/**
	 * Sends `value` to the side output `tag`. The timestamp defaults to the
	 * record's. Outputs are emitted when the call resolves.
	 */
	output<T>(tag: OutputTag<T>, value: T, timestamp?: number): void;
}

/** Context of one `onTimer()` call. */
export interface KeyedOnTimerContext<K> extends KeyedProcessContext<K> {
	/** The timer's timestamp, which outputs get by default. */
	readonly timestamp: number;
	/** Whether an event-time or a processing-time timer fired. */
	readonly timeDomain: "event-time" | "processing-time";
}

/** Collects the outputs of a process function call. */
export interface StreamCollector<T> {
	/**
	 * Emits `value` when the call resolves. The timestamp defaults to that
	 * of the record or timer being processed.
	 */
	collect(value: T, timestamp?: number): void;
}

/**
 * Processes each record of a keyed stream, with keyed state and timers, for
 * `KeyedStream.process()`. The runtime calls `open()` before the first
 * record, `processElement()` for each record and `onTimer()` for each timer,
 * both with the state of the current key, and `close()` when the input ends
 * or the attempt fails. Keyed state and timers are included in checkpoints.
 */
export interface KeyedProcessFunction<K, I, O> {
	/**
	 * Called once per attempt before the first record. Get state handles
	 * here; they act on the current key in later calls.
	 */
	open?(runtimeContext: KeyedStateContext<K>): MaybePromise<void>;
	/** Called for each record. */
	processElement(
		value: I,
		context: KeyedProcessContext<K>,
		output: StreamCollector<O>,
	): MaybePromise<void>;
	/**
	 * Called when a timer fires. A timer registered again for the same
	 * timestamp waits until time advances again.
	 */
	onTimer?(
		timestamp: number,
		context: KeyedOnTimerContext<K>,
		output: StreamCollector<O>,
	): MaybePromise<void>;
	/**
	 * Called once when the input ends or the attempt fails. When the attempt
	 * is already failing, an error from `close()` is ignored.
	 */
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

/**
 * A binary min-heap of timers that can also remove an entry by its ID. Keyed
 * and co-process timer services share it.
 */
export class TimerHeap<E, Id> {
	private readonly entries: E[] = [];
	private readonly indices = new Map<Id, number>();

	constructor(
		private readonly compare: (left: E, right: E) => number,
		private readonly idOf: (entry: E) => Id,
	) {}

	/** Adds an entry. Callers queue each ID at most once. */
	push(entry: E): void {
		this.entries.push(entry);
		this.siftUp(this.entries.length - 1);
	}

	peek(): E | undefined {
		return this.entries[0];
	}

	has(id: Id): boolean {
		return this.indices.has(id);
	}

	pop(): E {
		const first = this.entries[0]!;
		const last = this.entries.pop()!;
		this.indices.delete(this.idOf(first));
		if (this.entries.length > 0) {
			this.place(last, 0);
			this.siftDown(0);
		}
		return first;
	}

	remove(id: Id): void {
		const index = this.indices.get(id);
		if (index === undefined) return;
		const last = this.entries.pop()!;
		this.indices.delete(id);
		if (index === this.entries.length) return;
		this.place(last, index);
		this.siftDown(this.siftUp(index));
	}

	private place(entry: E, index: number): void {
		this.entries[index] = entry;
		this.indices.set(this.idOf(entry), index);
	}

	/** Moves the entry at `start` toward the root and returns its new index. */
	private siftUp(start: number): number {
		let index = start;
		const entry = this.entries[index]!;
		while (index > 0) {
			const parent = Math.floor((index - 1) / 2);
			const parentEntry = this.entries[parent]!;
			if (this.compare(parentEntry, entry) <= 0) break;
			this.place(parentEntry, index);
			index = parent;
		}
		this.place(entry, index);
		return index;
	}

	private siftDown(start: number): void {
		let index = start;
		const entry = this.entries[index]!;
		while (true) {
			const left = index * 2 + 1;
			if (left >= this.entries.length) break;
			const right = left + 1;
			const child =
				right < this.entries.length &&
				this.compare(this.entries[right]!, this.entries[left]!) < 0
					? right
					: left;
			const childEntry = this.entries[child]!;
			if (this.compare(entry, childEntry) <= 0) break;
			this.place(childEntry, index);
			index = child;
		}
		this.place(entry, index);
	}
}

function scheduledTimerKey(entry: ScheduledTimer): string {
	return JSON.stringify([entry.token, entry.timestamp]);
}

function keyedTimerHeap(): TimerHeap<ScheduledTimer, string> {
	return new TimerHeap(compareTimers, scheduledTimerKey);
}

export type TimeDomain = "event-time" | "processing-time";

/**
 * The event-time and processing-time timers of one keyed process subtask,
 * with the subtask's current watermark.
 */
class KeyedTimers<K> {
	readonly eventTimers: Map<string, TimerBucket<K>>;
	readonly processingTimers: Map<string, TimerBucket<K>>;
	currentWatermark: number;
	private readonly eventQueue = keyedTimerHeap();
	private readonly processingQueue = keyedTimerHeap();
	private readonly scheduler = new ProcessingTimeTimerScheduler(
		() =>
			(this.processingQueue.peek()?.timestamp ?? Number.POSITIVE_INFINITY) + 1,
	);

	constructor(snapshot: KeyedProcessSnapshot<K> | undefined) {
		this.eventTimers = cloneTimers(snapshot?.timers, true);
		this.processingTimers = cloneTimers(snapshot?.processingTimers);
		for (const [timers, queue] of [
			[this.eventTimers, this.eventQueue],
			[this.processingTimers, this.processingQueue],
		] as const) {
			for (const [token, bucket] of timers) {
				for (const timestamp of bucket.timestamps) {
					queue.push({ token, timestamp });
				}
			}
		}
		this.currentWatermark = resumedWatermark(snapshot?.currentWatermark);
	}

	/** Races input reads against this operator's processing-time timers. */
	processingTimerRace(): ProcessingTimerRace {
		return new ProcessingTimerRace(this.scheduler);
	}

	close(): void {
		this.scheduler.close();
	}

	recordContext<O>(
		key: K,
		timestamp: number | undefined,
		emitted: StreamElement<O>[],
	): KeyedProcessContext<K> {
		const timerService = this.timerService(key);
		return {
			key,
			timestamp,
			currentWatermark: this.currentWatermark,
			timerService: () => timerService,
			output: sideOutputCollector(emitted, timestamp),
		};
	}

	timerService(key: K): KeyedTimerService {
		const token = keyedValueToken(key);
		const stableKey = cloneCheckpointState(key);
		const register = (
			domain: TimeDomain,
			timestamp: number,
			terminal = false,
		) => {
			validateTimerTimestamp(timestamp, terminal);
			const timers = this.domainTimers(domain);
			let bucket = timers.get(token);
			if (!bucket) {
				bucket = { key: stableKey, timestamps: new Set() };
				timers.set(token, bucket);
			}
			if (bucket.timestamps.has(timestamp)) return;
			bucket.timestamps.add(timestamp);
			this.domainQueue(domain).push({ token, timestamp });
			if (domain === "processing-time") this.scheduler.update();
		};
		const remove = (
			domain: TimeDomain,
			timestamp: number,
			terminal = false,
		) => {
			validateTimerTimestamp(timestamp, terminal);
			const timers = this.domainTimers(domain);
			const bucket = timers.get(token);
			if (!bucket?.timestamps.delete(timestamp)) return;
			if (bucket.timestamps.size === 0) timers.delete(token);
			this.domainQueue(domain).remove(scheduledTimerKey({ token, timestamp }));
			if (domain === "processing-time") this.scheduler.update();
		};
		const service: InternalKeyedTimerService = {
			currentProcessingTime: () => Date.now(),
			currentWatermark: () => this.currentWatermark,
			registerEventTimeTimer: (timestamp) => register("event-time", timestamp),
			deleteEventTimeTimer: (timestamp) => remove("event-time", timestamp),
			registerProcessingTimeTimer: (timestamp) =>
				register("processing-time", timestamp),
			deleteProcessingTimeTimer: (timestamp) =>
				remove("processing-time", timestamp),
			[terminalEventTimeTimer]: (enabled) => {
				if (enabled) register("event-time", Number.POSITIVE_INFINITY, true);
				else remove("event-time", Number.POSITIVE_INFINITY, true);
			},
		};
		return service;
	}

	/**
	 * Fires every timer of `timeDomain` that is due at `time`, in order,
	 * including timers that the callbacks register at or before `time`. A
	 * timer that a callback registers again after it fired in this call is
	 * behind the watermark, so it waits for the next advance, as other
	 * overdue timers do; firing it again here could loop forever.
	 */
	async *fireDue<I, O>(
		time: number,
		timeDomain: TimeDomain,
		processor: KeyedProcessFunction<K, I, O>,
		stateBackend: KeyedStateBackend<K>,
	): AsyncGenerator<StreamElement<O>, void, unknown> {
		const timers = this.domainTimers(timeDomain);
		const queue = this.domainQueue(timeDomain);
		const fired = new Set<string>();
		const deferred = new Map<string, ScheduledTimer>();
		try {
			while (true) {
				const candidate = queue.peek();
				if (!candidate || candidate.timestamp > time) return;
				queue.pop();
				const bucket = timers.get(candidate.token);
				if (!bucket?.timestamps.has(candidate.timestamp)) continue;
				const { key } = bucket;
				const { timestamp } = candidate;
				const firedKey = scheduledTimerKey(candidate);
				if (fired.has(firedKey)) {
					deferred.set(firedKey, candidate);
					continue;
				}
				fired.add(firedKey);
				bucket.timestamps.delete(timestamp);
				if (bucket.timestamps.size === 0) timers.delete(candidate.token);
				if (timeDomain === "processing-time") this.scheduler.update();
				yield* this.fireTimer(
					key,
					timestamp,
					timeDomain,
					processor,
					stateBackend,
				);
			}
		} finally {
			this.requeue(timeDomain, deferred.values());
		}
	}

	private async *fireTimer<I, O>(
		key: K,
		timestamp: number,
		timeDomain: TimeDomain,
		processor: KeyedProcessFunction<K, I, O>,
		stateBackend: KeyedStateBackend<K>,
	): AsyncGenerator<StreamElement<O>, void, unknown> {
		stateBackend.setCurrentKey(key);
		const emitted: StreamElement<O>[] = [];
		const timerService = this.timerService(key);
		try {
			await processor.onTimer?.(
				timestamp,
				{
					key,
					timestamp,
					timeDomain,
					currentWatermark: this.currentWatermark,
					timerService: () => timerService,
					output: sideOutputCollector(emitted, timestamp),
				},
				collector(emitted, timestamp),
			);
		} finally {
			stateBackend.clearCurrentKey();
		}
		yield* emitted;
	}

	/** Queues deferred timers again unless a callback deleted them. */
	private requeue(
		timeDomain: TimeDomain,
		entries: Iterable<ScheduledTimer>,
	): void {
		const timers = this.domainTimers(timeDomain);
		const queue = this.domainQueue(timeDomain);
		let changed = false;
		for (const entry of entries) {
			if (
				timers.get(entry.token)?.timestamps.has(entry.timestamp) &&
				!queue.has(scheduledTimerKey(entry))
			) {
				queue.push(entry);
				changed = true;
			}
		}
		if (changed && timeDomain === "processing-time") this.scheduler.update();
	}

	private domainTimers(domain: TimeDomain): Map<string, TimerBucket<K>> {
		return domain === "event-time" ? this.eventTimers : this.processingTimers;
	}

	private domainQueue(domain: TimeDomain): TimerHeap<ScheduledTimer, string> {
		return domain === "event-time" ? this.eventQueue : this.processingQueue;
	}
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

function captureKeyedProcessState<K>(
	backend: KeyedStateBackend<K>,
	timers: KeyedTimers<K>,
	signal: AbortSignal,
	extension: KeyedProcessStateExtension | undefined,
	additionalState: unknown,
) {
	const state = captureCheckpointState(backend, signal);
	const metadata = {
		version: 1 as const,
		timers: cloneCheckpointState(timers.eventTimers),
		processingTimers: cloneCheckpointState(timers.processingTimers),
		...(extension && {
			additionalState: cloneCheckpointState(
				extension.snapshot(additionalState),
			),
		}),
		currentWatermark: timers.currentWatermark,
	};
	return mapCheckpointState(
		state,
		(value) =>
			({
				...metadata,
				state: value,
			}) satisfies KeyedProcessSnapshot<K>,
	);
}

export function keyedProcessTransform<K, I, O>(
	selector: (value: I) => MaybePromise<K>,
	processor: KeyedProcessFunction<K, I, O>,
	getOperatorId: () => number,
	subtaskIndex?: number,
	stateExtension?: KeyedProcessStateExtension,
	drainProcessingTimeWindows = false,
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
		const snapshot = readSnapshot<K>(context.restoredState.get(stateKey), true);
		const stateBackend = await KeyedStateBackend.restore<K>(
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
			context.signal,
		);
		const additionalState = stateExtension?.restore(snapshot?.additionalState);
		const timers = new KeyedTimers<K>(snapshot);
		const fireDue = (time: number, timeDomain: TimeDomain) =>
			timers.fireDue(time, timeDomain, processor, stateBackend);
		async function* finishEventTime(): AsyncGenerator<StreamElement<O>> {
			while (drainProcessingTimeWindows && timers.processingTimers.size > 0) {
				await awaitWithAbort(processingTimer.next(), context.signal);
				yield* fireDue(Date.now() - 1, "processing-time");
			}
			timers.currentWatermark = Number.POSITIVE_INFINITY;
			yield* fireDue(timers.currentWatermark, "event-time");
			yield { kind: "watermark", timestamp: timers.currentWatermark };
		}
		const inputIterator = withAbort(input, context.signal)[
			Symbol.asyncIterator
		]();
		let nextInput = readInputEvent(inputIterator);
		const processingTimer = timers.processingTimerRace();
		let inputCompleted = false;
		let opened = false;
		let failing = false;
		const slicer = new EventLoopSlicer();

		try {
			opened = true;
			await processor.open?.(stateBackend);

			while (!inputCompleted) {
				context.signal.throwIfAborted();
				if (slicer.due()) await slicer.yield();
				const next = await processingTimer.next(nextInput);
				if (next.kind === "timer") {
					yield* fireDue(Date.now() - 1, "processing-time");
					continue;
				}
				if (next.kind === "error") throw next.error;
				if (next.result.done) {
					inputCompleted = true;
					break;
				}
				nextInput = readInputEvent(inputIterator);
				const element = next.result.value;
				if (isStreamCheckpointBarrier(element)) {
					if (
						element.isTerminal &&
						timers.currentWatermark < Number.POSITIVE_INFINITY
					)
						yield* finishEventTime();
					yield withIsolatedCheckpointState(
						element,
						stateKey,
						captureKeyedProcessState(
							stateBackend,
							timers,
							context.signal,
							stateExtension,
							additionalState,
						),
					);
					continue;
				}
				if (isStreamWatermark(element)) {
					// Hold the final watermark until the last processing-time results.
					if (
						drainProcessingTimeWindows &&
						element.timestamp === Number.POSITIVE_INFINITY
					)
						continue;
					if (element.timestamp > timers.currentWatermark) {
						timers.currentWatermark = element.timestamp;
						yield* fireDue(timers.currentWatermark, "event-time");
						yield element;
					}
					continue;
				}
				if (isStreamSideOutput(element) || isStreamWatermarkStatus(element)) {
					yield element;
					continue;
				}
				const routed = readRoutedKey<I, K>(element);
				const key = routed.found
					? (routed.key as K)
					: await selector(element.value);
				const emitted: StreamElement<O>[] = [];
				stateBackend.setCurrentKey(key);
				try {
					// Call without an extra await so a synchronous failure closes the
					// input in the same turn it was thrown.
					await processor.processElement(
						element.value,
						timers.recordContext(key, element.timestamp, emitted),
						collector(emitted, element.timestamp),
					);
				} finally {
					stateBackend.clearCurrentKey();
				}
				yield* emitted;
			}
			if (timers.currentWatermark < Number.POSITIVE_INFINITY) {
				yield* finishEventTime();
			}
		} catch (error) {
			failing = true;
			throw error;
		} finally {
			timers.close();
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
		const stateBackend = await KeyedStateBackend.restore<K>(
			readSnapshot<K>(restored, true)?.state,
			subtaskMetricGroup(context.metricGroup, context.subtaskIndex),
			context.createStateValueStorage?.(
				operatorId,
				context.subtaskIndex,
				"keyed-state",
			),
			context.signal,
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
					yield withIsolatedCheckpointState(
						element,
						stateKey,
						mapCheckpointState(
							captureCheckpointState(stateBackend, context.signal),
							(state) =>
								({
									version: 1 as const,
									state,
									timers: new Map(),
									currentWatermark: Number.NEGATIVE_INFINITY,
								}) satisfies KeyedProcessSnapshot<K>,
						),
					);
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

/** One step of an operator input: the next element, the end, or a failure. */
export type InputEvent<T> =
	| { readonly kind: "input"; readonly result: IteratorResult<T> }
	| { readonly kind: "error"; readonly error: unknown };

/** Reads the next input element without rejecting, so it can race timers. */
export function readInputEvent<T>(
	iterator: AsyncIterator<T>,
): Promise<InputEvent<T>> {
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
	const merged = mergeKeyedProcessSnapshots<K>(states, {
		parallelism: oldParallelism,
		maxParallelism: oldMaxParallelism,
		hashAlgorithm: oldKeyGroupHashAlgorithm,
	});
	const newLayout: KeyGroupLayout = {
		parallelism: newParallelism,
		maxParallelism: newMaxParallelism,
		hashAlgorithm: newKeyGroupHashAlgorithm,
	};
	const entryBuckets = partitionByKeyToken(merged.entries, newLayout);
	const timerBuckets = partitionByKeyToken(merged.timers, newLayout);
	const processingTimerBuckets = partitionByKeyToken(
		merged.processingTimers,
		newLayout,
	);
	const redistributedAdditionalState = rescaleKeyedAdditionalState(
		merged.additionalStates,
		oldParallelism,
		newParallelism,
		rescaleAdditionalState,
	);

	const ttlConfigurations = enabledTtlConfigurations(merged.ttlConfigurations);
	const result = new Map<number | undefined, unknown>();
	for (let index = 0; index < newParallelism; index += 1) {
		const subtaskIndex = newParallelism === 1 ? undefined : index;
		result.set(subtaskIndex, {
			version: 1,
			state: {
				version: 1,
				entries: entryBuckets[index]!,
				descriptorKinds: merged.descriptorKinds,
				...(ttlConfigurations.size > 0 && { ttlConfigurations }),
			},
			timers: timerBuckets[index]!,
			processingTimers: processingTimerBuckets[index]!,
			...(redistributedAdditionalState && {
				additionalState: redistributedAdditionalState.get(subtaskIndex),
			}),
			currentWatermark: merged.currentWatermark!,
		} satisfies KeyedProcessSnapshot<K>);
	}
	return result;
}

/** How keys were, or will be, spread across the subtasks of an operator. */
interface KeyGroupLayout {
	readonly parallelism: number;
	readonly maxParallelism: number;
	readonly hashAlgorithm: KeyGroupHashAlgorithm;
}

interface KeyedStateEntry<K> {
	readonly key: K;
	readonly values: Map<string, unknown>;
}

/** The keyed process state of every saved subtask, combined by key token. */
interface MergedKeyedProcessState<K> {
	readonly entries: Map<string, KeyedStateEntry<K>>;
	readonly descriptorKinds: Map<string, KeyedStateKind>;
	readonly ttlConfigurations: Map<string, ResolvedStateTtlConfig | undefined>;
	readonly timers: Map<string, TimerBucket<K>>;
	readonly processingTimers: Map<string, TimerBucket<K>>;
	readonly additionalStates: Map<number | undefined, unknown>;
	currentWatermark: number | undefined;
}

/**
 * Validates the saved snapshot of every subtask, checks that each key was
 * saved by the subtask that owned it, and combines the snapshots.
 */
function mergeKeyedProcessSnapshots<K>(
	states: ReadonlyMap<number | undefined, unknown>,
	layout: KeyGroupLayout,
): MergedKeyedProcessState<K> {
	const merged: MergedKeyedProcessState<K> = {
		entries: new Map(),
		descriptorKinds: new Map(),
		ttlConfigurations: new Map(),
		timers: new Map(),
		processingTimers: new Map(),
		additionalStates: new Map(),
		currentWatermark: undefined,
	};
	for (const [subtaskIndex, value] of states) {
		validateSavedSubtaskIndex(subtaskIndex, layout.parallelism);
		const snapshot = readSnapshot<K>(value);
		if (!snapshot) {
			throw new Error(
				"Keyed process rescaling requires a state snapshot for every saved subtask",
			);
		}
		if ("additionalState" in snapshot) {
			merged.additionalStates.set(subtaskIndex, snapshot.additionalState);
		}
		if (merged.currentWatermark === undefined) {
			merged.currentWatermark = snapshot.currentWatermark;
		} else if (!Object.is(merged.currentWatermark, snapshot.currentWatermark)) {
			throw new Error("Keyed process subtasks have different saved watermarks");
		}
		for (const [name, kind] of snapshot.state.descriptorKinds) {
			const previousKind = merged.descriptorKinds.get(name);
			if (previousKind !== undefined && previousKind !== kind) {
				throw new Error(
					`Keyed state ${name} has inconsistent descriptor kinds`,
				);
			}
			merged.descriptorKinds.set(name, kind);
		}
		mergeStateTtlConfigurations(merged.ttlConfigurations, snapshot.state);
		const validateOwner = (token: string, key: K) =>
			validateKeyedStateOwner(
				token,
				key,
				subtaskIndex,
				layout.parallelism,
				layout.maxParallelism,
				layout.hashAlgorithm,
			);
		for (const [token, entry] of snapshot.state.entries) {
			validateOwner(token, entry.key);
			merged.entries.set(token, cloneCheckpointState(entry));
		}
		mergeTimerBuckets(merged.timers, snapshot.timers, validateOwner, true);
		mergeTimerBuckets(
			merged.processingTimers,
			snapshot.processingTimers,
			validateOwner,
		);
	}
	return merged;
}

function mergeTimerBuckets<K>(
	target: Map<string, TimerBucket<K>>,
	source: ReadonlyMap<string, TimerBucket<K>> | undefined,
	validateOwner: (token: string, key: K) => void,
	allowTerminal = false,
): void {
	for (const [token, bucket] of cloneTimers(source, allowTerminal)) {
		validateOwner(token, bucket.key);
		if (target.has(token)) {
			throw new Error(
				`Keyed process timers contain duplicate key token ${token}`,
			);
		}
		target.set(token, bucket);
	}
}

/** Splits values by the subtask that owns each key token in `layout`. */
function partitionByKeyToken<V>(
	values: ReadonlyMap<string, V>,
	layout: KeyGroupLayout,
): Map<string, V>[] {
	const partitions = Array.from(
		{ length: layout.parallelism },
		() => new Map<string, V>(),
	);
	for (const [token, value] of values) {
		partitions[
			keyPartitionForToken(
				token,
				layout.parallelism,
				layout.maxParallelism,
				layout.hashAlgorithm,
			)
		]?.set(token, value);
	}
	return partitions;
}

function rescaleKeyedAdditionalState(
	additionalStates: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
	rescaleAdditionalState: KeyedProcessAdditionalStateRescaler | undefined,
): ReadonlyMap<number | undefined, unknown> | undefined {
	if (additionalStates.size === 0) return undefined;
	if (!rescaleAdditionalState) {
		throw new Error("Keyed process additional state requires a rescaler");
	}
	const redistributed = rescaleAdditionalState(
		additionalStates,
		oldParallelism,
		newParallelism,
	);
	if (redistributed.size !== newParallelism) {
		throw new Error(
			"Keyed process additional state rescaler omitted a subtask",
		);
	}
	return redistributed;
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
	_key: K,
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

function compareTimers(left: ScheduledTimer, right: ScheduledTimer): number {
	return (
		left.timestamp - right.timestamp ||
		(left.token < right.token ? -1 : left.token > right.token ? 1 : 0)
	);
}

/** Collects records; each inherits `timestamp` unless it passes its own. */
export function collector<T>(
	emitted: StreamElement<T>[],
	timestamp: number | undefined,
): StreamCollector<T> {
	return {
		collect(value, outputTimestamp = timestamp) {
			if (outputTimestamp !== undefined)
				validateTimerTimestamp(outputTimestamp);
			emitted.push({ value, timestamp: outputTimestamp });
		},
	};
}

/**
 * Collects side-output records; each inherits `timestamp` unless it passes
 * its own.
 */
export function sideOutputCollector(
	emitted: StreamElement<unknown>[],
	timestamp: number | undefined,
): <T>(tag: OutputTag<T>, value: T, outputTimestamp?: number) => void {
	return (tag, value, outputTimestamp = timestamp) => {
		if (outputTimestamp !== undefined) validateTimerTimestamp(outputTimestamp);
		emitted.push({
			kind: "side-output",
			tagId: tag.id,
			value,
			timestamp: outputTimestamp,
		});
	};
}

function validateTimerTimestamp(
	timestamp: number,
	allowTerminal = false,
): void {
	if (
		!Number.isSafeInteger(timestamp) &&
		!(allowTerminal && timestamp === Number.POSITIVE_INFINITY)
	) {
		throw new RangeError("Timers require safe integer millisecond timestamps");
	}
}

function readSnapshot<K>(
	value: unknown,
	deferKeyedValidation = false,
): KeyedProcessSnapshot<K> | undefined {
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
		!(deferKeyedValidation
			? isKeyedStateSnapshotHeader<K>(snapshot.state)
			: isKeyedStateSnapshot<K>(snapshot.state)) ||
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

export function isValidWatermark(value: unknown): value is number {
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
	allowTerminal = false,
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
			validateTimerTimestamp(timestamp, allowTerminal);
			timestamps.add(timestamp);
		}
		cloned.set(token, { key: bucket.key, timestamps });
	}
	return cloned;
}
