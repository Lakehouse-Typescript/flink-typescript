import {
	closeAsyncIteratorWithoutWaiting,
	mergeStreamElements,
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
	isOperatorStateSnapshot,
	OperatorStateBackend,
	rescaleOperatorState,
} from "./managed-state.js";
import type { OperatorStateSnapshot } from "./managed-state.js";
import type { StreamCollector } from "./keyed-process-function.js";
import {
	closeUserFunction,
	createOperatorRuntimeContext,
	rejectSharedParallelInstance,
	type OperatorRuntimeContext,
} from "./rich-functions.js";
import {
	collector,
	isValidWatermark,
	keyedProcessTransform,
	readInputEvent,
	sideOutputCollector,
	TimerHeap,
	type InputEvent,
	type KeyedOnTimerContext,
	type KeyedProcessContext,
	type KeyedProcessFunction,
	type TimeDomain,
} from "./keyed-process-function.js";
import type { KeyedStateContext } from "./managed-state.js";
import type { KeyedTimerService } from "./keyed-process-function.js";
import {
	ProcessingTimerRace,
	ProcessingTimeTimerScheduler,
} from "./processing-time.js";
import type {
	MaybePromise,
	SourceContext,
	StreamElement,
	StreamRecord,
} from "./types.js";
import {
	isStreamCheckpointBarrier,
	isStreamControlElement,
	isStreamWatermark,
	type OutputTag,
	resumedWatermark,
} from "./types.js";
import { readRoutedKey, validateParallelism } from "./local-exchange.js";

/**
 * Timers of one non-keyed co-process subtask, at most one per timestamp
 * and time domain. They are included in checkpoints.
 */
export interface CoProcessTimerService {
	/** Returns the current time, `Date.now()`. */
	currentProcessingTime(): number;
	/** Returns the subtask's watermark when the current call started. */
	currentWatermark(): number;
	/**
	 * Registers a timer that fires once the watermark reaches `timestamp`.
	 * A timer at or before the current watermark fires on the next advancing watermark.
	 * When the input ends, all remaining event-time timers fire.
	 *
	 * @throws RangeError when `timestamp` is not a safe integer.
	 */
	registerEventTimeTimer(timestamp: number): void;
	/**
	 * Deletes the event-time timer at `timestamp`, if there is one.
	 *
	 * @throws RangeError when `timestamp` is not a safe integer.
	 */
	deleteEventTimeTimer(timestamp: number): void;
	/**
	 * Registers a timer that fires once `Date.now()` reaches `timestamp`,
	 * while the inputs are still being read.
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

/** Context of one `processElement1()` or `processElement2()` call. */
export interface CoProcessContext {
	/** Returns the timestamp of the record being processed, if it has one. */
	timestamp(): number | undefined;
	/** Returns the subtask's watermark when the call started. */
	currentWatermark(): number;
	/** Returns the subtask's timers. */
	timerService(): CoProcessTimerService;
	/**
	 * Sends `value` to the side output `tag`, with the record's or timer's
	 * timestamp. Outputs are emitted when the call resolves.
	 */
	output<T>(tag: OutputTag<T>, value: T): void;
}

/** Context of a `CoProcessFunction.onTimer()` call. */
export interface CoProcessOnTimerContext extends CoProcessContext {
	/** Returns the timer's timestamp. */
	timestamp(): number;
	/** Whether an event-time or a processing-time timer fired. */
	readonly timeDomain: "event-time" | "processing-time";
}

/**
 * Processes the records of two connected non-keyed streams, with operator
 * state and per-subtask timers. The runtime calls `open()` before the first
 * record, `processElement1()` or `processElement2()` for each record of the
 * first or second input as it arrives, `onTimer()` for each timer, and
 * `close()` when both inputs end or the attempt fails. State and timers are
 * included in checkpoints.
 */
export interface CoProcessFunction<IN1, IN2, OUT> {
	/** Called once per attempt before the first record. Get state handles here. */
	open?(context: OperatorRuntimeContext): MaybePromise<void>;
	/** Called for each record of the first input. */
	processElement1(
		value: IN1,
		context: CoProcessContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/** Called for each record of the second input. */
	processElement2(
		value: IN2,
		context: CoProcessContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/**
	 * Called when a timer fires. A timer registered again for the same
	 * timestamp waits until time advances again.
	 */
	onTimer?(
		timestamp: number,
		context: CoProcessOnTimerContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/**
	 * Called once when the inputs end or the attempt fails. When the attempt
	 * is already failing, an error from `close()` is ignored.
	 */
	close?(): MaybePromise<void>;
}

/**
 * Maps the records of two connected streams to one output type. Outputs
 * keep the input record's timestamp.
 */
export interface CoMapFunction<IN1, IN2, OUT> {
	/** Maps a record of the first input. */
	map1(value: IN1): MaybePromise<OUT>;
	/** Maps a record of the second input. */
	map2(value: IN2): MaybePromise<OUT>;
}

/**
 * Maps each record of two connected streams to any number of outputs. The
 * outputs get the input record's timestamp unless they pass their own.
 */
export interface CoFlatMapFunction<IN1, IN2, OUT> {
	/** Handles a record of the first input. */
	flatMap1(value: IN1, output: StreamCollector<OUT>): MaybePromise<void>;
	/** Handles a record of the second input. */
	flatMap2(value: IN2, output: StreamCollector<OUT>): MaybePromise<void>;
}

/** Context of one call of a `KeyedCoProcessFunction`. */
export interface KeyedCoProcessContext<K> {
	/** Returns the key of the record or timer being processed. */
	getCurrentKey(): K;
	/** Returns the timestamp of the record being processed, if it has one. */
	timestamp(): number | undefined;
	/** Returns the operator's watermark when the call started. */
	currentWatermark(): number;
	/** Returns the timers of the current key. */
	timerService(): KeyedTimerService;
	/**
	 * Sends `value` to the side output `tag`. The timestamp defaults to that
	 * of the record or timer. Outputs are emitted when the call resolves.
	 */
	output<T>(tag: OutputTag<T>, value: T, timestamp?: number): void;
}

/** Context of a `KeyedCoProcessFunction.onTimer()` call. */
export interface KeyedCoProcessOnTimerContext<K>
	extends KeyedCoProcessContext<K> {
	/** Returns the timer's timestamp. */
	timestamp(): number;
	/** Whether an event-time or a processing-time timer fired. */
	readonly timeDomain: "event-time" | "processing-time";
}

/** @internal Only processing-time window joins own finite timers to drain. */
export const drainProcessingTimeWindows = Symbol("drainProcessingTimeWindows");

/**
 * Processes the records of two connected keyed streams, with keyed state
 * and timers. Both inputs share the state of a key. The runtime calls the
 * methods in the same order as for a `KeyedProcessFunction`, with
 * `processElement1()` or `processElement2()` for each record.
 */
export interface KeyedCoProcessFunction<K, IN1, IN2, OUT> {
	/** @internal Wait for the last windows before forwarding the terminal watermark. */
	readonly [drainProcessingTimeWindows]?: boolean;
	/**
	 * Called once per attempt before the first record. Get state handles
	 * here; they act on the current key in later calls.
	 */
	open?(context: KeyedStateContext<K>): MaybePromise<void>;
	/** Called for each record of the first input. */
	processElement1(
		value: IN1,
		context: KeyedCoProcessContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/** Called for each record of the second input. */
	processElement2(
		value: IN2,
		context: KeyedCoProcessContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/**
	 * Called when a timer fires. A timer registered again for the same
	 * timestamp waits until time advances again.
	 */
	onTimer?(
		timestamp: number,
		context: KeyedCoProcessOnTimerContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/**
	 * Called once when the inputs end or the attempt fails. When the attempt
	 * is already failing, an error from `close()` is ignored.
	 */
	close?(): MaybePromise<void>;
}

/** A record of a two-input operator, tagged with the input it came from. */
export interface TaggedInput<IN1, IN2, S extends string = "first" | "second"> {
	readonly side: S;
	readonly value: IN1 | IN2;
	readonly routedKeyFound: boolean;
	/** The routed key, or undefined when none was found. */
	readonly routedKey: unknown;
}

/** Returns the two inputs of a two-input operator. */
export function twoInputs(
	inputs: readonly AsyncIterable<StreamElement<unknown>>[],
	operatorName: string,
): readonly [
	AsyncIterable<StreamElement<unknown>>,
	AsyncIterable<StreamElement<unknown>>,
] {
	const [first, second] = inputs;
	if (!first || !second) {
		throw new Error(`Operator ${operatorName} requires two input streams`);
	}
	return [first, second];
}

export function coMapTransform<IN1, IN2, OUT>(
	createFunction: () => CoMapFunction<IN1, IN2, OUT>,
	operatorName: string,
	usesSharedInstance = false,
): (
	inputs: readonly AsyncIterable<StreamElement<unknown>>[],
	context: SourceContext,
) => AsyncIterable<StreamElement<OUT>> {
	return async function* (inputs, context) {
		rejectSharedParallelInstance(context, usesSharedInstance, "co-map");
		const [firstInput, secondInput] = twoInputs(inputs, operatorName);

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
		rejectSharedParallelInstance(context, usesSharedInstance, "co-flat-map");
		const [firstInput, secondInput] = twoInputs(inputs, operatorName);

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
		rejectSharedParallelInstance(
			context,
			usesSharedInstance,
			"keyed co-process",
		);
		const [firstInput, secondInput] = twoInputs(inputs, operatorName);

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
			undefined,
			operator[drainProcessingTimeWindows],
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

/**
 * The event-time and processing-time timers of one co-process subtask, with
 * the subtask's current watermark. Each map counts the timers registered for
 * a timestamp.
 */
class CoProcessTimers {
	readonly eventTimers: Map<number, number>;
	readonly processingTimers: Map<number, number>;
	currentWatermark: number;
	private readonly eventQueue = coProcessTimerHeap();
	private readonly processingQueue = coProcessTimerHeap();
	private readonly scheduler = new ProcessingTimeTimerScheduler(
		() => (this.processingQueue.peek() ?? Number.POSITIVE_INFINITY) + 1,
	);

	constructor(snapshot: CoProcessSnapshot | undefined) {
		this.eventTimers = new Map(snapshot?.eventTimeTimers ?? []);
		this.processingTimers = new Map(snapshot?.processingTimeTimers ?? []);
		for (const timestamp of this.eventTimers.keys()) {
			this.eventQueue.push(timestamp);
		}
		for (const timestamp of this.processingTimers.keys()) {
			this.processingQueue.push(timestamp);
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

	snapshot<State>(
		state: State,
	): Omit<CoProcessSnapshot, "state"> & { state: State } {
		return {
			version: 1,
			state,
			eventTimeTimers: new Map(this.eventTimers),
			processingTimeTimers: new Map(this.processingTimers),
			currentWatermark: this.currentWatermark,
		};
	}

	/** The context for one record; it keeps the watermark of that record. */
	recordContext<OUT>(
		timestamp: number | undefined,
		emitted: StreamElement<OUT>[],
	): CoProcessContext {
		const { currentWatermark } = this;
		const sideOutput = sideOutputCollector(emitted, timestamp);
		return {
			timestamp: () => timestamp,
			currentWatermark: () => currentWatermark,
			timerService: () => this.timerService(currentWatermark),
			output: (tag, value) => sideOutput(tag, value),
		};
	}

	/**
	 * Fires every timer of `timeDomain` that is due at `time`, in order,
	 * including timers that the callbacks register at or before `time`. A
	 * timer that a callback registers again after it fired in this call is
	 * behind the watermark, so it waits for the next advance, as other
	 * overdue timers do; firing it again here could loop forever.
	 */
	async *fireDue<IN1, IN2, OUT>(
		time: number,
		timeDomain: TimeDomain,
		operator: CoProcessFunction<IN1, IN2, OUT>,
	): AsyncGenerator<StreamElement<OUT>, void, unknown> {
		const timers = this.domainTimers(timeDomain);
		const queue = this.domainQueue(timeDomain);
		const fired = new Set<number>();
		const deferred = new Set<number>();
		try {
			while (true) {
				const timestamp = queue.peek();
				if (timestamp === undefined || timestamp > time) return;
				queue.pop();
				if (fired.has(timestamp)) {
					deferred.add(timestamp);
					continue;
				}
				fired.add(timestamp);
				const count = timers.get(timestamp)!;
				timers.delete(timestamp);
				if (timeDomain === "processing-time") this.scheduler.update();
				for (let index = 0; index < count; index += 1) {
					yield* this.fireTimer(timestamp, timeDomain, operator);
				}
			}
		} finally {
			let changed = false;
			for (const timestamp of deferred) {
				if (timers.has(timestamp) && !queue.has(timestamp)) {
					queue.push(timestamp);
					changed = true;
				}
			}
			if (changed && timeDomain === "processing-time") {
				this.scheduler.update();
			}
		}
	}

	private async *fireTimer<IN1, IN2, OUT>(
		timestamp: number,
		timeDomain: TimeDomain,
		operator: CoProcessFunction<IN1, IN2, OUT>,
	): AsyncGenerator<StreamElement<OUT>, void, unknown> {
		const emitted: StreamElement<OUT>[] = [];
		const sideOutput = sideOutputCollector(emitted, timestamp);
		await operator.onTimer?.(
			timestamp,
			{
				timestamp: () => timestamp,
				currentWatermark: () => this.currentWatermark,
				timeDomain,
				timerService: () => this.timerService(this.currentWatermark),
				output: (tag, value) => sideOutput(tag, value),
			},
			collector(emitted, timestamp),
		);
		yield* emitted;
	}

	private timerService(currentWatermark: number): CoProcessTimerService {
		const register = (domain: TimeDomain, timestamp: number) => {
			validateTimerTimestamp(timestamp);
			const timers = this.domainTimers(domain);
			if (timers.has(timestamp)) return;
			timers.set(timestamp, 1);
			this.domainQueue(domain).push(timestamp);
			if (domain === "processing-time") this.scheduler.update();
		};
		const remove = (domain: TimeDomain, timestamp: number) => {
			validateTimerTimestamp(timestamp);
			if (!this.domainTimers(domain).delete(timestamp)) return;
			this.domainQueue(domain).remove(timestamp);
			if (domain === "processing-time") this.scheduler.update();
		};
		return {
			currentProcessingTime: () => Date.now(),
			currentWatermark: () => currentWatermark,
			registerEventTimeTimer: (timestamp) => register("event-time", timestamp),
			deleteEventTimeTimer: (timestamp) => remove("event-time", timestamp),
			registerProcessingTimeTimer: (timestamp) =>
				register("processing-time", timestamp),
			deleteProcessingTimeTimer: (timestamp) =>
				remove("processing-time", timestamp),
		};
	}

	private domainTimers(domain: TimeDomain): Map<number, number> {
		return domain === "event-time" ? this.eventTimers : this.processingTimers;
	}

	private domainQueue(domain: TimeDomain): TimerHeap<number, number> {
		return domain === "event-time" ? this.eventQueue : this.processingQueue;
	}
}

function coProcessTimerHeap(): TimerHeap<number, number> {
	return new TimerHeap<number, number>(
		(left, right) => left - right,
		(timestamp) => timestamp,
	);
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
		rejectSharedParallelInstance(context, usesSharedInstance, "co-process");
		const [firstInput, secondInput] = twoInputs(inputs, operatorName);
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
		const operator = createFunction();
		const timers = new CoProcessTimers(restored);
		const fireDue = (time: number, timeDomain: TimeDomain) =>
			timers.fireDue(time, timeDomain, operator);
		async function* finishEventTime(): AsyncGenerator<StreamElement<OUT>> {
			timers.currentWatermark = Number.POSITIVE_INFINITY;
			yield* fireDue(timers.currentWatermark, "event-time");
			yield { kind: "watermark", timestamp: timers.currentWatermark };
		}
		let opened = false;
		let failing = false;
		let inputCompleted = false;
		const inputIterator = withAbort(
			mergeStreamElements<TaggedInput<IN1, IN2>>([
				tagInput<IN1, IN2>(firstInput, "first"),
				tagInput<IN1, IN2>(secondInput, "second"),
			]),
			context.signal,
		)[Symbol.asyncIterator]();
		let nextInput: Promise<InputEvent<StreamElement<TaggedInput<IN1, IN2>>>>;
		const processingTimer = timers.processingTimerRace();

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
			nextInput = readInputEvent(inputIterator);

			const slicer = new EventLoopSlicer();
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
					const state = captureCheckpointState(stateBackend, context.signal);
					const snapshot = timers.snapshot(undefined);
					yield withIsolatedCheckpointState(
						element,
						stateKey,
						mapCheckpointState(state, (value) => ({
							...snapshot,
							state: value,
						})),
					);
					continue;
				}
				if (isStreamWatermark(element)) {
					if (element.timestamp > timers.currentWatermark) {
						timers.currentWatermark = element.timestamp;
						yield* fireDue(timers.currentWatermark, "event-time");
						yield element;
					}
					continue;
				}
				if (isStreamControlElement(element)) {
					yield element as StreamElement<OUT>;
					continue;
				}

				const record = element as StreamRecord<TaggedInput<IN1, IN2>>;
				const emitted: StreamElement<OUT>[] = [];
				const output = collector(emitted, record.timestamp);
				const callbackContext = timers.recordContext(record.timestamp, emitted);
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
			}

			if (timers.currentWatermark < Number.POSITIVE_INFINITY) {
				yield* finishEventTime();
			}
		} catch (error) {
			failing = true;
			throw error;
		} finally {
			timers.close();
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

/** Tags each record of one input with its side and the key it was routed by. */
export async function* tagInput<
	IN1,
	IN2,
	S extends string = "first" | "second",
>(
	input: AsyncIterable<StreamElement<unknown>>,
	side: S,
): AsyncGenerator<StreamElement<TaggedInput<IN1, IN2, S>>, void, unknown> {
	for await (const element of input) {
		if (isStreamControlElement(element)) {
			yield element;
		} else {
			const routed = readRoutedKey<unknown, unknown>(element);
			// One object shape whether or not the key was found.
			yield {
				...element,
				value: {
					side,
					value: element.value as IN1 | IN2,
					routedKeyFound: routed.found,
					routedKey: routed.key,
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
