import { types as utilTypes } from "node:util";
import {
	asMaybeAsyncIterable,
	awaitWithAbort,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	withAbort,
	readStreamIteratorNext,
} from "./async-iterable.js";
import type { StreamFastNextIterator } from "./async-iterable.js";
import {
	isStreamCheckpointBarrier,
	isStreamWatermark,
	isPromiseLike,
} from "./types.js";
import type {
	MaybePromise,
	OutputTag,
	StreamCheckpointBarrier,
	StreamElement,
	StreamRecord,
	StreamWatermark,
	TimeWindow,
} from "./types.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import { deferredCheckpointEntries } from "./checkpoint-deferred.js";
import { EventLoopSlicer } from "./event-loop-slicer.js";
import {
	captureCheckpointState,
	combineCheckpointStates,
	type PendingCheckpointState,
} from "./checkpoint-pending.js";
import {
	isKeyedStateSnapshot,
	isKeyedStateSnapshotHeader,
	isKeyedStateEntry,
	KeyedStateBackend,
	keyedValueToken,
} from "./managed-state.js";
import type { KeyedStateSnapshot, StateValueStorage } from "./managed-state.js";
import {
	ProcessingTimerRace,
	type ProcessingTimeTimerScheduler,
} from "./processing-time.js";
import type { AggregateFunction } from "./aggregate-function.js";
import type {
	ProcessWindowContext,
	ProcessWindowFunction,
} from "./window-function.js";
import { validateProcessWindowFunction } from "./window-function.js";
import type { MetricGroup } from "./metrics.js";

export type KeyedComparableValue = number | string | bigint | Date;

export function recordElement<T>(record: StreamRecord<T>): StreamElement<T> {
	return record;
}

/**
 * Copies a result that an aggregation keeps in its state before the result
 * leaves the operator, so code that changes the emitted record in place
 * cannot change the state. Primitives cannot be changed and are not copied.
 * Plain objects and arrays of primitive fields, the usual record shapes, are
 * copied directly, which costs far less than the structured clone that
 * checkpoints use for every other value.
 */
export function copyAggregateResult<T>(value: T): T {
	if (typeof value === "function" || typeof value === "symbol")
		return cloneCheckpointState(value);
	if (typeof value !== "object" || value === null) return value;
	if (utilTypes.isProxy(value)) return cloneCheckpointState(value);
	const prototype = Object.getPrototypeOf(value);
	if (prototype === Object.prototype) {
		const record = value as Record<string, unknown>;
		if (Object.getOwnPropertySymbols(record).length)
			return cloneCheckpointState(value);
		for (const key of Object.keys(record)) {
			const property = Object.getOwnPropertyDescriptor(record, key)!;
			if (!("value" in property) || !isSimpleValue(property.value))
				return cloneCheckpointState(value);
		}
		return { ...record } as T;
	}
	if (prototype === Array.prototype && Array.isArray(value)) {
		const items = value as unknown as readonly unknown[];
		// Sparse arrays and extra properties need the full clone to preserve
		// their enumerable own properties without invoking accessors.
		if (Object.getOwnPropertyNames(items).length !== items.length + 1)
			return cloneCheckpointState(value);
		for (let index = 0; index < items.length; index++) {
			const property = Object.getOwnPropertyDescriptor(items, index);
			if (
				!property?.enumerable ||
				!("value" in property) ||
				!isSimpleValue(property.value)
			)
				return cloneCheckpointState(value);
		}
		return items.slice() as T;
	}
	return cloneCheckpointState(value);
}

function isSimpleValue(value: unknown): boolean {
	const type = typeof value;
	return (
		value === null ||
		(type !== "object" && type !== "function" && type !== "symbol")
	);
}

function watermarkElement(timestamp: number): StreamWatermark {
	return { kind: "watermark", timestamp };
}

export function eventTimeWindowInput<T>(
	input: AsyncIterable<StreamElement<T>>,
	onInput?: (element: StreamElement<T>) => void,
	onFastRecordInput?: () => void,
): AsyncIterable<StreamElement<T>> {
	return asMaybeAsyncIterable({
		[Symbol.asyncIterator]: () =>
			new EventTimeWindowInput(
				input[Symbol.asyncIterator](),
				onInput,
				onFastRecordInput,
			),
	});
}

/**
 * Window input for event-time operators. When upstream ends it emits a final
 * +Infinity watermark and then replays any terminal checkpoint barriers, which
 * are held back so that the last windows fire before the job's final
 * checkpoint. Supports the synchronous fast-next protocol of its upstream.
 */
class EventTimeWindowInput<T> {
	private readonly upstreamFastNext: StreamFastNextIterator<
		StreamElement<T>
	>[typeof STREAM_FAST_NEXT];
	private fastRecordsOnly = false;
	private readonly terminalCheckpoints: StreamCheckpointBarrier[] = [];
	private sourceDone = false;
	private watermarkPending = true;
	private checkpointIndex = 0;
	private completed = false;

	constructor(
		private readonly iterator: AsyncIterator<StreamElement<T>>,
		private readonly onInput?: (element: StreamElement<T>) => void,
		private readonly onFastRecordInput?: () => void,
	) {
		this.upstreamFastNext = (
			iterator as StreamFastNextIterator<StreamElement<T>>
		)[STREAM_FAST_NEXT];
	}

	get [STREAM_FAST_NEXT_RECORDS_ONLY](): boolean {
		return this.fastRecordsOnly;
	}

	next():
		| IteratorResult<StreamElement<T>>
		| Promise<IteratorResult<StreamElement<T>>> {
		if (this.completed) return iteratorDone();
		if (this.sourceDone) return this.flush();
		try {
			while (true) {
				const result = readStreamIteratorNext(this.iterator);
				if (isPromiseLike(result)) {
					return Promise.resolve(result)
						.then((ready) => this.consume(ready) ?? this.next())
						.catch((error: unknown) => this.fail(error));
				}
				// Records skip consume(): they are neither terminal nor the end.
				if (!result.done && !("kind" in result.value)) {
					this.onInput?.(result.value);
					return result;
				}
				const output = this.consume(result);
				if (output !== undefined) return output;
			}
		} catch (error) {
			return this.fail(error);
		}
	}

	/** Fast-next is read off the iterator and called unbound, so it is a field. */
	readonly [STREAM_FAST_NEXT] = (
		signal?: AbortSignal,
	): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined => {
		if (this.completed) return STREAM_FAST_NEXT_DONE;
		if (this.sourceDone) return this.fastFlush();
		const upstreamFastNext = this.upstreamFastNext;
		if (!upstreamFastNext) return undefined;
		try {
			while (true) {
				const element = upstreamFastNext(signal);
				if (
					!this.fastRecordsOnly &&
					(this.iterator as StreamFastNextIterator<StreamElement<T>>)[
						STREAM_FAST_NEXT_RECORDS_ONLY
					] === true
				) {
					this.fastRecordsOnly = true;
				}
				if (this.fastRecordsOnly) return this.fastRecord(element);
				if (element === STREAM_FAST_NEXT_DONE) {
					this.sourceDone = true;
					return this.fastFlush();
				}
				if (element === undefined) return undefined;
				this.onInput?.(element);
				if (!isTerminalCheckpoint(element)) return element;
				this.terminalCheckpoints.push(element);
			}
		} catch (error) {
			void this.fail(error).catch(() => {});
			throw error;
		}
	};

	async return(value?: unknown): Promise<IteratorResult<StreamElement<T>>> {
		this.completed = true;
		await this.iterator.return?.();
		return iteratorDone(value);
	}

	async throw(error?: unknown): Promise<IteratorResult<StreamElement<T>>> {
		this.completed = true;
		await this.closeInput();
		throw error;
	}

	/** A records-only upstream never yields control elements on fast-next. */
	private fastRecord(
		element: StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined,
	): StreamElement<T> | undefined {
		if (element === STREAM_FAST_NEXT_DONE) {
			this.sourceDone = true;
			return undefined;
		}
		if (element === undefined) return undefined;
		if (this.onFastRecordInput) this.onFastRecordInput();
		else this.onInput?.(element);
		return element;
	}

	private consume(
		result: IteratorResult<StreamElement<T>>,
	): IteratorResult<StreamElement<T>> | undefined {
		if (result.done) {
			this.sourceDone = true;
			return this.flush();
		}
		const element = result.value;
		this.onInput?.(element);
		if (!isTerminalCheckpoint(element)) return result;
		this.terminalCheckpoints.push(element);
		return undefined;
	}

	private flush(): IteratorResult<StreamElement<T>> {
		if (this.watermarkPending) {
			this.watermarkPending = false;
			return {
				value: watermarkElement(Number.POSITIVE_INFINITY),
				done: false,
			};
		}
		if (this.checkpointIndex < this.terminalCheckpoints.length) {
			return {
				value: this.terminalCheckpoints[this.checkpointIndex++]!,
				done: false,
			};
		}
		this.completed = true;
		return iteratorDone();
	}

	private fastFlush(): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE {
		const output = this.flush();
		return output.done ? STREAM_FAST_NEXT_DONE : output.value;
	}

	private async closeInput(): Promise<void> {
		try {
			await this.iterator.return?.();
		} catch {
			// Preserve the original stream result.
		}
	}

	private async fail(
		error: unknown,
	): Promise<IteratorResult<StreamElement<T>>> {
		this.completed = true;
		await this.closeInput();
		throw error;
	}
}

function iteratorDone<T>(value?: unknown): IteratorResult<StreamElement<T>> {
	return { value: value as StreamElement<T> | undefined, done: true };
}

function isTerminalCheckpoint<T>(
	element: StreamElement<T>,
): element is StreamCheckpointBarrier {
	return (
		"kind" in element &&
		element.kind === "checkpoint" &&
		element.isTerminal === true
	);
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

export interface FixedWindowAssigner {
	readonly kind: "tumbling" | "sliding" | "cumulating";
	readonly sizeMs: number;
	readonly slideMs: number;
	readonly offsetMs: number;
	readonly descriptor: string;
}

export interface SessionWindowAssigner<T> {
	readonly kind: "session";
	readonly gapForValue: (value: T) => MaybePromise<number>;
	readonly descriptor: string;
}

export interface GlobalWindowAssigner {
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
	merge?(
		key: K | undefined,
		target: TimeWindow,
		sources: readonly TimeWindow[],
	): MaybePromise<void>;
	/** Returns window-function state copied away from later updates. */
	snapshot(): WindowFunctionState<K> | undefined;
	/** Captures managed state at the barrier, yielding during large heap copies. */
	captureSnapshot?(
		signal?: AbortSignal,
	): WindowFunctionState<K> | PendingCheckpointState<WindowFunctionState<K>>;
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
	/** The last levels hold prepended records, with the smallest tree last. */
	readonly prefixLevels?: number;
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
	private readonly indices = new Map<
		string,
		Map<number, Map<number, Partial<Record<WindowDeadline["kind"], number>>>>
	>();
	private sequence = 0;

	push(entry: Omit<WindowDeadline, "sequence">): void {
		const scheduled = { ...entry, sequence: this.sequence++ };
		let index = this.entries.length;
		this.entries.push(scheduled);
		this.setIndex(scheduled, index);
		while (index > 0) {
			const parent = Math.floor((index - 1) / 2);
			const parentEntry = this.entries[parent];
			if (compareWindowDeadlines(parentEntry!, scheduled) <= 0) {
				break;
			}
			this.entries[index] = parentEntry!;
			this.setIndex(parentEntry!, index);
			index = parent;
		}
		this.entries[index] = scheduled;
		this.setIndex(scheduled, index);
	}

	peek(): WindowDeadline | undefined {
		return this.entries[0];
	}

	pop(): WindowDeadline {
		const first = this.entries[0]!;
		const last = this.entries.pop()!;
		this.deleteIndex(first);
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
			this.setIndex(child, index);
			index = childIndex;
		}
		this.entries[index] = last;
		this.setIndex(last, index);
		return first;
	}

	removeWindow(token: string, start: number, end: number): void {
		this.removeEntry({ kind: "fire", token, start, end });
		this.removeEntry({ kind: "cleanup", token, start, end });
	}

	private removeEntry(
		entry: Pick<WindowDeadline, "kind" | "token" | "start" | "end">,
	): void {
		const index = this.indexOf(entry);
		if (index === undefined) {
			return;
		}
		const last = this.entries.pop()!;
		this.deleteIndex(entry);
		if (index === this.entries.length) {
			return;
		}
		this.entries[index] = last;
		this.setIndex(last, index);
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
			this.setIndex(parentEntry, index);
			index = parent;
		}
		this.entries[index] = entry;
		this.setIndex(entry, index);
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
			this.setIndex(child, index);
			this.entries[childIndex] = current;
			this.setIndex(current, childIndex);
			index = childIndex;
		}
	}

	private indexOf(
		entry: Pick<WindowDeadline, "kind" | "token" | "start" | "end">,
	): number | undefined {
		return this.indices.get(entry.token)?.get(entry.start)?.get(entry.end)?.[
			entry.kind
		];
	}

	private setIndex(
		entry: Pick<WindowDeadline, "kind" | "token" | "start" | "end">,
		index: number,
	): void {
		let starts = this.indices.get(entry.token);
		if (!starts) {
			starts = new Map();
			this.indices.set(entry.token, starts);
		}
		let ends = starts.get(entry.start);
		if (!ends) {
			ends = new Map();
			starts.set(entry.start, ends);
		}
		let kinds = ends.get(entry.end);
		if (!kinds) {
			kinds = {};
			ends.set(entry.end, kinds);
		}
		kinds[entry.kind] = index;
	}

	private deleteIndex(
		entry: Pick<WindowDeadline, "kind" | "token" | "start" | "end">,
	): void {
		const starts = this.indices.get(entry.token);
		const ends = starts?.get(entry.start);
		const kinds = ends?.get(entry.end);
		if (!starts || !ends || !kinds) return;
		delete kinds[entry.kind];
		if (Object.keys(kinds).length === 0) ends.delete(entry.end);
		if (ends.size === 0) starts.delete(entry.start);
		if (starts.size === 0) this.indices.delete(entry.token);
	}
}

/** A window whose function must run with the window's accumulated value. */
export interface WindowFiring<K, ACC> {
	readonly key: K | undefined;
	readonly window: TimeWindow;
	readonly value: ACC;
}

/** A window to fire or to clear, and the time its timer was set for. */
type DueWindow<K, ACC> =
	| (WindowFiring<K, ACC> & {
			readonly kind: "fire";
			readonly timestamp: number;
	  })
	| {
			readonly kind: "cleanup";
			readonly timestamp: number;
			readonly key: K | undefined;
			readonly window: TimeWindow;
	  };

/**
 * Fires and cleans up the windows whose deadlines are at or before `time`
 * (the event-time watermark, or the processing time of a timer tick). The
 * caller forwards any watermark itself; `functionWatermark` is the event-time
 * watermark that window functions observe through their context.
 */
export function advanceWindowWatermark<K, ACC, OUT>(
	state: Map<string, KeyedWindowState<K, ACC>>,
	deadlines: WindowDeadlineQueue,
	runtime: WindowRuntime<K, ACC, OUT>,
	time: number,
	functionWatermark: number,
	latenessMs: number,
	hasSeenWatermark: boolean,
): MaybePromise<StreamElement<OUT>[]> {
	const due: DueWindow<K, ACC>[] = [];
	if (hasSeenWatermark) {
		popDueWindows(state, deadlines, time, due);
	} else {
		scanWindowsOnFirstWatermark(state, deadlines, time, latenessMs, due);
	}
	if (due.length === 0) return [];
	// One watermark can pass the cleanup of one window and the end of a later
	// one. Running them in time order gives the same result as many small steps.
	due.sort(
		(left, right) =>
			left.timestamp - right.timestamp ||
			Number(left.kind === "cleanup") - Number(right.kind === "cleanup") ||
			left.window.start - right.window.start,
	);
	return fireAndClearWindows(runtime, due, functionWatermark);
}

/**
 * Event-time records skip the deadline queue until the first watermark, so
 * that watermark checks every window once and schedules the rest.
 */
function scanWindowsOnFirstWatermark<K, ACC>(
	state: Map<string, KeyedWindowState<K, ACC>>,
	deadlines: WindowDeadlineQueue,
	time: number,
	latenessMs: number,
	due: DueWindow<K, ACC>[],
): void {
	for (const [token, activeWindows] of state) {
		for (const [start, activeWindow] of activeWindows.windows) {
			const window = { start, end: activeWindow.end };
			if (!activeWindow.fired && windowMaxTimestamp(activeWindow.end) <= time) {
				due.push({
					kind: "fire",
					timestamp: windowMaxTimestamp(activeWindow.end),
					key: activeWindows.key,
					window,
					value: activeWindow.value,
				});
				activeWindow.fired = true;
			}
			const cleanupTime = windowCleanupTime(activeWindow.end, latenessMs);
			if (cleanupTime <= time) {
				due.push({
					kind: "cleanup",
					timestamp: cleanupTime,
					key: activeWindows.key,
					window,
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
		if (activeWindows.windows.size === 0) state.delete(token);
	}
}

function popDueWindows<K, ACC>(
	state: Map<string, KeyedWindowState<K, ACC>>,
	deadlines: WindowDeadlineQueue,
	time: number,
	due: DueWindow<K, ACC>[],
): void {
	while (true) {
		const deadline = deadlines.peek();
		if (!deadline || deadline.timestamp > time) break;
		deadlines.pop();
		const activeWindows = state.get(deadline.token);
		const activeWindow = activeWindows?.windows.get(deadline.start);
		if (!activeWindows || !activeWindow || activeWindow.end !== deadline.end) {
			continue;
		}
		const window = { start: deadline.start, end: activeWindow.end };
		if (deadline.kind === "fire") {
			if (!activeWindow.fired) {
				due.push({
					kind: "fire",
					timestamp: deadline.timestamp,
					key: activeWindows.key,
					window,
					value: activeWindow.value,
				});
				activeWindow.fired = true;
			}
			continue;
		}
		due.push({
			kind: "cleanup",
			timestamp: deadline.timestamp,
			key: activeWindows.key,
			window,
		});
		activeWindows.windows.delete(deadline.start);
		deadlines.removeWindow(deadline.token, deadline.start, activeWindow.end);
		if (activeWindows.windows.size === 0) state.delete(deadline.token);
	}
}

async function fireAndClearWindows<K, ACC, OUT>(
	runtime: WindowRuntime<K, ACC, OUT>,
	due: readonly DueWindow<K, ACC>[],
	functionWatermark: number,
): Promise<StreamElement<OUT>[]> {
	const outputs: StreamElement<OUT>[] = [];
	// Append in a loop: a window function can emit more records than a call
	// can take as spread arguments.
	for (const item of due) {
		const emitted =
			item.kind === "fire"
				? await runtime.fire(
						item.key,
						item.window,
						item.value,
						functionWatermark,
					)
				: await runtime.clear(item.key, item.window, functionWatermark);
		for (const output of emitted) outputs.push(output);
	}
	return outputs;
}

const processingTimeTicks = new WeakSet<object>();

/**
 * Marks a prefetched promise as handled. The consumer may be busy in user code
 * when the prefetch rejects; the rejection is still raised when it is awaited.
 */
function observeRejection<T>(promise: Promise<T>): Promise<T> {
	promise.catch(() => {});
	return promise;
}

/**
 * Interleaves the window input with processing-time timer ticks. A tick is a
 * watermark-shaped marker (see isProcessingTimeTick) that drives window firing
 * and is never forwarded. Upstream event-time watermarks pass through, except
 * the end-of-input +Infinity watermark, which is held back and emitted only
 * after every pending processing-time window has fired so that those results
 * are not late downstream.
 */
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
	const readInput = (): Promise<InputEvent> =>
		observeRejection(
			Promise.resolve(iterator.next()).then((result) => ({
				kind: "input" as const,
				result,
			})),
		);
	let nextInput = readInput();
	const timer = new ProcessingTimerRace(timerScheduler);
	let inputCompleted = false;
	let terminalCheckpoint: StreamElement<T> | undefined;

	try {
		while (true) {
			signal.throwIfAborted();
			if (inputCompleted && !hasPendingDeadline()) {
				yield watermarkElement(Number.POSITIVE_INFINITY);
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
			const next = await awaitWithAbort(
				timer.next(inputCompleted ? undefined : nextInput),
				signal,
			);
			if (next.kind === "timer") {
				const tick = watermarkElement(Date.now() - 1);
				processingTimeTicks.add(tick);
				yield tick;
				continue;
			}
			if (next.result.done) {
				inputCompleted = true;
				continue;
			}
			nextInput = readInput();
			onInput?.(next.result.value);
			if (
				isStreamCheckpointBarrier(next.result.value) &&
				next.result.value.isTerminal
			) {
				terminalCheckpoint = next.result.value;
				inputCompleted = true;
				continue;
			}
			if (
				isStreamWatermark(next.result.value) &&
				next.result.value.timestamp === Number.POSITIVE_INFINITY
			) {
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

export function isProcessingTimeTick(element: StreamWatermark): boolean {
	return processingTimeTicks.has(element);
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

/**
 * The assigner of windows of `sizeMs` that start every `slideMs`, aligned to
 * the epoch plus `offsetMs`.
 *
 * @throws RangeError if `sizeMs` or `slideMs` is not a positive safe
 * integer, or `offsetMs` is not a safe integer.
 */
export function slidingWindowAssigner(
	sizeMs: number,
	slideMs: number,
	offsetMs: number,
): FixedWindowAssigner {
	validateSlidingWindow(sizeMs, slideMs, offsetMs);
	return {
		kind: "sliding",
		sizeMs,
		slideMs,
		offsetMs,
		descriptor: `sliding:${sizeMs}:${slideMs}:${offsetMs}`,
	};
}

/** Assigns each timestamp to the remaining steps of its aligned cycle. */
export function cumulatingWindowAssigner(
	sizeMs: number,
	stepMs: number,
	offsetMs: number,
): FixedWindowAssigner {
	validateSlidingWindow(sizeMs, stepMs, offsetMs);
	if (sizeMs % stepMs !== 0) {
		throw new RangeError(
			"Cumulating window size must be divisible by its step",
		);
	}
	return {
		kind: "cumulating",
		sizeMs,
		slideMs: stepMs,
		offsetMs,
		descriptor: `cumulating:${sizeMs}:${stepMs}:${offsetMs}`,
	};
}

/**
 * Returns the storage bounds for each cumulative step. Each step has a unique
 * start so the window state can use the same index as fixed windows.
 */
export function cumulatingWindowsFor(
	timestamp: number,
	assigner: FixedWindowAssigner,
): { start: number; end: number }[] {
	const { sizeMs, slideMs, offsetMs } = assigner;
	const cycleStart = tumblingWindowStart(timestamp, sizeMs, offsetMs);
	const cycleEnd = checkedWindowEnd(cycleStart, sizeMs);
	let start = tumblingWindowStart(timestamp, slideMs, offsetMs);
	const windows: { start: number; end: number }[] = [];
	while (start < cycleEnd) {
		const end = checkedWindowEnd(start, slideMs);
		windows.push({ start, end });
		start = end;
	}
	return windows;
}

/** The assigner of one window for all records, which never fires. */
export function globalWindowAssigner(): GlobalWindowAssigner {
	return { kind: "global", descriptor: "global" };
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

/**
 * When a window's state can be dropped. A sum past the largest timestamp means
 * the end of the input, so a very large lateness keeps windows until then.
 */
export function windowCleanupTime(end: number, latenessMs: number): number {
	const cleanupTime = end - 1 + latenessMs;
	if (Number.isSafeInteger(cleanupTime)) return cleanupTime;
	if (cleanupTime > 0) return Number.MAX_SAFE_INTEGER;
	return safeWindowBoundary(
		BigInt(end) - 1n + BigInt(latenessMs),
		"cleanup time",
	);
}

export function fixedWindowsFor(
	timestamp: number,
	assigner: FixedWindowAssigner,
): { readonly start: number; readonly end: number }[] {
	const latestStart = tumblingWindowStart(
		timestamp,
		assigner.slideMs,
		assigner.offsetMs,
	);
	const maximumWindows = Math.ceil(assigner.sizeMs / assigner.slideMs);
	const windows: { start: number; end: number }[] = [];
	for (let index = 0; index < maximumWindows; index += 1) {
		const offset = index * assigner.slideMs;
		const numericStart = latestStart - offset;
		if (Number.isSafeInteger(offset) && Number.isSafeInteger(numericStart)) {
			if (numericStart < Number.MIN_SAFE_INTEGER) break;
			const end = checkedWindowEnd(numericStart, assigner.sizeMs);
			if (end <= timestamp) break;
			windows.push({
				start: numericStart,
				end,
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

/**
 * Mirrors Flink's TimeWindow.intersects: sessions that merely touch (one ends
 * where the other starts) belong to the same session and are merged.
 */
export function sessionsConnect(
	leftStart: number,
	leftEnd: number,
	rightStart: number,
	rightEnd: number,
): boolean {
	return leftStart <= rightEnd && rightStart <= leftEnd;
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
					: assigner.kind === "cumulating"
						? `Cumulating ${timeName} Window Reduce`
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
				value: copyAggregateResult(value),
				timestamp: window.end - 1,
			}),
		],
		clear: async () => [],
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
				value: copyAggregateResult(
					await aggregateFunction.getResult(accumulator),
				),
				timestamp: window.end - 1,
			}),
		],
		clear: async () => [],
		snapshot: () => undefined,
		close: () => {},
	};
}

/** Restores both managed-state stores before opening a window function. */
export async function restoreProcessWindowRuntime<K, IN, ACC, OUT>(
	processorOrFactory:
		| ProcessWindowFunction<IN, OUT, K>
		| (() => ProcessWindowFunction<IN, OUT, K>),
	isFactory: boolean,
	restored: WindowFunctionState<K> | undefined,
	elements: (value: ACC) => MaybePromise<Iterable<IN>>,
	metricGroup: MetricGroup,
	globalStateStorage: StateValueStorage | undefined,
	windowStateStorage: StateValueStorage | undefined,
	signal: AbortSignal,
): Promise<WindowRuntime<K, ACC, OUT>> {
	const global = await KeyedStateBackend.restore<K | undefined>(
		restored?.globalState,
		metricGroup,
		globalStateStorage,
		signal,
	);
	const window = await KeyedStateBackend.restore<WindowStateKey<K>>(
		restored?.windowState,
		metricGroup.addGroup("window-state"),
		windowStateStorage,
		signal,
	);
	return createProcessWindowRuntime(
		processorOrFactory,
		isFactory,
		restored,
		elements,
		metricGroup,
		globalStateStorage,
		windowStateStorage,
		{ global, window },
	);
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
	backends?: {
		global: KeyedStateBackend<K | undefined>;
		window: KeyedStateBackend<WindowStateKey<K>>;
	},
): WindowRuntime<K, ACC, OUT> {
	const processor = isFactory
		? (processorOrFactory as () => ProcessWindowFunction<IN, OUT, K>)()
		: (processorOrFactory as ProcessWindowFunction<IN, OUT, K>);
	validateProcessWindowFunction(processor);
	const globalBackend =
		backends?.global ??
		new KeyedStateBackend<K | undefined>(
			restored?.globalState,
			metricGroup,
			globalStateStorage,
		);
	const windowBackend =
		backends?.window ??
		new KeyedStateBackend<WindowStateKey<K>>(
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
			opened = true;
			await processor.open?.(globalBackend);
		},
		fire: async (key, window, value, currentWatermark) => {
			const emitted: StreamElement<OUT>[] = [];
			const inputElements = await elements(value);
			await withContext(key, window, currentWatermark, emitted, (context) =>
				processor.process(key as K, context, inputElements, {
					collect: (item, timestamp = window.end - 1) =>
						emitted.push(
							recordElement({
								value: item,
								timestamp,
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
		captureSnapshot: (signal) =>
			combineCheckpointStates(
				captureCheckpointState(globalBackend, signal),
				captureCheckpointState(windowBackend, signal),
				(globalState, windowState) => ({ globalState, windowState }),
			),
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

/** Carry equal-sized trees, putting newer records on the chosen side. */
function insertWindowElement<T>(
	levels: (WindowElementRope<T> | undefined)[],
	value: T,
	prepend: boolean,
): void {
	let node: WindowElementRope<T> = { kind: "value", value };
	let level = 0;
	let previous = levels[level];
	while (previous) {
		levels[level] = undefined;
		node = prepend
			? { kind: "join", left: node, right: previous }
			: { kind: "join", left: previous, right: node };
		previous = levels[++level];
	}
	levels[level] = node;
}

export function appendWindowElement<T>(
	buffer: WindowElementBuffer<T>,
	value: T,
): WindowElementBuffer<T> {
	if (buffer.prefixLevels) return extendWindowBuffer(buffer, [value], false);
	const levels = [...buffer.levels];
	insertWindowElement(levels, value, false);
	return { levels, length: buffer.length + 1 };
}

export function mergeWindowElementBuffers<T>(
	previous: WindowElementBuffer<T>,
	current: WindowElementBuffer<T>,
): WindowElementBuffer<T> {
	// Rebuild only the smaller side, even for a session growing backwards.
	return previous.length < current.length
		? extendWindowBuffer(current, windowElementValues(previous).reverse(), true)
		: extendWindowBuffer(previous, windowElementValues(current), false);
}

function extendWindowBuffer<T>(
	buffer: WindowElementBuffer<T>,
	values: T[],
	prepend: boolean,
): WindowElementBuffer<T> {
	// Keep two binary counters in one array. Reading roots from last to first
	// still visits every record in order, including in older checkpoints.
	const split = buffer.levels.length - (buffer.prefixLevels ?? 0);
	const suffix = buffer.levels.slice(0, split);
	const prefix = buffer.levels.slice(split).reverse();
	for (const value of values) {
		insertWindowElement(prepend ? prefix : suffix, value, prepend);
	}
	return {
		levels: suffix.concat(prefix.reverse()),
		prefixLevels: prefix.length,
		length: buffer.length + values.length,
	};
}

export function windowElementValues<T>(buffer: WindowElementBuffer<T>): T[] {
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
	const checkpoint = windowCheckpointHeader<K, T>(value);
	if (
		checkpoint.globalState !== undefined &&
		(!isKeyedStateSnapshot<K | undefined>(checkpoint.globalState) ||
			!isKeyedStateSnapshot<WindowStateKey<K>>(checkpoint.windowState))
	)
		throw new Error("Invalid restored event-time window checkpoint");
	for (const [, entry] of deferredCheckpointEntries(checkpoint.windowState) ??
		checkpoint.windowState?.entries ??
		[]) {
		windowStateOwnerKey((entry as { key: WindowStateKey<K> }).key);
	}
	return checkpoint;
}

/** Validates large window snapshots while allowing cancellation and timers. */
export async function windowCheckpointAsync<K, T>(
	value: unknown,
	signal: AbortSignal,
): Promise<WindowCheckpoint<K, T>> {
	signal.throwIfAborted();
	const checkpoint = windowCheckpointHeader<K, T>(value);
	const slice = new EventLoopSlicer();
	for (const state of [checkpoint.globalState, checkpoint.windowState]) {
		if (state === undefined) continue;
		if (!isKeyedStateSnapshotHeader(state))
			throw new Error("Invalid restored event-time window checkpoint");
		for (const [token, entry] of deferredCheckpointEntries(state) ??
			state.entries) {
			if (!isKeyedStateEntry(token, entry))
				throw new Error("Invalid restored event-time window checkpoint");
			if (state === checkpoint.windowState)
				windowStateOwnerKey((entry as { key: WindowStateKey<K> }).key);
			if (slice.due()) {
				await slice.yield();
				signal.throwIfAborted();
			}
		}
	}
	signal.throwIfAborted();
	return checkpoint;
}

function windowCheckpointHeader<K, T>(value: unknown): WindowCheckpoint<K, T> {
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
		hasGlobalState !== hasWindowState
	) {
		throw new Error("Invalid restored event-time window checkpoint");
	}
	return snapshot as WindowCheckpoint<K, T>;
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
