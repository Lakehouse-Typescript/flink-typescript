import type {
	MaybePromise,
	StreamElement,
	StreamInput,
	StreamRecord,
	StreamCheckpointBarrier,
	StreamSideOutput,
	StreamWatermark,
	StreamWatermarkStatus,
} from "./types.js";
import { isPromiseLike } from "./types.js";
import { EventLoopSlicer } from "./event-loop-slicer.js";
import { AsyncLocalStorage } from "node:async_hooks";
import {
	closeCheckpointStreams,
	finalStateKeys,
	mergeCheckpointState,
	mergedBarrierEnd,
} from "./checkpoint-pending.js";

export const STREAM_FAST_NEXT = Symbol("stream-fast-next");
export const STREAM_FAST_NEXT_DONE = Symbol("stream-fast-next-done");
export const STREAM_FAST_NEXT_ABORT_NEUTRAL = Symbol(
	"stream-fast-next-abort-neutral",
);
export const STREAM_FAST_NEXT_CHECKS_ABORT = Symbol(
	"stream-fast-next-checks-abort",
);
export const STREAM_FAST_NEXT_NO_FALLBACK = Symbol(
	"stream-fast-next-no-fallback",
);
export const STREAM_FAST_NEXT_RECORDS_ONLY = Symbol(
	"stream-fast-next-records-only",
);
export const STREAM_FAST_NEXT_READERS = Symbol("stream-fast-next-readers");

export type StreamFastNextReader<T> = (
	signal?: AbortSignal,
	abortChecked?: boolean,
) => T | typeof STREAM_FAST_NEXT_DONE | undefined;

export interface StreamFastNextReaderSet<T> {
	readonly readers: readonly StreamFastNextReader<T>[];
	readonly nextIndex: number;
	readonly prefetchedCount: number;
	takePrefetched(index: number): T | undefined;
}

export interface StreamFastNextIterator<T> {
	[STREAM_FAST_NEXT]?: (
		signal?: AbortSignal,
		abortChecked?: boolean,
	) => T | typeof STREAM_FAST_NEXT_DONE | undefined;
	[STREAM_FAST_NEXT_ABORT_NEUTRAL]?: boolean;
	[STREAM_FAST_NEXT_CHECKS_ABORT]?: boolean;
	[STREAM_FAST_NEXT_NO_FALLBACK]?: boolean;
	[STREAM_FAST_NEXT_RECORDS_ONLY]?: boolean;
	[STREAM_FAST_NEXT_READERS]?: StreamFastNextReaderSet<T> | undefined;
}

// Operators close their inputs without waiting, because an upstream read can
// stay pending until the job aborts and would otherwise block the error that
// causes the abort. The job attempt collects these closes and waits for them
// after it aborts, so it settles only once upstream cleanup has finished.
const detachedCleanupScope = new AsyncLocalStorage<Set<Promise<void>>>();

// A source that ignores the abort signal can leave its close queued behind a
// read that never finishes, so the wait for cleanup is bounded.
export const DETACHED_CLEANUP_GRACE_MS = 5_000;

/** Runs a job attempt and waits for the input closes it detached. */
export async function runWithDetachedCleanups<T>(
	run: () => Promise<T>,
	graceMs = DETACHED_CLEANUP_GRACE_MS,
): Promise<T> {
	const cleanups = new Set<Promise<void>>();
	try {
		return await detachedCleanupScope.run(cleanups, run);
	} finally {
		await drainDetachedCleanups(cleanups, graceMs);
	}
}

async function drainDetachedCleanups(
	cleanups: Set<Promise<void>>,
	graceMs: number,
): Promise<void> {
	if (cleanups.size === 0) return;
	let timer: ReturnType<typeof setTimeout> | undefined;
	const expired = new Promise<true>((resolve) => {
		timer = setTimeout(() => resolve(true), graceMs);
	});
	try {
		// A finished cleanup can detach further closes upstream.
		while (cleanups.size > 0) {
			const pending = [...cleanups];
			cleanups.clear();
			const timedOut = await Promise.race([
				Promise.allSettled(pending).then(() => false),
				expired,
			]);
			if (timedOut) return;
		}
	} finally {
		clearTimeout(timer);
	}
}

function detachCleanup(cleanup: Promise<void>): void {
	const cleanups = detachedCleanupScope.getStore();
	if (!cleanups) return;
	cleanups.add(cleanup);
	void cleanup.then(() => cleanups.delete(cleanup));
}

/**
 * Lets the current job attempt wait, after it ends, for work started without
 * waiting, such as an exchange's producer, which closes its input when it
 * stops. The wait is bounded by {@link DETACHED_CLEANUP_GRACE_MS}.
 */
export function trackDetachedCleanup(cleanup: Promise<unknown>): void {
	detachCleanup(cleanup.then(ignoreResult, ignoreResult));
}

function ignoreResult(): void {}

export function closeAsyncIteratorWithoutWaiting<T>(
	iterator: AsyncIterator<T>,
): void {
	detachCleanup(closeIterator(iterator));
}

export interface MaybeAsyncIterator<T> extends StreamFastNextIterator<T> {
	next(value?: unknown): MaybePromise<IteratorResult<T, unknown>>;
	return?(value?: unknown): MaybePromise<IteratorResult<unknown, unknown>>;
	throw?(error?: unknown): MaybePromise<IteratorResult<unknown, unknown>>;
}

export interface MaybeAsyncIterable<T> {
	[Symbol.asyncIterator](): MaybeAsyncIterator<T>;
}

export function asMaybeAsyncIterator<T>(
	iterator: MaybeAsyncIterator<T>,
): AsyncIterator<T> {
	return iterator as AsyncIterator<T>;
}

export function asMaybeAsyncIterable<T>(
	iterable: MaybeAsyncIterable<T>,
): AsyncIterable<T> {
	return iterable as AsyncIterable<T>;
}

/**
 * Watermark status a split source reader stream carries to announce that a
 * split finished. Only the source emits it; the first merge after the source
 * turns it into a {@link SourceSplitFinishedMarker}.
 */
export const SOURCE_SPLIT_FINISHED_STATUS = "finished";

/**
 * Status element that tells split-aware watermark generators that a source
 * split finished. Its status repeats the status its producer last reported,
 * so operators that do not know the marker forward it as a no-op.
 */
export interface SourceSplitFinishedMarker extends StreamWatermarkStatus {
	readonly sourceSplitId: string;
	readonly sourceSplitFinished: true;
}

/** Whether a status element announces a finished source split. */
export function isSourceSplitFinished(element: StreamWatermarkStatus): boolean {
	return (
		(element as Partial<SourceSplitFinishedMarker>).sourceSplitFinished ===
			true || (element.status as string) === SOURCE_SPLIT_FINISHED_STATUS
	);
}

function sourceSplitFinishedMarker(
	element: StreamWatermarkStatus,
	status: "active" | "idle",
): SourceSplitFinishedMarker {
	return {
		kind: "watermark-status",
		status,
		sourceSplitId: element.sourceSplitId!,
		...(element.sourceOperatorId !== undefined && {
			sourceOperatorId: element.sourceOperatorId,
		}),
		...(element.sourceSubtaskIndex !== undefined && {
			sourceSubtaskIndex: element.sourceSubtaskIndex,
		}),
		sourceSplitFinished: true,
	};
}

export function readStreamIteratorNext<T>(
	iterator: AsyncIterator<T>,
): IteratorResult<T> | PromiseLike<IteratorResult<T>> {
	return iterator.next();
}

export function throwIfAborted(signal: AbortSignal): void {
	if (signal.aborted) throw signal.reason;
}

const abortSafeStreams = new WeakMap<object, () => boolean>();

interface PendingAsyncRead<T> {
	ready: boolean;
	failed: boolean;
	error?: unknown;
	result?: IteratorResult<T>;
	promise: Promise<void>;
}

export async function* asAsyncIterable<T>(
	input: StreamInput<T>,
): AsyncGenerator<T, void, unknown> {
	for await (const value of input) {
		yield value;
	}
}

export function transformAsyncIterable<T, U>(
	input: AsyncIterable<T>,
	transform: (value: T) => U | undefined | PromiseLike<U | undefined>,
): AsyncIterable<U> {
	return asMaybeAsyncIterable({
		[Symbol.asyncIterator]() {
			const upstream = input[Symbol.asyncIterator]();
			const upstreamFastNext = (upstream as StreamFastNextIterator<T>)[
				STREAM_FAST_NEXT
			];
			let completed = false;
			const slicer = new EventLoopSlicer();
			let yieldDue = false;
			let pendingFastResult: Promise<IteratorResult<U>> | undefined;
			let next: () => IteratorResult<U> | Promise<IteratorResult<U>>;
			const done = (value?: unknown): IteratorResult<U> => ({
				value: value as U | undefined,
				done: true,
			});
			const yielded = (value: U): IteratorResult<U> => ({
				value,
				done: false,
			});
			const fail = (error: unknown): Promise<IteratorResult<U>> => {
				completed = true;
				return closeIterator(upstream).then(() => {
					throw error;
				});
			};
			const mapped = (
				value: T,
			): IteratorResult<U> | Promise<IteratorResult<U>> | undefined => {
				let transformed: U | undefined | PromiseLike<U | undefined>;
				try {
					transformed = transform(value);
				} catch (error) {
					return fail(error);
				}
				if (isPromiseLike(transformed)) {
					return Promise.resolve(transformed).then(
						(result) => (result === undefined ? next() : yielded(result)),
						(error: unknown) => fail(error),
					);
				}
				return transformed === undefined ? undefined : yielded(transformed);
			};
			const consume = (
				result: IteratorResult<T>,
			): IteratorResult<U> | Promise<IteratorResult<U>> => {
				if (result.done) {
					completed = true;
					return done();
				}
				const resultAfterTransform = mapped(result.value);
				return resultAfterTransform === undefined
					? next()
					: resultAfterTransform;
			};
			next = (): IteratorResult<U> | Promise<IteratorResult<U>> => {
				if (completed) return done();
				if (yieldDue) {
					yieldDue = false;
					return slicer.yield().then(next);
				}
				if (slicer.due()) return slicer.yield().then(next);
				const pending = pendingFastResult;
				if (pending) {
					pendingFastResult = undefined;
					return pending;
				}
				try {
					while (true) {
						const result = readStreamIteratorNext(upstream);
						if (isPromiseLike(result)) {
							return Promise.resolve(result).then(consume, (error: unknown) =>
								fail(error),
							);
						}
						if (result.done) {
							completed = true;
							return done();
						}
						const resultAfterTransform = mapped(result.value);
						if (resultAfterTransform === undefined) {
							if (slicer.due()) return slicer.yield().then(next);
							continue;
						}
						return resultAfterTransform;
					}
				} catch (error) {
					return fail(error);
				}
			};
			const fastNext = (
				signal?: AbortSignal,
				abortChecked = false,
			): U | typeof STREAM_FAST_NEXT_DONE | undefined => {
				if (completed) return STREAM_FAST_NEXT_DONE;
				if (!upstreamFastNext || pendingFastResult) return undefined;
				try {
					while (true) {
						const value = upstreamFastNext(signal, abortChecked);
						if (value === STREAM_FAST_NEXT_DONE) {
							completed = true;
							return STREAM_FAST_NEXT_DONE;
						}
						if (value === undefined) return undefined;
						const transformed = transform(value);
						if (isPromiseLike(transformed)) {
							pendingFastResult = Promise.resolve(transformed).then(
								(result) => (result === undefined ? next() : yielded(result)),
								(error: unknown) => fail(error),
							);
							void pendingFastResult.catch(() => {});
							return undefined;
						}
						if (transformed !== undefined) return transformed;
						if (slicer.due()) {
							yieldDue = true;
							return undefined;
						}
					}
				} catch (error) {
					completed = true;
					detachCleanup(closeIterator(upstream));
					throw error;
				}
			};
			return {
				next,
				[STREAM_FAST_NEXT]: fastNext,
				async return(value?: unknown): Promise<IteratorResult<U>> {
					if (!completed) {
						completed = true;
						await closeIterator(upstream);
					}
					return done(value);
				},
				async throw(error?: unknown): Promise<IteratorResult<U>> {
					if (!completed) {
						completed = true;
						await closeIterator(upstream);
					}
					throw error;
				},
			};
		},
	});
}

/** Transforms each input synchronously, while allowing asynchronous reads. */
export function transformSyncAsyncIterable<T, U>(
	input: AsyncIterable<T>,
	transform: (value: T) => U | undefined,
): AsyncIterable<U> {
	return asMaybeAsyncIterable({
		[Symbol.asyncIterator]() {
			const upstream = input[Symbol.asyncIterator]();
			const upstreamFastNext = (upstream as StreamFastNextIterator<T>)[
				STREAM_FAST_NEXT
			];
			let completed = false;
			let next: () => IteratorResult<U> | Promise<IteratorResult<U>>;
			const done = (value?: unknown): IteratorResult<U> => ({
				value: value as U | undefined,
				done: true,
			});
			const yielded = (value: U): IteratorResult<U> => ({
				value,
				done: false,
			});
			const fail = (error: unknown): Promise<IteratorResult<U>> => {
				completed = true;
				return closeIterator(upstream).then(() => {
					throw error;
				});
			};
			const transformValue = (
				value: T,
			): IteratorResult<U> | Promise<IteratorResult<U>> | undefined => {
				try {
					const transformed = transform(value);
					return transformed === undefined ? undefined : yielded(transformed);
				} catch (error) {
					return fail(error);
				}
			};
			const consume = (
				result: IteratorResult<T>,
			): IteratorResult<U> | Promise<IteratorResult<U>> => {
				if (result.done) {
					completed = true;
					return done();
				}
				const resultAfterTransform = transformValue(result.value);
				return resultAfterTransform === undefined
					? next()
					: resultAfterTransform;
			};
			next = (): IteratorResult<U> | Promise<IteratorResult<U>> => {
				if (completed) return done();
				try {
					while (true) {
						const result = readStreamIteratorNext(upstream);
						if (isPromiseLike(result)) {
							return Promise.resolve(result).then(consume, fail);
						}
						if (result.done) {
							completed = true;
							return done();
						}
						const resultAfterTransform = transformValue(result.value);
						if (resultAfterTransform === undefined) continue;
						return resultAfterTransform;
					}
				} catch (error) {
					return fail(error);
				}
			};
			const fastNext = (
				signal?: AbortSignal,
				abortChecked = false,
			): U | typeof STREAM_FAST_NEXT_DONE | undefined => {
				if (completed) return STREAM_FAST_NEXT_DONE;
				if (!upstreamFastNext) return undefined;
				try {
					while (true) {
						const value = upstreamFastNext(signal, abortChecked);
						if (value === STREAM_FAST_NEXT_DONE) {
							completed = true;
							return STREAM_FAST_NEXT_DONE;
						}
						if (value === undefined) return undefined;
						const transformed = transform(value);
						if (transformed !== undefined) return transformed;
					}
				} catch (error) {
					completed = true;
					detachCleanup(closeIterator(upstream));
					throw error;
				}
			};
			return {
				next,
				[STREAM_FAST_NEXT]: fastNext,
				async return(value?: unknown): Promise<IteratorResult<U>> {
					if (!completed) {
						completed = true;
						await closeIterator(upstream);
					}
					return done(value);
				},
				async throw(error?: unknown): Promise<IteratorResult<U>> {
					if (!completed) {
						completed = true;
						await closeIterator(upstream);
					}
					throw error;
				},
			};
		},
	});
}

export async function* recordsFromElements<T>(
	elements: AsyncIterable<StreamElement<T>>,
	onCheckpoint?: (barrier: StreamCheckpointBarrier) => Promise<void>,
): AsyncGenerator<StreamRecord<T>, void, unknown> {
	for await (const element of elements) {
		if (!("kind" in element)) {
			yield element;
			continue;
		}
		switch (element.kind) {
			case "checkpoint":
				await onCheckpoint?.(element);
				break;
			case "watermark":
			case "watermark-status":
			case "side-output":
				break;
			default:
				yield element;
		}
	}
}

export async function* withAbort<T>(
	input: AsyncIterable<T>,
	signal: AbortSignal,
): AsyncGenerator<T, void, unknown> {
	const iterator = input[Symbol.asyncIterator]();
	let completed = false;
	const abortSafe = isAbortSafeForRead(input);
	try {
		while (true) {
			signal.throwIfAborted();
			const next = iterator.next();
			const result =
				!abortSafe && isPromiseLike(next)
					? await awaitWithAbort(next, signal)
					: await next;
			if (result.done) {
				completed = true;
				return;
			}
			yield result.value;
		}
	} finally {
		if (!completed) {
			detachCleanup(closeIterator(iterator));
		}
	}
}

/**
 * Wait for a read unless the signal aborts first. The read is always
 * observed, so a rejection that arrives after the abort is not unhandled.
 */
export function awaitWithAbort<T>(
	value: T | PromiseLike<T>,
	signal: AbortSignal,
): Promise<T> {
	if (signal.aborted) {
		observeRejection(value);
		signal.throwIfAborted();
	}
	return new Promise<T>((resolve, reject) => {
		const waiters = abortWaitersOf(signal);
		const onAbort = () => {
			waiters.delete(onAbort);
			reject(signal.reason ?? new Error("Stream execution aborted"));
		};
		waiters.add(onAbort);
		Promise.resolve(value).then(
			(result) => {
				waiters.delete(onAbort);
				resolve(result);
			},
			(error: unknown) => {
				waiters.delete(onAbort);
				reject(error);
			},
		);
	});
}

// Adding and removing an abort listener for every read costs more than the
// read, so the reads that wait on a signal share one listener.
const abortWaiters = new WeakMap<AbortSignal, Set<() => void>>();

function abortWaitersOf(signal: AbortSignal): Set<() => void> {
	const existing = abortWaiters.get(signal);
	if (existing) return existing;
	const waiters = new Set<() => void>();
	abortWaiters.set(signal, waiters);
	signal.addEventListener(
		"abort",
		() => {
			for (const onAbort of waiters) onAbort();
		},
		{ once: true },
	);
	return waiters;
}

function observeRejection(value: unknown): void {
	if (isPromiseLike(value)) Promise.resolve(value).then(undefined, () => {});
}

export function isAbortSafeForRead(input: AsyncIterable<unknown>): boolean {
	return abortSafeStreams.get(input as object)?.() ?? false;
}

export function markAbortSafe<T>(
	input: AsyncIterable<T>,
	canReadWithoutAbortRace: () => boolean,
): AsyncIterable<T> {
	abortSafeStreams.set(input as object, canReadWithoutAbortRace);
	return input;
}

export async function* mergeAsyncIterables<T>(
	inputs: readonly AsyncIterable<T>[],
): AsyncGenerator<T, void, unknown> {
	const iterators = inputs.map((input) => input[Symbol.asyncIterator]());
	const pending = new Map<number, PendingAsyncRead<T>>();
	const readNext = (index: number): void => {
		const entry: PendingAsyncRead<T> = {
			ready: false,
			failed: false,
			promise: Promise.resolve(),
		};
		entry.promise = Promise.resolve()
			.then(() => iterators[index]!.next())
			.then(
				(result) => {
					entry.result = result;
					entry.ready = true;
				},
				(error: unknown) => {
					entry.failed = true;
					entry.error = error;
					entry.ready = true;
				},
			);
		pending.set(index, entry);
	};
	for (const index of iterators.keys()) readNext(index);

	try {
		while (pending.size > 0) {
			let ready: [number, PendingAsyncRead<T>] | undefined;
			for (const entry of pending.entries()) {
				if (entry[1].ready) {
					ready = entry;
					break;
				}
			}
			if (!ready) {
				await Promise.race([...pending.values()].map((entry) => entry.promise));
				for (const entry of pending.entries()) {
					if (entry[1].ready) {
						ready = entry;
						break;
					}
				}
			}
			if (!ready) continue;
			const [index, entry] = ready;
			if (entry.failed) throw entry.error;
			const result = entry.result!;
			pending.delete(index);
			if (result.done) {
				continue;
			}
			yield result.value;
			readNext(index);
		}
	} finally {
		closeIteratorsWithoutWaiting(iterators);
	}
}

export function mergeStreamElements<T>(
	inputs: readonly AsyncIterable<StreamElement<T>>[],
): AsyncIterable<StreamElement<T>> {
	const merge = new StreamElementMerge(inputs);
	// Callers may detach these functions, so they must not depend on `this`.
	const iterator = {
		next: () => merge.next(),
		[STREAM_FAST_NEXT]: () => merge.fastNext(),
		async return(): Promise<IteratorResult<StreamElement<T>>> {
			await merge.close();
			return doneResult();
		},
	};
	return asMaybeAsyncIterable({
		[Symbol.asyncIterator]: () => iterator,
	});
}

type MergeResult<T> = IteratorResult<StreamElement<T>>;

function doneResult<T>(): IteratorResult<T> {
	return { value: undefined, done: true };
}

function yieldedResult<T>(element: T): IteratorResult<T> {
	return { value: element, done: false };
}

/**
 * Merges stream inputs: aligns checkpoint barriers, combines watermarks and
 * statuses, and forwards everything else. While every input yields records
 * synchronously, records skip the general path and are read round-robin.
 */
class StreamElementMerge<T> {
	private iterators: AsyncIterator<StreamElement<T>>[] = [];
	private fastNexts: StreamFastNextIterator<
		StreamElement<T>
	>[typeof STREAM_FAST_NEXT][] = [];
	private readonly inputCount: number;
	private readonly watermarks: number[];
	private readonly statuses: ("active" | "idle")[];
	private readonly ended = new Set<number>();
	private readonly blocked = new Map<number, StreamCheckpointBarrier>();
	/** The last barrier of each input that a merged barrier has to include. */
	private readonly latestBarriers: (StreamCheckpointBarrier | undefined)[];
	private readonly lastCheckpointIds: bigint[];
	private readonly pendingResults: (MergeResult<T> | undefined)[];
	private readonly pendingFastElements: (StreamElement<T> | undefined)[];
	private readonly hasPendingFastElements: Uint8Array;
	private readonly pendingErrors: unknown[];
	private readonly hasPendingErrors: Uint8Array;
	private readonly pendingOrder: Float64Array;
	private readonly readyIndices: number[] = [];
	private readyHead = 0;
	private readonly pendingOutputs: StreamElement<T>[] = [];
	private nextReadOrder = 0;
	private allReadsSynchronous = true;
	private synchronousRecordMerge = false;
	private nextSynchronousInput = 0;
	private resolveReady: (() => void) | undefined = undefined;
	private emittedWatermark = Number.NEGATIVE_INFINITY;
	private readonly unalignedInputs = new Set<number>();
	private emittedStatus: "active" | "idle" = "active";
	private hasWatermarks = false;
	private initialized = false;
	private closed = false;
	private resumeIndex: number | undefined = undefined;
	private resumeBlocked: number[] | undefined = undefined;

	constructor(
		private readonly inputs: readonly AsyncIterable<StreamElement<T>>[],
	) {
		this.inputCount = inputs.length;
		this.watermarks = inputs.map(() => Number.NEGATIVE_INFINITY);
		this.statuses = inputs.map((): "active" | "idle" => "active");
		this.latestBarriers = new Array(inputs.length);
		this.lastCheckpointIds = inputs.map(() => 0n);
		this.pendingResults = new Array(inputs.length);
		this.pendingFastElements = new Array(inputs.length);
		this.hasPendingFastElements = new Uint8Array(inputs.length);
		this.pendingErrors = new Array(inputs.length);
		this.hasPendingErrors = new Uint8Array(inputs.length);
		this.pendingOrder = new Float64Array(inputs.length);
	}

	next(): MergeResult<T> | Promise<MergeResult<T>> {
		if (this.synchronousRecordMerge) {
			const element = this.takeSynchronousRecordMerge();
			if (element !== undefined) return yieldedResult(element);
		}
		return this.advance();
	}

	fastNext(): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined {
		if (this.closed) return STREAM_FAST_NEXT_DONE;
		this.initialize();
		return this.takeSynchronousRecordMerge();
	}

	async close(): Promise<void> {
		if (this.closed) return;
		this.closed = true;
		if (this.initialized) closeIteratorsWithoutWaiting(this.iterators);
	}

	private initialize(): void {
		if (this.initialized) return;
		this.initialized = true;
		const { inputs } = this;
		this.iterators = inputs.map((input) => input[Symbol.asyncIterator]());
		this.fastNexts = this.iterators.map(
			(iterator) =>
				(iterator as StreamFastNextIterator<StreamElement<T>>)[
					STREAM_FAST_NEXT
				],
		);
		for (const index of this.iterators.keys()) this.readNext(index);
		if (
			inputs.length > 1 &&
			this.allReadsSynchronous &&
			this.onlyRecordsReady()
		) {
			this.synchronousRecordMerge = true;
			this.readyIndices.length = 0;
			this.readyHead = 0;
		}
	}

	/** Whether every input has a record ready right after the first reads. */
	private onlyRecordsReady(): boolean {
		for (const index of this.iterators.keys()) {
			const result = this.pendingResults[index];
			const element = this.hasPendingFastElements[index]
				? this.pendingFastElements[index]
				: result?.value;
			if (
				this.hasPendingErrors[index] ||
				(!this.hasPendingFastElements[index] && (!result || result.done)) ||
				!element ||
				"kind" in element
			) {
				return false;
			}
		}
		return true;
	}

	private notifyReady(): void {
		const resolve = this.resolveReady;
		this.resolveReady = undefined;
		resolve?.();
	}

	/** Queue an input whose read settled, in the order its read started. */
	private markReady(index: number): void {
		const { pendingOrder, readyIndices } = this;
		const order = pendingOrder[index]!;
		if (this.readyHead > 0) {
			readyIndices.splice(0, this.readyHead);
			this.readyHead = 0;
		}
		let low = 0;
		let high = readyIndices.length;
		while (low < high) {
			const middle = (low + high) >>> 1;
			if (pendingOrder[readyIndices[middle]!]! < order) low = middle + 1;
			else high = middle;
		}
		readyIndices.splice(low, 0, index);
		this.notifyReady();
	}

	private readNext(index: number): void {
		const iterator = this.iterators[index]!;
		this.pendingOrder[index] = this.nextReadOrder++;
		this.hasPendingErrors[index] = 0;
		try {
			const next = readStreamIteratorNext(iterator);
			if (isPromiseLike(next)) {
				this.awaitRead(index, next);
			} else {
				this.pendingResults[index] = next;
				this.readyIndices.push(index);
				this.notifyReady();
			}
		} catch (error) {
			this.pendingErrors[index] = error;
			this.hasPendingErrors[index] = 1;
			this.readyIndices.push(index);
			this.notifyReady();
		}
	}

	/** Leave the synchronous paths and record the read when it settles. */
	private awaitRead(index: number, next: PromiseLike<MergeResult<T>>): void {
		this.allReadsSynchronous = false;
		Promise.resolve(next).then(
			(result) => {
				this.pendingResults[index] = result;
				this.markReady(index);
			},
			(error: unknown) => {
				this.pendingErrors[index] = error;
				this.hasPendingErrors[index] = 1;
				this.markReady(index);
			},
		);
	}

	private waitForReady(): Promise<void> {
		return new Promise((resolve) => {
			this.resolveReady = resolve;
		});
	}

	/** Several inputs, all synchronous so far: return the next ready record. */
	private advanceSynchronousRecord(): MergeResult<T> | undefined {
		if (!this.synchronousPathOpen()) return undefined;
		const { readyIndices } = this;
		if (this.resumeIndex !== undefined) {
			const index = this.resumeIndex;
			this.resumeIndex = undefined;
			this.pendingOrder[index] = this.nextReadOrder++;
			this.hasPendingErrors[index] = 0;
			try {
				const next = readStreamIteratorNext(this.iterators[index]!);
				if (isPromiseLike(next)) {
					this.awaitRead(index, next);
					return undefined;
				}
				this.pendingResults[index] = next;
				readyIndices.push(index);
			} catch (error) {
				this.pendingErrors[index] = error;
				this.hasPendingErrors[index] = 1;
				readyIndices.push(index);
			}
		}
		if (this.readyHead === readyIndices.length) return undefined;
		const index = readyIndices[this.readyHead]!;
		const element = this.readyRecord(index);
		if (element === undefined) return undefined;
		this.readyHead += 1;
		if (this.readyHead === readyIndices.length) {
			readyIndices.length = 0;
			this.readyHead = 0;
		}
		this.takePending(index);
		this.resumeIndex = index;
		return yieldedResult(element);
	}

	/** One synchronous input: return its next record without queueing. */
	private advanceSingleSynchronousRecord(): MergeResult<T> | undefined {
		if (!this.synchronousPathOpen()) return undefined;
		const { readyIndices } = this;
		if (this.resumeIndex !== undefined) {
			this.resumeIndex = undefined;
			this.pendingOrder[0] = this.nextReadOrder++;
			this.hasPendingErrors[0] = 0;
			try {
				const next = readStreamIteratorNext(this.iterators[0]!);
				if (isPromiseLike(next)) {
					this.awaitRead(0, next);
					return undefined;
				}
				this.pendingResults[0] = next;
			} catch (error) {
				this.pendingErrors[0] = error;
				this.hasPendingErrors[0] = 1;
			}
			readyIndices.length = 0;
			this.readyHead = 0;
			readyIndices.push(0);
		}
		if (this.readyHead === readyIndices.length || this.hasPendingErrors[0]) {
			return undefined;
		}
		const result = this.pendingResults[0]!;
		if (result.done || "kind" in result.value) return undefined;
		this.pendingResults[0] = undefined;
		readyIndices.length = 0;
		this.readyHead = 0;
		this.resumeIndex = 0;
		return yieldedResult(result.value);
	}

	/** Whether nothing besides plain records needs the general path. */
	private synchronousPathOpen(): boolean {
		return (
			this.allReadsSynchronous &&
			!this.hasWatermarks &&
			this.ended.size === 0 &&
			this.blocked.size === 0 &&
			this.resumeBlocked === undefined &&
			this.pendingOutputs.length === 0
		);
	}

	/** The record pending for `index`, if its read produced one. */
	private readyRecord(index: number): StreamElement<T> | undefined {
		const hasFastElement = this.hasPendingFastElements[index] !== 0;
		if (
			this.hasPendingErrors[index] ||
			(!hasFastElement && this.pendingResults[index] === undefined)
		) {
			return undefined;
		}
		const result = hasFastElement ? undefined : this.pendingResults[index]!;
		const element = hasFastElement
			? this.pendingFastElements[index]!
			: result!.value;
		if ((!hasFastElement && result!.done) || "kind" in element) {
			return undefined;
		}
		return element;
	}

	/** Clear the element pending for `index` once it is taken. */
	private takePending(index: number): void {
		if (this.hasPendingFastElements[index] !== 0) {
			this.pendingFastElements[index] = undefined;
			this.hasPendingFastElements[index] = 0;
		} else {
			this.pendingResults[index] = undefined;
		}
	}

	private switchToGeneralMerge(): void {
		this.synchronousRecordMerge = false;
		this.readyIndices.length = 0;
		this.readyHead = 0;
		for (let offset = 0; offset < this.inputCount; offset += 1) {
			const index = (this.nextSynchronousInput + offset) % this.inputCount;
			if (
				this.pendingResults[index] !== undefined ||
				this.hasPendingFastElements[index] ||
				this.hasPendingErrors[index]
			) {
				this.readyIndices.push(index);
			}
		}
	}

	/** Round-robin record merge while every input yields records synchronously. */
	private takeSynchronousRecordMerge(): StreamElement<T> | undefined {
		if (!this.synchronousRecordMerge) return undefined;
		if (this.resumeIndex !== undefined) {
			const index = this.resumeIndex;
			this.resumeIndex = undefined;
			if (!this.readSynchronously(index)) {
				this.switchToGeneralMerge();
				return undefined;
			}
		}
		const index = this.nextSynchronousInput;
		const element = this.readyRecord(index);
		if (element === undefined) {
			this.switchToGeneralMerge();
			return undefined;
		}
		this.takePending(index);
		this.resumeIndex = index;
		const nextIndex = index + 1;
		this.nextSynchronousInput = nextIndex === this.inputCount ? 0 : nextIndex;
		return element;
	}

	/** Read input `index` through its fast path; false when the read is async. */
	private readSynchronously(index: number): boolean {
		this.pendingOrder[index] = this.nextReadOrder++;
		this.hasPendingErrors[index] = 0;
		try {
			const fastElement = this.fastNexts[index]?.();
			if (fastElement === STREAM_FAST_NEXT_DONE) {
				this.pendingFastElements[index] = undefined;
				this.hasPendingFastElements[index] = 0;
				this.pendingResults[index] = doneResult();
			} else if (fastElement !== undefined) {
				this.pendingResults[index] = undefined;
				this.pendingFastElements[index] = fastElement;
				this.hasPendingFastElements[index] = 1;
			} else {
				const next = readStreamIteratorNext(this.iterators[index]!);
				if (isPromiseLike(next)) {
					this.awaitRead(index, next);
					return false;
				}
				this.pendingFastElements[index] = undefined;
				this.hasPendingFastElements[index] = 0;
				this.pendingResults[index] = next;
			}
		} catch (error) {
			this.pendingErrors[index] = error;
			this.hasPendingErrors[index] = 1;
		}
		return true;
	}

	private fail(error: unknown): Promise<MergeResult<T>> {
		return this.close().then(() => {
			throw error;
		});
	}

	private advance(): MergeResult<T> | Promise<MergeResult<T>> {
		if (this.closed) return doneResult();
		try {
			this.initialize();
			if (this.synchronousRecordMerge) {
				const element = this.takeSynchronousRecordMerge();
				if (element !== undefined) return yieldedResult(element);
			}
			if (this.pendingOutputs.length > 0) {
				return yieldedResult(this.pendingOutputs.shift()!);
			}
			const synchronousRecord =
				this.inputCount === 1
					? this.advanceSingleSynchronousRecord()
					: this.advanceSynchronousRecord();
			if (synchronousRecord) return synchronousRecord;
			if (this.resumeBlocked) {
				const blockedIndices = this.resumeBlocked;
				this.resumeBlocked = undefined;
				for (const index of blockedIndices) {
					this.blocked.delete(index);
					this.readNext(index);
				}
			}
			if (this.resumeIndex !== undefined) {
				const index = this.resumeIndex;
				this.resumeIndex = undefined;
				this.readNext(index);
			}
			return this.advanceReady();
		} catch (error) {
			return this.fail(error);
		}
	}

	/** Consume settled reads until one of them produces output. */
	private advanceReady(): MergeResult<T> | Promise<MergeResult<T>> {
		const { readyIndices } = this;
		while (true) {
			if (this.pendingOutputs.length > 0) {
				return yieldedResult(this.pendingOutputs.shift()!);
			}
			if (this.ended.size === this.inputCount) {
				return this.close().then(doneResult<StreamElement<T>>);
			}
			if (this.readyHead === readyIndices.length) {
				return this.waitForReady().then(() => this.advance());
			}
			const index = readyIndices[this.readyHead++]!;
			if (this.readyHead === readyIndices.length) {
				readyIndices.length = 0;
				this.readyHead = 0;
			}
			if (this.hasPendingErrors[index]) {
				return this.fail(this.pendingErrors[index]);
			}
			const hasFastElement = this.hasPendingFastElements[index] !== 0;
			const result = hasFastElement ? undefined : this.pendingResults[index]!;
			const element = hasFastElement
				? this.pendingFastElements[index]!
				: result!.value;
			this.takePending(index);
			if (!hasFastElement && result!.done) {
				this.onInputEnded(index);
				continue;
			}
			if (!("kind" in element)) {
				this.resumeIndex = index;
				return yieldedResult(element);
			}
			if (element.kind === "checkpoint") {
				this.onCheckpoint(index, element);
				continue;
			}
			const output = this.onControlElement(index, element);
			if (output) return output;
			this.readNext(index);
		}
	}

	private onInputEnded(index: number): void {
		const { ended } = this;
		ended.add(index);
		this.watermarks[index] = Number.POSITIVE_INFINITY;
		const status = mergedWatermarkStatus(this.statuses, ended);
		if (status === "idle") this.flushIdleWatermark();
		if (status !== this.emittedStatus) {
			this.emittedStatus = status;
			this.pendingOutputs.push(watermarkStatusElement(status));
		}
		if (this.hasWatermarks) {
			const watermark =
				ended.size === this.inputCount
					? Number.POSITIVE_INFINITY
					: minimumActiveWatermark(
							this.watermarks,
							this.statuses,
							ended,
							this.unalignedInputs,
						);
			if (watermark !== undefined && watermark > this.emittedWatermark) {
				this.emittedWatermark = watermark;
				this.pendingOutputs.push(watermarkElement(watermark));
			}
		}
		const activeInputs = this.inputCount - ended.size;
		if (this.blocked.size > 0 && this.blocked.size === activeInputs) {
			this.emitAlignedCheckpoint();
		}
	}

	/**
	 * Block an input at its barrier until every active input reaches one. A
	 * source only joins the checkpoint in progress, so a barrier with a higher
	 * ID means that the job gave up the earlier checkpoints: their barriers can
	 * no longer be aligned, and the inputs that wait at them read on.
	 */
	private onCheckpoint(index: number, element: StreamCheckpointBarrier): void {
		const previousId = this.lastCheckpointIds[index] ?? 0n;
		if (element.checkpointId <= previousId) {
			throw new Error(
				`Union input ${index} emitted checkpoint ${element.checkpointId} ` +
					`after ${previousId}`,
			);
		}
		this.lastCheckpointIds[index] = element.checkpointId;
		if (this.lastCheckpointIds.some((id) => id > element.checkpointId)) {
			this.dropBarrier(index, element);
			return;
		}
		for (const [other, barrier] of this.blocked) {
			if (barrier.checkpointId < element.checkpointId) {
				this.blocked.delete(other);
				this.dropBarrier(other, barrier);
			}
		}
		this.blocked.set(index, element);
		this.latestBarriers[index] = element;
		if (this.blocked.size === this.inputCount - this.ended.size) {
			this.emitAlignedCheckpoint();
		}
	}

	/** Reads on past a barrier, keeping only the state that is final. */
	private dropBarrier(index: number, barrier: StreamCheckpointBarrier): void {
		const finalKeys = finalStateKeys(barrier);
		const states = new Map<string, unknown>();
		for (const [key, state] of barrier.states) {
			if (finalKeys.has(key)) states.set(key, state);
			else closeCheckpointStreams([state]);
		}
		this.latestBarriers[index] = { ...barrier, states };
		this.readNext(index);
	}

	private emitAlignedCheckpoint(): void {
		const first = this.blocked.values().next().value!;
		const barriers = this.latestBarriers.flatMap((barrier, index) => {
			if (!barrier) return [];
			// No state of an input that ended changes anymore.
			return this.ended.has(index)
				? [{ ...barrier, isTerminal: true as const }]
				: [barrier];
		});
		this.pendingOutputs.push({
			kind: "checkpoint",
			checkpointId: first.checkpointId,
			states: mergeInputCheckpointStates(barriers.map(({ states }) => states)),
			...mergedBarrierEnd(barriers),
		});
		this.resumeBlocked = [...this.blocked.keys()];
	}

	/**
	 * Combine a watermark or status into the merged output. Returns the output
	 * to yield, or undefined when the input should be read again.
	 */
	private onControlElement(
		index: number,
		element: StreamWatermark | StreamWatermarkStatus | StreamSideOutput,
	): MergeResult<T> | undefined {
		if (element.kind === "watermark") {
			this.hasWatermarks = true;
			validateWatermark(element);
			const previous = this.watermarks[index] ?? Number.NEGATIVE_INFINITY;
			if (element.timestamp > previous) {
				this.watermarks[index] = element.timestamp;
				if (element.timestamp >= this.emittedWatermark)
					this.unalignedInputs.delete(index);
				const watermark = minimumActiveWatermark(
					this.watermarks,
					this.statuses,
					this.ended,
					this.unalignedInputs,
				);
				if (watermark !== undefined && watermark > this.emittedWatermark) {
					this.emittedWatermark = watermark;
					this.resumeIndex = index;
					return yieldedResult(watermarkElement(watermark));
				}
			}
			return undefined;
		}
		if (element.kind === "watermark-status" && isSourceSplitFinished(element)) {
			// Split completion is not an input status change; forward it to the
			// split-aware watermark generator downstream.
			if (element.sourceSplitId === undefined) return undefined;
			this.resumeIndex = index;
			return yieldedResult(
				sourceSplitFinishedMarker(element, this.emittedStatus),
			);
		}
		if (element.kind === "watermark-status") {
			// Split status belongs to the source split. The downstream watermark
			// generator needs it before that split's first record arrives.
			if (element.sourceSplitId !== undefined) {
				this.resumeIndex = index;
				return yieldedResult(element);
			}
			return this.onInputStatus(index, element.status);
		}
		this.resumeIndex = index;
		return yieldedResult(element);
	}

	private onInputStatus(
		index: number,
		inputStatus: "active" | "idle",
	): MergeResult<T> | undefined {
		this.statuses[index] = inputStatus;
		if (
			inputStatus === "idle" ||
			(this.watermarks[index] ?? Number.NEGATIVE_INFINITY) <
				this.emittedWatermark
		) {
			this.unalignedInputs.add(index);
		} else {
			this.unalignedInputs.delete(index);
		}
		const status = mergedWatermarkStatus(this.statuses, this.ended);
		if (status === "idle") this.flushIdleWatermark();
		if (status !== this.emittedStatus) {
			this.emittedStatus = status;
			this.pendingOutputs.push(watermarkStatusElement(status));
		}
		if (status === "active" && this.hasWatermarks) {
			const watermark = minimumActiveWatermark(
				this.watermarks,
				this.statuses,
				this.ended,
				this.unalignedInputs,
			);
			if (watermark !== undefined && watermark > this.emittedWatermark) {
				this.emittedWatermark = watermark;
				this.pendingOutputs.push(watermarkElement(watermark));
			}
		}
		if (this.pendingOutputs.length === 0) return undefined;
		this.resumeIndex = index;
		return yieldedResult(this.pendingOutputs.shift()!);
	}

	/** Flush the highest remaining watermark before all inputs become idle. */
	private flushIdleWatermark(): void {
		if (!this.hasWatermarks) return;
		let maximum = Number.NEGATIVE_INFINITY;
		for (const [input, watermark] of this.watermarks.entries()) {
			if (!this.ended.has(input)) maximum = Math.max(maximum, watermark);
		}
		if (maximum > this.emittedWatermark) {
			this.emittedWatermark = maximum;
			this.pendingOutputs.push(watermarkElement(maximum));
		}
	}
}

async function closeIterator<T>(iterator: AsyncIterator<T>): Promise<void> {
	try {
		await iterator.return?.();
	} catch {
		// Cleanup keeps the original iteration result.
	}
}

function closeIteratorsWithoutWaiting<T>(
	iterators: readonly AsyncIterator<T>[],
): void {
	for (const iterator of iterators) detachCleanup(closeIterator(iterator));
}

function mergeInputCheckpointStates(
	statesByInput: readonly ReadonlyMap<string, unknown>[],
): Map<string, unknown> {
	const merged = new Map<string, unknown>();
	for (const states of statesByInput) {
		for (const [key, state] of states) {
			// Inputs fed by worker processes carry structured clones of the same
			// upstream state, so equal states must match by value, not identity.
			merged.set(
				key,
				merged.has(key)
					? mergeCheckpointState(
							merged.get(key),
							state,
							`Union checkpoint contains conflicting state for ${key}`,
						)
					: state,
			);
		}
	}
	return merged;
}

function minimumActiveWatermark(
	watermarks: readonly number[],
	statuses: readonly ("active" | "idle")[],
	ended: ReadonlySet<number>,
	unaligned: ReadonlySet<number>,
): number | undefined {
	let minimum = Number.POSITIVE_INFINITY;
	let hasActiveInput = false;
	for (const [index, watermark] of watermarks.entries()) {
		if (
			ended.has(index) ||
			statuses[index] !== "active" ||
			unaligned.has(index)
		)
			continue;
		minimum = Math.min(minimum, watermark);
		hasActiveInput = true;
	}
	return hasActiveInput ? minimum : undefined;
}

function mergedWatermarkStatus(
	statuses: readonly ("active" | "idle")[],
	ended: ReadonlySet<number>,
): "active" | "idle" {
	if (ended.size === statuses.length) return "active";
	for (const [index, status] of statuses.entries()) {
		if (!ended.has(index) && status === "active") return "active";
	}
	return "idle";
}

function watermarkElement(timestamp: number): StreamWatermark {
	return { kind: "watermark", timestamp };
}

function watermarkStatusElement(
	status: "active" | "idle",
): StreamWatermarkStatus {
	return { kind: "watermark-status", status };
}

function validateWatermark(watermark: StreamWatermark): void {
	if (
		!Number.isSafeInteger(watermark.timestamp) &&
		watermark.timestamp !== Number.POSITIVE_INFINITY
	) {
		throw new RangeError(
			"Watermarks must be safe integer milliseconds or Infinity",
		);
	}
}
