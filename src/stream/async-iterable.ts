import type {
	MaybePromise,
	StreamElement,
	StreamInput,
	StreamRecord,
	StreamCheckpointBarrier,
	StreamWatermark,
	StreamWatermarkStatus,
} from "./types.js";
import { isPromiseLike } from "./types.js";
import { AsyncLocalStorage } from "node:async_hooks";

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
		let settled = false;
		const cleanup = () => signal.removeEventListener("abort", onAbort);
		const resolveOnce = (result: T): void => {
			if (settled) return;
			settled = true;
			cleanup();
			resolve(result);
		};
		const rejectOnce = (error: unknown): void => {
			if (settled) return;
			settled = true;
			cleanup();
			reject(error);
		};
		const onAbort = () => {
			rejectOnce(signal.reason ?? new Error("Stream execution aborted"));
		};
		Promise.resolve(value).then(resolveOnce, rejectOnce);
		signal.addEventListener("abort", onAbort, { once: true });
	});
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
	let iterators: AsyncIterator<StreamElement<T>>[] | undefined;
	let watermarks: number[] = [];
	let statuses: ("active" | "idle")[] = [];
	const ended = new Set<number>();
	const blocked = new Map<number, StreamCheckpointBarrier>();
	let latestCheckpointStates: Map<string, unknown>[] = [];
	let lastCheckpointIds: bigint[] = [];
	let pendingResults: (IteratorResult<StreamElement<T>> | undefined)[] = [];
	let pendingFastElements: (StreamElement<T> | undefined)[] = [];
	let hasPendingFastElements = new Uint8Array(0);
	let fastNexts: StreamFastNextIterator<
		StreamElement<T>
	>[typeof STREAM_FAST_NEXT][] = [];
	let pendingErrors: unknown[] = [];
	let hasPendingErrors = new Uint8Array(0);
	let pendingOrder = new Float64Array(0);
	const readyIndices: number[] = [];
	let readyHead = 0;
	const pendingOutputs: StreamElement<T>[] = [];
	let nextReadOrder = 0;
	let allReadsSynchronous = true;
	let synchronousRecordMerge = false;
	let nextSynchronousInput = 0;
	const inputCount = inputs.length;
	let resolveReady: (() => void) | undefined;
	let emittedWatermark = Number.NEGATIVE_INFINITY;
	let emittedStatus: "active" | "idle" = "active";
	let hasWatermarks = false;
	let initialized = false;
	let closed = false;
	let resumeIndex: number | undefined;
	let resumeBlocked: number[] | undefined;

	const done = (): IteratorResult<StreamElement<T>> => ({
		value: undefined,
		done: true,
	});
	const yielded = (
		element: StreamElement<T>,
	): IteratorResult<StreamElement<T>> => ({
		value: element,
		done: false,
	});
	const notifyReady = (): void => {
		const resolve = resolveReady;
		resolveReady = undefined;
		resolve?.();
	};
	const markReady = (index: number): void => {
		const order = pendingOrder[index]!;
		if (readyHead > 0) {
			readyIndices.splice(0, readyHead);
			readyHead = 0;
		}
		let low = 0;
		let high = readyIndices.length;
		while (low < high) {
			const middle = (low + high) >>> 1;
			if (pendingOrder[readyIndices[middle]!]! < order) low = middle + 1;
			else high = middle;
		}
		readyIndices.splice(low, 0, index);
		notifyReady();
	};
	const markReadyInOrder = (index: number): void => {
		readyIndices.push(index);
		notifyReady();
	};
	const readNext = (index: number): void => {
		const iterator = iterators![index]!;
		pendingOrder[index] = nextReadOrder++;
		hasPendingErrors[index] = 0;
		try {
			const next = readStreamIteratorNext(iterator);
			if (isPromiseLike(next)) {
				allReadsSynchronous = false;
				Promise.resolve(next).then(
					(result) => {
						pendingResults[index] = result;
						markReady(index);
					},
					(error: unknown) => {
						pendingErrors[index] = error;
						hasPendingErrors[index] = 1;
						markReady(index);
					},
				);
			} else {
				pendingResults[index] = next;
				markReadyInOrder(index);
			}
		} catch (error) {
			pendingErrors[index] = error;
			hasPendingErrors[index] = 1;
			markReadyInOrder(index);
		}
	};
	const initialize = (): void => {
		if (initialized) return;
		initialized = true;
		iterators = inputs.map((input) => input[Symbol.asyncIterator]());
		fastNexts = iterators.map(
			(iterator) =>
				(iterator as StreamFastNextIterator<StreamElement<T>>)[
					STREAM_FAST_NEXT
				],
		);
		watermarks = inputs.map(() => Number.NEGATIVE_INFINITY);
		statuses = inputs.map((): "active" | "idle" => "active");
		latestCheckpointStates = inputs.map(() => new Map<string, unknown>());
		lastCheckpointIds = inputs.map(() => 0n);
		pendingResults = new Array(inputs.length);
		pendingFastElements = new Array(inputs.length);
		hasPendingFastElements = new Uint8Array(inputs.length);
		pendingErrors = new Array(inputs.length);
		hasPendingErrors = new Uint8Array(inputs.length);
		pendingOrder = new Float64Array(inputs.length);
		for (const index of iterators.keys()) readNext(index);
		if (inputs.length > 1 && allReadsSynchronous) {
			let hasOnlyRecords = true;
			for (const index of iterators.keys()) {
				const result = pendingResults[index];
				const element = hasPendingFastElements[index]
					? pendingFastElements[index]
					: result?.value;
				if (
					hasPendingErrors[index] ||
					(!hasPendingFastElements[index] && (!result || result.done)) ||
					!element ||
					"kind" in element
				) {
					hasOnlyRecords = false;
					break;
				}
			}
			if (hasOnlyRecords) {
				synchronousRecordMerge = true;
				readyIndices.length = 0;
				readyHead = 0;
			}
		}
	};
	const close = async (): Promise<void> => {
		if (closed) return;
		closed = true;
		if (iterators) closeIteratorsWithoutWaiting(iterators);
	};
	const waitForReady = (): Promise<void> =>
		new Promise((resolve) => {
			resolveReady = resolve;
		});
	const advanceSynchronousRecord = ():
		| IteratorResult<StreamElement<T>>
		| undefined => {
		if (
			!allReadsSynchronous ||
			hasWatermarks ||
			ended.size > 0 ||
			blocked.size > 0 ||
			resumeBlocked !== undefined ||
			pendingOutputs.length > 0
		) {
			return undefined;
		}
		if (resumeIndex !== undefined) {
			const index = resumeIndex;
			resumeIndex = undefined;
			pendingOrder[index] = nextReadOrder++;
			hasPendingErrors[index] = 0;
			try {
				const next = readStreamIteratorNext(iterators![index]!);
				if (isPromiseLike(next)) {
					allReadsSynchronous = false;
					Promise.resolve(next).then(
						(result) => {
							pendingResults[index] = result;
							markReady(index);
						},
						(error: unknown) => {
							pendingErrors[index] = error;
							hasPendingErrors[index] = 1;
							markReady(index);
						},
					);
					return undefined;
				}
				pendingResults[index] = next;
				readyIndices.push(index);
			} catch (error) {
				pendingErrors[index] = error;
				hasPendingErrors[index] = 1;
				readyIndices.push(index);
			}
		}
		if (readyHead === readyIndices.length) return undefined;
		const index = readyIndices[readyHead]!;
		const hasFastElement = hasPendingFastElements[index] !== 0;
		if (
			hasPendingErrors[index] ||
			(!hasFastElement && pendingResults[index] === undefined)
		)
			return undefined;
		const result = hasFastElement ? undefined : pendingResults[index]!;
		const element = hasFastElement
			? pendingFastElements[index]!
			: result!.value;
		if ((!hasFastElement && result!.done) || "kind" in element) {
			return undefined;
		}
		readyHead += 1;
		if (readyHead === readyIndices.length) {
			readyIndices.length = 0;
			readyHead = 0;
		}
		if (hasFastElement) {
			pendingFastElements[index] = undefined;
			hasPendingFastElements[index] = 0;
		} else {
			pendingResults[index] = undefined;
		}
		resumeIndex = index;
		return yielded(element);
	};
	const advanceSingleSynchronousRecord = ():
		| IteratorResult<StreamElement<T>>
		| undefined => {
		if (
			inputs.length !== 1 ||
			!allReadsSynchronous ||
			hasWatermarks ||
			ended.size > 0 ||
			blocked.size > 0 ||
			resumeBlocked !== undefined ||
			pendingOutputs.length > 0
		) {
			return undefined;
		}
		if (resumeIndex !== undefined) {
			resumeIndex = undefined;
			pendingOrder[0] = nextReadOrder++;
			hasPendingErrors[0] = 0;
			try {
				const next = readStreamIteratorNext(iterators![0]!);
				if (isPromiseLike(next)) {
					allReadsSynchronous = false;
					Promise.resolve(next).then(
						(result) => {
							pendingResults[0] = result;
							markReady(0);
						},
						(error: unknown) => {
							pendingErrors[0] = error;
							hasPendingErrors[0] = 1;
							markReady(0);
						},
					);
					return undefined;
				}
				pendingResults[0] = next;
			} catch (error) {
				pendingErrors[0] = error;
				hasPendingErrors[0] = 1;
			}
			readyIndices.length = 0;
			readyHead = 0;
			readyIndices.push(0);
		}
		if (readyHead === readyIndices.length || hasPendingErrors[0]) {
			return undefined;
		}
		const result = pendingResults[0]!;
		if (result.done || "kind" in result.value) return undefined;
		pendingResults[0] = undefined;
		readyIndices.length = 0;
		readyHead = 0;
		resumeIndex = 0;
		return yielded(result.value);
	};
	const switchToGeneralMerge = (): void => {
		synchronousRecordMerge = false;
		readyIndices.length = 0;
		readyHead = 0;
		for (let offset = 0; offset < inputs.length; offset += 1) {
			const index = (nextSynchronousInput + offset) % inputs.length;
			if (
				pendingResults[index] !== undefined ||
				hasPendingFastElements[index] ||
				hasPendingErrors[index]
			) {
				readyIndices.push(index);
			}
		}
	};
	const takeSynchronousRecordMerge = (): StreamElement<T> | undefined => {
		if (!synchronousRecordMerge) return undefined;
		if (resumeIndex !== undefined) {
			const index = resumeIndex;
			resumeIndex = undefined;
			const readOrder = nextReadOrder++;
			pendingOrder[index] = readOrder;
			hasPendingErrors[index] = 0;
			try {
				const fastElement = fastNexts[index]?.();
				if (fastElement === STREAM_FAST_NEXT_DONE) {
					pendingFastElements[index] = undefined;
					hasPendingFastElements[index] = 0;
					pendingResults[index] = done();
				} else if (fastElement !== undefined) {
					pendingResults[index] = undefined;
					pendingFastElements[index] = fastElement;
					hasPendingFastElements[index] = 1;
				} else {
					const next = readStreamIteratorNext(iterators![index]!);
					if (isPromiseLike(next)) {
						allReadsSynchronous = false;
						Promise.resolve(next).then(
							(result) => {
								pendingResults[index] = result;
								markReady(index);
							},
							(error: unknown) => {
								pendingErrors[index] = error;
								hasPendingErrors[index] = 1;
								markReady(index);
							},
						);
						switchToGeneralMerge();
						return undefined;
					}
					pendingFastElements[index] = undefined;
					hasPendingFastElements[index] = 0;
					pendingResults[index] = next;
				}
			} catch (error) {
				pendingErrors[index] = error;
				hasPendingErrors[index] = 1;
			}
		}
		const index = nextSynchronousInput;
		const hasFastElement = hasPendingFastElements[index] !== 0;
		if (
			hasPendingErrors[index] ||
			(!hasFastElement && pendingResults[index] === undefined)
		) {
			switchToGeneralMerge();
			return undefined;
		}
		const result = hasFastElement ? undefined : pendingResults[index]!;
		const element = hasFastElement
			? pendingFastElements[index]!
			: result!.value;
		if ((!hasFastElement && result!.done) || "kind" in element) {
			switchToGeneralMerge();
			return undefined;
		}
		if (hasFastElement) {
			pendingFastElements[index] = undefined;
			hasPendingFastElements[index] = 0;
		} else {
			pendingResults[index] = undefined;
		}
		resumeIndex = index;
		const nextIndex = index + 1;
		nextSynchronousInput = nextIndex === inputCount ? 0 : nextIndex;
		return element;
	};
	const advanceSynchronousRecordMerge = ():
		| IteratorResult<StreamElement<T>>
		| undefined => {
		const element = takeSynchronousRecordMerge();
		return element === undefined ? undefined : yielded(element);
	};
	const fail = (error: unknown): Promise<IteratorResult<StreamElement<T>>> =>
		close().then(() => {
			throw error;
		});
	const advance = ():
		| IteratorResult<StreamElement<T>>
		| Promise<IteratorResult<StreamElement<T>>> => {
		if (closed) return done();
		try {
			initialize();
			if (synchronousRecordMerge) {
				const synchronousRecord = advanceSynchronousRecordMerge();
				if (synchronousRecord) return synchronousRecord;
			}
			if (pendingOutputs.length > 0) {
				return yielded(pendingOutputs.shift()!);
			}
			const synchronousRecord =
				inputs.length === 1
					? advanceSingleSynchronousRecord()
					: advanceSynchronousRecord();
			if (synchronousRecord) return synchronousRecord;
			if (resumeBlocked) {
				const blockedIndices = resumeBlocked;
				resumeBlocked = undefined;
				for (const index of blockedIndices) {
					blocked.delete(index);
					readNext(index);
				}
			}
			if (resumeIndex !== undefined) {
				const index = resumeIndex;
				resumeIndex = undefined;
				readNext(index);
			}

			while (true) {
				if (pendingOutputs.length > 0) {
					return yielded(pendingOutputs.shift()!);
				}
				if (ended.size === inputs.length) {
					return close().then(done);
				}
				if (readyHead === readyIndices.length) {
					return waitForReady().then(() => advance());
				}
				const index = readyIndices[readyHead++]!;
				if (readyHead === readyIndices.length) {
					readyIndices.length = 0;
					readyHead = 0;
				}
				if (hasPendingErrors[index]) return fail(pendingErrors[index]);
				const hasFastElement = hasPendingFastElements[index] !== 0;
				const result = hasFastElement ? undefined : pendingResults[index]!;
				const element = hasFastElement
					? pendingFastElements[index]!
					: result!.value;
				if (hasFastElement) {
					pendingFastElements[index] = undefined;
					hasPendingFastElements[index] = 0;
				} else {
					pendingResults[index] = undefined;
				}
				if (!hasFastElement && result!.done) {
					ended.add(index);
					watermarks[index] = Number.POSITIVE_INFINITY;
					const status = mergedWatermarkStatus(statuses, ended);
					if (status !== emittedStatus) {
						emittedStatus = status;
						pendingOutputs.push(watermarkStatusElement(status));
					}
					if (hasWatermarks) {
						const watermark =
							ended.size === inputs.length
								? Number.POSITIVE_INFINITY
								: minimumActiveWatermark(watermarks, statuses, ended);
						if (watermark !== undefined && watermark > emittedWatermark) {
							emittedWatermark = watermark;
							pendingOutputs.push(watermarkElement(watermark));
						}
					}
					const activeInputs = inputs.length - ended.size;
					if (blocked.size > 0 && blocked.size === activeInputs) {
						pendingOutputs.push(
							alignedCheckpoint(
								inputs.length,
								ended,
								blocked,
								latestCheckpointStates,
								lastCheckpointIds,
							),
						);
						resumeBlocked = [...blocked.keys()];
					}
					continue;
				}

				if (!("kind" in element)) {
					resumeIndex = index;
					return yielded(element);
				}
				if (element.kind === "checkpoint") {
					const previousId = lastCheckpointIds[index] ?? 0n;
					if (element.checkpointId <= previousId) {
						throw new Error(
							`Union input ${index} emitted checkpoint ${element.checkpointId} ` +
								`after ${previousId}`,
						);
					}
					blocked.set(index, element);
					latestCheckpointStates[index] = new Map(element.states);
					lastCheckpointIds[index] = element.checkpointId;
					const activeInputs = inputs.length - ended.size;
					if (blocked.size === activeInputs) {
						pendingOutputs.push(
							alignedCheckpoint(
								inputs.length,
								ended,
								blocked,
								latestCheckpointStates,
								lastCheckpointIds,
							),
						);
						resumeBlocked = [...blocked.keys()];
					}
					continue;
				}
				if (element.kind === "watermark") {
					hasWatermarks = true;
					validateWatermark(element);
					const previous = watermarks[index] ?? Number.NEGATIVE_INFINITY;
					if (element.timestamp > previous) {
						watermarks[index] = element.timestamp;
						const watermark = minimumActiveWatermark(
							watermarks,
							statuses,
							ended,
						);
						if (watermark !== undefined && watermark > emittedWatermark) {
							emittedWatermark = watermark;
							resumeIndex = index;
							return yielded(watermarkElement(watermark));
						}
					}
				} else if (
					element.kind === "watermark-status" &&
					isSourceSplitFinished(element)
				) {
					// Split completion is not an input status change; forward it to
					// the split-aware watermark generator downstream.
					if (element.sourceSplitId !== undefined) {
						resumeIndex = index;
						return yielded(sourceSplitFinishedMarker(element, emittedStatus));
					}
				} else if (element.kind === "watermark-status") {
					statuses[index] = element.status;
					const status = mergedWatermarkStatus(statuses, ended);
					if (status !== emittedStatus) {
						emittedStatus = status;
						pendingOutputs.push(watermarkStatusElement(status));
					}
					if (status === "active" && hasWatermarks) {
						const watermark = minimumActiveWatermark(
							watermarks,
							statuses,
							ended,
						);
						if (watermark !== undefined && watermark > emittedWatermark) {
							emittedWatermark = watermark;
							pendingOutputs.push(watermarkElement(watermark));
						}
					}
					if (pendingOutputs.length > 0) {
						resumeIndex = index;
						return yielded(pendingOutputs.shift()!);
					}
				} else {
					resumeIndex = index;
					return yielded(element);
				}

				readNext(index);
			}
		} catch (error) {
			return fail(error);
		}
	};
	const next = ():
		| IteratorResult<StreamElement<T>>
		| Promise<IteratorResult<StreamElement<T>>> => {
		if (synchronousRecordMerge) {
			const synchronousRecord = advanceSynchronousRecordMerge();
			if (synchronousRecord) return synchronousRecord;
		}
		return advance();
	};
	const iterator = {
		next,
		[STREAM_FAST_NEXT]():
			| StreamElement<T>
			| typeof STREAM_FAST_NEXT_DONE
			| undefined {
			if (closed) return STREAM_FAST_NEXT_DONE;
			initialize();
			return takeSynchronousRecordMerge();
		},
		async return(): Promise<IteratorResult<StreamElement<T>>> {
			await close();
			return done();
		},
	};
	return asMaybeAsyncIterable({
		[Symbol.asyncIterator]: () => iterator,
	});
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

function alignedCheckpoint(
	inputCount: number,
	ended: ReadonlySet<number>,
	blocked: ReadonlyMap<number, StreamCheckpointBarrier>,
	latestStates: readonly ReadonlyMap<string, unknown>[],
	lastCheckpointIds: readonly bigint[],
): StreamCheckpointBarrier {
	const activeInputs = inputCount - ended.size;
	const first = blocked.values().next().value as StreamCheckpointBarrier;
	for (const barrier of blocked.values()) {
		if (barrier.checkpointId !== first.checkpointId) {
			throw new Error(
				`Union checkpoint alignment expected ${first.checkpointId}, ` +
					`received ${barrier.checkpointId}`,
			);
		}
	}
	for (const index of ended) {
		const last = lastCheckpointIds[index] ?? 0n;
		if (last > first.checkpointId) {
			throw new Error(
				`Union input ${index} advanced beyond an aligned checkpoint`,
			);
		}
	}
	return {
		kind: "checkpoint",
		checkpointId: first.checkpointId,
		states: mergeInputCheckpointStates(latestStates),
		...(blocked.size === activeInputs &&
			[...blocked.values()].every((barrier) => barrier.isTerminal) && {
				isTerminal: true as const,
			}),
	};
}

function mergeInputCheckpointStates(
	statesByInput: readonly ReadonlyMap<string, unknown>[],
): Map<string, unknown> {
	const merged = new Map<string, unknown>();
	for (const states of statesByInput) {
		for (const [key, state] of states) {
			if (merged.has(key) && !Object.is(merged.get(key), state)) {
				throw new Error(
					`Union checkpoint contains conflicting state for ${key}`,
				);
			}
			merged.set(key, state);
		}
	}
	return merged;
}

function minimumActiveWatermark(
	watermarks: readonly number[],
	statuses: readonly ("active" | "idle")[],
	ended: ReadonlySet<number>,
): number | undefined {
	let minimum = Number.POSITIVE_INFINITY;
	let hasActiveInput = false;
	for (const [index, watermark] of watermarks.entries()) {
		if (ended.has(index) || statuses[index] !== "active") continue;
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
