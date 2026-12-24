// Reading sources at run time: plain and checkpointed source reads, the
// barriers a source emits between records, and the readers of parallel and
// split sources. StreamGraphBuilder wires these into source nodes.

import { types as utilTypes } from "node:util";
import {
	asMaybeAsyncIterable,
	DETACHED_CLEANUP_GRACE_MS,
	markAbortSafe,
	mergeStreamElements,
	STREAM_FAST_NEXT_ABORT_NEUTRAL,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_CHECKS_ABORT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_NO_FALLBACK,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	STREAM_FAST_NEXT_READERS,
	readStreamIteratorNext,
} from "./async-iterable.js";
import type {
	StreamFastNextIterator,
	StreamFastNextReader,
	StreamFastNextReaderSet,
} from "./async-iterable.js";
import { isPromiseLike } from "./types.js";
import { checkpointStateKey } from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import {
	type CheckpointTriggerCoordinator,
	checkpointTriggersFromContext,
} from "./checkpoint-triggers.js";
import type { CheckpointTriggerReader } from "./checkpoint-triggers.js";
import type {
	CheckpointableStreamSource,
	ParallelCheckpointableStreamSource,
	StreamElement,
	StreamInput,
	StreamSourceEvent,
	SourceContext,
	StreamSource,
} from "./types.js";
import { withProducerSubtask } from "./local-exchange.js";
import { createOperatorIoMetrics, subtaskMetricGroup } from "./metrics.js";
import type { OperatorIoMetrics } from "./metrics.js";
import { ObservedInput } from "./observed-input.js";

export function withSubtaskMetricGroup(
	context: SourceContext,
	subtaskIndex: number | undefined,
): SourceContext {
	return {
		...context,
		...(subtaskIndex !== undefined && { subtaskIndex }),
		metricGroup: subtaskMetricGroup(context.metricGroup, subtaskIndex),
	};
}

function sourceSplitMetadata(
	splitId: unknown,
	sourceOperatorId: number,
	sourceSubtaskIndex: number,
): {
	readonly sourceSplitId?: string;
	readonly sourceOperatorId?: number;
	readonly sourceSubtaskIndex?: number;
} {
	if (splitId === undefined) return {};
	if (typeof splitId !== "string" || splitId.length === 0) {
		throw new TypeError("Source split IDs must be non-empty strings");
	}
	return { sourceSplitId: splitId, sourceOperatorId, sourceSubtaskIndex };
}

export function isParallelCheckpointableStreamSource<T>(
	source: StreamSource<T>,
): source is ParallelCheckpointableStreamSource<T> {
	return (
		typeof source !== "function" &&
		typeof (source as Partial<ParallelCheckpointableStreamSource<T>>)
			.createSubtaskSources === "function"
	);
}

/**
 * Waits for a source read or a checkpoint request, whichever comes first. A
 * read that already finished wins over a request that is already there, so
 * a stream of requests cannot hold back the source.
 */
function raceSourceWithRequest<T>(
	source: ObservedInput<IteratorResult<T>>,
	request: Promise<bigint>,
): Promise<SourceReadEvent<T>> {
	return new Promise((resolve, reject) => {
		const unsubscribe = source.listen((outcome) => {
			if (outcome.ok) resolve({ kind: "source", result: outcome.value });
			else reject(outcome.error);
		});
		request.then(
			(checkpointId) => {
				unsubscribe();
				resolve({ kind: "checkpoint-request", checkpointId });
			},
			(error: unknown) => {
				unsubscribe();
				reject(error);
			},
		);
	});
}

/**
 * One wait for the next checkpoint request, shared by the source reads that
 * start before the request arrives. Waiting once per request instead of once
 * per read keeps the per-record cost of a checkpointed source low.
 */
interface CheckpointRequestWait {
	/** Whether the wait ended, with `checkpointId` or `error`. */
	settled: boolean;
	failed: boolean;
	checkpointId: bigint | undefined;
	error: unknown;
	/** Ends the read that currently waits on this request, if any. */
	wake: (() => void) | undefined;
}

function waitForCheckpointRequest(
	triggerReader: CheckpointTriggerReader,
): CheckpointRequestWait {
	const wait: CheckpointRequestWait = {
		settled: false,
		failed: false,
		checkpointId: undefined,
		error: undefined,
		wake: undefined,
	};
	triggerReader.waitForCheckpoint().then(
		(checkpointId) => {
			wait.settled = true;
			wait.checkpointId = checkpointId;
			wait.wake?.();
		},
		(error: unknown) => {
			wait.settled = true;
			wait.failed = true;
			wait.error = error;
			wait.wake?.();
		},
	);
	return wait;
}

/**
 * Like {@link raceSourceWithRequest}, for a request wait that outlives the
 * read. A read that already finished still wins over a request that is
 * already there: its reaction is registered first. `startWait` returns a
 * wait that has not ended yet, so the request always ends the race through
 * `wake`.
 */
function raceSourceWithRequestWait<T>(
	source: ObservedInput<IteratorResult<T>>,
	startWait: () => CheckpointRequestWait,
): Promise<SourceReadEvent<T>> {
	return new Promise((resolve, reject) => {
		let request: CheckpointRequestWait | undefined;
		let unsubscribe = () => {};
		// Ends the race once; the source and the request can both settle.
		const finish = (): boolean => {
			if (request === undefined || request.wake !== wake) return false;
			request.wake = undefined;
			unsubscribe();
			return true;
		};
		const wake = () => {
			if (!finish()) return;
			if (request!.failed) reject(request!.error);
			else
				resolve({
					kind: "checkpoint-request",
					checkpointId: request!.checkpointId!,
				});
		};
		request = startWait();
		request.wake = wake;
		unsubscribe = source.listen((outcome) => {
			if (!finish()) return;
			if (outcome.ok) resolve({ kind: "source", result: outcome.value });
			else reject(outcome.error);
		});
	});
}

async function nextSourceValue<T>(
	readNext: () => Promise<IteratorResult<T>>,
	signal: AbortSignal,
): Promise<IteratorResult<T>> {
	signal.throwIfAborted();
	const next = readNext();
	if (signal.aborted) {
		// The read itself aborted the job, so no abort event will follow.
		void observeRejection(next);
		throw signal.reason;
	}
	let onAbort!: () => void;
	const aborted = new Promise<never>((_resolve, reject) => {
		onAbort = () => reject(signal.reason);
		signal.addEventListener("abort", onAbort, { once: true });
	});
	try {
		return await Promise.race([next, aborted]);
	} finally {
		signal.removeEventListener("abort", onAbort);
	}
}

function sourceIterator<T>(input: StreamInput<T>): {
	readonly iterator: Iterator<T> | AsyncIterator<T>;
	readonly synchronous: boolean;
} {
	const asyncIterator = (input as AsyncIterable<T>)[Symbol.asyncIterator];
	return typeof asyncIterator === "function"
		? { iterator: asyncIterator.call(input), synchronous: false }
		: {
				iterator: (input as Iterable<T>)[Symbol.iterator](),
				synchronous: true,
			};
}

function observeRejection<T>(promise: Promise<T>): Promise<T> {
	promise.catch(() => {});
	return promise;
}

type SourceReadModeListener = (abortSafe: boolean) => void;

/** Everything a source reader needs to open and read one source subtask. */
interface SourceRead<T> {
	readonly id: number;
	readonly source: StreamSource<T>;
	readonly checkpointable: CheckpointableStreamSource<T> | undefined;
	readonly context: SourceContext;
	readonly metrics: OperatorIoMetrics | undefined;
	readonly onReadMode: SourceReadModeListener | undefined;
}

type SourceReadEvent<R> =
	| { readonly kind: "source"; readonly result: IteratorResult<R> }
	| { readonly kind: "checkpoint-request"; readonly checkpointId: bigint };

export function readSourceInput<T>(
	id: number,
	source: StreamSource<T>,
	context: SourceContext,
	metrics?: OperatorIoMetrics,
	onReadMode?: SourceReadModeListener,
): AsyncIterable<StreamElement<T>> {
	const checkpointable =
		typeof source === "function"
			? undefined
			: (source as CheckpointableStreamSource<T>);
	const read: SourceRead<T> = {
		id,
		source,
		checkpointable,
		context,
		metrics,
		onReadMode,
	};
	if (checkpointable?.openWithCheckpoints) return readSourceEvents(read);
	if (context.checkpointingEnabled) return readCheckpointedRecords(read);
	return asMaybeAsyncIterable({
		[Symbol.asyncIterator]: () => new UncheckpointedSourceIterator(read),
	});
}

function openSourceInput<T>(
	read: SourceRead<T>,
): StreamInput<T> | Promise<StreamInput<T>> {
	const { checkpointable, context } = read;
	if (!checkpointable) {
		return (
			read.source as (
				context: SourceContext,
			) => StreamInput<T> | Promise<StreamInput<T>>
		)(context);
	}
	if (!checkpointable.open) {
		throw new Error(`Source ${read.id} does not provide an open function`);
	}
	return checkpointable.open(context);
}

async function closeSourceRead<T>(read: SourceRead<T>): Promise<void> {
	await read.checkpointable?.close?.(read.context);
}

/** Reads a source without checkpoints, synchronously when the input allows. */
class UncheckpointedSourceIterator<T> {
	private iterator: Iterator<T> | AsyncIterator<T> | undefined;
	private sourceFastNext: StreamFastNextReader<T> | undefined;
	private sourceFastNextAbortNeutral = false;
	private sourceFastNextNoFallback = false;
	private synchronous = false;
	private openStarted = false;
	private opening: Promise<void> | undefined;
	private finished = false;
	private closed = false;
	private closing: Promise<void> | undefined;
	private fastClose: Promise<void> | undefined;
	private readonly signal: AbortSignal;
	private readonly metrics: OperatorIoMetrics | undefined;

	constructor(private readonly read: SourceRead<T>) {
		this.signal = read.context.signal;
		this.metrics = read.metrics;
	}

	get [STREAM_FAST_NEXT_RECORDS_ONLY](): boolean {
		return true;
	}

	get [STREAM_FAST_NEXT_NO_FALLBACK](): boolean {
		return this.sourceFastNextNoFallback && this.synchronous && !this.fastClose;
	}

	readonly [STREAM_FAST_NEXT] = (
		signal?: AbortSignal,
		abortChecked = false,
	): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined => {
		if (this.finished)
			return this.fastClose ? undefined : STREAM_FAST_NEXT_DONE;
		const readSignal = signal ?? this.signal;
		if (this.sourceFastNextNoFallback && this.synchronous) {
			if (!abortChecked && readSignal.aborted) throw readSignal.reason;
			const readFastNext = this.sourceFastNext!;
			const fastValue = readFastNext(readSignal, abortChecked);
			if (!this.sourceFastNextAbortNeutral && readSignal.aborted) {
				throw readSignal.reason;
			}
			if (fastValue === STREAM_FAST_NEXT_DONE) return this.finishFastSource();
			this.metrics?.recordRecordOutput();
			return { value: fastValue as T, timestamp: undefined };
		}
		if (!this.openStarted && isPromiseLike(this.open())) return undefined;
		if (!this.synchronous) return undefined;
		if (!abortChecked && readSignal.aborted) throw readSignal.reason;
		const readFastNext = this.sourceFastNext;
		if (readFastNext) {
			const fastValue = readFastNext(readSignal, abortChecked);
			if (!this.sourceFastNextAbortNeutral && readSignal.aborted) {
				throw readSignal.reason;
			}
			if (fastValue === STREAM_FAST_NEXT_DONE) return this.finishFastSource();
			if (fastValue !== undefined) return this.output(fastValue);
		}
		const result = (this.iterator as Iterator<T>).next();
		if (readSignal.aborted) throw readSignal.reason;
		if (result.done) return this.finishFastSource();
		return this.output(result.value);
	};

	next():
		| IteratorResult<StreamElement<T>>
		| Promise<IteratorResult<StreamElement<T>>> {
		if (this.finished) {
			const pendingClose = this.fastClose;
			if (pendingClose) {
				return pendingClose.then(() => {
					if (this.fastClose === pendingClose) this.fastClose = undefined;
					return doneResult<StreamElement<T>>();
				});
			}
			return doneResult();
		}
		const opened = this.open();
		if (isPromiseLike(opened)) return opened.then(() => this.next());
		if (!this.synchronous) return this.nextAsync();
		const signal = this.signal;
		try {
			signal.throwIfAborted();
			const result = (this.iterator as Iterator<T>).next();
			signal.throwIfAborted();
			if (result.done) {
				this.finished = true;
				return this.close(false).then(() => doneResult());
			}
			return { value: this.output(result.value), done: false };
		} catch (error) {
			this.finished = true;
			return this.close(true).then(() => {
				throw error;
			});
		}
	}

	async return(): Promise<IteratorResult<StreamElement<T>>> {
		if (!this.openStarted) {
			this.finished = true;
			return doneResult();
		}
		try {
			await this.opening;
		} catch {
			this.finished = true;
			return doneResult();
		}
		this.finished = true;
		try {
			await this.fastClose;
		} catch {
			// Preserve the original source or execution failure.
		}
		await this.close(true);
		return doneResult();
	}

	private output(value: T): StreamElement<T> {
		this.metrics?.recordRecordOutput();
		return { value, timestamp: undefined };
	}

	private async nextAsync(): Promise<IteratorResult<StreamElement<T>>> {
		const signal = this.signal;
		try {
			if (signal.aborted) throw signal.reason;
			const iterator = this.iterator!;
			const result = await nextSourceValue(
				() => Promise.resolve(iterator.next()),
				signal,
			);
			if (signal.aborted) throw signal.reason;
			if (result.done) {
				this.finished = true;
				await this.close(false);
				return doneResult();
			}
			return { value: this.output(result.value), done: false };
		} catch (error) {
			this.finished = true;
			await this.close(true);
			throw error;
		}
	}

	private open(): void | Promise<void> {
		if (this.openStarted) return this.opening;
		this.openStarted = true;
		try {
			const input = openSourceInput(this.read);
			if (isPromiseLike(input)) {
				this.opening = Promise.resolve(input)
					.then((openedInput) => {
						this.initialize(openedInput);
						this.opening = undefined;
					})
					.catch((error: unknown) => this.failOpen(error));
			} else {
				this.initialize(input);
			}
		} catch (error) {
			this.opening = this.failOpen(error);
		}
		// A fast read can start the open and return before anyone awaits it.
		if (this.opening) void observeRejection(this.opening);
		return this.opening;
	}

	private async failOpen(error: unknown): Promise<never> {
		this.read.onReadMode?.(false);
		await this.close(false);
		throw error;
	}

	private initialize(input: StreamInput<T>): void {
		const opened = sourceIterator(input);
		this.iterator = opened.iterator;
		const fastIterator = opened.iterator as StreamFastNextIterator<T>;
		this.sourceFastNext = fastIterator[STREAM_FAST_NEXT];
		this.sourceFastNextAbortNeutral =
			fastIterator[STREAM_FAST_NEXT_ABORT_NEUTRAL] === true;
		this.sourceFastNextNoFallback =
			fastIterator[STREAM_FAST_NEXT_NO_FALLBACK] === true &&
			this.sourceFastNext !== undefined &&
			this.read.checkpointable?.close === undefined;
		this.synchronous = opened.synchronous;
		this.read.onReadMode?.(this.synchronous);
	}

	private finishFastSource(): typeof STREAM_FAST_NEXT_DONE | undefined {
		this.finished = true;
		const closing = this.read.checkpointable?.close?.(this.read.context);
		this.closed = true;
		if (!isPromiseLike(closing)) return STREAM_FAST_NEXT_DONE;
		// The close can fail before the reader asks for the end of the input.
		this.fastClose = observeRejection(
			Promise.resolve(closing).then(() => undefined),
		);
		return undefined;
	}

	/**
	 * Closes the source once. A caller that arrives while the close runs,
	 * such as a fan-out consumer's cleanup during cancellation, waits for it
	 * to finish, so the attempt does not settle or restart before the
	 * source's `finally` blocks have run. The first caller reports a failure.
	 */
	private async close(returnIterator: boolean): Promise<void> {
		if (this.closing) {
			await this.closing.catch(() => {});
			return;
		}
		if (this.closed) return;
		this.closed = true;
		this.closing = this.closeOnce(returnIterator);
		await this.closing;
	}

	private async closeOnce(returnIterator: boolean): Promise<void> {
		if (returnIterator) {
			await returnSourceIterator(this.iterator, this.read.context.signal);
		}
		await closeSourceRead(this.read);
	}
}

/** Checkpoint barrier bookkeeping shared by the checkpointed source readers. */
class SourceCheckpointSession<T> {
	pendingCheckpointId: bigint | undefined;
	private safeState: unknown;
	private hasSafeState = false;
	private recordsSinceSafeState = false;
	/** The checkpoint of the last barrier this source emitted. */
	private lastBarrierId: bigint | undefined;
	/** The wait for the next checkpoint request that reads share. */
	private requestWait: CheckpointRequestWait | undefined;
	private readonly startRequestWait = (): CheckpointRequestWait => {
		let wait = this.requestWait;
		// A request that already arrived may have been handled since; ask
		// the reader again rather than reuse its ID.
		if (wait === undefined || wait.settled) {
			wait = waitForCheckpointRequest(this.triggerReader!);
			this.requestWait = wait;
		}
		return wait;
	};

	private constructor(
		private readonly read: SourceRead<T>,
		private readonly stateKey: string,
		private readonly triggerCoordinator:
			| CheckpointTriggerCoordinator
			| undefined,
		private readonly triggerReader: CheckpointTriggerReader | undefined,
		private readonly unregisterCheckpointListener: (() => void) | undefined,
	) {}

	/** Restores the source and subscribes it to checkpoint requests. */
	static async open<T>(
		read: SourceRead<T>,
	): Promise<SourceCheckpointSession<T>> {
		const { checkpointable, context } = read;
		const stateKey = checkpointStateKey(
			"source",
			read.id,
			context.subtaskIndex,
		);
		const triggerCoordinator = context.checkpointingEnabled
			? checkpointTriggersFromContext(context)
			: undefined;
		if (context.checkpointingEnabled && !triggerCoordinator) {
			throw new Error("Checkpoint trigger coordinator is unavailable");
		}
		if (
			context.checkpointingEnabled &&
			(!checkpointable || checkpointable.supportsRestore === false)
		) {
			await closeSourceRead(read).catch(() => {});
			throw new Error(
				`Source ${read.id} must implement checkpoint snapshot and restore support`,
			);
		}
		const triggerReader = triggerCoordinator?.subscribe();
		if (context.checkpointingEnabled) {
			try {
				await checkpointable!.restoreState(
					context.restoredState.get(stateKey),
					context,
				);
			} catch (error) {
				triggerReader?.close(error);
				await closeSourceRead(read).catch(() => {});
				throw error;
			}
		}
		return new SourceCheckpointSession(
			read,
			stateKey,
			triggerCoordinator,
			triggerReader,
			triggerCoordinator && checkpointable
				? registerSourceCheckpointListener(
						triggerCoordinator,
						checkpointable,
						context,
					)
				: undefined,
		);
	}

	/** Whether the saved state covers exactly the records emitted so far. */
	get safeStateIsCurrent(): boolean {
		return this.hasSafeState && !this.recordsSinceSafeState;
	}

	/** Runs a source opening step and releases the session when it fails. */
	async openInput<I>(open: () => I | Promise<I>): Promise<I> {
		try {
			return await open();
		} catch (error) {
			await this.abort(error);
			throw error;
		}
	}

	/** Releases the session after a startup failure, keeping that failure. */
	async abort(
		error: unknown,
		iterator?: Iterator<unknown> | AsyncIterator<unknown>,
	): Promise<void> {
		this.triggerReader?.close(error);
		await returnSourceIterator(iterator, this.read.context.signal);
		this.unregisterCheckpointListener?.();
		await closeSourceRead(this.read).catch(() => {});
	}

	/** Releases the session once reading stops. */
	async finish(
		iterator: Iterator<unknown> | AsyncIterator<unknown>,
		sourceFinished: boolean,
	): Promise<void> {
		this.triggerReader?.close();
		if (!sourceFinished) {
			await returnSourceIterator(iterator, this.read.context.signal);
		}
		this.unregisterCheckpointListener?.();
		await closeSourceRead(this.read);
	}

	/** Takes a checkpoint request that arrived while the source was busy. */
	capturePending(): bigint | undefined {
		if (this.pendingCheckpointId === undefined) {
			this.pendingCheckpointId = this.triggerReader?.pendingCheckpointId;
		}
		return this.pendingCheckpointId;
	}

	/**
	 * Waits for the next source result or a checkpoint request. A request the
	 * session already took competes with the read only when its barrier can
	 * be emitted now (`canEmitBarrier`); otherwise the source must reach a
	 * position it can save first.
	 */
	readEvent<R>(
		next: ObservedInput<IteratorResult<R>>,
		canEmitBarrier = false,
	): Promise<SourceReadEvent<R>> {
		if (this.triggerReader) {
			if (this.pendingCheckpointId === undefined) {
				return raceSourceWithRequestWait(next, this.startRequestWait);
			}
			if (canEmitBarrier) {
				return raceSourceWithRequest(
					next,
					Promise.resolve(this.pendingCheckpointId),
				);
			}
		}
		return new Promise((resolve, reject) => {
			next.listen((outcome) => {
				if (outcome.ok) resolve({ kind: "source", result: outcome.value });
				else reject(outcome.error);
			});
		});
	}

	markRecordEmitted(): void {
		this.recordsSinceSafeState = true;
	}

	async snapshot(checkpointId?: bigint): Promise<void> {
		this.safeState = cloneSourceState(
			await this.read.checkpointable!.snapshotState(
				this.read.context,
				checkpointId,
			),
		);
		this.hasSafeState = true;
		this.recordsSinceSafeState = false;
	}

	/** Prepare the saved position without inspecting an in-flight read. */
	async prepareSnapshot(checkpointId: bigint): Promise<boolean> {
		const prepare = this.read.checkpointable!.prepareCheckpoint;
		if (prepare) {
			const prepared = await prepare.call(
				this.read.checkpointable,
				cloneSourceState(this.safeState),
				checkpointId,
				this.read.context,
			);
			if (prepared === undefined) {
				this.hasSafeState = false;
				return false;
			}
			this.safeState = cloneSourceState(prepared);
		}
		return true;
	}

	/** Emits a barrier that carries the saved state. */
	barrier(checkpointId: bigint): StreamElement<T> {
		return this.emitBarrier(checkpointId, this.safeState, false);
	}

	/** Snapshots the finished source and emits its final barrier. */
	async terminalBarrier(): Promise<StreamElement<T>> {
		const checkpointId = await this.finalCheckpointId();
		const state = await this.read.checkpointable!.snapshotState(
			this.read.context,
			checkpointId,
		);
		return this.emitBarrier(checkpointId, state, true);
	}

	output(element: StreamElement<T>): StreamElement<T> {
		this.read.metrics?.recordOutput(element);
		return element;
	}

	/**
	 * Picks the checkpoint for the final barrier. A source emits at most one
	 * barrier per checkpoint, so when the active checkpoint is one it already
	 * emitted (another source started it), the final barrier waits for that
	 * checkpoint to settle and joins the next one.
	 */
	private async finalCheckpointId(): Promise<bigint> {
		const pending =
			this.pendingCheckpointId ?? this.triggerReader?.pendingCheckpointId;
		if (pending !== undefined) return pending;
		const coordinator = this.triggerCoordinator!;
		let checkpointId = await coordinator.startCheckpoint();
		while (
			this.lastBarrierId !== undefined &&
			checkpointId <= this.lastBarrierId
		) {
			try {
				await coordinator.waitForCompletion(checkpointId);
			} catch (error) {
				// An expired or aborted checkpoint makes room for the next one;
				// a closed coordinator fails the source.
				if (!coordinator.isOpen()) throw error;
			}
			checkpointId = await coordinator.startCheckpoint();
		}
		return checkpointId;
	}

	private emitBarrier(
		checkpointId: bigint,
		state: unknown,
		isTerminal: boolean,
	): StreamElement<T> {
		if (this.triggerReader?.pendingCheckpointId === checkpointId) {
			this.triggerReader.markHandled(checkpointId);
		}
		this.pendingCheckpointId = undefined;
		this.lastBarrierId = checkpointId;
		return this.output({
			kind: "checkpoint",
			checkpointId,
			states: new Map([[this.stateKey, cloneSourceState(state)]]),
			...(isTerminal && { isTerminal: true as const }),
		});
	}
}

function registerSourceCheckpointListener<T>(
	coordinator: CheckpointTriggerCoordinator,
	source: CheckpointableStreamSource<T>,
	context: SourceContext,
): (() => void) | undefined {
	const { notifyCheckpointComplete, notifyCheckpointAborted } = source;
	if (!notifyCheckpointComplete && !notifyCheckpointAborted) return undefined;
	return coordinator.registerCheckpointListener({
		...(notifyCheckpointComplete && {
			notifyCheckpointComplete: (checkpointId: bigint) =>
				notifyCheckpointComplete.call(source, checkpointId, context),
		}),
		...(notifyCheckpointAborted && {
			notifyCheckpointAborted: (checkpointId: bigint) =>
				notifyCheckpointAborted.call(source, checkpointId, context),
		}),
	});
}

/** Reads a source that reports its own checkpoint-safe positions. */
async function* readSourceEvents<T>(
	read: SourceRead<T>,
): AsyncGenerator<StreamElement<T>, void, unknown> {
	const { id, context } = read;
	const checkpointable = read.checkpointable!;
	const session = await SourceCheckpointSession.open(read);
	read.onReadMode?.(false);
	const iterator = await session.openInput(
		async () =>
			sourceIterator(await checkpointable.openWithCheckpoints!(context))
				.iterator,
	);
	const checkpointing = Boolean(context.checkpointingEnabled);
	const snapshotOnRequest =
		checkpointing && checkpointable.checkpointMode === "request";
	const snapshotAtBoundary =
		checkpointing && checkpointable.checkpointMode === "read-boundary";
	const subtaskIndex = context.subtaskIndex ?? 0;
	let unregisterControl: (() => void) | undefined;
	let sourceFinished = false;
	try {
		unregisterControl = registerSourceSplitControl(
			id,
			subtaskIndex,
			context,
			checkpointable,
		);
		if (snapshotAtBoundary) await session.snapshot();
		let next = prefetchSourceValue(iterator, context.signal);
		while (true) {
			context.signal.throwIfAborted();
			// A request taken while the reader waited at a yield is served
			// without waiting for the source when its barrier can be emitted
			// now: an idle source may not produce another event before the
			// checkpoint expires.
			const event = await session.readEvent(
				next,
				snapshotOnRequest || session.safeStateIsCurrent,
			);
			context.signal.throwIfAborted();
			if (event.kind === "checkpoint-request") {
				session.pendingCheckpointId = event.checkpointId;
				if (snapshotOnRequest) await session.snapshot(event.checkpointId);
				else if (
					snapshotAtBoundary &&
					!(await session.prepareSnapshot(event.checkpointId))
				)
					continue;
				if (snapshotOnRequest || session.safeStateIsCurrent) {
					yield session.barrier(event.checkpointId);
				}
				continue;
			}
			session.capturePending();
			if (event.result.done) {
				sourceFinished = true;
				break;
			}
			const sourceEvent = event.result.value;
			if (sourceEvent.kind === "checkpoint") {
				if (checkpointing) {
					await session.snapshot(session.pendingCheckpointId);
					const pending = session.capturePending();
					if (pending !== undefined) {
						yield session.barrier(pending);
					}
				}
			} else {
				const isRecord = sourceEvent.kind === "record";
				if (isRecord && checkpointing && session.safeStateIsCurrent) {
					const pending = session.capturePending();
					if (
						pending !== undefined &&
						(!snapshotAtBoundary || (await session.prepareSnapshot(pending)))
					) {
						yield session.barrier(pending);
					}
				}
				const element = sourceEventElement(sourceEvent, id, subtaskIndex);
				if (isRecord) session.markRecordEmitted();
				yield session.output(element);
				const pending = session.capturePending();
				if (
					(snapshotOnRequest || snapshotAtBoundary) &&
					pending !== undefined
				) {
					await session.snapshot(pending);
					yield session.barrier(pending);
				}
			}
			session.capturePending();
			if (snapshotAtBoundary) await session.snapshot();
			next = prefetchSourceValue(iterator, context.signal);
		}
		if (checkpointing) yield await session.terminalBarrier();
	} finally {
		unregisterControl?.();
		await session.finish(iterator, sourceFinished);
	}
}

function registerSourceSplitControl<T>(
	id: number,
	subtaskIndex: number,
	context: SourceContext,
	source: CheckpointableStreamSource<T>,
): (() => void) | undefined {
	if (!context.sourceReaderControl || !source.pauseOrResumeSplits) return;
	const handle = (pause: readonly string[], resume: readonly string[]) =>
		source.pauseOrResumeSplits!(pause, resume, context);
	const unregister = context.sourceReaderControl.registerReader(
		id,
		subtaskIndex,
		handle,
	);
	let unregisterRemote: (() => void) | undefined;
	try {
		const runtime = context.workerRuntime;
		if (runtime && runtime.workerCount > 1 && runtime.workerIndex !== 0) {
			unregisterRemote = runtime.exchange.registerSourceReader(
				id,
				subtaskIndex,
				async (action) => {
					if (action.kind !== "pause-resume")
						throw new Error("Unexpected action for checkpointable source");
					await handle(action.splitsToPause, action.splitsToResume);
				},
			);
		}
	} catch (error) {
		unregister();
		throw error;
	}
	return () => {
		unregisterRemote?.();
		unregister();
	};
}

function sourceEventElement<T>(
	event: StreamSourceEvent<T>,
	sourceId: number,
	subtaskIndex: number,
): StreamElement<T> {
	switch (event.kind) {
		case "record":
			return {
				value: event.value,
				timestamp: event.timestamp,
				...sourceSplitMetadata(event.splitId, sourceId, subtaskIndex),
			};
		case "watermark":
			return {
				kind: "watermark",
				timestamp: event.timestamp,
				...sourceSplitMetadata(event.splitId, sourceId, subtaskIndex),
			};
		case "watermark-status":
			return {
				kind: "watermark-status",
				status: event.status,
				...sourceSplitMetadata(event.splitId, sourceId, subtaskIndex),
			};
		default:
			throw new Error(`Source ${sourceId} emitted an invalid source event`);
	}
}

/**
 * Reads a plain checkpointed source and emits a barrier for each checkpoint
 * request. A barrier carries the state for exactly the records before it.
 *
 * The source is snapshotted when a barrier needs it, not for each record,
 * because a synchronous read cannot overlap a request. An asynchronous read
 * can stay pending through a request. Unless the source declares that its
 * snapshot is safe at any time (`checkpointMode: "request"`), the reader
 * snapshots before each asynchronous read so that the barrier can be emitted
 * without waiting for that read.
 */
function readCheckpointedRecords<T>(
	read: SourceRead<T>,
): AsyncIterable<StreamElement<T>> {
	return {
		[Symbol.asyncIterator]: () =>
			new CheckpointedSourceIterator(read) as AsyncIterator<StreamElement<T>>,
	};
}

interface OpenedCheckpointedSource<T> {
	readonly session: SourceCheckpointSession<T>;
	readonly iterator: Iterator<T> | AsyncIterator<T>;
	readonly synchronous: boolean;
}

async function openCheckpointedSource<T>(
	read: SourceRead<T>,
): Promise<OpenedCheckpointedSource<T>> {
	const session = await SourceCheckpointSession.open(read);
	const opened = await session.openInput(async () =>
		sourceIterator(await openSourceInput(read)),
	);
	read.onReadMode?.(false);
	try {
		await session.snapshot();
	} catch (error) {
		await session.abort(error, opened.iterator);
		throw error;
	}
	return { session, ...opened };
}

/**
 * Reads synchronous checkpointed inputs without making each record read
 * asynchronous. Checkpoint and terminal barriers remain asynchronous steps.
 */
class CheckpointedSourceIterator<T> {
	private initialization: Promise<void> | undefined;
	private session: SourceCheckpointSession<T> | undefined;
	private iterator: Iterator<T> | AsyncIterator<T> | undefined;
	private asyncDelegate: AsyncIterator<StreamElement<T>> | undefined;
	private asyncDelegateStarted = false;
	private finishPromise: Promise<void> | undefined;
	private closeRequested = false;
	private barrierOnRequest = true;
	private deferCheckpointRead = false;
	private sourceFinished = false;
	private terminalBarrierEmitted = false;
	private finished = false;

	constructor(private readonly read: SourceRead<T>) {}

	next():
		| IteratorResult<StreamElement<T>>
		| Promise<IteratorResult<StreamElement<T>>> {
		if (this.finished) return doneResult();
		if (!this.session) return this.initialize().then(() => this.next());
		if (this.closeRequested) return this.return();
		const asyncDelegate = this.asyncDelegate;
		if (asyncDelegate) {
			this.asyncDelegateStarted = true;
			return asyncDelegate.next();
		}
		return this.nextSynchronous();
	}

	return(value?: unknown): Promise<IteratorResult<StreamElement<T>>> {
		if (this.finished) return Promise.resolve({ value, done: true });
		this.closeRequested = true;
		if (!this.session) {
			if (!this.initialization) {
				this.finished = true;
				return Promise.resolve({ value, done: true });
			}
			return this.initialization.then(
				() => this.return(value),
				() => ({ value, done: true }),
			);
		}
		const asyncDelegate = this.asyncDelegate;
		if (asyncDelegate && this.asyncDelegateStarted) {
			this.finished = true;
			return Promise.resolve(
				asyncDelegate.return?.(value) ?? { value, done: true },
			);
		}
		this.finished = true;
		return this.finishSession(this.sourceFinished).then(() => ({
			value,
			done: true,
		}));
	}

	throw(error?: unknown): Promise<IteratorResult<StreamElement<T>>> {
		if (this.finished) return Promise.reject(error);
		this.closeRequested = true;
		if (!this.session) {
			if (!this.initialization) {
				this.finished = true;
				return Promise.reject(error);
			}
			return this.initialization.then(
				() => this.throw(error),
				() => Promise.reject(error),
			);
		}
		const asyncDelegate = this.asyncDelegate;
		if (asyncDelegate && this.asyncDelegateStarted) {
			this.finished = true;
			return asyncDelegate.throw?.(error) ?? Promise.reject(error);
		}
		this.finished = true;
		return this.finishSession(this.sourceFinished).then(() =>
			Promise.reject(error),
		);
	}

	private initialize(): Promise<void> {
		if (this.initialization) return this.initialization;
		this.initialization = openCheckpointedSource(this.read).then(
			({ session, iterator, synchronous }) => {
				this.session = session;
				this.iterator = iterator;
				this.barrierOnRequest =
					this.read.checkpointable!.checkpointMode !== "end";
				if (!synchronous) {
					this.asyncDelegate = readCheckpointedRecordsFromOpen(
						this.read,
						session,
						iterator,
					)[Symbol.asyncIterator]();
				}
			},
			(error: unknown) => {
				this.finished = true;
				throw error;
			},
		);
		return this.initialization;
	}

	private nextSynchronous():
		| IteratorResult<StreamElement<T>>
		| Promise<IteratorResult<StreamElement<T>>> {
		if (this.closeRequested) return this.return();
		const session = this.session!;
		if (this.sourceFinished) {
			if (!this.terminalBarrierEmitted) {
				this.terminalBarrierEmitted = true;
				return session.terminalBarrier().then(
					(value) => ({ value, done: false }),
					(error: unknown) => this.fail(error, true),
				);
			}
			this.finished = true;
			return this.finishSession(true).then(() => doneResult());
		}
		try {
			this.read.context.signal.throwIfAborted();
			const pending = session.capturePending();
			if (
				pending !== undefined &&
				this.barrierOnRequest &&
				!this.deferCheckpointRead
			) {
				if (session.safeStateIsCurrent) {
					if (this.read.checkpointable!.prepareCheckpoint) {
						return session.prepareSnapshot(pending).then(
							(prepared) => {
								if (prepared) {
									return { value: session.barrier(pending), done: false };
								}
								this.deferCheckpointRead = true;
								return this.nextSynchronous();
							},
							(error: unknown) => this.fail(error, false),
						);
					}
					return { value: session.barrier(pending), done: false };
				}
				return session.snapshot(pending).then(
					() => {
						try {
							return { value: session.barrier(pending), done: false };
						} catch (error) {
							return this.fail(error, false);
						}
					},
					(error: unknown) => this.fail(error, false),
				);
			}
			this.deferCheckpointRead = false;
			const result = (this.iterator as Iterator<T>).next();
			this.read.context.signal.throwIfAborted();
			if (result.done) {
				this.sourceFinished = true;
				return this.nextSynchronous();
			}
			session.markRecordEmitted();
			return {
				value: session.output({ value: result.value, timestamp: undefined }),
				done: false,
			};
		} catch (error) {
			return this.fail(error, this.sourceFinished);
		}
	}

	private fail(error: unknown, sourceFinished: boolean): Promise<never> {
		this.finished = true;
		return this.finishSession(sourceFinished).then(() => {
			throw error;
		});
	}

	private finishSession(sourceFinished: boolean): Promise<void> {
		this.finishPromise ??= this.session!.finish(this.iterator!, sourceFinished);
		return this.finishPromise;
	}
}

async function* readCheckpointedRecordsFromOpen<T>(
	read: SourceRead<T>,
	session: SourceCheckpointSession<T>,
	iterator: Iterator<T> | AsyncIterator<T>,
): AsyncGenerator<StreamElement<T>, void, unknown> {
	const context = read.context;
	const checkpointMode = read.checkpointable!.checkpointMode;
	const barrierOnRequest = checkpointMode !== "end";
	let sourceFinished = false;
	try {
		const snapshotBeforeRead = checkpointMode === undefined;
		const snapshotAtBoundary = checkpointMode === "read-boundary";
		let next = prefetchSourceValue(iterator, context.signal);
		while (true) {
			context.signal.throwIfAborted();
			const event = await session.readEvent(
				next,
				snapshotAtBoundary && session.safeStateIsCurrent,
			);
			if (event.kind === "checkpoint-request") {
				session.pendingCheckpointId = event.checkpointId;
				if (barrierOnRequest) {
					if (
						snapshotAtBoundary &&
						!(await session.prepareSnapshot(event.checkpointId))
					)
						continue;
					if (!session.safeStateIsCurrent)
						await session.snapshot(event.checkpointId);
					yield session.barrier(event.checkpointId);
				}
				continue;
			}
			session.capturePending();
			if (event.result.done) {
				sourceFinished = true;
				break;
			}
			context.signal.throwIfAborted();
			if (snapshotBeforeRead)
				await session.snapshot(session.pendingCheckpointId);
			else session.markRecordEmitted();
			yield session.output({
				value: event.result.value,
				timestamp: undefined,
			});
			const pending = session.capturePending();
			if (pending !== undefined && barrierOnRequest) {
				if (!session.safeStateIsCurrent) await session.snapshot(pending);
				yield session.barrier(pending);
			}
			if (snapshotAtBoundary && !session.safeStateIsCurrent)
				await session.snapshot();
			next = prefetchSourceValue(iterator, context.signal);
		}
		yield await session.terminalBarrier();
	} finally {
		await session.finish(iterator, sourceFinished);
	}
}

/** Reads the subtasks of a parallel source that run on this worker. */
export function readParallelSource<T>(
	id: number,
	source: ParallelCheckpointableStreamSource<T>,
	parallelism: number,
	context: SourceContext,
	assignedSubtasks: readonly number[],
	trackProducerSubtask: boolean,
): AsyncIterable<StreamElement<T>> {
	const reader = new ParallelSourceReader(
		id,
		source,
		parallelism,
		context,
		assignedSubtasks,
		trackProducerSubtask,
	);
	const output: AsyncIterable<StreamElement<T>> = {
		[Symbol.asyncIterator]: () => reader as AsyncIterator<StreamElement<T>>,
	};
	return markAbortSafe(output, () => reader.readsWithoutAbortRace());
}

/**
 * Merges the readers of a parallel source. When every reader can read
 * records synchronously, records are taken round-robin from the readers
 * without going through the generic stream merge.
 */
class ParallelSourceReader<T> {
	private initializedReaders = 0;
	private synchronousReaders = 0;
	private initializationStarted = false;
	private initialization: Promise<void> | undefined;
	private mergedIterator: AsyncIterator<StreamElement<T>> | undefined;
	private mergedFastNext: StreamFastNextReader<StreamElement<T>> | undefined;
	private readerFastNexts: (
		| StreamFastNextReader<StreamElement<T>>
		| undefined
	)[] = [];
	private directFastReaders:
		| StreamFastNextReaderSet<StreamElement<T>>
		| undefined;
	private prefetchedElements: (StreamElement<T> | undefined)[] = [];
	private hasPrefetchedElements = new Uint8Array(0);
	private prefetchedErrors: unknown[] = [];
	private hasPrefetchedErrors = new Uint8Array(0);
	private returnReaders: (() => Promise<void>)[] = [];
	private directSourceMerge = false;
	private nextDirectSource = 0;
	private directRecordsRemaining = 0;
	private endedDirectSources = new Uint8Array(0);
	private endedDirectSourceCount = 0;
	private directSourceNoFallback = false;
	private readersProduceRecordsOnly = false;
	private completed = false;

	constructor(
		private readonly id: number,
		private readonly source: ParallelCheckpointableStreamSource<T>,
		private readonly parallelism: number,
		private readonly context: SourceContext,
		private readonly assignedSubtasks: readonly number[],
		private readonly trackProducerSubtask: boolean,
	) {}

	readonly [STREAM_FAST_NEXT_CHECKS_ABORT] = true;

	get [STREAM_FAST_NEXT_RECORDS_ONLY](): boolean {
		return this.readersProduceRecordsOnly;
	}

	get [STREAM_FAST_NEXT_NO_FALLBACK](): boolean {
		return this.directSourceMerge && this.directSourceNoFallback;
	}

	get [STREAM_FAST_NEXT_READERS]():
		| StreamFastNextReaderSet<StreamElement<T>>
		| undefined {
		return this.directSourceNoFallback ? this.directFastReaders : undefined;
	}

	readsWithoutAbortRace(): boolean {
		const assigned = this.assignedSubtasks.length;
		return (
			assigned > 0 &&
			this.initializedReaders === assigned &&
			this.synchronousReaders === assigned
		);
	}

	readonly next = ():
		| IteratorResult<StreamElement<T>>
		| Promise<IteratorResult<StreamElement<T>>> => {
		if (this.completed) return doneResult();
		let initialized: void | Promise<void>;
		try {
			initialized = this.initialize();
		} catch (error) {
			this.completed = true;
			return Promise.reject(error);
		}
		if (isPromiseLike(initialized)) {
			return initialized.then(
				() => this.next(),
				(error: unknown) => {
					this.completed = true;
					throw error;
				},
			);
		}
		try {
			let directElement:
				| StreamElement<T>
				| typeof STREAM_FAST_NEXT_DONE
				| undefined;
			if (this.directSourceMerge) {
				const signal = this.context.signal;
				if (signal.aborted) throw signal.reason;
				directElement = this.takeDirectRecord(signal);
			}
			if (directElement === STREAM_FAST_NEXT_DONE) {
				this.completed = true;
				return doneResult();
			}
			if (directElement !== undefined) {
				return { value: directElement, done: false };
			}
			const result = readStreamIteratorNext(this.mergedIterator!);
			if (isPromiseLike(result)) {
				return Promise.resolve(result).then(
					(ready) => {
						if (ready.done) this.completed = true;
						return ready;
					},
					(error: unknown) => {
						this.completed = true;
						throw error;
					},
				);
			}
			if (result.done) this.completed = true;
			return result;
		} catch (error) {
			this.completed = true;
			return Promise.reject(error);
		}
	};

	readonly [STREAM_FAST_NEXT] = (
		signal?: AbortSignal,
	): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined => {
		if (this.completed) return STREAM_FAST_NEXT_DONE;
		const readSignal = signal ?? this.context.signal;
		if (readSignal.aborted) throw readSignal.reason;
		if (
			!this.initializationStarted &&
			isPromiseLike(this.initialize(readSignal))
		) {
			return undefined;
		}
		if (this.directSourceMerge) {
			const directElement =
				this.directSourceNoFallback && this.directRecordsRemaining === 0
					? this.readNextDirectSource(readSignal)
					: this.takeDirectRecord(readSignal);
			if (directElement === STREAM_FAST_NEXT_DONE) {
				this.completed = true;
				return STREAM_FAST_NEXT_DONE;
			}
			if (directElement !== undefined) return directElement;
		}
		const mergedFastNext = this.mergedFastNext;
		if (!mergedFastNext) return undefined;
		const result = mergedFastNext();
		if (result === STREAM_FAST_NEXT_DONE) this.completed = true;
		return result;
	};

	async return(): Promise<IteratorResult<StreamElement<T>>> {
		if (!this.initializationStarted) {
			this.completed = true;
			return doneResult();
		}
		try {
			await this.initialization;
		} catch {
			this.completed = true;
			return doneResult();
		}
		this.completed = true;
		await this.mergedIterator?.return?.();
		await Promise.all(this.returnReaders.map((returnReader) => returnReader()));
		return doneResult();
	}

	private initialize(signal?: AbortSignal): void | Promise<void> {
		if (this.initializationStarted) return this.initialization;
		this.initializationStarted = true;
		const { context, id } = this;
		const readSignal = signal ?? context.signal;
		if (readSignal.aborted) throw readSignal.reason;
		if (context.signal.aborted) throw context.signal.reason;
		if (context.checkpointingEnabled && this.source.supportsRestore === false) {
			throw new Error(`Source ${id} does not support checkpoint restoration`);
		}
		const sources = this.source.createSubtaskSources(
			this.parallelism,
			{ ...context, operatorId: id },
			this.restoredSubtaskStates(),
		);
		if (!isPromiseLike(sources)) {
			this.initializeReaders(sources, readSignal);
			return;
		}
		// A fast read can start initialization and return before anyone awaits it.
		this.initialization = observeRejection(
			Promise.resolve(sources).then((resolved) => {
				this.initializeReaders(resolved, readSignal);
				this.initialization = undefined;
			}),
		);
		return this.initialization;
	}

	private restoredSubtaskStates(): unknown[] {
		const { context, id, parallelism } = this;
		return Array.from({ length: parallelism }, (_, subtaskIndex) => {
			const subtaskStateKey = checkpointStateKey("source", id, subtaskIndex);
			if (context.restoredState.has(subtaskStateKey)) {
				return context.restoredState.get(subtaskStateKey);
			}
			return parallelism === 1 && subtaskIndex === 0
				? context.restoredState.get(checkpointStateKey("source", id))
				: undefined;
		});
	}

	private initializeReaders(
		sources: readonly CheckpointableStreamSource<T>[],
		readerSignal: AbortSignal,
	): void {
		if (readerSignal.aborted) throw readerSignal.reason;
		if (this.context.signal.aborted) throw this.context.signal.reason;
		if (sources.length !== this.parallelism) {
			throw new Error(
				`Source ${this.id} created ${sources.length} reader sources for ` +
					`parallelism ${this.parallelism}`,
			);
		}
		const readers = this.assignedSubtasks.map((subtaskIndex) =>
			this.openReader(sources, subtaskIndex),
		);
		const readerIterators = readers.map(
			(reader) =>
				reader[Symbol.asyncIterator]() as AsyncIterator<StreamElement<T>> &
					StreamFastNextIterator<StreamElement<T>>,
		);
		this.readersProduceRecordsOnly = readerIterators.every(
			(reader) => reader[STREAM_FAST_NEXT_RECORDS_ONLY] === true,
		);
		this.readerFastNexts = readerIterators.map(
			(reader) => reader[STREAM_FAST_NEXT],
		);
		const readerCount = readerIterators.length;
		this.prefetchedElements = new Array(readerCount);
		this.hasPrefetchedElements = new Uint8Array(readerCount);
		this.prefetchedErrors = new Array(readerCount);
		this.hasPrefetchedErrors = new Uint8Array(readerCount);
		this.endedDirectSources = new Uint8Array(readerCount);
		this.endedDirectSourceCount = 0;
		this.returnReaders = [];
		const sharedReaders = readerIterators.map((reader, index) =>
			this.sharedReader(reader, index),
		);
		this.directSourceMerge = this.prefetchDirectRecords(readerSignal);
		this.directRecordsRemaining = this.directSourceMerge ? readerCount : 0;
		this.directSourceNoFallback =
			this.directSourceMerge &&
			readerIterators.every(
				(reader) => reader[STREAM_FAST_NEXT_NO_FALLBACK] === true,
			);
		this.directFastReaders = this.directSourceNoFallback
			? this.createDirectFastReaders()
			: undefined;
		this.mergedIterator =
			mergeStreamElements(sharedReaders)[Symbol.asyncIterator]();
		this.mergedFastNext = (
			this.mergedIterator as StreamFastNextIterator<StreamElement<T>>
		)[STREAM_FAST_NEXT];
	}

	private openReader(
		sources: readonly CheckpointableStreamSource<T>[],
		subtaskIndex: number,
	): AsyncIterable<StreamElement<T>> {
		const subtaskSource = sources[subtaskIndex];
		if (!subtaskSource) {
			throw new Error(`Source ${this.id} is missing reader ${subtaskIndex}`);
		}
		const sourceContext = withSubtaskMetricGroup(this.context, subtaskIndex);
		const reader = readSourceInput(
			this.id,
			subtaskSource,
			sourceContext,
			createOperatorIoMetrics(sourceContext.metricGroup!, 0),
			(abortSafe) => {
				this.initializedReaders += 1;
				if (abortSafe) this.synchronousReaders += 1;
			},
		);
		return this.trackProducerSubtask
			? withProducerSubtask(reader, this.id, this.parallelism, subtaskIndex)
			: reader;
	}

	/** Wraps a reader so the merge first sees what the direct merge prefetched. */
	private sharedReader(
		reader: AsyncIterator<StreamElement<T>>,
		index: number,
	): AsyncIterable<StreamElement<T>> {
		let returnPromise: Promise<void> | undefined;
		const returnReader = (): Promise<void> => {
			returnPromise ??= Promise.resolve(reader.return?.()).then(
				() => undefined,
			);
			return returnPromise;
		};
		this.returnReaders.push(returnReader);
		const iterator = {
			next: ():
				| IteratorResult<StreamElement<T>>
				| Promise<IteratorResult<StreamElement<T>>> => {
				if (this.hasPrefetchedErrors[index]) {
					this.hasPrefetchedErrors[index] = 0;
					const error = this.prefetchedErrors[index];
					this.prefetchedErrors[index] = undefined;
					throw error;
				}
				if (this.hasPrefetchedElements[index]) {
					this.hasPrefetchedElements[index] = 0;
					const element = this.prefetchedElements[index]!;
					this.prefetchedElements[index] = undefined;
					return { value: element, done: false };
				}
				return reader.next();
			},
			async return() {
				await returnReader();
				return { value: undefined, done: true };
			},
		};
		return asMaybeAsyncIterable({ [Symbol.asyncIterator]: () => iterator });
	}

	/** Reads one record from each reader to see if the direct merge applies. */
	private prefetchDirectRecords(readerSignal: AbortSignal): boolean {
		const fastNexts = this.readerFastNexts;
		if (
			this.context.checkpointingEnabled ||
			this.trackProducerSubtask ||
			fastNexts.length === 0 ||
			!fastNexts.every((fastNext) => fastNext !== undefined)
		) {
			return false;
		}
		for (let index = 0; index < fastNexts.length; index += 1) {
			let element: StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined;
			try {
				element = fastNexts[index]!(readerSignal, true);
			} catch (error) {
				this.prefetchedErrors[index] = error;
				this.hasPrefetchedErrors[index] = 1;
				return false;
			}
			if (element === undefined || element === STREAM_FAST_NEXT_DONE) {
				return false;
			}
			this.prefetchedElements[index] = element;
			this.hasPrefetchedElements[index] = 1;
			if ("kind" in element) return false;
		}
		return true;
	}

	private createDirectFastReaders(): StreamFastNextReaderSet<StreamElement<T>> {
		const reader = this;
		return {
			readers: this.readerFastNexts.map((readFastNext) => readFastNext!),
			get nextIndex() {
				return reader.nextDirectSource;
			},
			get prefetchedCount() {
				return reader.directRecordsRemaining;
			},
			takePrefetched(index) {
				if (!reader.hasPrefetchedElements[index]) return undefined;
				reader.hasPrefetchedElements[index] = 0;
				const element = reader.prefetchedElements[index]!;
				reader.prefetchedElements[index] = undefined;
				reader.directRecordsRemaining -= 1;
				return element;
			},
		};
	}

	/** Reads the next reader in turn while no record is prefetched. */
	private readNextDirectSource(
		signal: AbortSignal,
	): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined {
		const sourceCount = this.readerFastNexts.length;
		const index = this.nextDirectSource;
		if (this.endedDirectSources[index]) return this.takeDirectRecord(signal);
		const element = this.readerFastNexts[index]!(signal, true);
		this.nextDirectSource = index + 1 === sourceCount ? 0 : index + 1;
		if (element === undefined) {
			this.directSourceMerge = false;
		} else if (element === STREAM_FAST_NEXT_DONE) {
			this.endedDirectSources[index] = 1;
			this.endedDirectSourceCount += 1;
			if (this.endedDirectSourceCount === sourceCount) {
				this.directSourceMerge = false;
				return STREAM_FAST_NEXT_DONE;
			}
			return this.takeDirectRecord(signal);
		}
		return element;
	}

	/** Takes the next record in turn, starting with the prefetched ones. */
	private takeDirectRecord(
		signal: AbortSignal,
	): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined {
		const sourceCount = this.readerFastNexts.length;
		if (this.directRecordsRemaining > 0) {
			const index = this.nextDirectSource;
			const element = this.prefetchedElements[index]!;
			this.prefetchedElements[index] = undefined;
			this.hasPrefetchedElements[index] = 0;
			this.directRecordsRemaining -= 1;
			this.nextDirectSource = index + 1 === sourceCount ? 0 : index + 1;
			return element;
		}
		for (let attempt = 0; attempt < sourceCount; attempt += 1) {
			const index = this.nextDirectSource;
			const following = index + 1 === sourceCount ? 0 : index + 1;
			if (this.endedDirectSources[index]) {
				this.nextDirectSource = following;
				continue;
			}
			const element = this.readerFastNexts[index]!(signal, true);
			if (element === STREAM_FAST_NEXT_DONE) {
				this.endedDirectSources[index] = 1;
				this.endedDirectSourceCount += 1;
				this.nextDirectSource = following;
				if (this.endedDirectSourceCount === sourceCount) break;
				continue;
			}
			if (element === undefined) {
				this.directSourceMerge = false;
				return undefined;
			}
			if (
				(element as StreamElement<T> & { readonly kind?: unknown }).kind !==
				undefined
			) {
				this.prefetchedElements[index] = element;
				this.hasPrefetchedElements[index] = 1;
				this.directSourceMerge = false;
				return undefined;
			}
			this.nextDirectSource = following;
			return element;
		}
		this.directSourceMerge = false;
		return STREAM_FAST_NEXT_DONE;
	}
}

function doneResult<T>(): IteratorResult<T> {
	return { value: undefined, done: true };
}

/** Starts the next read of an asynchronous source; its failure is kept. */
function prefetchSourceValue<T>(
	iterator: Iterator<T> | AsyncIterator<T>,
	signal: AbortSignal,
): ObservedInput<IteratorResult<T>> {
	return new ObservedInput(
		nextSourceValue(
			() => Promise.resolve().then(() => iterator.next()),
			signal,
		),
	);
}

/**
 * Closes a source iterator, but stops waiting for the close once the job has
 * been aborted for the cleanup grace period. An async generator paused on an
 * await queues its return() behind that await, which may never finish; the
 * close then keeps running in the background.
 */
async function returnSourceIterator(
	iterator: Iterator<unknown> | AsyncIterator<unknown> | undefined,
	signal: AbortSignal,
	graceMs = DETACHED_CLEANUP_GRACE_MS,
): Promise<void> {
	let closing: unknown;
	try {
		closing = iterator?.return?.();
	} catch {
		// Preserve the original source or execution failure.
		return;
	}
	if (!isPromiseLike(closing)) return;
	// A failed close keeps the original source or execution failure.
	const closed = Promise.resolve(closing).then(
		() => undefined,
		() => undefined,
	);
	await new Promise<void>((resolve) => {
		let timer: ReturnType<typeof setTimeout> | undefined;
		const startGrace = () => {
			timer = setTimeout(finish, graceMs);
		};
		const finish = () => {
			clearTimeout(timer);
			signal.removeEventListener("abort", startGrace);
			resolve();
		};
		void closed.then(finish);
		if (signal.aborted) startGrace();
		else signal.addEventListener("abort", startGrace, { once: true });
	});
}

/**
 * Copies source state for a checkpoint; primitive states need no copy. A
 * plain object of primitive values, the usual shape of a source position,
 * gets the same copy as `structuredClone` without its serialization cost.
 */
function cloneSourceState<T>(state: T): T {
	switch (typeof state) {
		case "number":
		case "string":
		case "boolean":
		case "bigint":
		case "undefined":
			return state;
		default:
			if (state === null) return state;
			return (
				(copyFlatPlainObject(state) as T | undefined) ??
				cloneCheckpointState(state)
			);
	}
}

/** The most properties {@link copyFlatPlainObject} copies itself. */
const FLAT_STATE_MAX_KEYS = 16;

/**
 * Copies a plain object whose own enumerable properties all hold primitive
 * values `structuredClone` can copy, or returns `undefined` for any other
 * value. Such a copy equals what `structuredClone` returns.
 */
function copyFlatPlainObject(state: unknown): object | undefined {
	if (typeof state !== "object" || state === null) return undefined;
	if (Object.getPrototypeOf(state) !== Object.prototype) return undefined;
	// structuredClone rejects a proxy.
	if (utilTypes.isProxy(state)) return undefined;
	const keys = Object.keys(state);
	if (keys.length > FLAT_STATE_MAX_KEYS) return undefined;
	const source = state as Record<string, unknown>;
	const copy: Record<string, unknown> = {};
	for (const key of keys) {
		if (key === "__proto__") return undefined;
		const value = source[key];
		switch (typeof value) {
			case "number":
			case "string":
			case "boolean":
			case "bigint":
			case "undefined":
				copy[key] = value;
				break;
			default:
				if (value !== null) return undefined;
				copy[key] = value;
		}
	}
	return copy;
}
