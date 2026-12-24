import {
	checkpointStateKey,
	withIsolatedCheckpointState,
} from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import { closeAsyncIteratorWithoutWaiting } from "./async-iterable.js";
import {
	closeUserFunction,
	createOperatorRuntimeContext,
	rescaleRichOperatorState,
} from "./rich-functions.js";
import type { RichFunction } from "./rich-functions.js";
import { OperatorStateBackend } from "./managed-state.js";
import { FLINK_KEY_GROUP_HASH_ALGORITHM } from "./local-exchange.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import type { StateRescaler } from "./graph.js";
import type {
	MaybePromise,
	SourceContext,
	StreamElement,
	StreamRecord,
} from "./types.js";
import { isStreamCheckpointBarrier, isStreamControlElement } from "./types.js";

/** Completes one attempt of an `asyncWait()` request. */
export interface ResultFuture<T> {
	/**
	 * Completes the attempt with zero or more results, each emitted as a
	 * record. Only the first completion of an attempt counts.
	 */
	complete(results: Iterable<T>): void;
	/**
	 * Fails the attempt. Unless the retry strategy retries it, the error
	 * fails the job.
	 */
	completeExceptionally(error: unknown): void;
}

/**
 * The asynchronous call that `asyncWait()` makes for each record. As a rich
 * function, its `open()` gets a runtime context with operator state.
 */
export interface AsyncFunction<IN, OUT> extends RichFunction {
	/**
	 * Starts the request for `input` and completes `resultFuture` once, now
	 * or later. A throw or a rejected promise fails the attempt, as
	 * `completeExceptionally()` does.
	 */
	asyncInvoke(input: IN, resultFuture: ResultFuture<OUT>): MaybePromise<void>;
	/**
	 * Called when a request's total time, retries included, reaches
	 * `timeoutMs`. It must complete `resultFuture`, for example with a
	 * fallback. Without this hook, a timeout fails the job.
	 */
	timeout?(input: IN, resultFuture: ResultFuture<OUT>): MaybePromise<void>;
}

/** Decides which outcomes of an async request to retry. */
export interface AsyncRetryPredicate<OUT> {
	/** Returns true to retry a request that completed with these results. */
	resultPredicate?: (results: readonly OUT[]) => boolean;
	/** Returns true to retry a request that failed with this error. */
	exceptionPredicate?: (error: unknown) => boolean;
}

/**
 * Decides whether and when `asyncWait()` retries a request. Retries stop at
 * the request's timeout. Once the input ends, a retry that waits for its
 * delay runs at once, and no further retries start.
 */
export interface AsyncRetryStrategy<OUT> {
	/** Returns whether to retry after `currentAttempts` attempts, the first included. */
	canRetry(currentAttempts: number): boolean;
	/**
	 * Returns the delay before the next attempt after `currentAttempts`
	 * attempts: an integer from 0 to 2147483647 milliseconds, or the request
	 * fails.
	 */
	getBackoffTimeMillis(currentAttempts: number): number;
	/** Returns the predicates that pick which outcomes to retry. */
	getRetryPredicate(): AsyncRetryPredicate<OUT>;
}

/**
 * Options of the built-in async retry strategies. Without a predicate, no
 * outcome is retried.
 */
export interface AsyncRetryStrategyOptions<OUT> {
	/** The most retries after the first attempt, a positive safe integer. */
	readonly maxAttempts: number;
	/** Returns true to retry a request that completed with these results. */
	readonly resultPredicate?: (results: readonly OUT[]) => boolean;
	/** Returns true to retry a request that failed with this error. */
	readonly exceptionPredicate?: (error: unknown) => boolean;
}

/** Options of {@link fixedDelayAsyncRetryStrategy}. */
export interface FixedDelayAsyncRetryOptions<OUT>
	extends AsyncRetryStrategyOptions<OUT> {
	/** The delay before each retry, an integer from 1 to 2147483647 ms. */
	readonly backoffTimeMs: number;
}

/** Options of {@link exponentialBackoffAsyncRetryStrategy}. */
export interface ExponentialBackoffAsyncRetryOptions<OUT>
	extends AsyncRetryStrategyOptions<OUT> {
	/** The delay before the first retry, an integer from 1 to 2147483647 ms. */
	readonly initialDelayMs: number;
	/** The longest delay, an integer from `initialDelayMs` to 2147483647 ms. */
	readonly maxDelayMs: number;
	/** The factor each delay grows by, a finite number of at least 1. */
	readonly multiplier: number;
}

/** Options of `asyncWait()`. */
export interface AsyncWaitOptions<OUT = unknown> {
	/**
	 * The most requests a subtask has in flight, a positive safe integer.
	 * Reading input pauses at this limit.
	 */
	readonly capacity: number;
	/**
	 * The total time for a record, retries included, from 1 to 2147483647
	 * ms. Then the function's `timeout()` runs, or the job fails.
	 */
	readonly timeoutMs: number;
	/**
	 * `"ordered"`, the default, emits results in input order. `"unordered"`
	 * emits them as requests finish, but never past a watermark.
	 */
	readonly outputMode?: "ordered" | "unordered";
	/** Retries failed or unwanted outcomes. Without it, nothing is retried. */
	readonly retryStrategy?: AsyncRetryStrategy<OUT>;
}

type AsyncRequestOutcome<T> =
	| { readonly status: "completed"; readonly values: readonly T[] }
	| { readonly status: "failed"; readonly error: unknown };

interface AsyncRequestEvent<T> {
	readonly kind: "request";
	readonly sequence: number;
	readonly outcome: AsyncRequestOutcome<T>;
}

interface AsyncRequestHandle<T> {
	readonly promise: Promise<AsyncRequestEvent<T>>;
	cancel(reason: unknown): void;
	finishRetries(): void;
}

interface AsyncRequestSlot<IN, OUT> {
	readonly sequence: number;
	readonly segment: number;
	readonly record: StreamRecord<IN>;
	outcome: AsyncRequestOutcome<OUT> | undefined;
}

interface AsyncWaitOperatorSnapshot<IN> {
	readonly kind: "async-wait";
	readonly version: 1;
	readonly functionState: unknown;
	readonly pendingRecords: readonly StreamRecord<IN>[];
}

interface AsyncWaitRestoredState<IN> {
	readonly functionState: unknown;
	readonly pendingRecords: readonly StreamRecord<IN>[];
}

type AsyncWaitInputEvent<IN> =
	| {
			readonly kind: "input";
			readonly result: IteratorResult<StreamElement<IN>>;
	  }
	| { readonly kind: "input-error"; readonly error: unknown };

type AsyncWaitEvent<IN, OUT> = AsyncWaitInputEvent<IN> | AsyncRequestEvent<OUT>;

class AsyncWaitEventQueue<T> {
	private readonly events: T[] = [];
	private nextEventIndex = 0;
	private waiter: ((event: T) => void) | undefined;

	push(event: T): void {
		const waiter = this.waiter;
		if (waiter) {
			this.waiter = undefined;
			waiter(event);
			return;
		}
		this.events.push(event);
	}

	take(signal: AbortSignal): Promise<T> {
		signal.throwIfAborted();
		if (this.nextEventIndex < this.events.length) {
			const event = this.events[this.nextEventIndex++]!;
			if (this.nextEventIndex === this.events.length) {
				this.events.length = 0;
				this.nextEventIndex = 0;
			}
			return Promise.resolve(event);
		}

		return new Promise<T>((resolve, reject) => {
			const cleanup = () => signal.removeEventListener("abort", onAbort);
			const deliver = (event: T) => {
				cleanup();
				resolve(event);
			};
			const onAbort = () => {
				if (this.waiter === deliver) this.waiter = undefined;
				cleanup();
				reject(signal.reason ?? new Error("Stream execution aborted"));
			};
			this.waiter = deliver;
			signal.addEventListener("abort", onAbort, { once: true });
		});
	}
}

const MAX_TIMER_DELAY_MS = 2_147_483_647;

export async function rescaleAsyncWaitState<IN>(
	createFunction: () => RichFunction,
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
	context: SourceContext,
	partitionRecord?: (
		record: StreamRecord<IN>,
		newParallelism: number,
		newMaxParallelism: number,
		newKeyGroupHashAlgorithm: KeyGroupHashAlgorithm,
	) => MaybePromise<number>,
	newMaxParallelism = newParallelism,
	newKeyGroupHashAlgorithm: KeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
): Promise<ReadonlyMap<number | undefined, unknown>> {
	validateParallelismValue(oldParallelism);
	validateParallelismValue(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error("Async wait rescaling requires state from every subtask");
	}

	const restoredStates = new Array<AsyncWaitRestoredState<IN> | undefined>(
		oldParallelism,
	);
	for (const [savedIndex, value] of states) {
		const subtaskIndex =
			oldParallelism === 1 && savedIndex === undefined ? 0 : savedIndex;
		if (
			subtaskIndex === undefined ||
			!Number.isSafeInteger(subtaskIndex) ||
			subtaskIndex < 0 ||
			subtaskIndex >= oldParallelism ||
			restoredStates[subtaskIndex] !== undefined
		) {
			throw new Error("Async wait state has an invalid saved subtask index");
		}
		restoredStates[subtaskIndex] = readAsyncWaitOperatorState<IN>(value);
	}
	const hasFunctionState = restoredStates.some(
		(state) => state!.functionState !== undefined,
	);
	let rescaledFunctionStates: ReadonlyMap<number | undefined, unknown>;
	if (hasFunctionState) {
		const functionStates = new Map<number | undefined, unknown>();
		const emptyFunctionState = new OperatorStateBackend().snapshot();
		for (let index = 0; index < oldParallelism; index += 1) {
			functionStates.set(
				oldParallelism === 1 ? undefined : index,
				restoredStates[index]!.functionState ?? emptyFunctionState,
			);
		}
		rescaledFunctionStates = await rescaleRichOperatorState(
			createFunction,
			functionStates,
			oldParallelism,
			newParallelism,
			context,
		);
		if (rescaledFunctionStates.size !== newParallelism) {
			throw new Error("Async function state rescaler omitted a subtask");
		}
		for (let index = 0; index < newParallelism; index += 1) {
			if (
				!rescaledFunctionStates.has(newParallelism === 1 ? undefined : index)
			) {
				throw new Error("Async function state rescaler omitted a subtask");
			}
		}
	} else {
		rescaledFunctionStates = new Map(
			Array.from({ length: newParallelism }, (_, index) => [
				newParallelism === 1 ? undefined : index,
				undefined,
			]),
		);
	}

	const pendingRecordsBySubtask = Array.from(
		{ length: newParallelism },
		() => [] as StreamRecord<IN>[],
	);
	let roundRobinIndex = 0;
	for (const state of restoredStates) {
		for (const record of state!.pendingRecords) {
			const targetSubtask = partitionRecord
				? await partitionRecord(
						record,
						newParallelism,
						newMaxParallelism,
						newKeyGroupHashAlgorithm,
					)
				: roundRobinIndex % newParallelism;
			if (
				!Number.isSafeInteger(targetSubtask) ||
				targetSubtask < 0 ||
				targetSubtask >= newParallelism
			) {
				throw new RangeError(
					"Async wait state rescaler returned an invalid subtask",
				);
			}
			pendingRecordsBySubtask[targetSubtask]!.push(record);
			roundRobinIndex += 1;
		}
	}

	const result = new Map<number | undefined, unknown>();
	for (let index = 0; index < newParallelism; index += 1) {
		const subtaskIndex = newParallelism === 1 ? undefined : index;
		result.set(subtaskIndex, {
			kind: "async-wait",
			version: 1,
			functionState: rescaledFunctionStates.get(subtaskIndex),
			pendingRecords: pendingRecordsBySubtask[index]!,
		} satisfies AsyncWaitOperatorSnapshot<IN>);
	}
	return result;
}

/**
 * The state rescaler of an async wait node, as
 * {@link rescaleAsyncWaitState} rescales it. `partitionRecord` places the
 * records in flight, as for a keyed stream; without it they go round-robin.
 */
export function asyncWaitStateRescaler<IN>(
	createFunction: () => RichFunction,
	partitionRecord?: (
		record: StreamRecord<IN>,
		newParallelism: number,
		newMaxParallelism: number,
		newKeyGroupHashAlgorithm: KeyGroupHashAlgorithm,
	) => MaybePromise<number>,
): StateRescaler {
	return ({
		states,
		oldParallelism,
		newParallelism,
		context,
		newMaxParallelism,
		newKeyGroupHashAlgorithm,
	}) =>
		rescaleAsyncWaitState<IN>(
			createFunction,
			states,
			oldParallelism,
			newParallelism,
			context,
			partitionRecord,
			newMaxParallelism ?? newParallelism,
			newKeyGroupHashAlgorithm ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
		);
}

export function validateAsyncWaitOptions<OUT>(
	options: AsyncWaitOptions<OUT>,
): void {
	if (!options || typeof options !== "object") {
		throw new TypeError("Async wait options must be an object");
	}
	if (!Number.isSafeInteger(options.capacity) || options.capacity < 1) {
		throw new RangeError("Async wait capacity must be a positive safe integer");
	}
	if (
		!Number.isSafeInteger(options.timeoutMs) ||
		options.timeoutMs < 1 ||
		options.timeoutMs > MAX_TIMER_DELAY_MS
	) {
		throw new RangeError(
			"Async wait timeoutMs must be an integer from 1 to 2147483647",
		);
	}
	if (
		options.outputMode !== undefined &&
		options.outputMode !== "ordered" &&
		options.outputMode !== "unordered"
	) {
		throw new TypeError("Async wait outputMode must be ordered or unordered");
	}
	const retryStrategy = options.retryStrategy;
	if (
		retryStrategy !== undefined &&
		(!retryStrategy ||
			typeof retryStrategy !== "object" ||
			typeof retryStrategy.canRetry !== "function" ||
			typeof retryStrategy.getBackoffTimeMillis !== "function" ||
			typeof retryStrategy.getRetryPredicate !== "function")
	) {
		throw new TypeError(
			"Async retry strategy must provide its Flink strategy methods",
		);
	}
}

/**
 * Returns a strategy that retries a request up to `maxAttempts` times,
 * waiting `backoffTimeMs` before each retry.
 *
 * @throws TypeError if `options` is not an object.
 * @throws RangeError if `maxAttempts` or `backoffTimeMs` is out of range.
 */
export function fixedDelayAsyncRetryStrategy<OUT>(
	options: FixedDelayAsyncRetryOptions<OUT>,
): AsyncRetryStrategy<OUT> {
	if (!options || typeof options !== "object") {
		throw new TypeError("Fixed-delay retry options must be an object");
	}
	validateRetryStrategyOptions(options.maxAttempts, options.backoffTimeMs);
	const predicate: AsyncRetryPredicate<OUT> = {
		...(options.resultPredicate && {
			resultPredicate: options.resultPredicate,
		}),
		...(options.exceptionPredicate && {
			exceptionPredicate: options.exceptionPredicate,
		}),
	};
	return {
		canRetry: (currentAttempts) => currentAttempts <= options.maxAttempts,
		getBackoffTimeMillis: () => options.backoffTimeMs,
		getRetryPredicate: () => predicate,
	};
}

/**
 * Returns a strategy that retries a request up to `maxAttempts` times,
 * waiting `initialDelayMs` before the first retry and `multiplier` times
 * longer before each next one, up to `maxDelayMs`. Delays are rounded down
 * to whole milliseconds.
 *
 * @throws TypeError if `options` is not an object.
 * @throws RangeError if `maxAttempts`, a delay, or `multiplier` is out of
 * range.
 */
export function exponentialBackoffAsyncRetryStrategy<OUT>(
	options: ExponentialBackoffAsyncRetryOptions<OUT>,
): AsyncRetryStrategy<OUT> {
	if (!options || typeof options !== "object") {
		throw new TypeError("Exponential retry options must be an object");
	}
	validateRetryStrategyOptions(options.maxAttempts, options.initialDelayMs);
	if (
		!Number.isSafeInteger(options.maxDelayMs) ||
		options.maxDelayMs < options.initialDelayMs ||
		options.maxDelayMs > MAX_TIMER_DELAY_MS
	) {
		throw new RangeError(
			"Async retry maxDelayMs must be an integer from initialDelayMs to 2147483647",
		);
	}
	if (!Number.isFinite(options.multiplier) || options.multiplier < 1) {
		throw new RangeError(
			"Async retry multiplier must be a finite number at least 1",
		);
	}
	const predicate: AsyncRetryPredicate<OUT> = {
		...(options.resultPredicate && {
			resultPredicate: options.resultPredicate,
		}),
		...(options.exceptionPredicate && {
			exceptionPredicate: options.exceptionPredicate,
		}),
	};
	return {
		canRetry: (currentAttempts) => currentAttempts <= options.maxAttempts,
		getBackoffTimeMillis(currentAttempts) {
			const delay =
				options.initialDelayMs *
				options.multiplier ** Math.max(0, currentAttempts - 1);
			return Math.min(options.maxDelayMs, Math.floor(delay));
		},
		getRetryPredicate: () => predicate,
	};
}

function validateRetryStrategyOptions(
	maxAttempts: number,
	delayMs: number,
): void {
	if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1) {
		throw new RangeError(
			"Async retry maxAttempts must be a positive safe integer",
		);
	}
	if (
		!Number.isSafeInteger(delayMs) ||
		delayMs < 1 ||
		delayMs > MAX_TIMER_DELAY_MS
	) {
		throw new RangeError(
			"Async retry delay must be an integer from 1 to 2147483647",
		);
	}
}

function validateAsyncRetryPredicate<OUT>(
	predicate: AsyncRetryPredicate<OUT>,
): void {
	if (!predicate || typeof predicate !== "object") {
		throw new TypeError("Async retry strategy must provide a retry predicate");
	}
	if (
		predicate.resultPredicate !== undefined &&
		typeof predicate.resultPredicate !== "function"
	) {
		throw new TypeError("Async retry resultPredicate must be a function");
	}
	if (
		predicate.exceptionPredicate !== undefined &&
		typeof predicate.exceptionPredicate !== "function"
	) {
		throw new TypeError("Async retry exceptionPredicate must be a function");
	}
}

export function asyncWaitTransform<IN, OUT>(
	createFunction: () => AsyncFunction<IN, OUT>,
	getOperatorId: () => number,
	operatorName: string,
	options: AsyncWaitOptions<OUT>,
	usesSharedInstance = false,
): (
	input: AsyncIterable<StreamElement<IN>>,
	context: SourceContext,
) => AsyncIterable<StreamElement<OUT>> {
	const outputMode = options.outputMode ?? "ordered";

	return async function* (input, context) {
		context.signal.throwIfAborted();
		if (
			usesSharedInstance &&
			context.subtaskIndex !== undefined &&
			context.operatorParallelism !== 1
		) {
			throw new Error("Parallel async functions must be created by a factory");
		}
		const run = createAsyncWaitRun(
			createFunction,
			getOperatorId(),
			operatorName,
			options,
			input,
			context,
		);
		let failing = false;
		try {
			await run.asyncFunction.open?.(run.runtimeContext);

			while (true) {
				context.signal.throwIfAborted();
				yield* drainAsyncWait(run, outputMode);
				if (run.fence !== undefined && run.slots.size === 0) {
					yield releaseAsyncWaitFence(run);
					continue;
				}
				startWaitingAsyncRequests(run);
				// Read one record past capacity and hold it, so the end of the
				// input is seen, and retries cut short, even with every slot busy.
				if (
					run.fence === undefined &&
					run.controls.length < options.capacity &&
					!run.inputEnded &&
					run.nextInput === undefined &&
					run.heldRecord === undefined &&
					run.restoredIndex === run.restoredRecords.length
				) {
					const nextInput = readNext(run.iterator);
					run.nextInput = nextInput;
					void nextInput.then((event) => run.events.push(event));
				}
				if (run.inputEnded && run.slots.size === 0) {
					return;
				}

				const event = await run.events.take(context.signal);
				if (event.kind === "input-error") {
					throw event.error;
				}
				if (event.kind === "input") {
					const output = acceptAsyncWaitInput(run, event.result);
					if (output) yield output;
					continue;
				}
				completeAsyncRequest(run, event);
			}
		} catch (error) {
			failing = true;
			throw error;
		} finally {
			await closeAsyncWaitRun(run, context.signal, failing);
		}
	};
}

/** State of one async wait operator run, from open to close. */
interface AsyncWaitRun<IN, OUT> {
	readonly options: AsyncWaitOptions<OUT>;
	readonly stateKey: string;
	readonly stateBackend: OperatorStateBackend;
	readonly asyncFunction: AsyncFunction<IN, OUT>;
	readonly runtimeContext: ReturnType<typeof createOperatorRuntimeContext>;
	readonly retryStrategy: AsyncRetryStrategy<OUT> | undefined;
	readonly retryPredicate: AsyncRetryPredicate<OUT> | undefined;
	/**
	 * Requests still in flight at the restored checkpoint. They start, in
	 * order and within capacity, before any new input is read.
	 */
	readonly restoredRecords: readonly StreamRecord<IN>[];
	/** How many restored records have started. */
	restoredIndex: number;
	/** A record read while every slot was busy, waiting for a free one. */
	heldRecord: StreamRecord<IN> | undefined;
	readonly iterator: AsyncIterator<StreamElement<IN>>;
	readonly requests: Map<number, AsyncRequestHandle<OUT>>;
	/** Requests by sequence number, in arrival order. */
	readonly slots: Map<number, AsyncRequestSlot<IN, OUT>>;
	readonly events: AsyncWaitEventQueue<AsyncWaitEvent<IN, OUT>>;
	nextInput: Promise<AsyncWaitInputEvent<IN>> | undefined;
	inputEnded: boolean;
	iteratorEnded: boolean;
	/** A control element waiting for every earlier request to finish. */
	fence: StreamElement<IN> | undefined;
	/** Controls waiting for the requests that preceded them. */
	readonly controls: { element: StreamElement<IN>; before: number }[];
	/** Completed unordered requests, grouped by the controls that precede them. */
	readonly ready: Map<number, AsyncRequestSlot<IN, OUT>[]>;
	inputSegment: number;
	outputSegment: number;
	nextSequence: number;
}

function createAsyncWaitRun<IN, OUT>(
	createFunction: () => AsyncFunction<IN, OUT>,
	operatorId: number,
	operatorName: string,
	options: AsyncWaitOptions<OUT>,
	input: AsyncIterable<StreamElement<IN>>,
	context: SourceContext,
): AsyncWaitRun<IN, OUT> {
	const stateKey = checkpointStateKey(
		"operator",
		operatorId,
		context.subtaskIndex,
	);
	const restoredAsyncState = readAsyncWaitOperatorState<IN>(
		context.restoredState.get(stateKey),
	);
	const stateBackend = new OperatorStateBackend(
		restoredAsyncState.functionState,
		context.createStateValueStorage?.(
			operatorId,
			context.subtaskIndex,
			"operator-state",
		),
	);
	const asyncFunction = createFunction();
	const retryStrategy = options.retryStrategy;
	const retryPredicate = retryStrategy?.getRetryPredicate();
	if (retryStrategy && !retryPredicate) {
		throw new TypeError("Async retry strategy must provide a retry predicate");
	}
	if (retryPredicate) validateAsyncRetryPredicate(retryPredicate);
	const runtimeContext = createOperatorRuntimeContext(
		context,
		operatorId,
		operatorName,
		stateBackend,
	);
	return {
		options,
		stateKey,
		stateBackend,
		asyncFunction,
		runtimeContext,
		retryStrategy,
		retryPredicate,
		restoredRecords: restoredAsyncState.pendingRecords,
		restoredIndex: 0,
		heldRecord: undefined,
		iterator: input[Symbol.asyncIterator](),
		requests: new Map(),
		slots: new Map(),
		events: new AsyncWaitEventQueue(),
		nextInput: undefined,
		inputEnded: false,
		iteratorEnded: false,
		fence: undefined,
		controls: [],
		ready: new Map(),
		inputSegment: 0,
		outputSegment: 0,
		nextSequence: 0,
	};
}

/** Starts restored and held records while slots are free. */
function startWaitingAsyncRequests<IN, OUT>(run: AsyncWaitRun<IN, OUT>): void {
	const { capacity } = run.options;
	while (
		run.restoredIndex < run.restoredRecords.length &&
		run.slots.size < capacity
	) {
		enqueueAsyncRequest(run, run.restoredRecords[run.restoredIndex++]!);
	}
	if (run.heldRecord !== undefined && run.slots.size < capacity) {
		const record = run.heldRecord;
		run.heldRecord = undefined;
		enqueueAsyncRequest(run, record);
	}
}

function enqueueAsyncRequest<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
	record: StreamRecord<IN>,
): void {
	const sequence = run.nextSequence++;
	run.slots.set(sequence, {
		sequence,
		segment: run.inputSegment,
		record,
		outcome: undefined,
	});
	const request = startRequest(
		run.asyncFunction,
		record.value,
		sequence,
		run.options.timeoutMs,
		run.retryStrategy,
		run.retryPredicate,
	);
	run.requests.set(sequence, request);
	void request.promise.then((event) => run.events.push(event));
}

function asyncWaitSnapshot<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
	pendingRecords: readonly StreamRecord<IN>[],
): AsyncWaitOperatorSnapshot<IN> {
	return {
		kind: "async-wait",
		version: 1,
		functionState: run.stateBackend.snapshot(),
		pendingRecords: cloneCheckpointState(pendingRecords),
	};
}

/** Emit the fenced control element once every earlier request finished. */
function releaseAsyncWaitFence<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
): StreamElement<OUT> {
	const control = run.fence!;
	run.fence = undefined;
	return isStreamCheckpointBarrier(control)
		? withIsolatedCheckpointState(
				control,
				run.stateKey,
				asyncWaitSnapshot(run, []),
			)
		: (control as StreamElement<OUT>);
}

/**
 * Handle one element read from the input. Returns an element to emit
 * immediately, which only happens for a non-terminal checkpoint barrier.
 */
function acceptAsyncWaitInput<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
	result: IteratorResult<StreamElement<IN>>,
): StreamElement<OUT> | undefined {
	run.nextInput = undefined;
	if (result.done) {
		run.inputEnded = true;
		run.iteratorEnded = true;
		finishAsyncRetries(run);
		return undefined;
	}
	const element = result.value;
	if (isStreamCheckpointBarrier(element)) {
		// No record follows a terminal barrier, so retries stop waiting here too.
		if (element.isTerminal) finishAsyncRetries(run);
		if (element.isTerminal || run.controls.length > 0) {
			run.fence = element;
			return undefined;
		}
		return withIsolatedCheckpointState(
			element,
			run.stateKey,
			asyncWaitSnapshot(
				run,
				[...run.slots.values()].map(({ record }) => record),
			),
		);
	}
	if (isStreamControlElement(element)) {
		run.controls.push({ element, before: run.nextSequence });
		run.inputSegment += 1;
		return undefined;
	}
	if (run.slots.size < run.options.capacity) {
		enqueueAsyncRequest(run, element as StreamRecord<IN>);
	} else {
		run.heldRecord = element as StreamRecord<IN>;
	}
	return undefined;
}

/** Runs each waiting retry now and stops further ones. */
function finishAsyncRetries<IN, OUT>(run: AsyncWaitRun<IN, OUT>): void {
	for (const request of run.requests.values()) request.finishRetries();
}

/** Record a finished request and emit every result that may now be output. */
function completeAsyncRequest<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
	event: AsyncRequestEvent<OUT>,
): void {
	run.requests.delete(event.sequence);
	const slot = run.slots.get(event.sequence);
	if (!slot) throw new Error("Async wait completed an unknown request");
	slot.outcome = event.outcome;
	if (run.options.outputMode === "unordered") {
		let ready = run.ready.get(slot.segment);
		if (!ready) {
			ready = [];
			run.ready.set(slot.segment, ready);
		}
		ready.push(slot);
	}
}

/** Emit results up to each control boundary while later requests may run. */
function* drainAsyncWait<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
	outputMode: "ordered" | "unordered",
): Generator<StreamElement<OUT>, void, unknown> {
	while (true) {
		const control = run.controls[0];
		if (outputMode === "unordered") {
			const ready = run.ready.get(run.outputSegment);
			if (ready) {
				run.ready.delete(run.outputSegment);
				for (const slot of ready) {
					run.slots.delete(slot.sequence);
					yield* emitOutcome(slot);
				}
			}
		} else {
			for (const slot of run.slots.values()) {
				if (control && slot.sequence >= control.before) break;
				if (slot.outcome === undefined) break;
				run.slots.delete(slot.sequence);
				yield* emitOutcome(slot);
			}
		}
		const first = run.slots.values().next().value as
			| AsyncRequestSlot<IN, OUT>
			| undefined;
		if (!control || (first && first.sequence < control.before)) return;
		run.controls.shift();
		run.outputSegment += 1;
		yield control.element as StreamElement<OUT>;
	}
}

function* emitOutcome<IN, OUT>(
	slot: AsyncRequestSlot<IN, OUT>,
): Generator<StreamElement<OUT>, void, unknown> {
	const outcome = slot.outcome!;
	if (outcome.status === "failed") {
		throw outcome.error;
	}
	for (const value of outcome.values) {
		yield { value, timestamp: slot.record.timestamp };
	}
}

async function closeAsyncWaitRun<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
	signal: AbortSignal,
	failing: boolean,
): Promise<void> {
	const closeReason = signal.aborted
		? (signal.reason ?? new Error("Stream execution aborted"))
		: new Error("Async wait operator closed");
	for (const request of run.requests.values()) {
		request.cancel(closeReason);
	}
	if (!run.iteratorEnded) closeAsyncIteratorWithoutWaiting(run.iterator);
	await closeUserFunction(() => run.asyncFunction.close?.(), failing);
}

function readAsyncWaitOperatorState<IN>(
	value: unknown,
): AsyncWaitRestoredState<IN> {
	if (
		!value ||
		typeof value !== "object" ||
		!("kind" in value) ||
		value.kind !== "async-wait"
	) {
		return { functionState: value, pendingRecords: [] };
	}
	const snapshot = value as Partial<AsyncWaitOperatorSnapshot<IN>>;
	if (
		snapshot.version !== 1 ||
		!("functionState" in snapshot) ||
		!Array.isArray(snapshot.pendingRecords)
	) {
		throw new Error("Invalid async wait operator checkpoint state");
	}
	const pendingRecords: StreamRecord<IN>[] = [];
	for (const record of snapshot.pendingRecords) {
		if (!isAsyncWaitRecord<IN>(record)) {
			throw new Error("Invalid async wait pending record checkpoint state");
		}
		pendingRecords.push(record);
	}
	return { functionState: snapshot.functionState, pendingRecords };
}

function isAsyncWaitRecord<IN>(value: unknown): value is StreamRecord<IN> {
	if (
		!value ||
		typeof value !== "object" ||
		!("value" in value) ||
		!("timestamp" in value)
	)
		return false;
	const record = value as Partial<StreamRecord<IN>>;
	if (record.timestamp !== undefined && typeof record.timestamp !== "number")
		return false;
	if (
		record.sourceSplitId !== undefined &&
		(typeof record.sourceSplitId !== "string" ||
			record.sourceSplitId.length === 0)
	)
		return false;
	if (
		(record.sourceOperatorId === undefined) !==
			(record.sourceSubtaskIndex === undefined) ||
		(record.sourceOperatorId !== undefined &&
			(!Number.isSafeInteger(record.sourceOperatorId) ||
				record.sourceOperatorId < 1)) ||
		(record.sourceSubtaskIndex !== undefined &&
			(!Number.isSafeInteger(record.sourceSubtaskIndex) ||
				record.sourceSubtaskIndex < 0))
	)
		return false;
	return true;
}

function validateParallelismValue(parallelism: number): void {
	if (!Number.isSafeInteger(parallelism) || parallelism < 1) {
		throw new RangeError(
			"Async wait parallelism must be a positive safe integer",
		);
	}
}

function readNext<IN>(
	iterator: AsyncIterator<StreamElement<IN>>,
): Promise<AsyncWaitInputEvent<IN>> {
	return Promise.resolve(iterator.next()).then(
		(result) => ({ kind: "input", result }),
		(error: unknown) => ({ kind: "input-error", error }),
	);
}

function startRequest<IN, OUT>(
	asyncFunction: AsyncFunction<IN, OUT>,
	input: IN,
	sequence: number,
	timeoutMs: number,
	retryStrategy: AsyncRetryStrategy<OUT> | undefined,
	retryPredicate: AsyncRetryPredicate<OUT> | undefined,
): AsyncRequestHandle<OUT> {
	let resolveRequest!: (event: AsyncRequestEvent<OUT>) => void;
	const promise = new Promise<AsyncRequestEvent<OUT>>((resolve) => {
		resolveRequest = resolve;
	});
	let completed = false;
	let timedOut = false;
	let retriesDisabled = false;
	let currentAttempts = 1;
	let timeoutTimer: ReturnType<typeof setTimeout> | undefined;
	let retryTimer: ReturnType<typeof setTimeout> | undefined;

	const finish = (outcome: AsyncRequestOutcome<OUT>): void => {
		if (completed) return;
		completed = true;
		if (timeoutTimer !== undefined) clearTimeout(timeoutTimer);
		if (retryTimer !== undefined) clearTimeout(retryTimer);
		resolveRequest({ kind: "request", sequence, outcome });
	};

	const completeAttempt = (
		outcome: AsyncRequestOutcome<OUT>,
		mayRetry: boolean,
	): void => {
		if (completed) return;
		try {
			const shouldRetry =
				mayRetry &&
				!timedOut &&
				!retriesDisabled &&
				shouldRetryOutcome(outcome);
			const strategy = retryStrategy;
			const canRetry = shouldRetry
				? (strategy?.canRetry(currentAttempts) ?? false)
				: false;
			if (shouldRetry && typeof canRetry !== "boolean") {
				throw new TypeError("Async retry canRetry() must return a boolean");
			}
			if (shouldRetry && canRetry && strategy) {
				const delay = asyncRetryBackoff(strategy, currentAttempts);
				retryTimer = setTimeout(() => {
					retryTimer = undefined;
					currentAttempts += 1;
					invokeAttempt();
				}, delay);
				return;
			}
			finish(outcome);
		} catch (error) {
			finish({ status: "failed", error });
		}
	};

	const createResultFuture = (mayRetry: boolean): ResultFuture<OUT> => {
		let attemptCompleted = false;
		const complete = (outcome: AsyncRequestOutcome<OUT>): void => {
			if (attemptCompleted) return;
			attemptCompleted = true;
			completeAttempt(outcome, mayRetry);
		};
		return {
			complete(results) {
				try {
					complete({ status: "completed", values: Array.from(results) });
				} catch (error) {
					complete({ status: "failed", error });
				}
			},
			completeExceptionally(error) {
				complete({ status: "failed", error });
			},
		};
	};

	const shouldRetryOutcome = (outcome: AsyncRequestOutcome<OUT>): boolean => {
		if (!retryStrategy || !retryPredicate) return false;
		if (outcome.status === "completed") {
			return retryPredicate.resultPredicate?.(outcome.values) === true;
		}
		return retryPredicate.exceptionPredicate?.(outcome.error) === true;
	};

	const invokeAttempt = (): void => {
		const resultFuture = createResultFuture(true);
		invokeWithResultFuture(
			() => asyncFunction.asyncInvoke(input, resultFuture),
			resultFuture,
		);
	};

	const handleTimeout = (): void => {
		timedOut = true;
		retriesDisabled = true;
		if (retryTimer !== undefined) {
			clearTimeout(retryTimer);
			retryTimer = undefined;
		}
		if (!asyncFunction.timeout) {
			finish({
				status: "failed",
				error: new Error(`Async request timed out after ${timeoutMs} ms`),
			});
			return;
		}
		const resultFuture = createResultFuture(false);
		invokeWithResultFuture(
			() => asyncFunction.timeout!(input, resultFuture),
			resultFuture,
		);
	};

	timeoutTimer = setTimeout(handleTimeout, timeoutMs);
	invokeAttempt();

	return {
		promise,
		cancel(reason) {
			finish({ status: "failed", error: reason });
		},
		finishRetries() {
			retriesDisabled = true;
			if (retryTimer === undefined) return;
			clearTimeout(retryTimer);
			retryTimer = undefined;
			currentAttempts += 1;
			invokeAttempt();
		},
	};
}

/** Run a user callback, routing a thrown or rejected failure to its future. */
function invokeWithResultFuture<OUT>(
	call: () => unknown,
	resultFuture: ResultFuture<OUT>,
): void {
	try {
		Promise.resolve(call()).catch(resultFuture.completeExceptionally);
	} catch (error) {
		resultFuture.completeExceptionally(error);
	}
}

function asyncRetryBackoff<OUT>(
	strategy: AsyncRetryStrategy<OUT>,
	attempts: number,
): number {
	const delay = strategy.getBackoffTimeMillis(attempts);
	if (!Number.isSafeInteger(delay) || delay < 0 || delay > MAX_TIMER_DELAY_MS) {
		throw new RangeError(
			"Async retry backoff must be an integer from 0 to 2147483647",
		);
	}
	return delay;
}
