import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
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
import type {
	MaybePromise,
	SourceContext,
	StreamElement,
	StreamRecord,
} from "./types.js";
import { isStreamCheckpointBarrier, isStreamControlElement } from "./types.js";

export interface ResultFuture<T> {
	complete(results: Iterable<T>): void;
	completeExceptionally(error: unknown): void;
}

export interface AsyncFunction<IN, OUT> extends RichFunction {
	asyncInvoke(input: IN, resultFuture: ResultFuture<OUT>): MaybePromise<void>;
	timeout?(input: IN, resultFuture: ResultFuture<OUT>): MaybePromise<void>;
}

export interface AsyncRetryPredicate<OUT> {
	resultPredicate?: (results: readonly OUT[]) => boolean;
	exceptionPredicate?: (error: unknown) => boolean;
}

export interface AsyncRetryStrategy<OUT> {
	canRetry(currentAttempts: number): boolean;
	getBackoffTimeMillis(currentAttempts: number): number;
	getRetryPredicate(): AsyncRetryPredicate<OUT>;
}

export interface AsyncRetryStrategyOptions<OUT> {
	readonly maxAttempts: number;
	readonly resultPredicate?: (results: readonly OUT[]) => boolean;
	readonly exceptionPredicate?: (error: unknown) => boolean;
}

export interface FixedDelayAsyncRetryOptions<OUT>
	extends AsyncRetryStrategyOptions<OUT> {
	readonly backoffTimeMs: number;
}

export interface ExponentialBackoffAsyncRetryOptions<OUT>
	extends AsyncRetryStrategyOptions<OUT> {
	readonly initialDelayMs: number;
	readonly maxDelayMs: number;
	readonly multiplier: number;
}

export interface AsyncWaitOptions<OUT = unknown> {
	readonly capacity: number;
	readonly timeoutMs: number;
	readonly outputMode?: "ordered" | "unordered";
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
			for (const record of run.restoredRecords) {
				enqueueAsyncRequest(run, record);
			}

			while (true) {
				context.signal.throwIfAborted();
				if (run.fence !== undefined && run.slots.size === 0) {
					yield releaseAsyncWaitFence(run);
					continue;
				}
				if (
					run.fence === undefined &&
					!run.inputEnded &&
					run.nextInput === undefined &&
					run.slots.size < options.capacity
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
				yield* completeAsyncRequest(run, event, outputMode);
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
	/** Requests still in flight at the restored checkpoint. */
	readonly restoredRecords: readonly StreamRecord<IN>[];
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
		iterator: input[Symbol.asyncIterator](),
		requests: new Map(),
		slots: new Map(),
		events: new AsyncWaitEventQueue(),
		nextInput: undefined,
		inputEnded: false,
		iteratorEnded: false,
		fence: undefined,
		nextSequence: 0,
	};
}

function enqueueAsyncRequest<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
	record: StreamRecord<IN>,
): void {
	const sequence = run.nextSequence++;
	run.slots.set(sequence, { sequence, record, outcome: undefined });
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
		pendingRecords,
	};
}

/** Emit the fenced control element once every earlier request finished. */
function releaseAsyncWaitFence<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
): StreamElement<OUT> {
	const control = run.fence!;
	run.fence = undefined;
	return isStreamCheckpointBarrier(control)
		? withCheckpointState(control, run.stateKey, asyncWaitSnapshot(run, []))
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
		for (const request of run.requests.values()) {
			request.finishRetries();
		}
		return undefined;
	}
	const element = result.value;
	if (isStreamCheckpointBarrier(element)) {
		if (element.isTerminal) {
			run.fence = element;
			return undefined;
		}
		return withCheckpointState(
			element,
			run.stateKey,
			asyncWaitSnapshot(
				run,
				[...run.slots.values()].map(({ record }) => record),
			),
		);
	}
	if (isStreamControlElement(element)) {
		run.fence = element;
		return undefined;
	}
	enqueueAsyncRequest(run, element as StreamRecord<IN>);
	return undefined;
}

/** Record a finished request and emit every result that may now be output. */
function* completeAsyncRequest<IN, OUT>(
	run: AsyncWaitRun<IN, OUT>,
	event: AsyncRequestEvent<OUT>,
	outputMode: "ordered" | "unordered",
): Generator<StreamElement<OUT>, void, unknown> {
	run.requests.delete(event.sequence);
	const slot = run.slots.get(event.sequence);
	if (!slot) throw new Error("Async wait completed an unknown request");
	slot.outcome = event.outcome;

	if (outputMode !== "ordered") {
		run.slots.delete(event.sequence);
		yield* emitOutcome(slot);
		return;
	}
	while (true) {
		const ready = run.slots.values().next().value as
			| AsyncRequestSlot<IN, OUT>
			| undefined;
		if (ready?.outcome === undefined) break;
		run.slots.delete(ready.sequence);
		yield* emitOutcome(ready);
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
