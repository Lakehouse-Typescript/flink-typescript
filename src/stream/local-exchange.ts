import {
	asMaybeAsyncIterable,
	asMaybeAsyncIterator,
	awaitWithAbort,
	closeAsyncIteratorWithoutWaiting,
	trackDetachedCleanup,
	isAbortSafeForRead,
	markAbortSafe,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_CHECKS_ABORT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_NO_FALLBACK,
	STREAM_FAST_NEXT_READERS,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	transformAsyncIterable,
	readStreamIteratorNext,
} from "./async-iterable.js";
import type {
	StreamFastNextIterator,
	StreamFastNextReaderSet,
} from "./async-iterable.js";
import { AsyncBroadcast, readWithAbort } from "./async-broadcast.js";
import { materializeCheckpointBarrier } from "./checkpoint-pending.js";
import { keyedValueToken } from "./managed-state.js";
import { producerSubtaskOf, setProducerSubtask } from "./producer-subtask.js";
import { hasRoutedKey, routedKeyOf, withRoutedKey } from "./routed-key.js";
import { MAX_WORKER_EXCHANGE_BATCH_SIZE } from "./worker-exchange.js";
import type { MaybePromise, StreamElement, StreamRecord } from "./types.js";
import type { WorkerRuntimeContext } from "./worker-exchange.js";
import {
	isStreamCheckpointBarrier,
	isStreamControlElement,
	isPromiseLike,
} from "./types.js";

const maxExchangeQueueCapacity = 1_024;
const minExchangeQueueCapacity = 256;
const exchangeQueueSlotBudget = 8_192;
const workerExchangeBatchFlushIntervalMs = 10;
const missingRoutedKey = { found: false, key: undefined } as const;
export const MAX_PARALLELISM = 32_768;
const DEFAULT_MAX_PARALLELISM_LOWER_BOUND = 128;
export const FLINK_KEY_GROUP_HASH_ALGORITHM = "flink-murmur-v1" as const;
export type KeyGroupHashAlgorithm =
	| typeof FLINK_KEY_GROUP_HASH_ALGORITHM
	| "token-fnv-v1";

function exchangeQueueCapacityForParallelism(parallelism: number): number {
	let capacity = minExchangeQueueCapacity;
	while (
		capacity < maxExchangeQueueCapacity &&
		capacity * 2 * parallelism <= exchangeQueueSlotBudget
	) {
		capacity *= 2;
	}
	return capacity;
}

type KeyPartitioner = ((key: unknown) => number) & {
	readonly smallIntegerPartitions: Int32Array;
};

export type StreamEdgePartitioner =
	| { readonly kind: "broadcast" }
	| { readonly kind: "rebalance" }
	| { readonly kind: "shuffle" }
	| { readonly kind: "rescale" }
	| { readonly kind: "forward" }
	| { readonly kind: "global" }
	| {
			readonly kind: "keyed";
			readonly selectKey: (value: unknown) => MaybePromise<unknown>;
			readonly selectKeySync?: boolean;
			readonly tagKeyInPlace?: boolean;
			readonly maxParallelism: number;
	  }
	| {
			readonly kind: "custom";
			readonly selectKey: (value: unknown) => MaybePromise<unknown>;
			readonly partition: (
				key: unknown,
				numberOfPartitions: number,
			) => MaybePromise<number>;
	  };

export function withProducerSubtask<T>(
	input: AsyncIterable<StreamElement<T>>,
	operatorId: number,
	parallelism: number,
	subtaskIndex: number,
): AsyncIterable<StreamElement<T>> {
	validateParallelism(parallelism);
	if (
		!Number.isSafeInteger(subtaskIndex) ||
		subtaskIndex < 0 ||
		subtaskIndex >= parallelism
	) {
		throw new RangeError("Producer subtask index is outside its parallelism");
	}
	if (parallelism === 1) return input;
	const producer = { operatorId, subtaskIndex, parallelism };
	return transformAsyncIterable(input, (element) => {
		if (isStreamRecord(element)) {
			const tagged =
				producerSubtaskOf(element) === undefined ? element : { ...element };
			setProducerSubtask(tagged, producer);
			return tagged;
		}
		return element;
	});
}

export function partitionStream<T>(
	input: AsyncIterable<StreamElement<T>>,
	partitioner: StreamEdgePartitioner,
	upstreamParallelism: number,
	downstreamParallelism: number,
	signal: AbortSignal,
): readonly AsyncIterable<StreamElement<T>>[] {
	validateParallelism(upstreamParallelism);
	validateParallelism(downstreamParallelism);
	if (partitioner.kind === "broadcast") {
		if (downstreamParallelism === 1) return [input];
		const broadcast = new AsyncBroadcast(input, downstreamParallelism, signal);
		return Array.from({ length: downstreamParallelism }, () =>
			broadcast.subscribe(),
		);
	}
	if (partitioner.kind === "keyed") {
		validateKeyGroupParallelism(
			downstreamParallelism,
			partitioner.maxParallelism,
		);
		if (downstreamParallelism === 1) return [input];
		return exchangeRecords(input, downstreamParallelism, signal, {
			keyed: {
				selectKey: partitioner.selectKey,
				selectKeySync: partitioner.selectKeySync ?? false,
				tagKeyInPlace: partitioner.tagKeyInPlace ?? false,
				partitionKey: createKeyPartitioner(
					downstreamParallelism,
					partitioner.maxParallelism,
				),
				tagKey: false,
			},
		});
	}
	if (
		downstreamParallelism === 1 &&
		(partitioner.kind === "rebalance" ||
			partitioner.kind === "shuffle" ||
			partitioner.kind === "global")
	) {
		return [input];
	}
	return exchangeRecords(input, downstreamParallelism, signal, {
		routeRecord: recordRouter(
			partitioner,
			upstreamParallelism,
			downstreamParallelism,
		),
	});
}

function recordRouter<T>(
	partitioner: Exclude<StreamEdgePartitioner, { kind: "broadcast" | "keyed" }>,
	upstreamParallelism: number,
	downstreamParallelism: number,
): RecordRouter<T> {
	switch (partitioner.kind) {
		case "rebalance":
			return rebalanceRouter(upstreamParallelism, downstreamParallelism);
		case "rescale":
			return rescaleRouter(upstreamParallelism, downstreamParallelism);
		case "forward":
			return (record) => {
				if (upstreamParallelism !== downstreamParallelism) {
					throw new Error(
						"Forward partitioning requires matching upstream and downstream parallelism",
					);
				}
				return producerSubtaskIndex(record, upstreamParallelism);
			};
		case "shuffle":
			return () => Math.floor(Math.random() * downstreamParallelism);
		case "global":
			return () => 0;
		case "custom":
			return customRouter(partitioner, downstreamParallelism);
	}
}

/** Sends the records of each producer subtask to the targets in turn. */
function rebalanceRouter<T>(
	upstreamParallelism: number,
	downstreamParallelism: number,
): RecordRouter<T> {
	const counters = new ProducerRecordCounters(upstreamParallelism);
	return (record) => {
		const producer = producerSubtaskOf(record);
		const tagged =
			producer !== undefined && producer.parallelism === upstreamParallelism;
		const subtaskIndex = tagged ? producer.subtaskIndex : 0;
		const next = counters.forOperator(tagged ? producer.operatorId : -1);
		const index = next[subtaskIndex]!;
		next[subtaskIndex] = index + 1 === downstreamParallelism ? 0 : index + 1;
		return index;
	};
}

/** Sends the records of each producer subtask to its own range of targets. */
function rescaleRouter<T>(
	upstreamParallelism: number,
	downstreamParallelism: number,
): RecordRouter<T> {
	const rangeStarts = new Int32Array(upstreamParallelism);
	const rangeSizes = new Int32Array(upstreamParallelism);
	for (let index = 0; index < upstreamParallelism; index += 1) {
		const range = rescaleTargetRange(
			index,
			upstreamParallelism,
			downstreamParallelism,
		);
		rangeStarts[index] = range.start;
		rangeSizes[index] = range.size;
	}
	const counters = new ProducerRecordCounters(upstreamParallelism);
	return (record) => {
		const producer = producerSubtaskOf(record);
		const tagged =
			producer !== undefined && producer.parallelism === upstreamParallelism;
		const subtaskIndex = tagged ? producer.subtaskIndex : 0;
		const next = counters.forOperator(tagged ? producer.operatorId : -1);
		const offset = next[subtaskIndex]!;
		next[subtaskIndex] =
			offset + 1 === rangeSizes[subtaskIndex] ? 0 : offset + 1;
		return rangeStarts[subtaskIndex]! + offset;
	};
}

function customRouter<T>(
	partitioner: Extract<StreamEdgePartitioner, { kind: "custom" }>,
	downstreamParallelism: number,
): RecordRouter<T> {
	return async (record) => {
		const key = await partitioner.selectKey(record.value);
		const index = await partitioner.partition(key, downstreamParallelism);
		if (
			!Number.isSafeInteger(index) ||
			index < 0 ||
			index >= downstreamParallelism
		) {
			throw new RangeError(
				`Custom partitioner returned ${index}; expected an index from 0 to ${downstreamParallelism - 1}`,
			);
		}
		return index;
	};
}

/**
 * Keeps the next target offset of each producer subtask, grouped by producer
 * operator. Records without a producer tag count as subtask 0 of operator -1.
 */
class ProducerRecordCounters {
	private readonly byOperator = new Map<number, Int32Array>();
	private lastOperatorId = 0;
	private lastCounters: Int32Array | undefined;

	constructor(private readonly upstreamParallelism: number) {}

	forOperator(operatorId: number): Int32Array {
		if (this.lastCounters !== undefined && operatorId === this.lastOperatorId) {
			return this.lastCounters;
		}
		let counters = this.byOperator.get(operatorId);
		if (counters === undefined) {
			counters = new Int32Array(this.upstreamParallelism);
			this.byOperator.set(operatorId, counters);
		}
		this.lastOperatorId = operatorId;
		this.lastCounters = counters;
		return counters;
	}
}

function isStreamRecord<T>(
	element: StreamElement<T>,
): element is StreamRecord<T> {
	return !isStreamControlElement(element);
}

/** The producer subtask of a record, or 0 if no tag matches the upstream. */
function producerSubtaskIndex<T>(
	element: StreamRecord<T>,
	upstreamParallelism: number,
): number {
	const producer = producerSubtaskOf(element);
	return producer !== undefined && producer.parallelism === upstreamParallelism
		? producer.subtaskIndex
		: 0;
}

function rescaleTargetRange(
	upstreamIndex: number,
	upstreamParallelism: number,
	downstreamParallelism: number,
): { readonly start: number; readonly size: number } {
	if (upstreamParallelism <= downstreamParallelism) {
		const start = Math.ceil(
			(upstreamIndex * downstreamParallelism) / upstreamParallelism,
		);
		const end = Math.ceil(
			((upstreamIndex + 1) * downstreamParallelism) / upstreamParallelism,
		);
		return { start, size: end - start };
	}
	return {
		start: Math.floor(
			(upstreamIndex * downstreamParallelism) / upstreamParallelism,
		),
		size: 1,
	};
}

interface ExchangeReader<T> {
	resolve(result: IteratorResult<T>): void;
	reject(error: unknown): void;
}

class ExchangeQueue<T> {
	private readonly values: T[] = [];
	private valueHead = 0;
	private valueTail = 0;
	private valueCount = 0;
	private readonly capacityMask: number;
	private readonly readers: ExchangeReader<T>[] = [];
	private readerHead = 0;
	private readonly writers: (() => void)[] = [];
	private writerHead = 0;
	private closed = false;
	private failure: unknown;
	private failed = false;

	constructor(private readonly capacity: number) {
		this.capacityMask = capacity - 1;
	}

	push(value: T): void | Promise<void> {
		if (this.closed) {
			return;
		}
		if (this.readerHead < this.readers.length) {
			const reader = this.readers[this.readerHead++]!;
			if (this.readerHead === this.readers.length) {
				this.readers.length = 0;
				this.readerHead = 0;
			}
			reader.resolve({ value, done: false });
			return;
		}
		if (this.valueCount < this.capacity) {
			this.values[this.valueTail] = value;
			this.valueTail = (this.valueTail + 1) & this.capacityMask;
			this.valueCount += 1;
			return;
		}
		return new Promise<void>((resolve) => {
			const wake = () => {
				const resumed = this.push(value);
				if (resumed !== undefined) void resumed.then(resolve);
				else resolve();
			};
			this.writers.push(wake);
		});
	}

	next(): IteratorResult<T> | Promise<IteratorResult<T>> {
		if (this.valueCount > 0) {
			const value = this.values[this.valueHead]!;
			this.values[this.valueHead] = undefined as T;
			this.valueHead = (this.valueHead + 1) & this.capacityMask;
			this.valueCount -= 1;
			if (this.writerHead < this.writers.length) {
				this.writers[this.writerHead++]?.();
				if (this.writerHead === this.writers.length) {
					this.writers.length = 0;
					this.writerHead = 0;
				}
			}
			return { value, done: false };
		}
		if (this.closed) {
			return this.failed
				? Promise.reject(this.failure)
				: { value: undefined, done: true };
		}
		return new Promise((resolve, reject) => {
			this.readers.push({ resolve, reject });
		});
	}

	fastNext(): T | typeof STREAM_FAST_NEXT_DONE | undefined {
		if (this.valueCount > 0) {
			const value = this.values[this.valueHead]!;
			this.values[this.valueHead] = undefined as T;
			this.valueHead = (this.valueHead + 1) & this.capacityMask;
			this.valueCount -= 1;
			if (this.writerHead < this.writers.length) {
				this.writers[this.writerHead++]?.();
				if (this.writerHead === this.writers.length) {
					this.writers.length = 0;
					this.writerHead = 0;
				}
			}
			return value;
		}
		return this.closed && !this.failed ? STREAM_FAST_NEXT_DONE : undefined;
	}

	close(error?: unknown, discard = false, failed = error !== undefined): void {
		if (this.closed) {
			return;
		}
		this.closed = true;
		this.failed = failed;
		this.failure = error;
		if (discard) {
			this.values.length = 0;
			this.valueHead = 0;
			this.valueTail = 0;
			this.valueCount = 0;
		}
		for (let index = this.readerHead; index < this.readers.length; index += 1) {
			const reader = this.readers[index]!;
			if (this.failed) {
				reader.reject(error);
			} else {
				reader.resolve({ value: undefined, done: true });
			}
		}
		this.readers.length = 0;
		this.readerHead = 0;
		for (let index = this.writerHead; index < this.writers.length; index += 1) {
			this.writers[index]!();
		}
		this.writers.length = 0;
		this.writerHead = 0;
	}
}

/**
 * Splits `input` among `parallelism` keyed subtasks. Each record it emits is
 * a copy that carries the key this shuffle selected for it, at any
 * parallelism, so the keyed operator it feeds reuses that key instead of
 * selecting it again.
 *
 * A record can arrive with the key of an earlier shuffle still attached:
 * a keyed filter, for one, passes its input records on unchanged. Keyed
 * operators trust the routed key they find, so this shuffle must replace it
 * even at parallelism 1. Pass `false` for `tagSingleSubtaskRecords` only
 * when the consumer never reads routed keys.
 */
export function keyedShuffle<T, K>(
	input: AsyncIterable<StreamElement<T>>,
	parallelism: number,
	keySelector: (value: T) => MaybePromise<K>,
	signal: AbortSignal,
	maxParallelism = parallelism,
	tagSingleSubtaskRecords = true,
	keySelectorIsSync = false,
	tagKeyInPlace = false,
): readonly AsyncIterable<StreamElement<T>>[] {
	validateKeyGroupParallelism(parallelism, maxParallelism);
	if (parallelism === 1) {
		return tagSingleSubtaskRecords
			? [
					withRoutedKeys(
						input,
						keySelector,
						signal,
						keySelectorIsSync,
						tagKeyInPlace,
					),
				]
			: [input];
	}
	return exchangeRecords(input, parallelism, signal, {
		keyed: {
			selectKey: keySelector as (value: T) => MaybePromise<unknown>,
			selectKeySync: keySelectorIsSync,
			tagKeyInPlace,
			partitionKey: createKeyPartitioner(parallelism, maxParallelism),
			tagKey: true,
		},
	});
}

/**
 * Attaches the selected key to each record of a single keyed subtask. It
 * stays synchronous while the input and the key selector are.
 */
function withRoutedKeys<T, K>(
	input: AsyncIterable<StreamElement<T>>,
	keySelector: (value: T) => MaybePromise<K>,
	signal: AbortSignal,
	keySelectorIsSync = false,
	tagKeyInPlace = false,
): AsyncIterable<StreamElement<T>> {
	const tag = (element: StreamElement<T>): MaybePromise<StreamElement<T>> => {
		if (isStreamControlElement(element)) return element;
		const selected = keySelector(element.value);
		if (keySelectorIsSync) {
			return withRoutedKey(element, selected as K, !tagKeyInPlace);
		}
		return isPromiseLike(selected)
			? Promise.resolve(selected).then((key) =>
					withRoutedKey(element, key, !tagKeyInPlace),
				)
			: withRoutedKey(element, selected, !tagKeyInPlace);
	};
	return transformAsyncIterable(readsWithAbort(input, signal), tag);
}

/**
 * Returns `input` with its pending reads rejected when `signal` aborts, as
 * `readWithAbort()` does. Reads that complete synchronously pass through.
 */
export function readsWithAbort<T>(
	input: AsyncIterable<T>,
	signal: AbortSignal,
): AsyncIterable<T> {
	if (isAbortSafeForRead(input)) return input;
	return asMaybeAsyncIterable({
		[Symbol.asyncIterator]() {
			const iterator = input[Symbol.asyncIterator]();
			const fastNext = (iterator as StreamFastNextIterator<T>)[
				STREAM_FAST_NEXT
			];
			return {
				next() {
					signal.throwIfAborted();
					const next: MaybePromise<IteratorResult<T>> = iterator.next();
					return isPromiseLike(next) ? awaitWithAbort(next, signal) : next;
				},
				...(fastNext && { [STREAM_FAST_NEXT]: fastNext }),
				async return() {
					await iterator.return?.();
					return { value: undefined, done: true };
				},
			};
		},
	});
}

export function workerKeyedShuffle<T, K>(
	input: AsyncIterable<StreamElement<T>>,
	parallelism: number,
	keySelector: (value: T) => MaybePromise<K>,
	signal: AbortSignal,
	workerRuntime: WorkerRuntimeContext,
	exchangeId: string,
	targetOperatorId: number,
	maxParallelism = parallelism,
	keySelectorIsSync = false,
	tagKeyInPlace = false,
): readonly AsyncIterable<StreamElement<T>>[] {
	validateKeyGroupParallelism(parallelism, maxParallelism);
	if (workerRuntime.workerCount === 1) {
		return keyedShuffle(
			input,
			parallelism,
			keySelector,
			signal,
			maxParallelism,
			true,
			keySelectorIsSync,
			tagKeyInPlace,
		);
	}
	return workerDistributeStreams(
		keyedShuffle(
			input,
			parallelism,
			keySelector,
			signal,
			maxParallelism,
			true,
			keySelectorIsSync,
			tagKeyInPlace,
		),
		signal,
		workerRuntime,
		exchangeId,
		"operator",
		targetOperatorId,
		parallelism,
	);
}

export function workerBroadcast<T>(
	input: AsyncIterable<StreamElement<T>>,
	parallelism: number,
	signal: AbortSignal,
	workerRuntime: WorkerRuntimeContext,
	exchangeId: string,
	targetOperatorId: number,
): readonly AsyncIterable<StreamElement<T>>[] {
	validateParallelism(parallelism);
	if (workerRuntime.workerCount === 1) {
		if (parallelism === 1) return [input];
		const broadcast = new AsyncBroadcast(input, parallelism, signal);
		return Array.from({ length: parallelism }, () => broadcast.subscribe());
	}

	const broadcast =
		parallelism === 1
			? [input]
			: (() => {
					const fanout = new AsyncBroadcast(input, parallelism, signal);
					return Array.from({ length: parallelism }, () => fanout.subscribe());
				})();
	return workerDistributeStreams(
		broadcast,
		signal,
		workerRuntime,
		exchangeId,
		"operator",
		targetOperatorId,
		parallelism,
	);
}

export function workerPartition<T>(
	input: AsyncIterable<StreamElement<T>>,
	partitioner: StreamEdgePartitioner,
	upstreamParallelism: number,
	downstreamParallelism: number,
	signal: AbortSignal,
	workerRuntime: WorkerRuntimeContext,
	exchangeId: string,
	targetKind: "operator" | "sink",
	targetId: number,
): readonly AsyncIterable<StreamElement<T>>[] {
	if (workerRuntime.workerCount === 1) {
		return partitionStream(
			input,
			partitioner,
			upstreamParallelism,
			downstreamParallelism,
			signal,
		);
	}
	return workerDistributeStreams(
		partitionStream(
			input,
			partitioner,
			upstreamParallelism,
			downstreamParallelism,
			signal,
		),
		signal,
		workerRuntime,
		exchangeId,
		targetKind,
		targetId,
		downstreamParallelism,
	);
}

interface WorkerTargetTask {
	readonly workerIndex: number;
	readonly subtaskIndex: number;
}

function workerTaskAssignments(
	workerRuntime: WorkerRuntimeContext,
	targetKind: "operator" | "sink",
	targetId: number,
	parallelism: number,
): readonly WorkerTargetTask[] {
	const schedule = workerRuntime.schedule;
	if (!schedule) {
		if (workerRuntime.workerCount !== 1) {
			throw new Error("Worker group has no runtime task schedule");
		}
		return Array.from({ length: parallelism }, (_, subtaskIndex) => ({
			workerIndex: workerRuntime.workerIndex,
			subtaskIndex,
		}));
	}
	const workerIndexes = new Map(
		schedule.workerLoads.map(({ workerId }, workerIndex) => [
			workerId,
			workerIndex,
		]),
	);
	const assignments = Array.from(
		{ length: parallelism },
		() => undefined as WorkerTargetTask | undefined,
	);
	for (const task of schedule.tasks) {
		if (task.kind !== targetKind || task.id !== targetId) continue;
		if (
			!Number.isSafeInteger(task.subtaskIndex) ||
			task.subtaskIndex < 0 ||
			task.subtaskIndex >= parallelism ||
			assignments[task.subtaskIndex]
		) {
			throw new Error(`Worker schedule contains an invalid ${targetKind} task`);
		}
		const workerIndex = workerIndexes.get(task.workerId);
		if (workerIndex === undefined) {
			throw new Error(
				`Worker schedule references unknown worker ${task.workerId}`,
			);
		}
		assignments[task.subtaskIndex] = {
			workerIndex,
			subtaskIndex: task.subtaskIndex,
		};
	}
	if (assignments.some((assignment) => assignment === undefined)) {
		throw new Error(
			`Worker schedule is missing ${targetKind} ${targetId} subtasks`,
		);
	}
	return assignments as WorkerTargetTask[];
}

export function workerSubtaskIndices(
	workerRuntime: WorkerRuntimeContext | undefined,
	targetKind: "operator" | "sink",
	targetId: number,
	parallelism: number,
): readonly number[] {
	validateParallelism(parallelism);
	if (!workerRuntime) {
		return Array.from(
			{ length: parallelism },
			(_, subtaskIndex) => subtaskIndex,
		);
	}
	return workerTaskAssignments(workerRuntime, targetKind, targetId, parallelism)
		.filter((task) => task.workerIndex === workerRuntime.workerIndex)
		.map((task) => task.subtaskIndex);
}

function workerDistributeStreams<T>(
	partitionedInputs: readonly AsyncIterable<StreamElement<T>>[],
	signal: AbortSignal,
	workerRuntime: WorkerRuntimeContext,
	exchangeId: string,
	targetKind: "operator" | "sink",
	targetId: number,
	parallelism: number,
): readonly AsyncIterable<StreamElement<T>>[] {
	const producerTasks = Array.from(
		{ length: workerRuntime.workerCount },
		(_, workerIndex) => ({ workerIndex, subtaskIndex: 0 }),
	);
	const targetTasks = workerTaskAssignments(
		workerRuntime,
		targetKind,
		targetId,
		parallelism,
	);
	const inputs = targetTasks.map((target) =>
		target.workerIndex === workerRuntime.workerIndex
			? workerRuntime.exchange.input<T>(
					exchangeId,
					target.subtaskIndex,
					producerTasks,
					signal,
					workerRuntime.checkpoints?.restoreTransferredBarrier?.bind(
						workerRuntime.checkpoints,
					),
				)
			: emptyStream<T>(),
	);
	const producerController = new AbortController();
	const abortProducer = () => producerController.abort(signal.reason);
	if (signal.aborted) abortProducer();
	else signal.addEventListener("abort", abortProducer, { once: true });
	const producer = (async () => {
		let failure: unknown;
		let failed = false;
		try {
			await Promise.all(
				partitionedInputs.map((partition, subtaskIndex) =>
					sendPartitionToWorker(
						partition,
						targetTasks[subtaskIndex]!,
						producerController.signal,
						workerRuntime,
						exchangeId,
					),
				),
			);
		} catch (error) {
			failed = true;
			failure = error;
			producerController.abort(error);
		} finally {
			signal.removeEventListener("abort", abortProducer);
			await Promise.allSettled(
				targetTasks.map((target) =>
					failed
						? workerRuntime.exchange.fail(
								exchangeId,
								0,
								target.workerIndex,
								target.subtaskIndex,
								failure,
							)
						: workerRuntime.exchange.end(
								exchangeId,
								0,
								target.workerIndex,
								target.subtaskIndex,
							),
				),
			);
		}
		if (failed) throw failure;
	})();
	producer.catch(() => {});
	workerRuntime.exchange.trackExchange(producer);

	return inputs.map((subtaskInput) =>
		(async function* () {
			for await (const element of subtaskInput) yield element;
			await producer;
		})(),
	);
}

/** Sends one partition to the worker that runs its target subtask. */
async function sendPartitionToWorker<T>(
	partition: AsyncIterable<StreamElement<T>>,
	target: WorkerTargetTask,
	signal: AbortSignal,
	workerRuntime: WorkerRuntimeContext,
	exchangeId: string,
): Promise<void> {
	const exchange = workerRuntime.exchange;
	let batch: StreamElement<T>[] = [];
	let batchFlush: BatchFlush | undefined;
	const clearBatchFlush = (): void => {
		if (batchFlush === undefined) return;
		clearTimeout(batchFlush.timer);
		batchFlush = undefined;
	};
	const flushBatch = async (): Promise<void> => {
		if (batch.length === 0) {
			clearBatchFlush();
			return;
		}
		const elements = batch;
		batch = [];
		clearBatchFlush();
		await exchange.sendBatch(
			exchangeId,
			0,
			target.workerIndex,
			target.subtaskIndex,
			elements,
		);
	};
	const inputIterator = partition[Symbol.asyncIterator]();
	const fastNext = (inputIterator as FastStreamIterator<T>)[STREAM_FAST_NEXT];
	const abortSafe = isAbortSafeForRead(partition);
	const readInput = () =>
		readWorkerExchangeInput(inputIterator, signal, abortSafe);
	let inputCompleted = false;
	let nextInput: Promise<WorkerExchangeInputEvent<T>> | undefined;
	try {
		while (true) {
			signal.throwIfAborted();
			let element: StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined;
			if (!nextInput && fastNext) element = fastNext(signal);
			if (element === undefined) {
				nextInput ??= readInput();
				let event: WorkerExchangeInputEvent<T> | { readonly kind: "flush" };
				if (batch.length === 0) {
					event = await nextInput;
				} else {
					batchFlush ??= createBatchFlush();
					event = await raceBatchFlush(nextInput, batchFlush);
				}
				if (event.kind === "flush") {
					await flushBatch();
					continue;
				}
				if (event.kind === "error") throw event.error;
				nextInput = undefined;
				element = event.result.done
					? STREAM_FAST_NEXT_DONE
					: event.result.value;
			}
			if (element === STREAM_FAST_NEXT_DONE) {
				inputCompleted = true;
				break;
			}
			signal.throwIfAborted();
			if (isStreamControlElement(element)) {
				await flushBatch();
				let outgoing = element;
				if (
					target.workerIndex !== workerRuntime.workerIndex &&
					isStreamCheckpointBarrier(element)
				) {
					outgoing = workerRuntime.checkpoints?.prepareBarrierForWorker
						? await workerRuntime.checkpoints.prepareBarrierForWorker(
								element,
								target.workerIndex,
								signal,
							)
						: await materializeCheckpointBarrier(element);
				}
				await exchange.send(
					exchangeId,
					0,
					target.workerIndex,
					target.subtaskIndex,
					outgoing,
				);
			} else {
				batch.push(element);
				if (batch.length === MAX_WORKER_EXCHANGE_BATCH_SIZE) {
					await flushBatch();
				}
			}
		}
	} finally {
		clearBatchFlush();
		if (!inputCompleted) {
			closeAsyncIteratorWithoutWaiting(inputIterator);
		}
	}
	await flushBatch();
}

/** A partial batch's reusable idle flush timer. */
interface BatchFlush {
	readonly timer: ReturnType<typeof setTimeout>;
	readonly promise: Promise<{ readonly kind: "flush" }>;
}

function createBatchFlush(): BatchFlush {
	let resolveFlush!: (event: { readonly kind: "flush" }) => void;
	const promise = new Promise<{ readonly kind: "flush" }>((resolve) => {
		resolveFlush = resolve;
	});
	const timer = setTimeout(
		() => resolveFlush({ kind: "flush" }),
		workerExchangeBatchFlushIntervalMs,
	);
	return { timer, promise };
}

/** Waits for the next input, or for the time to flush a partial batch. */
function raceBatchFlush<T>(
	nextInput: Promise<WorkerExchangeInputEvent<T>>,
	batchFlush: BatchFlush,
): Promise<WorkerExchangeInputEvent<T> | { readonly kind: "flush" }> {
	batchFlush.timer.refresh();
	return Promise.race([nextInput, batchFlush.promise]);
}

async function* emptyStream<T>(): AsyncGenerator<
	StreamElement<T>,
	void,
	unknown
> {}

type WorkerExchangeInputEvent<T> =
	| {
			readonly kind: "input";
			readonly result: IteratorResult<StreamElement<T>>;
	  }
	| { readonly kind: "error"; readonly error: unknown };

function readWorkerExchangeInput<T>(
	iterator: AsyncIterator<StreamElement<T>>,
	signal: AbortSignal,
	abortSafe: boolean,
): Promise<WorkerExchangeInputEvent<T>> {
	return Promise.resolve()
		.then(() => readWithAbort(iterator, signal, abortSafe))
		.then(
			(result) => ({ kind: "input" as const, result }),
			(error: unknown) => ({ kind: "error" as const, error }),
		);
}

export function roundRobinShuffle<T>(
	input: AsyncIterable<StreamElement<T>>,
	parallelism: number,
	signal: AbortSignal,
): readonly AsyncIterable<StreamElement<T>>[] {
	validateParallelism(parallelism);
	if (parallelism === 1) {
		return [input];
	}

	let nextIndex = 0;
	return exchangeRecords(input, parallelism, signal, {
		routeRecord: () => {
			const index = nextIndex;
			nextIndex = index + 1 === parallelism ? 0 : index + 1;
			return index;
		},
	});
}

/** Picks the target subtask of a record. */
type RecordRouter<T> = (record: StreamRecord<T>) => MaybePromise<number>;

interface KeyedRecordRoute<T> {
	readonly selectKey: (value: T) => MaybePromise<unknown>;
	readonly selectKeySync: boolean;
	readonly tagKeyInPlace: boolean;
	readonly partitionKey: (key: unknown) => number;
	/** Attach the key to each record so the keyed operator can reuse it. */
	readonly tagKey: boolean;
}

type ExchangeRoute<T> =
	| { readonly routeRecord: RecordRouter<T>; readonly keyed?: undefined }
	| { readonly keyed: KeyedRecordRoute<T>; readonly routeRecord?: undefined };

function exchangeRecords<T>(
	input: AsyncIterable<StreamElement<T>>,
	parallelism: number,
	signal: AbortSignal,
	route: ExchangeRoute<T>,
): readonly AsyncIterable<StreamElement<T>>[] {
	return new RecordExchange(input, parallelism, signal, route).start();
}

type FastStreamIterator<T> = AsyncIterator<StreamElement<T>> &
	StreamFastNextIterator<StreamElement<T>>;

/**
 * Moves records from one input into a bounded queue per target subtask.
 * Records go to the subtask their route picks; control elements go to all.
 */
class RecordExchange<T> {
	private readonly queues: ExchangeQueue<StreamElement<T>>[];
	private readonly producerController = new AbortController();
	private readonly producerSignal: AbortSignal;
	private readonly routeRecord: RecordRouter<T> | undefined;
	private readonly keyed: KeyedRecordRoute<T> | undefined;
	private outputRecordsOnly = false;
	private returnedConsumers = 0;
	private readonly abortProducer = (): void => {
		this.producerController.abort(this.signal.reason);
		for (const queue of this.queues) {
			queue.close(this.signal.reason, true);
		}
	};

	constructor(
		private readonly input: AsyncIterable<StreamElement<T>>,
		parallelism: number,
		private readonly signal: AbortSignal,
		route: ExchangeRoute<T>,
	) {
		const queueCapacity = exchangeQueueCapacityForParallelism(parallelism);
		this.queues = Array.from(
			{ length: parallelism },
			() => new ExchangeQueue<StreamElement<T>>(queueCapacity),
		);
		this.producerSignal = this.producerController.signal;
		this.routeRecord = route.routeRecord;
		this.keyed = route.keyed;
	}

	start(): readonly AsyncIterable<StreamElement<T>>[] {
		this.signal.addEventListener("abort", this.abortProducer, { once: true });
		if (this.signal.aborted) {
			this.abortProducer();
		}
		// The producer closes this exchange's input when it stops, so the job
		// attempt waits for it before a restart opens the input again.
		trackDetachedCleanup(this.produce());
		return this.queues.map((queue) => this.consumer(queue));
	}

	private async produce(): Promise<void> {
		let failure: unknown;
		let failed = false;
		try {
			const iterator = this.input[Symbol.asyncIterator]();
			let completed = false;
			try {
				await this.pumpElements(iterator as FastStreamIterator<T>);
				completed = true;
			} finally {
				if (!completed) {
					try {
						await iterator.return?.();
					} catch {
						// Keep the original exchange failure.
					}
				}
			}
		} catch (error) {
			failed = true;
			failure = error;
		} finally {
			this.signal.removeEventListener("abort", this.abortProducer);
			for (const queue of this.queues) {
				queue.close(failure, false, failed);
			}
		}
		if (failed) {
			throw failure;
		}
	}

	/** Routes every input element, switching to a record-only loop if it can. */
	private async pumpElements(iterator: FastStreamIterator<T>): Promise<void> {
		const signal = this.producerSignal;
		const fastNext = iterator[STREAM_FAST_NEXT];
		const fastNextChecksAbort =
			iterator[STREAM_FAST_NEXT_CHECKS_ABORT] === true;
		let noFallback = iterator[STREAM_FAST_NEXT_NO_FALLBACK] === true;
		let probeNoFallback = !noFallback;
		this.outputRecordsOnly = this.keyed !== undefined && noFallback;
		while (true) {
			if (noFallback && this.keyed) {
				await this.pumpKeyedRecords(iterator, fastNextChecksAbort);
				return;
			}
			if (!fastNextChecksAbort && signal.aborted) {
				throw signal.reason;
			}
			const fastElement = fastNext?.(signal);
			if (probeNoFallback) {
				// A source reports that it has no fallback once it is open.
				noFallback = iterator[STREAM_FAST_NEXT_NO_FALLBACK] === true;
				this.outputRecordsOnly = this.keyed !== undefined && noFallback;
				probeNoFallback = false;
			}
			if (fastElement === STREAM_FAST_NEXT_DONE) return;
			let element = fastElement as StreamElement<T>;
			if (fastElement === undefined) {
				const next = readStreamIteratorNext(iterator);
				const asynchronous = isPromiseLike(next);
				const result = asynchronous ? await this.awaitRead(next) : next;
				if (result.done) return;
				element = result.value;
				if (asynchronous && signal.aborted) {
					throw signal.reason;
				}
			}
			const kind = (element as StreamElement<T> & { readonly kind?: unknown })
				.kind;
			if (kind === undefined) {
				const pushed = this.pushRecord(element as StreamRecord<T>);
				if (pushed) await pushed;
			} else if (kind === "side-output") {
				await this.queues[0]!.push(element);
			} else {
				await Promise.all(this.queues.map((queue) => queue.push(element)));
			}
		}
	}

	private awaitRead(
		next: PromiseLike<IteratorResult<StreamElement<T>>>,
	): Promise<IteratorResult<StreamElement<T>>> {
		if (isAbortSafeForRead(this.input)) return Promise.resolve(next);
		if (this.producerSignal.aborted) {
			// The read aborted the exchange itself, so nothing else awaits it.
			Promise.resolve(next).catch(() => {});
			throw this.producerSignal.reason;
		}
		return awaitWithAbort(next, this.producerSignal);
	}

	/** Reads a records-only input through its fast path and routes by key. */
	private async pumpKeyedRecords(
		iterator: FastStreamIterator<T>,
		fastNextChecksAbort: boolean,
	): Promise<void> {
		const readers = iterator[STREAM_FAST_NEXT_READERS];
		if (readers) {
			await this.pumpDirectReaders(readers);
			return;
		}
		const signal = this.producerSignal;
		const fastNext = iterator[STREAM_FAST_NEXT]!;
		while (true) {
			if (!fastNextChecksAbort && signal.aborted) {
				throw signal.reason;
			}
			const fastElement = fastNext(signal);
			if (fastElement === STREAM_FAST_NEXT_DONE) return;
			const pushed = this.pushKeyedRecord(fastElement as StreamRecord<T>);
			if (pushed) await pushed;
		}
	}

	/** Reads the subtask readers of a parallel source in turn. */
	private async pumpDirectReaders(
		readerSet: StreamFastNextReaderSet<StreamElement<T>>,
	): Promise<void> {
		const signal = this.producerSignal;
		const readers = readerSet.readers;
		const readerCount = readers.length;
		const endedReaders = new Uint8Array(readerCount);
		let endedReaderCount = 0;
		let nextReader = readerSet.nextIndex;
		let prefetchedCount = readerSet.prefetchedCount;
		while (prefetchedCount > 0) {
			if (signal.aborted) throw signal.reason;
			let readerIndex = -1;
			let element: StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined;
			// Records read ahead while the source opened come first.
			for (let attempt = 0; attempt < readerCount; attempt += 1) {
				const candidate = nextReader;
				nextReader = (candidate + 1) % readerCount;
				element = readerSet.takePrefetched(candidate);
				if (element !== undefined) {
					readerIndex = candidate;
					break;
				}
			}
			if (readerIndex < 0) {
				throw new Error("A direct source reader lost a prefetched record");
			}
			prefetchedCount -= 1;
			if (element === STREAM_FAST_NEXT_DONE) {
				endedReaders[readerIndex] = 1;
				endedReaderCount += 1;
				continue;
			}
			if (element === undefined) {
				throw new Error("A no-fallback source reader returned no record");
			}
			const pushed = this.pushKeyedRecord(element as StreamRecord<T>);
			if (pushed) await pushed;
		}
		if (readerCount === 4) {
			while (endedReaderCount === 0) {
				if (signal.aborted) throw signal.reason;
				const readerIndex = nextReader;
				nextReader = (readerIndex + 1) & 3;
				const element = readers[readerIndex]!(signal, true);
				if (element === STREAM_FAST_NEXT_DONE) {
					endedReaders[readerIndex] = 1;
					endedReaderCount += 1;
					break;
				}
				if (element === undefined) {
					throw new Error("A no-fallback source reader returned no record");
				}
				const pushed = this.pushKeyedRecord(element as StreamRecord<T>);
				if (pushed) await pushed;
			}
		} else {
			while (readerCount > 0 && endedReaderCount === 0) {
				if (signal.aborted) throw signal.reason;
				const readerIndex = nextReader;
				nextReader = readerIndex + 1;
				if (nextReader === readerCount) nextReader = 0;
				const element = readers[readerIndex]!(signal, true);
				if (element === STREAM_FAST_NEXT_DONE) {
					endedReaders[readerIndex] = 1;
					endedReaderCount += 1;
					break;
				}
				if (element === undefined) {
					throw new Error("A no-fallback source reader returned no record");
				}
				const pushed = this.pushKeyedRecord(element as StreamRecord<T>);
				if (pushed) await pushed;
			}
		}
		while (endedReaderCount < readerCount) {
			if (signal.aborted) throw signal.reason;
			while (endedReaders[nextReader]) {
				nextReader += 1;
				if (nextReader === readerCount) nextReader = 0;
			}
			const readerIndex = nextReader;
			nextReader = readerIndex + 1;
			if (nextReader === readerCount) nextReader = 0;
			const element = readers[readerIndex]!(signal, true);
			if (element === STREAM_FAST_NEXT_DONE) {
				endedReaders[readerIndex] = 1;
				endedReaderCount += 1;
				continue;
			}
			if (element === undefined) {
				throw new Error("A no-fallback source reader returned no record");
			}
			const pushed = this.pushKeyedRecord(element as StreamRecord<T>);
			if (pushed) await pushed;
		}
	}

	private pushRecord(record: StreamRecord<T>): void | Promise<void> {
		const routeRecord = this.routeRecord;
		if (routeRecord === undefined) return this.pushKeyedRecord(record);
		const index = routeRecord(record);
		return isPromiseLike(index)
			? Promise.resolve(index).then((resolved) =>
					this.queues[resolved]!.push(record),
				)
			: this.queues[index]!.push(record);
	}

	private pushKeyedRecord(record: StreamRecord<T>): void | Promise<void> {
		const keyed = this.keyed!;
		const key = keyed.selectKey(record.value);
		if (keyed.selectKeySync) {
			const queue = this.queues[keyed.partitionKey(key)]!;
			return queue.push(
				keyed.tagKey
					? withRoutedKey(record, key, !keyed.tagKeyInPlace)
					: record,
			);
		}
		return isPromiseLike(key)
			? Promise.resolve(key).then((resolved) =>
					this.pushWithKey(record, resolved),
				)
			: this.pushWithKey(record, key);
	}

	private pushWithKey(
		record: StreamRecord<T>,
		key: unknown,
	): void | Promise<void> {
		const keyed = this.keyed!;
		const queue = this.queues[keyed.partitionKey(key)]!;
		return queue.push(
			keyed.tagKey ? withRoutedKey(record, key, !keyed.tagKeyInPlace) : record,
		);
	}

	private consumer(
		queue: ExchangeQueue<StreamElement<T>>,
	): AsyncIterable<StreamElement<T>> {
		const exchange = this;
		const iterator = asMaybeAsyncIterator({
			next: () => queue.next(),
			[STREAM_FAST_NEXT]: () => queue.fastNext(),
			get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
				return exchange.outputRecordsOnly;
			},
			return: async () => {
				queue.close(undefined, true);
				exchange.returnedConsumers += 1;
				if (exchange.returnedConsumers === exchange.queues.length) {
					exchange.producerController.abort(
						new Error("All keyed subtasks have stopped"),
					);
				}
				return { value: undefined, done: true } as IteratorResult<
					StreamElement<T>
				>;
			},
		});
		return markAbortSafe(
			{ [Symbol.asyncIterator]: () => iterator },
			() => true,
		);
	}
}

export function readRoutedKey<T, K>(
	element: StreamRecord<T>,
): { readonly found: boolean; readonly key: K | undefined } {
	return hasRoutedKey(element)
		? { found: true, key: routedKeyOf(element) as K }
		: missingRoutedKey;
}

export function readRoutedKeyOr<T, K>(
	element: StreamRecord<T>,
	selector: ((value: T) => MaybePromise<K>) | undefined,
): MaybePromise<K | undefined> {
	return hasRoutedKey(element)
		? (routedKeyOf(element) as K)
		: selector?.(element.value);
}

export function validateParallelism(parallelism: number): number {
	if (
		!Number.isSafeInteger(parallelism) ||
		parallelism < 1 ||
		parallelism > MAX_PARALLELISM
	) {
		throw new RangeError(
			`Operator parallelism must be an integer from 1 to ${MAX_PARALLELISM}`,
		);
	}
	return parallelism;
}

export function keyPartitionForToken(
	token: string,
	parallelism: number,
	maxParallelism = parallelism,
	hashAlgorithm: KeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
): number {
	validateKeyGroupParallelism(parallelism, maxParallelism);
	const keyHash =
		hashAlgorithm === "token-fnv-v1"
			? fnvTokenHash(token) >>> 0
			: flinkMurmurHash(keyHashCode(token));
	return partitionKeyHash(keyHash, parallelism, maxParallelism);
}

function keyPartitionForKey(
	key: unknown,
	parallelism: number,
	maxParallelism: number,
): number {
	if (typeof key === "number") {
		if (Number.isNaN(key)) {
			return partitionKeyHash(
				flinkMurmurHash(0x7ff8_0000),
				parallelism,
				maxParallelism,
			);
		}
		if (key === Number.POSITIVE_INFINITY) {
			return partitionKeyHash(
				flinkMurmurHash(0x7ff0_0000),
				parallelism,
				maxParallelism,
			);
		}
		if (key === Number.NEGATIVE_INFINITY) {
			return partitionKeyHash(
				flinkMurmurHash(-0x0010_0000),
				parallelism,
				maxParallelism,
			);
		}
		const keyHash =
			Number.isInteger(key) && key >= -0x8000_0000 && key <= 0x7fff_ffff
				? key | 0
				: javaDoubleHash(key);
		return partitionKeyHash(
			flinkMurmurHash(keyHash),
			parallelism,
			maxParallelism,
		);
	}
	if (typeof key === "boolean") {
		return partitionKeyHash(
			flinkMurmurHash(key ? 1_231 : 1_237),
			parallelism,
			maxParallelism,
		);
	}
	if (typeof key === "string") {
		return partitionKeyHash(
			flinkMurmurHash(javaStringHash(key)),
			parallelism,
			maxParallelism,
		);
	}
	return keyPartitionForToken(
		keyedValueToken(key),
		parallelism,
		maxParallelism,
	);
}

const smallIntegerPartitionCache = new Map<number, KeyPartitioner>();
const smallIntegerPartitionCacheLimit = 64;

function createKeyPartitioner(
	parallelism: number,
	maxParallelism: number,
): KeyPartitioner {
	const cacheKey = parallelism * (MAX_PARALLELISM + 1) + maxParallelism;
	const cachedPartitioner = smallIntegerPartitionCache.get(cacheKey);
	if (cachedPartitioner !== undefined) return cachedPartitioner;
	const smallIntegerPartitions = new Int32Array(4_096);
	for (let integer = 0; integer < smallIntegerPartitions.length; integer += 1) {
		smallIntegerPartitions[integer] = keyPartitionForKey(
			integer,
			parallelism,
			maxParallelism,
		);
	}
	if (smallIntegerPartitionCache.size >= smallIntegerPartitionCacheLimit) {
		const oldestKey = smallIntegerPartitionCache.keys().next().value;
		if (oldestKey !== undefined) smallIntegerPartitionCache.delete(oldestKey);
	}
	const partitionKey = ((key: unknown) => {
		if (
			typeof key === "number" &&
			key >= 0 &&
			key < 4_096 &&
			(key | 0) === key &&
			(key !== 0 || !Object.is(key, -0))
		) {
			return smallIntegerPartitions[key]!;
		}
		return keyPartitionForKey(key, parallelism, maxParallelism);
	}) as KeyPartitioner;
	Object.defineProperty(partitionKey, "smallIntegerPartitions", {
		value: smallIntegerPartitions,
	});
	smallIntegerPartitionCache.set(cacheKey, partitionKey);
	return partitionKey;
}

function partitionKeyHash(
	keyHash: number,
	parallelism: number,
	maxParallelism: number,
): number {
	const keyGroup = keyHash % maxParallelism;
	return Math.floor((keyGroup * parallelism) / maxParallelism);
}

function fnvTokenHash(token: string): number {
	let hash = 2_166_136_261;
	for (let index = 0; index < token.length; index += 1) {
		hash ^= token.charCodeAt(index);
		hash = Math.imul(hash, 16_777_619);
	}
	return hash;
}

function keyHashCode(token: string): number {
	if (token.startsWith("string:")) {
		try {
			const value: unknown = JSON.parse(token.slice("string:".length));
			if (typeof value === "string") return javaStringHash(value);
		} catch {
			return javaStringHash(token);
		}
	}
	if (token === "boolean:true") return 1_231;
	if (token === "boolean:false") return 1_237;
	if (token.startsWith("number:")) {
		const encoded = token.slice("number:".length);
		if (encoded === "NaN") return 0x7ff8_0000;
		if (encoded === "+Infinity") return 0x7ff0_0000;
		if (encoded === "-Infinity") return -0x0010_0000;
		const value = Number(encoded);
		if (
			Number.isInteger(value) &&
			value >= -0x8000_0000 &&
			value <= 0x7fff_ffff &&
			encoded !== "-0"
		) {
			return value | 0;
		}
		return javaDoubleHash(value);
	}
	if (token.startsWith("bigint:")) {
		try {
			const value = BigInt(token.slice("bigint:".length));
			if (value >= -(1n << 63n) && value <= (1n << 63n) - 1n) {
				const bits = BigInt.asUintN(64, value);
				return Number(BigInt.asIntN(32, bits ^ (bits >> 32n)));
			}
			return javaBigIntegerHash(value);
		} catch {
			return javaStringHash(token);
		}
	}
	if (token.startsWith("date:")) {
		const encoded = token.slice("date:".length);
		const millis = encoded === "invalid" ? 0 : Date.parse(encoded);
		if (Number.isFinite(millis)) {
			const value = BigInt(Math.trunc(millis));
			const bits = BigInt.asUintN(64, value);
			return Number(BigInt.asIntN(32, bits ^ (bits >> 32n)));
		}
	}
	return javaStringHash(token);
}

function javaStringHash(value: string): number {
	let hash = 0;
	for (let index = 0; index < value.length; index += 1) {
		hash = (Math.imul(hash, 31) + value.charCodeAt(index)) | 0;
	}
	return hash;
}

function javaDoubleHash(value: number): number {
	const buffer = new ArrayBuffer(8);
	const view = new DataView(buffer);
	view.setFloat64(0, value, false);
	return view.getInt32(0, false) ^ view.getInt32(4, false);
}

function javaBigIntegerHash(value: bigint): number {
	let magnitude = value < 0n ? -value : value;
	const words: number[] = [];
	while (magnitude > 0n) {
		words.unshift(Number(magnitude & 0xffff_ffffn));
		magnitude >>= 32n;
	}
	let hash = 0;
	for (const word of words) hash = (Math.imul(hash, 31) + word) | 0;
	return value < 0n ? -hash | 0 : hash;
}

function flinkMurmurHash(keyHash: number): number {
	let code = Math.imul(keyHash | 0, 0xcc9e2d51);
	code = rotateLeft(code, 15);
	code = Math.imul(code, 0x1b873593);
	code = rotateLeft(code, 13);
	code = (Math.imul(code, 5) + 0xe6546b64) | 0;
	code = (code ^ 4) | 0;
	code ^= code >>> 16;
	code = Math.imul(code, 0x85ebca6b);
	code ^= code >>> 13;
	code = Math.imul(code, 0xc2b2ae35);
	code ^= code >>> 16;
	return code === -0x8000_0000 ? 0 : Math.abs(code);
}

function rotateLeft(value: number, distance: number): number {
	return (value << distance) | (value >>> (32 - distance)) | 0;
}

export function defaultMaxParallelism(parallelism: number): number {
	validateParallelism(parallelism);
	if (parallelism >= MAX_PARALLELISM) return parallelism;
	const target = parallelism + Math.floor(parallelism / 2);
	let rounded = 1;
	while (rounded < target) rounded *= 2;
	return Math.max(
		parallelism,
		Math.min(
			MAX_PARALLELISM,
			Math.max(DEFAULT_MAX_PARALLELISM_LOWER_BOUND, rounded),
		),
	);
}

export function validateMaxParallelism(maxParallelism: number): number {
	if (
		!Number.isSafeInteger(maxParallelism) ||
		maxParallelism < 1 ||
		maxParallelism > MAX_PARALLELISM
	) {
		throw new RangeError(
			`Max parallelism must be an integer from 1 to ${MAX_PARALLELISM}`,
		);
	}
	return maxParallelism;
}

export function validateKeyGroupParallelism(
	parallelism: number,
	maxParallelism: number,
): void {
	validateParallelism(parallelism);
	validateMaxParallelism(maxParallelism);
	if (maxParallelism < parallelism) {
		throw new RangeError(
			"Max parallelism must be greater than or equal to operator parallelism",
		);
	}
}
