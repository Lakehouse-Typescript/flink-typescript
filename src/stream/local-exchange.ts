import {
	asMaybeAsyncIterator,
	awaitWithAbort,
	closeAsyncIteratorWithoutWaiting,
	isAbortSafeForRead,
	markAbortSafe,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_CHECKS_ABORT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_NO_FALLBACK,
	STREAM_FAST_NEXT_READERS,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	transformAsyncIterable,
	withAbort,
	readStreamIteratorNext,
} from "./async-iterable.js";
import type { StreamFastNextIterator } from "./async-iterable.js";
import { AsyncBroadcast } from "./async-broadcast.js";
import { keyedValueToken } from "./managed-state.js";
import { producerSubtaskOf, setProducerSubtask } from "./producer-subtask.js";
import type { ProducerSubtask } from "./producer-subtask.js";
import { MAX_WORKER_EXCHANGE_BATCH_SIZE } from "./worker-exchange.js";
import type { MaybePromise, StreamElement, StreamRecord } from "./types.js";
import type { WorkerRuntimeContext } from "./worker-exchange.js";
import { isStreamControlElement, isPromiseLike } from "./types.js";

const exchangeQueueCapacity = 256;
const workerExchangeBatchFlushIntervalMs = 10;
const routedKey = Symbol("routed-stream-key");
const missingRoutedKey = { found: false, key: undefined } as const;
export const MAX_PARALLELISM = 32_768;
const DEFAULT_MAX_PARALLELISM_LOWER_BOUND = 128;
export const FLINK_KEY_GROUP_HASH_ALGORITHM = "flink-murmur-v1" as const;
export type KeyGroupHashAlgorithm =
	| typeof FLINK_KEY_GROUP_HASH_ALGORITHM
	| "token-fnv-v1";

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

interface RoutedStreamRecord<T, K> extends StreamRecord<T> {
	readonly [routedKey]?: K;
}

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

	if (partitioner.kind === "rebalance") {
		if (downstreamParallelism === 1) return [input];
		const nextByProducer = new Map<string, number>();
		return exchangeRecords(input, downstreamParallelism, signal, (element) => {
			const producer = producerSubtaskFor(element, upstreamParallelism);
			const producerKey = `${producer.operatorId}:${producer.subtaskIndex}`;
			const next = nextByProducer.get(producerKey) ?? 0;
			nextByProducer.set(producerKey, next + 1);
			return { index: next % downstreamParallelism, element };
		});
	}

	if (partitioner.kind === "shuffle") {
		if (downstreamParallelism === 1) return [input];
		return exchangeRecords(input, downstreamParallelism, signal, (element) => ({
			index: Math.floor(Math.random() * downstreamParallelism),
			element,
		}));
	}

	if (partitioner.kind === "global") {
		if (downstreamParallelism === 1) return [input];
		return exchangeRecords(input, downstreamParallelism, signal, (element) => ({
			index: 0,
			element,
		}));
	}

	if (partitioner.kind === "forward") {
		return exchangeRecords(input, downstreamParallelism, signal, (element) => {
			const producer = producerSubtaskFor(element, upstreamParallelism);
			if (producer.parallelism !== downstreamParallelism) {
				throw new Error(
					"Forward partitioning requires matching upstream and downstream parallelism",
				);
			}
			return { index: producer.subtaskIndex, element };
		});
	}

	if (partitioner.kind === "keyed") {
		validateKeyGroupParallelism(
			downstreamParallelism,
			partitioner.maxParallelism,
		);
		if (downstreamParallelism === 1) return [input];
		const partitionKey = createKeyPartitioner(
			downstreamParallelism,
			partitioner.maxParallelism,
		);
		return exchangeRecords(input, downstreamParallelism, signal, undefined, {
			selectKey: partitioner.selectKey,
			partitionKey,
			smallIntegerPartitions: partitionKey.smallIntegerPartitions,
		});
	}

	if (partitioner.kind === "rescale") {
		const nextByProducer = new Map<string, number>();
		return exchangeRecords(input, downstreamParallelism, signal, (element) => {
			const producer = producerSubtaskFor(element, upstreamParallelism);
			const producerKey = `${producer.operatorId}:${producer.subtaskIndex}`;
			const range = rescaleTargetRange(
				producer.subtaskIndex,
				producer.parallelism,
				downstreamParallelism,
			);
			const next = nextByProducer.get(producerKey) ?? 0;
			nextByProducer.set(producerKey, next + 1);
			return {
				index: range.start + (next % range.size),
				element,
			};
		});
	}

	return exchangeRecords(
		input,
		downstreamParallelism,
		signal,
		async (element) => {
			const key = await partitioner.selectKey(element.value);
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
			return { index, element };
		},
	);
}

function isStreamRecord<T>(
	element: StreamElement<T>,
): element is StreamRecord<T> {
	return !isStreamControlElement(element);
}

function producerSubtaskFor<T>(
	element: StreamRecord<T>,
	fallbackParallelism: number,
): ProducerSubtask {
	const producer = producerSubtaskOf(element);
	if (producer && producer.parallelism === fallbackParallelism) return producer;
	return {
		operatorId: -1,
		subtaskIndex: 0,
		parallelism: fallbackParallelism,
	};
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

export function keyedShuffle<T, K>(
	input: AsyncIterable<StreamElement<T>>,
	parallelism: number,
	keySelector: (value: T) => MaybePromise<K>,
	signal: AbortSignal,
	maxParallelism = parallelism,
	tagSingleSubtaskRecords = false,
): readonly AsyncIterable<StreamElement<T>>[] {
	validateKeyGroupParallelism(parallelism, maxParallelism);
	if (parallelism === 1) {
		if (!tagSingleSubtaskRecords) return [input];
		return [
			(async function* () {
				for await (const element of withAbort(input, signal)) {
					if (isStreamControlElement(element)) {
						yield element;
						continue;
					}
					const selected = keySelector(element.value);
					const key = isPromiseLike(selected) ? await selected : selected;
					yield withRoutedKey(element, key);
				}
			})(),
		];
	}
	const partitionKey = createKeyPartitioner(parallelism, maxParallelism);

	return exchangeRecords(input, parallelism, signal, (element) => {
		const selected = keySelector(element.value);
		const route = (key: K) => {
			return {
				index: partitionKey(key),
				element: withRoutedKey(element, key),
			};
		};
		return isPromiseLike(selected) ? selected.then(route) : route(selected);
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
): readonly AsyncIterable<StreamElement<T>>[] {
	validateKeyGroupParallelism(parallelism, maxParallelism);
	if (workerRuntime.workerCount === 1) {
		return keyedShuffle(
			input,
			parallelism,
			keySelector,
			signal,
			maxParallelism,
		);
	}
	return workerDistributeStreams(
		keyedShuffle(input, parallelism, keySelector, signal, maxParallelism),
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
				partitionedInputs.map(async (partition, subtaskIndex) => {
					const target = targetTasks[subtaskIndex]!;
					let batch: StreamElement<T>[] = [];
					const flushBatch = async (): Promise<void> => {
						if (batch.length === 0) return;
						const elements = batch;
						batch = [];
						await workerRuntime.exchange.sendBatch(
							exchangeId,
							0,
							target.workerIndex,
							target.subtaskIndex,
							elements,
						);
					};
					const inputIterator = withAbort(partition, producerController.signal)[
						Symbol.asyncIterator
					]();
					let inputCompleted = false;
					let nextInput = readWorkerExchangeInput(inputIterator);
					try {
						while (true) {
							producerController.signal.throwIfAborted();
							let event: WorkerExchangeInputEvent<T> | { kind: "flush" };
							if (batch.length === 0) {
								event = await nextInput;
							} else {
								let timer: ReturnType<typeof setTimeout> | undefined;
								const flushTimeout = new Promise<{ kind: "flush" }>(
									(resolve) => {
										timer = setTimeout(
											() => resolve({ kind: "flush" }),
											workerExchangeBatchFlushIntervalMs,
										);
									},
								);
								event = await Promise.race([nextInput, flushTimeout]);
								if (timer !== undefined) clearTimeout(timer);
							}
							if (event.kind === "flush") {
								await flushBatch();
								continue;
							}
							if (event.kind === "error") throw event.error;
							if (event.result.done) {
								inputCompleted = true;
								break;
							}
							nextInput = readWorkerExchangeInput(inputIterator);
							const element = event.result.value;
							producerController.signal.throwIfAborted();
							if (isStreamControlElement(element)) {
								await flushBatch();
								await workerRuntime.exchange.send(
									exchangeId,
									0,
									target.workerIndex,
									target.subtaskIndex,
									element,
								);
							} else {
								batch.push(element);
								if (batch.length === MAX_WORKER_EXCHANGE_BATCH_SIZE) {
									await flushBatch();
								}
							}
						}
					} finally {
						if (!inputCompleted) {
							closeAsyncIteratorWithoutWaiting(inputIterator);
						}
					}
					await flushBatch();
				}),
			);
		} catch (error) {
			failed = true;
			failure = error;
			producerController.abort(error);
		} finally {
			signal.removeEventListener("abort", abortProducer);
			await Promise.allSettled(
				targetTasks.map((target) => {
					const end = failed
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
							);
					return end;
				}),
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
): Promise<WorkerExchangeInputEvent<T>> {
	return Promise.resolve()
		.then(() => iterator.next())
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
	return exchangeRecords(input, parallelism, signal, (element) => {
		const index = nextIndex;
		nextIndex = (nextIndex + 1) % parallelism;
		return { index, element };
	});
}

function exchangeRecords<T>(
	input: AsyncIterable<StreamElement<T>>,
	parallelism: number,
	signal: AbortSignal,
	routeRecord:
		| ((element: StreamRecord<T>) => MaybePromise<
				| number
				| {
						readonly index: number;
						readonly element: StreamRecord<T>;
				  }
		  >)
		| undefined,
	keyedRoute?: {
		readonly selectKey: (value: T) => MaybePromise<unknown>;
		readonly partitionKey: (key: unknown) => number;
		readonly smallIntegerPartitions: Int32Array;
	},
): readonly AsyncIterable<StreamElement<T>>[] {
	const queues = Array.from(
		{ length: parallelism },
		() => new ExchangeQueue<StreamElement<T>>(exchangeQueueCapacity),
	);
	const producerController = new AbortController();
	const producerSignal = producerController.signal;
	let outputRecordsOnly = false;
	const abortProducer = () => {
		producerController.abort(signal.reason);
		for (const queue of queues) {
			queue.close(signal.reason, true);
		}
	};
	signal.addEventListener("abort", abortProducer, { once: true });
	if (signal.aborted) {
		abortProducer();
	}

	const producer = (async () => {
		let failure: unknown;
		let failed = false;
		try {
			const iterator = input[Symbol.asyncIterator]();
			const fastIterator = iterator as AsyncIterator<StreamElement<T>> &
				StreamFastNextIterator<StreamElement<T>>;
			const fastNext = fastIterator[STREAM_FAST_NEXT];
			const fastNextChecksAbort =
				fastIterator[STREAM_FAST_NEXT_CHECKS_ABORT] === true;
			let fastNextNoFallback =
				fastIterator[STREAM_FAST_NEXT_NO_FALLBACK] === true;
			outputRecordsOnly = keyedRoute !== undefined && fastNextNoFallback;
			let probeFastNextNoFallback = !fastNextNoFallback;
			let completed = false;
			try {
				while (true) {
					if (fastNextNoFallback && keyedRoute) {
						const fastReaders = fastIterator[STREAM_FAST_NEXT_READERS];
						if (fastReaders) {
							const readerCount = fastReaders.readers.length;
							const endedReaders = new Uint8Array(readerCount);
							let endedReaderCount = 0;
							let nextReader = fastReaders.nextIndex;
							let prefetchedCount = fastReaders.prefetchedCount;
							while (endedReaderCount < readerCount) {
								if (producerSignal.aborted) throw producerSignal.reason;
								let readerIndex = nextReader;
								let fastElement:
									| StreamElement<T>
									| typeof STREAM_FAST_NEXT_DONE
									| undefined;
								if (prefetchedCount > 0) {
									let foundPrefetched = false;
									for (let attempt = 0; attempt < readerCount; attempt += 1) {
										readerIndex = nextReader;
										nextReader = (readerIndex + 1) % readerCount;
										const prefetched = fastReaders.takePrefetched(readerIndex);
										if (prefetched !== undefined) {
											fastElement = prefetched;
											prefetchedCount -= 1;
											foundPrefetched = true;
											break;
										}
									}
									if (!foundPrefetched) {
										throw new Error(
											"A direct source reader lost a prefetched record",
										);
									}
								} else {
									while (endedReaders[nextReader]) {
										nextReader = (nextReader + 1) % readerCount;
									}
									readerIndex = nextReader;
									nextReader = (readerIndex + 1) % readerCount;
									fastElement = fastReaders.readers[readerIndex]!(
										producerSignal,
										true,
									);
								}
								if (fastElement === STREAM_FAST_NEXT_DONE) {
									endedReaders[readerIndex] = 1;
									endedReaderCount += 1;
									continue;
								}
								if (fastElement === undefined) {
									throw new Error(
										"A no-fallback source reader returned no record",
									);
								}
								const record = fastElement as StreamRecord<T>;
								const selected = keyedRoute.selectKey(record.value);
								let index: number;
								if (typeof selected === "number") {
									const smallIntegers = keyedRoute.smallIntegerPartitions;
									index =
										selected >= 0 &&
										selected < smallIntegers.length &&
										(selected | 0) === selected &&
										(selected !== 0 || !Object.is(selected, -0))
											? smallIntegers[selected]!
											: keyedRoute.partitionKey(selected);
								} else {
									const key = isPromiseLike(selected)
										? await selected
										: selected;
									index = keyedRoute.partitionKey(key);
								}
								const pushed = queues[index]!.push(record);
								if (pushed) await pushed;
							}
							completed = true;
							break;
						}
						while (true) {
							if (!fastNextChecksAbort && producerSignal.aborted) {
								throw producerSignal.reason;
							}
							const fastElement = fastNext!(producerSignal);
							if (fastElement === STREAM_FAST_NEXT_DONE) {
								completed = true;
								break;
							}
							const record = fastElement as StreamRecord<T>;
							const selected = keyedRoute.selectKey(record.value);
							let index: number;
							if (typeof selected === "number") {
								const smallIntegers = keyedRoute.smallIntegerPartitions;
								index =
									selected >= 0 &&
									selected < smallIntegers.length &&
									(selected | 0) === selected &&
									(selected !== 0 || !Object.is(selected, -0))
										? smallIntegers[selected]!
										: keyedRoute.partitionKey(selected);
							} else {
								const key = isPromiseLike(selected) ? await selected : selected;
								index = keyedRoute.partitionKey(key);
							}
							const pushed = queues[index]!.push(record);
							if (pushed) await pushed;
						}
						break;
					}
					if (!fastNextChecksAbort && producerSignal.aborted) {
						throw producerSignal.reason;
					}
					let element: StreamElement<T>;
					if (fastNextNoFallback) {
						const fastElement = fastNext!(producerController.signal);
						if (fastElement === STREAM_FAST_NEXT_DONE) {
							completed = true;
							break;
						}
						element = fastElement as StreamElement<T>;
					} else {
						let synchronousRead = true;
						const fastElement = fastNext?.(producerController.signal);
						if (probeFastNextNoFallback) {
							fastNextNoFallback =
								fastIterator[STREAM_FAST_NEXT_NO_FALLBACK] === true;
							outputRecordsOnly =
								keyedRoute !== undefined && fastNextNoFallback;
							probeFastNextNoFallback = false;
						}
						if (fastElement === STREAM_FAST_NEXT_DONE) {
							completed = true;
							break;
						}
						if (fastNextNoFallback) {
							element = fastElement as StreamElement<T>;
						} else if (fastElement !== undefined) {
							element = fastElement;
						} else {
							const next = readStreamIteratorNext(iterator);
							let result: IteratorResult<StreamElement<T>>;
							if (isPromiseLike(next)) {
								synchronousRead = false;
								result = isAbortSafeForRead(input)
									? await next
									: await awaitWithAbort(next, producerSignal);
							} else {
								result = next;
							}
							if (result.done) {
								completed = true;
								break;
							}
							element = result.value;
						}
						if (!synchronousRead && producerSignal.aborted) {
							throw producerSignal.reason;
						}
					}
					const elementKind = (
						element as StreamElement<T> & {
							readonly kind?: unknown;
						}
					).kind;
					if (elementKind === undefined) {
						let index: number;
						const record = element as StreamRecord<T>;
						let routedElement = record;
						if (keyedRoute) {
							const selected = keyedRoute.selectKey(record.value);
							if (typeof selected === "number") {
								index = keyedRoute.partitionKey(selected);
							} else {
								const key = isPromiseLike(selected) ? await selected : selected;
								index = keyedRoute.partitionKey(key);
							}
						} else {
							const selected = routeRecord!(record);
							const route = isPromiseLike(selected) ? await selected : selected;
							index = typeof route === "number" ? route : route.index;
							routedElement =
								typeof route === "number" ? record : route.element;
						}
						const pushed = queues[index]!.push(routedElement);
						if (pushed) await pushed;
					} else if (elementKind === "side-output") {
						await queues[0]?.push(element);
					} else {
						await Promise.all(queues.map((queue) => queue.push(element)));
					}
				}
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
			signal.removeEventListener("abort", abortProducer);
			for (const queue of queues) {
				queue.close(failure, false, failed);
			}
		}
		if (failed) {
			throw failure;
		}
	})();
	producer.catch(() => {});

	let returnedConsumers = 0;
	return queues.map((queue) =>
		markAbortSafe(
			{
				[Symbol.asyncIterator]() {
					const next = ():
						| IteratorResult<StreamElement<T>>
						| Promise<IteratorResult<StreamElement<T>>> => {
						const result = queue.next();
						const process = (
							ready: IteratorResult<StreamElement<T>>,
						): IteratorResult<StreamElement<T>> => ready;
						return isPromiseLike(result)
							? Promise.resolve(result).then(process)
							: process(result);
					};
					return asMaybeAsyncIterator({
						next,
						[STREAM_FAST_NEXT]: () => queue.fastNext(),
						get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
							return outputRecordsOnly;
						},
						return: async () => {
							queue.close(undefined, true);
							returnedConsumers += 1;
							if (returnedConsumers === queues.length) {
								producerController.abort(
									new Error("All keyed subtasks have stopped"),
								);
							}
							return { value: undefined, done: true } as IteratorResult<
								StreamElement<T>
							>;
						},
					});
				},
			},
			() => true,
		),
	);
}

export function readRoutedKey<T, K>(
	element: StreamRecord<T>,
): { readonly found: boolean; readonly key: K | undefined } {
	const routed = element as RoutedStreamRecord<T, K>;
	return routedKey in routed
		? { found: true, key: routed[routedKey] }
		: missingRoutedKey;
}

export function readRoutedKeyOr<T, K>(
	element: StreamRecord<T>,
	selector: ((value: T) => MaybePromise<K>) | undefined,
): MaybePromise<K | undefined> {
	const routed = element as RoutedStreamRecord<T, K>;
	return routedKey in routed ? routed[routedKey] : selector?.(element.value);
}

function withRoutedKey<T, K>(
	element: StreamRecord<T>,
	key: K,
): StreamRecord<T> {
	const routed = { ...element } as RoutedStreamRecord<T, K>;
	Object.defineProperty(routed, routedKey, { value: key });
	return routed;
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
			!Object.is(key, -0) &&
			Number.isInteger(key) &&
			key >= -0x8000_0000 &&
			key <= 0x7fff_ffff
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

function createKeyPartitioner(
	parallelism: number,
	maxParallelism: number,
): KeyPartitioner {
	const smallIntegerPartitions = new Int32Array(4_096);
	for (let integer = 0; integer < smallIntegerPartitions.length; integer += 1) {
		smallIntegerPartitions[integer] = keyPartitionForKey(
			integer,
			parallelism,
			maxParallelism,
		);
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
