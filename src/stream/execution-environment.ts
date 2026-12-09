import { randomUUID } from "node:crypto";
import { AsyncBroadcast } from "./async-broadcast.js";
import {
	DETACHED_CLEANUP_GRACE_MS,
	isAbortSafeForRead,
	markAbortSafe,
	mergeStreamElements,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	readStreamIteratorNext,
	runWithDetachedCleanups,
} from "./async-iterable.js";
import type { StreamFastNextIterator } from "./async-iterable.js";
import {
	DataStream,
	DataStreamSink,
	recordResultEnvironment,
} from "./data-stream.js";
import {
	asyncIterableSource,
	collectionSource,
	sequenceSource,
} from "./builtin-sources.js";
import {
	checkpointToSavepoint,
	executionGraphSignature,
	legacyExecutionGraphSignature,
	legacyFNVKeyGroupExecutionGraphSignature,
	migrateLegacyKeyedCheckpointSnapshot,
	restoreSavepointState,
	RunningSavepointRequests,
} from "./savepoint-runtime.js";
import { CheckpointCoordinator } from "./checkpoint-coordinator.js";
import type { CheckpointSink } from "./checkpoint-coordinator.js";
import {
	attachCheckpointTriggers,
	type CheckpointFailure,
	CheckpointTriggerCoordinator,
	validateCheckpointTriggerOptions,
} from "./checkpoint-triggers.js";
import {
	FileSavepointStorage,
	MemoryCheckpointStorage,
} from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import { StreamGraphBuilder } from "./graph.js";
import type {
	StreamExecutionPlan,
	StreamSinkRegistration,
	StreamNode,
	TransformNodeOptions,
	TwoInputTransformNodeOptions,
} from "./graph.js";
import {
	partitionStream,
	workerPartition,
	workerSubtaskIndices,
} from "./local-exchange.js";
import type { StreamEdgePartitioner } from "./local-exchange.js";
import type { StateBackend } from "./managed-state.js";
import { WatermarkAlignmentCoordinator } from "./watermark-alignment.js";
import { SourceReaderControlRouter } from "./source-reader-control.js";
import { WatermarkStrategy } from "./watermarks.js";
import {
	MetricReporterRuntime,
	validateMetricReporterOptions,
} from "./metric-reporter-runtime.js";
import {
	MetricRegistry,
	createOperatorIoMetrics,
	operatorMetricGroup,
	registerProcessMetrics,
	sinkMetricGroup,
	subtaskMetricGroup,
} from "./metrics.js";
import type {
	MetricGroupSnapshot,
	MetricReporterFactory,
	MetricReporterOptions,
} from "./metrics.js";
import type { MetricReporterRegistration } from "./metric-reporter-runtime.js";
import type { WorkerRuntimeContext } from "./worker-exchange.js";
import type {
	CheckpointableStreamSource,
	StreamElement,
	StreamRecord,
	SinkContext,
	SourceContext,
	StreamSink,
	StreamSinkFactory,
	StreamSource,
} from "./types.js";
import { isPromiseLike, isStreamSideOutput } from "./types.js";
import type {
	CheckpointOptions,
	StreamCheckpointSnapshot,
	StreamCheckpointStorage,
	StreamSavepointStorage,
} from "./checkpoint-storage.js";

export interface SinkExecutionResult {
	readonly id: number;
	readonly name: string;
	readonly value: unknown;
}

export interface StreamExecutionResult {
	readonly jobName: string;
	readonly executionId: string;
	readonly durationMs: number;
	readonly sinks: readonly SinkExecutionResult[];
	readonly metrics: readonly MetricGroupSnapshot[];
}

export interface StreamExecutionOptions {
	readonly signal?: AbortSignal;
	readonly workerRuntime?: WorkerRuntimeContext;
}

/**
 * How long an aborted attempt waits for its operators and sinks. Work still
 * running by then ignores its abort signal, and the attempt stops waiting for
 * it. Sources get the cleanup grace period to close, and the work that reads
 * them may wait that long, so this allows one second more.
 */
const STOP_GRACE_MS = DETACHED_CLEANUP_GRACE_MS + 1_000;

/** The latest read of one stream, to find the work a stuck attempt waits for. */
interface StreamReadProbe {
	/** The node whose output is read, or undefined for a broadcast copy. */
	readonly producer: number | undefined;
	latestRead: unknown;
}

/**
 * Records each read of `input` in `probe`. Readers get the iterator that
 * `input` opens, fast paths included, with only `next()` wrapped.
 */
function probeReads(
	input: AsyncIterable<StreamElement<unknown>>,
	probe: StreamReadProbe,
): AsyncIterable<StreamElement<unknown>> {
	const probed: AsyncIterable<StreamElement<unknown>> = {
		[Symbol.asyncIterator]() {
			const iterator = input[Symbol.asyncIterator]();
			const next = iterator.next;
			Reflect.set(iterator, "next", (...args: [] | [unknown]) => {
				const read = next.apply(iterator, args);
				probe.latestRead = read;
				return read;
			});
			return iterator;
		},
	};
	return markAbortSafe(probed, () => isAbortSafeForRead(input));
}

function readProbe(producer: number | undefined): StreamReadProbe {
	return { producer, latestRead: undefined };
}

/** Returns the values that are still pending promises after a macrotask. */
async function pendingPromises(
	values: Iterable<unknown>,
): Promise<ReadonlySet<unknown>> {
	const pending = new Set<unknown>();
	for (const value of values) {
		if (!isPromiseLike(value) || pending.has(value)) continue;
		pending.add(value);
		const settle = () => pending.delete(value);
		void Promise.resolve(value).then(settle, settle);
	}
	await new Promise((resolve) => setImmediate(resolve));
	return pending;
}

class FusedRecordStream implements AsyncIterable<StreamElement<unknown>> {
	/** The stages of each opened iterator, to tell which one is stuck. */
	readonly openedStages: (readonly FusedStage[])[] = [];

	constructor(
		readonly input: AsyncIterable<StreamElement<unknown>>,
		readonly stages: readonly StreamNode[],
		private readonly context: SourceContext,
	) {}

	[Symbol.asyncIterator](): FusedRecordIterator {
		const stages = this.stages.map((node) => fusedStage(node, this.context));
		this.openedStages.push(stages);
		return fusedRecordIterator(this.input[Symbol.asyncIterator](), stages);
	}
}

type FusedRecordIterator = AsyncIterator<StreamElement<unknown>> &
	StreamFastNextIterator<StreamElement<unknown>>;

/** One operator of a fused chain, with its context and I/O metrics. */
interface FusedStage {
	readonly node: StreamNode;
	readonly processElement: NonNullable<StreamNode["processElement"]>;
	readonly processElementInPlace?: StreamNode["processElementInPlace"];
	readonly processElementInPlaceSync: boolean;
	readonly context: SourceContext;
	readonly metrics: ReturnType<typeof createOperatorIoMetrics>;
	/** The latest asynchronous call into the operator. */
	pendingCall: unknown;
}

type FusedResult =
	| StreamElement<unknown>
	| undefined
	| PromiseLike<StreamElement<unknown> | undefined>;

type FusedTransform = (element: StreamElement<unknown>) => FusedResult;

function fusedStage(node: StreamNode, context: SourceContext): FusedStage {
	const operatorContext: SourceContext = {
		...context,
		...(node.maxParallelism !== undefined && {
			maxParallelism: node.maxParallelism,
		}),
		metricGroup: operatorMetricGroup(context.metricGroup, node.id, node.name),
	};
	return {
		node,
		processElement: node.processElement!,
		...(node.processElementInPlace && {
			processElementInPlace: node.processElementInPlace,
		}),
		processElementInPlaceSync: node.processElementInPlaceSync === true,
		context: operatorContext,
		metrics: createOperatorIoMetrics(
			subtaskMetricGroup(operatorContext.metricGroup, 0),
			1,
		),
		pendingCall: undefined,
	};
}

/**
 * Runs an element through the stages from `start` on. It stays synchronous
 * until a stage returns a promise.
 */
function processFusedStages(
	stages: readonly FusedStage[],
	element: StreamElement<unknown>,
	start: number,
): FusedResult {
	let current: StreamElement<unknown> | undefined = element;
	for (let index = start; index < stages.length; index += 1) {
		const stage = stages[index]!;
		if (current === undefined) return undefined;
		if ("kind" in current) stage.metrics.recordInput(current);
		else stage.metrics.recordRecordInput();
		if (stage.processElementInPlace && !("kind" in current)) {
			const record = current as StreamRecord<unknown>;
			const processed = stage.processElementInPlace(record, stage.context);
			if (stage.processElementInPlaceSync) {
				stage.metrics.recordRecordOutput();
				continue;
			}
			if (isPromiseLike(processed)) {
				stage.pendingCall = processed;
				return Promise.resolve(processed).then(() => {
					stage.metrics.recordRecordOutput();
					return processFusedStages(stages, record, index + 1);
				});
			}
			stage.metrics.recordRecordOutput();
			continue;
		}
		const processed = stage.processElement(current, stage.context);
		if (isPromiseLike(processed)) {
			stage.pendingCall = processed;
			return Promise.resolve(processed).then((next) => {
				if (next === undefined) return undefined;
				if ("kind" in next) stage.metrics.recordOutput(next);
				else stage.metrics.recordRecordOutput();
				return processFusedStages(stages, next, index + 1);
			});
		}
		current = processed;
		if (current === undefined) return undefined;
		if ("kind" in current) stage.metrics.recordOutput(current);
		else stage.metrics.recordRecordOutput();
	}
	return current;
}

function fusedTransform(
	stages: readonly FusedStage[],
	synchronousRecordStages: boolean,
): FusedTransform {
	const processFirst = stages[0]?.processElementInPlace;
	const processSecond = stages[1]?.processElementInPlace;
	if (
		stages.length === 2 &&
		!synchronousRecordStages &&
		processFirst &&
		processSecond
	) {
		return twoInPlaceStagesTransform(stages, processFirst, processSecond);
	}
	return (element) => processFusedStages(stages, element, 0);
}

/** A shortcut for the common chain of two stages that update records in place. */
function twoInPlaceStagesTransform(
	stages: readonly FusedStage[],
	processFirst: NonNullable<FusedStage["processElementInPlace"]>,
	processSecond: NonNullable<FusedStage["processElementInPlace"]>,
): FusedTransform {
	const first = stages[0]!;
	const second = stages[1]!;
	const finishSecond = (record: StreamRecord<unknown>): FusedResult => {
		second.metrics.recordRecordInput();
		const secondResult = processSecond(record, second.context);
		if (isPromiseLike(secondResult)) {
			second.pendingCall = secondResult;
			return Promise.resolve(secondResult).then(() => {
				second.metrics.recordRecordOutput();
				return record;
			});
		}
		second.metrics.recordRecordOutput();
		return record;
	};
	return (element) => {
		if ("kind" in element) return processFusedStages(stages, element, 0);
		const record = element as StreamRecord<unknown>;
		first.metrics.recordRecordInput();
		const firstResult = processFirst(record, first.context);
		if (isPromiseLike(firstResult)) {
			first.pendingCall = firstResult;
			return Promise.resolve(firstResult).then(() => {
				first.metrics.recordRecordOutput();
				return finishSecond(record);
			});
		}
		first.metrics.recordRecordOutput();
		return finishSecond(record);
	};
}

/** Runs a record through stages that all update records synchronously. */
function processRecordInPlaceSync(
	stages: readonly FusedStage[],
	record: StreamRecord<unknown>,
): void {
	if (stages.length === 2) {
		const first = stages[0]!;
		const second = stages[1]!;
		first.metrics.recordRecordInput();
		first.processElementInPlace!(record, first.context);
		first.metrics.recordRecordOutput();
		second.metrics.recordRecordInput();
		second.processElementInPlace!(record, second.context);
		second.metrics.recordRecordOutput();
		return;
	}
	for (const stage of stages) {
		stage.metrics.recordRecordInput();
		stage.processElementInPlace!(record, stage.context);
		stage.metrics.recordRecordOutput();
	}
}

function fusedDone(value?: unknown): IteratorResult<StreamElement<unknown>> {
	return { value: value as StreamElement<unknown> | undefined, done: true };
}

function fusedYield(
	value: StreamElement<unknown>,
): IteratorResult<StreamElement<unknown>> {
	return { value, done: false };
}

type FusedNextResult =
	| IteratorResult<StreamElement<unknown>>
	| Promise<IteratorResult<StreamElement<unknown>>>;

/**
 * Turns a transformed element into the result for `next()`: a dropped element
 * reads on, and an unchanged one reuses the upstream result.
 */
function fusedNextResult(
	processed: FusedResult,
	result: IteratorYieldResult<StreamElement<unknown>>,
	next: () => FusedNextResult,
	fail: (error: unknown) => Promise<IteratorResult<StreamElement<unknown>>>,
): FusedNextResult {
	if (isPromiseLike(processed)) {
		return Promise.resolve(processed).then(
			(value) =>
				value === undefined
					? next()
					: value === result.value
						? result
						: fusedYield(value),
			fail,
		);
	}
	if (processed === undefined) return next();
	return processed === result.value ? result : fusedYield(processed);
}

/**
 * Pulls elements from `upstream` and runs them through the fused stages. It
 * supports the fast synchronous read path when upstream does.
 */
function fusedRecordIterator(
	upstream: AsyncIterator<StreamElement<unknown>>,
	stages: readonly FusedStage[],
): FusedRecordIterator {
	const synchronousRecordStages =
		stages.length > 0 &&
		stages.every((stage) => stage.processElementInPlaceSync);
	const transform = fusedTransform(stages, synchronousRecordStages);
	const upstreamFastNext = (upstream as FusedRecordIterator)[STREAM_FAST_NEXT];
	const upstreamRecordsOnly = () =>
		(upstream as FusedRecordIterator)[STREAM_FAST_NEXT_RECORDS_ONLY] === true;
	let completed = false;
	let fastRecordsOnly = false;
	let pendingFastResult:
		| PromiseLike<StreamElement<unknown> | undefined>
		| undefined;
	let pendingFastInput: StreamElement<unknown> | undefined;
	const close = async (): Promise<void> => {
		try {
			await upstream.return?.();
		} catch {
			// Keep the original stream result.
		}
	};
	const fail = (
		error: unknown,
	): Promise<IteratorResult<StreamElement<unknown>>> => {
		completed = true;
		return close().then(() => {
			throw error;
		});
	};
	const consumeAsync = (
		result: IteratorResult<StreamElement<unknown>>,
	): FusedNextResult => {
		if (result.done) {
			completed = true;
			return fusedDone();
		}
		let processed: FusedResult;
		try {
			processed = transform(result.value);
		} catch (error) {
			return fail(error);
		}
		return fusedNextResult(processed, result, next, fail);
	};
	const next = (): FusedNextResult => {
		if (completed) return fusedDone();
		if (pendingFastResult) {
			const pending = pendingFastResult;
			const input = pendingFastInput;
			pendingFastResult = undefined;
			pendingFastInput = undefined;
			return Promise.resolve(pending).then(
				(value) =>
					value === undefined
						? next()
						: fusedYield(value === input ? input! : value),
				fail,
			);
		}
		try {
			while (true) {
				const result = readStreamIteratorNext(upstream);
				if (isPromiseLike(result)) {
					return Promise.resolve(result).then(consumeAsync, fail);
				}
				if (result.done) {
					completed = true;
					return fusedDone();
				}
				let processed: FusedResult;
				try {
					processed = transform(result.value);
				} catch (error) {
					return fail(error);
				}
				if (processed === undefined) continue;
				return fusedNextResult(processed, result, next, fail);
			}
		} catch (error) {
			return fail(error);
		}
	};
	const fastNext = (signal?: AbortSignal) => {
		if (completed) return STREAM_FAST_NEXT_DONE;
		if (pendingFastResult || !upstreamFastNext) return undefined;
		try {
			while (true) {
				const element = upstreamFastNext(signal);
				if (element === STREAM_FAST_NEXT_DONE) {
					completed = true;
					return STREAM_FAST_NEXT_DONE;
				}
				if (element === undefined) return undefined;
				if (!fastRecordsOnly && upstreamRecordsOnly()) {
					fastRecordsOnly = true;
				}
				if (fastRecordsOnly && synchronousRecordStages) {
					const record = element as StreamRecord<unknown>;
					processRecordInPlaceSync(stages, record);
					return record;
				}
				const processed = transform(element);
				if (isPromiseLike(processed)) {
					pendingFastInput = element;
					pendingFastResult = Promise.resolve(processed);
					void Promise.resolve(pendingFastResult).catch(() => {});
					return undefined;
				}
				if (processed !== undefined) return processed;
			}
		} catch (error) {
			void fail(error).catch(() => {});
			throw error;
		}
	};
	const finish = async (): Promise<void> => {
		if (!completed) {
			completed = true;
			await close();
		}
	};
	return {
		next: next as AsyncIterator<StreamElement<unknown>>["next"],
		get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
			return (
				stages.every((stage) => stage.processElementInPlace !== undefined) &&
				upstreamRecordsOnly()
			);
		},
		[STREAM_FAST_NEXT]: fastNext,
		async return(value?: unknown) {
			await finish();
			return fusedDone(value);
		},
		async throw(error?: unknown) {
			await finish();
			throw error;
		},
	};
}

export interface SavepointRestoreOptions {
	readonly allowNonRestoredState?: boolean;
}

export class RunningStreamJob {
	constructor(
		readonly completion: Promise<StreamExecutionResult>,
		private readonly cancellation: AbortController,
		private readonly savepointRequests: {
			trigger(path: string): Promise<string>;
		},
	) {}

	cancel(reason: unknown = new Error("Stream execution cancelled")): void {
		this.cancellation.abort(reason);
	}

	triggerSavepoint(path: string): Promise<string> {
		return this.savepointRequests.trigger(path);
	}
}

export interface FixedDelayRestartStrategyOptions {
	readonly maxAttempts: number;
	readonly delayMs: number;
}

export class StreamExecutionEnvironment {
	private readonly graph = new StreamGraphBuilder();
	private readonly defaultCheckpointStorage = new MemoryCheckpointStorage();
	private savepointStorage: StreamSavepointStorage = new FileSavepointStorage();
	private stateBackend: StateBackend | undefined;
	private checkpointOptions: CheckpointOptions | undefined;
	private autoWatermarkIntervalMs = 200;
	private savepointToRestore:
		| {
				readonly path: string;
				readonly allowNonRestoredState: boolean;
		  }
		| undefined;
	private readonly metricReporterRegistrations: MetricReporterRegistration[] =
		[];
	private restartStrategy: FixedDelayRestartStrategyOptions | undefined;
	private executionNumber = 0;
	private executing = false;

	get checkpointIntervalMs(): number | undefined {
		return this.checkpointOptions?.intervalMs;
	}

	static getExecutionEnvironment(): StreamExecutionEnvironment {
		return new StreamExecutionEnvironment();
	}

	fromCollection<T>(
		values: Iterable<T>,
		name = "Collection Source",
	): DataStream<T> {
		return this.fromSource(collectionSource(values), name);
	}

	fromElements<T>(...values: readonly T[]): DataStream<T> {
		return this.fromCollection(values, "Elements Source");
	}

	/** Create a bounded inclusive sequence source over signed 64-bit bigint values. */
	fromSequence(from: bigint, to: bigint): DataStream<bigint> {
		return this.fromSource(sequenceSource(from, to), "Sequence Source");
	}

	fromSource<T>(source: StreamSource<T>, name?: string): DataStream<T>;
	fromSource<T>(
		source: StreamSource<T>,
		strategy: WatermarkStrategy<T>,
		name?: string,
	): DataStream<T>;
	fromSource<T>(
		source: StreamSource<T>,
		strategyOrName: WatermarkStrategy<T> | string = "Source",
		name = "Source",
	): DataStream<T> {
		const strategy =
			strategyOrName instanceof WatermarkStrategy ? strategyOrName : undefined;
		const sourceName =
			strategyOrName instanceof WatermarkStrategy ? name : strategyOrName;
		const sourceNodeId = this.graph.addSource(sourceName, source);
		const sourceStream = this.stream<T>(
			sourceNodeId,
			strategy ? [sourceNodeId] : [],
		);
		if (!strategy) return sourceStream;
		const operatorName = `${sourceName} Timestamps and Watermarks`;
		const assigner = strategy.timestampAssigner;
		if (assigner) {
			return sourceStream.assignTimestampsAndWatermarks(
				(event, previousTimestamp) => assigner(event, previousTimestamp),
				strategy,
				operatorName,
			);
		}
		// Without an assigner, records keep the timestamps their source set.
		return strategy.kind === "none"
			? sourceStream
			: sourceStream.withWatermarks(strategy, `${operatorName} Generator`);
	}

	fromCheckpointableSource<T>(
		source: CheckpointableStreamSource<T>,
		name = "Checkpointable Source",
	): DataStream<T> {
		return this.fromSource(source, name);
	}

	fromAsyncIterable<T>(
		source: AsyncIterable<T> | ((context: SourceContext) => AsyncIterable<T>),
		name = "Async Iterable Source",
	): DataStream<T> {
		const create =
			typeof source === "function" ? source : asyncIterableSource(source);
		return this.fromSource(create, name);
	}

	stream<T>(
		nodeId: number,
		parallelismTargets: readonly number[] = [],
	): DataStream<T> {
		return new DataStream<T>(this, nodeId, undefined, parallelismTargets);
	}

	addTransform<T, U>(
		inputId: number,
		name: string,
		transform: (
			input: AsyncIterable<StreamElement<T>>,
			context: SourceContext,
		) => AsyncIterable<StreamElement<U>>,
		options?: TransformNodeOptions<T, U>,
	): number {
		return this.graph.addTransform(inputId, name, transform, options);
	}

	addTwoInputTransform<T1, T2, U>(
		inputIds: readonly [number, number],
		name: string,
		transform: (
			inputs: readonly [
				AsyncIterable<StreamElement<T1>>,
				AsyncIterable<StreamElement<T2>>,
			],
			context: SourceContext,
		) => AsyncIterable<StreamElement<U>>,
		options?: TwoInputTransformNodeOptions,
	): number {
		return this.graph.addTwoInputTransform(inputIds, name, transform, options);
	}

	setNodeParallelism(nodeId: number, parallelism: number): void {
		this.graph.setParallelism(nodeId, parallelism);
	}

	setNodeMaxParallelism(nodeId: number, maxParallelism: number): void {
		this.graph.setMaxParallelism(nodeId, maxParallelism);
	}

	markNodeKeyedStateful(nodeId: number): void {
		this.graph.markNodeKeyedStateful(nodeId);
	}

	setSinkParallelism(sinkId: number, parallelism: number): void {
		this.graph.setSinkParallelism(sinkId, parallelism);
	}

	setNodeUid(nodeId: number, uid: string): void {
		this.graph.setUid(nodeId, uid);
	}

	addUnion(inputIds: readonly number[], name: string): number {
		return this.graph.addUnion(inputIds, name);
	}

	registerSink<T, TValue>(
		nodeId: number,
		sink: StreamSink<T, unknown> | StreamSinkFactory<T, unknown>,
		name: string,
		inputPartitioner?: StreamEdgePartitioner,
	): DataStreamSink<T, TValue> {
		const id = this.graph.addSink(nodeId, sink, name, inputPartitioner);
		return new DataStreamSink<T, TValue>(id, nodeId, name, this);
	}

	executionPlan(): StreamExecutionPlan {
		return this.graph.executionPlan();
	}

	setAutoWatermarkInterval(intervalMs: number): this {
		if (
			!Number.isSafeInteger(intervalMs) ||
			intervalMs < 0 ||
			intervalMs > 2_147_483_647
		) {
			throw new RangeError(
				"Auto watermark interval must be an integer from 0 to 2147483647",
			);
		}
		this.autoWatermarkIntervalMs = intervalMs;
		return this;
	}

	getAutoWatermarkInterval(): number {
		return this.autoWatermarkIntervalMs;
	}

	enableCheckpointing(
		intervalMs: number,
		options?: Pick<CheckpointOptions, "storage">,
	): this;
	enableCheckpointing(options: CheckpointOptions): this;
	enableCheckpointing(
		optionsOrIntervalMs: CheckpointOptions | number,
		settings: Pick<CheckpointOptions, "storage"> = {},
	): this {
		const requestedOptions =
			typeof optionsOrIntervalMs === "number"
				? { intervalMs: optionsOrIntervalMs, ...settings }
				: optionsOrIntervalMs;
		const options = { ...this.checkpointOptions, ...requestedOptions };
		if (
			!Number.isSafeInteger(options.intervalMs) ||
			options.intervalMs < 1 ||
			options.intervalMs > 2_147_483_647
		) {
			throw new RangeError(
				"Checkpoint intervalMs must be an integer from 1 to 2147483647",
			);
		}
		validateCheckpointTriggerOptions(options);
		this.checkpointOptions = options;
		return this;
	}

	setCheckpointStorage(storage: StreamCheckpointStorage): this {
		this.checkpointOptions = {
			...this.checkpointOptions,
			intervalMs: this.checkpointOptions?.intervalMs ?? 1_000,
			storage,
		};
		return this;
	}

	setStateBackend(stateBackend: StateBackend): this {
		if (this.executing) {
			throw new Error("Cannot configure state storage while a job is running");
		}
		this.stateBackend = stateBackend;
		return this;
	}

	setSavepointStorage(storage: StreamSavepointStorage): this {
		this.savepointStorage = storage;
		return this;
	}

	addMetricReporter(
		factory: MetricReporterFactory,
		options: MetricReporterOptions = {},
	): this {
		if (typeof factory !== "function") {
			throw new TypeError("Metric reporter factory must be a function");
		}
		validateMetricReporterOptions(options);
		this.metricReporterRegistrations.push({
			factory,
			options: { ...options },
		});
		return this;
	}

	restoreFromSavepoint(
		path: string,
		options: SavepointRestoreOptions = {},
	): this {
		if (this.executing) {
			throw new Error(
				"Cannot configure savepoint restore while a job is running",
			);
		}
		if (!path.trim()) {
			throw new TypeError("Savepoint path must not be empty");
		}
		this.savepointToRestore = {
			path,
			allowNonRestoredState: options.allowNonRestoredState ?? false,
		};
		return this;
	}

	async createSavepoint(
		path: string,
		jobName = "typescript-flink-job",
	): Promise<string> {
		if (this.executing) {
			throw new Error("Create a savepoint from a running job handle");
		}
		const checkpointStorage =
			this.checkpointOptions?.storage ?? this.defaultCheckpointStorage;
		const snapshot = await checkpointStorage.load(jobName);
		if (!snapshot) {
			throw new Error(`Job ${jobName} has no completed checkpoint to save`);
		}
		if (snapshot.pendingSinkCommits.size !== 0) {
			throw new Error(
				`Checkpoint ${snapshot.checkpointId} still has pending sink commits`,
			);
		}
		const graph = this.graph.executionGraph();
		const savepoint = checkpointToSavepoint(snapshot, graph);
		await this.savepointStorage.save(path, savepoint);
		return path;
	}

	setRestartStrategy(options: FixedDelayRestartStrategyOptions): this {
		if (!Number.isSafeInteger(options.maxAttempts) || options.maxAttempts < 0) {
			throw new RangeError(
				"Restart maxAttempts must be a non-negative safe integer",
			);
		}
		if (
			!Number.isSafeInteger(options.delayMs) ||
			options.delayMs < 0 ||
			options.delayMs > 2_147_483_647
		) {
			throw new RangeError(
				"Restart delayMs must be an integer from 0 to 2147483647",
			);
		}
		this.restartStrategy = { ...options };
		return this;
	}

	async execute(
		jobName = "typescript-flink-job",
		options: StreamExecutionOptions = {},
	): Promise<StreamExecutionResult> {
		return this.runExecution(jobName, options);
	}

	submit(
		jobName = "typescript-flink-job",
		options: StreamExecutionOptions = {},
	): RunningStreamJob {
		if (this.executing) {
			throw new Error("This execution environment is already running a job");
		}
		const graph = this.graph.executionGraph();
		const cancellation = new AbortController();
		const signal = options.signal
			? AbortSignal.any([options.signal, cancellation.signal])
			: cancellation.signal;
		const savepointRequests = new RunningSavepointRequests(
			this.savepointStorage,
			graph,
			this.checkpointOptions !== undefined,
		);
		const completion = this.runExecution(
			jobName,
			{ ...options, signal },
			savepointRequests,
		);
		return new RunningStreamJob(completion, cancellation, savepointRequests);
	}

	private async runExecution(
		jobName: string,
		options: StreamExecutionOptions,
		savepointRequests?: RunningSavepointRequests,
	): Promise<StreamExecutionResult> {
		if (this.executing) {
			throw new Error("This execution environment is already running a job");
		}
		if (options.workerRuntime) {
			validateWorkerRuntime(options.workerRuntime);
		}
		options.signal?.throwIfAborted();
		const graph = this.graph.executionGraph();
		let graphSignature = executionGraphSignature(graph);
		const metricReporterRegistrations = this.metricReporterRegistrations.map(
			(registration) => ({
				factory: registration.factory,
				options: { ...registration.options },
			}),
		);
		this.executing = true;
		const started = performance.now();
		const executionId =
			`${jobName}-${++this.executionNumber}` +
			(options.workerRuntime && options.workerRuntime.workerCount > 1
				? `-worker-${options.workerRuntime.workerIndex}`
				: "");
		const storageExecutionId = `${executionId}-${randomUUID()}`;
		const checkpointOptions = this.checkpointOptions;
		const restartStrategy = this.restartStrategy;
		try {
			const distributedWorkers =
				options.workerRuntime && options.workerRuntime.workerCount > 1;
			if (
				this.savepointToRestore &&
				(!distributedWorkers || options.workerRuntime?.workerIndex === 0)
			) {
				graphSignature = await this.restoreSavepoint(
					this.savepointToRestore,
					graph,
					jobName,
					executionId,
					checkpointOptions,
					options.signal,
				);
			}
			let restartAttempts = 0;
			while (true) {
				try {
					// Waiting for upstream cleanup also keeps a restart from
					// overlapping the previous attempt's sources.
					const result = await runWithDetachedCleanups(() =>
						this.executeAttempt(
							graph,
							graphSignature,
							jobName,
							executionId,
							storageExecutionId,
							started,
							checkpointOptions,
							options.signal,
							savepointRequests,
							metricReporterRegistrations,
							options.workerRuntime,
						),
					);
					return recordResultEnvironment(result, this);
				} catch (error) {
					if (options.signal?.aborted) {
						throw error;
					}
					if (distributedWorkers) {
						// A worker cannot rerun its share of the graph alone: its
						// exchanges with the other workers are already consumed.
						throw workerGroupExecutionFailure(error, restartStrategy);
					}
					if (
						!restartStrategy ||
						restartAttempts >= restartStrategy.maxAttempts
					) {
						throw error;
					}
					restartAttempts += 1;
					if (restartStrategy.delayMs > 0) {
						await waitForRetry(restartStrategy.delayMs, options.signal);
					}
				}
			}
		} finally {
			try {
				savepointRequests?.close(
					new Error("The job ended before another checkpoint completed"),
				);
			} finally {
				try {
					this.stateBackend?.cleanupExecution?.(
						executionId,
						storageExecutionId,
					);
				} finally {
					this.executing = false;
				}
			}
		}
	}

	/**
	 * Restores a savepoint into the checkpoint storage, so the first attempt
	 * starts from it, and returns the graph signature after the restore.
	 */
	private async restoreSavepoint(
		savepoint: {
			readonly path: string;
			readonly allowNonRestoredState: boolean;
		},
		graph: ExecutionGraph,
		jobName: string,
		executionId: string,
		checkpointOptions: CheckpointOptions | undefined,
		signal: AbortSignal | undefined,
	): Promise<string> {
		if (!checkpointOptions) {
			throw new Error("Enable checkpointing before restoring a savepoint");
		}
		const { path, allowNonRestoredState } = savepoint;
		const saved = await this.savepointStorage.load(path);
		if (!saved) {
			throw new Error(`Savepoint ${path} does not exist`);
		}
		const states = await restoreSavepointState(
			saved,
			graph,
			allowNonRestoredState,
			{
				executionId,
				jobName,
				signal: signal ?? new AbortController().signal,
				restoredState: new Map(),
				restoredCheckpointId: saved.checkpointId,
				checkpointingEnabled: true,
				checkpointIntervalMs: checkpointOptions.intervalMs,
			},
			this.graph,
		);
		const graphSignature = executionGraphSignature(graph);
		const checkpointStorage =
			checkpointOptions.storage ?? this.defaultCheckpointStorage;
		await checkpointStorage.save({
			jobName,
			graphSignature,
			checkpointId: saved.checkpointId,
			states,
			pendingSinkCommits: new Map(),
		});
		this.savepointToRestore = undefined;
		return graphSignature;
	}

	private async executeAttempt(
		graph: ExecutionGraph,
		graphSignature: string,
		jobName: string,
		executionId: string,
		storageExecutionId: string,
		started: number,
		checkpointOptions: CheckpointOptions | undefined,
		executionSignal?: AbortSignal,
		savepointRequests?: RunningSavepointRequests,
		metricReporterRegistrations: readonly MetricReporterRegistration[] = [],
		workerRuntime?: WorkerRuntimeContext,
	): Promise<StreamExecutionResult> {
		return new ExecutionAttempt({
			graph,
			graphSignature,
			jobName,
			executionId,
			storageExecutionId,
			started,
			checkpointOptions,
			checkpointStorage:
				checkpointOptions?.storage ?? this.defaultCheckpointStorage,
			stateBackend: this.stateBackend,
			autoWatermarkIntervalMs: () => this.autoWatermarkIntervalMs,
			executionSignal,
			savepointRequests,
			metricReporterRegistrations,
			workerRuntime,
		}).run();
	}
}

type ExecutionGraph = ReturnType<StreamGraphBuilder["executionGraph"]>;

type AttemptStream =
	| AsyncIterable<StreamElement<unknown>>
	| AsyncBroadcast<StreamElement<unknown>>;

/** What one execution attempt needs from its environment and job. */
interface ExecutionAttemptSettings {
	readonly graph: ExecutionGraph;
	readonly graphSignature: string;
	readonly jobName: string;
	readonly executionId: string;
	readonly storageExecutionId: string;
	readonly started: number;
	readonly checkpointOptions: CheckpointOptions | undefined;
	readonly checkpointStorage: StreamCheckpointStorage;
	readonly stateBackend: StateBackend | undefined;
	readonly autoWatermarkIntervalMs: () => number;
	readonly executionSignal: AbortSignal | undefined;
	readonly savepointRequests: RunningSavepointRequests | undefined;
	readonly metricReporterRegistrations: readonly MetricReporterRegistration[];
	readonly workerRuntime: WorkerRuntimeContext | undefined;
}

/** The checkpoint, metric, and sink runtime an attempt sets up before it runs. */
interface AttemptRuntime {
	readonly checkpointSnapshot: StreamCheckpointSnapshot | undefined;
	readonly restoredState: Map<string, unknown>;
	readonly metricRegistry: MetricRegistry;
	readonly metricReporterRuntime: MetricReporterRuntime;
	readonly checkpointTriggers: CheckpointTriggerCoordinator | undefined;
	readonly watermarkAlignment: WatermarkAlignmentCoordinator | undefined;
	readonly alignsWatermarks: boolean;
	readonly sourceContext: SourceContext;
	readonly groupCheckpointSinks:
		| readonly WorkerGroupCheckpointSinkEntry[]
		| undefined;
	readonly checkpointSinks: readonly CheckpointSink[];
	readonly coordinator: CheckpointCoordinator | undefined;
	readonly sinkContexts: Map<number, SinkContext>;
}

/**
 * Runs the graph once: it restores the latest checkpoint, wires sources,
 * operators, and sinks, runs the sinks to completion, and tears down.
 */
class ExecutionAttempt {
	private readonly controller = new AbortController();
	/** The worker runtime when this attempt runs in a group of workers. */
	private readonly workerGroup: WorkerRuntimeContext | undefined;
	/** Whether this process coordinates checkpoints: worker 0 or a local run. */
	private readonly leadsCheckpoints: boolean;
	private primaryFailure: unknown;
	/** Set once the attempt has created its checkpoint coordinator. */
	private checkpointCoordinator: CheckpointCoordinator | undefined;
	private hasPrimaryFailure = false;
	// What the attempt tracks to name an operator or sink that does not stop.
	/** The reads each node makes; a fused chain shares the reads of its input. */
	private readonly inputReads = new Map<number, readonly StreamReadProbe[]>();
	/** Reads of node outputs, which show that a reader waits for the node. */
	private readonly outputReads: StreamReadProbe[] = [];
	private readonly fusedStreams = new Map<number, FusedRecordStream>();
	private readonly sinkRuns = new Map<
		StreamSinkRegistration,
		{ readonly task: Promise<unknown>; readonly input: StreamReadProbe }
	>();
	/** The sink whose setup the attempt awaits before the sinks run. */
	private openingSink: StreamSinkRegistration | undefined;

	constructor(private readonly settings: ExecutionAttemptSettings) {
		const { workerRuntime } = settings;
		this.workerGroup =
			workerRuntime !== undefined && workerRuntime.workerCount > 1
				? workerRuntime
				: undefined;
		this.leadsCheckpoints =
			this.workerGroup === undefined || this.workerGroup.workerIndex === 0;
	}

	private readonly abortExecution = () => {
		this.controller.abort(this.settings.executionSignal!.reason);
	};

	async run(): Promise<StreamExecutionResult> {
		const { graph, executionSignal } = this.settings;
		executionSignal?.throwIfAborted();
		const runtime = await this.prepare();
		executionSignal?.addEventListener("abort", this.abortExecution, {
			once: true,
		});
		if (executionSignal?.aborted) {
			this.abortExecution();
		}
		let executionResult: StreamExecutionResult | undefined;
		try {
			this.controller.signal.throwIfAborted();
			const settled = await this.untilStoppedAfterAbort(
				this.runSinks(runtime, graph),
			);
			executionResult = await this.finish(runtime, settled);
		} catch (error) {
			this.primaryFailure = error;
			this.hasPrimaryFailure = true;
		} finally {
			await this.teardown(runtime);
		}
		if (this.hasPrimaryFailure) throw this.primaryFailure;
		return executionResult!;
	}

	/** Opens the sinks, wires the graph, and runs every sink to the end. */
	private async runSinks(
		runtime: AttemptRuntime,
		graph: ExecutionGraph,
	): Promise<PromiseSettledResult<SinkExecutionResult | undefined>[]> {
		await this.restoreSinks(runtime);
		const streams = this.wireStreams(runtime.sourceContext);
		await runtime.metricReporterRuntime.start();
		if (this.leadsCheckpoints) {
			runtime.checkpointTriggers?.start();
		}
		return Promise.allSettled(
			graph.sinks.map((sink) => {
				const stream = streams.get(sink.nodeId);
				const input = readProbe(
					stream instanceof AsyncBroadcast ? undefined : sink.nodeId,
				);
				const task = this.runSink(runtime, sink, streams, input);
				this.sinkRuns.set(sink, { task, input });
				return task;
			}),
		);
	}

	/** Lets a stuck attempt tell whether the reader of `stream` waits for it. */
	private probe(
		stream: AsyncIterable<StreamElement<unknown>>,
		probe: StreamReadProbe,
	): AsyncIterable<StreamElement<unknown>> {
		if (probe.producer !== undefined) this.outputReads.push(probe);
		return probeReads(stream, probe);
	}

	/**
	 * Waits for `work`, but for no longer than the stop grace period once the
	 * attempt aborts. An operator or sink that ignores its abort signal would
	 * otherwise block a restart or cancellation forever. The abandoned work
	 * keeps running, and its failure is still observed.
	 */
	private async untilStoppedAfterAbort<T>(work: Promise<T>): Promise<T> {
		const { signal } = this.controller;
		let timer: ReturnType<typeof setTimeout> | undefined;
		const abandoned = Symbol("abandoned");
		const startGrace = () => {
			timer = setTimeout(() => expire(abandoned), STOP_GRACE_MS);
		};
		let expire!: (value: typeof abandoned) => void;
		const expired = new Promise<typeof abandoned>((resolve) => {
			expire = resolve;
		});
		if (signal.aborted) startGrace();
		else signal.addEventListener("abort", startGrace, { once: true });
		let outcome: T | typeof abandoned;
		try {
			outcome = await Promise.race([work, expired]);
		} finally {
			clearTimeout(timer);
			signal.removeEventListener("abort", startGrace);
		}
		if (outcome !== abandoned) return outcome as T;
		work.catch(() => {});
		const stuck = await this.describeStuckWork();
		throw new Error(
			`The job stopped waiting for ${stuck}, which did not stop within ` +
				`${STOP_GRACE_MS} ms after the job was aborted. Operators and ` +
				"sinks must return when their abort signal fires.",
			{ cause: signal.reason },
		);
	}

	/**
	 * Names the operators and sinks that a stuck attempt still waits for. A
	 * node is stuck when a reader waits for its output while it waits for
	 * none of its inputs; a sink is stuck when it runs without waiting for
	 * its input.
	 */
	private async describeStuckWork(): Promise<string> {
		const stages = [...this.fusedStreams.values()].flatMap((stream) =>
			stream.openedStages.flat(),
		);
		const pending = await pendingPromises([
			...this.outputReads.map((probe) => probe.latestRead),
			...[...this.inputReads.values()].flat().map((probe) => probe.latestRead),
			...[...this.sinkRuns.values()].flatMap(({ task, input }) => [
				task,
				input.latestRead,
			]),
			...stages.map((stage) => stage.pendingCall),
		]);
		const waits = (probe: StreamReadProbe) => pending.has(probe.latestRead);
		const stuck = new Set<string>();
		if (this.openingSink) stuck.add(`sink "${this.openingSink.name}"`);
		for (const node of this.settings.graph.nodes) {
			const awaited = this.outputReads.some(
				(probe) => probe.producer === node.id && waits(probe),
			);
			if (!awaited || this.inputReads.get(node.id)?.some(waits)) continue;
			const fused = this.fusedStreams.get(node.id);
			if (!fused) {
				const kind = node.parents.length === 0 ? "source" : "operator";
				stuck.add(`${kind} "${node.name}"`);
				continue;
			}
			const calls = fused.openedStages
				.flat()
				.filter((stage) => pending.has(stage.pendingCall));
			// A chain that waits on no call of its own names all its operators.
			const culprits =
				calls.length > 0 ? calls.map(({ node }) => node) : fused.stages;
			for (const culprit of culprits) stuck.add(`operator "${culprit.name}"`);
		}
		for (const [sink, { task, input }] of this.sinkRuns) {
			if (pending.has(task) && !waits(input)) stuck.add(`sink "${sink.name}"`);
		}
		if (stuck.size === 0) return "an operator or sink";
		return new Intl.ListFormat("en", { type: "conjunction" }).format(stuck);
	}

	/** Restores checkpoint state and builds the runtime the sinks run in. */
	private async prepare(): Promise<AttemptRuntime> {
		const { graph, jobName, executionId, workerRuntime } = this.settings;
		const checkpointSnapshot = await this.loadCheckpointSnapshot();
		this.settings.executionSignal?.throwIfAborted();
		const restoredState = cloneCheckpointState(
			new Map(checkpointSnapshot?.states),
		);
		const metricRegistry = new MetricRegistry();
		registerProcessMetrics(metricRegistry.rootGroup.addGroup("process"));
		const metricReporterRuntime = new MetricReporterRuntime(
			metricRegistry,
			this.settings.metricReporterRegistrations,
			{ jobName, executionId },
		);
		const checkpointTriggers = await this.createCheckpointTriggers(
			checkpointSnapshot,
			metricRegistry,
		);
		const alignment = this.createWatermarkAlignment();
		const sourceContext = this.createSourceContext(
			restoredState,
			metricRegistry,
			new SourceReaderControlRouter(workerRuntime),
			alignment.runtime,
			checkpointSnapshot,
		);
		if (checkpointTriggers) {
			attachCheckpointTriggers(sourceContext, checkpointTriggers);
		}
		const groupCheckpointSinks =
			this.settings.checkpointOptions && this.workerGroup?.workerIndex === 0
				? createWorkerGroupCheckpointSinks(graph.sinks, this.workerGroup)
				: undefined;
		const checkpointSinks = groupCheckpointSinks
			? groupCheckpointSinks.map(({ checkpointSink }) => checkpointSink)
			: graph.sinks;
		const coordinator = this.createCheckpointCoordinator(
			checkpointSinks,
			checkpointSnapshot,
			checkpointTriggers,
		);
		this.checkpointCoordinator = coordinator;
		const sinkContexts = this.createSinkContexts(
			sourceContext,
			metricRegistry,
			coordinator,
		);
		if (this.workerGroup && coordinator && groupCheckpointSinks) {
			registerWorkerGroupSinkHandlers(
				this.workerGroup,
				coordinator,
				groupCheckpointSinks,
				sinkContexts,
			);
		}
		return {
			checkpointSnapshot,
			restoredState,
			metricRegistry,
			metricReporterRuntime,
			checkpointTriggers,
			watermarkAlignment: alignment.coordinator,
			alignsWatermarks: alignment.enabled,
			sourceContext,
			groupCheckpointSinks,
			checkpointSinks,
			coordinator,
			sinkContexts,
		};
	}

	/**
	 * Loads the latest checkpoint, migrates a legacy one, and shares it with
	 * the other workers of a group.
	 */
	private async loadCheckpointSnapshot(): Promise<
		StreamCheckpointSnapshot | undefined
	> {
		const { graph, graphSignature, jobName, executionId, checkpointOptions } =
			this.settings;
		const workerGroup = this.workerGroup;
		let checkpointSnapshot: StreamCheckpointSnapshot | undefined;
		if (checkpointOptions) {
			if (workerGroup && workerGroup.workerIndex !== 0) {
				checkpointSnapshot = await workerGroup.checkpoints.waitForSnapshot(
					this.settings.executionSignal,
				);
			} else {
				checkpointSnapshot =
					await this.settings.checkpointStorage.load(jobName);
			}
		}
		if (checkpointSnapshot) {
			const hasLegacyModuloHash =
				checkpointSnapshot.graphSignature ===
				legacyExecutionGraphSignature(graph);
			const hasLegacyFNVKeyGroups =
				checkpointSnapshot.graphSignature ===
				legacyFNVKeyGroupExecutionGraphSignature(graph);
			if (hasLegacyModuloHash || hasLegacyFNVKeyGroups) {
				checkpointSnapshot = await migrateLegacyKeyedCheckpointSnapshot(
					checkpointSnapshot,
					graph,
					graphSignature,
					{
						executionId,
						jobName,
						signal: this.controller.signal,
						restoredState: new Map(),
						restoredCheckpointId: checkpointSnapshot.checkpointId,
						checkpointingEnabled: checkpointOptions !== undefined,
						...(checkpointOptions && {
							checkpointIntervalMs: checkpointOptions.intervalMs,
						}),
					},
				);
			} else if (checkpointSnapshot.graphSignature !== graphSignature) {
				throw new Error(
					`Checkpoint for job ${jobName} has a different graph signature; ` +
						"use the matching graph or a new checkpoint store",
				);
			}
		}
		if (checkpointOptions && workerGroup?.workerIndex === 0) {
			checkpointSnapshot = normalizeWorkerGroupCheckpointSnapshot(
				checkpointSnapshot,
				graph.sinks,
				workerGroup,
			);
			await workerGroup.checkpoints.publishSnapshot(checkpointSnapshot);
		}
		return checkpointSnapshot;
	}

	/**
	 * Creates the checkpoint trigger for this attempt. Worker 0 broadcasts its
	 * triggers; the other workers of a group follow them.
	 */
	private async createCheckpointTriggers(
		checkpointSnapshot: StreamCheckpointSnapshot | undefined,
		metricRegistry: MetricRegistry,
	): Promise<CheckpointTriggerCoordinator | undefined> {
		const { checkpointOptions } = this.settings;
		const workerGroup = this.workerGroup;
		const controller = this.controller;
		let checkpointTriggers: CheckpointTriggerCoordinator | undefined;
		checkpointTriggers = checkpointOptions
			? new CheckpointTriggerCoordinator(
					checkpointSnapshot?.checkpointId ?? 0n,
					checkpointOptions.intervalMs,
					workerGroup?.workerIndex === 0
						? (checkpointId) => {
								void workerGroup.checkpoints
									.broadcastTrigger(checkpointId)
									.catch((error) => {
										checkpointTriggers?.fail(error);
										if (!controller.signal.aborted) controller.abort(error);
									});
							}
						: undefined,
					{
						...(checkpointOptions.checkpointTimeoutMs !== undefined && {
							checkpointTimeoutMs: checkpointOptions.checkpointTimeoutMs,
						}),
						...(checkpointOptions.tolerableCheckpointFailures !== undefined && {
							tolerableCheckpointFailures:
								checkpointOptions.tolerableCheckpointFailures,
						}),
						onCheckpointFailure: (failure) =>
							this.handleCheckpointFailure(failure),
					},
				)
			: undefined;
		if (checkpointTriggers) {
			const triggers = checkpointTriggers;
			metricRegistry.rootGroup
				.addGroup("checkpoints")
				.gauge(
					"numberOfFailedCheckpoints",
					() => triggers.failedCheckpointCount,
				);
		}
		if (workerGroup && workerGroup.workerIndex !== 0) {
			workerGroup.checkpoints.registerTriggerHandler((checkpointId) =>
				checkpointTriggers?.trigger(checkpointId),
			);
			await workerGroup.checkpoints.registerCompleteHandler((checkpointId) =>
				checkpointTriggers?.complete(checkpointId),
			);
			await workerGroup.checkpoints.registerAbortHandler((checkpointId) =>
				checkpointTriggers?.notifyCheckpointAborted(checkpointId),
			);
		}
		return checkpointTriggers;
	}

	/**
	 * Handles a checkpoint that expired before completing. A tolerated expiry
	 * discards the pending checkpoint so the next one can start; a fatal one
	 * fails the job, and the restart strategy restores the latest completed
	 * checkpoint.
	 */
	private handleCheckpointFailure(failure: CheckpointFailure): void {
		const coordinator = this.checkpointCoordinator;
		if (failure.fatal) {
			void coordinator?.fail(failure.error, failure.checkpointId);
			if (!this.controller.signal.aborted) {
				this.controller.abort(failure.error);
			}
			return;
		}
		void coordinator?.abortCheckpoint(failure.checkpointId).catch((error) => {
			if (!this.controller.signal.aborted) this.controller.abort(error);
		});
	}

	/**
	 * Creates the watermark alignment coordinator, which runs on worker 0 of
	 * a group, and the alignment runtime that sources report to.
	 */
	private createWatermarkAlignment(): {
		readonly coordinator: WatermarkAlignmentCoordinator | undefined;
		readonly runtime: SourceContext["watermarkAlignment"];
		readonly enabled: boolean;
	} {
		const alignmentRegistrations = this.settings.graph.nodes.flatMap((node) =>
			node.watermarkAlignment
				? [
						{
							nodeId: node.id,
							parallelism: node.parallelism,
							config: node.watermarkAlignment,
						},
					]
				: [],
		);
		const coordinator =
			alignmentRegistrations.length > 0 && this.leadsCheckpoints
				? new WatermarkAlignmentCoordinator(alignmentRegistrations)
				: undefined;
		if (coordinator && this.workerGroup) {
			this.workerGroup.checkpoints.registerWatermarkAlignmentHandler(
				coordinator,
			);
		}
		const enabled = alignmentRegistrations.length > 0;
		const runtime = !enabled
			? undefined
			: this.workerGroup
				? this.workerGroup.checkpoints
				: coordinator;
		return { coordinator, runtime, enabled };
	}

	private createSourceContext(
		restoredState: Map<string, unknown>,
		metricRegistry: MetricRegistry,
		sourceReaderControl: SourceReaderControlRouter,
		watermarkAlignment: SourceContext["watermarkAlignment"],
		checkpointSnapshot: StreamCheckpointSnapshot | undefined,
	): SourceContext {
		const {
			jobName,
			executionId,
			storageExecutionId,
			workerRuntime,
			stateBackend,
			checkpointOptions,
		} = this.settings;
		return {
			executionId,
			jobName,
			signal: this.controller.signal,
			...(workerRuntime && { workerRuntime }),
			sourceReaderControl,
			restoredState,
			metricGroup: metricRegistry.rootGroup,
			...(stateBackend && {
				createStateValueStorage: (
					operatorId: number,
					subtaskIndex: number | undefined,
					storeName: string,
				) =>
					stateBackend.createStateStorage({
						jobName,
						executionId,
						storageExecutionId,
						operatorId,
						storeName,
						...(subtaskIndex !== undefined && { subtaskIndex }),
						...(workerRuntime && { workerIndex: workerRuntime.workerIndex }),
					}),
			}),
			autoWatermarkIntervalMs: this.settings.autoWatermarkIntervalMs(),
			...(watermarkAlignment && { watermarkAlignment }),
			...(checkpointSnapshot && {
				restoredCheckpointId: checkpointSnapshot.checkpointId,
			}),
			checkpointingEnabled: checkpointOptions !== undefined,
			...(checkpointOptions && {
				checkpointIntervalMs: checkpointOptions.intervalMs,
			}),
		};
	}

	/**
	 * Creates the checkpoint coordinator on worker 0 or in a local run. It
	 * tells triggers, other workers, and savepoint requests when a checkpoint
	 * completes or aborts.
	 */
	private createCheckpointCoordinator(
		checkpointSinks: readonly CheckpointSink[],
		checkpointSnapshot: StreamCheckpointSnapshot | undefined,
		checkpointTriggers: CheckpointTriggerCoordinator | undefined,
	): CheckpointCoordinator | undefined {
		const { jobName, graphSignature, checkpointOptions, savepointRequests } =
			this.settings;
		if (!checkpointOptions || !this.leadsCheckpoints) return undefined;
		const workerGroup = this.workerGroup;
		return new CheckpointCoordinator(
			jobName,
			graphSignature,
			this.settings.checkpointStorage,
			checkpointSinks,
			checkpointSnapshot,
			async (snapshot) => {
				await settleNotifications(
					[
						Promise.resolve().then(() =>
							checkpointTriggers?.complete(snapshot.checkpointId),
						),
						...(workerGroup
							? [
									workerGroup.checkpoints.broadcastComplete(
										snapshot.checkpointId,
									),
								]
							: []),
					],
					`Checkpoint ${snapshot.checkpointId} completion notifications failed`,
				);
				savepointRequests?.checkpointCompleted(snapshot);
			},
			workerGroup ? workerGroup.workerCount : undefined,
			async (checkpointId) => {
				await settleNotifications(
					[
						Promise.resolve().then(() =>
							checkpointTriggers?.notifyCheckpointAborted(checkpointId),
						),
						...(workerGroup
							? [workerGroup.checkpoints.broadcastAborted(checkpointId)]
							: []),
					],
					`Checkpoint ${checkpointId} abort notifications failed`,
				);
			},
		);
	}

	private createSinkContexts(
		sourceContext: SourceContext,
		metricRegistry: MetricRegistry,
		coordinator: CheckpointCoordinator | undefined,
	): Map<number, SinkContext> {
		const { checkpointOptions } = this.settings;
		const workerGroup = this.workerGroup;
		const sinkContexts = new Map<number, SinkContext>();
		for (const sink of this.settings.graph.sinks) {
			const baseMetricGroup = sinkMetricGroup(
				metricRegistry.rootGroup,
				sink.id,
				sink.name,
			);
			const metricGroup = sink.supportsParallelism
				? baseMetricGroup
				: subtaskMetricGroup(baseMetricGroup, undefined);
			const context: SinkContext = {
				...sourceContext,
				sinkName: sink.name,
				metricGroup,
				getMetricGroup: () => metricGroup,
				...(checkpointOptions && {
					acknowledgeCheckpoint: (barrier, committable) =>
						workerGroup
							? workerGroup.checkpoints.acknowledge(
									workerGroupCheckpointSinkId(
										sink.id,
										workerGroup.workerIndex,
										workerGroup.workerCount,
									),
									barrier,
									committable,
									// Worker 0 may never answer once the attempt fails.
									this.controller.signal,
								)
							: coordinator!.acknowledge(sink, barrier, committable, context),
				}),
			};
			sinkContexts.set(sink.id, context);
		}
		return sinkContexts;
	}

	/** The checkpoint sink ID of `sink` in this run. */
	private checkpointSinkId(sink: StreamSinkRegistration): number {
		return this.workerGroup
			? workerGroupCheckpointSinkId(
					sink.id,
					this.workerGroup.workerIndex,
					this.workerGroup.workerCount,
				)
			: sink.id;
	}

	private hasLocalSinkSubtasks(sink: StreamSinkRegistration): boolean {
		return (
			workerSubtaskIndices(
				this.settings.workerRuntime,
				"sink",
				sink.id,
				sink.parallelism,
			).length > 0
		);
	}

	/**
	 * Initializes the sinks, restores their state and pending commits from
	 * the checkpoint, and opens them.
	 */
	private async restoreSinks(runtime: AttemptRuntime): Promise<void> {
		const { graph, checkpointOptions } = this.settings;
		const { checkpointSnapshot, restoredState, sinkContexts } = runtime;
		const stateKeys = new Set<string>();
		for (const sink of graph.sinks) {
			if (sink.restoreState || sink.commitCheckpoint) {
				validateSinkStateKey(sink, stateKeys);
			}
			if (!this.hasLocalSinkSubtasks(sink)) continue;
			const context = sinkContexts.get(sink.id)!;
			this.openingSink = sink;
			await sink.initialize?.(context);
			if (!sink.restoreState) {
				continue;
			}
			const state = await sink.restoreState({
				...context,
				hasPendingCheckpointCommit:
					checkpointSnapshot?.pendingSinkCommits.has(
						this.checkpointSinkId(sink),
					) ?? false,
			});
			if (state !== undefined) {
				restoredState.set(sink.stateKey!, state);
			}
		}
		this.openingSink = undefined;

		if (this.workerGroup && checkpointOptions) {
			registerWorkerGroupCommitter(this.workerGroup, graph.sinks, sinkContexts);
		}

		if (runtime.coordinator && checkpointSnapshot) {
			const recovered = await runtime.coordinator.recover(
				checkpointSnapshot,
				runtime.checkpointSinks,
				recoveryContexts(
					checkpointSnapshot,
					sinkContexts,
					runtime.groupCheckpointSinks,
				),
			);
			for (const [key, state] of recovered) {
				restoredState.set(key, state);
			}
		}

		if (this.workerGroup && checkpointOptions) {
			if (this.workerGroup.workerIndex === 0) {
				await this.workerGroup.checkpoints.broadcastRecovered();
			} else {
				await this.workerGroup.checkpoints.waitForRecovery(
					this.settings.executionSignal,
				);
			}
		}

		for (const sink of graph.sinks) {
			if (!this.hasLocalSinkSubtasks(sink)) continue;
			const context = sinkContexts.get(sink.id)!;
			this.openingSink = sink;
			await sink.open?.(context);
		}
		this.openingSink = undefined;
	}

	/**
	 * Creates the stream of every node. Chains of local single-subtask
	 * operators are fused, and a stream with several consumers is broadcast.
	 */
	private wireStreams(
		sourceContext: SourceContext,
	): Map<number, AttemptStream> {
		const { graph } = this.settings;
		const consumerCounts = countStreamConsumers(graph);
		const streams = new Map<number, AttemptStream>();
		const streamsMayHaveSideOutputs = new Map<number, boolean>();
		for (const node of graph.nodes) {
			const parentStream =
				node.parents.length === 1 ? streams.get(node.parents[0]!) : undefined;
			const parentMayHaveSideOutputs = node.parents.some(
				(parent) => streamsMayHaveSideOutputs.get(parent) === true,
			);
			const canFuse =
				!this.workerGroup &&
				node.processElement !== undefined &&
				node.parallelizable &&
				node.parallelism === 1 &&
				node.inputPartitioning === undefined &&
				node.watermarkAlignment === undefined &&
				node.rescaleState === undefined &&
				!node.keyedStateful &&
				!parentMayHaveSideOutputs &&
				parentStream !== undefined &&
				!(parentStream instanceof AsyncBroadcast);
			let output: AsyncIterable<StreamElement<unknown>>;
			if (canFuse) {
				let fused: FusedRecordStream;
				if (parentStream instanceof FusedRecordStream) {
					fused = new FusedRecordStream(
						parentStream.input,
						[...parentStream.stages, node],
						sourceContext,
					);
					this.inputReads.set(node.id, this.inputReads.get(node.parents[0]!)!);
				} else {
					const input = readProbe(node.parents[0]!);
					fused = new FusedRecordStream(
						this.probe(parentStream, input),
						[node],
						sourceContext,
					);
					this.inputReads.set(node.id, [input]);
				}
				this.fusedStreams.set(node.id, fused);
				output = fused;
			} else {
				const reads: StreamReadProbe[] = [];
				const inputs = node.parents.map((parent) => {
					const stream = streams.get(parent)!;
					const broadcast = stream instanceof AsyncBroadcast;
					const input = broadcast ? stream.subscribe() : stream;
					// A broadcast copy can wait on another reader of the same output.
					const probe = readProbe(broadcast ? undefined : parent);
					reads.push(probe);
					return this.probe(
						streamsMayHaveSideOutputs.get(parent) === true &&
							node.sideOutputMode !== "accept"
							? dropSideOutputElements(input)
							: input,
						probe,
					);
				});
				this.inputReads.set(node.id, reads);
				output = node.create(inputs, sourceContext);
			}
			streamsMayHaveSideOutputs.set(node.id, node.sideOutputMode === "emit");
			const consumers = consumerCounts.get(node.id)!;
			streams.set(
				node.id,
				consumers > 1
					? new AsyncBroadcast(
							this.probe(output, readProbe(node.id)),
							consumers,
							this.controller.signal,
						)
					: output,
			);
		}
		return streams;
	}

	/**
	 * Writes the input of one sink and finishes its checkpoints. A worker
	 * without subtasks of the sink drains its share of the input. The first
	 * sink failure aborts the attempt.
	 */
	private async runSink(
		runtime: AttemptRuntime,
		sink: StreamSinkRegistration,
		streams: ReadonlyMap<number, AttemptStream>,
		input: StreamReadProbe,
	): Promise<SinkExecutionResult | undefined> {
		const { coordinator, checkpointTriggers } = runtime;
		const stream = streams.get(sink.nodeId)!;
		const context = runtime.sinkContexts.get(sink.id)!;
		try {
			const subscribed = this.probe(
				stream instanceof AsyncBroadcast ? stream.subscribe() : stream,
				input,
			);
			const inputs = this.partitionSinkInput(sink, subscribed, context);
			const distributed = this.workerGroup !== undefined;
			const hasLocalSubtasks = this.hasLocalSinkSubtasks(sink);
			if (distributed && !hasLocalSubtasks) {
				for (const input of inputs ?? []) {
					for await (const element of input) void element;
				}
				return undefined;
			}
			let value: unknown;
			if (sink.writeParallel) {
				value = await sink.writeParallel(inputs!, context);
			} else {
				const sinkInput =
					distributed || sink.inputPartitioner
						? mergeStreamElements(inputs!)
						: subscribed;
				value = await sink.write(sinkInput, context);
			}
			if (this.settings.checkpointOptions) {
				if (this.workerGroup) {
					await this.workerGroup.checkpoints.finishSink(
						this.checkpointSinkId(sink),
					);
				} else {
					coordinator?.finishSink(sink.id);
				}
			}
			return { id: sink.id, name: sink.name, value };
		} catch (error) {
			await coordinator?.fail(error, checkpointTriggers?.currentCheckpointId());
			checkpointTriggers?.fail(error);
			if (!this.controller.signal.aborted) {
				this.hasPrimaryFailure = true;
				this.primaryFailure = error;
				this.controller.abort(error);
			}
			throw error;
		}
	}

	/**
	 * Splits the input of a sink across its subtasks, and across workers in a
	 * group. A sink that reads one input directly gets undefined.
	 */
	private partitionSinkInput(
		sink: StreamSinkRegistration,
		subscribed: AsyncIterable<StreamElement<unknown>>,
		context: SinkContext,
	): readonly AsyncIterable<StreamElement<unknown>>[] | undefined {
		const inputNode = this.settings.graph.nodes.find(
			(node) => node.id === sink.nodeId,
		);
		const upstreamParallelism = inputNode!.parallelism;
		const partitioner = sink.inputPartitioner ?? {
			kind:
				upstreamParallelism === sink.parallelism
					? ("forward" as const)
					: ("rebalance" as const),
		};
		if (this.workerGroup) {
			return workerPartition(
				subscribed,
				partitioner,
				upstreamParallelism,
				sink.parallelism,
				context.signal,
				this.workerGroup,
				`sink-input-${sink.id}`,
				"sink",
				sink.id,
			);
		}
		if (!sink.writeParallel && !sink.inputPartitioner) return undefined;
		return partitionStream(
			subscribed,
			partitioner,
			upstreamParallelism,
			sink.parallelism,
			context.signal,
		);
	}

	/** Reports the first sink failure, or waits for the exchanges and builds the result. */
	private async finish(
		runtime: AttemptRuntime,
		settled: readonly PromiseSettledResult<SinkExecutionResult | undefined>[],
	): Promise<StreamExecutionResult> {
		if (this.hasPrimaryFailure) {
			throw this.primaryFailure;
		}
		const failed = settled.find(
			(result): result is PromiseRejectedResult => result.status === "rejected",
		);
		if (failed) {
			throw failed.reason;
		}
		const fulfilled = settled as PromiseFulfilledResult<
			SinkExecutionResult | undefined
		>[];
		await this.settings.workerRuntime?.exchange.waitForExchanges();
		// Worker 0 coordinates checkpoints and watermark alignment for the whole
		// group, so every worker stays up until all of them have finished: a
		// sink on another worker may still need worker 0 to complete and commit
		// its final checkpoint.
		if (
			this.workerGroup &&
			(runtime.alignsWatermarks || this.settings.checkpointOptions)
		) {
			await this.workerGroup.checkpoints.awaitWorkerGroupCompletion(
				this.controller.signal,
			);
		}
		const { metricRegistry } = runtime;
		return {
			jobName: this.settings.jobName,
			executionId: this.settings.executionId,
			durationMs: performance.now() - this.settings.started,
			get metrics() {
				return metricRegistry.snapshot();
			},
			sinks: fulfilled.flatMap(({ value }) =>
				value === undefined ? [] : [value],
			),
		};
	}

	/**
	 * Stops triggers and alignment, aborts the remaining work, and closes the
	 * sinks and metric reporters. A close failure is reported only when the
	 * attempt did not fail already.
	 */
	private async teardown(runtime: AttemptRuntime): Promise<void> {
		runtime.checkpointTriggers?.close();
		runtime.watermarkAlignment?.close();
		this.settings.executionSignal?.removeEventListener(
			"abort",
			this.abortExecution,
		);
		if (!this.controller.signal.aborted) {
			this.controller.abort(new Error("Stream execution completed"));
		}
		const closing = await Promise.allSettled(
			this.settings.graph.sinks.map(async (sink) => {
				if (!this.hasLocalSinkSubtasks(sink)) return;
				const context = runtime.sinkContexts.get(sink.id);
				if (context) await closeSinkWithin(sink, sink.close?.(context));
			}),
		);
		await runtime.metricReporterRuntime.close();
		if (!this.hasPrimaryFailure) {
			const closeFailure = closing.find(
				(result): result is PromiseRejectedResult =>
					result.status === "rejected",
			);
			if (closeFailure) throw closeFailure.reason;
		}
	}
}

/**
 * Waits for a sink to close, for no longer than the stop grace period. A
 * close that hangs keeps running, and its failure is still observed.
 */
async function closeSinkWithin(
	sink: StreamSinkRegistration,
	closing: unknown,
): Promise<void> {
	if (!isPromiseLike(closing)) return;
	let timer: ReturnType<typeof setTimeout> | undefined;
	const expired = new Promise<never>((_resolve, reject) => {
		timer = setTimeout(
			() =>
				reject(
					new Error(
						`The job stopped waiting for sink "${sink.name}", which did ` +
							`not close within ${STOP_GRACE_MS} ms`,
					),
				),
			STOP_GRACE_MS,
		);
	});
	try {
		await Promise.race([closing, expired]);
	} finally {
		clearTimeout(timer);
	}
}

/**
 * Waits for every checkpoint notification and rethrows a failure; several
 * failures are reported together.
 */
async function settleNotifications(
	notifications: readonly unknown[],
	failureMessage: string,
): Promise<void> {
	const settled = await Promise.allSettled(notifications);
	const errors = settled.flatMap((result) =>
		result.status === "rejected" ? [result.reason] : [],
	);
	if (errors.length === 1) throw errors[0];
	if (errors.length > 1) {
		throw new AggregateError(errors, failureMessage);
	}
}

/**
 * Lets worker 0 acknowledge checkpoints and finish sinks for the other
 * workers of a group.
 */
function registerWorkerGroupSinkHandlers(
	workerGroup: WorkerRuntimeContext,
	coordinator: CheckpointCoordinator,
	groupCheckpointSinks: readonly WorkerGroupCheckpointSinkEntry[],
	sinkContexts: ReadonlyMap<number, SinkContext>,
): void {
	const entriesById = new Map(
		groupCheckpointSinks.map((entry) => [entry.checkpointSink.id, entry]),
	);
	workerGroup.checkpoints.registerAcknowledger(
		async (checkpointSinkId, barrier, committable) => {
			const entry = entriesById.get(checkpointSinkId);
			const context = entry && sinkContexts.get(entry.sink.id);
			if (!entry || !context) {
				throw new Error(
					`Checkpoint sink ${checkpointSinkId} is unavailable on worker 0`,
				);
			}
			await coordinator.acknowledge(
				entry.checkpointSink,
				barrier,
				committable,
				context,
			);
		},
	);
	workerGroup.checkpoints.registerSinkFinisher((checkpointSinkId) =>
		coordinator.finishSink(checkpointSinkId),
	);
}

/** Lets worker 0 commit checkpoints on the sinks of this worker. */
function registerWorkerGroupCommitter(
	workerGroup: WorkerRuntimeContext,
	sinks: readonly StreamSinkRegistration[],
	sinkContexts: ReadonlyMap<number, SinkContext>,
): void {
	workerGroup.checkpoints.registerCommitter(
		async (sinkId, barrier, committable, hasPendingCheckpointCommit) => {
			const sink = sinks.find((candidate) => candidate.id === sinkId);
			const context = sinkContexts.get(sinkId);
			if (!sink?.commitCheckpoint || !context) {
				throw new Error(`Sink ${sinkId} is unavailable for checkpoint commit`);
			}
			return sink.commitCheckpoint(
				barrier,
				committable,
				hasPendingCheckpointCommit
					? { ...context, hasPendingCheckpointCommit: true }
					: context,
			);
		},
	);
}

/** Checks that a stateful sink has a unique state key outside the reserved namespaces. */
function validateSinkStateKey(
	sink: StreamSinkRegistration,
	stateKeys: Set<string>,
): void {
	if (
		!sink.stateKey ||
		sink.stateKey.startsWith("source:") ||
		sink.stateKey.startsWith("operator:")
	) {
		throw new Error(
			`Sink ${sink.name} must use a non-empty stateKey outside ` +
				"the source: and operator: namespaces",
		);
	}
	if (stateKeys.has(sink.stateKey)) {
		throw new Error(`Duplicate sink state key ${sink.stateKey}`);
	}
	stateKeys.add(sink.stateKey);
}

/** The sink contexts for checkpoint recovery, keyed by checkpoint sink ID. */
function recoveryContexts(
	checkpointSnapshot: StreamCheckpointSnapshot,
	sinkContexts: ReadonlyMap<number, SinkContext>,
	groupCheckpointSinks: readonly WorkerGroupCheckpointSinkEntry[] | undefined,
): Map<number, SinkContext> {
	const contexts = new Map<number, SinkContext>();
	if (groupCheckpointSinks) {
		for (const entry of groupCheckpointSinks) {
			const context = sinkContexts.get(entry.sink.id);
			if (!context) continue;
			contexts.set(entry.checkpointSink.id, {
				...context,
				hasPendingCheckpointCommit: checkpointSnapshot.pendingSinkCommits.has(
					entry.checkpointSink.id,
				),
			});
		}
		return contexts;
	}
	for (const [sinkId, context] of sinkContexts) {
		contexts.set(
			sinkId,
			checkpointSnapshot.pendingSinkCommits.has(sinkId)
				? { ...context, hasPendingCheckpointCommit: true }
				: context,
		);
	}
	return contexts;
}

/** Counts the operators and sinks that read each node's stream. */
function countStreamConsumers(graph: ExecutionGraph): Map<number, number> {
	const consumerCounts = new Map<number, number>(
		graph.nodes.map(({ id }): [number, number] => [id, 0]),
	);
	for (const node of graph.nodes) {
		for (const parent of node.parents) {
			consumerCounts.set(parent, consumerCounts.get(parent)! + 1);
		}
	}
	for (const sink of graph.sinks) {
		consumerCounts.set(sink.nodeId, consumerCounts.get(sink.nodeId)! + 1);
	}
	return consumerCounts;
}

interface WorkerGroupCheckpointSinkEntry {
	readonly checkpointSink: CheckpointSink;
	readonly sink: StreamSinkRegistration;
	readonly ownerWorkerIndex: number;
}

function createWorkerGroupCheckpointSinks(
	sinks: readonly StreamSinkRegistration[],
	workerRuntime: WorkerRuntimeContext,
): readonly WorkerGroupCheckpointSinkEntry[] {
	const entries: WorkerGroupCheckpointSinkEntry[] = [];
	for (const sink of sinks) {
		const owners = workerGroupSinkOwners(sink, workerRuntime);
		for (const ownerWorkerIndex of [...owners.keys()].sort((a, b) => a - b)) {
			const checkpointSink: CheckpointSink = {
				id: workerGroupCheckpointSinkId(
					sink.id,
					ownerWorkerIndex,
					workerRuntime.workerCount,
				),
				stateKey: sink.stateKey,
				...(sink.mergeCheckpointState && {
					mergeState: sink.mergeCheckpointState,
				}),
				...(sink.commitCheckpoint && {
					commitCheckpoint: (barrier, committable, context) =>
						workerRuntime.checkpoints.commitSink(
							ownerWorkerIndex,
							sink.id,
							barrier,
							committable,
							context.hasPendingCheckpointCommit,
						),
				}),
			};
			entries.push({ checkpointSink, sink, ownerWorkerIndex });
		}
	}
	return entries;
}

function workerGroupSinkOwners(
	sink: StreamSinkRegistration,
	workerRuntime: WorkerRuntimeContext,
): ReadonlyMap<number, readonly number[]> {
	const schedule = workerRuntime.schedule!;
	const workerIndexById = new Map(
		schedule.workerLoads.map(({ workerId }, workerIndex) => [
			workerId,
			workerIndex,
		]),
	);
	const owners = new Map<number, number[]>();
	for (const task of schedule.tasks) {
		if (task.kind !== "sink" || task.id !== sink.id) continue;
		const ownerWorkerIndex = workerIndexById.get(task.workerId);
		if (ownerWorkerIndex === undefined) {
			throw new Error(
				`Sink ${sink.name} was assigned to an unknown worker ${task.workerId}`,
			);
		}
		const subtasks = owners.get(ownerWorkerIndex) ?? [];
		subtasks.push(task.subtaskIndex);
		owners.set(ownerWorkerIndex, subtasks);
	}
	const scheduledSubtasks = [...owners.values()].reduce(
		(count, subtasks) => count + subtasks.length,
		0,
	);
	if (scheduledSubtasks !== sink.parallelism) {
		throw new Error(
			`Sink ${sink.name} has ${scheduledSubtasks} scheduled subtasks; ` +
				`expected ${sink.parallelism}`,
		);
	}
	return owners;
}

function normalizeWorkerGroupCheckpointSnapshot(
	snapshot: StreamCheckpointSnapshot | undefined,
	sinks: readonly StreamSinkRegistration[],
	workerRuntime: WorkerRuntimeContext,
): StreamCheckpointSnapshot | undefined {
	if (!snapshot) return undefined;
	const nextWorkerCount = workerRuntime.workerCount;
	const previousWorkerCount = snapshot.workerGroupWorkerCount;
	if (
		previousWorkerCount === nextWorkerCount ||
		snapshot.pendingSinkCommits.size === 0
	) {
		return {
			...snapshot,
			workerGroupWorkerCount: nextWorkerCount,
		};
	}

	const sinksById = new Map(sinks.map((sink) => [sink.id, sink]));
	const pendingBySink = new Map<number, unknown[]>();
	for (const [checkpointSinkId, committable] of snapshot.pendingSinkCommits) {
		const sinkId =
			previousWorkerCount === undefined
				? checkpointSinkId
				: Math.floor(checkpointSinkId / previousWorkerCount);
		const previousOwner =
			previousWorkerCount === undefined
				? undefined
				: checkpointSinkId % previousWorkerCount;
		const sink = sinksById.get(sinkId);
		if (
			!sink ||
			(previousWorkerCount !== undefined &&
				(previousOwner === undefined ||
					previousOwner < 0 ||
					previousOwner >= previousWorkerCount))
		) {
			throw new Error(
				`Checkpoint ${snapshot.checkpointId} has an unavailable pending sink ` +
					`commit ${checkpointSinkId}`,
			);
		}
		const committables = pendingBySink.get(sinkId) ?? [];
		committables.push(committable);
		pendingBySink.set(sinkId, committables);
	}

	const pendingSinkCommits = new Map<number, unknown>();
	for (const [sinkId, committables] of pendingBySink) {
		const sink = sinksById.get(sinkId)!;
		const owners = workerGroupSinkOwners(sink, workerRuntime);
		if (sink.supportsParallelism) {
			const writerCommittables = new Map<number, unknown>();
			for (const value of committables) {
				const writers =
					value && typeof value === "object"
						? (value as { readonly writers?: unknown }).writers
						: undefined;
				if (!(writers instanceof Map)) {
					throw new Error(
						`Checkpoint ${snapshot.checkpointId} has invalid committables for ` +
							`parallel sink ${sink.name}`,
					);
				}
				for (const [writerIndex, writerCommittable] of writers) {
					if (
						!Number.isSafeInteger(writerIndex) ||
						writerIndex < 0 ||
						writerIndex >= sink.parallelism ||
						writerCommittables.has(writerIndex)
					) {
						throw new Error(
							`Checkpoint ${snapshot.checkpointId} has duplicate or invalid ` +
								`committables for sink ${sink.name} writer ${writerIndex}`,
						);
					}
					writerCommittables.set(writerIndex, writerCommittable);
				}
			}
			if (writerCommittables.size !== sink.parallelism) {
				throw new Error(
					`Checkpoint ${snapshot.checkpointId} has incomplete committables for ` +
						`parallel sink ${sink.name}`,
				);
			}
			for (const [ownerWorkerIndex, subtaskIndices] of owners) {
				pendingSinkCommits.set(
					workerGroupCheckpointSinkId(
						sink.id,
						ownerWorkerIndex,
						nextWorkerCount,
					),
					{
						writers: new Map(
							subtaskIndices.map((subtaskIndex) => [
								subtaskIndex,
								writerCommittables.get(subtaskIndex),
							]),
						),
					},
				);
			}
		} else {
			if (committables.length !== 1 || owners.size !== 1) {
				throw new Error(
					`Checkpoint ${snapshot.checkpointId} has ambiguous pending commits ` +
						`for sink ${sink.name}`,
				);
			}
			const [ownerWorkerIndex] = owners.keys();
			pendingSinkCommits.set(
				workerGroupCheckpointSinkId(
					sink.id,
					ownerWorkerIndex!,
					nextWorkerCount,
				),
				committables[0],
			);
		}
	}
	return {
		...snapshot,
		pendingSinkCommits,
		workerGroupWorkerCount: nextWorkerCount,
	};
}

function workerGroupCheckpointSinkId(
	sinkId: number,
	workerIndex: number,
	workerCount: number,
): number {
	const checkpointSinkId = sinkId * workerCount + workerIndex;
	if (!Number.isSafeInteger(checkpointSinkId)) {
		throw new RangeError(
			"Worker group checkpoint sink ID exceeds safe integer range",
		);
	}
	return checkpointSinkId;
}

function dropSideOutputElements<T>(
	input: AsyncIterable<StreamElement<T>>,
): AsyncIterable<StreamElement<T>> {
	return {
		async *[Symbol.asyncIterator]() {
			for await (const element of input) {
				if (!isStreamSideOutput(element)) yield element;
			}
		},
	};
}

/**
 * Worker groups do not restart yet. Keep the original failure, and when a
 * restart strategy was configured, say why it was not applied.
 */
function workerGroupExecutionFailure(
	error: unknown,
	restartStrategy: FixedDelayRestartStrategyOptions | undefined,
): unknown {
	if (!restartStrategy || restartStrategy.maxAttempts === 0) return error;
	const reason = error instanceof Error ? error.message : String(error);
	return new Error(
		"Restart strategies are not supported in worker groups yet, so the " +
			`configured restart strategy was not applied: ${reason}`,
		{ cause: error },
	);
}

/** Checks that a worker runtime matches its exchange and checkpoint clients. */
function validateWorkerRuntime(workerRuntime: WorkerRuntimeContext): void {
	const { workerIndex, workerCount, exchange } = workerRuntime;
	if (
		!Number.isSafeInteger(workerCount) ||
		workerCount < 1 ||
		!Number.isSafeInteger(workerIndex) ||
		workerIndex < 0 ||
		workerIndex >= workerCount ||
		exchange.workerIndex !== workerIndex ||
		exchange.workerCount !== workerCount ||
		typeof workerRuntime.workerId !== "string" ||
		workerRuntime.workerId.trim().length === 0 ||
		(workerCount > 1 && !workerRuntime.schedule)
	) {
		throw new Error(
			"Worker runtime context does not match its exchange client",
		);
	}
	if (
		workerCount > 1 &&
		(workerRuntime.checkpoints.workerIndex !== workerIndex ||
			workerRuntime.checkpoints.workerCount !== workerCount)
	) {
		throw new Error(
			"Worker checkpoint context does not match its worker runtime",
		);
	}
}

function waitForRetry(delayMs: number, signal?: AbortSignal): Promise<void> {
	signal?.throwIfAborted();
	return new Promise((resolve, reject) => {
		const finish = () => {
			signal?.removeEventListener("abort", abort);
			resolve();
		};
		const timer = setTimeout(finish, delayMs);
		const abort = () => {
			clearTimeout(timer);
			signal?.removeEventListener("abort", abort);
			reject(signal!.reason);
		};
		signal?.addEventListener("abort", abort, { once: true });
		if (signal?.aborted) abort();
	});
}
