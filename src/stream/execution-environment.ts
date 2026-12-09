import { randomUUID } from "node:crypto";
import { AsyncBroadcast } from "./async-broadcast.js";
import {
	mergeStreamElements,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	readStreamIteratorNext,
	runWithDetachedCleanups,
} from "./async-iterable.js";
import type { StreamFastNextIterator } from "./async-iterable.js";
import { DataStream, DataStreamSink } from "./data-stream.js";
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
	CheckpointTriggerCoordinator,
} from "./checkpoint-triggers.js";
import {
	cloneCheckpointState,
	FileSavepointStorage,
	MemoryCheckpointStorage,
} from "./checkpoint-storage.js";
import { StreamGraphBuilder } from "./graph.js";
import type {
	StreamExecutionPlan,
	StreamInputDistribution,
	StreamSinkRegistration,
	StreamNode,
	StreamNodeStateRescaler,
	StreamSideOutputMode,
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

class FusedRecordStream implements AsyncIterable<StreamElement<unknown>> {
	constructor(
		readonly input: AsyncIterable<StreamElement<unknown>>,
		readonly stages: readonly StreamNode[],
		private readonly context: SourceContext,
	) {}

	[Symbol.asyncIterator](): FusedRecordIterator {
		const stages = this.stages.map((node) => fusedStage(node, this.context));
		return fusedRecordIterator(this.input[Symbol.asyncIterator](), stages);
	}
}

type FusedRecordIterator = AsyncIterator<StreamElement<unknown>> &
	StreamFastNextIterator<StreamElement<unknown>>;

/** One operator of a fused chain, with its context and I/O metrics. */
interface FusedStage {
	readonly processElement: NonNullable<StreamNode["processElement"]>;
	readonly processElementInPlace?: StreamNode["processElementInPlace"];
	readonly processElementInPlaceSync: boolean;
	readonly context: SourceContext;
	readonly metrics: ReturnType<typeof createOperatorIoMetrics>;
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
		return isPromiseLike(secondResult)
			? Promise.resolve(secondResult).then(() => {
					second.metrics.recordRecordOutput();
					return record;
				})
			: (second.metrics.recordRecordOutput(), record);
	};
	return (element) => {
		if ("kind" in element) return processFusedStages(stages, element, 0);
		const record = element as StreamRecord<unknown>;
		first.metrics.recordRecordInput();
		const firstResult = processFirst(record, first.context);
		if (isPromiseLike(firstResult)) {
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
		strategy: WatermarkStrategy,
		name?: string,
	): DataStream<T>;
	fromSource<T>(
		source: StreamSource<T>,
		strategyOrName: WatermarkStrategy | string = "Source",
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
		parallelism = 1,
		parallelizable = false,
		rescaleState?: StreamNodeStateRescaler,
		inputPartitioner?: StreamEdgePartitioner,
		manualIoMetrics = false,
		watermarkAlignment?: import("./watermarks.js").WatermarkAlignmentConfig,
		processElement?: (
			element: StreamElement<T>,
			context: SourceContext,
		) => import("./types.js").MaybePromise<StreamElement<U> | undefined>,
		processElementInPlace?: (
			element: StreamRecord<T>,
			context: SourceContext,
		) => import("./types.js").MaybePromise<void>,
		processElementInPlaceSync = false,
		sideOutputMode: StreamSideOutputMode = "drop",
	): number {
		return this.graph.addTransform(
			inputId,
			name,
			transform,
			parallelism,
			parallelizable,
			rescaleState,
			inputPartitioner,
			manualIoMetrics,
			watermarkAlignment,
			processElement,
			processElementInPlace,
			processElementInPlaceSync,
			sideOutputMode,
		);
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
		parallelism = 1,
		rescaleState?: StreamNodeStateRescaler,
		inputDistributions?: readonly [
			StreamInputDistribution,
			StreamInputDistribution,
		],
		sideOutputMode: StreamSideOutputMode = "drop",
	): number {
		return this.graph.addTwoInputTransform(
			inputIds,
			name,
			transform,
			parallelism,
			rescaleState,
			inputDistributions,
			sideOutputMode,
		);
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

	registerSink<T, TResult>(
		nodeId: number,
		sink: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
		name: string,
		inputPartitioner?: StreamEdgePartitioner,
	): DataStreamSink<T> {
		const id = this.graph.addSink(nodeId, sink, name, inputPartitioner);
		return new DataStreamSink<T>(id, nodeId, name, this);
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
		this.checkpointOptions = options;
		return this;
	}

	setCheckpointStorage(storage: StreamCheckpointStorage): this {
		this.checkpointOptions = {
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
			const { workerIndex, workerCount, exchange } = options.workerRuntime;
			if (
				!Number.isSafeInteger(workerCount) ||
				workerCount < 1 ||
				!Number.isSafeInteger(workerIndex) ||
				workerIndex < 0 ||
				workerIndex >= workerCount ||
				exchange.workerIndex !== workerIndex ||
				exchange.workerCount !== workerCount ||
				typeof options.workerRuntime.workerId !== "string" ||
				options.workerRuntime.workerId.trim().length === 0 ||
				(workerCount > 1 && !options.workerRuntime.schedule)
			) {
				throw new Error(
					"Worker runtime context does not match its exchange client",
				);
			}
			if (
				workerCount > 1 &&
				(options.workerRuntime.checkpoints.workerIndex !== workerIndex ||
					options.workerRuntime.checkpoints.workerCount !== workerCount)
			) {
				throw new Error(
					"Worker checkpoint context does not match its worker runtime",
				);
			}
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
				if (!checkpointOptions) {
					throw new Error("Enable checkpointing before restoring a savepoint");
				}
				const { path, allowNonRestoredState } = this.savepointToRestore;
				const savepoint = await this.savepointStorage.load(path);
				if (!savepoint) {
					throw new Error(`Savepoint ${path} does not exist`);
				}
				const states = await restoreSavepointState(
					savepoint,
					graph,
					allowNonRestoredState,
					{
						executionId,
						jobName,
						signal: options.signal ?? new AbortController().signal,
						restoredState: new Map(),
						restoredCheckpointId: savepoint.checkpointId,
						checkpointingEnabled: true,
						checkpointIntervalMs: checkpointOptions.intervalMs,
					},
					this.graph,
				);
				graphSignature = executionGraphSignature(graph);
				const checkpointStorage =
					checkpointOptions.storage ?? this.defaultCheckpointStorage;
				await checkpointStorage.save({
					jobName,
					graphSignature,
					checkpointId: savepoint.checkpointId,
					states,
					pendingSinkCommits: new Map(),
				});
				this.savepointToRestore = undefined;
			}
			let restartAttempts = 0;
			while (true) {
				try {
					// Waiting for upstream cleanup also keeps a restart from
					// overlapping the previous attempt's sources.
					return await runWithDetachedCleanups(() =>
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

	private async executeAttempt(
		graph: ReturnType<StreamGraphBuilder["executionGraph"]>,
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
		executionSignal?.throwIfAborted();
		const controller = new AbortController();
		const abortExecution = () => {
			controller.abort(executionSignal!.reason);
		};
		const checkpointStorage =
			checkpointOptions?.storage ?? this.defaultCheckpointStorage;
		const distributedWorkers =
			workerRuntime !== undefined && workerRuntime.workerCount > 1;
		let checkpointSnapshot: StreamCheckpointSnapshot | undefined;
		if (checkpointOptions) {
			if (distributedWorkers && workerRuntime.workerIndex !== 0) {
				checkpointSnapshot =
					await workerRuntime.checkpoints.waitForSnapshot(executionSignal);
			} else {
				checkpointSnapshot = await checkpointStorage.load(jobName);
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
						signal: controller.signal,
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
		if (
			checkpointOptions &&
			distributedWorkers &&
			workerRuntime.workerIndex === 0
		) {
			checkpointSnapshot = normalizeWorkerGroupCheckpointSnapshot(
				checkpointSnapshot,
				graph.sinks,
				workerRuntime,
			);
			await workerRuntime.checkpoints.publishSnapshot(checkpointSnapshot);
		}
		executionSignal?.throwIfAborted();
		const restoredState = cloneCheckpointState(
			new Map(checkpointSnapshot?.states),
		);
		const metricRegistry = new MetricRegistry();
		registerProcessMetrics(metricRegistry.rootGroup.addGroup("process"));
		const metricReporterRuntime = new MetricReporterRuntime(
			metricRegistry,
			metricReporterRegistrations,
			{ jobName, executionId },
		);
		let checkpointTriggers: CheckpointTriggerCoordinator | undefined;
		checkpointTriggers = checkpointOptions
			? new CheckpointTriggerCoordinator(
					checkpointSnapshot?.checkpointId ?? 0n,
					checkpointOptions.intervalMs,
					distributedWorkers && workerRuntime.workerIndex === 0
						? (checkpointId) => {
								void workerRuntime.checkpoints
									.broadcastTrigger(checkpointId)
									.catch((error) => {
										checkpointTriggers?.fail(error);
										if (!controller.signal.aborted) controller.abort(error);
									});
							}
						: undefined,
				)
			: undefined;
		if (distributedWorkers && workerRuntime.workerIndex !== 0) {
			workerRuntime.checkpoints.registerTriggerHandler((checkpointId) =>
				checkpointTriggers?.trigger(checkpointId),
			);
			await workerRuntime.checkpoints.registerCompleteHandler((checkpointId) =>
				checkpointTriggers?.complete(checkpointId),
			);
			await workerRuntime.checkpoints.registerAbortHandler((checkpointId) =>
				checkpointTriggers?.notifyCheckpointAborted(checkpointId),
			);
		}
		const alignmentRegistrations = graph.nodes.flatMap((node) =>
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
		const watermarkAlignment =
			alignmentRegistrations.length > 0 &&
			(!distributedWorkers || workerRuntime.workerIndex === 0)
				? new WatermarkAlignmentCoordinator(alignmentRegistrations)
				: undefined;
		if (watermarkAlignment && distributedWorkers) {
			workerRuntime.checkpoints.registerWatermarkAlignmentHandler(
				watermarkAlignment,
			);
		}
		const watermarkAlignmentRuntime =
			alignmentRegistrations.length === 0
				? undefined
				: distributedWorkers
					? workerRuntime.checkpoints
					: watermarkAlignment;
		const sourceReaderControl = new SourceReaderControlRouter(workerRuntime);
		const stateBackend = this.stateBackend;
		const sourceContext: SourceContext = {
			executionId,
			jobName,
			signal: controller.signal,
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
			autoWatermarkIntervalMs: this.autoWatermarkIntervalMs,
			...(watermarkAlignmentRuntime && {
				watermarkAlignment: watermarkAlignmentRuntime,
			}),
			...(checkpointSnapshot && {
				restoredCheckpointId: checkpointSnapshot.checkpointId,
			}),
			checkpointingEnabled: checkpointOptions !== undefined,
			...(checkpointOptions && {
				checkpointIntervalMs: checkpointOptions.intervalMs,
			}),
		};
		if (checkpointTriggers) {
			attachCheckpointTriggers(sourceContext, checkpointTriggers);
		}
		const groupCheckpointSinks =
			checkpointOptions && distributedWorkers && workerRuntime.workerIndex === 0
				? createWorkerGroupCheckpointSinks(graph.sinks, workerRuntime)
				: undefined;
		const checkpointSinks = groupCheckpointSinks
			? groupCheckpointSinks.map(({ checkpointSink }) => checkpointSink)
			: graph.sinks;
		const coordinator =
			checkpointOptions &&
			(!distributedWorkers || workerRuntime.workerIndex === 0)
				? new CheckpointCoordinator(
						jobName,
						graphSignature,
						checkpointStorage,
						checkpointSinks,
						checkpointSnapshot,
						async (snapshot) => {
							const notifications = await Promise.allSettled([
								Promise.resolve().then(() =>
									checkpointTriggers?.complete(snapshot.checkpointId),
								),
								...(distributedWorkers
									? [
											workerRuntime.checkpoints.broadcastComplete(
												snapshot.checkpointId,
											),
										]
									: []),
							]);
							const errors = notifications.flatMap((result) =>
								result.status === "rejected" ? [result.reason] : [],
							);
							if (errors.length === 1) throw errors[0];
							if (errors.length > 1) {
								throw new AggregateError(
									errors,
									`Checkpoint ${snapshot.checkpointId} completion notifications failed`,
								);
							}
							savepointRequests?.checkpointCompleted(snapshot);
						},
						distributedWorkers ? workerRuntime.workerCount : undefined,
						async (checkpointId) => {
							const notifications = await Promise.allSettled([
								Promise.resolve().then(() =>
									checkpointTriggers?.notifyCheckpointAborted(checkpointId),
								),
								...(distributedWorkers
									? [workerRuntime.checkpoints.broadcastAborted(checkpointId)]
									: []),
							]);
							const errors = notifications.flatMap((result) =>
								result.status === "rejected" ? [result.reason] : [],
							);
							if (errors.length === 1) throw errors[0];
							if (errors.length > 1) {
								throw new AggregateError(
									errors,
									`Checkpoint ${checkpointId} abort notifications failed`,
								);
							}
						},
					)
				: undefined;
		const sinkContexts = new Map<number, SinkContext>();
		for (const sink of graph.sinks) {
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
						distributedWorkers
							? workerRuntime.checkpoints.acknowledge(
									workerGroupCheckpointSinkId(
										sink.id,
										workerRuntime.workerIndex,
										workerRuntime.workerCount,
									),
									barrier,
									committable,
								)
							: coordinator!.acknowledge(sink, barrier, committable, context),
				}),
			};
			sinkContexts.set(sink.id, context);
		}
		if (distributedWorkers && coordinator && groupCheckpointSinks) {
			const entriesById = new Map(
				groupCheckpointSinks.map((entry) => [entry.checkpointSink.id, entry]),
			);
			workerRuntime.checkpoints.registerAcknowledger(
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
			workerRuntime.checkpoints.registerSinkFinisher((checkpointSinkId) =>
				coordinator.finishSink(checkpointSinkId),
			);
		}
		executionSignal?.addEventListener("abort", abortExecution, { once: true });
		if (executionSignal?.aborted) {
			abortExecution();
		}
		let primaryFailure: unknown;
		let hasPrimaryFailure = false;
		let executionResult: StreamExecutionResult | undefined;
		try {
			controller.signal.throwIfAborted();
			const stateKeys = new Set<string>();
			for (const sink of graph.sinks) {
				if (sink.restoreState || sink.commitCheckpoint) {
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
				if (
					workerSubtaskIndices(workerRuntime, "sink", sink.id, sink.parallelism)
						.length === 0
				)
					continue;
				const context = sinkContexts.get(sink.id)!;
				await sink.initialize?.(context);
				if (!sink.restoreState) {
					continue;
				}
				const state = await sink.restoreState({
					...context,
					hasPendingCheckpointCommit:
						checkpointSnapshot?.pendingSinkCommits.has(
							distributedWorkers
								? workerGroupCheckpointSinkId(
										sink.id,
										workerRuntime.workerIndex,
										workerRuntime.workerCount,
									)
								: sink.id,
						) ?? false,
				});
				if (state !== undefined) {
					restoredState.set(sink.stateKey, state);
				}
			}

			if (distributedWorkers && checkpointOptions) {
				workerRuntime.checkpoints.registerCommitter(
					async (sinkId, barrier, committable, hasPendingCheckpointCommit) => {
						const sink = graph.sinks.find(
							(candidate) => candidate.id === sinkId,
						);
						const context = sinkContexts.get(sinkId);
						if (!sink?.commitCheckpoint || !context) {
							throw new Error(
								`Sink ${sinkId} is unavailable for checkpoint commit`,
							);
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

			if (coordinator && checkpointSnapshot) {
				const recoveryContexts = new Map<number, SinkContext>();
				if (groupCheckpointSinks) {
					for (const entry of groupCheckpointSinks) {
						const context = sinkContexts.get(entry.sink.id);
						if (!context) continue;
						recoveryContexts.set(entry.checkpointSink.id, {
							...context,
							hasPendingCheckpointCommit:
								checkpointSnapshot.pendingSinkCommits.has(
									entry.checkpointSink.id,
								),
						});
					}
				} else {
					for (const [sinkId, context] of sinkContexts) {
						recoveryContexts.set(
							sinkId,
							checkpointSnapshot.pendingSinkCommits.has(sinkId)
								? { ...context, hasPendingCheckpointCommit: true }
								: context,
						);
					}
				}
				const recovered = await coordinator.recover(
					checkpointSnapshot,
					checkpointSinks,
					recoveryContexts,
				);
				for (const [key, state] of recovered) {
					restoredState.set(key, state);
				}
			}

			if (distributedWorkers && checkpointOptions) {
				if (workerRuntime.workerIndex === 0) {
					await workerRuntime.checkpoints.broadcastRecovered();
				} else {
					await workerRuntime.checkpoints.waitForRecovery(executionSignal);
				}
			}

			for (const sink of graph.sinks) {
				if (
					workerSubtaskIndices(workerRuntime, "sink", sink.id, sink.parallelism)
						.length === 0
				)
					continue;
				const context = sinkContexts.get(sink.id)!;
				await sink.open?.(context);
			}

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

			const streams = new Map<
				number,
				| AsyncIterable<StreamElement<unknown>>
				| AsyncBroadcast<StreamElement<unknown>>
			>();
			const streamsMayHaveSideOutputs = new Map<number, boolean>();
			for (const node of graph.nodes) {
				const parentStream =
					node.parents.length === 1 ? streams.get(node.parents[0]!) : undefined;
				const parentMayHaveSideOutputs = node.parents.some(
					(parent) => streamsMayHaveSideOutputs.get(parent) === true,
				);
				const canFuse =
					!distributedWorkers &&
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
					output =
						parentStream instanceof FusedRecordStream
							? new FusedRecordStream(
									parentStream.input,
									[...parentStream.stages, node],
									sourceContext,
								)
							: new FusedRecordStream(parentStream, [node], sourceContext);
				} else {
					const inputs = node.parents.map((parent) => {
						const stream = streams.get(parent)!;
						const input =
							stream instanceof AsyncBroadcast ? stream.subscribe() : stream;
						return streamsMayHaveSideOutputs.get(parent) === true &&
							node.sideOutputMode !== "accept"
							? dropSideOutputElements(input)
							: input;
					});
					output = node.create(inputs, sourceContext);
				}
				streamsMayHaveSideOutputs.set(node.id, node.sideOutputMode === "emit");
				const consumers = consumerCounts.get(node.id)!;
				streams.set(
					node.id,
					consumers > 1
						? new AsyncBroadcast(output, consumers, controller.signal)
						: output,
				);
			}

			await metricReporterRuntime.start();
			if (!distributedWorkers || workerRuntime.workerIndex === 0) {
				checkpointTriggers?.start();
			}
			const tasks = graph.sinks.map(async (sink) => {
				const stream = streams.get(sink.nodeId)!;
				const context = sinkContexts.get(sink.id)!;
				try {
					const subscribed =
						stream instanceof AsyncBroadcast ? stream.subscribe() : stream;
					const inputNode = graph.nodes.find((node) => node.id === sink.nodeId);
					const upstreamParallelism = inputNode!.parallelism;
					const distributed = workerRuntime && workerRuntime.workerCount > 1;
					const partitioner = sink.inputPartitioner ?? {
						kind:
							upstreamParallelism === sink.parallelism
								? ("forward" as const)
								: ("rebalance" as const),
					};
					const inputs =
						distributed || sink.writeParallel || sink.inputPartitioner
							? distributed
								? workerPartition(
										subscribed,
										partitioner,
										upstreamParallelism,
										sink.parallelism,
										context.signal,
										workerRuntime,
										`sink-input-${sink.id}`,
										"sink",
										sink.id,
									)
								: partitionStream(
										subscribed,
										partitioner,
										upstreamParallelism,
										sink.parallelism,
										context.signal,
									)
							: undefined;
					const localSinkSubtasks = workerSubtaskIndices(
						workerRuntime,
						"sink",
						sink.id,
						sink.parallelism,
					);
					if (distributed && localSinkSubtasks.length === 0) {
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
					if (checkpointOptions) {
						if (distributedWorkers) {
							await workerRuntime.checkpoints.finishSink(
								workerGroupCheckpointSinkId(
									sink.id,
									workerRuntime.workerIndex,
									workerRuntime.workerCount,
								),
							);
						} else {
							coordinator?.finishSink(sink.id);
						}
					}
					return { id: sink.id, name: sink.name, value };
				} catch (error) {
					await coordinator?.fail(
						error,
						checkpointTriggers?.currentCheckpointId(),
					);
					checkpointTriggers?.fail(error);
					if (!controller.signal.aborted) {
						hasPrimaryFailure = true;
						primaryFailure = error;
						controller.abort(error);
					}
					throw error;
				}
			});
			const settled = await Promise.allSettled(tasks);
			if (hasPrimaryFailure) {
				throw primaryFailure;
			}
			const failed = settled.find(
				(result): result is PromiseRejectedResult =>
					result.status === "rejected",
			);
			if (failed) {
				throw failed.reason;
			}
			const fulfilled = settled as PromiseFulfilledResult<
				SinkExecutionResult | undefined
			>[];
			await workerRuntime?.exchange.waitForExchanges();
			if (distributedWorkers && alignmentRegistrations.length > 0) {
				await workerRuntime.checkpoints.awaitWorkerGroupCompletion(
					controller.signal,
				);
			}
			executionResult = {
				jobName,
				executionId,
				durationMs: performance.now() - started,
				get metrics() {
					return metricRegistry.snapshot();
				},
				sinks: fulfilled.flatMap(({ value }) =>
					value === undefined ? [] : [value],
				),
			};
		} catch (error) {
			primaryFailure = error;
			hasPrimaryFailure = true;
		} finally {
			checkpointTriggers?.close();
			watermarkAlignment?.close();
			executionSignal?.removeEventListener("abort", abortExecution);
			if (!controller.signal.aborted) {
				controller.abort(new Error("Stream execution completed"));
			}
			const closing = await Promise.allSettled(
				graph.sinks.map(async (sink) => {
					if (
						workerSubtaskIndices(
							workerRuntime,
							"sink",
							sink.id,
							sink.parallelism,
						).length === 0
					)
						return;
					const context = sinkContexts.get(sink.id);
					if (context) await sink.close?.(context);
				}),
			);
			await metricReporterRuntime.close();
			if (!hasPrimaryFailure) {
				const closeFailure = closing.find(
					(result): result is PromiseRejectedResult =>
						result.status === "rejected",
				);
				if (closeFailure) throw closeFailure.reason;
			}
		}
		if (hasPrimaryFailure) throw primaryFailure;
		return executionResult!;
	}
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
