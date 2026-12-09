import { randomUUID } from "node:crypto";
import { runWithDetachedCleanups } from "./async-iterable.js";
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
	restoreSavepointState,
	RunningSavepointRequests,
} from "./savepoint-runtime.js";
import { validateCheckpointTriggerOptions } from "./checkpoint-triggers.js";
import {
	FileSavepointStorage,
	MemoryCheckpointStorage,
} from "./checkpoint-storage.js";
import { StreamGraphBuilder } from "./graph.js";
import type {
	StreamExecutionPlan,
	TransformNodeOptions,
	TwoInputTransformNodeOptions,
} from "./graph.js";
import type { StreamEdgePartitioner } from "./local-exchange.js";
import type { StateBackend } from "./managed-state.js";
import { WatermarkStrategy } from "./watermarks.js";
import { validateMetricReporterOptions } from "./metric-reporter-runtime.js";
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
	SourceContext,
	StreamSink,
	StreamSinkFactory,
	StreamSource,
} from "./types.js";
import type {
	CheckpointOptions,
	StreamCheckpointStorage,
	StreamSavepointStorage,
} from "./checkpoint-storage.js";
import { ExecutionAttempt } from "./execution-attempt.js";
import type { ExecutionGraph } from "./execution-attempt.js";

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

export interface SavepointRestoreOptions {
	readonly allowNonRestoredState?: boolean;
}

export class RunningStreamJob {
	/** @internal Created by the stream API, not by callers. */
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

	/** @internal Builds the job graph for the stream API. */
	stream<T>(
		nodeId: number,
		parallelismTargets: readonly number[] = [],
	): DataStream<T> {
		return new DataStream<T>(this, nodeId, undefined, parallelismTargets);
	}

	/** @internal Builds the job graph for the stream API. */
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

	/** @internal Builds the job graph for the stream API. */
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

	/** @internal Builds the job graph for the stream API. */
	setNodeParallelism(nodeId: number, parallelism: number): void {
		this.graph.setParallelism(nodeId, parallelism);
	}

	/** @internal Builds the job graph for the stream API. */
	setNodeMaxParallelism(nodeId: number, maxParallelism: number): void {
		this.graph.setMaxParallelism(nodeId, maxParallelism);
	}

	/** @internal Builds the job graph for the stream API. */
	markNodeKeyedStateful(nodeId: number): void {
		this.graph.markNodeKeyedStateful(nodeId);
	}

	/** @internal Builds the job graph for the stream API. */
	setSinkParallelism(sinkId: number, parallelism: number): void {
		this.graph.setSinkParallelism(sinkId, parallelism);
	}

	/** @internal Builds the job graph for the stream API. */
	setNodeUid(nodeId: number, uid: string): void {
		this.graph.setUid(nodeId, uid);
	}

	/** @internal Builds the job graph for the stream API. */
	addUnion(inputIds: readonly number[], name: string): number {
		return this.graph.addUnion(inputIds, name);
	}

	/** @internal Builds the job graph for the stream API. */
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
