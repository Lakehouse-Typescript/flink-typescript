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
	callCheckpointStorage,
	FileSavepointStorage,
	MemoryCheckpointStorage,
	saveCheckpointSnapshot,
} from "./checkpoint-storage.js";
import { StreamGraphBuilder } from "./graph.js";
import type {
	StreamExecutionPlan,
	StreamSinkRegistration,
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
	SinkDeliveryGuarantee,
	SourceContext,
	StreamElement,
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
import { WorkerRecoveryStorage } from "./worker-recovery-storage.js";
import type { ExecutionGraph } from "./execution-attempt.js";

/** The value one sink produced in a finished job. */
export interface SinkExecutionResult {
	/** ID of the sink in its environment's job graph, counting from 1. */
	readonly id: number;
	/** The name the sink was registered under. */
	readonly name: string;
	/** What the sink's `write()` resolved to; `DataStreamSink.valueFrom()` reads it. */
	readonly value: unknown;
}

/** The result of a finished job, from `execute()` or `RunningStreamJob.completion`. */
export interface StreamExecutionResult {
	/** The name the job ran under. */
	readonly jobName: string;
	/** Identifies the run; see `SourceContext.executionId`. */
	readonly executionId: string;
	/** Milliseconds from the start of the run to its end, restarts included. */
	readonly durationMs: number;
	/** Results of the sinks that ran in this process, in the order they were added. */
	readonly sinks: readonly SinkExecutionResult[];
	/** Metrics of the final attempt, snapshotted again each time this is read. */
	readonly metrics: readonly MetricGroupSnapshot[];
}

/** Options for `execute()` and `submit()`. */
export interface StreamExecutionOptions {
	/**
	 * Cancels the job when it aborts. A cancelled job does not restart, and
	 * an already aborted signal fails the job before it starts.
	 */
	readonly signal?: AbortSignal;
	/**
	 * Runs this process's share of the job as one worker of a worker group.
	 * The APIs of `flink-typescript/worker` provide it.
	 */
	readonly workerRuntime?: WorkerRuntimeContext;
}

/** Options for `restoreFromSavepoint()`. */
export interface SavepointRestoreOptions {
	/**
	 * Skip saved state the job cannot restore, such as the state of removed
	 * operators, instead of failing. Defaults to false.
	 */
	readonly allowNonRestoredState?: boolean;
}

/**
 * A job started with `submit()`. Use it to wait for the result, cancel the
 * job, or save its state while it runs.
 */
export class RunningStreamJob {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		/**
		 * Resolves with the job's result when every sink has finished. Rejects
		 * when the job fails and no restart is left, or when it is cancelled.
		 */
		readonly completion: Promise<StreamExecutionResult>,
		private readonly cancellation: AbortController,
		private readonly savepointRequests: {
			trigger(path: string): Promise<string>;
		},
	) {}

	/**
	 * Cancels the job by aborting its signal with `reason`. The job stops
	 * without restarting, and `completion` rejects, normally with `reason`.
	 */
	cancel(reason: unknown = new Error("Stream execution cancelled")): void {
		this.cancellation.abort(reason);
	}

	/**
	 * Requests a savepoint at `path`, written from the next checkpoint that
	 * completes. Resolves with `path` once it is stored. Rejects when `path`
	 * is empty, when checkpointing is disabled, or when the job ends before
	 * another checkpoint completes.
	 */
	triggerSavepoint(path: string): Promise<string> {
		return this.savepointRequests.trigger(path);
	}
}

/** Options for `setRestartStrategy()`: a fixed number of restarts with a fixed delay. */
export interface FixedDelayRestartStrategyOptions {
	/** How many times a failed job restarts after its first attempt; 0 means never. */
	readonly maxAttempts: number;
	/** Milliseconds to wait before each restart. */
	readonly delayMs: number;
}

/**
 * Builds a streaming job and runs it. Create streams from the environment,
 * transform them, add sinks, then call `execute()` or `submit()`. An
 * environment runs one job at a time.
 *
 * @example
 * ```ts
 * const env = new StreamExecutionEnvironment();
 * const sink = env.fromElements(1, 2, 3).map((n) => n * 2).sinkTo(collectSink());
 * const result = await env.execute("doubles");
 * sink.valueFrom(result).map((record) => record.value); // [2, 4, 6]
 * ```
 */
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
	private readonly completedJobs = new Map<string, bigint>();

	/** The checkpoint interval in milliseconds, or `undefined` while checkpointing is off. */
	get checkpointIntervalMs(): number | undefined {
		return this.checkpointOptions?.intervalMs;
	}

	/** @internal The group supervisor uses the same restart policy as the job. */
	get configuredRestartStrategy():
		| FixedDelayRestartStrategyOptions
		| undefined {
		return this.restartStrategy && { ...this.restartStrategy };
	}

	/** Returns a new environment, the same as `new StreamExecutionEnvironment()`. */
	static getExecutionEnvironment(): StreamExecutionEnvironment {
		return new StreamExecutionEnvironment();
	}

	/**
	 * Creates a bounded stream of `values` whose source saves its position in
	 * checkpoints. A one-shot iterable, such as a generator object, can be
	 * read only once, so a restart fails, and so does a job that enables
	 * checkpointing. Pass an array or another repeatable iterable instead.
	 */
	fromCollection<T>(
		values: Iterable<T>,
		name = "Collection Source",
	): DataStream<T> {
		return this.fromSource(collectionSource(values), name);
	}

	/** Creates a bounded stream of the given values, like `fromCollection()`. */
	fromElements<T>(...values: readonly T[]): DataStream<T> {
		return this.fromCollection(values, "Elements Source");
	}

	/** Create a bounded inclusive sequence source over signed 64-bit bigint values. */
	fromSequence(from: bigint, to: bigint): DataStream<bigint> {
		return this.fromSource(sequenceSource(from, to), "Sequence Source");
	}

	/** Creates a stream from a source. The name defaults to "Source". */
	fromSource<T>(source: StreamSource<T>, name?: string): DataStream<T>;
	/**
	 * Creates a stream from a source and generates watermarks for it with
	 * `strategy`. A timestamp assigner on the strategy sets each record's
	 * timestamp first; without one, records keep the timestamps the source
	 * set. `WatermarkStrategy.noWatermarks()` without an assigner adds nothing.
	 */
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
		// Without an assigner, records keep the timestamps their source set.
		if (!assigner && strategy.kind === "none") return sourceStream;
		const timed = assigner
			? sourceStream.assignTimestamps(
					(event, previousTimestamp) => assigner(event, previousTimestamp),
					`${operatorName} Timestamp Assigner`,
				)
			: sourceStream;
		// The generator follows the watermarks the source itself emits.
		return timed.generateWatermarks(
			strategy,
			`${operatorName} Generator`,
			true,
		);
	}

	/** Creates a stream from a checkpointable source, like `fromSource()`. */
	fromCheckpointableSource<T>(
		source: CheckpointableStreamSource<T>,
		name = "Checkpointable Source",
	): DataStream<T> {
		return this.fromSource(source, name);
	}

	/**
	 * Creates a stream from an async iterable, or from a function that
	 * creates one for each execution attempt. A restart cannot read a
	 * one-shot iterable, such as an async generator object, again. The source
	 * cannot save its position, so a job that enables checkpointing fails
	 * when it starts.
	 */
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
		requestedDeliveryGuarantee?: SinkDeliveryGuarantee,
	): DataStreamSink<T, TValue> {
		const id = this.graph.addSink(
			nodeId,
			sink,
			name,
			inputPartitioner,
			requestedDeliveryGuarantee,
		);
		return new DataStreamSink<T, TValue>(id, nodeId, name, this);
	}

	/**
	 * Describes the job graph that `execute()` would run. Operators that feed
	 * no sink are left out.
	 *
	 * @throws Error when the job has no sink.
	 */
	executionPlan(): StreamExecutionPlan {
		return this.graph.executionPlan();
	}

	/**
	 * Sets how often, in milliseconds, watermark strategies emit periodic
	 * watermarks. Defaults to 200. With 0, periodic watermarks are off, so
	 * bounded out-of-orderness strategies emit only the final watermark at
	 * the end of input. Each execution attempt reads the value when it starts.
	 *
	 * @throws RangeError when `intervalMs` is not an integer from 0 to 2147483647.
	 */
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

	/** Returns the periodic watermark interval in milliseconds. */
	getAutoWatermarkInterval(): number {
		return this.autoWatermarkIntervalMs;
	}

	/**
	 * Enables checkpointing: sources start a checkpoint every `intervalMs`
	 * milliseconds, and a restarted attempt resumes from the latest completed
	 * checkpoint. Options merge with those set earlier. Without a storage,
	 * checkpoints stay in this environment's memory. A new environment can
	 * resume a job from its stored checkpoint. Repeating a completed job in
	 * this environment starts it again.
	 *
	 * @throws RangeError when `intervalMs` or `checkpointTimeoutMs` is not an
	 * integer from 1 to 2147483647, `minPauseBetweenCheckpointsMs` is not an
	 * integer from 0 to 2147483647, or `tolerableCheckpointFailures` is not a
	 * non-negative integer.
	 *
	 * @example
	 * ```ts
	 * const env = new StreamExecutionEnvironment()
	 *   .enableCheckpointing(5_000, {
	 *     storage: new FileCheckpointStorage("./checkpoints"),
	 *   })
	 *   .setRestartStrategy({ maxAttempts: 3, delayMs: 1_000 });
	 * ```
	 */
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

	/**
	 * Stores checkpoints in `storage`. When checkpointing is off, this also
	 * enables it with a 1000 ms interval.
	 */
	setCheckpointStorage(storage: StreamCheckpointStorage): this {
		this.checkpointOptions = {
			...this.checkpointOptions,
			intervalMs: this.checkpointOptions?.intervalMs ?? 1_000,
			storage,
		};
		return this;
	}

	/**
	 * Sets where operators keep managed state while a job runs, such as a
	 * `FileSpillStateBackend`. By default state stays in memory.
	 *
	 * @throws Error while a job is running.
	 */
	setStateBackend(stateBackend: StateBackend): this {
		if (this.executing) {
			throw new Error("Cannot configure state storage while a job is running");
		}
		this.stateBackend = stateBackend;
		return this;
	}

	/**
	 * Sets where savepoints are written and read. Defaults to a
	 * `FileSavepointStorage`, which treats savepoint paths as file paths.
	 */
	setSavepointStorage(storage: StreamSavepointStorage): this {
		this.savepointStorage = storage;
		return this;
	}

	/**
	 * Adds a metric reporter. Each execution attempt calls `factory` to create
	 * a reporter, which then reports every `options.intervalMs` milliseconds.
	 *
	 * @throws TypeError when `factory` or `options.onError` is not a function.
	 * @throws RangeError when `options.intervalMs` is not an integer from 1 to
	 * 2147483647.
	 */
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

	/**
	 * Makes the next `execute()` or `submit()` start from the savepoint at
	 * `path`; later runs do not. The run writes the savepoint's state into
	 * checkpoint storage, so checkpointing must be enabled. It fails when the
	 * savepoint does not exist or does not match the job, unless
	 * `allowNonRestoredState` lets it skip state.
	 *
	 * @throws Error while a job is running.
	 * @throws TypeError when `path` is empty.
	 */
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

	/**
	 * Writes a savepoint at `path` from the latest completed checkpoint of
	 * `jobName` in checkpoint storage, and resolves with `path`. Use it after
	 * a job ended; use `RunningStreamJob.triggerSavepoint()` while it runs.
	 * Rejects while a job is running, when the job has no completed
	 * checkpoint, when the checkpoint still has sink commits to finish, or
	 * when it does not match this environment's job graph.
	 */
	async createSavepoint(
		path: string,
		jobName = "typescript-flink-job",
	): Promise<string> {
		if (this.executing) {
			throw new Error("Create a savepoint from a running job handle");
		}
		const checkpointStorage =
			this.checkpointOptions?.storage ?? this.defaultCheckpointStorage;
		const snapshot = await callCheckpointStorage(
			() => checkpointStorage.load(jobName),
			{ jobName, operation: "load" },
		);
		if (!snapshot) {
			throw new Error(`Job ${jobName} has no completed checkpoint to save`);
		}
		if (
			snapshot.pendingSinkCommits.size !== 0 ||
			snapshot.pendingSinkCommitBatches?.length
		) {
			throw new Error(
				`Checkpoint ${snapshot.checkpointId} still has pending sink commits`,
			);
		}
		const graph = this.graph.executionGraph();
		const savepoint = checkpointToSavepoint(snapshot, graph);
		await this.savepointStorage.save(path, savepoint);
		return path;
	}

	/**
	 * Restarts a failed job up to `maxAttempts` times, `delayMs` after each
	 * failure. A cancelled job does not restart. Worker groups restart together.
	 * By default a failed job does not restart.
	 *
	 * @throws RangeError when `maxAttempts` is not a non-negative safe integer,
	 * or `delayMs` is not an integer from 0 to 2147483647.
	 */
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

	/**
	 * Runs the job and resolves with its result once every sink has finished.
	 * A failed attempt restarts as the restart strategy allows. Rejects when
	 * the job has no sink, when another job is running in the environment,
	 * when `options.signal` aborts, or when the job fails for good.
	 */
	async execute(
		jobName = "typescript-flink-job",
		options: StreamExecutionOptions = {},
	): Promise<StreamExecutionResult> {
		return this.runExecution(jobName, options);
	}

	/**
	 * Starts the job like `execute()` and returns a handle to cancel it,
	 * trigger savepoints, or wait for `completion`.
	 *
	 * @throws Error when another job is running in the environment, or the
	 * job has no sink.
	 */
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
		let graph: ReturnType<StreamGraphBuilder["executionGraph"]>;
		let graphSignature: string;
		try {
			if (this.executing) {
				throw new Error("This execution environment is already running a job");
			}
			if (options.workerRuntime) {
				validateWorkerRuntime(options.workerRuntime);
			}
			options.signal?.throwIfAborted();
			graph = this.graph.executionGraph();
			validateSinkDeliveryGuarantees(
				graph.sinks,
				this.checkpointOptions !== undefined,
			);
			graphSignature = executionGraphSignature(graph);
		} catch (error) {
			// The job ends before it starts: settle savepoint requests now.
			savepointRequests?.close(
				new Error("The job ended before another checkpoint completed"),
			);
			throw error;
		}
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
		const restoring = !!this.savepointToRestore;
		const freshRun = this.completedJobs.has(jobName) && !restoring;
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
			// Checkpoint IDs keep increasing across restarts.
			let lastUsedCheckpointId = options.workerRuntime?.lastCheckpointId ?? 0n;
			if (restoring) this.completedJobs.delete(jobName);
			let freshCheckpointFloor = this.completedJobs.get(jobName);
			if (
				freshCheckpointFloor !== undefined &&
				freshCheckpointFloor > lastUsedCheckpointId
			)
				lastUsedCheckpointId = freshCheckpointFloor;
			while (true) {
				const attempt = this.createAttempt(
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
					lastUsedCheckpointId,
					freshRun,
					freshCheckpointFloor,
				);
				try {
					// Waiting for upstream cleanup also keeps a restart from
					// overlapping the previous attempt's sources. The attempt
					// itself waits for its checkpoint saves, so the next one
					// loads storage only once they settled.
					const result = await runWithDetachedCleanups(() => attempt.run());
					this.completedJobs.set(jobName, attempt.lastUsedCheckpointId);
					return recordResultEnvironment(result, this);
				} catch (error) {
					lastUsedCheckpointId = attempt.lastUsedCheckpointId;
					freshCheckpointFloor = attempt.freshStartCheckpointId;
					if (options.signal?.aborted) {
						throw error;
					}
					if (distributedWorkers) {
						// The group supervisor restarts all workers together.
						throw error;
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
		await saveCheckpointSnapshot(checkpointStorage, {
			jobName,
			graphSignature,
			checkpointId: saved.checkpointId,
			states,
			pendingSinkCommits: new Map(),
		});
		this.savepointToRestore = undefined;
		return graphSignature;
	}

	private createAttempt(
		graph: ExecutionGraph,
		graphSignature: string,
		jobName: string,
		executionId: string,
		storageExecutionId: string,
		started: number,
		checkpointOptions: CheckpointOptions | undefined,
		executionSignal: AbortSignal | undefined,
		savepointRequests: RunningSavepointRequests | undefined,
		metricReporterRegistrations: readonly MetricReporterRegistration[],
		workerRuntime: WorkerRuntimeContext | undefined,
		lastUsedCheckpointId: bigint,
		freshRun: boolean,
		freshCheckpointFloor: bigint | undefined,
	): ExecutionAttempt {
		const storage = checkpointOptions?.storage ?? this.defaultCheckpointStorage;
		const checkpointStorage =
			workerRuntime &&
			workerRuntime.workerCount > 1 &&
			workerRuntime.workerIndex === 0 &&
			(this.restartStrategy?.maxAttempts ?? 0) > 0
				? new WorkerRecoveryStorage(
						storage,
						workerRuntime.checkpoints,
						workerRuntime.recoverySnapshot,
						workerRuntime.recoveryFileDigest,
					)
				: storage;
		return new ExecutionAttempt({
			graph,
			graphSignature,
			jobName,
			executionId,
			storageExecutionId,
			started,
			checkpointOptions,
			checkpointStorage,
			stateBackend: this.stateBackend,
			autoWatermarkIntervalMs: () => this.autoWatermarkIntervalMs,
			executionSignal,
			savepointRequests,
			metricReporterRegistrations,
			workerRuntime,
			lastUsedCheckpointId,
			freshRun,
			...(freshCheckpointFloor !== undefined && { freshCheckpointFloor }),
		});
	}
}

function validateSinkDeliveryGuarantees(
	sinks: readonly StreamSinkRegistration[],
	checkpointingEnabled: boolean,
): void {
	const guaranteeRank: Record<SinkDeliveryGuarantee, number> = {
		"at-least-once": 1,
		"exactly-once": 2,
	};
	for (const sink of sinks) {
		const requested = sink.requestedDeliveryGuarantee;
		if (!requested) continue;
		const declared = sink.deliveryGuarantee;
		if (!declared || guaranteeRank[declared] < guaranteeRank[requested]) {
			throw new Error(
				`Sink ${sink.name} does not declare support for the requested ` +
					`${requested} delivery guarantee`,
			);
		}
		if (requested === "exactly-once" && !checkpointingEnabled) {
			throw new Error(
				`Sink ${sink.name} requires checkpointing for the requested ` +
					"exactly-once delivery guarantee",
			);
		}
	}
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
