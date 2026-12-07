import { randomUUID } from "node:crypto";
import { AsyncBroadcast } from "./async-broadcast.js";
import {
	mergeStreamElements,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	readStreamIteratorNext,
} from "./async-iterable.js";
import type { StreamFastNextIterator } from "./async-iterable.js";
import { DataStream, DataStreamSink } from "./data-stream.js";
import { CheckpointCoordinator } from "./checkpoint-coordinator.js";
import type { CheckpointSink } from "./checkpoint-coordinator.js";
import {
	attachCheckpointTriggers,
	CheckpointTriggerCoordinator,
} from "./checkpoint-triggers.js";
import {
	checkpointStateKey,
	cloneCheckpointState,
	FileSavepointStorage,
	MemoryCheckpointStorage,
} from "./checkpoint-storage.js";
import { StreamGraphBuilder } from "./graph.js";
import type {
	StreamExecutionPlan,
	StreamInputDistribution,
	StreamInputPartitioning,
	StreamSinkRegistration,
	StreamNode,
	StreamNodeStateRescaler,
} from "./graph.js";
import {
	FLINK_KEY_GROUP_HASH_ALGORITHM,
	partitionStream,
	validateParallelism,
	workerPartition,
	workerSubtaskIndices,
} from "./local-exchange.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import type { StreamEdgePartitioner } from "./local-exchange.js";
import { parallelSinkStateParallelism } from "./sink-runtime.js";
import { UnsupportedOperatorStateRedistributionError } from "./managed-state.js";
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
	ParallelCheckpointableStreamSource,
	StreamElement,
	StreamRecord,
	SinkContext,
	SourceContext,
	StreamSink,
	StreamSinkFactory,
	StreamSource,
} from "./types.js";
import { isPromiseLike } from "./types.js";
import type {
	CheckpointOptions,
	StreamCheckpointSnapshot,
	StreamCheckpointStorage,
	StreamSavepointSnapshot,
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

	[Symbol.asyncIterator](): AsyncIterator<StreamElement<unknown>> &
		StreamFastNextIterator<StreamElement<unknown>> {
		const stages = this.stages.map((node) => {
			const operatorContext: SourceContext = {
				...this.context,
				...(node.maxParallelism !== undefined && {
					maxParallelism: node.maxParallelism,
				}),
				metricGroup: operatorMetricGroup(
					this.context.metricGroup,
					node.id,
					node.name,
				),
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
		});
		const processFrom = (
			element: StreamElement<unknown>,
			start: number,
		):
			| StreamElement<unknown>
			| undefined
			| PromiseLike<StreamElement<unknown> | undefined> => {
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
							return processFrom(record, index + 1);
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
						return processFrom(next, index + 1);
					});
				}
				current = processed;
				if (current === undefined) return undefined;
				if ("kind" in current) stage.metrics.recordOutput(current);
				else stage.metrics.recordRecordOutput();
			}
			return current;
		};
		let transform = (element: StreamElement<unknown>) =>
			processFrom(element, 0);
		const synchronousRecordStages =
			stages.length > 0 &&
			stages.every((stage) => stage.processElementInPlaceSync);
		if (stages.length === 2 && !synchronousRecordStages) {
			const first = stages[0]!;
			const second = stages[1]!;
			const processFirst = first.processElementInPlace;
			const processSecond = second.processElementInPlace;
			if (processFirst && processSecond) {
				transform = (element) => {
					if ("kind" in element) return processFrom(element, 0);
					const record = element as StreamRecord<unknown>;
					first.metrics.recordRecordInput();
					const firstResult = processFirst(record, first.context);
					if (isPromiseLike(firstResult)) {
						return Promise.resolve(firstResult).then(() => {
							first.metrics.recordRecordOutput();
							second.metrics.recordRecordInput();
							const secondResult = processSecond(record, second.context);
							return isPromiseLike(secondResult)
								? Promise.resolve(secondResult).then(() => {
										second.metrics.recordRecordOutput();
										return record;
									})
								: (second.metrics.recordRecordOutput(), record);
						});
					}
					first.metrics.recordRecordOutput();
					second.metrics.recordRecordInput();
					const secondResult = processSecond(record, second.context);
					return isPromiseLike(secondResult)
						? Promise.resolve(secondResult).then(() => {
								second.metrics.recordRecordOutput();
								return record;
							})
						: (second.metrics.recordRecordOutput(), record);
				};
			}
		}
		const upstream = this.input[Symbol.asyncIterator]();
		const upstreamFastNext = (
			upstream as AsyncIterator<StreamElement<unknown>> &
				StreamFastNextIterator<StreamElement<unknown>>
		)[STREAM_FAST_NEXT];
		let completed = false;
		let fastRecordsOnly = false;
		let pendingFastResult:
			| PromiseLike<StreamElement<unknown> | undefined>
			| undefined;
		let pendingFastInput: StreamElement<unknown> | undefined;
		const done = (value?: unknown): IteratorResult<StreamElement<unknown>> => ({
			value: value as StreamElement<unknown> | undefined,
			done: true,
		});
		const yielded = (
			value: StreamElement<unknown>,
		): IteratorResult<StreamElement<unknown>> => ({ value, done: false });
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
		):
			| IteratorResult<StreamElement<unknown>>
			| Promise<IteratorResult<StreamElement<unknown>>> => {
			if (result.done) {
				completed = true;
				return done();
			}
			let processed:
				| StreamElement<unknown>
				| undefined
				| PromiseLike<StreamElement<unknown> | undefined>;
			try {
				processed = transform(result.value);
			} catch (error) {
				return fail(error);
			}
			return isPromiseLike(processed)
				? Promise.resolve(processed).then(
						(value) =>
							value === undefined
								? next()
								: value === result.value
									? result
									: yielded(value),
						fail,
					)
				: processed === undefined
					? next()
					: processed === result.value
						? result
						: yielded(processed);
		};
		const next = ():
			| IteratorResult<StreamElement<unknown>>
			| Promise<IteratorResult<StreamElement<unknown>>> => {
			if (completed) return done();
			if (pendingFastResult) {
				const pending = pendingFastResult;
				const input = pendingFastInput;
				pendingFastResult = undefined;
				pendingFastInput = undefined;
				return Promise.resolve(pending).then(
					(value) =>
						value === undefined
							? next()
							: yielded(value === input ? input! : value),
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
						return done();
					}
					let processed:
						| StreamElement<unknown>
						| undefined
						| PromiseLike<StreamElement<unknown> | undefined>;
					try {
						processed = transform(result.value);
					} catch (error) {
						return fail(error);
					}
					if (isPromiseLike(processed)) {
						return Promise.resolve(processed).then(
							(value) =>
								value === undefined
									? next()
									: value === result.value
										? result
										: yielded(value),
							fail,
						);
					}
					if (processed === undefined) continue;
					return processed === result.value ? result : yielded(processed);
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
					if (
						!fastRecordsOnly &&
						(upstream as StreamFastNextIterator<StreamElement<unknown>>)[
							STREAM_FAST_NEXT_RECORDS_ONLY
						] === true
					) {
						fastRecordsOnly = true;
					}
					if (fastRecordsOnly && synchronousRecordStages) {
						const record = element as StreamRecord<unknown>;
						if (stages.length === 2) {
							const first = stages[0]!;
							const second = stages[1]!;
							first.metrics.recordRecordInput();
							first.processElementInPlace!(record, first.context);
							first.metrics.recordRecordOutput();
							second.metrics.recordRecordInput();
							second.processElementInPlace!(record, second.context);
							second.metrics.recordRecordOutput();
						} else
							for (const stage of stages) {
								stage.metrics.recordRecordInput();
								stage.processElementInPlace!(record, stage.context);
								stage.metrics.recordRecordOutput();
							}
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
		return {
			next: next as AsyncIterator<StreamElement<unknown>>["next"],
			get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
				return (
					stages.every((stage) => stage.processElementInPlace !== undefined) &&
					(upstream as StreamFastNextIterator<StreamElement<unknown>>)[
						STREAM_FAST_NEXT_RECORDS_ONLY
					] === true
				);
			},
			[STREAM_FAST_NEXT]: fastNext,
			async return(
				value?: unknown,
			): Promise<IteratorResult<StreamElement<unknown>>> {
				if (!completed) {
					completed = true;
					await close();
				}
				return done(value);
			},
			async throw(
				error?: unknown,
			): Promise<IteratorResult<StreamElement<unknown>>> {
				if (!completed) {
					completed = true;
					await close();
				}
				throw error;
			},
		};
	}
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
		if (strategy && strategy.kind !== "none" && !strategy.timestampAssigner) {
			throw new Error(
				"A source watermark strategy requires a timestamp assigner",
			);
		}
		const sourceNodeId = this.graph.addSource(sourceName, source);
		const sourceStream = this.stream<T>(
			sourceNodeId,
			strategy ? [sourceNodeId] : [],
		);
		if (!strategy?.timestampAssigner) return sourceStream;
		return sourceStream.assignTimestampsAndWatermarks(
			(event) => strategy.timestampAssigner!(event),
			strategy,
			`${sourceName} Timestamps and Watermarks`,
		);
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
		const create = typeof source === "function" ? source : () => source;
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
	): number {
		return this.graph.addTwoInputTransform(
			inputIds,
			name,
			transform,
			parallelism,
			rescaleState,
			inputDistributions,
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
		const options =
			typeof optionsOrIntervalMs === "number"
				? { intervalMs: optionsOrIntervalMs, ...settings }
				: optionsOrIntervalMs;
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
					return await this.executeAttempt(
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
					);
				} catch (error) {
					if (options.signal?.aborted) {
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
									.catch((error) => checkpointTriggers?.fail(error));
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
			for (const node of graph.nodes) {
				const parentStream =
					node.parents.length === 1 ? streams.get(node.parents[0]!) : undefined;
				const canFuse =
					!distributedWorkers &&
					node.processElement !== undefined &&
					node.parallelizable &&
					node.parallelism === 1 &&
					node.inputPartitioning === undefined &&
					node.watermarkAlignment === undefined &&
					node.rescaleState === undefined &&
					!node.keyedStateful &&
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
						return stream instanceof AsyncBroadcast
							? stream.subscribe()
							: stream;
					});
					output = node.create(inputs, sourceContext);
				}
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

interface CollectionSourceProgressModel {
	readonly parallelism: number;
	readonly positions: readonly number[];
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

interface CollectionSourceCheckpoint {
	readonly version: 2;
	readonly position: number;
	readonly completed: readonly CollectionSourceProgressModel[];
}

interface SequenceSourceRange {
	readonly from: bigint;
	readonly to: bigint;
}

interface SequenceCompletedInterval {
	readonly from: bigint;
	readonly to: bigint;
}

interface SequenceSourceCheckpoint {
	readonly version: 1;
	readonly splitFrom: bigint;
	readonly splitTo: bigint;
	readonly nextValue: bigint;
	readonly completed: readonly SequenceCompletedInterval[];
}

const minimumSequenceValue = -(1n << 63n);
const maximumSequenceValue = (1n << 63n) - 1n;

function sequenceSource(
	from: bigint,
	to: bigint,
): ParallelCheckpointableStreamSource<bigint> {
	validateSequenceBounds(from, to);
	const singleReader = sequenceSubtaskSource(from, to, { from, to }, undefined);
	return {
		...singleReader,
		async rescaleSubtaskStates(oldParallelism, newParallelism, states) {
			validateParallelism(oldParallelism);
			validateParallelism(newParallelism);
			if (states.size !== oldParallelism) {
				throw new Error(
					"Sequence source rescaling requires state from every reader",
				);
			}
			const snapshots = new Array<SequenceSourceCheckpoint | undefined>(
				oldParallelism,
			);
			for (const [subtaskIndex, value] of states) {
				const readerIndex = sequenceSourceReaderIndex(
					subtaskIndex,
					oldParallelism,
				);
				snapshots[readerIndex] = readSequenceSourceCheckpoint(
					value,
					from,
					to,
					sequenceSourceRange(from, to, oldParallelism, readerIndex),
				);
			}
			const previousCompleted = snapshots[0]!.completed;
			if (
				snapshots.some(
					(snapshot) =>
						!sameSequenceIntervals(snapshot!.completed, previousCompleted),
				)
			) {
				throw new Error(
					"Sequence source readers contain inconsistent completed ranges",
				);
			}
			const completed = normalizeSequenceIntervals(
				[
					...previousCompleted,
					...snapshots.flatMap((snapshot, index) => {
						const range = sequenceSourceRange(from, to, oldParallelism, index);
						const lastCompleted = snapshot!.nextValue - 1n;
						return range.from <= range.to && lastCompleted >= range.from
							? [{ from: range.from, to: lastCompleted }]
							: [];
					}),
				],
				from,
				to,
			);
			return new Map(
				Array.from({ length: newParallelism }, (_, index) => {
					const range = sequenceSourceRange(from, to, newParallelism, index);
					return [
						newParallelism === 1 ? undefined : index,
						createSequenceSourceCheckpoint(range, range.from, completed),
					];
				}),
			);
		},
		async createSubtaskSources(parallelism, _context, restoredStates) {
			validateParallelism(parallelism);
			return Array.from({ length: parallelism }, (_, index) =>
				sequenceSubtaskSource(
					from,
					to,
					sequenceSourceRange(from, to, parallelism, index),
					restoredStates[index],
				),
			);
		},
	};
}

function sequenceSubtaskSource(
	from: bigint,
	to: bigint,
	range: SequenceSourceRange,
	restoredState: unknown,
): CheckpointableStreamSource<bigint> {
	let nextValue = range.from;
	let completed: readonly SequenceCompletedInterval[] = [];
	return {
		supportsRestore: true,
		open(context) {
			if (!context.checkpointingEnabled) {
				nextValue = range.from;
				completed = [];
			}
			return (async function* () {
				while (nextValue <= range.to) {
					const value = nextValue;
					nextValue += 1n;
					if (sequenceValueCompleted(value, completed)) continue;
					yield value;
				}
			})();
		},
		snapshotState() {
			return createSequenceSourceCheckpoint(range, nextValue, completed);
		},
		restoreState(state) {
			const snapshot = readSequenceSourceCheckpoint(
				state === undefined ? restoredState : state,
				from,
				to,
				range,
			);
			nextValue = snapshot.nextValue;
			completed = snapshot.completed;
		},
	};
}

function sequenceSourceRange(
	from: bigint,
	to: bigint,
	parallelism: number,
	subtaskIndex: number,
): SequenceSourceRange {
	const count = to - from + 1n;
	const divisor = BigInt(parallelism);
	const baseLength = count / divisor;
	const remainder = count % divisor;
	const index = BigInt(subtaskIndex);
	const length = baseLength + (index < remainder ? 1n : 0n);
	if (length === 0n) return { from: 0n, to: -1n };
	const offset = index * baseLength + (index < remainder ? index : remainder);
	const splitFrom = from + offset;
	return { from: splitFrom, to: splitFrom + length - 1n };
}

function createSequenceSourceCheckpoint(
	range: SequenceSourceRange,
	nextValue: bigint,
	completed: readonly SequenceCompletedInterval[],
): SequenceSourceCheckpoint {
	return {
		version: 1,
		splitFrom: range.from,
		splitTo: range.to,
		nextValue,
		completed,
	};
}

function readSequenceSourceCheckpoint(
	value: unknown,
	from: bigint,
	to: bigint,
	range: SequenceSourceRange,
): SequenceSourceCheckpoint {
	if (value === undefined) {
		return createSequenceSourceCheckpoint(range, range.from, []);
	}
	if (!value || typeof value !== "object") {
		throw new Error("Invalid restored sequence source checkpoint");
	}
	const snapshot = value as Partial<SequenceSourceCheckpoint>;
	const maximumNextValue = range.from <= range.to ? range.to + 1n : range.from;
	if (
		snapshot.version !== 1 ||
		snapshot.splitFrom !== range.from ||
		snapshot.splitTo !== range.to ||
		typeof snapshot.nextValue !== "bigint" ||
		snapshot.nextValue < range.from ||
		snapshot.nextValue > maximumNextValue ||
		!Array.isArray(snapshot.completed)
	) {
		throw new Error("Invalid restored sequence source checkpoint");
	}
	return createSequenceSourceCheckpoint(
		range,
		snapshot.nextValue,
		normalizeSequenceIntervals(snapshot.completed, from, to),
	);
}

function normalizeSequenceIntervals(
	intervals: readonly SequenceCompletedInterval[],
	from: bigint,
	to: bigint,
): SequenceCompletedInterval[] {
	const ordered = intervals
		.map((interval) => {
			if (
				!interval ||
				typeof interval !== "object" ||
				typeof interval.from !== "bigint" ||
				typeof interval.to !== "bigint" ||
				interval.from < from ||
				interval.to > to ||
				interval.from > interval.to
			) {
				throw new Error("Invalid completed sequence source range");
			}
			return { from: interval.from, to: interval.to };
		})
		.sort((left, right) =>
			left.from < right.from ? -1 : left.from > right.from ? 1 : 0,
		);
	const result: SequenceCompletedInterval[] = [];
	for (const interval of ordered) {
		const previous = result.at(-1);
		if (previous && interval.from <= previous.to + 1n) {
			result[result.length - 1] = {
				from: previous.from,
				to: interval.to > previous.to ? interval.to : previous.to,
			};
		} else {
			result.push(interval);
		}
	}
	return result;
}

function sameSequenceIntervals(
	left: readonly SequenceCompletedInterval[],
	right: readonly SequenceCompletedInterval[],
): boolean {
	return (
		left.length === right.length &&
		left.every(
			(interval, index) =>
				interval.from === right[index]?.from &&
				interval.to === right[index]?.to,
		)
	);
}

function sequenceValueCompleted(
	value: bigint,
	intervals: readonly SequenceCompletedInterval[],
): boolean {
	return intervals.some(
		(interval) => value >= interval.from && value <= interval.to,
	);
}

function sequenceSourceReaderIndex(
	subtaskIndex: number | undefined,
	parallelism: number,
): number {
	const readerIndex = subtaskIndex ?? 0;
	if (
		!Number.isSafeInteger(readerIndex) ||
		readerIndex < 0 ||
		readerIndex >= parallelism ||
		(parallelism > 1 && subtaskIndex === undefined)
	) {
		throw new Error("Sequence source state contains an invalid reader index");
	}
	return readerIndex;
}

function validateSequenceBounds(from: bigint, to: bigint): void {
	if (typeof from !== "bigint" || typeof to !== "bigint") {
		throw new TypeError("Sequence source bounds must be bigints");
	}
	if (
		from < minimumSequenceValue ||
		from > maximumSequenceValue ||
		to < minimumSequenceValue ||
		to > maximumSequenceValue
	) {
		throw new RangeError(
			"Sequence source bounds must fit in a signed 64-bit integer",
		);
	}
	if (from > to) throw new RangeError("Sequence source 'from' must be <= 'to'");
}

function collectionSource<T>(
	values: Iterable<T>,
	supportsRestoreOverride?: boolean,
): ParallelCheckpointableStreamSource<T> {
	const supportsRestore =
		supportsRestoreOverride ??
		(values[Symbol.iterator]() as unknown) !== values;
	return {
		...collectionSourceReader(values, undefined, supportsRestore),
		async rescaleSubtaskStates(oldParallelism, newParallelism, states) {
			validateParallelism(oldParallelism);
			validateParallelism(newParallelism);
			if (!supportsRestore) {
				throw new Error(
					"Collection source rescaling requires a repeatable iterable",
				);
			}
			if (states.size !== oldParallelism) {
				throw new Error(
					"Collection source rescaling requires state from every reader",
				);
			}
			const positions = new Array<number | undefined>(oldParallelism);
			const models = new Map<string, CollectionSourceProgressModel>();
			for (const [subtaskIndex, state] of states) {
				const readerIndex = collectionSourceReaderIndex(
					subtaskIndex,
					oldParallelism,
				);
				const snapshot = readCollectionSourceCheckpoint(state);
				positions[readerIndex] = snapshot.position;
				for (const model of snapshot.completed) {
					models.set(collectionSourceModelKey(model), model);
				}
			}
			const currentProgress = {
				parallelism: oldParallelism,
				positions: positions as number[],
			};
			const completedModels = normalizeCollectionSourceModels([
				...models.values(),
				currentProgress,
			]);
			return new Map(
				Array.from({ length: newParallelism }, (_, index) => [
					newParallelism === 1 ? undefined : index,
					{
						version: 2 as const,
						position: 0,
						completed: completedModels,
					} satisfies CollectionSourceCheckpoint,
				]),
			);
		},
		async createSubtaskSources(parallelism) {
			validateParallelism(parallelism);
			const partitions = Array.from({ length: parallelism }, () => [] as T[]);
			const partitionGlobalIndices = Array.from(
				{ length: parallelism },
				() => [] as number[],
			);
			let index = 0;
			for (const value of values) {
				if (!Number.isSafeInteger(index)) {
					throw new RangeError(
						"Collection source exceeds safe integer indexing",
					);
				}
				const owner = index % parallelism;
				partitions[owner]?.push(value);
				partitionGlobalIndices[owner]?.push(index);
				index += 1;
			}
			return partitions.map((partition, subtaskIndex) =>
				collectionSourceReader(
					partition,
					partitionGlobalIndices[subtaskIndex]!,
					supportsRestore,
				),
			);
		},
	};
}

function collectionSourceReader<T>(
	values: Iterable<T>,
	globalIndices: readonly number[] | undefined,
	supportsRestore: boolean,
): CheckpointableStreamSource<T> {
	let position = 0;
	let completed: CollectionSourceProgressModel[] = [];
	return {
		supportsRestore,
		open(context) {
			if (!context.checkpointingEnabled) {
				position = 0;
				completed = [];
			}
			const start = position;
			return (async function* () {
				let index = 0;
				for (const value of values) {
					const currentIndex = index;
					if (!Number.isSafeInteger(currentIndex)) {
						throw new RangeError(
							"Collection source exceeds safe integer indexing",
						);
					}
					const globalIndex = globalIndices?.[currentIndex] ?? currentIndex;
					index += 1;
					position = currentIndex + 1;
					if (
						currentIndex < start ||
						collectionSourceIndexCompleted(globalIndex as number, completed)
					) {
						continue;
					}
					yield value;
				}
			})();
		},
		snapshotState() {
			return {
				version: 2,
				position,
				completed: normalizeCollectionSourceModels(completed),
			} satisfies CollectionSourceCheckpoint;
		},
		restoreState(state) {
			const snapshot = readCollectionSourceCheckpoint(state);
			position = snapshot.position;
			completed = [...snapshot.completed];
		},
	};
}

function readCollectionSourceCheckpoint(
	value: unknown,
): CollectionSourceCheckpoint {
	if (value === undefined) {
		return { version: 2, position: 0, completed: [] };
	}
	if (typeof value === "number") {
		if (!Number.isSafeInteger(value) || value < 0) {
			throw new Error("Invalid restored collection source position");
		}
		return { version: 2, position: value, completed: [] };
	}
	if (!value || typeof value !== "object") {
		throw new Error("Invalid restored collection source checkpoint");
	}
	const snapshot = value as Partial<CollectionSourceCheckpoint>;
	if (
		snapshot.version !== 2 ||
		!Number.isSafeInteger(snapshot.position) ||
		snapshot.position! < 0 ||
		!Array.isArray(snapshot.completed)
	) {
		throw new Error("Invalid restored collection source checkpoint");
	}
	return {
		version: 2,
		position: snapshot.position!,
		completed: normalizeCollectionSourceModels(snapshot.completed),
	};
}

function normalizeCollectionSourceModels(
	models: readonly CollectionSourceProgressModel[],
): CollectionSourceProgressModel[] {
	const merged = new Map<number, number[]>();
	for (const model of models) {
		if (!model || typeof model !== "object") {
			throw new Error("Invalid collection source progress model");
		}
		const parallelism = validateParallelism(model.parallelism);
		if (
			!Array.isArray(model.positions) ||
			model.positions.length !== parallelism
		) {
			throw new Error("Invalid collection source reader positions");
		}
		let positions = merged.get(parallelism);
		if (!positions) {
			positions = new Array<number>(parallelism).fill(0);
			merged.set(parallelism, positions);
		}
		for (let index = 0; index < parallelism; index += 1) {
			const position = model.positions[index];
			if (!Number.isSafeInteger(position) || position! < 0) {
				throw new Error("Invalid collection source reader position");
			}
			positions[index] = Math.max(positions[index]!, position!);
		}
	}
	return [...merged.entries()]
		.sort(([left], [right]) => left - right)
		.map(([parallelism, positions]) => ({ parallelism, positions }));
}

function collectionSourceModelKey(
	model: CollectionSourceProgressModel,
): string {
	return JSON.stringify([model.parallelism, model.positions]);
}

function collectionSourceReaderIndex(
	subtaskIndex: number | undefined,
	parallelism: number,
): number {
	if (parallelism === 1 && subtaskIndex === undefined) {
		return 0;
	}
	if (
		subtaskIndex === undefined ||
		!Number.isSafeInteger(subtaskIndex) ||
		subtaskIndex < 0 ||
		subtaskIndex >= parallelism
	) {
		throw new Error("Collection source state contains an invalid reader index");
	}
	return subtaskIndex;
}

function collectionSourceIndexCompleted(
	globalIndex: number,
	models: readonly CollectionSourceProgressModel[],
): boolean {
	return models.some((model) => {
		const owner = globalIndex % model.parallelism;
		const localIndex = Math.floor(globalIndex / model.parallelism);
		return localIndex < model.positions[owner]!;
	});
}

function legacyExecutionGraphSignature(graph: {
	readonly nodes: readonly {
		readonly id: number;
		readonly name: string;
		readonly uid: string;
		readonly uidIsExplicit: boolean;
		readonly stateKind: "source" | "operator";
		readonly parallelism: number;
		readonly maxParallelism?: number;
		readonly maxParallelismExplicit?: boolean;
		readonly keyedStateful?: boolean;
		readonly parents: readonly number[];
		readonly inputPartitioning?: StreamInputPartitioning;
		readonly inputPartitionings?: readonly (
			| StreamInputPartitioning
			| undefined
		)[];
	}[];
	readonly sinks: readonly {
		readonly id: number;
		readonly nodeId: number;
		readonly name: string;
		readonly stateKey: string;
		readonly parallelism: number;
		readonly inputPartitioning?: StreamEdgePartitioner["kind"];
	}[];
}): string {
	return `v7:${JSON.stringify({
		nodes: graph.nodes.map(
			({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				parents,
				inputPartitioning,
				inputPartitionings,
			}) => ({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				parents,
				...(inputPartitioning && { inputPartitioning }),
				...(inputPartitionings && { inputPartitionings }),
			}),
		),
		sinks: graph.sinks.map(
			({ id, nodeId, name, stateKey, parallelism, inputPartitioning }) => ({
				id,
				nodeId,
				name,
				stateKey,
				parallelism,
				...(inputPartitioning && { inputPartitioning }),
			}),
		),
	})}`;
}

function executionGraphSignature(
	graph: Parameters<typeof legacyExecutionGraphSignature>[0],
): string {
	return `v9:${JSON.stringify({
		keyGroupHashAlgorithm: FLINK_KEY_GROUP_HASH_ALGORITHM,
		nodes: graph.nodes.map(
			({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				maxParallelism,
				parents,
				inputPartitioning,
				inputPartitionings,
			}) => ({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				...(maxParallelism !== undefined && { maxParallelism }),
				parents,
				...(inputPartitioning && { inputPartitioning }),
				...(inputPartitionings && { inputPartitionings }),
			}),
		),
		sinks: graph.sinks.map(
			({ id, nodeId, name, stateKey, parallelism, inputPartitioning }) => ({
				id,
				nodeId,
				name,
				stateKey,
				parallelism,
				...(inputPartitioning && { inputPartitioning }),
			}),
		),
	})}`;
}

function legacyFNVKeyGroupExecutionGraphSignature(
	graph: Parameters<typeof legacyExecutionGraphSignature>[0],
): string {
	return `v8:${JSON.stringify({
		nodes: graph.nodes.map(
			({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				maxParallelism,
				parents,
				inputPartitioning,
				inputPartitionings,
			}) => ({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				...(maxParallelism !== undefined && { maxParallelism }),
				parents,
				...(inputPartitioning && { inputPartitioning }),
				...(inputPartitionings && { inputPartitionings }),
			}),
		),
		sinks: graph.sinks.map(
			({ id, nodeId, name, stateKey, parallelism, inputPartitioning }) => ({
				id,
				nodeId,
				name,
				stateKey,
				parallelism,
				...(inputPartitioning && { inputPartitioning }),
			}),
		),
	})}`;
}

function executionGraphTopologySignature(graph: {
	readonly nodes: readonly {
		readonly id: number;
		readonly name: string;
		readonly uid: string;
		readonly uidIsExplicit: boolean;
		readonly stateKind: "source" | "operator";
		readonly parents: readonly number[];
		readonly inputPartitioning?: StreamInputPartitioning;
		readonly inputPartitionings?: readonly (
			| StreamInputPartitioning
			| undefined
		)[];
	}[];
	readonly sinks: readonly {
		readonly id: number;
		readonly nodeId: number;
		readonly name: string;
		readonly stateKey: string;
		readonly inputPartitioning?: StreamEdgePartitioner["kind"];
	}[];
}): string {
	return `topology-v1:${JSON.stringify({
		nodes: graph.nodes.map(
			({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parents,
				inputPartitioning,
				inputPartitionings,
			}) => ({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parents,
				...(inputPartitioning && { inputPartitioning }),
				...(inputPartitionings && { inputPartitionings }),
			}),
		),
		sinks: graph.sinks.map(
			({ id, nodeId, name, stateKey, inputPartitioning }) => ({
				id,
				nodeId,
				name,
				stateKey,
				...(inputPartitioning && { inputPartitioning }),
			}),
		),
	})}`;
}

class RunningSavepointRequests {
	private readonly requests: {
		readonly path: string;
		readonly resolve: (path: string) => void;
		readonly reject: (error: unknown) => void;
	}[] = [];
	private closed = false;

	constructor(
		private readonly storage: StreamSavepointStorage,
		private readonly graph: ReturnType<StreamGraphBuilder["executionGraph"]>,
		private readonly checkpointingEnabled: boolean,
	) {}

	trigger(path: string): Promise<string> {
		if (typeof path !== "string" || path.trim().length === 0) {
			return Promise.reject(new TypeError("Savepoint path must not be empty"));
		}
		if (!this.checkpointingEnabled) {
			return Promise.reject(
				new Error("Enable checkpointing before triggering a savepoint"),
			);
		}
		if (this.closed) {
			return Promise.reject(new Error("The stream job is no longer running"));
		}
		return new Promise((resolve, reject) => {
			this.requests.push({ path, resolve, reject });
		});
	}

	checkpointCompleted(snapshot: StreamCheckpointSnapshot): void {
		const requests = this.requests.splice(0);
		if (requests.length === 0) {
			return;
		}
		let savepoint: StreamSavepointSnapshot;
		try {
			savepoint = checkpointToSavepoint(snapshot, this.graph);
		} catch (error) {
			for (const request of requests) {
				request.reject(error);
			}
			return;
		}
		for (const request of requests) {
			void Promise.resolve()
				.then(() => this.storage.save(request.path, structuredClone(savepoint)))
				.then(
					() => request.resolve(request.path),
					(error) => request.reject(error),
				);
		}
	}

	close(reason: unknown): void {
		this.closed = true;
		for (const request of this.requests.splice(0)) {
			request.reject(reason);
		}
	}
}

function checkpointToSavepoint(
	snapshot: StreamCheckpointSnapshot,
	graph: ReturnType<StreamGraphBuilder["executionGraph"]>,
): StreamSavepointSnapshot {
	const legacyModuloHashSignature =
		snapshot.graphSignature === legacyExecutionGraphSignature(graph);
	const legacyFNVKeyGroupSignature =
		snapshot.graphSignature === legacyFNVKeyGroupExecutionGraphSignature(graph);
	if (
		snapshot.graphSignature !== executionGraphSignature(graph) &&
		!legacyModuloHashSignature &&
		!legacyFNVKeyGroupSignature
	) {
		throw new Error(
			`Checkpoint for job ${snapshot.jobName} does not match the current graph`,
		);
	}
	const nodesById = new Map(graph.nodes.map((node) => [node.id, node]));
	const operatorStates = new Map<string, Map<number | undefined, unknown>>();
	const sinkStates = new Map<string, unknown>();
	for (const [key, state] of snapshot.states) {
		const parsed = parseNodeStateKey(key);
		if (!parsed) {
			sinkStates.set(key, cloneCheckpointState(state));
			continue;
		}
		const node = nodesById.get(parsed.id);
		if (!node || node.stateKind !== parsed.kind) {
			throw new Error(`Checkpoint state ${key} has no matching graph operator`);
		}
		let states = operatorStates.get(node.uid);
		if (!states) {
			states = new Map();
			operatorStates.set(node.uid, states);
		}
		states.set(parsed.subtaskIndex, cloneCheckpointState(state));
	}
	return {
		jobName: snapshot.jobName,
		graphSignature: snapshot.graphSignature,
		topologySignature: executionGraphTopologySignature(graph),
		checkpointId: snapshot.checkpointId,
		operators: graph.nodes.map((node) => ({
			uid: node.uid,
			uidIsExplicit: node.uidIsExplicit,
			kind: node.stateKind,
			parallelism: node.parallelism,
			...(node.maxParallelism !== undefined &&
				!(legacyModuloHashSignature && node.keyedStateful) && {
					maxParallelism: node.maxParallelism,
				}),
			...(node.keyedStateful &&
				!legacyModuloHashSignature && {
					keyGroupHashAlgorithm: legacyFNVKeyGroupSignature
						? ("token-fnv-v1" as const)
						: FLINK_KEY_GROUP_HASH_ALGORITHM,
				}),
			states: operatorStates.get(node.uid) ?? new Map(),
		})),
		sinkStates,
	};
}

async function restoreSavepointState(
	savepoint: StreamSavepointSnapshot,
	graph: ReturnType<StreamGraphBuilder["executionGraph"]>,
	allowNonRestoredState: boolean,
	context: SourceContext,
	graphBuilder: StreamGraphBuilder,
): Promise<Map<string, unknown>> {
	const nodesByUid = new Map(graph.nodes.map((node) => [node.uid, node]));
	const sinksByStateKey = new Map(
		graph.sinks.map((sink) => [sink.stateKey, sink]),
	);
	for (const saved of savepoint.operators) {
		const node = nodesByUid.get(saved.uid);
		if (
			node?.keyedStateful &&
			saved.states.size > 0 &&
			saved.maxParallelism !== undefined &&
			!node.maxParallelismExplicit
		) {
			graphBuilder.adoptMaxParallelism(node.id, saved.maxParallelism);
		}
	}
	const sameGraph =
		savepoint.graphSignature === executionGraphSignature(graph) ||
		savepoint.graphSignature ===
			legacyFNVKeyGroupExecutionGraphSignature(graph) ||
		savepoint.graphSignature === legacyExecutionGraphSignature(graph);
	const sameTopology =
		savepoint.topologySignature !== undefined &&
		savepoint.topologySignature === executionGraphTopologySignature(graph);
	const states = new Map<string, unknown>();
	for (const saved of savepoint.operators) {
		const hasState = saved.states.size > 0;
		if (hasState && !sameGraph && !sameTopology && !saved.uidIsExplicit) {
			if (!allowNonRestoredState) {
				throw new Error(
					`Savepoint state for operator UID ${saved.uid} uses a generated UID; ` +
						"assign a stable UID before migrating graph changes",
				);
			}
			continue;
		}
		const node = nodesByUid.get(saved.uid);
		if (!node) {
			if (hasState && !allowNonRestoredState) {
				throw new Error(
					`Savepoint state for operator UID ${saved.uid} has no matching operator`,
				);
			}
			continue;
		}
		if (node.stateKind !== saved.kind) {
			if (hasState) {
				throw new Error(
					`Savepoint operator UID ${saved.uid} changed from ${saved.kind} ` +
						`to ${node.stateKind}`,
				);
			}
			continue;
		}
		const savedMaxParallelism = saved.maxParallelism ?? saved.parallelism;
		const currentMaxParallelism = node.maxParallelism!;
		const keyedMaxParallelismChanged =
			hasState &&
			node.keyedStateful &&
			savedMaxParallelism !== currentMaxParallelism;
		const savedHashAlgorithm: KeyGroupHashAlgorithm =
			saved.keyGroupHashAlgorithm ??
			(savepoint.graphSignature.startsWith("v7:") ||
			savepoint.graphSignature.startsWith("v8:")
				? "token-fnv-v1"
				: FLINK_KEY_GROUP_HASH_ALGORITHM);
		const keyedHashAlgorithmChanged =
			hasState &&
			node.keyedStateful &&
			savedHashAlgorithm !== FLINK_KEY_GROUP_HASH_ALGORITHM;
		if (
			keyedMaxParallelismChanged &&
			saved.maxParallelism !== undefined &&
			node.maxParallelismExplicit
		) {
			if (allowNonRestoredState) continue;
			throw new Error(
				`Savepoint operator UID ${saved.uid} uses max parallelism ` +
					`${saved.maxParallelism}; this graph uses ${currentMaxParallelism}`,
			);
		}
		if (
			hasState &&
			(node.parallelism !== saved.parallelism ||
				keyedMaxParallelismChanged ||
				keyedHashAlgorithmChanged)
		) {
			if (!node.rescaleState) {
				if (allowNonRestoredState) {
					continue;
				}
				throw new Error(
					`Savepoint operator UID ${saved.uid} has parallelism ` +
						`${saved.parallelism}; this graph uses ${node.parallelism} and ` +
						"the operator does not support state redistribution",
				);
			}
			let rescaled: ReadonlyMap<number | undefined, unknown>;
			try {
				rescaled = await node.rescaleState(
					saved.states,
					saved.parallelism,
					node.parallelism,
					context,
					savedMaxParallelism,
					currentMaxParallelism,
					savedHashAlgorithm,
					FLINK_KEY_GROUP_HASH_ALGORITHM,
				);
			} catch (error) {
				if (
					allowNonRestoredState &&
					error instanceof UnsupportedOperatorStateRedistributionError
				) {
					continue;
				}
				throw error;
			}
			for (const [subtaskIndex, state] of rescaled) {
				if (
					subtaskIndex !== undefined &&
					(!Number.isSafeInteger(subtaskIndex) ||
						subtaskIndex < 0 ||
						subtaskIndex >= node.parallelism)
				) {
					throw new Error(
						`State rescaler for operator UID ${saved.uid} returned invalid ` +
							`subtask index ${subtaskIndex}`,
					);
				}
				states.set(
					checkpointStateKey(saved.kind, node.id, subtaskIndex),
					cloneCheckpointState(state),
				);
			}
			continue;
		}
		for (const [subtaskIndex, state] of saved.states) {
			states.set(
				checkpointStateKey(saved.kind, node.id, subtaskIndex),
				cloneCheckpointState(state),
			);
		}
	}
	for (const [stateKey, state] of savepoint.sinkStates) {
		const sink = sinksByStateKey.get(stateKey);
		if (!sink) {
			if (!allowNonRestoredState) {
				throw new Error(
					`Savepoint sink state ${stateKey} has no matching sink`,
				);
			}
			continue;
		}
		const savedParallelism = parallelSinkStateParallelism(state);
		if (
			savedParallelism !== undefined &&
			savedParallelism !== sink.parallelism
		) {
			if (!sink.rescaleState) {
				if (allowNonRestoredState) continue;
				throw new Error(
					`Savepoint sink ${sink.name} has parallelism ${savedParallelism}; ` +
						`this graph uses ${sink.parallelism} and the sink does not support ` +
						"state redistribution",
				);
			}
			const sinkContext: SinkContext = {
				...context,
				sinkName: sink.name,
				metricGroup: sinkMetricGroup(context.metricGroup, sink.id, sink.name),
				getMetricGroup: () =>
					sinkMetricGroup(context.metricGroup, sink.id, sink.name),
			};
			const rescaled = await sink.rescaleState(
				savedParallelism,
				sink.parallelism,
				state,
				sinkContext,
			);
			states.set(stateKey, cloneCheckpointState(rescaled));
			continue;
		}
		states.set(stateKey, cloneCheckpointState(state));
	}
	return states;
}

function parseNodeStateKey(key: string):
	| {
			readonly kind: "source" | "operator";
			readonly id: number;
			readonly subtaskIndex: number | undefined;
	  }
	| undefined {
	const match = /^(source|operator):(\d+)(?::(\d+))?$/.exec(key);
	if (!match) {
		return undefined;
	}
	const id = Number(match[2]);
	const subtaskIndex = match[3] === undefined ? undefined : Number(match[3]);
	if (
		!Number.isSafeInteger(id) ||
		id < 1 ||
		(subtaskIndex !== undefined &&
			(!Number.isSafeInteger(subtaskIndex) || subtaskIndex < 0))
	) {
		throw new Error(`Invalid checkpoint state key ${key}`);
	}
	return {
		kind: match[1] as "source" | "operator",
		id,
		subtaskIndex,
	};
}

async function migrateLegacyKeyedCheckpointSnapshot(
	snapshot: StreamCheckpointSnapshot,
	graph: ReturnType<StreamGraphBuilder["executionGraph"]>,
	graphSignature: string,
	context: SourceContext,
): Promise<StreamCheckpointSnapshot> {
	const states = new Map(snapshot.states);
	for (const node of graph.nodes) {
		if (!node.keyedStateful || !node.rescaleState) {
			continue;
		}
		const nodeStates = new Map<number | undefined, unknown>();
		const oldStateKeys: string[] = [];
		for (const [key, state] of states) {
			const parsed = parseNodeStateKey(key);
			if (parsed?.id === node.id && parsed.kind === node.stateKind) {
				nodeStates.set(parsed.subtaskIndex, state);
				oldStateKeys.push(key);
			}
		}
		if (nodeStates.size === 0) continue;
		const oldMaxParallelism = snapshot.graphSignature.startsWith("v7:")
			? node.parallelism
			: node.maxParallelism!;
		const rescaled = await node.rescaleState(
			nodeStates,
			node.parallelism,
			node.parallelism,
			context,
			oldMaxParallelism,
			node.maxParallelism!,
			"token-fnv-v1",
			FLINK_KEY_GROUP_HASH_ALGORITHM,
		);
		for (const key of oldStateKeys) states.delete(key);
		for (const [subtaskIndex, state] of rescaled) {
			if (
				subtaskIndex !== undefined &&
				(!Number.isSafeInteger(subtaskIndex) ||
					subtaskIndex < 0 ||
					subtaskIndex >= node.parallelism)
			) {
				throw new Error(
					`State rescaler for operator UID ${node.uid} returned invalid ` +
						`subtask index ${subtaskIndex}`,
				);
			}
			states.set(
				checkpointStateKey(node.stateKind, node.id, subtaskIndex),
				cloneCheckpointState(state),
			);
		}
	}
	return { ...snapshot, graphSignature, states };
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
