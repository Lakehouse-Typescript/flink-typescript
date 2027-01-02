// One attempt to run a job graph: opens sources, operators, and sinks,
// runs checkpoints, and stops every part of the graph when the attempt
// ends. StreamExecutionEnvironment starts a new attempt for each restart.

import { AsyncBroadcast } from "./async-broadcast.js";
import {
	DETACHED_CLEANUP_GRACE_MS,
	isAbortSafeForRead,
	markAbortSafe,
	mergeStreamElements,
} from "./async-iterable.js";
import {
	legacyExecutionGraphSignature,
	legacyFNVKeyGroupExecutionGraphSignature,
	migrateLegacyKeyedCheckpointSnapshot,
	type RunningSavepointRequests,
} from "./savepoint-runtime.js";
import { CheckpointCoordinator } from "./checkpoint-coordinator.js";
import {
	FileCheckpointStorage,
	supportsCheckpointStreaming,
} from "./checkpoint-storage.js";
import {
	enableCheckpointStreaming,
	hasCheckpointStream,
} from "./checkpoint-pending.js";
import type { CheckpointSink } from "./checkpoint-coordinator.js";
import {
	attachCheckpointTriggers,
	type CheckpointFailure,
	CheckpointTriggerCoordinator,
} from "./checkpoint-triggers.js";
import { cloneRestoredCheckpointStates } from "./checkpoint-deferred.js";
import { assertCurrentKeyTokensAsync } from "./key-token-compatibility.js";
import type { StreamGraphBuilder } from "./graph.js";
import type { StreamSinkRegistration } from "./graph.js";
import {
	partitionStream,
	workerPartition,
	workerSubtaskIndices,
} from "./local-exchange.js";
import { FileSpillStateBackend, type StateBackend } from "./managed-state.js";
import { WatermarkAlignmentCoordinator } from "./watermark-alignment.js";
import { SourceReaderControlRouter } from "./source-reader-control.js";
import { MetricReporterRuntime } from "./metric-reporter-runtime.js";
import {
	MetricRegistry,
	registerProcessMetrics,
	sinkMetricGroup,
	subtaskMetricGroup,
} from "./metrics.js";
import type { MetricReporterRegistration } from "./metric-reporter-runtime.js";
import type { WorkerRuntimeContext } from "./worker-exchange.js";
import { WorkerCheckpointClient } from "./worker-checkpoint.js";
import type { StreamElement, SinkContext, SourceContext } from "./types.js";
import { isPromiseLike, isStreamSideOutput } from "./types.js";
import {
	callCheckpointStorage,
	type CheckpointOptions,
	type StreamCheckpointSnapshot,
	type StreamCheckpointStorage,
} from "./checkpoint-storage.js";
import type {
	SinkExecutionResult,
	StreamExecutionResult,
} from "./execution-environment.js";
import { FusedRecordStream } from "./operator-fusion.js";
import {
	createWorkerGroupCheckpointSinks,
	normalizeWorkerGroupCheckpointSnapshot,
	registerWorkerGroupCommitter,
	registerWorkerGroupSinkHandlers,
	workerGroupCheckpointSinkId,
} from "./worker-group-checkpoints.js";
import type { WorkerGroupCheckpointSinkEntry } from "./worker-group-checkpoints.js";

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

export type ExecutionGraph = ReturnType<StreamGraphBuilder["executionGraph"]>;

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
	/**
	 * The highest checkpoint ID that earlier attempts of the job used, or 0n.
	 * This attempt's checkpoints follow it.
	 */
	readonly lastUsedCheckpointId: bigint;
	readonly freshRun?: boolean;
	readonly freshCheckpointFloor?: bigint;
}

/** The checkpoint, metric, and sink runtime an attempt sets up before it runs. */
interface AttemptRuntime {
	readonly checkpointSnapshot: StreamCheckpointSnapshot | undefined;
	readonly restoredState: Map<string, unknown>;
	readonly transferredCheckpointState: boolean;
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
export class ExecutionAttempt {
	private readonly controller = new AbortController();
	/** The worker runtime when this attempt runs in a group of workers. */
	private readonly workerGroup: WorkerRuntimeContext | undefined;
	/** Whether this process coordinates checkpoints: worker 0 or a local run. */
	private readonly leadsCheckpoints: boolean;
	private primaryFailure: unknown;
	/** Set once the attempt has created its checkpoint coordinator. */
	private checkpointCoordinator: CheckpointCoordinator | undefined;
	private closeRecoveryFiles: (() => Promise<void>) | undefined;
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
	private usedCheckpointId: bigint;
	private freshCheckpointFloor: bigint | undefined;

	constructor(private readonly settings: ExecutionAttemptSettings) {
		this.usedCheckpointId = settings.lastUsedCheckpointId;
		this.freshCheckpointFloor = settings.freshCheckpointFloor;
		const { workerRuntime } = settings;
		this.workerGroup =
			workerRuntime !== undefined && workerRuntime.workerCount > 1
				? workerRuntime
				: undefined;
		this.leadsCheckpoints =
			this.workerGroup === undefined || this.workerGroup.workerIndex === 0;
		if (supportsCheckpointStreaming(settings.checkpointStorage))
			enableCheckpointStreaming(this.controller.signal);
	}

	/**
	 * The highest checkpoint ID this attempt or an earlier one used. The next
	 * attempt's checkpoints follow it.
	 */
	get lastUsedCheckpointId(): bigint {
		return this.usedCheckpointId;
	}

	get freshStartCheckpointId(): bigint | undefined {
		return this.freshCheckpointFloor;
	}

	private readonly abortExecution = () => {
		this.controller.abort(this.settings.executionSignal!.reason);
	};

	async run(): Promise<StreamExecutionResult> {
		try {
			return await this.runAttempt();
		} finally {
			await this.closeRecoveryFiles?.();
			this.closeRecoveryFiles = undefined;
		}
	}

	private async runAttempt(): Promise<StreamExecutionResult> {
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
		// Without recovery callbacks, the coordinator can make the only copy
		// before the graph opens. Callbacks need their own earlier copy because
		// they can inspect or change values while restoring sinks.
		const deferStateCopy =
			this.leadsCheckpoints &&
			checkpointSnapshot?.pendingSinkCommits.size === 0 &&
			!checkpointSnapshot.pendingSinkCommitBatches?.length &&
			!graph.sinks.some((sink) => sink.initialize || sink.restoreState);
		// The file loader and a worker's received snapshot own fresh values.
		// Transfer them when this attempt can safely use the original values.
		const storage = this.settings.checkpointStorage;
		const checkpoints = this.workerGroup?.checkpoints;
		const receivedSnapshot =
			!!this.workerGroup &&
			!this.leadsCheckpoints &&
			checkpoints instanceof WorkerCheckpointClient &&
			checkpoints.waitForSnapshot ===
				WorkerCheckpointClient.prototype.waitForSnapshot;
		const transferredCheckpointState =
			!!checkpointSnapshot &&
			(receivedSnapshot ||
				(deferStateCopy &&
					!this.workerGroup &&
					storage instanceof FileCheckpointStorage &&
					storage.load === FileCheckpointStorage.prototype.load));
		const restoredState = transferredCheckpointState
			? new Map(checkpointSnapshot!.states)
			: deferStateCopy
				? new Map<string, unknown>()
				: cloneRestoredCheckpointStates(
						checkpointSnapshot?.states ?? new Map(),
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
		if (transferredCheckpointState) coordinator?.releaseRestoredStates();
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
			transferredCheckpointState,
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
				const storage = this.settings.checkpointStorage;
				if (
					!workerGroup &&
					this.settings.stateBackend instanceof FileSpillStateBackend &&
					storage instanceof FileCheckpointStorage &&
					storage.load === FileCheckpointStorage.prototype.load &&
					supportsCheckpointStreaming(storage)
				) {
					const recovery = await callCheckpointStorage(
						() => storage.openRecovery(jobName),
						{ jobName, operation: "load" },
					);
					checkpointSnapshot = recovery?.snapshot;
					this.closeRecoveryFiles = recovery && (() => recovery.close());
				} else {
					checkpointSnapshot = await callCheckpointStorage(
						() => storage.load(jobName),
						{ jobName, operation: "load" },
					);
				}
			}
		}
		if (this.settings.freshRun) {
			this.freshCheckpointFloor ??= checkpointSnapshot?.checkpointId ?? 0n;
			if (
				checkpointSnapshot &&
				checkpointSnapshot.checkpointId <= this.freshCheckpointFloor
			) {
				if (this.usedCheckpointId < checkpointSnapshot.checkpointId) {
					this.usedCheckpointId = checkpointSnapshot.checkpointId;
				}
				checkpointSnapshot = undefined;
			}
		}
		if (checkpointSnapshot) {
			const keyedIds = new Set(
				graph.nodes.filter((node) => node.keyedStateful).map((node) => node.id),
			);
			for (const [key, state] of checkpointSnapshot.states) {
				const operator = /^operator:(\d+)(?::\d+)?$/.exec(key);
				if (operator && keyedIds.has(Number(operator[1]))) {
					await assertCurrentKeyTokensAsync(
						state,
						this.settings.executionSignal,
					);
				}
			}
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
		// A restarted attempt does not use the IDs of checkpoints that an
		// earlier attempt started but did not store: sources and sinks may
		// already have used them for state or output of that attempt.
		const restoredCheckpointId = checkpointSnapshot?.checkpointId ?? 0n;
		if (this.usedCheckpointId < restoredCheckpointId) {
			this.usedCheckpointId = restoredCheckpointId;
		}
		const lastUsedCheckpointId = this.usedCheckpointId;
		checkpointTriggers = checkpointOptions
			? new CheckpointTriggerCoordinator(
					lastUsedCheckpointId,
					checkpointOptions.intervalMs,
					(checkpointId) => {
						if (checkpointId > this.usedCheckpointId) {
							this.usedCheckpointId = checkpointId;
						}
						if (workerGroup?.workerIndex !== 0) return;
						void workerGroup.checkpoints
							.broadcastTrigger(checkpointId)
							.catch((error) => {
								checkpointTriggers?.fail(error);
								if (!controller.signal.aborted) controller.abort(error);
							});
					},
					{
						...(checkpointOptions.checkpointTimeoutMs !== undefined && {
							checkpointTimeoutMs: checkpointOptions.checkpointTimeoutMs,
						}),
						...(checkpointOptions.tolerableCheckpointFailures !== undefined && {
							tolerableCheckpointFailures:
								checkpointOptions.tolerableCheckpointFailures,
						}),
						...(checkpointOptions.minPauseBetweenCheckpointsMs !==
							undefined && {
							minPauseBetweenCheckpointsMs:
								checkpointOptions.minPauseBetweenCheckpointsMs,
						}),
						onCheckpointFailure: (failure) =>
							this.handleCheckpointFailure(failure),
						...(workerGroup &&
							workerGroup.workerIndex !== 0 &&
							workerGroup.checkpoints.requestCheckpoint && {
								requestFromLeader: () =>
									workerGroup.checkpoints.requestCheckpoint!(),
							}),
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
		if (workerGroup?.workerIndex === 0) {
			workerGroup.checkpoints.registerCheckpointRequestHandler?.(() => {
				if (checkpointTriggers?.isOpen())
					checkpointTriggers.requestCheckpoint();
			});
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
			failSource: (error) => {
				if (this.controller.signal.aborted) return;
				this.hasPrimaryFailure = true;
				this.primaryFailure = error;
				this.controller.abort(error);
			},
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
		const lastUsedCheckpointId = this.usedCheckpointId;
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
				await savepointRequests?.checkpointCompleted(
					snapshot,
					hasCheckpointStream(snapshot.states.values())
						? () => {
								const storage = this.settings.checkpointStorage;
								return storage instanceof FileCheckpointStorage
									? storage.loadCompletedCheckpoint(
											jobName,
											snapshot.checkpointId,
										)
									: storage.load(jobName);
							}
						: undefined,
				);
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
			lastUsedCheckpointId,
			(checkpointId) => checkpointTriggers?.stateUpdates(checkpointId) ?? [],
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
				hasPendingCheckpointCommit: checkpointSnapshot
					? hasPendingSinkCommit(
							checkpointSnapshot,
							this.checkpointSinkId(sink),
						)
					: false,
			});
			if (state !== undefined) {
				restoredState.set(sink.stateKey!, state);
			}
		}
		this.openingSink = undefined;

		if (this.workerGroup && checkpointOptions) {
			registerWorkerGroupCommitter(this.workerGroup, graph.sinks, sinkContexts);
		}

		if (
			runtime.coordinator &&
			checkpointSnapshot &&
			!runtime.transferredCheckpointState
		) {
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
							node.sideOutputMode !== "accept" &&
							node.sideOutputMode !== "forward"
							? dropSideOutputElements(input)
							: input,
						probe,
					);
				});
				this.inputReads.set(node.id, reads);
				output = node.create(inputs, sourceContext);
			}
			streamsMayHaveSideOutputs.set(
				node.id,
				node.sideOutputMode === "emit" || node.sideOutputMode === "forward",
			);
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
		let inputConsumers = 0;
		for (const node of this.settings.graph.nodes) {
			for (const parent of node.parents) {
				if (parent === sink.nodeId) inputConsumers += 1;
			}
		}
		for (const candidate of this.settings.graph.sinks) {
			if (candidate.nodeId === sink.nodeId) inputConsumers += 1;
		}
		const routedPartitioner =
			partitioner.kind === "keyed" && inputConsumers === 1
				? { ...partitioner, tagKeyInPlace: true }
				: partitioner;
		if (this.workerGroup) {
			return workerPartition(
				subscribed,
				routedPartitioner,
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
			routedPartitioner,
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
		const { checkpointTriggers, coordinator } = runtime;
		if (coordinator && checkpointTriggers) {
			await coordinator.completeFinalCheckpoint(() =>
				checkpointTriggers.requestCheckpoint(),
			);
		}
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
	 * Waits for checkpoint writes and commits before another attempt can start.
	 * Cancelling the job stops the wait.
	 */
	private async untilCheckpointSavesSettle(
		coordinator: CheckpointCoordinator | undefined,
	): Promise<void> {
		if (!coordinator) return;
		const signal = this.settings.executionSignal;
		if (!signal) {
			await coordinator.completionsSettled();
			await coordinator.savesSettled();
			return;
		}
		if (signal.aborted) return;
		let onAbort!: () => void;
		const aborted = new Promise<void>((resolve) => {
			onAbort = resolve;
			signal.addEventListener("abort", onAbort, { once: true });
		});
		try {
			await Promise.race([
				(async () => {
					await coordinator.completionsSettled();
					await coordinator.savesSettled();
				})(),
				aborted,
			]);
		} finally {
			signal.removeEventListener("abort", onAbort);
		}
	}

	/**
	 * Stops triggers and alignment, aborts the remaining work, and closes the
	 * sinks and metric reporters. A close failure is reported only when the
	 * attempt did not fail already. Then it waits for the attempt's
	 * checkpoint saves.
	 */
	private async teardown(runtime: AttemptRuntime): Promise<void> {
		runtime.checkpointTriggers?.close();
		// A failed attempt starts no further checkpoint save or sink commit.
		if (this.hasPrimaryFailure) {
			void runtime.coordinator?.fail(this.primaryFailure);
		}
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
		await this.untilCheckpointSavesSettle(runtime.coordinator);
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
				hasPendingCheckpointCommit: hasPendingSinkCommit(
					checkpointSnapshot,
					entry.checkpointSink.id,
				),
			});
		}
		return contexts;
	}
	for (const [sinkId, context] of sinkContexts) {
		contexts.set(
			sinkId,
			hasPendingSinkCommit(checkpointSnapshot, sinkId)
				? { ...context, hasPendingCheckpointCommit: true }
				: context,
		);
	}
	return contexts;
}

function hasPendingSinkCommit(
	snapshot: StreamCheckpointSnapshot,
	sinkId: number,
): boolean {
	return (
		snapshot.pendingSinkCommits.has(sinkId) ||
		(snapshot.pendingSinkCommitBatches?.some(({ commits }) =>
			commits.has(sinkId),
		) ??
			false)
	);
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
