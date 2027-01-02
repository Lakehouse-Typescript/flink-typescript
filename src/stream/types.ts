/// <reference types="node" preserve="true" />
// The declarations use Node's types, such as `AbortSignal`. Every entry
// point's declarations import this module, so the reference above brings
// them to TypeScript users of `flink-typescript/iceberg` too.

/** A data record in a stream, with its event timestamp. */
export interface StreamRecord<T> {
	/** The record's value. */
	readonly value: T;
	/** Event timestamp in milliseconds, or `undefined` when none is assigned. */
	readonly timestamp: number | undefined;
	/** Source-only metadata used to generate watermarks independently per split. */
	readonly sourceSplitId?: string;
	/** Source-only metadata: the graph ID of the source that read the split. */
	readonly sourceOperatorId?: number;
	/** Source-only metadata: the source subtask that read the split. */
	readonly sourceSubtaskIndex?: number;
}

/**
 * Event-time progress: records at or before `timestamp` are not expected
 * after it. Operators fire event-time timers and windows on it.
 */
export interface StreamWatermark {
	/** Marks the element as a watermark. */
	readonly kind: "watermark";
	/** Event time reached, in milliseconds. `Infinity` ends event time. */
	readonly timestamp: number;
	/** Source-only metadata used to combine split watermarks at the source boundary. */
	readonly sourceSplitId?: string;
	/** Source-only metadata: the graph ID of the source that read the split. */
	readonly sourceOperatorId?: number;
	/** Source-only metadata: the source subtask that read the split. */
	readonly sourceSubtaskIndex?: number;
}

/**
 * Marks a stream or split idle or active again. An idle input does not
 * hold back the watermark of the operators that read it.
 */
export interface StreamWatermarkStatus {
	/** Marks the element as a watermark status. */
	readonly kind: "watermark-status";
	/** Whether the input is producing records and watermarks. */
	readonly status: "active" | "idle";
	/** Source-only metadata used to track idleness independently per split. */
	readonly sourceSplitId?: string;
	/** Source-only metadata: the graph ID of the source that read the split. */
	readonly sourceOperatorId?: number;
	/** Source-only metadata: the source subtask that read the split. */
	readonly sourceSubtaskIndex?: number;
}

/**
 * Separates the records before a checkpoint from those after it. Each
 * operator it passes adds its state snapshot to `states`.
 */
export interface StreamCheckpointBarrier {
	/** Marks the element as a checkpoint barrier. */
	readonly kind: "checkpoint";
	/** ID of the checkpoint; IDs increase from 1 for each job. */
	readonly checkpointId: bigint;
	/**
	 * Snapshots taken for this checkpoint so far, by state key such as
	 * `source:1` or `operator:3:0`.
	 */
	readonly states: ReadonlyMap<string, unknown>;
	/** Set on the last checkpoint barrier emitted by a finite source. */
	readonly isTerminal?: true;
	/**
	 * @internal Keys of `states` whose task has finished, on a barrier that is
	 * not terminal itself. No later barrier brings newer state for them.
	 */
	readonly finalStateKeys?: ReadonlySet<string>;
}

/** A value sent to a side output, before `getSideOutput()` selects it. */
export interface StreamSideOutput {
	/** Marks the element as a side output. */
	readonly kind: "side-output";
	/** The `id` of the `OutputTag` the value was sent to. */
	readonly tagId: string;
	/** The value sent to the side output. */
	readonly value: unknown;
	/** Event timestamp in milliseconds, or `undefined` when none is assigned. */
	readonly timestamp: number | undefined;
}

/** A record or one of the control elements that flow between operators. */
export type StreamElement<T> =
	| StreamRecord<T>
	| StreamWatermark
	| StreamWatermarkStatus
	| StreamCheckpointBarrier
	| StreamSideOutput;

/**
 * Names a typed side output. Process functions send values to it with
 * `context.output(tag, value)`, and `getSideOutput(tag)` reads them. Tags
 * with the same `id` refer to the same side output.
 */
export class OutputTag<T> {
	/** Type-only marker that carries `T`; it holds no value at run time. */
	declare readonly __outputType?: (value: T) => T;

	/**
	 * @param id - Identifies the side output.
	 * @throws Error when `id` is empty or only whitespace.
	 */
	constructor(
		/** Identifies the side output. */
		readonly id: string,
	) {
		if (id.trim().length === 0) {
			throw new Error("OutputTag id must be non-empty");
		}
	}
}

export function isStreamWatermark(
	element: StreamElement<unknown>,
): element is StreamWatermark {
	return "kind" in element && element.kind === "watermark";
}

export function isStreamWatermarkStatus(
	element: StreamElement<unknown>,
): element is StreamWatermarkStatus {
	return "kind" in element && element.kind === "watermark-status";
}

export function isStreamCheckpointBarrier(
	element: StreamElement<unknown>,
): element is StreamCheckpointBarrier {
	return "kind" in element && element.kind === "checkpoint";
}

/**
 * The watermark an operator resumes from when it restores `saved`. The final
 * watermark of input that ended does not carry over: a restored job reads
 * new input, whose event time would otherwise all be late.
 */
export function resumedWatermark(saved: number | undefined): number {
	return saved === undefined || saved === Number.POSITIVE_INFINITY
		? Number.NEGATIVE_INFINITY
		: saved;
}

export function isStreamSideOutput(
	element: StreamElement<unknown>,
): element is StreamSideOutput {
	return "kind" in element && element.kind === "side-output";
}

export function isStreamControlElement(
	element: StreamElement<unknown>,
): element is
	| StreamWatermark
	| StreamWatermarkStatus
	| StreamCheckpointBarrier
	| StreamSideOutput {
	if (!("kind" in element)) return false;
	return (
		element.kind === "watermark" ||
		element.kind === "watermark-status" ||
		element.kind === "checkpoint" ||
		element.kind === "side-output"
	);
}

/** A time window from `start`, inclusive, to `end`, exclusive, in milliseconds. */
export interface TimeWindow {
	/** First millisecond in the window. */
	readonly start: number;
	/** First millisecond after the window. */
	readonly end: number;
}

/** A value computed for one window, with the window and its key. */
export interface TimeWindowResult<K, T> {
	/** The key the value was computed for, if any. */
	readonly key: K | undefined;
	/** The window the value belongs to. */
	readonly window: TimeWindow;
	/** The value computed for the window. */
	readonly value: T;
}

/** The input a source reads: a synchronous or an asynchronous iterable. */
export type StreamInput<T> = Iterable<T> | AsyncIterable<T>;

/**
 * Job and checkpoint details the runtime gives sources and operators. Sink
 * and source reader contexts extend it.
 */
export interface SourceContext {
	/**
	 * Identifies one `execute()` or `submit()` run of the job in this
	 * environment. Restarts of the run keep it.
	 */
	readonly executionId: string;
	/** The name the job was started with. */
	readonly jobName: string;
	/**
	 * Aborts when the execution attempt stops: when it fails, when the job is
	 * cancelled, and after it completes. Long-running work must stop then.
	 */
	readonly signal: AbortSignal;
	/** Local operator or sink writer subtask index in parallel execution. */
	readonly subtaskIndex?: number;
	/** Parallelism of the operator that owns this context. */
	readonly operatorParallelism?: number;
	/** @internal The transform's input has exactly one graph consumer. */
	readonly inputIsExclusive?: boolean;
	/** @internal Whether downstream routing needs the producer subtask. */
	readonly trackProducerSubtask?: boolean;
	/** Current operator ID when a parallel source creates its reader tasks. */
	readonly operatorId?: number;
	/** Key-group count used by the current operator for keyed routing. */
	readonly maxParallelism?: number;
	/** The worker group runtime, when the job runs in a group of workers. */
	readonly workerRuntime?: import("./worker-exchange.js").WorkerRuntimeContext;
	/**
	 * State restored from the latest completed checkpoint, by state key. It
	 * is empty when the attempt restored no checkpoint.
	 */
	readonly restoredState: ReadonlyMap<string, unknown>;
	/** ID of the checkpoint this attempt restored, if it restored one. */
	readonly restoredCheckpointId?: bigint;
	/** Whether the environment enabled checkpointing for the job. */
	readonly checkpointingEnabled?: boolean;
	/** Checkpoint interval in milliseconds, when checkpointing is enabled. */
	readonly checkpointIntervalMs?: number;
	/** The environment's periodic watermark interval in milliseconds. */
	readonly autoWatermarkIntervalMs?: number;
	/**
	 * @internal Watermark alignment runtime, set when a strategy aligns
	 * watermarks.
	 */
	readonly watermarkAlignment?: import("./watermark-alignment.js").WatermarkAlignmentRuntime;
	/** Metric group of the job, operator, or subtask the context belongs to. */
	readonly metricGroup?: import("./metrics.js").MetricGroup;
	/**
	 * @internal Factory for optional off-heap managed-state storage scoped to
	 * an operator task.
	 */
	readonly createStateValueStorage?: (
		operatorId: number,
		subtaskIndex: number | undefined,
		storeName: string,
	) => import("./managed-state.js").StateValueStorage;
	/** @internal Runtime routing for watermark alignment controls on source splits. */
	readonly sourceReaderControl?: SourceReaderControlRuntime;
	/** @internal Abort the attempt on asynchronous reader delivery failure. */
	readonly failSource?: (error: unknown) => void;
}

/**
 * Routes split pause and resume requests for watermark alignment to source
 * readers. The runtime provides it; sources do not implement it.
 */
export interface SourceReaderControlRuntime {
	/**
	 * Registers the pause and resume handler of one reader subtask. Returns a
	 * function that removes it.
	 */
	registerReader(
		sourceId: number,
		subtaskIndex: number,
		handler: (
			splitsToPause: readonly string[],
			splitsToResume: readonly string[],
		) => MaybePromise<void>,
	): () => void;
	/** Asks one reader subtask to pause and resume the given splits. */
	pauseOrResumeSplits(
		sourceId: number,
		subtaskIndex: number,
		splitsToPause: readonly string[],
		splitsToResume: readonly string[],
		signal?: AbortSignal,
	): MaybePromise<void>;
}

/** Context the runtime passes to every sink callback. */
export interface SinkContext extends SourceContext {
	/** The name the sink was registered under. */
	readonly sinkName: string;
	/** Returns the metric group of this sink or sink writer subtask. */
	getMetricGroup(): import("./metrics.js").MetricGroup;
	/**
	 * Set on the contexts of `restoreState()` and of a recovery
	 * `commitCheckpoint()`: true when the restored checkpoint holds an
	 * unfinished commit for this sink.
	 */
	readonly hasPendingCheckpointCommit?: boolean;
	/**
	 * Reports a barrier and its committable to the checkpoint coordinator.
	 * Present when checkpointing is enabled. The runtime calls it after
	 * `prepareCheckpoint()`, so sinks do not need to.
	 */
	readonly acknowledgeCheckpoint?: (
		barrier: StreamCheckpointBarrier,
		committable: unknown,
	) => Promise<void>;
}

/** Context supplied when a factory creates one independent sink writer. */
export interface SinkWriterContext extends SinkContext {
	/** Index of the writer's sink subtask, from 0. */
	readonly subtaskIndex: number;
}

/**
 * An event a source reader emits: a record, a watermark, or a watermark
 * status. A `splitId` ties it to a split, so watermarks and idleness are
 * tracked per split; split IDs must be non-empty strings.
 */
export type SourceReaderEvent<T> =
	| {
			readonly kind: "record";
			readonly value: T;
			readonly timestamp?: number;
			readonly splitId?: string;
	  }
	| {
			readonly kind: "watermark";
			readonly timestamp: number;
			readonly splitId?: string;
	  }
	| {
			readonly kind: "watermark-status";
			readonly status: "active" | "idle";
			readonly splitId?: string;
	  };

/**
 * Reader event that announces a split finished: the reader emits no more
 * events for it, so watermark generation stops waiting for its progress.
 * Split readers yield it from `read()` after the split's last event.
 */
export interface SourceSplitFinishedEvent {
	/** Marks the event as a finished split. */
	readonly kind: "split-finished";
	/** ID of the split that finished. */
	readonly splitId: string;
}

/** Events a split source reader may emit from `read()`. */
export type SplitSourceReaderEvent<T> =
	| SourceReaderEvent<T>
	| SourceSplitFinishedEvent;

/**
 * Events a source opened with `openWithCheckpoints()` emits: reader events,
 * and checkpoint events that mark positions its state can be saved at.
 */
export type StreamSourceEvent<T> =
	| SourceReaderEvent<T>
	/** Report a safe source position for the execution checkpoint trigger. */
	| { readonly kind: "checkpoint" };

/**
 * A source that saves and restores its read position. With checkpointing
 * enabled, the runtime calls `restoreState()` first, with `undefined` on a
 * fresh start, then opens the source, calls `snapshotState()` to capture
 * positions for checkpoint barriers, including a final one after the input
 * ends, and finally `close()`. Without checkpointing it only opens and
 * closes the source. Snapshots must be values `structuredClone` can copy.
 */
export interface CheckpointableStreamSource<T> {
	/**
	 * Opens the input for one execution attempt. Required unless
	 * `openWithCheckpoints` is set, which takes its place.
	 */
	readonly open?: (
		context: SourceContext,
	) => StreamInput<T> | Promise<StreamInput<T>>;
	/** Open a source that reports checkpoint-safe source positions. */
	readonly openWithCheckpoints?: (
		context: SourceContext,
	) =>
		| StreamInput<StreamSourceEvent<T>>
		| Promise<StreamInput<StreamSourceEvent<T>>>;
	/** Snapshot state at the source position represented by the emitted records. */
	readonly snapshotState: (
		context: SourceContext,
		checkpointId?: bigint,
	) => MaybePromise<unknown>;
	/** Pause or resume source splits for watermark alignment. */
	pauseOrResumeSplits?(
		splitsToPause: readonly string[],
		splitsToResume: readonly string[],
		context: SourceContext,
	): MaybePromise<void>;
	/**
	 * Associate a previously captured, safe position with a checkpoint.
	 * Sources can use this to prepare external acknowledgements or split barriers.
	 * Return undefined to defer the barrier until the pending read finishes.
	 */
	prepareCheckpoint?(
		state: unknown,
		checkpointId: bigint,
		context: SourceContext,
	): MaybePromise<unknown>;
	/** Restore `open()` so it resumes from the saved source position. */
	readonly restoreState: (
		state: unknown,
		context: SourceContext,
	) => MaybePromise<void>;
	/** Called after each completed checkpoint of the job while the source is read. */
	notifyCheckpointComplete?(
		checkpointId: bigint,
		context?: SourceContext,
	): MaybePromise<void>;
	/**
	 * Called when a checkpoint will not complete, for example because it
	 * expired or the job failed.
	 */
	notifyCheckpointAborted?(
		checkpointId: bigint,
		context?: SourceContext,
	): MaybePromise<void>;
	/** Called once when reading stops: at the end of input, on failure, or on cancel. */
	close?(context: SourceContext): MaybePromise<void>;
	/**
	 * Control when the source snapshots state for checkpoint barriers.
	 *
	 * By default the runtime snapshots a synchronous input only when it emits
	 * a barrier. It snapshots an asynchronous input before each read, because
	 * a checkpoint request can arrive while that read is pending. `"request"`
	 * declares that `snapshotState()` can run at any time, including while a
	 * read is pending, and covers exactly the records the source has emitted.
	 * The runtime then snapshots only when it emits a barrier. `"end"` emits a
	 * single barrier after the input ends. `"read-boundary"` captures a safe
	 * position before each read and uses it for requests during that read.
	 */
	readonly checkpointMode?: "end" | "request" | "read-boundary";
	/**
	 * Set to `false` when the source cannot restore its position. With
	 * checkpointing enabled, such a source fails the job when it starts.
	 */
	readonly supportsRestore?: boolean;
}

/** A checkpointable source that can create one reader source per subtask. */
export interface ParallelCheckpointableStreamSource<T>
	extends CheckpointableStreamSource<T> {
	/**
	 * Redistributes saved subtask states when a savepoint is restored at a
	 * different parallelism. `states` maps old subtask indexes, or
	 * `undefined` at parallelism one, to snapshots; return the same for the
	 * new parallelism. Without it, such a restore fails unless non-restored
	 * state is allowed.
	 */
	rescaleSubtaskStates?(
		oldParallelism: number,
		newParallelism: number,
		states: ReadonlyMap<number | undefined, unknown>,
		context: SourceContext,
	): MaybePromise<ReadonlyMap<number | undefined, unknown>>;
	/**
	 * Creates the reader sources of every subtask, `parallelism` of them, once
	 * per attempt. `restoredSubtaskStates` holds each subtask's restored
	 * state. The runtime opens only the subtasks this process runs, and
	 * restores, snapshots, and closes each like a `CheckpointableStreamSource`.
	 * At parallelism one outside a worker group, the runtime usually reads
	 * this source itself through `open()` and does not call this method.
	 */
	createSubtaskSources(
		parallelism: number,
		context: SourceContext,
		restoredSubtaskStates: readonly unknown[],
	): MaybePromise<readonly CheckpointableStreamSource<T>[]>;
}

/** Context supplied to a source reader for one source subtask. */
export interface SourceReaderContext<SourceEventT = unknown>
	extends SourceContext {
	/** Index of this reader's source subtask, from 0. */
	readonly subtaskIndex: number;
	/** Returns the source's parallelism. */
	currentParallelism(): number;
	/**
	 * Asks the enumerator for splits through its `handleSplitRequest()`.
	 * Fails when the enumerator does not implement it.
	 */
	requestSplit(): MaybePromise<void>;
	/** Sends a copy of `event` to the enumerator's `handleSourceEvent()`. */
	sendSourceEventToCoordinator(event: SourceEventT): MaybePromise<void>;
}

/** Location data available to a split enumerator after reader registration. */
export interface SourceReaderInfo {
	/** Index of the reader's source subtask. */
	readonly subtaskIndex: number;
	/** ID of the worker that runs the reader, or `"local"` without a worker runtime. */
	readonly workerId: string;
}

/** Reader that consumes assigned source splits and reports restorable state. */
export interface StreamSourceReader<T, SplitT, SourceEventT = unknown> {
	/**
	 * Called once per attempt before `read()`, after the enumerator started
	 * when it runs in the same process. Splits that the enumerator assigns in
	 * its own `start()` can arrive before it.
	 */
	start?(context: SourceReaderContext<SourceEventT>): MaybePromise<void>;
	/**
	 * Receives a split assigned with `assignSplit()`, one per call. Actions
	 * for one reader arrive in the order the enumerator sent them.
	 */
	addSplits(splits: readonly SplitT[]): MaybePromise<void>;
	/**
	 * Returns the reader's events. The runtime calls it once, when the source
	 * subtask opens; the subtask finishes when the returned input ends.
	 */
	read(
		context: SourceReaderContext<SourceEventT>,
	):
		| StreamInput<SplitSourceReaderEvent<T>>
		| Promise<StreamInput<SplitSourceReaderEvent<T>>>;
	/**
	 * Returns the splits the reader still owns, at positions that cover
	 * exactly the records it has emitted. The runtime may call it at any
	 * time, also while `read()` waits; it holds back new splits meanwhile.
	 * Splits must be values that `structuredClone` can copy.
	 */
	snapshotState(
		context: SourceReaderContext<SourceEventT>,
		checkpointId?: bigint,
	): MaybePromise<readonly SplitT[]>;
	/**
	 * Called once right after the reader is created, with the splits of its
	 * last snapshot, or an empty array on a fresh start.
	 */
	restoreState(
		state: readonly SplitT[],
		context: SourceReaderContext<SourceEventT>,
	): MaybePromise<void>;
	/** Called after each completed checkpoint. */
	notifyCheckpointComplete?(checkpointId: bigint): MaybePromise<void>;
	/** Called when a checkpoint will not complete. */
	notifyCheckpointAborted?(checkpointId: bigint): MaybePromise<void>;
	/** Receives an event the enumerator sent with `sendEventToSourceReader()`. */
	handleSourceEvent?(event: SourceEventT): MaybePromise<void>;
	/** Pause and resume assigned splits for source watermark alignment. */
	pauseOrResumeSplits?(
		splitsToPause: readonly string[],
		splitsToResume: readonly string[],
	): MaybePromise<void>;
	/** Called after the enumerator signals that no more splits will come. */
	notifyNoMoreSplits?(): MaybePromise<void>;
	/** Called once when the reader's subtask stops or its startup fails. */
	close?(context: SourceReaderContext<SourceEventT>): MaybePromise<void>;
}

/** Runtime services available to a split enumerator. */
export interface SplitEnumeratorContext<SplitT, SourceEventT = unknown>
	extends SourceContext {
	/** Number of source reader subtasks. */
	readonly parallelism: number;
	/** Returns the number of source reader subtasks. */
	currentParallelism(): number;
	/** Returns a copy of the readers registered so far, by subtask index. */
	registeredReaders(): ReadonlyMap<number, SourceReaderInfo>;
	/**
	 * Assigns a split to a reader, which receives it in `addSplits()`.
	 * Rejects with a `RangeError` for a subtask index out of range.
	 */
	assignSplit(subtaskIndex: number, split: SplitT): MaybePromise<void>;
	/** Tells a reader that no more splits will come, through `notifyNoMoreSplits()`. */
	signalNoMoreSplits(subtaskIndex: number): MaybePromise<void>;
	/** Sends a copy of `event` to a reader's `handleSourceEvent()`. */
	sendEventToSourceReader(
		subtaskIndex: number,
		event: SourceEventT,
	): MaybePromise<void>;
}

/** Enumerator that discovers splits and assigns them to source readers. */
export interface StreamSplitEnumerator<
	SplitT,
	CheckpointT = unknown,
	SourceEventT = unknown,
> {
	/**
	 * Called once per attempt after the local readers were created and
	 * restored, and after `addSplitsBack()`. Readers register with
	 * `addReader()` once it returns.
	 */
	start(
		context: SplitEnumeratorContext<SplitT, SourceEventT>,
	): MaybePromise<void>;
	/** Called when a reader subtask registers, after `start()`. */
	addReader?(subtaskIndex: number): MaybePromise<void>;
	/**
	 * Handles a reader's `requestSplit()`. `requesterWorkerId` is the
	 * reader's worker ID, or `"local"` without a worker runtime.
	 */
	handleSplitRequest?(
		subtaskIndex: number,
		requesterWorkerId?: string,
	): MaybePromise<void>;
	/** Receives an event a reader sent with `sendSourceEventToCoordinator()`. */
	handleSourceEvent?(
		subtaskIndex: number,
		event: SourceEventT,
	): MaybePromise<void>;
	/**
	 * Takes back splits that were assigned before a checkpoint but are missing
	 * from the receiving reader's snapshot. On restore the runtime calls it
	 * before `start()`, once per original reader. Without it, the splits are
	 * assigned to the same reader again.
	 */
	addSplitsBack?(
		splits: readonly SplitT[],
		subtaskIndex: number,
	): MaybePromise<void>;
	/**
	 * Returns the enumerator's state for a checkpoint; `createEnumerator()`
	 * gets it back on restore. It is taken before the reader snapshots of
	 * the same checkpoint, and must be a value `structuredClone` can copy.
	 */
	snapshotState(
		context: SourceContext,
		checkpointId?: bigint,
	): MaybePromise<CheckpointT>;
	/** Called after each completed checkpoint, after reader subtask 0 heard of it. */
	notifyCheckpointComplete?(checkpointId: bigint): MaybePromise<void>;
	/** Called when a checkpoint will not complete, after reader subtask 0. */
	notifyCheckpointAborted?(checkpointId: bigint): MaybePromise<void>;
	/** Called once after every reader finished, or when startup fails. */
	close?(context: SourceContext): MaybePromise<void>;
}

/** Flink-style source factory backed by a split enumerator and split readers. */
export interface SplitStreamSource<
	T,
	SplitT,
	EnumeratorState = unknown,
	SourceEventT = unknown,
> {
	/**
	 * Declares whether the source ends. The runtime does not read it: a
	 * reader's subtask ends when the input its `read()` returned ends.
	 */
	readonly boundedness: "bounded" | "unbounded";
	/**
	 * Creates the enumerator once per attempt, on worker 0 in a worker group.
	 * `restoredState` is its last checkpointed state, or `undefined`.
	 */
	createEnumerator(
		context: SourceContext,
		restoredState: EnumeratorState | undefined,
	): MaybePromise<StreamSplitEnumerator<SplitT, EnumeratorState, SourceEventT>>;
	/**
	 * Creates the reader of one source subtask, once per attempt for each
	 * subtask this process runs. The runtime restores it right away.
	 */
	createReader(
		context: SourceReaderContext<SourceEventT>,
	): MaybePromise<StreamSourceReader<T, SplitT, SourceEventT>>;
	/**
	 * Redistributes saved subtask states when a savepoint is restored at a
	 * different parallelism. The states are the runtime's per-subtask
	 * records, which wrap each reader's splits and, for subtask 0, the
	 * enumerator state. Without it, the runtime deals the saved splits
	 * round-robin to the new readers and keeps the enumerator state.
	 */
	rescaleSubtaskStates?(
		oldParallelism: number,
		newParallelism: number,
		states: ReadonlyMap<number | undefined, unknown>,
		context: SourceContext,
	): MaybePromise<ReadonlyMap<number | undefined, unknown>>;
}

/**
 * A source `fromSource()` accepts: a function that opens the input for each
 * execution attempt, a `CheckpointableStreamSource`, or a
 * `SplitStreamSource`. A function source cannot save its position, so a job
 * that enables checkpointing fails when it starts.
 */
export type StreamSource<T> =
	| ((context: SourceContext) => StreamInput<T> | Promise<StreamInput<T>>)
	| CheckpointableStreamSource<T>
	| SplitStreamSource<T, unknown, unknown, unknown>;

/** Delivery behavior a sink declares it can provide. */
export type SinkDeliveryGuarantee = "at-least-once" | "exactly-once";

/** Optional registration settings for `DataStream.sinkTo()`. */
export interface SinkToOptions {
	/** Name the sink gets in the execution graph. */
	readonly name?: string;
	/** Guarantee the runtime must verify before opening any source. */
	readonly deliveryGuarantee?: SinkDeliveryGuarantee;
}

/**
 * A sink that writes the records of a stream. In each execution attempt the
 * runtime calls `restoreState()`, replays an unfinished commit of the
 * restored checkpoint with `commitCheckpoint()`, then calls `open()` and
 * `write()`, and finally `close()`. With checkpointing enabled, each
 * barrier calls `prepareCheckpoint()`, and once the checkpoint is stored,
 * `commitCheckpoint()`.
 */
export interface StreamSink<T, TResult = unknown> {
	/** Name the sink gets when `sinkTo()` is called without one. */
	readonly name?: string;
	/**
	 * Delivery capability this sink declares. Exactly-once requests also
	 * require checkpointing to be enabled for the execution.
	 */
	readonly deliveryGuarantee?: SinkDeliveryGuarantee;
	/**
	 * Key of the sink's state in checkpoints and savepoints; defaults to the
	 * sink's name. A sink with `restoreState()` or `commitCheckpoint()` needs
	 * a key that is unique in the job and does not start with `source:` or
	 * `operator:`, or the job fails when it starts.
	 */
	readonly stateKey?: string;
	/** Called once per attempt before `write()`, after restore and commit recovery. */
	open?(context: SinkContext): MaybePromise<void>;
	/**
	 * Called once per attempt before `open()`. `context.restoredState`
	 * holds the restored sink state under `stateKey`. A value other than
	 * `undefined` replaces it for the attempt, unless the restored checkpoint
	 * holds state for the sink. Only `commitCheckpoint()` saves sink state.
	 */
	restoreState?(context: SinkContext): MaybePromise<unknown>;
	/**
	 * Called when a checkpoint barrier reaches the sink, between the records
	 * before and after it. Stage what was written so far and return a
	 * committable for `commitCheckpoint()`. The checkpoint stores it, so it
	 * must be a value `structuredClone` can copy. The next record arrives
	 * only after the checkpoint completes.
	 */
	prepareCheckpoint?(
		barrier: StreamCheckpointBarrier,
		context: SinkContext,
	): MaybePromise<unknown>;
	/**
	 * Commits what `prepareCheckpoint()` staged, once the checkpoint with the
	 * committable is stored. Recovery calls it again for an unfinished commit
	 * before `open()`, so it must be idempotent. A value other than
	 * `undefined` becomes the sink's state in the completed checkpoint.
	 */
	commitCheckpoint?(
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		context: SinkContext,
	): MaybePromise<unknown>;
	/**
	 * Consumes the stream's records and resolves to the sink's result, which
	 * the job result reports. Watermarks and other control elements are left
	 * out. A rejection fails the attempt. Read `records` until they end:
	 * returning earlier, for example after a `break`, fails the attempt,
	 * because the records after that point would be lost.
	 */
	write(
		records: AsyncIterable<StreamRecord<T>>,
		context: SinkContext,
	): Promise<TResult>;
	/**
	 * Called once when the attempt ends, after success or failure, also when
	 * `open()` did not run. The job waits up to six seconds for it, then
	 * stops waiting and fails, unless it already failed.
	 */
	close?(context: SinkContext): MaybePromise<void>;
}

/** A sink whose independent writer instance is created for each subtask. */
export interface StreamSinkFactory<T, TResult = unknown> {
	/** Name the sink gets when `sinkTo()` is called without one. */
	readonly name?: string;
	/**
	 * Delivery capability shared by every writer the factory creates.
	 * Exactly-once requests also require checkpointing for the execution.
	 */
	readonly deliveryGuarantee?: SinkDeliveryGuarantee;
	/**
	 * Key of the sink's state in checkpoints and savepoints; defaults to the
	 * sink's name. It must be unique in the job and must not start with
	 * `source:` or `operator:`.
	 */
	readonly stateKey?: string;
	/**
	 * Creates the writer of one sink subtask, once per attempt for each
	 * subtask this process runs, before any writer restores. The context's
	 * `restoredState` holds that writer's own state under `stateKey`. Each
	 * writer then runs the `StreamSink` lifecycle, and a checkpoint completes
	 * once every writer prepared it.
	 */
	createWriter(
		context: SinkWriterContext,
	): MaybePromise<StreamSink<T, TResult>>;
	/**
	 * Redistributes writer states, keyed by subtask index, when a savepoint
	 * is restored at a different parallelism. Without it, such a restore
	 * fails unless non-restored state is allowed.
	 */
	rescaleState?(
		oldParallelism: number,
		newParallelism: number,
		states: ReadonlyMap<number, unknown>,
		context: SinkContext,
	): MaybePromise<ReadonlyMap<number, unknown>>;
}

/** A value, or a promise-like that resolves to it. */
export type MaybePromise<T> = T | PromiseLike<T>;

export function isPromiseLike<T>(
	value: MaybePromise<T>,
): value is PromiseLike<T> {
	if (
		(typeof value !== "object" || value === null) &&
		typeof value !== "function"
	) {
		return false;
	}
	return typeof (value as PromiseLike<T>).then === "function";
}

/** Maps one value to one value. */
export type StreamTransform<T, U> = (value: T) => MaybePromise<U>;

/** Returns whether to keep a value. */
export type StreamPredicate<T> = (value: T) => MaybePromise<boolean>;

/** Maps one value to any number of values. */
export type StreamFlatMap<T, U> = (
	value: T,
) => MaybePromise<Iterable<U> | AsyncIterable<U>>;
