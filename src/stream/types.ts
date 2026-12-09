export interface StreamRecord<T> {
	readonly value: T;
	readonly timestamp: number | undefined;
	/** Source-only metadata used to generate watermarks independently per split. */
	readonly sourceSplitId?: string;
	readonly sourceOperatorId?: number;
	readonly sourceSubtaskIndex?: number;
}

export interface StreamWatermark {
	readonly kind: "watermark";
	readonly timestamp: number;
	/** Source-only metadata used to combine split watermarks at the source boundary. */
	readonly sourceSplitId?: string;
	readonly sourceOperatorId?: number;
	readonly sourceSubtaskIndex?: number;
}

export interface StreamWatermarkStatus {
	readonly kind: "watermark-status";
	readonly status: "active" | "idle";
	/** Source-only metadata used to track idleness independently per split. */
	readonly sourceSplitId?: string;
	readonly sourceOperatorId?: number;
	readonly sourceSubtaskIndex?: number;
}

export interface StreamCheckpointBarrier {
	readonly kind: "checkpoint";
	readonly checkpointId: bigint;
	readonly states: ReadonlyMap<string, unknown>;
	/** Set on the last checkpoint barrier emitted by a finite source. */
	readonly isTerminal?: true;
}

export interface StreamSideOutput {
	readonly kind: "side-output";
	readonly tagId: string;
	readonly value: unknown;
	readonly timestamp: number | undefined;
}

export type StreamElement<T> =
	| StreamRecord<T>
	| StreamWatermark
	| StreamWatermarkStatus
	| StreamCheckpointBarrier
	| StreamSideOutput;

export class OutputTag<T> {
	declare readonly __outputType?: (value: T) => T;

	constructor(readonly id: string) {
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

export interface TimeWindow {
	readonly start: number;
	readonly end: number;
}

export interface TimeWindowResult<K, T> {
	readonly key: K | undefined;
	readonly window: TimeWindow;
	readonly value: T;
}

export type StreamInput<T> = Iterable<T> | AsyncIterable<T>;

export interface SourceContext {
	readonly executionId: string;
	readonly jobName: string;
	readonly signal: AbortSignal;
	/** Local operator or sink writer subtask index in parallel execution. */
	readonly subtaskIndex?: number;
	/** Parallelism of the operator that owns this context. */
	readonly operatorParallelism?: number;
	/** Current operator ID when a parallel source creates its reader tasks. */
	readonly operatorId?: number;
	/** Key-group count used by the current operator for keyed routing. */
	readonly maxParallelism?: number;
	readonly workerRuntime?: import("./worker-exchange.js").WorkerRuntimeContext;
	readonly restoredState: ReadonlyMap<string, unknown>;
	readonly restoredCheckpointId?: bigint;
	readonly checkpointingEnabled?: boolean;
	readonly checkpointIntervalMs?: number;
	readonly autoWatermarkIntervalMs?: number;
	readonly watermarkAlignment?: import("./watermark-alignment.js").WatermarkAlignmentRuntime;
	readonly metricGroup?: import("./metrics.js").MetricGroup;
	/** Factory for optional off-heap managed-state storage scoped to an operator task. */
	readonly createStateValueStorage?: (
		operatorId: number,
		subtaskIndex: number | undefined,
		storeName: string,
	) => import("./managed-state.js").StateValueStorage;
	/** Runtime routing for watermark alignment controls on source splits. */
	readonly sourceReaderControl?: SourceReaderControlRuntime;
}

export interface SourceReaderControlRuntime {
	registerReader(
		sourceId: number,
		subtaskIndex: number,
		handler: (
			splitsToPause: readonly string[],
			splitsToResume: readonly string[],
		) => MaybePromise<void>,
	): () => void;
	pauseOrResumeSplits(
		sourceId: number,
		subtaskIndex: number,
		splitsToPause: readonly string[],
		splitsToResume: readonly string[],
		signal?: AbortSignal,
	): MaybePromise<void>;
}

export interface SinkContext extends SourceContext {
	readonly sinkName: string;
	getMetricGroup(): import("./metrics.js").MetricGroup;
	readonly hasPendingCheckpointCommit?: boolean;
	readonly acknowledgeCheckpoint?: (
		barrier: StreamCheckpointBarrier,
		committable: unknown,
	) => Promise<void>;
}

/** Context supplied when a factory creates one independent sink writer. */
export interface SinkWriterContext extends SinkContext {
	readonly subtaskIndex: number;
}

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
	readonly kind: "split-finished";
	readonly splitId: string;
}

/** Events a split source reader may emit from `read()`. */
export type SplitSourceReaderEvent<T> =
	| SourceReaderEvent<T>
	| SourceSplitFinishedEvent;

export type StreamSourceEvent<T> =
	| SourceReaderEvent<T>
	/** Report a safe source position for the execution checkpoint trigger. */
	| { readonly kind: "checkpoint" };

export interface CheckpointableStreamSource<T> {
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
	/** Restore `open()` so it resumes from the saved source position. */
	readonly restoreState: (
		state: unknown,
		context: SourceContext,
	) => MaybePromise<void>;
	notifyCheckpointComplete?(
		checkpointId: bigint,
		context?: SourceContext,
	): MaybePromise<void>;
	notifyCheckpointAborted?(
		checkpointId: bigint,
		context?: SourceContext,
	): MaybePromise<void>;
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
	 * single barrier after the input ends.
	 */
	readonly checkpointMode?: "end" | "request";
	readonly supportsRestore?: boolean;
}

/** A checkpointable source that can create one reader source per subtask. */
export interface ParallelCheckpointableStreamSource<T>
	extends CheckpointableStreamSource<T> {
	rescaleSubtaskStates?(
		oldParallelism: number,
		newParallelism: number,
		states: ReadonlyMap<number | undefined, unknown>,
		context: SourceContext,
	): MaybePromise<ReadonlyMap<number | undefined, unknown>>;
	createSubtaskSources(
		parallelism: number,
		context: SourceContext,
		restoredSubtaskStates: readonly unknown[],
	): MaybePromise<readonly CheckpointableStreamSource<T>[]>;
}

/** Context supplied to a source reader for one source subtask. */
export interface SourceReaderContext<SourceEventT = unknown>
	extends SourceContext {
	readonly subtaskIndex: number;
	currentParallelism(): number;
	requestSplit(): MaybePromise<void>;
	sendSourceEventToCoordinator(event: SourceEventT): MaybePromise<void>;
}

/** Location data available to a split enumerator after reader registration. */
export interface SourceReaderInfo {
	readonly subtaskIndex: number;
	readonly workerId: string;
}

/** Reader that consumes assigned source splits and reports restorable state. */
export interface StreamSourceReader<T, SplitT, SourceEventT = unknown> {
	start?(context: SourceReaderContext<SourceEventT>): MaybePromise<void>;
	addSplits(splits: readonly SplitT[]): MaybePromise<void>;
	read(
		context: SourceReaderContext<SourceEventT>,
	):
		| StreamInput<SplitSourceReaderEvent<T>>
		| Promise<StreamInput<SplitSourceReaderEvent<T>>>;
	snapshotState(
		context: SourceReaderContext<SourceEventT>,
		checkpointId?: bigint,
	): MaybePromise<readonly SplitT[]>;
	restoreState(
		state: readonly SplitT[],
		context: SourceReaderContext<SourceEventT>,
	): MaybePromise<void>;
	notifyCheckpointComplete?(checkpointId: bigint): MaybePromise<void>;
	notifyCheckpointAborted?(checkpointId: bigint): MaybePromise<void>;
	handleSourceEvent?(event: SourceEventT): MaybePromise<void>;
	/** Pause and resume assigned splits for source watermark alignment. */
	pauseOrResumeSplits?(
		splitsToPause: readonly string[],
		splitsToResume: readonly string[],
	): MaybePromise<void>;
	notifyNoMoreSplits?(): MaybePromise<void>;
	close?(context: SourceReaderContext<SourceEventT>): MaybePromise<void>;
}

/** Runtime services available to a split enumerator. */
export interface SplitEnumeratorContext<SplitT, SourceEventT = unknown>
	extends SourceContext {
	readonly parallelism: number;
	currentParallelism(): number;
	registeredReaders(): ReadonlyMap<number, SourceReaderInfo>;
	assignSplit(subtaskIndex: number, split: SplitT): MaybePromise<void>;
	signalNoMoreSplits(subtaskIndex: number): MaybePromise<void>;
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
	start(
		context: SplitEnumeratorContext<SplitT, SourceEventT>,
	): MaybePromise<void>;
	addReader?(subtaskIndex: number): MaybePromise<void>;
	handleSplitRequest?(
		subtaskIndex: number,
		requesterWorkerId?: string,
	): MaybePromise<void>;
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
	snapshotState(
		context: SourceContext,
		checkpointId?: bigint,
	): MaybePromise<CheckpointT>;
	notifyCheckpointComplete?(checkpointId: bigint): MaybePromise<void>;
	notifyCheckpointAborted?(checkpointId: bigint): MaybePromise<void>;
	close?(context: SourceContext): MaybePromise<void>;
}

/** Flink-style source factory backed by a split enumerator and split readers. */
export interface SplitStreamSource<
	T,
	SplitT,
	EnumeratorState = unknown,
	SourceEventT = unknown,
> {
	readonly boundedness: "bounded" | "unbounded";
	createEnumerator(
		context: SourceContext,
		restoredState: EnumeratorState | undefined,
	): MaybePromise<StreamSplitEnumerator<SplitT, EnumeratorState, SourceEventT>>;
	createReader(
		context: SourceReaderContext<SourceEventT>,
	): MaybePromise<StreamSourceReader<T, SplitT, SourceEventT>>;
	rescaleSubtaskStates?(
		oldParallelism: number,
		newParallelism: number,
		states: ReadonlyMap<number | undefined, unknown>,
		context: SourceContext,
	): MaybePromise<ReadonlyMap<number | undefined, unknown>>;
}

export type StreamSource<T> =
	| ((context: SourceContext) => StreamInput<T> | Promise<StreamInput<T>>)
	| CheckpointableStreamSource<T>
	| SplitStreamSource<T, unknown, unknown, unknown>;

export interface StreamSink<T, TResult = unknown> {
	readonly name?: string;
	readonly stateKey?: string;
	open?(context: SinkContext): MaybePromise<void>;
	restoreState?(context: SinkContext): MaybePromise<unknown>;
	prepareCheckpoint?(
		barrier: StreamCheckpointBarrier,
		context: SinkContext,
	): MaybePromise<unknown>;
	commitCheckpoint?(
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		context: SinkContext,
	): MaybePromise<unknown>;
	write(
		records: AsyncIterable<StreamRecord<T>>,
		context: SinkContext,
	): Promise<TResult>;
	close?(context: SinkContext): MaybePromise<void>;
}

/** A sink whose independent writer instance is created for each subtask. */
export interface StreamSinkFactory<T, TResult = unknown> {
	readonly name?: string;
	readonly stateKey?: string;
	createWriter(
		context: SinkWriterContext,
	): MaybePromise<StreamSink<T, TResult>>;
	rescaleState?(
		oldParallelism: number,
		newParallelism: number,
		states: ReadonlyMap<number, unknown>,
		context: SinkContext,
	): MaybePromise<ReadonlyMap<number, unknown>>;
}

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

export type StreamTransform<T, U> = (value: T) => MaybePromise<U>;

export type StreamPredicate<T> = (value: T) => MaybePromise<boolean>;

export type StreamFlatMap<T, U> = (
	value: T,
) => MaybePromise<Iterable<U> | AsyncIterable<U>>;
