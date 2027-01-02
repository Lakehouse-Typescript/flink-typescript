import { SOURCE_SPLIT_FINISHED_STATUS } from "./async-iterable.js";
import { validateParallelism } from "./local-exchange.js";
import { checkpointStateKey } from "./checkpoint-storage.js";
import { checkpointTriggersFromContext } from "./checkpoint-triggers.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import type {
	CheckpointableStreamSource,
	ParallelCheckpointableStreamSource,
	SourceContext,
	SourceReaderContext,
	SourceReaderEvent,
	SourceReaderInfo,
	SplitEnumeratorContext,
	SplitStreamSource,
	StreamInput,
	StreamSourceReader,
	StreamSplitEnumerator,
} from "./types.js";
import type {
	WorkerRuntimeContext,
	WorkerSourceEnumeratorAction,
	WorkerSourceReaderAction,
} from "./worker-exchange.js";

import type {
	SourceSplitFinishedEvent,
	SplitSourceReaderEvent,
} from "./types.js";

export type { SourceSplitFinishedEvent, SplitSourceReaderEvent };

interface ReturnedSplit {
	readonly subtaskIndex: number;
	readonly split: unknown;
}

/** An assignment the enumerator made before its snapshot that a reader had not acknowledged. */
interface InFlightAssignment extends ReturnedSplit {
	readonly sequence: number;
}

interface SplitSourceCheckpoint {
	readonly version: 1;
	readonly readerState: readonly unknown[];
	/** Sequence of the last enumerator action applied before the reader snapshot. */
	readonly appliedAction?: number;
	/** Subtask 0: enumerator snapshot, taken before any reader snapshot. */
	readonly enumeratorState?: unknown;
	/** Subtask 0: assignments not yet acknowledged at the enumerator snapshot. */
	readonly assignmentsInFlight?: readonly InFlightAssignment[];
	/** Subtask 0: in-flight splits that a rescale handed back to the enumerator. */
	readonly returnedSplits?: readonly ReturnedSplit[];
}

type EnumeratorSnapshotFields = Pick<
	SplitSourceCheckpoint,
	"enumeratorState" | "assignmentsInFlight"
>;

/** Actions an enumerator sends to a reader, in the order it sends them. */
type SplitReaderAction =
	| { readonly kind: "assign"; readonly split: unknown }
	| { readonly kind: "no-more" }
	| { readonly kind: "event"; readonly event: unknown };

type SplitEnumerator<SplitT, EnumeratorState, SourceEventT> =
	StreamSplitEnumerator<SplitT, EnumeratorState, SourceEventT>;

/** Runtime messages carried as source events between workers. */
const SPLIT_ACTION_KEY = "__flinkTsSplitAction";
const SPLIT_BARRIER_KEY = "__flinkTsSplitBarrier";

/** Adapt a split source to the checkpointed reader contract used by the graph. */
export function toParallelCheckpointableSource<
	T,
	SplitT,
	EnumeratorState,
	SourceEventT,
>(
	source: SplitStreamSource<T, SplitT, EnumeratorState, SourceEventT>,
): ParallelCheckpointableStreamSource<T> {
	return {
		supportsRestore: true,
		snapshotState: () => undefined,
		restoreState: () => {},
		rescaleSubtaskStates: (oldParallelism, newParallelism, states, context) =>
			source.rescaleSubtaskStates
				? source.rescaleSubtaskStates.call(
						source,
						oldParallelism,
						newParallelism,
						states,
						context,
					)
				: rescaleSplitSourceStates(oldParallelism, newParallelism, states),
		createSubtaskSources: async (parallelism, context, restoredStates) =>
			new SplitSourceSubtasks(
				source,
				parallelism,
				context,
				restoredStates,
			).create(),
	};
}

/**
 * Applies enumerator actions to one reader in sequence order. A snapshot
 * pauses it so the reader state and the applied sequence agree.
 */
class SplitReaderInbox<SplitT, SourceEventT> {
	/** Highest sequence applied; lower sequences were applied before it. */
	applied = 0;
	/** Copies of the splits assigned since the last reader snapshot. */
	private assigned: unknown[] = [];
	/** Whether the reader handled a source event since its last snapshot. */
	private handledEvent = false;
	private queued = 0;
	private readonly early = new Map<
		number,
		{
			readonly action: SplitReaderAction;
			readonly resolve: () => void;
			readonly reject: (error: unknown) => void;
		}
	>();
	private tail: Promise<void> = Promise.resolve();
	private current: Promise<void> | undefined;
	private paused = false;
	private resumed: Promise<void> = Promise.resolve();
	private release: () => void = () => {};

	constructor(
		private readonly reader: StreamSourceReader<unknown, SplitT, SourceEventT>,
		private readonly checkpointing: boolean,
	) {}

	/** Forget the changes that a reader snapshot now contains. */
	snapshotTaken(): void {
		this.assigned = [];
		this.handledEvent = false;
	}

	/**
	 * Takes the splits assigned since the last reader snapshot, or returns
	 * undefined when only the reader can tell what changed since then.
	 */
	takeAssigned(): unknown[] | undefined {
		if (this.handledEvent) return undefined;
		const assigned = this.assigned;
		this.assigned = [];
		return assigned;
	}

	receive(sequence: number, action: SplitReaderAction): Promise<void> {
		if (sequence <= this.queued || this.early.has(sequence)) {
			return Promise.reject(
				new Error(`Split source action ${sequence} was delivered twice`),
			);
		}
		return new Promise<void>((resolve, reject) => {
			this.early.set(sequence, { action, resolve, reject });
			for (
				let next = this.early.get(this.queued + 1);
				next;
				next = this.early.get(this.queued + 1)
			) {
				this.queued += 1;
				this.early.delete(this.queued);
				this.enqueue(next.action, this.queued).then(next.resolve, next.reject);
			}
		});
	}

	/** Apply an action that carries no sequence, after queued actions. */
	receiveUnsequenced(action: SplitReaderAction): Promise<void> {
		return this.enqueue(action, undefined);
	}

	/** Wait for the action being applied, then hold the rest until `resume()`. */
	async pause(): Promise<void> {
		if (!this.paused) {
			this.paused = true;
			this.resumed = new Promise((resolve) => {
				this.release = resolve;
			});
		}
		await this.current?.catch(() => {});
	}

	resume(): void {
		this.paused = false;
		this.release();
	}

	private enqueue(
		action: SplitReaderAction,
		sequence: number | undefined,
	): Promise<void> {
		const run = this.tail.then(async () => {
			while (this.paused) await this.resumed;
			// The reader may change a split as it reads, so copy it first.
			const split =
				this.checkpointing && action.kind === "assign"
					? cloneCheckpointState(action.split)
					: undefined;
			const applying = Promise.resolve().then(() =>
				applyReaderAction(this.reader, action),
			);
			this.current = applying;
			try {
				await applying;
				if (split !== undefined) this.assigned.push(split);
				if (action.kind === "event") this.handledEvent = true;
				if (sequence !== undefined) this.applied = sequence;
			} finally {
				this.current = undefined;
			}
		});
		this.tail = run.catch(() => {});
		return run;
	}
}

/**
 * Enumerator-side queue for one reader. Every action gets a sequence number.
 * After an enumerator snapshot, the valve holds new actions until the reader
 * takes its own snapshot for that checkpoint.
 */
class SplitReaderOutbox {
	private readonly pending = new Set<Promise<void>>();
	private nextSequence = 1;
	private readonly unacknowledged = new Map<number, SplitReaderAction>();
	private held:
		| { readonly sequence: number; readonly action: SplitReaderAction }[]
		| undefined;
	private heldFor: bigint | undefined;
	private finished = false;
	private failure: { readonly error: unknown } | undefined;

	constructor(
		readonly subtaskIndex: number,
		private readonly transmit: (
			sequence: number,
			action: SplitReaderAction,
		) => Promise<void>,
		private readonly failSource?: (error: unknown) => void,
	) {}

	send(action: SplitReaderAction): Promise<void> {
		if (this.failure) return Promise.reject(this.failure.error);
		const sequence = this.nextSequence++;
		this.unacknowledged.set(sequence, action);
		if (this.held) {
			this.held.push({ sequence, action });
			return Promise.resolve();
		}
		return this.dispatch(sequence, action);
	}

	/** Assignments sent but not acknowledged, cloned for a checkpoint. */
	inFlightAssignments(): InFlightAssignment[] {
		const assignments: InFlightAssignment[] = [];
		for (const [sequence, action] of this.unacknowledged) {
			if (action.kind === "assign") {
				assignments.push({
					subtaskIndex: this.subtaskIndex,
					sequence,
					split: cloneCheckpointState(action.split),
				});
			}
		}
		return assignments;
	}

	/** Hold later actions until the reader passes `checkpointId`. */
	closeValve(checkpointId: bigint): void {
		if (this.finished) return;
		this.held ??= [];
		this.heldFor = checkpointId;
	}

	/** The reader reached `checkpointId`; deliver held actions after its snapshot. */
	openValve(checkpointId: bigint): void {
		if (this.failure) throw this.failure.error;
		if (this.heldFor === undefined || this.heldFor > checkpointId) return;
		this.flush();
	}

	async finish(): Promise<void> {
		this.finished = true;
		this.flush();
		await Promise.all(this.pending);
		if (this.failure) throw this.failure.error;
	}

	private flush(): void {
		const held = this.held ?? [];
		this.held = undefined;
		this.heldFor = undefined;
		for (const { sequence, action } of held) {
			// The reader applies these after its snapshot, so do not wait here.
			const delivery = this.dispatch(sequence, action)
				.catch((error: unknown) => {
					if (this.failure) return;
					this.failure = { error };
					this.failSource?.(error);
				})
				.finally(() => {
					this.pending.delete(delivery);
				});
			this.pending.add(delivery);
		}
	}

	private async dispatch(
		sequence: number,
		action: SplitReaderAction,
	): Promise<void> {
		await this.transmit(sequence, action);
		this.unacknowledged.delete(sequence);
	}
}

/** One enumerator snapshot and the assignments it could not see in reader snapshots. */
interface EnumeratorCheckpoint {
	readonly checkpointId: bigint;
	readonly enumeratorState: Promise<unknown>;
	readonly assignmentsInFlight: readonly InFlightAssignment[];
}

/**
 * Orders enumerator and reader snapshots like Flink's source coordinator: the
 * first reader to reach a checkpoint snapshots the enumerator, records
 * unacknowledged assignments, and closes every reader's valve.
 */
class SplitEnumeratorCoordinator<SplitT, EnumeratorState, SourceEventT> {
	private readonly checkpoints = new Map<bigint, EnumeratorCheckpoint>();
	private latestCheckpointId: bigint | undefined;

	constructor(
		private readonly enumerator: SplitEnumerator<
			SplitT,
			EnumeratorState,
			SourceEventT
		>,
		private readonly context: SourceContext,
		readonly outboxes: ReadonlyMap<number, SplitReaderOutbox>,
	) {}

	/** Reader `subtaskIndex` reached `checkpointId` and is about to snapshot. */
	barrier(
		subtaskIndex: number,
		checkpointId: bigint,
	): EnumeratorCheckpoint | undefined {
		const checkpoint = this.begin(checkpointId);
		this.outboxes.get(subtaskIndex)?.openValve(checkpointId);
		return checkpoint;
	}

	/** Enumerator fields of subtask 0's snapshot. */
	async snapshot(
		checkpoint: EnumeratorCheckpoint | undefined,
		checkpointId: bigint | undefined,
	): Promise<EnumeratorSnapshotFields> {
		if (!checkpoint) {
			return {
				enumeratorState: await this.enumerator.snapshotState(
					this.context,
					checkpointId,
				),
			};
		}
		this.checkpoints.delete(checkpoint.checkpointId);
		return {
			enumeratorState: await checkpoint.enumeratorState,
			...(checkpoint.assignmentsInFlight.length > 0 && {
				assignmentsInFlight: checkpoint.assignmentsInFlight,
			}),
		};
	}

	/**
	 * The enumerator fields of a checkpoint that no snapshot of subtask 0
	 * took because that reader finished in an earlier one.
	 */
	unclaimedSnapshot(
		checkpointId: bigint,
	): (() => Promise<EnumeratorSnapshotFields>) | undefined {
		const checkpoint = this.checkpoints.get(checkpointId);
		return checkpoint && (() => this.snapshot(checkpoint, checkpointId));
	}

	async readerFinished(subtaskIndex: number): Promise<void> {
		await this.outboxes.get(subtaskIndex)?.finish();
	}

	private begin(checkpointId: bigint): EnumeratorCheckpoint | undefined {
		const existing = this.checkpoints.get(checkpointId);
		if (
			existing ||
			(this.latestCheckpointId !== undefined &&
				checkpointId <= this.latestCheckpointId)
		) {
			// A late barrier for an older checkpoint has nothing left to order.
			return existing;
		}
		this.checkpoints.clear();
		this.latestCheckpointId = checkpointId;
		const assignmentsInFlight: InFlightAssignment[] = [];
		for (const outbox of this.outboxes.values()) {
			// A loop, not push(...): spread arguments overflow the stack when
			// many assignments are in flight.
			for (const assignment of outbox.inFlightAssignments()) {
				assignmentsInFlight.push(assignment);
			}
			outbox.closeValve(checkpointId);
		}
		const checkpoint: EnumeratorCheckpoint = {
			checkpointId,
			assignmentsInFlight,
			enumeratorState: snapshotNow(() =>
				this.enumerator.snapshotState(this.context, checkpointId),
			),
		};
		this.checkpoints.set(checkpointId, checkpoint);
		return checkpoint;
	}
}

/** Services a reader subtask needs from the split source that created it. */
interface SplitReaderHost<SplitT, EnumeratorState, SourceEventT> {
	readonly enumerator:
		| SplitEnumerator<SplitT, EnumeratorState, SourceEventT>
		| undefined;
	readerBarrier(
		subtaskIndex: number,
		checkpointId: bigint,
	): Promise<EnumeratorCheckpoint | undefined>;
	enumeratorSnapshot(
		checkpoint: EnumeratorCheckpoint | undefined,
		checkpointId: bigint | undefined,
	): Promise<EnumeratorSnapshotFields>;
	reportReaderFinished(subtaskIndex: number): Promise<void>;
}

/** One reader created on this worker and the source subtask that drives it. */
class SplitReaderSubtask<T, SplitT, EnumeratorState, SourceEventT> {
	readonly inbox: SplitReaderInbox<SplitT, SourceEventT>;
	unregisterRemoteHandler: (() => void) | undefined;
	unregisterControl: (() => void) | undefined;
	private closing: Promise<void> | undefined;

	constructor(
		readonly subtaskIndex: number,
		readonly reader: StreamSourceReader<T, SplitT, SourceEventT>,
		readonly context: SourceReaderContext<SourceEventT>,
		private readonly host: SplitReaderHost<
			SplitT,
			EnumeratorState,
			SourceEventT
		>,
	) {
		this.inbox = new SplitReaderInbox(
			reader,
			context.checkpointingEnabled ?? false,
		);
	}

	/** Handle an action relayed from the enumerator on worker 0. */
	async receiveRemoteAction(action: WorkerSourceReaderAction): Promise<void> {
		if (action.kind === "pause-resume") {
			return pauseOrResumeSplits(
				this.reader,
				action.splitsToPause,
				action.splitsToResume,
			);
		}
		const sequenced =
			action.kind === "event" ? readSequencedAction(action.event) : undefined;
		return sequenced
			? this.inbox.receive(sequenced.sequence, sequenced.action)
			: this.inbox.receiveUnsequenced(action);
	}

	async snapshot(checkpointId: bigint | undefined): Promise<unknown> {
		await this.inbox.pause();
		try {
			const checkpoint =
				checkpointId === undefined
					? undefined
					: await this.host.readerBarrier(this.subtaskIndex, checkpointId);
			const readerState = await this.reader.snapshotState(
				this.context,
				checkpointId,
			);
			this.inbox.snapshotTaken();
			const appliedAction = this.inbox.applied;
			const enumeratorFields =
				this.subtaskIndex === 0
					? await this.host.enumeratorSnapshot(checkpoint, checkpointId)
					: undefined;
			return {
				version: 1,
				readerState,
				...(appliedAction > 0 && { appliedAction }),
				...enumeratorFields,
			} satisfies SplitSourceCheckpoint;
		} finally {
			this.inbox.resume();
		}
	}

	/** Release a reader whose source subtask never started. */
	async discard(): Promise<void> {
		this.unregisterRemoteHandler?.();
		this.unregisterControl?.();
		await this.reader.close?.(this.context);
	}

	/** Closes the reader once; later callers wait for that close to finish. */
	async close(): Promise<void> {
		if (this.closing) {
			await this.closing.catch(() => {});
			return;
		}
		this.closing = this.closeOnce();
		await this.closing;
	}

	private async closeOnce(): Promise<void> {
		try {
			this.unregisterRemoteHandler?.();
			this.unregisterControl?.();
			await this.reader.close?.(this.context);
		} finally {
			await this.host.reportReaderFinished(this.subtaskIndex);
		}
	}

	toSource(): CheckpointableStreamSource<T> {
		const { reader } = this;
		const enumerator =
			this.subtaskIndex === 0 ? this.host.enumerator : undefined;
		return {
			supportsRestore: true,
			checkpointMode: "read-boundary",
			openWithCheckpoints: async () => {
				let input: StreamInput<SplitSourceReaderEvent<T>>;
				try {
					input = await reader.read(this.context);
				} catch (error) {
					await this.close();
					throw error;
				}
				return splitReaderEvents(input);
			},
			snapshotState: (_sourceContext, checkpointId) =>
				this.snapshot(checkpointId),
			prepareCheckpoint: (state, checkpointId) =>
				this.prepareCheckpoint(state, checkpointId),
			...(reader.notifyCheckpointComplete !== undefined ||
			enumerator?.notifyCheckpointComplete !== undefined
				? {
						notifyCheckpointComplete: async (checkpointId: bigint) => {
							await notifySourceCheckpoint(checkpointId, [
								() => reader.notifyCheckpointComplete?.(checkpointId),
								() => enumerator?.notifyCheckpointComplete?.(checkpointId),
							]);
						},
					}
				: {}),
			...(reader.notifyCheckpointAborted !== undefined ||
			enumerator?.notifyCheckpointAborted !== undefined
				? {
						notifyCheckpointAborted: async (checkpointId: bigint) => {
							await notifySourceCheckpoint(checkpointId, [
								() => reader.notifyCheckpointAborted?.(checkpointId),
								() => enumerator?.notifyCheckpointAborted?.(checkpointId),
							]);
						},
					}
				: {}),
			close: () => this.close(),
			restoreState: () => {},
		};
	}

	/**
	 * Completes the state saved before the read in progress. The read may never
	 * end when the reader waits for its splits to get records, so splits that
	 * arrived since then join the saved ones instead of delaying the barrier.
	 */
	private async prepareCheckpoint(
		state: unknown,
		checkpointId: bigint,
	): Promise<unknown> {
		const saved = state as SplitSourceCheckpoint;
		await this.inbox.pause();
		try {
			const assigned = this.inbox.takeAssigned();
			if (!assigned) return undefined;
			const appliedAction = this.inbox.applied;
			const checkpoint = await this.host.readerBarrier(
				this.subtaskIndex,
				checkpointId,
			);
			const fields =
				this.subtaskIndex === 0
					? await this.host.enumeratorSnapshot(checkpoint, checkpointId)
					: undefined;
			return {
				version: 1,
				readerState: [...saved.readerState, ...assigned],
				...(appliedAction > 0 && { appliedAction }),
				...fields,
			} satisfies SplitSourceCheckpoint;
		} finally {
			this.inbox.resume();
		}
	}
}

/** Notify the reader and enumerator in order, even when either one fails. */
async function notifySourceCheckpoint(
	checkpointId: bigint,
	callbacks: readonly (() => unknown)[],
): Promise<void> {
	const errors: unknown[] = [];
	for (const callback of callbacks) {
		try {
			await callback();
		} catch (error) {
			errors.push(error);
		}
	}
	if (errors.length === 1) throw errors[0];
	if (errors.length > 1) {
		throw new AggregateError(
			errors,
			`Source checkpoint ${checkpointId} notifications failed`,
		);
	}
}

/** Creates the readers of one worker and, on worker 0, runs the enumerator. */
class SplitSourceSubtasks<T, SplitT, EnumeratorState, SourceEventT>
	implements SplitReaderHost<SplitT, EnumeratorState, SourceEventT>
{
	enumerator:
		| SplitEnumerator<SplitT, EnumeratorState, SourceEventT>
		| undefined;
	private coordinator:
		| SplitEnumeratorCoordinator<SplitT, EnumeratorState, SourceEventT>
		| undefined;
	private readonly runtime: WorkerRuntimeContext | undefined;
	private readonly sourceId: number;
	private readonly readers = new Map<
		number,
		SplitReaderSubtask<T, SplitT, EnumeratorState, SourceEventT>
	>();
	private readonly registeredReaders = new Map<number, SourceReaderInfo>();
	private readonly finishedSubtasks = new Set<number>();
	private enumeratorStartCompleted = false;
	private enumeratorClosed = false;
	private unregisterEnumerator: (() => void) | undefined;
	private unregisterReaderFinished: (() => void) | undefined;
	private unregisterEnumeratorListener: (() => void) | undefined;
	private releaseEnumeratorRequests!: () => void;
	private readonly enumeratorStarted = new Promise<void>((resolve) => {
		this.releaseEnumeratorRequests = resolve;
	});

	constructor(
		private readonly source: SplitStreamSource<
			T,
			SplitT,
			EnumeratorState,
			SourceEventT
		>,
		private readonly parallelism: number,
		private readonly context: SourceContext,
		private readonly restoredStates: readonly unknown[],
	) {
		validateParallelism(parallelism);
		if (restoredStates.length !== parallelism) {
			throw new Error(
				"Split source requires restored state for every source reader",
			);
		}
		if (context.operatorId === undefined) {
			throw new Error("Split source requires its graph operator ID");
		}
		this.runtime = context.workerRuntime;
		this.sourceId = context.operatorId;
	}

	/** Whether this worker relays reader calls to the enumerator on worker 0. */
	private get remoteFromEnumerator(): boolean {
		return (
			this.runtime !== undefined &&
			this.runtime.workerCount > 1 &&
			this.runtime.workerIndex !== 0
		);
	}

	async create(): Promise<CheckpointableStreamSource<T>[]> {
		const ownsEnumerator = !this.runtime || this.runtime.workerIndex === 0;
		const restoredEnumeratorState = readSplitSourceCheckpoint(
			this.restoredStates[0],
			0,
		)?.enumeratorState as EnumeratorState | undefined;
		this.enumerator = ownsEnumerator
			? ((await this.source.createEnumerator(
					this.context,
					restoredEnumeratorState,
				)) as SplitEnumerator<SplitT, EnumeratorState, SourceEventT>)
			: undefined;
		try {
			for (const subtaskIndex of this.localSubtasks()) {
				await this.createReader(subtaskIndex);
			}
		} catch (error) {
			await closeReaders(this.readers.values());
			await Promise.resolve()
				.then(() => this.enumerator?.close?.(this.context))
				.catch(() => {});
			throw error;
		}
		try {
			if (this.enumerator) await this.startEnumerator(this.enumerator);
			await Promise.all(
				[...this.readers.values()].map(({ reader, context }) =>
					reader.start?.(context),
				),
			);
		} catch (error) {
			this.releaseEnumeratorRequests();
			await closeReaders(this.readers.values());
			this.unregisterEnumerator?.();
			this.unregisterReaderFinished?.();
			await this.enumerator?.close?.(this.context);
			throw error;
		}
		return Array.from(
			{ length: this.parallelism },
			(_, subtaskIndex) =>
				this.readers.get(subtaskIndex)?.toSource() ??
				emptyCheckpointableSource<T>(),
		);
	}

	async readerBarrier(
		subtaskIndex: number,
		checkpointId: bigint,
	): Promise<EnumeratorCheckpoint | undefined> {
		if (this.coordinator) {
			return this.coordinator.barrier(subtaskIndex, checkpointId);
		}
		if (this.remoteFromEnumerator) {
			await this.runtime!.exchange.sendSourceEventToEnumerator(
				this.sourceId,
				subtaskIndex,
				{ [SPLIT_BARRIER_KEY]: checkpointId },
				this.context.signal,
			);
		}
		return undefined;
	}

	async enumeratorSnapshot(
		checkpoint: EnumeratorCheckpoint | undefined,
		checkpointId: bigint | undefined,
	): Promise<EnumeratorSnapshotFields> {
		return this.coordinator
			? this.coordinator.snapshot(checkpoint, checkpointId)
			: {};
	}

	async reportReaderFinished(subtaskIndex: number): Promise<void> {
		if (this.remoteFromEnumerator) {
			await this.runtime!.exchange.reportSourceReaderFinished(
				this.sourceId,
				subtaskIndex,
			);
		} else {
			await this.markReaderFinished(subtaskIndex);
		}
	}

	private localSubtasks(): Iterable<number> {
		const runtime = this.runtime;
		return new Set(
			runtime?.schedule
				? runtime.schedule.tasks
						.filter(
							(task) =>
								task.kind === "operator" &&
								task.id === this.sourceId &&
								task.workerId === runtime.workerId,
						)
						.map((task) => task.subtaskIndex)
				: Array.from({ length: this.parallelism }, (_, index) => index),
		);
	}

	private async createReader(subtaskIndex: number): Promise<void> {
		const readerContext = this.readerContext(subtaskIndex);
		const reader = await this.source.createReader(readerContext);
		const subtask = new SplitReaderSubtask(
			subtaskIndex,
			reader,
			readerContext,
			this,
		);
		this.readers.set(subtaskIndex, subtask);
		await reader.restoreState(
			(readSplitSourceCheckpoint(
				this.restoredStates[subtaskIndex],
				subtaskIndex,
			)?.readerState as readonly SplitT[] | undefined) ?? [],
			readerContext,
		);
		if (this.context.sourceReaderControl) {
			subtask.unregisterControl =
				this.context.sourceReaderControl.registerReader(
					this.sourceId,
					subtaskIndex,
					(splitsToPause, splitsToResume) =>
						pauseOrResumeSplits(reader, splitsToPause, splitsToResume),
				);
		}
		if (this.remoteFromEnumerator) {
			const runtime = this.runtime!;
			subtask.unregisterRemoteHandler = runtime.exchange.registerSourceReader(
				this.sourceId,
				subtaskIndex,
				(action) => subtask.receiveRemoteAction(action),
			);
			await runtime.exchange.registerSourceReaderAtEnumerator(
				this.sourceId,
				subtaskIndex,
				runtime.workerId,
				this.context.signal,
			);
		}
	}

	private readerContext(
		subtaskIndex: number,
	): SourceReaderContext<SourceEventT> {
		const { runtime, sourceId, context } = this;
		return {
			...context,
			subtaskIndex,
			currentParallelism: () => this.parallelism,
			requestSplit: async () => {
				if (this.remoteFromEnumerator) {
					await runtime!.exchange.requestSourceSplit(
						sourceId,
						subtaskIndex,
						context.signal,
						runtime!.workerId,
					);
					return;
				}
				if (!this.enumerator?.handleSplitRequest) {
					throw new Error(
						"The source split enumerator cannot handle split requests",
					);
				}
				await this.enumerator.handleSplitRequest(
					subtaskIndex,
					runtime?.workerId ?? "local",
				);
			},
			sendSourceEventToCoordinator: async (event) => {
				if (this.remoteFromEnumerator) {
					await runtime!.exchange.sendSourceEventToEnumerator(
						sourceId,
						subtaskIndex,
						event,
						context.signal,
					);
					return;
				}
				await this.enumerator?.handleSourceEvent?.(
					subtaskIndex,
					structuredClone(event),
				);
			},
		};
	}

	private async startEnumerator(
		enumerator: SplitEnumerator<SplitT, EnumeratorState, SourceEventT>,
	): Promise<void> {
		const runtime = this.runtime;
		this.coordinator = new SplitEnumeratorCoordinator(
			enumerator,
			this.context,
			this.createOutboxes(),
		);
		this.registerEnumeratorCheckpoints(this.coordinator);
		const enumeratorContext = this.enumeratorContext();
		if (runtime && runtime.workerCount > 1) {
			this.unregisterEnumerator = runtime.exchange.registerSourceEnumerator(
				this.sourceId,
				async (subtaskIndex, action) => {
					await this.enumeratorStarted;
					await this.handleRemoteReaderAction(subtaskIndex, action);
				},
			);
			this.unregisterReaderFinished =
				runtime.exchange.registerSourceReaderFinished(
					this.sourceId,
					async (subtaskIndex) => {
						await this.enumeratorStarted;
						await this.markReaderFinished(subtaskIndex);
					},
				);
		}
		await this.returnRestoredSplits(enumerator, enumeratorContext);
		await enumerator.start(enumeratorContext);
		this.enumeratorStartCompleted = true;
		this.releaseEnumeratorRequests();
		for (const subtaskIndex of this.readers.keys()) {
			await this.registerReader(subtaskIndex, {
				subtaskIndex,
				workerId: runtime?.workerId ?? "local",
			});
		}
		await this.closeEnumeratorIfComplete();
	}

	/**
	 * Keeps the enumerator in checkpoints that complete after reader 0, whose
	 * snapshot normally carries its state, has finished.
	 */
	private registerEnumeratorCheckpoints(
		coordinator: SplitEnumeratorCoordinator<
			SplitT,
			EnumeratorState,
			SourceEventT
		>,
	): void {
		if (this.parallelism === 1) return;
		checkpointTriggersFromContext(this.context)?.registerStateUpdater(
			(checkpointId) => {
				const snapshot = coordinator.unclaimedSnapshot(checkpointId);
				return (
					snapshot && {
						stateKey: checkpointStateKey("source", this.sourceId, 0),
						apply: async (state) => {
							const { version, readerState, appliedAction } =
								readSplitSourceCheckpoint(state, 0)!;
							return {
								version,
								readerState,
								...(appliedAction !== undefined && { appliedAction }),
								...(await snapshot()),
							} satisfies SplitSourceCheckpoint;
						},
					}
				);
			},
		);
	}

	/** Notifies the enumerator itself once reader 0 no longer does. */
	private registerEnumeratorListener(): void {
		const { enumerator } = this;
		if (!enumerator || this.enumeratorClosed) return;
		this.unregisterEnumeratorListener ??= checkpointTriggersFromContext(
			this.context,
		)?.registerCheckpointListener({
			...(enumerator.notifyCheckpointComplete && {
				notifyCheckpointComplete: async (checkpointId) => {
					await enumerator.notifyCheckpointComplete!(checkpointId);
				},
			}),
			...(enumerator.notifyCheckpointAborted && {
				notifyCheckpointAborted: async (checkpointId) => {
					await enumerator.notifyCheckpointAborted!(checkpointId);
				},
			}),
		});
	}

	/** Give splits that no reader checkpoint contains back to the enumerator. */
	private async returnRestoredSplits(
		enumerator: SplitEnumerator<SplitT, EnumeratorState, SourceEventT>,
		enumeratorContext: SplitEnumeratorContext<SplitT, SourceEventT>,
	): Promise<void> {
		const returned = restoredReturnedSplits(
			this.restoredStates,
			this.parallelism,
		);
		for (const [subtaskIndex, splits] of returned) {
			if (enumerator.addSplitsBack) {
				await enumerator.addSplitsBack(splits as SplitT[], subtaskIndex);
			} else {
				for (const split of splits) {
					await enumeratorContext.assignSplit(subtaskIndex, split as SplitT);
				}
			}
		}
	}

	private createOutboxes(): Map<number, SplitReaderOutbox> {
		const { runtime, sourceId } = this;
		const outboxes = new Map<number, SplitReaderOutbox>();
		for (
			let subtaskIndex = 0;
			subtaskIndex < this.parallelism;
			subtaskIndex++
		) {
			const local = this.readers.get(subtaskIndex);
			if (local) {
				outboxes.set(
					subtaskIndex,
					new SplitReaderOutbox(
						subtaskIndex,
						(sequence, action) => local.inbox.receive(sequence, action),
						this.context.failSource,
					),
				);
			} else if (runtime && runtime.workerCount > 1) {
				outboxes.set(
					subtaskIndex,
					new SplitReaderOutbox(
						subtaskIndex,
						async (sequence, action) =>
							runtime.exchange.assignSourceSplit(
								sourceId,
								workerIndexForSubtask(runtime, sourceId, subtaskIndex),
								subtaskIndex,
								{
									kind: "event",
									event: { [SPLIT_ACTION_KEY]: { sequence, action } },
								},
								this.context.signal,
							),
						this.context.failSource,
					),
				);
			}
		}
		return outboxes;
	}

	private enumeratorContext(): SplitEnumeratorContext<SplitT, SourceEventT> {
		return {
			...this.context,
			parallelism: this.parallelism,
			currentParallelism: () => this.parallelism,
			registeredReaders: () => new Map(this.registeredReaders),
			assignSplit: (subtaskIndex, split) =>
				this.sendToReader(subtaskIndex, { kind: "assign", split }),
			signalNoMoreSplits: (subtaskIndex) =>
				this.sendToReader(subtaskIndex, { kind: "no-more" }),
			sendEventToSourceReader: (subtaskIndex, event) =>
				this.sendToReader(subtaskIndex, {
					kind: "event",
					event: structuredClone(event),
				}),
		};
	}

	private async sendToReader(
		subtaskIndex: number,
		action: SplitReaderAction,
	): Promise<void> {
		validateSubtaskIndex(subtaskIndex, this.parallelism);
		const outbox = this.coordinator?.outboxes.get(subtaskIndex);
		if (!outbox) {
			throw new Error(`Source reader ${subtaskIndex} is not available`);
		}
		await outbox.send(action);
	}

	private async handleRemoteReaderAction(
		subtaskIndex: number,
		action: WorkerSourceEnumeratorAction,
	): Promise<void> {
		const enumerator = this.enumerator!;
		if (action.kind === "reader-registered") {
			await this.registerReader(subtaskIndex, {
				subtaskIndex,
				workerId: action.workerId,
			});
		} else if (action.kind === "split-request") {
			if (!enumerator.handleSplitRequest) {
				throw new Error(
					"The source split enumerator cannot handle split requests",
				);
			}
			await enumerator.handleSplitRequest(
				subtaskIndex,
				action.requesterWorkerId,
			);
		} else if (action.kind === "reader-control") {
			if (!this.context.sourceReaderControl) {
				throw new Error("Source reader control runtime is unavailable");
			}
			await this.context.sourceReaderControl.pauseOrResumeSplits(
				this.sourceId,
				subtaskIndex,
				action.splitsToPause,
				action.splitsToResume,
				this.context.signal,
			);
		} else {
			const checkpointId = readBarrierCheckpointId(action.event);
			if (checkpointId === undefined) {
				await enumerator.handleSourceEvent?.(
					subtaskIndex,
					action.event as SourceEventT,
				);
			} else {
				validateSubtaskIndex(subtaskIndex, this.parallelism);
				this.coordinator!.barrier(subtaskIndex, checkpointId);
			}
		}
	}

	private async registerReader(
		subtaskIndex: number,
		readerInfo: SourceReaderInfo,
	): Promise<void> {
		validateSubtaskIndex(subtaskIndex, this.parallelism);
		const previous = this.registeredReaders.get(subtaskIndex);
		if (previous?.workerId === readerInfo.workerId) return;
		this.registeredReaders.set(subtaskIndex, readerInfo);
		try {
			await this.enumerator?.addReader?.(subtaskIndex);
		} catch (error) {
			if (previous) this.registeredReaders.set(subtaskIndex, previous);
			else this.registeredReaders.delete(subtaskIndex);
			throw error;
		}
	}

	private async markReaderFinished(subtaskIndex: number): Promise<void> {
		validateSubtaskIndex(subtaskIndex, this.parallelism);
		try {
			await this.coordinator?.readerFinished(subtaskIndex);
		} finally {
			this.finishedSubtasks.add(subtaskIndex);
			if (subtaskIndex === 0) this.registerEnumeratorListener();
			await this.closeEnumeratorIfComplete();
		}
	}

	private async closeEnumeratorIfComplete(): Promise<void> {
		if (
			!this.enumerator ||
			this.enumeratorClosed ||
			!this.enumeratorStartCompleted ||
			this.finishedSubtasks.size < this.parallelism
		)
			return;
		this.enumeratorClosed = true;
		this.unregisterEnumerator?.();
		this.unregisterReaderFinished?.();
		this.unregisterEnumeratorListener?.();
		await this.enumerator.close?.(this.context);
	}
}

export function isSplitStreamSource<T>(
	source: unknown,
): source is SplitStreamSource<T, unknown, unknown, unknown> {
	return (
		typeof source === "object" &&
		source !== null &&
		typeof (source as Partial<SplitStreamSource<T, unknown, unknown, unknown>>)
			.createEnumerator === "function" &&
		typeof (source as Partial<SplitStreamSource<T, unknown, unknown, unknown>>)
			.createReader === "function"
	);
}

/**
 * Redistribute split-reader snapshots round-robin and retain enumerator state.
 * Assignments that were in flight at the checkpoint are handed back to the
 * enumerator on restore.
 */
export function rescaleSplitSourceStates(
	oldParallelism: number,
	newParallelism: number,
	states: ReadonlyMap<number | undefined, unknown>,
): ReadonlyMap<number | undefined, unknown> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error("Split source rescaling requires state from every reader");
	}

	const snapshots = new Array<SplitSourceCheckpoint | undefined>(
		oldParallelism,
	);
	for (const [savedSubtaskIndex, value] of states) {
		const subtaskIndex =
			savedSubtaskIndex === undefined && oldParallelism === 1
				? 0
				: savedSubtaskIndex;
		if (subtaskIndex === undefined) {
			throw new RangeError(
				"Split source state has an invalid saved reader index",
			);
		}
		validateSubtaskIndex(subtaskIndex, oldParallelism);
		const snapshot = readSplitSourceCheckpoint(value, subtaskIndex);
		if (!snapshot) {
			throw new Error(`Split source state is missing reader ${subtaskIndex}`);
		}
		snapshots[subtaskIndex] = snapshot;
	}

	const splitPartitions = Array.from(
		{ length: newParallelism },
		() => [] as unknown[],
	);
	let splitIndex = 0;
	for (const snapshot of snapshots) {
		for (const split of snapshot!.readerState) {
			splitPartitions[splitIndex % newParallelism]!.push(
				cloneCheckpointState(split),
			);
			splitIndex += 1;
		}
	}

	const firstSnapshot = snapshots[0]!;
	const hasEnumeratorState = Object.hasOwn(firstSnapshot, "enumeratorState");
	const returnedSplits = [...returnedSplitsOf(snapshots)].map(
		({ subtaskIndex, split }) => ({
			subtaskIndex: subtaskIndex % newParallelism,
			split: cloneCheckpointState(split),
		}),
	);
	return new Map(
		Array.from({ length: newParallelism }, (_, subtaskIndex) => [
			newParallelism === 1 ? undefined : subtaskIndex,
			{
				version: 1 as const,
				readerState: splitPartitions[subtaskIndex]!,
				...(subtaskIndex === 0 &&
					hasEnumeratorState && {
						enumeratorState: cloneCheckpointState(
							firstSnapshot.enumeratorState,
						),
					}),
				...(subtaskIndex === 0 &&
					returnedSplits.length > 0 && { returnedSplits }),
			} satisfies SplitSourceCheckpoint,
		]),
	);
}

/** Splits that the checkpointed readers did not receive, grouped by reader. */
function restoredReturnedSplits(
	restoredStates: readonly unknown[],
	parallelism: number,
): Map<number, unknown[]> {
	const snapshots = restoredStates.map((state, subtaskIndex) =>
		readSplitSourceCheckpoint(state, subtaskIndex),
	);
	const returned = new Map<number, unknown[]>();
	for (const { subtaskIndex, split } of returnedSplitsOf(snapshots)) {
		const target = subtaskIndex % parallelism;
		const splits = returned.get(target);
		if (splits) splits.push(split);
		else returned.set(target, [split]);
	}
	return returned;
}

/**
 * Rescaled returned splits, then in-flight assignments that the receiving
 * reader had not applied when it took its snapshot.
 */
function* returnedSplitsOf(
	snapshots: readonly (SplitSourceCheckpoint | undefined)[],
): Iterable<ReturnedSplit> {
	const coordinator = snapshots[0];
	yield* coordinator?.returnedSplits ?? [];
	for (const assignment of coordinator?.assignmentsInFlight ?? []) {
		const applied = snapshots[assignment.subtaskIndex]?.appliedAction ?? 0;
		if (assignment.sequence > applied) yield assignment;
	}
}

function readSplitSourceCheckpoint(
	value: unknown,
	subtaskIndex: number,
): SplitSourceCheckpoint | undefined {
	if (value === undefined) return undefined;
	if (
		!value ||
		typeof value !== "object" ||
		!("version" in value) ||
		value.version !== 1 ||
		!("readerState" in value) ||
		!Array.isArray(value.readerState) ||
		("appliedAction" in value && !isSequence(value.appliedAction, 0)) ||
		(subtaskIndex !== 0 &&
			("enumeratorState" in value ||
				"assignmentsInFlight" in value ||
				"returnedSplits" in value)) ||
		("assignmentsInFlight" in value &&
			!isReturnedSplitArray(value.assignmentsInFlight, true)) ||
		("returnedSplits" in value &&
			!isReturnedSplitArray(value.returnedSplits, false))
	) {
		throw new Error(`Invalid split source state for reader ${subtaskIndex}`);
	}
	return value as SplitSourceCheckpoint;
}

function isReturnedSplitArray(value: unknown, sequenced: boolean): boolean {
	return (
		Array.isArray(value) &&
		value.every(
			(entry: unknown) =>
				typeof entry === "object" &&
				entry !== null &&
				"split" in entry &&
				"subtaskIndex" in entry &&
				isSequence(entry.subtaskIndex, 0) &&
				(!sequenced || ("sequence" in entry && isSequence(entry.sequence, 1))),
		)
	);
}

function isSequence(value: unknown, minimum: number): value is number {
	return Number.isSafeInteger(value) && (value as number) >= minimum;
}

function validateSubtaskIndex(subtaskIndex: number, parallelism: number): void {
	if (
		!Number.isSafeInteger(subtaskIndex) ||
		subtaskIndex < 0 ||
		subtaskIndex >= parallelism
	) {
		throw new RangeError("Split assignment targets an invalid source reader");
	}
}

/** Call a snapshot method now and keep a cloned copy of its result. */
function snapshotNow(snapshot: () => unknown): Promise<unknown> {
	let state: Promise<unknown>;
	try {
		state = Promise.resolve(snapshot()).then(cloneCheckpointState);
	} catch (error) {
		state = Promise.reject(error);
	}
	// Subtask 0's snapshot reports a failure; other readers do not wait for it.
	state.catch(() => {});
	return state;
}

async function applyReaderAction<SplitT, SourceEventT>(
	reader: StreamSourceReader<unknown, SplitT, SourceEventT>,
	action: SplitReaderAction,
): Promise<void> {
	if (action.kind === "assign") {
		await reader.addSplits([action.split as SplitT]);
	} else if (action.kind === "no-more") {
		await reader.notifyNoMoreSplits?.();
	} else {
		await reader.handleSourceEvent?.(action.event as SourceEventT);
	}
}

async function pauseOrResumeSplits<SplitT, SourceEventT>(
	reader: StreamSourceReader<unknown, SplitT, SourceEventT>,
	splitsToPause: readonly string[],
	splitsToResume: readonly string[],
): Promise<void> {
	if (!reader.pauseOrResumeSplits) {
		throw new Error(
			"Source reader must implement pauseOrResumeSplits for split watermark alignment",
		);
	}
	await reader.pauseOrResumeSplits(splitsToPause, splitsToResume);
}

function readSequencedAction(
	event: unknown,
):
	| { readonly sequence: number; readonly action: SplitReaderAction }
	| undefined {
	if (!event || typeof event !== "object" || !(SPLIT_ACTION_KEY in event)) {
		return undefined;
	}
	const envelope: unknown = event[SPLIT_ACTION_KEY];
	if (
		!envelope ||
		typeof envelope !== "object" ||
		!("sequence" in envelope) ||
		!isSequence(envelope.sequence, 1) ||
		!("action" in envelope) ||
		!isSplitReaderAction(envelope.action)
	) {
		throw new Error("Invalid split source action from the enumerator");
	}
	return { sequence: envelope.sequence, action: envelope.action };
}

function isSplitReaderAction(value: unknown): value is SplitReaderAction {
	return (
		typeof value === "object" &&
		value !== null &&
		"kind" in value &&
		((value.kind === "assign" && "split" in value) ||
			value.kind === "no-more" ||
			(value.kind === "event" && "event" in value))
	);
}

function readBarrierCheckpointId(event: unknown): bigint | undefined {
	if (!event || typeof event !== "object" || !(SPLIT_BARRIER_KEY in event)) {
		return undefined;
	}
	const checkpointId: unknown = event[SPLIT_BARRIER_KEY];
	if (typeof checkpointId !== "bigint") {
		throw new Error("Invalid split source reader barrier");
	}
	return checkpointId;
}

function workerIndexForSubtask(
	runtime: WorkerRuntimeContext,
	sourceId: number,
	subtaskIndex: number,
): number {
	const task = runtime.schedule?.tasks.find(
		(candidate) =>
			candidate.kind === "operator" &&
			candidate.id === sourceId &&
			candidate.subtaskIndex === subtaskIndex,
	);
	if (!task) {
		throw new Error(
			`Source reader ${subtaskIndex} is absent from the worker schedule`,
		);
	}
	const workerIndex = runtime.schedule!.workerLoads.findIndex(
		({ workerId }) => workerId === task.workerId,
	);
	if (workerIndex < 0) {
		throw new Error(`Source reader ${subtaskIndex} has an unknown worker`);
	}
	return workerIndex;
}

async function closeReaders(
	readers: Iterable<{ discard(): Promise<void> }>,
): Promise<void> {
	await Promise.allSettled([...readers].map((reader) => reader.discard()));
}

function emptyCheckpointableSource<T>(): CheckpointableStreamSource<T> {
	return {
		supportsRestore: true,
		open: () => [],
		snapshotState: () => undefined,
		restoreState: () => {},
	};
}

/** Translate reader events, carrying finished splits as split status events. */
async function* splitReaderEvents<T>(
	input: StreamInput<SplitSourceReaderEvent<T>>,
): AsyncGenerator<SourceReaderEvent<T>> {
	for await (const event of toAsyncIterable(input)) {
		yield event.kind === "split-finished" ? splitFinishedEvent(event) : event;
	}
}

/** Carry a finished split through the source as a split status event. */
function splitFinishedEvent<T>(
	event: SourceSplitFinishedEvent,
): SourceReaderEvent<T> {
	if (typeof event.splitId !== "string" || event.splitId.length === 0) {
		throw new TypeError("Finished source split IDs must be non-empty strings");
	}
	return {
		kind: "watermark-status",
		status: SOURCE_SPLIT_FINISHED_STATUS as "idle",
		splitId: event.splitId,
	};
}

function toAsyncIterable<T>(
	input: Iterable<T> | AsyncIterable<T>,
): AsyncIterable<T> {
	if (Symbol.asyncIterator in Object(input)) {
		return input as AsyncIterable<T>;
	}
	return (async function* () {
		yield* input as Iterable<T>;
	})();
}
