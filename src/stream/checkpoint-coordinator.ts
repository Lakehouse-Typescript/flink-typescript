import {
	callCheckpointStorage,
	FileCheckpointStorage,
	mergeCheckpointStates,
	saveCheckpointSnapshot,
} from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import { cloneRestoredCheckpointStates } from "./checkpoint-deferred.js";
import type { CheckpointStateUpdate } from "./checkpoint-triggers.js";
import type { CheckpointEncodingCache } from "./checkpoint-file-format.js";
import type {
	StreamCheckpointSnapshot,
	StreamCheckpointStorage,
} from "./checkpoint-storage.js";
import type { SinkContext, StreamCheckpointBarrier } from "./types.js";
import {
	closeCheckpointStreams,
	finalStateKeys,
	materializeCheckpointBarrier,
} from "./checkpoint-pending.js";

export interface CheckpointSink {
	readonly id: number;
	readonly stateKey: string;
	readonly mergeState?: (previous: unknown, next: unknown) => unknown;
	readonly checkpointStateWithoutCommit?: (context: SinkContext) => unknown;
	readonly commitCheckpoint?: (
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		context: SinkContext,
	) => Promise<unknown>;
}

interface CheckpointAck {
	readonly sink: CheckpointSink;
	readonly committable: unknown;
	readonly context: SinkContext;
	readonly barrier: StreamCheckpointBarrier;
}

type DeferredSinkAck = Pick<CheckpointAck, "sink" | "committable" | "context">;

interface Deferred {
	readonly promise: Promise<void>;
	readonly resolve: () => void;
	readonly reject: (error: unknown) => void;
}

interface PendingCheckpoint {
	readonly checkpointId: bigint;
	readonly acknowledgements: Map<number, CheckpointAck>;
	readonly completion: Promise<void>;
	readonly resolve: () => void;
	readonly reject: (error: unknown) => void;
	processing: boolean;
	preparedSnapshotWriteStarted: boolean;
	finalSnapshotWriteStarted: boolean;
}

export class CheckpointCoordinator {
	private readonly activeSinks: Set<number>;
	private readonly deferredSinkCommits = new Map<
		bigint,
		Map<number, DeferredSinkAck>
	>();
	/**
	 * Final states of finished tasks that an aborted checkpoint would have
	 * stored. No later barrier may bring them again, so the next checkpoint to
	 * complete stores them.
	 */
	private readonly unsavedFinalStates = new Map<string, unknown>();
	/**
	 * Keys whose final state a completed checkpoint stored. A merged input
	 * repeats that state in every later barrier, but a streamed copy can only
	 * be read once.
	 */
	private readonly savedFinalKeys = new Set<string>();
	private readonly pending = new Map<bigint, PendingCheckpoint>();
	private readonly abortedCheckpointIds = new Set<bigint>();
	private readonly discardedCheckpointIds = new Set<bigint>();
	/** State keys of the latest completed checkpoint, in snapshot order. */
	private latestStateKeys: ReadonlySet<string>;
	/**
	 * Values for keys that the latest completed checkpoint carried forward
	 * because no acknowledgement refreshed them (for example, finished tasks).
	 * Refreshed values are released once they are durably stored.
	 */
	private carriedStates = new Map<string, unknown>();
	/** Restored values, referenced until this run completes its first checkpoint. */
	private restoredStates: ReadonlyMap<string, unknown> | undefined;
	private lastCompletedCheckpointId: bigint;
	/** The first checkpoint ID this run may complete. */
	private readonly firstCheckpointId: bigint;
	/**
	 * Checkpoint saves in progress. Storage cannot take back a save once it
	 * started, so the next attempt waits for these before it loads storage.
	 */
	private readonly saves = new Set<Promise<void>>();
	private readonly completions = new Set<Promise<void>>();
	/** Ends the wait for the last sink to finish. */
	private readonly sinksFinished = deferred();
	private failed = false;
	private failure: unknown;
	private failureNotifications: Promise<void> | undefined;

	constructor(
		private readonly jobName: string,
		private readonly graphSignature: string,
		private readonly storage: StreamCheckpointStorage,
		sinks: readonly CheckpointSink[],
		restored?: StreamCheckpointSnapshot,
		private readonly onCheckpointCompleted?: (
			snapshot: StreamCheckpointSnapshot,
		) => void | Promise<void>,
		private readonly workerGroupWorkerCount?: number,
		private readonly onCheckpointAborted?: (
			checkpointId: bigint,
		) => void | Promise<void>,
		/**
		 * The highest checkpoint ID an earlier attempt of the job used. This
		 * run's checkpoints follow it, so no ID is used twice.
		 */
		lastUsedCheckpointId = 0n,
		/** State changes of a checkpoint that no barrier carries. */
		private readonly stateUpdates?: (
			checkpointId: bigint,
		) => readonly CheckpointStateUpdate[],
	) {
		if (
			workerGroupWorkerCount !== undefined &&
			(!Number.isSafeInteger(workerGroupWorkerCount) ||
				workerGroupWorkerCount < 2)
		) {
			throw new RangeError(
				"Worker group checkpoint count must be at least two",
			);
		}
		this.activeSinks = new Set(sinks.map(({ id }) => id));
		if (this.activeSinks.size === 0) this.sinksFinished.resolve();
		this.latestStateKeys = new Set(restored?.states.keys());
		this.restoredStates = restored?.states;
		this.lastCompletedCheckpointId = restored?.checkpointId ?? 0n;
		this.firstCheckpointId =
			(lastUsedCheckpointId > this.lastCompletedCheckpointId
				? lastUsedCheckpointId
				: this.lastCompletedCheckpointId) + 1n;
	}

	/**
	 * Release the loaded values after ownership passes to the runtime. Missing
	 * values are then read from storage when a checkpoint carries them forward.
	 */
	releaseRestoredStates(): void {
		this.restoredStates = undefined;
	}

	async acknowledge(
		sink: CheckpointSink,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		context: SinkContext,
	): Promise<void> {
		if (this.failed) {
			closeCheckpointStreams(barrier.states.values());
			throw this.failure;
		}
		if (barrier.checkpointId <= this.lastCompletedCheckpointId) {
			throw new Error(
				`Checkpoint ${barrier.checkpointId} is not newer than the restored ` +
					`checkpoint ${this.lastCompletedCheckpointId}`,
			);
		}
		if (!this.activeSinks.has(sink.id)) {
			throw new Error(
				`Sink ${sink.id} acknowledged a checkpoint after completion`,
			);
		}
		if (this.discardedCheckpointIds.has(barrier.checkpointId)) {
			// A late sink may already have staged output for the aborted barrier.
			this.deferSinkCommit(barrier.checkpointId, {
				sink,
				committable,
				context,
			});
			this.releaseAbortedStates(barrier);
			return;
		}

		let pending = this.pending.get(barrier.checkpointId);
		if (!pending) {
			pending = createPendingCheckpoint(barrier.checkpointId);
			this.pending.set(barrier.checkpointId, pending);
		}
		if (pending.acknowledgements.has(sink.id)) {
			throw new Error(
				`Sink ${sink.id} acknowledged checkpoint ${barrier.checkpointId} twice`,
			);
		}
		// Parallel factories may create writers without checkpoint hooks. Their
		// state can be saved with the barrier without a transactional commit.
		const sinkState = sink.checkpointStateWithoutCommit?.(context);
		if (sinkState !== undefined) {
			const states = new Map(barrier.states);
			states.set(sink.stateKey, sinkState);
			barrier = { ...barrier, states };
			sink = {
				id: sink.id,
				stateKey: sink.stateKey,
				...(sink.mergeState && { mergeState: sink.mergeState }),
			};
		}
		pending.acknowledgements.set(sink.id, {
			sink,
			committable,
			context,
			barrier,
		});
		this.tryComplete(pending);
		await pending.completion;
	}

	finishSink(sinkId: number): void {
		if (this.failed) {
			return;
		}
		this.activeSinks.delete(sinkId);
		for (const pending of this.pending.values()) {
			this.tryComplete(pending);
		}
		if (this.activeSinks.size === 0) this.sinksFinished.resolve();
	}

	/**
	 * Waits until every sink finished, then makes sure that a checkpoint holds
	 * their last output and state. When the checkpoint of the final barriers was
	 * aborted, no barrier follows that could carry its staged output into the
	 * next one, so this runs one more checkpoint without any.
	 */
	async completeFinalCheckpoint(
		requestCheckpoint: () => bigint,
	): Promise<void> {
		await this.sinksFinished.promise;
		await this.completionsSettled();
		this.throwIfFailed();
		if (
			this.deferredSinkCommits.size === 0 &&
			this.unsavedFinalStates.size === 0
		) {
			return;
		}
		const checkpointId = requestCheckpoint();
		const pending =
			this.pending.get(checkpointId) ?? createPendingCheckpoint(checkpointId);
		this.pending.set(checkpointId, pending);
		this.tryComplete(pending);
		if (!pending.processing) {
			throw new Error(
				`Final checkpoint ${checkpointId} does not follow ` +
					`checkpoint ${this.lastCompletedCheckpointId}`,
			);
		}
		await pending.completion;
	}

	/**
	 * Fails the coordinator: it starts no further checkpoint save or sink
	 * commit, and rejects the checkpoints still pending. A save already in
	 * progress keeps running; `savesSettled()` waits for it.
	 */
	async fail(error: unknown, activeCheckpointId?: bigint): Promise<void> {
		if (this.failed) {
			await this.failureNotifications;
			return;
		}
		this.failed = true;
		this.failure = error;
		this.sinksFinished.reject(error);
		closeCheckpointStreams(this.unsavedFinalStates.values());
		const activePending =
			activeCheckpointId === undefined
				? undefined
				: this.pending.get(activeCheckpointId);
		const checkpointIds = new Set<bigint>();
		if (
			activeCheckpointId !== undefined &&
			!activePending?.preparedSnapshotWriteStarted &&
			!activePending?.finalSnapshotWriteStarted
		) {
			checkpointIds.add(activeCheckpointId);
		}
		for (const [checkpointId, pending] of this.pending) {
			if (
				pending.preparedSnapshotWriteStarted ||
				pending.finalSnapshotWriteStarted
			) {
				pending.reject(error);
				continue;
			}
			checkpointIds.add(checkpointId);
			for (const ack of pending.acknowledgements.values())
				closeCheckpointStreams(ack.barrier.states.values());
			pending.reject(error);
			this.pending.delete(checkpointId);
		}
		this.failureNotifications = Promise.allSettled(
			[...checkpointIds].map((checkpointId) =>
				this.notifyCheckpointAborted(checkpointId),
			),
		).then(() => {});
		await this.failureNotifications;
	}

	/**
	 * Resolves once every checkpoint save this coordinator started has
	 * settled. Fail the coordinator first, so that it starts no more: the
	 * next attempt must not load storage while a save of this one can still
	 * replace what it loads.
	 */
	async savesSettled(): Promise<void> {
		while (this.saves.size > 0) {
			await Promise.allSettled(this.saves);
		}
	}

	/** Wait for checkpoint completion, including any sink commit already started. */
	async completionsSettled(): Promise<void> {
		while (this.completions.size > 0) {
			await Promise.allSettled(this.completions);
		}
	}

	async recover(
		snapshot: StreamCheckpointSnapshot | undefined,
		sinks: readonly CheckpointSink[],
		contexts: ReadonlyMap<number, SinkContext>,
	): Promise<ReadonlyMap<string, unknown>> {
		if (snapshot && snapshot.graphSignature !== this.graphSignature) {
			throw new Error(
				`Checkpoint for job ${this.jobName} has a different graph signature`,
			);
		}
		const states = cloneRestoredCheckpointStates(snapshot?.states ?? new Map());
		if (
			!snapshot ||
			(snapshot.pendingSinkCommits.size === 0 &&
				!snapshot.pendingSinkCommitBatches?.length)
		) {
			return states;
		}

		const registrations = new Map(sinks.map((sink) => [sink.id, sink]));
		for (const batch of [
			...(snapshot.pendingSinkCommitBatches ?? []),
			{
				checkpointId: snapshot.checkpointId,
				commits: snapshot.pendingSinkCommits,
			},
		]) {
			const barrier: StreamCheckpointBarrier = {
				kind: "checkpoint",
				checkpointId: batch.checkpointId,
				states: snapshot.states,
			};
			const acknowledgements: CheckpointAck[] = [];
			for (const [sinkId, committable] of batch.commits) {
				const sink = registrations.get(sinkId);
				const context = contexts.get(sinkId);
				if (!sink?.commitCheckpoint || !context)
					throw new Error(
						`Checkpoint ${batch.checkpointId} has an unavailable sink commit for sink ${sinkId}`,
					);
				acknowledgements.push({ sink, context, committable, barrier });
			}
			await this.commitSinks(acknowledgements, states);
		}

		const { pendingSinkCommitBatches: _batches, ...completed } = snapshot;
		await this.save({ ...completed, states, pendingSinkCommits: new Map() });
		this.latestStateKeys = new Set(states.keys());
		this.restoredStates = states;
		return states;
	}

	/**
	 * Discards a pending checkpoint that will not complete, so the next
	 * checkpoint can complete instead. Staged sink output is carried to the
	 * next successful checkpoint, retaining its original checkpoint ID.
	 * A checkpoint that has started completion cannot be discarded.
	 */
	async abortCheckpoint(checkpointId: bigint): Promise<boolean> {
		if (
			this.failed ||
			checkpointId <= this.lastCompletedCheckpointId ||
			this.discardedCheckpointIds.has(checkpointId) ||
			this.pending.get(checkpointId)?.processing
		) {
			return false;
		}
		const pending = this.pending.get(checkpointId);
		for (const ack of pending?.acknowledgements.values() ?? []) {
			this.deferSinkCommit(checkpointId, ack);
			this.releaseAbortedStates(ack.barrier);
		}
		this.discardedCheckpointIds.add(checkpointId);
		this.pending.delete(checkpointId);
		pending?.resolve();
		for (const next of this.pending.values()) {
			this.tryComplete(next);
		}
		await this.notifyCheckpointAborted(checkpointId);
		return true;
	}

	/** Releases the states of an aborted checkpoint, except final ones. */
	private releaseAbortedStates(barrier: StreamCheckpointBarrier): void {
		const finalKeys = finalStateKeys(barrier);
		for (const [key, state] of barrier.states) {
			if (finalKeys.has(key) && !this.savedFinalKeys.has(key)) {
				if (!this.unsavedFinalStates.has(key)) {
					this.unsavedFinalStates.set(key, state);
				}
				if (Object.is(this.unsavedFinalStates.get(key), state)) continue;
			}
			closeCheckpointStreams([state]);
		}
	}

	/**
	 * Merges the acknowledged states with the final states that aborted
	 * checkpoints left behind, leaving out final states already stored.
	 */
	private acknowledgedStates(
		acknowledgements: readonly CheckpointAck[],
		finalStates: ReadonlyMap<string, unknown>,
	): Map<string, unknown> {
		const states = mergeCheckpointStates(
			...acknowledgements.map(
				({ barrier }) =>
					new Map(
						[...barrier.states].filter(
							([key]) => !this.savedFinalKeys.has(key),
						),
					),
			),
		);
		for (const [key, state] of finalStates) {
			if (!states.has(key)) states.set(key, state);
		}
		return states;
	}

	/** Records which final states a completed checkpoint stored. */
	private recordFinalStates(
		acknowledgements: readonly CheckpointAck[],
		finalStates: ReadonlyMap<string, unknown>,
	): void {
		for (const { barrier } of acknowledgements) {
			for (const key of finalStateKeys(barrier)) this.savedFinalKeys.add(key);
		}
		for (const [key, state] of finalStates) {
			this.savedFinalKeys.add(key);
			this.unsavedFinalStates.delete(key);
			closeCheckpointStreams([state]);
		}
	}

	private deferSinkCommit(checkpointId: bigint, ack: DeferredSinkAck): void {
		if (!ack.sink.commitCheckpoint) return;
		let batch = this.deferredSinkCommits.get(checkpointId);
		if (!batch) {
			batch = new Map();
			this.deferredSinkCommits.set(checkpointId, batch);
		}
		if (batch.has(ack.sink.id))
			throw new Error(
				`Sink ${ack.sink.id} acknowledged checkpoint ${checkpointId} twice`,
			);
		batch.set(ack.sink.id, {
			sink: ack.sink,
			context: ack.context,
			committable: cloneCheckpointState(ack.committable),
		});
	}

	private nextCheckpointToComplete(): bigint {
		let checkpointId = this.lastCompletedCheckpointId + 1n;
		if (checkpointId < this.firstCheckpointId) {
			checkpointId = this.firstCheckpointId;
		}
		while (this.discardedCheckpointIds.has(checkpointId)) checkpointId += 1n;
		return checkpointId;
	}

	private tryComplete(pending: PendingCheckpoint): void {
		if (
			this.failed ||
			pending.processing ||
			pending.checkpointId !== this.nextCheckpointToComplete()
		) {
			return;
		}
		for (const sinkId of this.activeSinks) {
			if (!pending.acknowledgements.has(sinkId)) {
				return;
			}
		}
		pending.processing = true;
		const completion = this.complete(pending);
		this.completions.add(completion);
		const settled = () => this.completions.delete(completion);
		void completion.then(settled, settled);
	}

	private async complete(pending: PendingCheckpoint): Promise<void> {
		let checkpointCommitted = false;
		const acknowledgements = [...pending.acknowledgements.values()];
		const deferred = [...this.deferredSinkCommits]
			.filter(([id]) => id < pending.checkpointId)
			.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
		const finalStates = new Map(this.unsavedFinalStates);
		const updates = this.stateUpdates?.(pending.checkpointId) ?? [];
		try {
			let checkpointStates = this.acknowledgedStates(
				acknowledgements,
				finalStates,
			);
			const sinksCommit =
				deferred.length > 0 ||
				acknowledgements.some(({ sink }) => sink.commitCheckpoint);
			if (sinksCommit) {
				checkpointStates = new Map(
					(
						await materializeCheckpointBarrier({
							kind: "checkpoint",
							checkpointId: pending.checkpointId,
							states: checkpointStates,
						})
					).states,
				);
			}
			const states = await this.checkpointStates(
				pending.checkpointId,
				checkpointStates,
				sinksCommit,
			);
			for (const { stateKey, apply } of updates) {
				if (!states.has(stateKey)) continue;
				states.set(stateKey, await apply(states.get(stateKey)));
			}
			const pendingSinkCommits = new Map<number, unknown>();
			for (const { sink, committable } of acknowledgements) {
				if (sink.commitCheckpoint) {
					pendingSinkCommits.set(sink.id, committable);
				}
			}

			const base: StreamCheckpointSnapshot = {
				jobName: this.jobName,
				graphSignature: this.graphSignature,
				checkpointId: pending.checkpointId,
				states,
				pendingSinkCommits,
				...(this.workerGroupWorkerCount !== undefined && {
					workerGroupWorkerCount: this.workerGroupWorkerCount,
				}),
			};
			const prepared: StreamCheckpointSnapshot = {
				...base,
				...(deferred.length > 0 && {
					pendingSinkCommitBatches: deferred.map(([checkpointId, acks]) => ({
						checkpointId,
						commits: new Map(
							[...acks].map(([id, ack]) => [id, ack.committable]),
						),
					})),
				}),
			};
			// A prepared snapshot only matters when sinks have commits to replay.
			// The detached state values stay unchanged between saves. Sink commits
			// replace their entries with new copies.
			const encoding: CheckpointEncodingCache | undefined = sinksCommit
				? new Map()
				: undefined;
			if (sinksCommit) {
				this.throwIfFailed();
				pending.preparedSnapshotWriteStarted = true;
				await this.save(prepared, encoding);
				this.throwIfFailed();
				for (const [checkpointId, acks] of deferred) {
					const barrier: StreamCheckpointBarrier = {
						kind: "checkpoint",
						checkpointId,
						states,
					};
					await this.commitSinks(
						[...acks.values()].map((ack) => ({ ...ack, barrier })),
						states,
					);
				}
				await this.commitSinks(acknowledgements, states);
			}

			const completed: StreamCheckpointSnapshot = {
				...base,
				states,
				pendingSinkCommits: new Map(),
			};
			this.throwIfFailed();
			pending.finalSnapshotWriteStarted = true;
			await this.save(completed, encoding);
			checkpointCommitted = true;
			for (const [checkpointId] of deferred)
				this.deferredSinkCommits.delete(checkpointId);
			this.recordFinalStates(acknowledgements, finalStates);
			this.recordCompletedCheckpoint(
				pending.checkpointId,
				states,
				checkpointStates,
			);
			this.pending.delete(pending.checkpointId);
			// The listener only reads the snapshot and copies what it keeps.
			await this.onCheckpointCompleted?.(completed);
			pending.resolve();
			for (const next of this.pending.values()) {
				this.tryComplete(next);
			}
		} catch (error) {
			this.pending.delete(pending.checkpointId);
			if (
				!checkpointCommitted &&
				!pending.preparedSnapshotWriteStarted &&
				!pending.finalSnapshotWriteStarted
			) {
				try {
					await this.notifyCheckpointAborted(pending.checkpointId);
				} catch (abortError) {
					pending.reject(
						new AggregateError(
							[error, abortError],
							`Checkpoint ${pending.checkpointId} failed and its abort listeners failed`,
						),
					);
					return;
				}
			}
			pending.reject(error);
		} finally {
			for (const ack of acknowledgements)
				closeCheckpointStreams(ack.barrier.states.values());
		}
	}

	/**
	 * Builds the full state map of a checkpoint: acknowledged state overlays the
	 * keys of the previous checkpoint. Keys that no acknowledgement refreshed
	 * come from the carried values, the restored snapshot, or, when their value
	 * was already released, from the previous checkpoint in storage.
	 *
	 * Acknowledged state was copied when its barrier took it, so it is only
	 * copied again when sinks get their barriers back to commit before the
	 * completed snapshot is written (`sinksCommit`).
	 */
	private async checkpointStates(
		checkpointId: bigint,
		refreshed: ReadonlyMap<string, unknown>,
		sinksCommit: boolean,
	): Promise<Map<string, unknown>> {
		const states = new Map<string, unknown>();
		const missing: string[] = [];
		const take = (state: unknown) =>
			sinksCommit ? cloneCheckpointState(state) : state;
		for (const key of this.latestStateKeys) {
			if (refreshed.has(key)) {
				states.set(key, take(refreshed.get(key)));
			} else if (this.carriedStates.has(key)) {
				states.set(key, this.carriedStates.get(key));
			} else if (this.restoredStates?.has(key)) {
				states.set(key, this.restoredStates.get(key));
			} else {
				states.set(key, undefined);
				missing.push(key);
			}
		}
		for (const [key, state] of refreshed) {
			if (!states.has(key)) states.set(key, take(state));
		}
		if (missing.length === 0) return states;
		const storage = this.storage;
		const previous = await callCheckpointStorage(
			() =>
				storage instanceof FileCheckpointStorage &&
				storage.load === FileCheckpointStorage.prototype.load
					? storage.loadSelectedStates(this.jobName, new Set(missing))
					: storage.load(this.jobName),
			{
				jobName: this.jobName,
				operation: "load",
				checkpointId: this.lastCompletedCheckpointId,
			},
		);
		for (const key of missing) {
			if (
				previous?.checkpointId !== this.lastCompletedCheckpointId ||
				previous.graphSignature !== this.graphSignature ||
				!previous.states.has(key)
			) {
				throw new Error(
					`Checkpoint ${checkpointId} cannot carry state ${key} forward: ` +
						`checkpoint storage no longer holds checkpoint ` +
						`${this.lastCompletedCheckpointId} for job ${this.jobName}`,
				);
			}
			states.set(key, previous.states.get(key));
		}
		return states;
	}

	private async commitSinks(
		acknowledgements: readonly CheckpointAck[],
		states: Map<string, unknown>,
	): Promise<void> {
		const committedStates = new Map<
			string,
			{
				readonly sink: CheckpointSink;
				state: unknown;
			}
		>();
		for (const ack of acknowledgements) {
			if (!ack.sink.commitCheckpoint) {
				continue;
			}
			this.throwIfFailed();
			const sinkState = await ack.sink.commitCheckpoint(
				ack.barrier,
				ack.committable,
				ack.context,
			);
			this.throwIfFailed();
			if (sinkState !== undefined) {
				mergeSinkCommitState(committedStates, ack.sink, sinkState);
			}
		}
		for (const [stateKey, committed] of committedStates) {
			states.set(stateKey, cloneCheckpointState(committed.state));
		}
	}

	/**
	 * Keeps only what the next checkpoint needs once this one is durable: the
	 * key order and the values no acknowledgement refreshed. Refreshed values
	 * are released, so state is not held in memory between checkpoints.
	 */
	private recordCompletedCheckpoint(
		checkpointId: bigint,
		states: ReadonlyMap<string, unknown>,
		refreshed: ReadonlyMap<string, unknown>,
	): void {
		const carried = new Map<string, unknown>();
		for (const [key, state] of states) {
			if (!refreshed.has(key)) carried.set(key, state);
		}
		this.carriedStates = carried;
		this.latestStateKeys = new Set(states.keys());
		this.restoredStates = undefined;
		this.lastCompletedCheckpointId = checkpointId;
		for (const discarded of this.discardedCheckpointIds) {
			if (discarded < checkpointId)
				this.discardedCheckpointIds.delete(discarded);
		}
		for (const aborted of this.abortedCheckpointIds) {
			if (aborted <= checkpointId) this.abortedCheckpointIds.delete(aborted);
		}
	}

	private notifyCheckpointAborted(checkpointId: bigint): Promise<void> {
		// Completed checkpoints also cover earlier aborted IDs, even after their
		// individual notification records have been released.
		if (
			checkpointId <= this.lastCompletedCheckpointId ||
			this.abortedCheckpointIds.has(checkpointId)
		) {
			return Promise.resolve();
		}
		this.abortedCheckpointIds.add(checkpointId);
		return Promise.resolve().then(() =>
			this.onCheckpointAborted?.(checkpointId),
		);
	}

	private throwIfFailed(): void {
		if (this.failed) throw this.failure;
	}

	/**
	 * Saves a snapshot unless the coordinator failed, and tracks the save
	 * until it settles.
	 */
	private save(
		snapshot: StreamCheckpointSnapshot,
		cache?: CheckpointEncodingCache,
	): Promise<void> {
		this.throwIfFailed();
		const saving = saveCheckpointSnapshot(this.storage, snapshot, cache);
		this.saves.add(saving);
		const settle = () => {
			this.saves.delete(saving);
		};
		saving.then(settle, settle);
		return saving;
	}
}

function mergeSinkCommitState(
	committedStates: Map<
		string,
		{ readonly sink: CheckpointSink; state: unknown }
	>,
	sink: CheckpointSink,
	nextState: unknown,
): void {
	const previous = committedStates.get(sink.stateKey);
	if (!previous) {
		committedStates.set(sink.stateKey, {
			sink,
			state: cloneCheckpointState(nextState),
		});
		return;
	}
	if (!previous.sink.mergeState) {
		throw new Error(
			`Sink ${sink.stateKey} returned state from multiple checkpoint owners ` +
				"without a merge function",
		);
	}
	previous.state = cloneCheckpointState(
		previous.sink.mergeState(previous.state, nextState),
	);
}

/** A promise to settle later. Nobody has to observe its rejection. */
function deferred(): Deferred {
	let resolve!: () => void;
	let reject!: (error: unknown) => void;
	const promise = new Promise<void>((done, fail) => {
		resolve = done;
		reject = fail;
	});
	promise.catch(() => {});
	return { promise, resolve, reject };
}

function createPendingCheckpoint(checkpointId: bigint): PendingCheckpoint {
	const { promise, resolve, reject } = deferred();
	return {
		checkpointId,
		acknowledgements: new Map(),
		completion: promise,
		resolve,
		reject,
		processing: false,
		preparedSnapshotWriteStarted: false,
		finalSnapshotWriteStarted: false,
	};
}
