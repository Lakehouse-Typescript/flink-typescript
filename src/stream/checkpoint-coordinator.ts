import {
	cloneCheckpointState,
	mergeCheckpointStates,
} from "./checkpoint-storage.js";
import type {
	StreamCheckpointSnapshot,
	StreamCheckpointStorage,
} from "./checkpoint-storage.js";
import type { SinkContext, StreamCheckpointBarrier } from "./types.js";

export interface CheckpointSink {
	readonly id: number;
	readonly stateKey: string;
	readonly mergeState?: (previous: unknown, next: unknown) => unknown;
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
	private readonly pending = new Map<bigint, PendingCheckpoint>();
	private readonly abortedCheckpointIds = new Set<bigint>();
	private latestStates: Map<string, unknown>;
	private lastCompletedCheckpointId: bigint;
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
		this.latestStates = cloneCheckpointState(new Map(restored?.states));
		this.lastCompletedCheckpointId = restored?.checkpointId ?? 0n;
	}

	async acknowledge(
		sink: CheckpointSink,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		context: SinkContext,
	): Promise<void> {
		if (this.failed) {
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
	}

	async fail(error: unknown, activeCheckpointId?: bigint): Promise<void> {
		if (this.failed) {
			await this.failureNotifications;
			return;
		}
		this.failed = true;
		this.failure = error;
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
		const states = cloneCheckpointState(new Map(snapshot?.states));
		if (!snapshot || snapshot.pendingSinkCommits.size === 0) {
			return states;
		}

		const registrations = new Map(sinks.map((sink) => [sink.id, sink]));
		const pendingSinkCommits = new Map(snapshot.pendingSinkCommits);
		const committedStates = new Map<
			string,
			{
				readonly sink: CheckpointSink;
				state: unknown;
			}
		>();
		for (const [sinkId, committable] of pendingSinkCommits) {
			const sink = registrations.get(sinkId);
			const context = contexts.get(sinkId);
			if (!sink?.commitCheckpoint || !context) {
				throw new Error(
					`Checkpoint ${snapshot.checkpointId} has an unavailable sink commit ` +
						`for sink ${sinkId}`,
				);
			}
			const barrier: StreamCheckpointBarrier = {
				kind: "checkpoint",
				checkpointId: snapshot.checkpointId,
				states: snapshot.states,
			};
			const state = await sink.commitCheckpoint(barrier, committable, context);
			if (state !== undefined) {
				mergeSinkCommitState(committedStates, sink, state);
			}
			pendingSinkCommits.delete(sinkId);
		}

		for (const [stateKey, committed] of committedStates) {
			states.set(stateKey, cloneCheckpointState(committed.state));
		}

		await this.storage.save({
			...snapshot,
			states,
			pendingSinkCommits,
		});
		this.latestStates = states;
		return states;
	}

	private tryComplete(pending: PendingCheckpoint): void {
		if (
			this.failed ||
			pending.processing ||
			pending.checkpointId !== this.lastCompletedCheckpointId + 1n
		) {
			return;
		}
		for (const sinkId of this.activeSinks) {
			if (!pending.acknowledgements.has(sinkId)) {
				return;
			}
		}
		pending.processing = true;
		void this.complete(pending);
	}

	private async complete(pending: PendingCheckpoint): Promise<void> {
		let checkpointCommitted = false;
		try {
			const acknowledgements = [...pending.acknowledgements.values()];
			const checkpointStates = mergeCheckpointStates(
				...acknowledgements.map(({ barrier }) => barrier.states),
			);
			const states = new Map(this.latestStates);
			for (const [key, state] of checkpointStates) {
				states.set(key, cloneCheckpointState(state));
			}
			const pendingSinkCommits = new Map<number, unknown>();
			const committedStates = new Map<
				string,
				{
					readonly sink: CheckpointSink;
					state: unknown;
				}
			>();
			for (const { sink, committable } of acknowledgements) {
				if (sink.commitCheckpoint) {
					pendingSinkCommits.set(sink.id, committable);
				}
			}

			const prepared: StreamCheckpointSnapshot = {
				jobName: this.jobName,
				graphSignature: this.graphSignature,
				checkpointId: pending.checkpointId,
				states,
				pendingSinkCommits,
				...(this.workerGroupWorkerCount !== undefined && {
					workerGroupWorkerCount: this.workerGroupWorkerCount,
				}),
			};
			pending.preparedSnapshotWriteStarted = true;
			await this.storage.save(prepared);
			this.throwIfFailed();

			for (const ack of acknowledgements) {
				if (!ack.sink.commitCheckpoint) {
					continue;
				}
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

			const completed: StreamCheckpointSnapshot = {
				...prepared,
				states,
				pendingSinkCommits: new Map(),
			};
			this.throwIfFailed();
			pending.finalSnapshotWriteStarted = true;
			await this.storage.save(completed);
			checkpointCommitted = true;
			this.latestStates = cloneCheckpointState(states);
			this.lastCompletedCheckpointId = pending.checkpointId;
			this.pending.delete(pending.checkpointId);
			await this.onCheckpointCompleted?.(structuredClone(completed));
			pending.resolve();
			for (const next of this.pending.values()) {
				this.tryComplete(next);
			}
		} catch (error) {
			this.pending.delete(pending.checkpointId);
			if (!checkpointCommitted && !pending.preparedSnapshotWriteStarted) {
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
		}
	}

	private notifyCheckpointAborted(checkpointId: bigint): Promise<void> {
		if (this.abortedCheckpointIds.has(checkpointId)) {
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

function createPendingCheckpoint(checkpointId: bigint): PendingCheckpoint {
	let resolve!: () => void;
	let reject!: (error: unknown) => void;
	const completion = new Promise<void>((done, fail) => {
		resolve = done;
		reject = fail;
	});
	completion.catch(() => {});
	return {
		checkpointId,
		acknowledgements: new Map(),
		completion,
		resolve,
		reject,
		processing: false,
		preparedSnapshotWriteStarted: false,
		finalSnapshotWriteStarted: false,
	};
}
