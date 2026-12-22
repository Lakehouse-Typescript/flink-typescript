// Checkpointed sinks in a worker group: worker 0 owns the checkpoint, so
// it acknowledges and commits for the other workers, and their snapshots
// are normalized into one group snapshot.

import type { CheckpointCoordinator } from "./checkpoint-coordinator.js";
import type { CheckpointSink } from "./checkpoint-coordinator.js";
import type { StreamSinkRegistration } from "./graph.js";
import type { WorkerRuntimeContext } from "./worker-exchange.js";
import type { SinkContext } from "./types.js";
import type { StreamCheckpointSnapshot } from "./checkpoint-storage.js";

/**
 * Lets worker 0 acknowledge checkpoints and finish sinks for the other
 * workers of a group.
 */
export function registerWorkerGroupSinkHandlers(
	workerGroup: WorkerRuntimeContext,
	coordinator: CheckpointCoordinator,
	groupCheckpointSinks: readonly WorkerGroupCheckpointSinkEntry[],
	sinkContexts: ReadonlyMap<number, SinkContext>,
): void {
	const entriesById = new Map(
		groupCheckpointSinks.map((entry) => [entry.checkpointSink.id, entry]),
	);
	workerGroup.checkpoints.registerAcknowledger(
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
	workerGroup.checkpoints.registerSinkFinisher((checkpointSinkId) =>
		coordinator.finishSink(checkpointSinkId),
	);
}

/** Lets worker 0 commit checkpoints on the sinks of this worker. */
export function registerWorkerGroupCommitter(
	workerGroup: WorkerRuntimeContext,
	sinks: readonly StreamSinkRegistration[],
	sinkContexts: ReadonlyMap<number, SinkContext>,
): void {
	workerGroup.checkpoints.registerCommitter(
		async (sinkId, barrier, committable, hasPendingCheckpointCommit) => {
			const sink = sinks.find((candidate) => candidate.id === sinkId);
			const context = sinkContexts.get(sinkId);
			if (!sink?.commitCheckpoint || !context) {
				throw new Error(`Sink ${sinkId} is unavailable for checkpoint commit`);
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

export interface WorkerGroupCheckpointSinkEntry {
	readonly checkpointSink: CheckpointSink;
	readonly sink: StreamSinkRegistration;
	readonly ownerWorkerIndex: number;
}

export function createWorkerGroupCheckpointSinks(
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

export function normalizeWorkerGroupCheckpointSnapshot(
	snapshot: StreamCheckpointSnapshot | undefined,
	sinks: readonly StreamSinkRegistration[],
	workerRuntime: WorkerRuntimeContext,
): StreamCheckpointSnapshot | undefined {
	if (!snapshot) return undefined;
	if (snapshot.pendingSinkCommitBatches?.length) {
		const { pendingSinkCommitBatches, ...base } = snapshot;
		const current = normalizeWorkerGroupCheckpointSnapshot(
			base,
			sinks,
			workerRuntime,
		)!;
		const batches = pendingSinkCommitBatches.map(
			({ checkpointId, commits }) => {
				const normalized = normalizeWorkerGroupCheckpointSnapshot(
					{ ...base, checkpointId, pendingSinkCommits: commits },
					sinks,
					workerRuntime,
				)!;
				return { checkpointId, commits: normalized.pendingSinkCommits };
			},
		);
		return { ...current, pendingSinkCommitBatches: batches };
	}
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

export function workerGroupCheckpointSinkId(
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
