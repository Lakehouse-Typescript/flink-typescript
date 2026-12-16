import {
	checkpointSaveDigest,
	FileCheckpointStorage,
	registerCheckpointStreamingWrapper,
	supportsCheckpointStreaming,
	type StreamCheckpointSnapshot,
	type StreamCheckpointStorage,
} from "./checkpoint-storage.js";
import type { WorkerCheckpointRuntime } from "./worker-checkpoint.js";
import {
	hasPendingCheckpointState,
	hasCheckpointStream,
	materializeCheckpointBarrier,
} from "./checkpoint-pending.js";

/** Keeps the supervisor's recovery copy in step with the leader's storage. */
export class WorkerRecoveryStorage implements StreamCheckpointStorage {
	constructor(
		private readonly storage: StreamCheckpointStorage,
		private readonly checkpoints: WorkerCheckpointRuntime,
		private readonly recovery: StreamCheckpointSnapshot | undefined,
		private readonly recoveryFileDigest?: string,
	) {
		if (
			supportsCheckpointStreaming(storage) &&
			checkpoints.storeStreamedRecoverySnapshot
		)
			registerCheckpointStreamingWrapper(this);
	}

	async load(jobName: string): Promise<StreamCheckpointSnapshot | undefined> {
		if (
			this.recovery?.jobName === jobName &&
			this.recoveryFileDigest &&
			this.storage instanceof FileCheckpointStorage &&
			this.storage.load === FileCheckpointStorage.prototype.load &&
			(await this.storage.matchesManifest(jobName, this.recoveryFileDigest))
		)
			return this.recovery;
		const stored = await this.storage.load(jobName);
		return this.recovery &&
			(!stored || this.recovery.checkpointId > stored.checkpointId)
			? this.recovery
			: stored;
	}

	async save(snapshot: StreamCheckpointSnapshot): Promise<void> {
		if (!this.checkpoints.storeRecoverySnapshot) {
			throw new Error("Worker group recovery storage is unavailable");
		}
		if (
			this.checkpoints.storeStreamedRecoverySnapshot &&
			supportsCheckpointStreaming(this) &&
			hasCheckpointStream(snapshot.states.values())
		) {
			await this.checkpoints.storeStreamedRecoverySnapshot(
				snapshot,
				this.storage,
			);
			return;
		}
		// The supervisor keeps a replayable copy independently of the file store.
		let replayable = snapshot;
		if (
			snapshot.states &&
			hasPendingCheckpointState({
				kind: "checkpoint",
				checkpointId: snapshot.checkpointId,
				states: new Map(snapshot.states),
			})
		) {
			const { states } = await materializeCheckpointBarrier({
				kind: "checkpoint",
				checkpointId: snapshot.checkpointId,
				states: new Map(snapshot.states),
			});
			replayable = { ...snapshot, states };
		}
		await this.storage.save(replayable);
		await this.checkpoints.storeRecoverySnapshot(
			replayable,
			checkpointSaveDigest(this.storage, replayable),
		);
	}
}
