import type {
	StreamCheckpointSnapshot,
	StreamCheckpointStorage,
} from "./checkpoint-storage.js";
import type { WorkerCheckpointRuntime } from "./worker-checkpoint.js";

/** Keeps the supervisor's recovery copy in step with the leader's storage. */
export class WorkerRecoveryStorage implements StreamCheckpointStorage {
	constructor(
		private readonly storage: StreamCheckpointStorage,
		private readonly checkpoints: WorkerCheckpointRuntime,
		private readonly recovery: StreamCheckpointSnapshot | undefined,
	) {}

	async load(jobName: string): Promise<StreamCheckpointSnapshot | undefined> {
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
		await this.storage.save(snapshot);
		await this.checkpoints.storeRecoverySnapshot(snapshot);
	}
}
