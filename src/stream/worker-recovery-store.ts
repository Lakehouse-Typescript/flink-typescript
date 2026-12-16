import { mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deserialize, serialize } from "node:v8";
import {
	checkpointPhase,
	type CheckpointPhase,
} from "./checkpoint-file-format.js";
import type { StreamCheckpointSnapshot } from "./checkpoint-storage.js";
import {
	PendingCheckpointState,
	materializeCheckpointBarrier,
} from "./checkpoint-pending.js";
import {
	CheckpointStreamSpool,
	type TransferredCheckpointState,
} from "./checkpoint-stream-spool.js";

/** The supervisor's recovery manifest and its separately stored parts. */
export interface WorkerRecoverySnapshot {
	readonly snapshot: StreamCheckpointSnapshot;
	readonly streamedStates?: ReadonlyMap<string, TransferredCheckpointState>;
	readonly fileDigest?: string;
}

/** Holds the latest recovery copy for the lifetime of a worker group. */
export class WorkerRecoveryStore {
	private directory: string | undefined;
	private pending: Promise<void> = Promise.resolve();
	private closing: Promise<void> | undefined;
	private checkpointId: bigint | undefined;
	private phase: CheckpointPhase | undefined;
	private saves = 0;
	private readonly spool = new CheckpointStreamSpool();
	private retained = new Set<string>();
	private readonly staged = new Set<string>();

	get latestCheckpointId(): bigint | undefined {
		return this.checkpointId;
	}

	get hasSnapshotOrPendingSave(): boolean {
		return this.checkpointId !== undefined || this.saves > 0;
	}

	async putPart(id: string, digest: string, bytes: Uint8Array): Promise<void> {
		if (this.closing) throw new Error("Worker recovery store is closed");
		const part = Buffer.from(bytes);
		const writing = this.pending.then(async () => {
			await this.spool.put(id, digest, part);
			this.staged.add(id);
		});
		this.pending = writing.catch(() => {});
		await writing;
	}

	readPart(id: string, digest: string): Promise<Uint8Array> {
		return this.spool.read(id, digest);
	}

	discardPart(id: string): Promise<void> {
		const cleanup = this.pending.then(() => this.releaseUnretained(id));
		this.pending = cleanup.catch(() => {});
		return cleanup;
	}

	private releaseUnretained(id: string): void {
		if (!this.retained.has(id)) {
			this.spool.release(id);
			this.staged.delete(id);
		}
	}

	/** Drop parts left behind by a stopped worker group. */
	discardUnretainedParts(): Promise<void> {
		const cleanup = this.pending.then(() => {
			for (const id of this.staged) this.releaseUnretained(id);
		});
		this.pending = cleanup.catch(() => {});
		return cleanup;
	}

	async save(
		snapshot: StreamCheckpointSnapshot,
		streamedStates?: ReadonlyMap<string, TransferredCheckpointState>,
		fileDigest?: string,
	): Promise<void> {
		if (this.closing) throw new Error("Worker recovery store is closed");
		const bytes = serialize({
			snapshot,
			...(streamedStates?.size && { streamedStates }),
			...(fileDigest && { fileDigest }),
		});
		// Validate the same detached metadata that will be published on disk.
		const detached = streamedStates?.size
			? (deserialize(bytes) as WorkerRecoverySnapshot)
			: undefined;
		const checkpointId = snapshot.checkpointId;
		const phase = checkpointPhase(snapshot);
		this.saves++;
		const saving = this.pending.then(async () => {
			if (this.checkpointId !== undefined && checkpointId < this.checkpointId)
				throw new Error("Worker sent an older recovery snapshot");
			if (
				checkpointId === this.checkpointId &&
				this.phase === "complete" &&
				phase === "prepared"
			)
				throw new Error("Worker sent a prepared snapshot after completion");
			const next = new Set<string>();
			for (const [key, transfer] of detached?.streamedStates ?? []) {
				if (
					!detached!.snapshot.states.has(key) ||
					detached!.snapshot.states.get(key) !== undefined
				)
					throw new Error("Invalid streamed recovery state");
				this.spool.plan(transfer);
				for (const digest of new Set(transfer.parts))
					await this.spool.read(transfer.transferId, digest);
				next.add(transfer.transferId);
			}
			this.directory ??= await mkdtemp(
				join(tmpdir(), "flink-worker-recovery-"),
			);
			const temporary = join(this.directory, "next.bin");
			try {
				await writeFile(temporary, bytes, { mode: 0o600 });
				await rename(temporary, join(this.directory, "latest.bin"));
				this.checkpointId = checkpointId;
				this.phase = phase;
				const previous = this.retained;
				this.retained = next;
				for (const id of previous) {
					if (!next.has(id)) {
						this.spool.release(id);
						this.staged.delete(id);
					}
				}
			} finally {
				await rm(temporary, { force: true });
			}
		});
		this.pending = saving.catch(() => {});
		try {
			await saving;
		} finally {
			this.saves--;
		}
	}

	async load(): Promise<StreamCheckpointSnapshot | undefined> {
		const recovery = await this.loadForWorker();
		if (!recovery?.streamedStates?.size) return recovery?.snapshot;
		const states = new Map(recovery.snapshot.states);
		for (const [key, transfer] of recovery.streamedStates)
			states.set(
				key,
				new PendingCheckpointState(undefined, this.spool.plan(transfer)),
			);
		const restored = await materializeCheckpointBarrier({
			kind: "checkpoint",
			checkpointId: recovery.snapshot.checkpointId,
			states,
		});
		return { ...recovery.snapshot, states: restored.states };
	}

	async loadForWorker(): Promise<WorkerRecoverySnapshot | undefined> {
		await this.pending;
		if (this.checkpointId === undefined || !this.directory) return undefined;
		return deserialize(
			await readFile(join(this.directory, "latest.bin")),
		) as WorkerRecoverySnapshot;
	}

	close(): Promise<void> {
		this.closing ??= this.pending.then(async () => {
			this.spool.close();
			if (this.directory)
				await rm(this.directory, { recursive: true, force: true });
			this.directory = undefined;
			this.checkpointId = undefined;
			this.phase = undefined;
		});
		return this.closing;
	}
}
