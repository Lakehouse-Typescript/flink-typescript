import { createHash, randomUUID } from "node:crypto";
import {
	link,
	mkdir,
	open,
	readdir,
	readFile,
	rename,
	rm,
} from "node:fs/promises";
import { basename, dirname, join, resolve } from "node:path";
import { serialize } from "node:v8";
import {
	type CheckpointDescriptor,
	checkpointPhase,
	type CheckpointEncodingCache,
	type EncodedCheckpoint,
	encodeCheckpoint,
	InvalidCheckpointFileError,
	isCheckpointSnapshot,
	materializeCheckpoint,
	parseCheckpointFile,
	readCheckpointFile,
	readReferencedChunkDigests,
	verifyCheckpoint,
	VerifiedChunks,
} from "./checkpoint-file-format.js";
import {
	closeFileHandleQuietly,
	contentDigest,
	isAlreadyExists,
	isMissingFile,
	removeStaleTemporaryFiles,
	syncDirectory,
	temporaryFileSuffix,
	writeNewFileDurably,
} from "./checkpoint-file-io.js";
import {
	assertCheckpointProgress,
	type CheckpointPaths,
	checkpointFingerprint,
	checkpointManifestPaths,
	checkpointPaths,
	pruneCheckpointHistory,
	type SelectedCheckpoint,
	selectStoredCheckpoint,
	selectVerifiedCheckpointFile,
} from "./checkpoint-generations.js";
import {
	acquireCheckpointChunkWriter,
	acquireCheckpointSaveLock,
	releaseCheckpointLease,
	tryAcquireChunkCleanupLock,
} from "./checkpoint-locks.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import { MAX_PARALLELISM } from "./local-exchange.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import {
	readCheckpointEnvelope,
	sealCheckpointBytes,
} from "./checkpoint-integrity.js";
import { mergeCheckpointState } from "./checkpoint-pending.js";
import type { StreamCheckpointBarrier } from "./types.js";
import { CheckpointRecoveryFiles } from "./checkpoint-recovery-files.js";

/**
 * Temporary files older than this are leftovers of interrupted writes. Live
 * writers hold the save lock and finish far sooner.
 */
const staleTemporaryFileAgeMs = 600_000;
/** Valid checkpoint file digests remembered per storage instance. */
const validManifestLimit = 64;

/**
 * The state of a whole job at one checkpoint, as a checkpoint storage saves
 * and loads it.
 */
export interface StreamCheckpointSnapshot {
	/** The job the checkpoint belongs to. */
	readonly jobName: string;
	/**
	 * Fingerprint of the job graph. Recovery fails when it differs from the
	 * graph of the job that loads the checkpoint.
	 */
	readonly graphSignature: string;
	/** ID of the checkpoint; IDs increase from 1 for each job. */
	readonly checkpointId: bigint;
	/**
	 * State snapshots by state key: `source:<id>` and `operator:<id>`, with
	 * `:<subtask>` for parallel subtasks, and each sink's `stateKey`.
	 */
	readonly states: ReadonlyMap<string, unknown>;
	/**
	 * Committables of sinks that have not committed this checkpoint yet, by
	 * sink ID. Recovery replays these commits before the sinks open.
	 */
	readonly pendingSinkCommits: ReadonlyMap<number, unknown>;
	/** Earlier timed-out checkpoints whose staged sink output must be committed. */
	readonly pendingSinkCommitBatches?: readonly {
		readonly checkpointId: bigint;
		readonly commits: ReadonlyMap<number, unknown>;
	}[];
	/** Number of workers when a worker group took the checkpoint. */
	readonly workerGroupWorkerCount?: number;
}

/**
 * Saves and loads checkpoints, one latest checkpoint per job name. The
 * runtime may save a checkpoint twice: before its sink commits, and once
 * they finish.
 */
export interface StreamCheckpointStorage {
	/** Returns the newest saved checkpoint of the job, or `undefined` when there is none. */
	load(jobName: string): Promise<StreamCheckpointSnapshot | undefined>;
	/**
	 * Saves a checkpoint durably. The job waits for it before it commits
	 * sinks and treats the checkpoint as complete.
	 */
	save(snapshot: StreamCheckpointSnapshot): Promise<void>;
}

/** The saved state of one source or operator in a savepoint. */
export interface StreamSavepointOperatorState {
	/** The UID that matches the state to an operator when restoring. */
	readonly uid: string;
	/**
	 * Whether the UID was set with `uid()`. State under a generated UID can
	 * be restored only into an unchanged graph.
	 */
	readonly uidIsExplicit: boolean;
	/** Whether the state belongs to a source or to another operator. */
	readonly kind: "source" | "operator";
	/** The parallelism the state was saved at. */
	readonly parallelism: number;
	/** Number of key groups, for operators that route by key. */
	readonly maxParallelism?: number;
	/** The hash that assigned keys to key groups. */
	readonly keyGroupHashAlgorithm?: KeyGroupHashAlgorithm;
	/** State by subtask index, or under `undefined` at parallelism one. */
	readonly states: ReadonlyMap<number | undefined, unknown>;
}

/**
 * A savepoint: a job's state stored by operator UID, so it can be restored
 * into a changed or rescaled job.
 */
export interface StreamSavepointSnapshot {
	/** The job the savepoint came from. */
	readonly jobName: string;
	/** Fingerprint of the job graph the savepoint came from. */
	readonly graphSignature: string;
	/**
	 * Fingerprint of the job graph without parallelism, so a rescaled job
	 * still matches it.
	 */
	readonly topologySignature?: string;
	/** ID of the checkpoint the savepoint was made from. */
	readonly checkpointId: bigint;
	/** One entry per source and operator of the job graph. */
	readonly operators: readonly StreamSavepointOperatorState[];
	/** Sink state by each sink's `stateKey`. */
	readonly sinkStates: ReadonlyMap<string, unknown>;
}

/** Saves and loads savepoints by path. */
export interface StreamSavepointStorage {
	/** Returns the savepoint at `path`, or `undefined` when there is none. */
	load(path: string): Promise<StreamSavepointSnapshot | undefined>;
	/** Saves a savepoint at `path`, replacing one already there. */
	save(path: string, snapshot: StreamSavepointSnapshot): Promise<void>;
}

/** Options for `StreamExecutionEnvironment.enableCheckpointing()`. */
export interface CheckpointOptions {
	/**
	 * Milliseconds between checkpoint triggers. A trigger is skipped while
	 * the previous checkpoint is still in progress.
	 */
	readonly intervalMs: number;
	/**
	 * Where completed checkpoints are saved. Defaults to a
	 * `MemoryCheckpointStorage` owned by the environment.
	 */
	readonly storage?: StreamCheckpointStorage;
	/**
	 * Expire a checkpoint that has not completed this many milliseconds after
	 * it was triggered. Defaults to 600000 (10 minutes), as in Flink.
	 */
	readonly checkpointTimeoutMs?: number;
	/**
	 * Consecutive expired checkpoints to tolerate before the job fails.
	 * Defaults to 0, as in Flink: the first expired checkpoint fails the job,
	 * and the restart strategy restores the latest completed checkpoint.
	 */
	readonly tolerableCheckpointFailures?: number;
	/**
	 * Least time, in milliseconds, from one checkpoint completing to the
	 * interval triggering the next. Snapshots copy state on the event loop,
	 * so this bounds how much of a job's time checkpoints take. Defaults to
	 * how long the previous checkpoint took, which keeps checkpoints to at
	 * most about half the time; set 0 to trigger on every interval.
	 */
	readonly minPauseBetweenCheckpointsMs?: number;
}

/** The checkpoint storage call that failed. */
export type CheckpointStorageOperation = "load" | "save";

/**
 * The phase of a saved checkpoint: `"prepared"` before its sink commits,
 * `"complete"` after them.
 */
export type CheckpointStoragePhase = "prepared" | "complete";

/** What {@link CheckpointStorageError} reports about a failed storage call. */
export interface CheckpointStorageErrorOptions {
	/** The job whose checkpoint was loaded or saved. */
	readonly jobName: string;
	/** Whether the runtime was loading or saving a checkpoint. */
	readonly operation: CheckpointStorageOperation;
	/**
	 * The checkpoint being saved or loaded, or `undefined` when the runtime
	 * was loading the job's newest checkpoint.
	 */
	readonly checkpointId?: bigint | undefined;
	/** For a save, the phase of the checkpoint being saved. */
	readonly phase?: CheckpointStoragePhase | undefined;
	/** The error the storage rejected with. */
	readonly cause: unknown;
}

/**
 * A checkpoint storage `load()` or `save()` failed while a job ran, restored
 * a savepoint, or created one. The error names the job, the operation, and
 * the checkpoint; the storage's own error is the `cause`, and the message
 * repeats it.
 */
export class CheckpointStorageError extends Error {
	/** The job whose checkpoint was loaded or saved. */
	readonly jobName: string;
	/** Whether the runtime was loading or saving a checkpoint. */
	readonly operation: CheckpointStorageOperation;
	/**
	 * The checkpoint being saved or loaded, or `undefined` when the runtime
	 * was loading the job's newest checkpoint.
	 */
	readonly checkpointId: bigint | undefined;
	/** For a save, the phase of the checkpoint being saved. */
	readonly phase: CheckpointStoragePhase | undefined;

	constructor(options: CheckpointStorageErrorOptions) {
		const { jobName, operation, checkpointId, phase, cause } = options;
		const reason = cause instanceof Error ? cause.message : String(cause);
		const checkpoint =
			checkpointId === undefined
				? "the newest checkpoint"
				: phase === "prepared"
					? `checkpoint ${checkpointId} before its sink commits`
					: `checkpoint ${checkpointId}`;
		super(
			`Checkpoint storage could not ${operation} ${checkpoint} of job ` +
				`${jobName}: ${reason}`,
			{ cause },
		);
		this.name = "CheckpointStorageError";
		this.jobName = jobName;
		this.operation = operation;
		this.checkpointId = checkpointId;
		this.phase = phase;
	}
}

/**
 * @internal Runs a checkpoint storage call and reports its failure as a
 * {@link CheckpointStorageError}. An `InvalidCheckpointFileError` already
 * names the job and stays as it is, and so does an error that is already a
 * `CheckpointStorageError`.
 */
export async function callCheckpointStorage<T>(
	call: () => Promise<T>,
	context: Omit<CheckpointStorageErrorOptions, "cause">,
): Promise<T> {
	try {
		return await call();
	} catch (error) {
		if (
			error instanceof InvalidCheckpointFileError ||
			error instanceof CheckpointStorageError
		) {
			throw error;
		}
		throw new CheckpointStorageError({ ...context, cause: error });
	}
}

const checkpointEncodingCaches = new WeakMap<
	StreamCheckpointSnapshot,
	CheckpointEncodingCache
>();

/**
 * @internal Saves `snapshot` and reports a failure as a
 * {@link CheckpointStorageError} for the snapshot's checkpoint and phase.
 * A cache may be shared by the two phases while state values remain immutable.
 */
export function saveCheckpointSnapshot(
	storage: StreamCheckpointStorage,
	snapshot: StreamCheckpointSnapshot,
	cache?: CheckpointEncodingCache,
): Promise<void> {
	const reuse =
		cache &&
		storage instanceof FileCheckpointStorage &&
		storage.save === FileCheckpointStorage.prototype.save;
	if (reuse) checkpointEncodingCaches.set(snapshot, cache);
	const saving = callCheckpointStorage(() => storage.save(snapshot), {
		jobName: snapshot.jobName,
		operation: "save",
		checkpointId: snapshot.checkpointId,
		phase: checkpointPhase(snapshot),
	});
	return reuse
		? saving.finally(() => checkpointEncodingCaches.delete(snapshot))
		: saving;
}

const checkpointSaveQueues = new Map<string, Promise<void>>();

/**
 * Keeps the latest checkpoint of each job in this instance's memory. The
 * checkpoints survive restarts within the process, but not the process.
 */
export class MemoryCheckpointStorage implements StreamCheckpointStorage {
	private readonly snapshots = new Map<string, StreamCheckpointSnapshot>();

	/** Returns a copy of the job's latest checkpoint, or `undefined`. */
	async load(jobName: string): Promise<StreamCheckpointSnapshot | undefined> {
		const snapshot = this.snapshots.get(jobName);
		return snapshot === undefined ? undefined : cloneSnapshot(snapshot);
	}

	/** Stores a copy of the checkpoint, replacing the job's previous one. */
	async save(snapshot: StreamCheckpointSnapshot): Promise<void> {
		this.snapshots.set(snapshot.jobName, cloneSnapshot(snapshot));
	}
}

/**
 * What this instance knows about the files at one checkpoint path. Only
 * digests are kept, never state values.
 */
interface StoredCheckpointRecord {
	readonly fingerprint: string;
	readonly descriptor: CheckpointDescriptor | undefined;
}

/** Options for filesystem checkpoint storage. */
export interface FileCheckpointStorageOptions {
	/**
	 * Split large serialized states into reusable content-addressed segments.
	 * Files containing segments require a release that supports format 4.
	 * Defaults to `false`.
	 */
	readonly segmentLargeStates?: boolean;
	/**
	 * Stream spill-backed managed state into checkpoint files in bounded parts.
	 * Files using this option require support for format 5. Defaults to false.
	 * Worker groups transfer parts through temporary files. Sinks that inspect
	 * checkpoint state use ordinary snapshots. Supervisor recovery transfers
	 * spill-backed state in parts. File-spill operators restore keyed values
	 * from those parts directly into their local stores.
	 */
	readonly streamSpillStates?: boolean;
}

const streamingStorages = new WeakSet<StreamCheckpointStorage>();
const streamingWrappers = new WeakMap<
	StreamCheckpointStorage,
	StreamCheckpointStorage["save"]
>();

/** Registers an internal wrapper that preserves the underlying streaming save. */
export function registerCheckpointStreamingWrapper(
	storage: StreamCheckpointStorage,
): void {
	streamingWrappers.set(storage, storage.save);
}

/** Whether this storage can consume the runtime's captured spill views. */
export function supportsCheckpointStreaming(
	storage: StreamCheckpointStorage,
): boolean {
	return (
		streamingWrappers.get(storage) === storage.save ||
		(streamingStorages.has(storage) &&
			storage.save === FileCheckpointStorage.prototype.save)
	);
}

/** @internal Identity of a save performed by the built-in file storage. */
export function checkpointSaveDigest(
	storage: StreamCheckpointStorage,
	snapshot: StreamCheckpointSnapshot,
): string | undefined {
	return storage instanceof FileCheckpointStorage &&
		storage.save === FileCheckpointStorage.prototype.save
		? storage.savedManifestDigest(snapshot)
		: undefined;
}

/**
 * Saves checkpoints as files in a directory, so a job can resume after the
 * process exits. Each job uses files named after it, and the storage keeps
 * the two newest checkpoints. Saves to the same files from several storages
 * or processes are serialized with a lock file.
 */
export class FileCheckpointStorage implements StreamCheckpointStorage {
	private readonly directory: string;
	private readonly segmentLargeStates: boolean;
	private readonly streamSpillStates: boolean;
	private readonly records = new Map<string, StoredCheckpointRecord>();
	private readonly savedDigests = new WeakMap<
		StreamCheckpointSnapshot,
		string
	>();
	private readonly chunks = new VerifiedChunks();
	/** Digests of checkpoint files whose chunks were written or verified. */
	private readonly validManifests = new Set<string>();

	/**
	 * @param directory - Where checkpoint files go, resolved against the
	 * current working directory.
	 * @throws TypeError when `directory` is empty.
	 */
	constructor(directory: string, options: FileCheckpointStorageOptions = {}) {
		if (!directory) {
			throw new TypeError("Checkpoint directory must not be empty");
		}
		if (
			!options ||
			typeof options !== "object" ||
			(options.segmentLargeStates !== undefined &&
				typeof options.segmentLargeStates !== "boolean") ||
			(options.streamSpillStates !== undefined &&
				typeof options.streamSpillStates !== "boolean")
		) {
			throw new TypeError("Checkpoint storage options must be booleans");
		}
		this.directory = resolve(directory);
		this.segmentLargeStates = options.segmentLargeStates ?? false;
		this.streamSpillStates = options.streamSpillStates ?? false;
		if (this.streamSpillStates) streamingStorages.add(this);
	}

	/**
	 * Returns the job's newest checkpoint, or `undefined` when there is none.
	 * Rejects when the files of the newest checkpoint are damaged; it does
	 * not fall back to an older checkpoint.
	 */
	async load(jobName: string): Promise<StreamCheckpointSnapshot | undefined> {
		return (await this.readNewest(jobName))?.snapshot;
	}

	/** @internal Opens a recovery view whose streamed parts live until close. */
	async openRecovery(jobName: string): Promise<
		| {
				readonly snapshot: StreamCheckpointSnapshot;
				close(): Promise<void>;
		  }
		| undefined
	> {
		const paths = checkpointPaths(this.pathFor(jobName));
		const lease = await acquireCheckpointChunkWriter(paths.chunkDirectory);
		const files = new CheckpointRecoveryFiles(paths.chunkDirectory);
		try {
			const file = await selectVerifiedCheckpointFile(
				paths,
				jobName,
				this.chunks,
			);
			if (!file) {
				await files.close();
				return undefined;
			}
			const snapshot = await materializeCheckpoint(
				file,
				paths.chunkDirectory,
				this.chunks,
				undefined,
				(root, parts) => files.open(root, parts),
			);
			return { snapshot, close: () => files.close() };
		} catch (error) {
			await files.close();
			throw error;
		} finally {
			await releaseCheckpointLease(lease);
		}
	}

	/** @internal Identity of the manifest written by the most recent save. */
	savedManifestDigest(snapshot: StreamCheckpointSnapshot): string | undefined {
		return this.savedDigests.get(snapshot);
	}

	/** @internal Verify that a recovery copy still matches the stored checkpoint. */
	async matchesManifest(jobName: string, digest: string): Promise<boolean> {
		const file = await selectVerifiedCheckpointFile(
			checkpointPaths(this.pathFor(jobName)),
			jobName,
			this.chunks,
		);
		return file?.bytesDigest === digest;
	}

	/** @internal Loads carried state while validating the complete checkpoint. */
	async loadSelectedStates(
		jobName: string,
		stateKeys: ReadonlySet<string>,
	): Promise<StreamCheckpointSnapshot | undefined> {
		return (await this.readNewest(jobName, stateKeys))?.snapshot;
	}

	/** @internal Loads the exact completed generation used for a savepoint. */
	async loadCompletedCheckpoint(
		jobName: string,
		checkpointId: bigint,
	): Promise<StreamCheckpointSnapshot> {
		const paths = checkpointPaths(this.pathFor(jobName));
		const lease = await acquireCheckpointChunkWriter(paths.chunkDirectory);
		try {
			const file = await readCheckpointFile(
				join(paths.historyDirectory, `${checkpointId}-complete.bin`),
				jobName,
			);
			if (
				file.descriptor.checkpointId !== checkpointId ||
				file.descriptor.phase !== "complete"
			)
				throw new InvalidCheckpointFileError(jobName);
			return await materializeCheckpoint(
				file,
				paths.chunkDirectory,
				this.chunks,
			);
		} finally {
			await releaseCheckpointLease(lease);
		}
	}

	/**
	 * Writes the checkpoint durably. Saves for one job run one at a time.
	 * Rejects with a `TypeError` for an invalid snapshot, and with an `Error`
	 * when a checkpoint would replace a newer one or would change the state
	 * of a checkpoint with the same ID.
	 */
	async save(snapshot: StreamCheckpointSnapshot): Promise<void> {
		if (!isCheckpointSnapshot(snapshot)) {
			throw new TypeError("Invalid checkpoint snapshot");
		}
		const path = this.pathFor(snapshot.jobName);
		const cache = checkpointEncodingCaches.get(snapshot);
		const previous = checkpointSaveQueues.get(path) ?? Promise.resolve();
		const save = previous
			.catch(() => {})
			.then(() => this.saveLatest(snapshot, checkpointPaths(path), cache));
		checkpointSaveQueues.set(path, save);
		try {
			await save;
		} finally {
			if (checkpointSaveQueues.get(path) === save) {
				checkpointSaveQueues.delete(path);
			}
		}
	}

	private async readNewest(
		jobName: string,
		stateKeys?: ReadonlySet<string>,
	): Promise<SelectedCheckpoint | undefined> {
		const paths = checkpointPaths(this.pathFor(jobName));
		this.records.delete(paths.path);
		const fingerprintBefore = await checkpointFingerprint(paths);
		const selected = await selectStoredCheckpoint(
			paths,
			jobName,
			this.chunks,
			stateKeys,
		);
		if (selected) this.rememberValidManifest(selected.file.bytesDigest);
		const fingerprint = await checkpointFingerprint(paths);
		if (fingerprint === fingerprintBefore) {
			this.records.set(paths.path, {
				fingerprint,
				descriptor: selected?.file.descriptor,
			});
		}
		return selected;
	}

	private async saveLatest(
		snapshot: StreamCheckpointSnapshot,
		paths: CheckpointPaths,
		cache?: CheckpointEncodingCache,
	): Promise<void> {
		await mkdir(this.directory, { recursive: true, mode: 0o700 });
		const saveLease = await acquireCheckpointSaveLock(
			`${paths.path}.save-lock`,
		);
		try {
			await mkdir(paths.historyDirectory, { recursive: true, mode: 0o700 });
			const writerLease = await acquireCheckpointChunkWriter(
				paths.chunkDirectory,
			);
			let encoded: EncodedCheckpoint;
			try {
				const previous = await this.storedDescriptor(snapshot.jobName, paths);
				encoded = await encodeCheckpoint(
					snapshot,
					paths.chunkDirectory,
					this.chunks,
					this.segmentLargeStates,
					cache,
					this.streamSpillStates,
				);
				await assertCheckpointProgress(
					previous,
					encoded.descriptor,
					() =>
						materializeCheckpoint(
							parseCheckpointFile(
								paths.path,
								encoded.manifestBytes,
								snapshot.jobName,
							),
							paths.chunkDirectory,
							this.chunks,
						),
					async () => (await this.readNewest(snapshot.jobName))?.snapshot,
				);
				await this.writeGeneration(encoded, paths);
				this.rememberValidManifest(encoded.manifestDigest);
				await this.writeLatestCheckpoint(encoded, snapshot.jobName, paths);
				await pruneCheckpointHistory(
					paths.historyDirectory,
					snapshot.checkpointId,
				);
			} finally {
				await releaseCheckpointLease(writerLease);
			}
			await this.pruneCheckpointChunks(paths);
			await removeStaleCheckpointFiles(paths);
			this.records.set(paths.path, {
				fingerprint: await checkpointFingerprint(paths),
				descriptor: encoded.descriptor,
			});
			this.savedDigests.set(snapshot, encoded.manifestDigest);
		} catch (error) {
			this.records.delete(paths.path);
			throw error;
		} finally {
			await releaseCheckpointLease(saveLease);
		}
	}

	/** The newest stored checkpoint: from memory unless another writer changed it. */
	private async storedDescriptor(
		jobName: string,
		paths: CheckpointPaths,
	): Promise<CheckpointDescriptor | undefined> {
		const record = this.records.get(paths.path);
		if (record?.fingerprint === (await checkpointFingerprint(paths))) {
			return record.descriptor;
		}
		this.records.delete(paths.path);
		const fingerprintBefore = await checkpointFingerprint(paths);
		const file = await selectVerifiedCheckpointFile(
			paths,
			jobName,
			this.chunks,
		);
		if (file) this.rememberValidManifest(file.bytesDigest);
		const fingerprint = await checkpointFingerprint(paths);
		if (fingerprint === fingerprintBefore) {
			this.records.set(paths.path, {
				fingerprint,
				descriptor: file?.descriptor,
			});
		}
		return file?.descriptor;
	}

	/**
	 * Writes the history generation. Progress validation already showed that
	 * an existing generation for this checkpoint holds the same state, so an
	 * existing file is kept, or replaced when its bytes differ.
	 */
	private async writeGeneration(
		encoded: EncodedCheckpoint,
		paths: CheckpointPaths,
	): Promise<void> {
		const { checkpointId, phase } = encoded.descriptor;
		const destination = join(
			paths.historyDirectory,
			`${checkpointId}-${phase}.bin`,
		);
		const temporaryPath = `${destination}.${randomUUID()}.tmp`;
		try {
			await writeNewFileDurably(temporaryPath, encoded.manifestBytes);
			try {
				await link(temporaryPath, destination);
			} catch (error) {
				if (!isAlreadyExists(error)) throw error;
				const existing = await readFile(destination);
				if (contentDigest(existing) !== encoded.manifestDigest) {
					await rename(temporaryPath, destination);
				}
			}
			await syncDirectory(paths.historyDirectory);
		} finally {
			await rm(temporaryPath, { force: true });
		}
	}

	/**
	 * Replaces the primary checkpoint file, which older releases read, and
	 * keeps the replaced file as a backup when it is valid.
	 */
	private async writeLatestCheckpoint(
		encoded: EncodedCheckpoint,
		jobName: string,
		paths: CheckpointPaths,
	): Promise<void> {
		let primary: Uint8Array | undefined;
		try {
			primary = await readFile(paths.path);
		} catch (error) {
			if (!isMissingFile(error)) throw error;
		}
		if (primary && contentDigest(primary) === encoded.manifestDigest) return;
		const temporaryPath = `${paths.path}.${randomUUID()}.tmp`;
		let renamed = false;
		try {
			await writeNewFileDurably(temporaryPath, encoded.manifestBytes);
			if (
				primary &&
				(await this.isValidCheckpointFile(primary, jobName, paths))
			) {
				// Write the backup like the manifest, to a new file renamed into
				// place, so a link at the backup path is replaced, not followed.
				const backupTemporaryPath = `${paths.backupPath}.${randomUUID()}.tmp`;
				try {
					await writeNewFileDurably(backupTemporaryPath, primary);
					await rename(backupTemporaryPath, paths.backupPath);
				} catch (error) {
					await rm(backupTemporaryPath, { force: true });
					throw error;
				}
			}
			await rename(temporaryPath, paths.path);
			renamed = true;
			await syncDirectory(this.directory);
		} finally {
			if (!renamed) await rm(temporaryPath, { force: true });
		}
	}

	private async isValidCheckpointFile(
		bytes: Uint8Array,
		jobName: string,
		paths: CheckpointPaths,
	): Promise<boolean> {
		const digest = contentDigest(bytes);
		if (this.validManifests.has(digest)) return true;
		try {
			await verifyCheckpoint(
				parseCheckpointFile(paths.path, bytes, jobName),
				paths.chunkDirectory,
				this.chunks,
			);
		} catch (error) {
			if (error instanceof InvalidCheckpointFileError) return false;
			throw error;
		}
		this.rememberValidManifest(digest);
		return true;
	}

	private rememberValidManifest(digest: string): void {
		this.validManifests.delete(digest);
		this.validManifests.add(digest);
		for (const oldest of this.validManifests) {
			if (this.validManifests.size <= validManifestLimit) break;
			this.validManifests.delete(oldest);
		}
	}

	/** Removes chunks that no stored checkpoint file references. */
	private async pruneCheckpointChunks(paths: CheckpointPaths): Promise<void> {
		const { chunkDirectory } = paths;
		const lease = await tryAcquireChunkCleanupLock(chunkDirectory);
		if (!lease) return;
		try {
			const retainedDigests = new Set<string>();
			for (const manifestPath of await checkpointManifestPaths(paths)) {
				for (const digest of await readReferencedChunkDigests(manifestPath)) {
					retainedDigests.add(digest);
				}
			}
			let removed = false;
			for (const filename of await readdir(chunkDirectory)) {
				const digest = /^([a-f0-9]{64})\.bin$/u.exec(filename)?.[1];
				if (digest && !retainedDigests.has(digest)) {
					const chunkPath = join(chunkDirectory, filename);
					await rm(chunkPath, { force: true });
					this.chunks.delete(chunkPath);
					removed = true;
				}
			}
			if (removed) await syncDirectory(chunkDirectory);
		} finally {
			await releaseCheckpointLease(lease);
		}
	}

	private pathFor(jobName: string): string {
		// Preserve unpaired UTF-16 surrogates in file names without letting them
		// collide with ordinary percent-encoded names.
		let unpaired = false;
		const encoded = Array.from(jobName, (character) => {
			const unit = character.charCodeAt(0);
			if (character.length === 1 && unit >= 0xd800 && unit <= 0xdfff) {
				unpaired = true;
				return `%u${unit.toString(16).toUpperCase()}`;
			}
			return encodeURIComponent(character);
		}).join("");
		const name =
			encoded.length <= 128
				? encoded
				: `${encoded.slice(0, 64)}~${createHash("sha256")
						.update(jobName, unpaired ? "utf16le" : "utf8")
						.digest("hex")}`;
		return resolve(this.directory, `${name}.checkpoint`);
	}
}

/**
 * Removes files that interrupted saves of one checkpoint path left behind:
 * temporary files and lock tombstones. Runs while holding the save lock.
 */
async function removeStaleCheckpointFiles(
	paths: CheckpointPaths,
): Promise<void> {
	const escaped = basename(paths.path).replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
	await removeStaleTemporaryFiles(
		dirname(paths.path),
		new RegExp(
			`^${escaped}(?:\\.save-lock|\\.previous)?${temporaryFileSuffix}$`,
			"u",
		),
		staleTemporaryFileAgeMs,
	);
	const temporaryFile = new RegExp(`${temporaryFileSuffix}$`, "u");
	for (const directory of [paths.historyDirectory, paths.chunkDirectory]) {
		await removeStaleTemporaryFiles(
			directory,
			temporaryFile,
			staleTemporaryFileAgeMs,
		);
	}
}

/**
 * Saves each savepoint as one file at its path, resolved against the
 * current working directory. The default savepoint storage.
 */
export class FileSavepointStorage implements StreamSavepointStorage {
	/**
	 * Returns the savepoint in the file at `path`, or `undefined` when the
	 * file does not exist. Rejects with a `TypeError` for an empty path, and
	 * with an `Error` when the file is not a savepoint.
	 */
	async load(path: string): Promise<StreamSavepointSnapshot | undefined> {
		const filePath = savepointPath(path);
		let bytes: Uint8Array;
		try {
			bytes = await readFile(filePath);
		} catch (error) {
			if (isMissingFile(error)) {
				return undefined;
			}
			throw error;
		}

		let envelope: {
			readonly formatVersion?: unknown;
			readonly snapshot?: unknown;
		};
		try {
			const decoded = readCheckpointEnvelope(bytes);
			envelope = decoded.envelope as typeof envelope;
			if (envelope?.formatVersion === 3 && !decoded.verified)
				throw new Error("Missing savepoint digest");
		} catch (error) {
			throw new Error(`Invalid savepoint file at ${filePath}`, {
				cause: error,
			});
		}
		if (
			(envelope?.formatVersion !== 1 &&
				envelope?.formatVersion !== 2 &&
				envelope?.formatVersion !== 3) ||
			!isSavepointSnapshot(envelope.snapshot)
		) {
			throw new Error(`Invalid savepoint file at ${filePath}`);
		}
		return cloneSavepointSnapshot(envelope.snapshot);
	}

	/**
	 * Writes the savepoint to the file at `path` atomically, creating parent
	 * directories and replacing an existing file. Only the owner can read the
	 * new file. Rejects with a `TypeError` for an empty path or an invalid
	 * snapshot.
	 */
	async save(path: string, snapshot: StreamSavepointSnapshot): Promise<void> {
		const filePath = savepointPath(path);
		if (!isSavepointSnapshot(snapshot)) {
			throw new TypeError("Invalid savepoint snapshot");
		}
		await mkdir(dirname(filePath), { recursive: true, mode: 0o700 });
		const temporaryPath = `${filePath}.${randomUUID()}.tmp`;
		const handle = await open(temporaryPath, "wx", 0o600);
		let renamed = false;
		try {
			await handle.writeFile(
				sealCheckpointBytes(serialize({ formatVersion: 3, snapshot })),
			);
			await handle.sync();
			await handle.close();
			await rename(temporaryPath, filePath);
			renamed = true;
			await syncDirectory(dirname(filePath));
		} finally {
			if (!renamed) {
				await closeFileHandleQuietly(handle);
				await rm(temporaryPath, { force: true });
			}
		}
	}
}

export function checkpointStateKey(
	kind: "source" | "operator",
	id: number,
	subtaskIndex?: number,
): string {
	return subtaskIndex === undefined
		? `${kind}:${id}`
		: `${kind}:${id}:${subtaskIndex}`;
}

export function withCheckpointState(
	barrier: StreamCheckpointBarrier,
	key: string,
	state: unknown,
): StreamCheckpointBarrier {
	const states = new Map(barrier.states);
	states.set(key, cloneCheckpointState(state));
	return { ...barrier, states };
}

/**
 * Attaches checkpoint state that the caller already copied, such as a state
 * backend's snapshot(), so later operator updates cannot reach it, without
 * withCheckpointState's second clone.
 */
export function withIsolatedCheckpointState(
	barrier: StreamCheckpointBarrier,
	key: string,
	state: unknown,
): StreamCheckpointBarrier {
	const states = new Map(barrier.states);
	states.set(key, state);
	return { ...barrier, states };
}

export function mergeCheckpointStates(
	...stateMaps: readonly ReadonlyMap<string, unknown>[]
): Map<string, unknown> {
	const merged = new Map<string, unknown>();
	for (const states of stateMaps) {
		for (const [key, state] of states) {
			merged.set(
				key,
				merged.has(key)
					? mergeCheckpointState(
							merged.get(key),
							state,
							`Checkpoint contains conflicting state for ${key}`,
						)
					: state,
			);
		}
	}
	return merged;
}

function cloneSnapshot(
	snapshot: StreamCheckpointSnapshot,
): StreamCheckpointSnapshot {
	return cloneCheckpointState(snapshot);
}

function cloneSavepointSnapshot(
	snapshot: StreamSavepointSnapshot,
): StreamSavepointSnapshot {
	return cloneCheckpointState(snapshot);
}

function isSavepointSnapshot(value: unknown): value is StreamSavepointSnapshot {
	if (!value || typeof value !== "object") {
		return false;
	}
	const snapshot = value as Partial<StreamSavepointSnapshot>;
	if (
		typeof snapshot.jobName !== "string" ||
		typeof snapshot.graphSignature !== "string" ||
		snapshot.graphSignature.length === 0 ||
		(snapshot.topologySignature !== undefined &&
			(typeof snapshot.topologySignature !== "string" ||
				snapshot.topologySignature.length === 0)) ||
		typeof snapshot.checkpointId !== "bigint" ||
		snapshot.checkpointId < 1n ||
		!Array.isArray(snapshot.operators) ||
		!(snapshot.sinkStates instanceof Map)
	) {
		return false;
	}
	const uids = new Set<string>();
	for (const operator of snapshot.operators) {
		if (
			!operator ||
			typeof operator.uid !== "string" ||
			operator.uid.length === 0 ||
			typeof operator.uidIsExplicit !== "boolean" ||
			uids.has(operator.uid) ||
			(operator.kind !== "source" && operator.kind !== "operator") ||
			!Number.isSafeInteger(operator.parallelism) ||
			operator.parallelism < 1 ||
			(operator.maxParallelism !== undefined &&
				(!Number.isSafeInteger(operator.maxParallelism) ||
					operator.maxParallelism < operator.parallelism ||
					operator.maxParallelism > MAX_PARALLELISM)) ||
			(operator.keyGroupHashAlgorithm !== undefined &&
				operator.keyGroupHashAlgorithm !== "flink-murmur-v1" &&
				operator.keyGroupHashAlgorithm !== "token-fnv-v1") ||
			!(operator.states instanceof Map)
		) {
			return false;
		}
		uids.add(operator.uid);
		for (const subtaskIndex of operator.states.keys()) {
			if (
				subtaskIndex !== undefined &&
				(!Number.isSafeInteger(subtaskIndex) || subtaskIndex < 0)
			) {
				return false;
			}
		}
	}
	return [...snapshot.sinkStates.keys()].every(
		(key) => typeof key === "string",
	);
}

function savepointPath(path: string): string {
	if (typeof path !== "string" || path.trim().length === 0) {
		throw new TypeError("Savepoint path must not be empty");
	}
	return resolve(path);
}
