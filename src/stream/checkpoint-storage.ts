import { createHash, randomUUID } from "node:crypto";
import {
	copyFile,
	link,
	mkdir,
	open,
	readdir,
	readFile,
	rename,
	rm,
	stat,
} from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { deserialize, serialize } from "node:v8";
import { closeFileHandleQuietly } from "./checkpoint-file-io.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import { MAX_PARALLELISM } from "./local-exchange.js";
import type { StreamCheckpointBarrier } from "./types.js";

const checkpointLockWaitTimeoutMs = 60_000;
const checkpointManifestInspectionLimitBytes = 1_048_576n;
const checkpointLockProcessStartTime = Math.round(
	Date.now() - process.uptime() * 1_000,
);

export interface StreamCheckpointSnapshot {
	readonly jobName: string;
	readonly graphSignature: string;
	readonly checkpointId: bigint;
	readonly states: ReadonlyMap<string, unknown>;
	readonly pendingSinkCommits: ReadonlyMap<number, unknown>;
	readonly workerGroupWorkerCount?: number;
}

export interface StreamCheckpointStorage {
	load(jobName: string): Promise<StreamCheckpointSnapshot | undefined>;
	save(snapshot: StreamCheckpointSnapshot): Promise<void>;
}

export interface StreamSavepointOperatorState {
	readonly uid: string;
	readonly uidIsExplicit: boolean;
	readonly kind: "source" | "operator";
	readonly parallelism: number;
	readonly maxParallelism?: number;
	readonly keyGroupHashAlgorithm?: KeyGroupHashAlgorithm;
	readonly states: ReadonlyMap<number | undefined, unknown>;
}

export interface StreamSavepointSnapshot {
	readonly jobName: string;
	readonly graphSignature: string;
	readonly topologySignature?: string;
	readonly checkpointId: bigint;
	readonly operators: readonly StreamSavepointOperatorState[];
	readonly sinkStates: ReadonlyMap<string, unknown>;
}

export interface StreamSavepointStorage {
	load(path: string): Promise<StreamSavepointSnapshot | undefined>;
	save(path: string, snapshot: StreamSavepointSnapshot): Promise<void>;
}

export interface CheckpointOptions {
	readonly intervalMs: number;
	readonly storage?: StreamCheckpointStorage;
}

const checkpointSaveQueues = new Map<string, Promise<void>>();

export class MemoryCheckpointStorage implements StreamCheckpointStorage {
	private readonly snapshots = new Map<string, StreamCheckpointSnapshot>();

	async load(jobName: string): Promise<StreamCheckpointSnapshot | undefined> {
		const snapshot = this.snapshots.get(jobName);
		return snapshot === undefined ? undefined : cloneSnapshot(snapshot);
	}

	async save(snapshot: StreamCheckpointSnapshot): Promise<void> {
		this.snapshots.set(snapshot.jobName, cloneSnapshot(snapshot));
	}
}

interface ValidatedCheckpointSnapshot {
	readonly path: string;
	readonly fingerprint: string;
	readonly snapshot: StreamCheckpointSnapshot | undefined;
}

export class FileCheckpointStorage implements StreamCheckpointStorage {
	private readonly directory: string;
	private validatedSnapshot: ValidatedCheckpointSnapshot | undefined;

	constructor(directory: string) {
		if (!directory) {
			throw new TypeError("Checkpoint directory must not be empty");
		}
		this.directory = resolve(directory);
	}

	async load(jobName: string): Promise<StreamCheckpointSnapshot | undefined> {
		const path = this.pathFor(jobName);
		const fingerprintBefore = await checkpointManifestFingerprint(path);
		try {
			const snapshot = await this.readLatest(jobName, path);
			const fingerprintAfter = await checkpointManifestFingerprint(path);
			if (fingerprintBefore === fingerprintAfter) {
				this.validatedSnapshot = {
					path,
					fingerprint: fingerprintAfter,
					snapshot:
						snapshot === undefined ? undefined : cloneSnapshot(snapshot),
				};
			} else if (this.validatedSnapshot?.path === path) {
				this.validatedSnapshot = undefined;
			}
			return snapshot;
		} catch (error) {
			if (this.validatedSnapshot?.path === path) {
				this.validatedSnapshot = undefined;
			}
			throw error;
		}
	}

	private async readLatest(
		jobName: string,
		path: string,
	): Promise<StreamCheckpointSnapshot | undefined> {
		const chunkDirectory = `${path}.chunks`;
		let legacy: StreamCheckpointSnapshot | undefined;
		let legacyError: unknown;
		try {
			legacy = await readLegacyCheckpoint(path, jobName, chunkDirectory);
		} catch (error) {
			legacyError = error;
		}

		const history = await readCheckpointHistory(path, jobName, chunkDirectory);
		const candidates: StoredCheckpointCandidate[] = history.candidates.map(
			({ snapshot, phase }) => ({ snapshot, phase }),
		);
		if (legacy) {
			candidates.push({ snapshot: legacy, phase: checkpointPhase(legacy) });
		}
		if (candidates.length > 0) {
			const selected = selectCheckpointCandidate(candidates, jobName);
			const newerCorruption = history.corrupt.find(
				({ checkpointId, phase }) =>
					compareCheckpointPosition(
						checkpointId,
						phase,
						selected.snapshot.checkpointId,
						selected.phase,
					) > 0,
			);
			if (newerCorruption) {
				throw new InvalidCheckpointFileError(jobName, newerCorruption.error);
			}
			return cloneSnapshot(selected.snapshot);
		}
		if (legacyError && history.corrupt.length > 0) {
			throw new AggregateError(
				[legacyError, ...history.corrupt.map(({ error }) => error)],
				`Checkpoint files for job ${jobName} are invalid`,
			);
		}
		if (legacyError) {
			throw legacyError;
		}
		if (history.corrupt.length > 0) {
			throw new InvalidCheckpointFileError(jobName, history.corrupt[0]?.error);
		}
		return undefined;
	}

	async save(snapshot: StreamCheckpointSnapshot): Promise<void> {
		if (!isCheckpointSnapshot(snapshot)) {
			throw new TypeError("Invalid checkpoint snapshot");
		}
		const path = this.pathFor(snapshot.jobName);
		const previous = checkpointSaveQueues.get(path) ?? Promise.resolve();
		const save = previous
			.catch(() => {})
			.then(() => this.saveLatest(snapshot, path));
		checkpointSaveQueues.set(path, save);
		try {
			await save;
		} finally {
			if (checkpointSaveQueues.get(path) === save) {
				checkpointSaveQueues.delete(path);
			}
		}
	}

	private async saveLatest(
		snapshot: StreamCheckpointSnapshot,
		path: string,
	): Promise<void> {
		await mkdir(this.directory, { recursive: true });
		const historyDirectory = `${path}.history`;
		const saveLease = await acquireCheckpointSaveLock(`${path}.save-lock`);
		try {
			await mkdir(historyDirectory, { recursive: true });
			const chunkDirectory = `${path}.chunks`;
			const writerLease = await acquireCheckpointChunkWriter(chunkDirectory);
			try {
				const fingerprint = await checkpointManifestFingerprint(path);
				const cached =
					this.validatedSnapshot?.path === path
						? this.validatedSnapshot
						: undefined;
				const previous =
					cached?.fingerprint === fingerprint
						? cached.snapshot
						: await this.load(snapshot.jobName);
				assertCheckpointProgress(previous, snapshot);
				const checkpointBytes = await serializeCheckpointEnvelope(
					snapshot,
					chunkDirectory,
				);
				const generationPath = await writeCheckpointGeneration(
					snapshot,
					checkpointBytes,
					historyDirectory,
					chunkDirectory,
				);

				await this.writeLatestCheckpoint(
					snapshot,
					generationPath,
					path,
					chunkDirectory,
				);
				await pruneCheckpointHistory(historyDirectory, snapshot.checkpointId);
			} finally {
				await releaseCheckpointChunkWriter(writerLease, chunkDirectory);
			}
			await pruneCheckpointChunks(path, `${path}.chunks`);
			this.validatedSnapshot = {
				path,
				fingerprint: await checkpointManifestFingerprint(path),
				snapshot: cloneSnapshot(snapshot),
			};
		} finally {
			await releaseCheckpointSaveLock(saveLease);
		}
	}

	private async writeLatestCheckpoint(
		snapshot: StreamCheckpointSnapshot,
		generationPath: string,
		path: string,
		chunkDirectory: string,
	): Promise<void> {
		const temporaryPath = `${path}.${randomUUID()}.tmp`;
		let renamed = false;
		try {
			await copyFile(generationPath, temporaryPath);
			await syncFile(temporaryPath);
			const backupPath = `${path}.previous`;
			try {
				await readCheckpointFile(path, snapshot.jobName, chunkDirectory);
				await copyFile(path, backupPath);
				await syncFile(backupPath);
			} catch (error) {
				if (
					!isMissingFile(error) &&
					!(error instanceof InvalidCheckpointFileError)
				) {
					throw error;
				}
			}
			await rename(temporaryPath, path);
			renamed = true;
			await syncDirectory(this.directory);
		} finally {
			if (!renamed) await rm(temporaryPath, { force: true });
		}
	}

	private pathFor(jobName: string): string {
		return resolve(this.directory, `${encodeURIComponent(jobName)}.checkpoint`);
	}
}

async function checkpointManifestFingerprint(path: string): Promise<string> {
	const hash = createHash("sha256");
	const historyDirectory = `${path}.history`;
	const manifestPaths = [path, `${path}.previous`];
	const chunkPaths = new Set<string>();
	try {
		const directoryStats = await stat(historyDirectory, { bigint: true });
		hash.update(
			`history:${directoryStats.dev}:${directoryStats.ino}:${directoryStats.mtimeNs}:${directoryStats.ctimeNs}`,
		);
		const historyFiles = (await readdir(historyDirectory))
			.filter((filename) => /^\d+-(?:prepared|complete)\.bin$/u.test(filename))
			.sort();
		hash.update(historyFiles.join("\u0000"));
		manifestPaths.push(
			...historyFiles.map((filename) => join(historyDirectory, filename)),
		);
	} catch (error) {
		if (!isMissingFile(error)) throw error;
		hash.update("history:missing");
	}

	for (const manifestPath of manifestPaths) {
		hash.update(manifestPath);
		let canInspectChunkReferences = false;
		try {
			const fileStats = await stat(manifestPath, { bigint: true });
			hash.update(
				`${fileStats.dev}:${fileStats.ino}:${fileStats.size}:${fileStats.mtimeNs}:${fileStats.ctimeNs}`,
			);
			canInspectChunkReferences =
				fileStats.size <= checkpointManifestInspectionLimitBytes;
		} catch (error) {
			if (!isMissingFile(error)) throw error;
			hash.update("missing");
		}
		// Older formats can store state inline, so inspect only compact manifests.
		if (!canInspectChunkReferences) continue;
		const manifest = await readChunkedCheckpointManifest(manifestPath);
		for (const digest of manifest?.stateChunks.values() ?? []) {
			chunkPaths.add(join(`${path}.chunks`, `${digest}.bin`));
		}
	}

	for (const chunkPath of [...chunkPaths].sort()) {
		hash.update(chunkPath);
		try {
			const fileStats = await stat(chunkPath, { bigint: true });
			hash.update(
				`${fileStats.dev}:${fileStats.ino}:${fileStats.size}:${fileStats.mtimeNs}:${fileStats.ctimeNs}`,
			);
		} catch (error) {
			if (!isMissingFile(error)) throw error;
			hash.update("missing");
		}
	}
	return hash.digest("hex");
}

type CheckpointPhase = "prepared" | "complete";

interface StoredCheckpointCandidate {
	readonly snapshot: StreamCheckpointSnapshot;
	readonly phase: CheckpointPhase;
}

interface CorruptCheckpointGeneration {
	readonly checkpointId: bigint;
	readonly phase: CheckpointPhase;
	readonly error: unknown;
}

interface ChunkedCheckpointManifest {
	readonly jobName: string;
	readonly graphSignature: string;
	readonly checkpointId: bigint;
	readonly stateChunks: ReadonlyMap<string, string>;
	readonly pendingSinkCommits: ReadonlyMap<number, unknown>;
	readonly workerGroupWorkerCount?: number;
}

async function readLegacyCheckpoint(
	path: string,
	jobName: string,
	chunkDirectory: string,
): Promise<StreamCheckpointSnapshot | undefined> {
	try {
		return await readCheckpointFile(path, jobName, chunkDirectory);
	} catch (primaryError) {
		if (
			!isMissingFile(primaryError) &&
			!(primaryError instanceof InvalidCheckpointFileError)
		) {
			throw primaryError;
		}
		const backupPath = `${path}.previous`;
		try {
			return await readCheckpointFile(backupPath, jobName, chunkDirectory);
		} catch (backupError) {
			if (isMissingFile(primaryError) && isMissingFile(backupError)) {
				return undefined;
			}
			if (isMissingFile(backupError)) {
				throw primaryError;
			}
			if (isMissingFile(primaryError)) {
				throw backupError;
			}
			throw new AggregateError(
				[primaryError, backupError],
				`Checkpoint and backup files for job ${jobName} are invalid`,
			);
		}
	}
}

async function readCheckpointHistory(
	path: string,
	jobName: string,
	chunkDirectory: string,
): Promise<{
	readonly candidates: readonly StoredCheckpointCandidate[];
	readonly corrupt: readonly CorruptCheckpointGeneration[];
}> {
	const directory = `${path}.history`;
	let files: string[];
	try {
		files = await readdir(directory);
	} catch (error) {
		if (isMissingFile(error)) {
			return { candidates: [], corrupt: [] };
		}
		throw error;
	}
	const candidates: StoredCheckpointCandidate[] = [];
	const corrupt: CorruptCheckpointGeneration[] = [];
	for (const filename of files) {
		const match = /^(\d+)-(prepared|complete)\.bin$/u.exec(filename);
		if (!match) {
			continue;
		}
		const checkpointId = BigInt(match[1]!);
		const phase = match[2] as CheckpointPhase;
		try {
			const snapshot = await readCheckpointFile(
				join(directory, filename),
				jobName,
				chunkDirectory,
			);
			if (
				checkpointId < 1n ||
				snapshot.checkpointId !== checkpointId ||
				checkpointPhase(snapshot) !== phase
			) {
				throw new InvalidCheckpointFileError(jobName);
			}
			candidates.push({ snapshot, phase });
		} catch (error) {
			if (isMissingFile(error)) {
				continue;
			}
			if (error instanceof InvalidCheckpointFileError) {
				corrupt.push({ checkpointId, phase, error });
				continue;
			}
			throw error;
		}
	}
	return { candidates, corrupt };
}

function checkpointPhase(snapshot: StreamCheckpointSnapshot): CheckpointPhase {
	return snapshot.pendingSinkCommits.size === 0 ? "complete" : "prepared";
}

function compareCheckpointPosition(
	leftId: bigint,
	leftPhase: CheckpointPhase,
	rightId: bigint,
	rightPhase: CheckpointPhase,
): number {
	if (leftId !== rightId) {
		return leftId < rightId ? -1 : 1;
	}
	if (leftPhase === rightPhase) {
		return 0;
	}
	return leftPhase === "complete" ? 1 : -1;
}

function selectCheckpointCandidate(
	candidates: readonly StoredCheckpointCandidate[],
	jobName: string,
): StoredCheckpointCandidate {
	for (let leftIndex = 0; leftIndex < candidates.length; leftIndex += 1) {
		const left = candidates[leftIndex]!;
		for (
			let rightIndex = leftIndex + 1;
			rightIndex < candidates.length;
			rightIndex += 1
		) {
			const right = candidates[rightIndex]!;
			if (left.snapshot.checkpointId !== right.snapshot.checkpointId) {
				continue;
			}
			if (
				left.phase === right.phase
					? left.snapshot.graphSignature !== right.snapshot.graphSignature ||
						!isDeepStrictEqual(left.snapshot.states, right.snapshot.states) ||
						!isDeepStrictEqual(
							left.snapshot.pendingSinkCommits,
							right.snapshot.pendingSinkCommits,
						)
					: !isValidPreparedCompletion(
							left.phase === "prepared" ? left.snapshot : right.snapshot,
							left.phase === "complete" ? left.snapshot : right.snapshot,
						)
			) {
				throw new Error(
					`Checkpoint ${left.snapshot.checkpointId} has conflicting stored generations for job ${jobName}`,
				);
			}
		}
	}
	const sorted = [...candidates].sort((left, right) =>
		compareCheckpointPosition(
			right.snapshot.checkpointId,
			right.phase,
			left.snapshot.checkpointId,
			left.phase,
		),
	);
	return sorted[0]!;
}

async function writeCheckpointGeneration(
	snapshot: StreamCheckpointSnapshot,
	checkpointBytes: Uint8Array,
	directory: string,
	chunkDirectory: string,
): Promise<string> {
	const phase = checkpointPhase(snapshot);
	const filename = `${snapshot.checkpointId}-${phase}.bin`;
	const destination = join(directory, filename);
	const temporaryPath = join(directory, `${filename}.${randomUUID()}.tmp`);
	const handle = await open(temporaryPath, "wx", 0o600);
	try {
		await handle.writeFile(checkpointBytes);
		await handle.sync();
		await handle.close();
		try {
			await link(temporaryPath, destination);
		} catch (error) {
			if (!isAlreadyExists(error)) {
				throw error;
			}
			const existing = await readCheckpointFile(
				destination,
				snapshot.jobName,
				chunkDirectory,
			);
			if (
				existing.graphSignature !== snapshot.graphSignature ||
				existing.checkpointId !== snapshot.checkpointId ||
				!isDeepStrictEqual(existing.states, snapshot.states) ||
				!isDeepStrictEqual(
					existing.pendingSinkCommits,
					snapshot.pendingSinkCommits,
				)
			) {
				throw new Error(
					`Checkpoint ${snapshot.checkpointId} has conflicting stored generations for job ${snapshot.jobName}`,
				);
			}
		}
		await rm(temporaryPath, { force: true });
		await syncDirectory(directory);
		return destination;
	} finally {
		await closeFileHandleQuietly(handle);
		await rm(temporaryPath, { force: true });
	}
}

async function serializeCheckpointEnvelope(
	snapshot: StreamCheckpointSnapshot,
	chunkDirectory: string,
): Promise<Uint8Array> {
	await mkdir(chunkDirectory, { recursive: true });
	const stateChunks = new Map<string, string>();
	for (const [stateKey, state] of snapshot.states) {
		const bytes = serialize(state);
		const digest = checkpointChunkDigest(bytes);
		await writeCheckpointChunk(bytes, digest, chunkDirectory);
		stateChunks.set(stateKey, digest);
	}
	const manifest: ChunkedCheckpointManifest = {
		jobName: snapshot.jobName,
		graphSignature: snapshot.graphSignature,
		checkpointId: snapshot.checkpointId,
		stateChunks,
		pendingSinkCommits: snapshot.pendingSinkCommits,
		...(snapshot.workerGroupWorkerCount !== undefined && {
			workerGroupWorkerCount: snapshot.workerGroupWorkerCount,
		}),
	};
	return serialize({ formatVersion: 3, snapshot: manifest });
}

async function writeCheckpointChunk(
	bytes: Uint8Array,
	digest: string,
	directory: string,
): Promise<void> {
	const filename = `${digest}.bin`;
	const destination = join(directory, filename);
	const temporaryPath = join(directory, `${filename}.${randomUUID()}.tmp`);
	const handle = await open(temporaryPath, "wx", 0o600);
	let handleClosed = false;
	try {
		await handle.writeFile(bytes);
		await handle.sync();
		await handle.close();
		handleClosed = true;
		try {
			await link(temporaryPath, destination);
		} catch (error) {
			if (!isAlreadyExists(error)) throw error;
			const existing = await readFile(destination);
			if (checkpointChunkDigest(existing) === digest) return;
			await rename(temporaryPath, destination);
		}
		await syncDirectory(directory);
	} finally {
		if (!handleClosed) await closeFileHandleQuietly(handle);
		await rm(temporaryPath, { force: true });
	}
}

function checkpointChunkDigest(bytes: Uint8Array): string {
	return createHash("sha256").update(bytes).digest("hex");
}

function isChunkedCheckpointManifest(
	value: unknown,
): value is ChunkedCheckpointManifest {
	if (!value || typeof value !== "object") return false;
	const manifest = value as Partial<ChunkedCheckpointManifest>;
	return (
		typeof manifest.jobName === "string" &&
		typeof manifest.graphSignature === "string" &&
		manifest.graphSignature.length > 0 &&
		typeof manifest.checkpointId === "bigint" &&
		manifest.checkpointId >= 1n &&
		manifest.stateChunks instanceof Map &&
		[...manifest.stateChunks].every(
			([stateKey, digest]) =>
				typeof stateKey === "string" &&
				typeof digest === "string" &&
				/^[a-f0-9]{64}$/u.test(digest),
		) &&
		manifest.pendingSinkCommits instanceof Map &&
		[...manifest.pendingSinkCommits.keys()].every(
			(key) => Number.isSafeInteger(key) && key >= 0,
		) &&
		(manifest.workerGroupWorkerCount === undefined ||
			(Number.isSafeInteger(manifest.workerGroupWorkerCount) &&
				manifest.workerGroupWorkerCount > 1))
	);
}

async function materializeChunkedCheckpoint(
	manifest: ChunkedCheckpointManifest,
	chunkDirectory: string,
): Promise<StreamCheckpointSnapshot> {
	const states = new Map<string, unknown>();
	for (const [stateKey, digest] of manifest.stateChunks) {
		const path = join(chunkDirectory, `${digest}.bin`);
		let bytes: Uint8Array;
		try {
			bytes = await readFile(path);
		} catch (cause) {
			throw new InvalidCheckpointFileError(manifest.jobName, cause);
		}
		if (checkpointChunkDigest(bytes) !== digest) {
			throw new InvalidCheckpointFileError(manifest.jobName);
		}
		let state: unknown;
		try {
			state = deserialize(bytes);
		} catch (cause) {
			throw new InvalidCheckpointFileError(manifest.jobName, cause);
		}
		states.set(stateKey, state);
	}
	const snapshot: StreamCheckpointSnapshot = {
		jobName: manifest.jobName,
		graphSignature: manifest.graphSignature,
		checkpointId: manifest.checkpointId,
		states,
		pendingSinkCommits: manifest.pendingSinkCommits,
		...(manifest.workerGroupWorkerCount !== undefined && {
			workerGroupWorkerCount: manifest.workerGroupWorkerCount,
		}),
	};
	if (!isCheckpointSnapshot(snapshot)) {
		throw new InvalidCheckpointFileError(manifest.jobName);
	}
	return snapshot;
}

interface CheckpointChunkWriterLease {
	readonly markerPath: string;
}

interface CheckpointSaveLease {
	readonly lockPath: string;
}

async function acquireCheckpointSaveLock(
	lockPath: string,
): Promise<CheckpointSaveLease> {
	await mkdir(dirname(lockPath), { recursive: true });
	const waitStartedAt = Date.now();
	while (true) {
		await removeStaleOwnerFile(lockPath);
		if (await createOwnerFileIfMissing(lockPath)) return { lockPath };
		if (Date.now() - waitStartedAt >= checkpointLockWaitTimeoutMs) {
			throw new Error(`Timed out waiting for checkpoint save lock ${lockPath}`);
		}
		await waitForOwnerFileRelease(lockPath);
	}
}

async function releaseCheckpointSaveLock(
	lease: CheckpointSaveLease,
): Promise<void> {
	await rm(lease.lockPath, { force: true });
	await syncDirectory(dirname(lease.lockPath));
}

async function acquireCheckpointChunkWriter(
	chunkDirectory: string,
): Promise<CheckpointChunkWriterLease> {
	await mkdir(chunkDirectory, { recursive: true });
	const gcLockPath = join(chunkDirectory, ".gc-lock");
	const waitStartedAt = Date.now();
	while (true) {
		await removeStaleOwnerFile(gcLockPath);
		if (await ownerFileExists(gcLockPath)) {
			if (Date.now() - waitStartedAt >= checkpointLockWaitTimeoutMs) {
				throw new Error(
					`Timed out waiting for checkpoint chunk cleanup lock ${gcLockPath}`,
				);
			}
			await waitForOwnerFileRelease(gcLockPath);
			continue;
		}
		const markerPath = join(
			chunkDirectory,
			`.writer-${process.pid}-${randomUUID()}.lock`,
		);
		if (!(await createOwnerFileIfMissing(markerPath))) continue;
		await removeStaleOwnerFile(gcLockPath);
		if (await ownerFileExists(gcLockPath)) {
			await rm(markerPath, { force: true });
			continue;
		}
		return { markerPath };
	}
}

async function releaseCheckpointChunkWriter(
	lease: CheckpointChunkWriterLease,
	chunkDirectory: string,
): Promise<void> {
	await rm(lease.markerPath, { force: true });
	await syncDirectory(chunkDirectory);
}

async function createOwnerFileIfMissing(path: string): Promise<boolean> {
	const directory = dirname(path);
	const temporaryPath = `${path}.${randomUUID()}.tmp`;
	const handle = await open(temporaryPath, "wx", 0o600);
	let handleClosed = false;
	try {
		await handle.writeFile(
			JSON.stringify({
				pid: process.pid,
				processStartTime: checkpointLockProcessStartTime,
			}),
		);
		await handle.sync();
		await handle.close();
		handleClosed = true;
		try {
			await link(temporaryPath, path);
		} catch (error) {
			if (isAlreadyExists(error)) return false;
			throw error;
		}
		await syncDirectory(directory);
		return true;
	} finally {
		if (!handleClosed) await closeFileHandleQuietly(handle);
		await rm(temporaryPath, { force: true });
	}
}

async function ownerFileExists(path: string): Promise<boolean> {
	try {
		await readFile(path, "utf8");
		return true;
	} catch (error) {
		if (isMissingFile(error)) return false;
		throw error;
	}
}

async function removeStaleOwnerFile(path: string): Promise<boolean> {
	let contents: string;
	try {
		contents = await readFile(path, "utf8");
	} catch (error) {
		if (isMissingFile(error)) return false;
		throw error;
	}
	const owner = readCheckpointLockOwner(contents);
	if (
		isProcessAlive(owner.pid) &&
		!(
			owner.pid === process.pid &&
			owner.processStartTime !== undefined &&
			owner.processStartTime !== checkpointLockProcessStartTime
		)
	) {
		return false;
	}
	await rm(path, { force: true });
	return true;
}

function readCheckpointLockOwner(contents: string): {
	readonly pid: number;
	readonly processStartTime?: number;
} {
	try {
		const value: unknown = JSON.parse(contents);
		if (value && typeof value === "object" && "pid" in value) {
			const owner = value as { pid: unknown; processStartTime?: unknown };
			if (typeof owner.pid === "number") {
				return {
					pid: owner.pid,
					...(typeof owner.processStartTime === "number" && {
						processStartTime: owner.processStartTime,
					}),
				};
			}
		}
	} catch {
		// Older checkpoint lock files contain the PID as plain text.
	}
	return { pid: Number(contents) };
}

function isProcessAlive(pid: number): boolean {
	if (!Number.isSafeInteger(pid) || pid < 1) return false;
	try {
		process.kill(pid, 0);
		return true;
	} catch (error) {
		return (error as NodeJS.ErrnoException).code === "EPERM";
	}
}

async function waitForOwnerFileRelease(path: string): Promise<void> {
	if (await removeStaleOwnerFile(path)) return;
	await new Promise<void>((resolvePromise) => setTimeout(resolvePromise, 10));
}

async function pruneCheckpointChunks(
	checkpointPath: string,
	chunkDirectory: string,
): Promise<void> {
	const gcLockPath = join(chunkDirectory, ".gc-lock");
	await removeStaleOwnerFile(gcLockPath);
	if (!(await createOwnerFileIfMissing(gcLockPath))) return;
	try {
		let chunkFiles = await readdir(chunkDirectory);
		let hasActiveWriter = false;
		for (const filename of chunkFiles) {
			if (!filename.startsWith(".writer-") || !filename.endsWith(".lock")) {
				continue;
			}
			if (!(await removeStaleOwnerFile(join(chunkDirectory, filename)))) {
				hasActiveWriter = true;
			}
		}
		if (hasActiveWriter) return;

		const manifestPaths = [checkpointPath, `${checkpointPath}.previous`];
		try {
			const historyFiles = await readdir(`${checkpointPath}.history`);
			for (const filename of historyFiles) {
				if (/^\d+-(?:prepared|complete)\.bin$/u.test(filename)) {
					manifestPaths.push(join(`${checkpointPath}.history`, filename));
				}
			}
		} catch (error) {
			if (!isMissingFile(error)) throw error;
		}

		const retainedDigests = new Set<string>();
		for (const manifestPath of manifestPaths) {
			const manifest = await readChunkedCheckpointManifest(manifestPath);
			for (const digest of manifest?.stateChunks.values() ?? []) {
				retainedDigests.add(digest);
			}
		}
		let removed = false;
		for (const filename of chunkFiles) {
			const digest = /^([a-f0-9]{64})\.bin$/u.exec(filename)?.[1];
			if (digest && !retainedDigests.has(digest)) {
				await rm(join(chunkDirectory, filename), { force: true });
				removed = true;
			}
		}
		if (removed) await syncDirectory(chunkDirectory);
	} finally {
		await rm(gcLockPath, { force: true });
		await syncDirectory(chunkDirectory);
	}
}

async function readChunkedCheckpointManifest(
	path: string,
): Promise<ChunkedCheckpointManifest | undefined> {
	let bytes: Uint8Array;
	try {
		bytes = await readFile(path);
	} catch (error) {
		if (isMissingFile(error)) return undefined;
		throw error;
	}
	let envelope: unknown;
	try {
		envelope = deserialize(bytes);
	} catch {
		return undefined;
	}
	if (!envelope || typeof envelope !== "object") return undefined;
	const value = envelope as {
		readonly formatVersion?: unknown;
		readonly snapshot?: unknown;
	};
	return value.formatVersion === 3 &&
		isChunkedCheckpointManifest(value.snapshot)
		? value.snapshot
		: undefined;
}

async function pruneCheckpointHistory(
	directory: string,
	latestCheckpointId: bigint,
): Promise<void> {
	const files = await readdir(directory);
	const generations = files.flatMap((filename) => {
		const match = /^(\d+)-(prepared|complete)\.bin$/u.exec(filename);
		if (!match) {
			return [];
		}
		return [{ filename, checkpointId: BigInt(match[1]!) }];
	});
	const retainedIds = new Set(
		[...new Set(generations.map(({ checkpointId }) => checkpointId.toString()))]
			.map(BigInt)
			.sort((left, right) => Number(right - left))
			.slice(0, 2)
			.map(String),
	);
	retainedIds.add(latestCheckpointId.toString());
	for (const { filename, checkpointId } of generations) {
		if (!retainedIds.has(checkpointId.toString())) {
			await rm(join(directory, filename), { force: true });
		}
	}
	await syncDirectory(directory);
}

async function syncDirectory(directory: string): Promise<void> {
	await syncFile(directory);
}

async function syncFile(path: string): Promise<void> {
	const handle = await open(path, "r");
	try {
		await handle.sync();
	} finally {
		await handle.close();
	}
}

async function readCheckpointFile(
	path: string,
	jobName: string,
	chunkDirectory: string,
): Promise<StreamCheckpointSnapshot> {
	const bytes = await readFile(path);
	let envelope: unknown;
	try {
		envelope = deserialize(bytes);
	} catch (cause) {
		throw new InvalidCheckpointFileError(jobName, cause);
	}
	const value = envelope as {
		readonly formatVersion?: unknown;
		readonly snapshot?: unknown;
	} | null;
	if (
		value?.formatVersion !== 1 &&
		value?.formatVersion !== 2 &&
		value?.formatVersion !== 3
	) {
		throw new InvalidCheckpointFileError(jobName);
	}
	let snapshot: unknown;
	if (value.formatVersion === 1) {
		snapshot = upgradeLegacyCheckpointSnapshot(value.snapshot);
	} else if (value.formatVersion === 3) {
		if (!isChunkedCheckpointManifest(value.snapshot)) {
			throw new InvalidCheckpointFileError(jobName);
		}
		try {
			snapshot = await materializeChunkedCheckpoint(
				value.snapshot,
				chunkDirectory,
			);
		} catch (cause) {
			if (cause instanceof InvalidCheckpointFileError) throw cause;
			throw new InvalidCheckpointFileError(jobName, cause);
		}
	} else {
		snapshot = value.snapshot;
	}
	if (!isCheckpointSnapshot(snapshot) || snapshot.jobName !== jobName) {
		throw new InvalidCheckpointFileError(jobName);
	}
	try {
		return cloneSnapshot(snapshot);
	} catch (cause) {
		throw new InvalidCheckpointFileError(jobName, cause);
	}
}

class InvalidCheckpointFileError extends Error {
	constructor(jobName: string, cause?: unknown) {
		super(`Invalid checkpoint file for job ${jobName}`, { cause });
	}
}

function assertCheckpointProgress(
	previous: StreamCheckpointSnapshot | undefined,
	next: StreamCheckpointSnapshot,
): void {
	if (!previous) {
		return;
	}
	if (next.checkpointId < previous.checkpointId) {
		throw new Error(
			`Checkpoint ${next.checkpointId} cannot replace newer checkpoint ` +
				`${previous.checkpointId}`,
		);
	}
	if (next.checkpointId !== previous.checkpointId) {
		return;
	}
	const previousIsPrepared = previous.pendingSinkCommits.size > 0;
	const nextIsPrepared = next.pendingSinkCommits.size > 0;
	if (!previousIsPrepared && nextIsPrepared) {
		throw new Error(
			`Completed checkpoint ${next.checkpointId} cannot be replaced by a prepared checkpoint`,
		);
	}
	if (previousIsPrepared && !nextIsPrepared) {
		if (!isValidPreparedCompletion(previous, next)) {
			throw new Error(`Checkpoint ${next.checkpointId} has conflicting state`);
		}
		return;
	}
	if (
		previous.graphSignature !== next.graphSignature ||
		!isDeepStrictEqual(previous.states, next.states)
	) {
		throw new Error(`Checkpoint ${next.checkpointId} has conflicting state`);
	}
	if (
		previousIsPrepared &&
		nextIsPrepared &&
		!isDeepStrictEqual(previous.pendingSinkCommits, next.pendingSinkCommits)
	) {
		throw new Error(
			`Prepared checkpoint ${next.checkpointId} has conflicting state`,
		);
	}
}

function isValidPreparedCompletion(
	prepared: StreamCheckpointSnapshot,
	completed: StreamCheckpointSnapshot,
): boolean {
	if (prepared.graphSignature !== completed.graphSignature) {
		return false;
	}
	const graphState = (states: ReadonlyMap<string, unknown>) =>
		new Map(
			[...states].filter(
				([key]) => key.startsWith("source:") || key.startsWith("operator:"),
			),
		);
	if (
		!isDeepStrictEqual(
			graphState(prepared.states),
			graphState(completed.states),
		)
	) {
		return false;
	}
	for (const key of prepared.states.keys()) {
		if (
			!key.startsWith("source:") &&
			!key.startsWith("operator:") &&
			!completed.states.has(key)
		) {
			return false;
		}
	}
	return true;
}

export class FileSavepointStorage implements StreamSavepointStorage {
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

		const envelope = deserialize(bytes) as {
			readonly formatVersion?: unknown;
			readonly snapshot?: unknown;
		};
		if (
			(envelope?.formatVersion !== 1 && envelope?.formatVersion !== 2) ||
			!isSavepointSnapshot(envelope.snapshot)
		) {
			throw new Error(`Invalid savepoint file at ${filePath}`);
		}
		return cloneSavepointSnapshot(envelope.snapshot);
	}

	async save(path: string, snapshot: StreamSavepointSnapshot): Promise<void> {
		const filePath = savepointPath(path);
		if (!isSavepointSnapshot(snapshot)) {
			throw new TypeError("Invalid savepoint snapshot");
		}
		await mkdir(dirname(filePath), { recursive: true });
		const temporaryPath = `${filePath}.${randomUUID()}.tmp`;
		const handle = await open(temporaryPath, "wx", 0o600);
		let renamed = false;
		try {
			await handle.writeFile(serialize({ formatVersion: 2, snapshot }));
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

export function cloneCheckpointState<T>(state: T): T {
	return structuredClone(state);
}

export function mergeCheckpointStates(
	...stateMaps: readonly ReadonlyMap<string, unknown>[]
): Map<string, unknown> {
	const merged = new Map<string, unknown>();
	for (const states of stateMaps) {
		for (const [key, state] of states) {
			if (merged.has(key) && !isDeepStrictEqual(merged.get(key), state)) {
				throw new Error(`Checkpoint contains conflicting state for ${key}`);
			}
			merged.set(key, state);
		}
	}
	return merged;
}

function cloneSnapshot(
	snapshot: StreamCheckpointSnapshot,
): StreamCheckpointSnapshot {
	return structuredClone(snapshot);
}

function cloneSavepointSnapshot(
	snapshot: StreamSavepointSnapshot,
): StreamSavepointSnapshot {
	return structuredClone(snapshot);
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

function isCheckpointSnapshot(
	value: unknown,
): value is StreamCheckpointSnapshot {
	if (!value || typeof value !== "object") {
		return false;
	}
	const snapshot = value as Partial<StreamCheckpointSnapshot>;
	return (
		typeof snapshot.jobName === "string" &&
		typeof snapshot.graphSignature === "string" &&
		snapshot.graphSignature.length > 0 &&
		typeof snapshot.checkpointId === "bigint" &&
		snapshot.checkpointId >= 1n &&
		snapshot.states instanceof Map &&
		snapshot.pendingSinkCommits instanceof Map &&
		(snapshot.workerGroupWorkerCount === undefined ||
			(Number.isSafeInteger(snapshot.workerGroupWorkerCount) &&
				snapshot.workerGroupWorkerCount > 1))
	);
}

function upgradeLegacyCheckpointSnapshot(value: unknown): unknown {
	if (!value || typeof value !== "object") {
		return value;
	}
	if (isCheckpointSnapshot(value)) {
		return value;
	}
	const snapshot = value as Partial<StreamCheckpointSnapshot>;
	if (
		typeof snapshot.jobName === "string" &&
		typeof snapshot.graphSignature === "string" &&
		snapshot.graphSignature.length > 0 &&
		typeof snapshot.checkpointId === "bigint" &&
		snapshot.checkpointId >= 1n &&
		snapshot.states instanceof Map &&
		snapshot.pendingSinkCommits === undefined
	) {
		return { ...snapshot, pendingSinkCommits: new Map() };
	}
	return value;
}

function isMissingFile(error: unknown): boolean {
	return Boolean(
		error &&
			typeof error === "object" &&
			"code" in error &&
			error.code === "ENOENT",
	);
}

function isAlreadyExists(error: unknown): boolean {
	return (error as NodeJS.ErrnoException).code === "EEXIST";
}

function savepointPath(path: string): string {
	if (typeof path !== "string" || path.trim().length === 0) {
		throw new TypeError("Savepoint path must not be empty");
	}
	return resolve(path);
}
