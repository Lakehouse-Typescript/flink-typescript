import { randomUUID } from "node:crypto";
import { link, open, readFile, rename, rm, stat } from "node:fs/promises";
import { join } from "node:path";
import { deserialize, serialize } from "node:v8";
import {
	closeFileHandleQuietly,
	contentDigest,
	isAlreadyExists,
	isMissingFile,
	syncDirectory,
} from "./checkpoint-file-io.js";
import type { StreamCheckpointSnapshot } from "./checkpoint-storage.js";

export type CheckpointPhase = "prepared" | "complete";

/**
 * A stored checkpoint without its state values: states are identified by the
 * SHA-256 digest of their serialized bytes.
 */
export interface CheckpointDescriptor {
	readonly jobName: string;
	readonly graphSignature: string;
	readonly checkpointId: bigint;
	readonly phase: CheckpointPhase;
	readonly stateDigests: ReadonlyMap<string, string>;
	readonly pendingSinkCommits: ReadonlyMap<number, unknown>;
	readonly workerGroupWorkerCount?: number;
}

/** A parsed checkpoint file whose state has not been loaded yet. */
export interface StoredCheckpointFile {
	readonly path: string;
	/** SHA-256 digest of the file bytes. */
	readonly bytesDigest: string;
	readonly descriptor: CheckpointDescriptor;
	/** The snapshot of formats that store state inline (versions 1 and 2). */
	readonly inline?: StreamCheckpointSnapshot;
}

interface ChunkedCheckpointManifest {
	readonly jobName: string;
	readonly graphSignature: string;
	readonly checkpointId: bigint;
	readonly stateChunks: ReadonlyMap<string, string>;
	readonly pendingSinkCommits: ReadonlyMap<number, unknown>;
	readonly workerGroupWorkerCount?: number;
}

/**
 * A stored checkpoint file that cannot be read or fails validation. `cause`
 * holds the underlying error when there is one, such as a failed read or
 * deserialization. A failed check, such as a chunk whose digest does not
 * match, can leave `cause` undefined.
 */
export class InvalidCheckpointFileError extends Error {
	/** Create the error; the message names the job. */
	constructor(
		/** Name of the job whose checkpoint could not be loaded. */
		readonly jobName: string,
		cause?: unknown,
	) {
		super(`Invalid checkpoint file for job ${jobName}`, { cause });
		this.name = "InvalidCheckpointFileError";
	}
}

export function checkpointPhase(snapshot: {
	readonly pendingSinkCommits: ReadonlyMap<number, unknown>;
}): CheckpointPhase {
	return snapshot.pendingSinkCommits.size === 0 ? "complete" : "prepared";
}

export function compareCheckpointPosition(
	left: { readonly checkpointId: bigint; readonly phase: CheckpointPhase },
	right: { readonly checkpointId: bigint; readonly phase: CheckpointPhase },
): number {
	if (left.checkpointId !== right.checkpointId) {
		return left.checkpointId < right.checkpointId ? -1 : 1;
	}
	if (left.phase === right.phase) return 0;
	return left.phase === "complete" ? 1 : -1;
}

/**
 * Remembers chunk files whose content this process verified or wrote, keyed
 * by path and file identity, so saves skip re-reading unchanged state.
 */
export class VerifiedChunks {
	private readonly verified = new Map<string, string>();

	async has(path: string): Promise<boolean> {
		const expected = this.verified.get(path);
		if (expected === undefined) return false;
		if ((await fileIdentity(path)) === expected) return true;
		this.verified.delete(path);
		return false;
	}

	async add(path: string): Promise<void> {
		const identity = await fileIdentity(path);
		if (identity !== undefined) this.verified.set(path, identity);
	}

	delete(path: string): void {
		this.verified.delete(path);
	}
}

async function fileIdentity(path: string): Promise<string | undefined> {
	try {
		const stats = await stat(path, { bigint: true });
		return `${stats.dev}:${stats.ino}:${stats.size}:${stats.mtimeNs}`;
	} catch (error) {
		if (isMissingFile(error)) return undefined;
		throw error;
	}
}

export interface EncodedCheckpoint {
	readonly manifestBytes: Uint8Array;
	readonly manifestDigest: string;
	readonly descriptor: CheckpointDescriptor;
}

/**
 * Writes each state value as a content-addressed chunk and returns the
 * manifest that references them. Chunks this process already verified are
 * not written again.
 */
export async function encodeCheckpoint(
	snapshot: StreamCheckpointSnapshot,
	chunkDirectory: string,
	chunks: VerifiedChunks,
): Promise<EncodedCheckpoint> {
	const stateChunks = new Map<string, string>();
	let wroteChunks = false;
	for (const [stateKey, state] of snapshot.states) {
		const bytes = serialize(state);
		const digest = contentDigest(bytes);
		if (await writeCheckpointChunk(bytes, digest, chunkDirectory, chunks)) {
			wroteChunks = true;
		}
		stateChunks.set(stateKey, digest);
	}
	if (wroteChunks) await syncDirectory(chunkDirectory);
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
	const manifestBytes = serialize({ formatVersion: 3, snapshot: manifest });
	return {
		manifestBytes,
		manifestDigest: contentDigest(manifestBytes),
		descriptor: describeManifest(manifest),
	};
}

/** Returns true when the chunk file was written. */
async function writeCheckpointChunk(
	bytes: Uint8Array,
	digest: string,
	directory: string,
	chunks: VerifiedChunks,
): Promise<boolean> {
	const destination = join(directory, `${digest}.bin`);
	if (await chunks.has(destination)) return false;
	if (await hasChunkContent(destination, digest)) {
		await chunks.add(destination);
		return false;
	}
	const temporaryPath = `${destination}.${randomUUID()}.tmp`;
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
			// A damaged chunk with this name is replaced by the verified bytes.
			if (!(await hasChunkContent(destination, digest))) {
				await rename(temporaryPath, destination);
			}
		}
		await chunks.add(destination);
		return true;
	} finally {
		if (!handleClosed) await closeFileHandleQuietly(handle);
		await rm(temporaryPath, { force: true });
	}
}

async function hasChunkContent(path: string, digest: string): Promise<boolean> {
	try {
		return contentDigest(await readFile(path)) === digest;
	} catch (error) {
		if (isMissingFile(error)) return false;
		throw error;
	}
}

/** Reads and validates a checkpoint file without loading chunked state. */
export async function readCheckpointFile(
	path: string,
	jobName: string,
): Promise<StoredCheckpointFile> {
	return parseCheckpointFile(path, await readFile(path), jobName);
}

export function parseCheckpointFile(
	path: string,
	bytes: Uint8Array,
	jobName: string,
): StoredCheckpointFile {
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
	const bytesDigest = contentDigest(bytes);
	if (value?.formatVersion === 3) {
		if (
			!isChunkedCheckpointManifest(value.snapshot) ||
			value.snapshot.jobName !== jobName
		) {
			throw new InvalidCheckpointFileError(jobName);
		}
		return { path, bytesDigest, descriptor: describeManifest(value.snapshot) };
	}
	if (value?.formatVersion !== 1 && value?.formatVersion !== 2) {
		throw new InvalidCheckpointFileError(jobName);
	}
	const snapshot =
		value.formatVersion === 1
			? upgradeLegacyCheckpointSnapshot(value.snapshot)
			: value.snapshot;
	if (!isCheckpointSnapshot(snapshot) || snapshot.jobName !== jobName) {
		throw new InvalidCheckpointFileError(jobName);
	}
	return {
		path,
		bytesDigest,
		descriptor: describeSnapshot(snapshot),
		inline: snapshot,
	};
}

/** Loads the state of a checkpoint file, verifying every chunk digest. */
export async function materializeCheckpoint(
	file: StoredCheckpointFile,
	chunkDirectory: string,
	chunks: VerifiedChunks,
): Promise<StreamCheckpointSnapshot> {
	if (file.inline) return file.inline;
	const { descriptor } = file;
	const states = new Map<string, unknown>();
	for (const [stateKey, digest] of descriptor.stateDigests) {
		const path = join(chunkDirectory, `${digest}.bin`);
		let bytes: Uint8Array;
		try {
			bytes = await readFile(path);
		} catch (cause) {
			throw new InvalidCheckpointFileError(descriptor.jobName, cause);
		}
		if (contentDigest(bytes) !== digest) {
			throw new InvalidCheckpointFileError(descriptor.jobName);
		}
		try {
			states.set(stateKey, deserialize(bytes));
		} catch (cause) {
			throw new InvalidCheckpointFileError(descriptor.jobName, cause);
		}
		await chunks.add(path);
	}
	return {
		jobName: descriptor.jobName,
		graphSignature: descriptor.graphSignature,
		checkpointId: descriptor.checkpointId,
		states,
		pendingSinkCommits: descriptor.pendingSinkCommits,
		...(descriptor.workerGroupWorkerCount !== undefined && {
			workerGroupWorkerCount: descriptor.workerGroupWorkerCount,
		}),
	};
}

/** Returns the chunk digests referenced by a chunked checkpoint file. */
export async function readReferencedChunkDigests(
	path: string,
): Promise<readonly string[]> {
	let bytes: Uint8Array;
	try {
		bytes = await readFile(path);
	} catch (error) {
		if (isMissingFile(error)) return [];
		throw error;
	}
	let envelope: unknown;
	try {
		envelope = deserialize(bytes);
	} catch {
		return [];
	}
	const value = envelope as {
		readonly formatVersion?: unknown;
		readonly snapshot?: unknown;
	} | null;
	return value?.formatVersion === 3 &&
		isChunkedCheckpointManifest(value.snapshot)
		? [...value.snapshot.stateChunks.values()]
		: [];
}

function describeManifest(
	manifest: ChunkedCheckpointManifest,
): CheckpointDescriptor {
	return {
		jobName: manifest.jobName,
		graphSignature: manifest.graphSignature,
		checkpointId: manifest.checkpointId,
		phase: checkpointPhase(manifest),
		stateDigests: manifest.stateChunks,
		pendingSinkCommits: manifest.pendingSinkCommits,
		...(manifest.workerGroupWorkerCount !== undefined && {
			workerGroupWorkerCount: manifest.workerGroupWorkerCount,
		}),
	};
}

function describeSnapshot(
	snapshot: StreamCheckpointSnapshot,
): CheckpointDescriptor {
	const stateDigests = new Map<string, string>();
	for (const [stateKey, state] of snapshot.states) {
		stateDigests.set(stateKey, contentDigest(serialize(state)));
	}
	return describeManifest({ ...snapshot, stateChunks: stateDigests });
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

export function isCheckpointSnapshot(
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
