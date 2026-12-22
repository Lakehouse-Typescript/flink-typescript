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
import {
	checkpointSegments,
	segmentLargeStateThreshold,
} from "./checkpoint-segments.js";
import type { StreamCheckpointSnapshot } from "./checkpoint-storage.js";
import { PendingCheckpointState } from "./checkpoint-pending.js";
import {
	decodeCheckpointStream,
	encodeCheckpointStream,
	isCheckpointStreamRoot,
	verifyCheckpointStream,
} from "./checkpoint-stream-format.js";
import { InvalidCheckpointFileError } from "../error-definitions.js";
import {
	readCheckpointEnvelope,
	sealCheckpointBytes,
} from "./checkpoint-integrity.js";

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
	readonly pendingSinkCommitBatches?: StreamCheckpointSnapshot["pendingSinkCommitBatches"];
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
	/** Segment digests by full serialized-state digest, for version 4 files. */
	readonly segments?: ReadonlyMap<string, readonly string[]>;
	/** Part digests for streamed state roots in version 5 files. */
	readonly streams?: ReadonlyMap<string, readonly string[]>;
}

interface ChunkedCheckpointManifest {
	readonly jobName: string;
	readonly graphSignature: string;
	readonly checkpointId: bigint;
	readonly stateChunks: ReadonlyMap<string, string>;
	readonly pendingSinkCommits: ReadonlyMap<number, unknown>;
	readonly pendingSinkCommitBatches?: NonNullable<
		StreamCheckpointSnapshot["pendingSinkCommitBatches"]
	>;
	readonly workerGroupWorkerCount?: number;
}

interface SegmentedCheckpointManifest extends ChunkedCheckpointManifest {
	readonly segments: ReadonlyMap<string, readonly string[]>;
}

interface StreamedCheckpointManifest extends ChunkedCheckpointManifest {
	readonly streams: ReadonlyMap<string, readonly string[]>;
	readonly segments?: ReadonlyMap<string, readonly string[]>;
}

export { InvalidCheckpointFileError } from "../error-definitions.js";

export function checkpointPhase(snapshot: {
	readonly pendingSinkCommits: ReadonlyMap<number, unknown>;
	readonly pendingSinkCommitBatches?: readonly unknown[];
}): CheckpointPhase {
	return snapshot.pendingSinkCommits.size === 0 &&
		!snapshot.pendingSinkCommitBatches?.length
		? "complete"
		: "prepared";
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

interface EncodedState {
	readonly value: unknown;
	readonly digest: string;
	readonly parts?: readonly string[];
	readonly streamParts?: readonly string[];
}

/** Encodings reused between the prepared and completed phases of one checkpoint. */
export type CheckpointEncodingCache = Map<string, EncodedState>;

async function hasEncodedState(
	cached: EncodedState,
	directory: string,
	chunks: VerifiedChunks,
): Promise<boolean> {
	for (const digest of cached.streamParts
		? [cached.digest, ...cached.streamParts]
		: (cached.parts ?? [cached.digest]))
		if (!(await chunks.has(join(directory, `${digest}.bin`)))) return false;
	return true;
}

const checkpointWriteConcurrency = 4;
const checkpointWriteBatchBytes = 8 * 1024 * 1024;

/** Waits for every write before propagating a failure to the checkpoint writer. */
async function finishChunkWrites(
	writes: readonly Promise<void>[],
): Promise<void> {
	const results = await Promise.allSettled(writes);
	for (const result of results) {
		if (result.status === "rejected") throw result.reason;
	}
}

/** @internal Writes segments in bounded batches and preserves their order. */
export async function writeStateSegments(
	bytes: Uint8Array,
	write: (bytes: Uint8Array, digest: string) => Promise<void>,
): Promise<readonly string[]> {
	const parts: string[] = [];
	let writes: Promise<void>[] = [];
	for (const segment of checkpointSegments(bytes)) {
		const digest = contentDigest(segment);
		parts.push(digest);
		writes.push(write(segment, digest));
		if (writes.length === checkpointWriteConcurrency) {
			await finishChunkWrites(writes);
			writes = [];
		}
	}
	await finishChunkWrites(writes);
	return parts;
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
	segmentLargeStates = false,
	cache?: CheckpointEncodingCache,
	streamSpillStates = false,
): Promise<EncodedCheckpoint> {
	const stateChunks = new Map<string, string>();
	const segments = new Map<string, readonly string[]>();
	const streams = new Map<string, readonly string[]>();
	const streamedStates = new Map<
		PendingCheckpointState<unknown>,
		{
			readonly digest: string;
			readonly parts: readonly string[];
		}
	>();
	const written = new Set<string>();
	const writes: Promise<void>[] = [];
	let queuedBytes = 0;
	let wroteChunks = false;
	async function write(bytes: Uint8Array, digest: string): Promise<void> {
		if (written.has(digest)) return;
		written.add(digest);
		if (await writeCheckpointChunk(bytes, digest, chunkDirectory, chunks)) {
			wroteChunks = true;
		}
	}
	async function flushWrites(): Promise<void> {
		const batch = writes.splice(0);
		queuedBytes = 0;
		await finishChunkWrites(batch);
	}
	function queueWrite(bytes: Uint8Array, digest: string): void {
		const pending = write(bytes, digest);
		// The batch reports errors after all writes settle.
		void pending.catch(() => {});
		writes.push(pending);
		queuedBytes += bytes.byteLength;
	}
	try {
		for (const [stateKey, state] of snapshot.states) {
			const cached = cache?.get(stateKey);
			if (
				cached &&
				Object.is(cached.value, state) &&
				(await hasEncodedState(cached, chunkDirectory, chunks))
			) {
				stateChunks.set(stateKey, cached.digest);
				if (cached.parts) segments.set(cached.digest, cached.parts);
				if (cached.streamParts) {
					streams.set(cached.digest, cached.streamParts);
					if (state instanceof PendingCheckpointState)
						streamedStates.set(state, {
							digest: cached.digest,
							parts: cached.streamParts,
						});
				}
				continue;
			}
			const previousStream =
				state instanceof PendingCheckpointState
					? streamedStates.get(state)
					: undefined;
			if (previousStream) {
				stateChunks.set(stateKey, previousStream.digest);
				streams.set(previousStream.digest, previousStream.parts);
				continue;
			}
			const plan =
				streamSpillStates && state instanceof PendingCheckpointState
					? state.takeStream()
					: undefined;
			if (plan) {
				await flushWrites();
				const encoded = await encodeCheckpointStream(plan, write);
				const digest = contentDigest(encoded.bytes);
				await write(encoded.bytes, digest);
				streams.set(digest, encoded.parts);
				streamedStates.set(state as PendingCheckpointState<unknown>, {
					digest,
					parts: encoded.parts,
				});
				stateChunks.set(stateKey, digest);
				cache?.set(stateKey, {
					value: state,
					digest,
					streamParts: encoded.parts,
				});
				continue;
			}
			const bytes = serialize(
				state instanceof PendingCheckpointState ? await state.result : state,
			);
			const digest = contentDigest(bytes);
			if (segmentLargeStates && bytes.length > segmentLargeStateThreshold) {
				await flushWrites();
				if (!segments.has(digest)) {
					segments.set(digest, await writeStateSegments(bytes, write));
				}
			} else {
				if (
					writes.length &&
					queuedBytes + bytes.byteLength > checkpointWriteBatchBytes
				)
					await flushWrites();
				queueWrite(bytes, digest);
				if (
					writes.length === checkpointWriteConcurrency ||
					queuedBytes >= checkpointWriteBatchBytes
				)
					await flushWrites();
			}
			stateChunks.set(stateKey, digest);
			cache?.set(stateKey, {
				value: state,
				digest,
				...(segments.has(digest) && { parts: segments.get(digest)! }),
			});
		}
		await flushWrites();
	} catch (error) {
		await Promise.allSettled(writes);
		throw error;
	}
	if (wroteChunks) await syncDirectory(chunkDirectory);
	const manifest: ChunkedCheckpointManifest = {
		jobName: snapshot.jobName,
		graphSignature: snapshot.graphSignature,
		checkpointId: snapshot.checkpointId,
		stateChunks,
		pendingSinkCommits: snapshot.pendingSinkCommits,
		...(snapshot.pendingSinkCommitBatches?.length && {
			pendingSinkCommitBatches: snapshot.pendingSinkCommitBatches,
		}),
		...(snapshot.workerGroupWorkerCount !== undefined && {
			workerGroupWorkerCount: snapshot.workerGroupWorkerCount,
		}),
	};
	const manifestBytes = encodeManifest(manifest, segments, streams);
	return {
		manifestBytes,
		manifestDigest: contentDigest(manifestBytes),
		descriptor: describeManifest(manifest),
	};
}

function encodeManifest(
	manifest: ChunkedCheckpointManifest,
	segments: ReadonlyMap<string, readonly string[]>,
	streams: ReadonlyMap<string, readonly string[]>,
): Uint8Array {
	const manifestVersion = streams.size ? 5 : segments.size ? 4 : 3;
	const snapshot = streams.size
		? { ...manifest, streams, ...(segments.size && { segments }) }
		: segments.size
			? { ...manifest, segments }
			: manifest;
	return sealCheckpointBytes(
		serialize({ formatVersion: 6, manifestVersion, snapshot }),
	);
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
		envelope = checkpointManifestEnvelope(bytes);
	} catch (cause) {
		throw new InvalidCheckpointFileError(jobName, cause);
	}
	const value = envelope as {
		readonly formatVersion?: unknown;
		readonly snapshot?: unknown;
	} | null;
	const bytesDigest = contentDigest(bytes);
	if (
		value?.formatVersion === 3 ||
		value?.formatVersion === 4 ||
		value?.formatVersion === 5
	) {
		if (
			!isChunkedCheckpointManifest(value.snapshot) ||
			(value.formatVersion === 4 &&
				!isSegmentedCheckpointManifest(value.snapshot)) ||
			(value.formatVersion === 5 &&
				!isStreamedCheckpointManifest(value.snapshot)) ||
			value.snapshot.jobName !== jobName
		) {
			throw new InvalidCheckpointFileError(jobName);
		}
		return {
			path,
			bytesDigest,
			descriptor: describeManifest(value.snapshot),
			...(value.formatVersion === 4 && {
				segments: (value.snapshot as SegmentedCheckpointManifest).segments,
			}),
			...(value.formatVersion === 5 && {
				streams: (value.snapshot as StreamedCheckpointManifest).streams,
				...((value.snapshot as StreamedCheckpointManifest).segments && {
					segments: (value.snapshot as StreamedCheckpointManifest).segments!,
				}),
			}),
		};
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

function checkpointManifestEnvelope(bytes: Uint8Array): unknown {
	const { envelope, verified } = readCheckpointEnvelope(bytes);
	const value = envelope as {
		readonly formatVersion?: unknown;
		readonly manifestVersion?: unknown;
		readonly snapshot?: unknown;
	} | null;
	if (value?.formatVersion !== 6) return envelope;
	if (!verified || ![3, 4, 5].includes(value.manifestVersion as number))
		throw new Error("Invalid checkpoint manifest");
	return { formatVersion: value.manifestVersion, snapshot: value.snapshot };
}

/** Loads the state of a checkpoint file, verifying every chunk digest. */
export async function materializeCheckpoint(
	file: StoredCheckpointFile,
	chunkDirectory: string,
	chunks: VerifiedChunks,
	stateKeys?: ReadonlySet<string>,
	openStream?: (root: Uint8Array, parts: readonly string[]) => Promise<unknown>,
): Promise<StreamCheckpointSnapshot> {
	if (file.inline) {
		if (!stateKeys) return file.inline;
		const states = new Map<string, unknown>();
		for (const key of stateKeys)
			if (file.inline.states.has(key))
				states.set(key, file.inline.states.get(key));
		return { ...file.inline, states };
	}
	const { descriptor } = file;
	const states = new Map<string, unknown>();
	for (const [stateKey, digest] of descriptor.stateDigests) {
		if (stateKeys && !stateKeys.has(stateKey)) continue;
		states.set(
			stateKey,
			await readCheckpointState(
				file,
				digest,
				chunkDirectory,
				chunks,
				true,
				openStream,
			),
		);
	}
	return {
		jobName: descriptor.jobName,
		graphSignature: descriptor.graphSignature,
		checkpointId: descriptor.checkpointId,
		states,
		pendingSinkCommits: descriptor.pendingSinkCommits,
		...(descriptor.pendingSinkCommitBatches?.length && {
			pendingSinkCommitBatches: descriptor.pendingSinkCommitBatches,
		}),
		...(descriptor.workerGroupWorkerCount !== undefined && {
			workerGroupWorkerCount: descriptor.workerGroupWorkerCount,
		}),
	};
}

/** Validates a checkpoint without retaining its streamed state values. */
export async function verifyCheckpoint(
	file: StoredCheckpointFile,
	chunkDirectory: string,
	chunks: VerifiedChunks,
): Promise<void> {
	if (file.inline) return;
	for (const digest of file.descriptor.stateDigests.values()) {
		await readCheckpointState(file, digest, chunkDirectory, chunks, false);
	}
}

async function readCheckpointState(
	file: StoredCheckpointFile,
	digest: string,
	chunkDirectory: string,
	chunks: VerifiedChunks,
	materialize: boolean,
	openStream?: (root: Uint8Array, parts: readonly string[]) => Promise<unknown>,
): Promise<unknown> {
	const { jobName } = file.descriptor;
	const streamParts = file.streams?.get(digest);
	if (streamParts) {
		try {
			const root = await readVerifiedChunk(
				digest,
				jobName,
				chunkDirectory,
				chunks,
			);
			const read = (part: string) =>
				readVerifiedChunk(part, jobName, chunkDirectory, chunks);
			if (materialize && openStream) return await openStream(root, streamParts);
			return materialize
				? await decodeCheckpointStream(root, streamParts, read)
				: await verifyCheckpointStream(root, streamParts, read);
		} catch (cause) {
			if (cause instanceof InvalidCheckpointFileError) throw cause;
			throw new InvalidCheckpointFileError(jobName, cause);
		}
	}
	const parts = file.segments?.get(digest);
	const bytes = parts
		? await readSegmentedState(parts, digest, jobName, chunkDirectory, chunks)
		: await readVerifiedChunk(digest, jobName, chunkDirectory, chunks);
	try {
		const state: unknown = deserialize(bytes);
		if (file.streams && isCheckpointStreamRoot(state))
			throw new Error("Checkpoint stream reference is missing");
		return state;
	} catch (cause) {
		throw new InvalidCheckpointFileError(jobName, cause);
	}
}

async function readVerifiedChunk(
	digest: string,
	jobName: string,
	directory: string,
	chunks: VerifiedChunks,
): Promise<Buffer> {
	const path = join(directory, `${digest}.bin`);
	let bytes: Buffer;
	try {
		bytes = await readFile(path);
	} catch (cause) {
		throw new InvalidCheckpointFileError(jobName, cause);
	}
	if (contentDigest(bytes) !== digest)
		throw new InvalidCheckpointFileError(jobName);
	await chunks.add(path);
	return bytes;
}

async function readSegmentedState(
	parts: readonly string[],
	digest: string,
	jobName: string,
	directory: string,
	chunks: VerifiedChunks,
): Promise<Buffer> {
	let length = 0;
	const sizes: number[] = [];
	try {
		for (const part of parts) {
			const size = (await stat(join(directory, `${part}.bin`))).size;
			sizes.push(size);
			length += size;
			if (!Number.isSafeInteger(length)) {
				throw new RangeError("State is too large");
			}
		}
	} catch (cause) {
		throw new InvalidCheckpointFileError(jobName, cause);
	}
	let bytes: Buffer;
	try {
		bytes = Buffer.allocUnsafe(length);
	} catch (cause) {
		throw new InvalidCheckpointFileError(jobName, cause);
	}
	let offset = 0;
	for (const [index, part] of parts.entries()) {
		const size = sizes[index]!;
		await readSegmentInto(
			part,
			jobName,
			directory,
			chunks,
			bytes,
			offset,
			size,
		);
		offset += size;
	}
	if (contentDigest(bytes) !== digest)
		throw new InvalidCheckpointFileError(jobName);
	return bytes;
}

/** Reads a verified segment directly into the assembled state buffer. */
async function readSegmentInto(
	digest: string,
	jobName: string,
	directory: string,
	chunks: VerifiedChunks,
	bytes: Buffer,
	offset: number,
	size: number,
): Promise<void> {
	const path = join(directory, `${digest}.bin`);
	try {
		const handle = await open(path, "r");
		try {
			let read = 0;
			while (read < size) {
				const result = await handle.read(
					bytes,
					offset + read,
					size - read,
					read,
				);
				if (result.bytesRead === 0) throw new Error("Segment was truncated");
				read += result.bytesRead;
			}
			// A file can grow after its size was measured.
			if ((await handle.stat()).size !== size) {
				throw new Error("Segment size changed");
			}
		} finally {
			await closeFileHandleQuietly(handle);
		}
		if (contentDigest(bytes.subarray(offset, offset + size)) !== digest) {
			throw new Error("Segment digest changed");
		}
		await chunks.add(path);
	} catch (cause) {
		throw new InvalidCheckpointFileError(jobName, cause);
	}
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
		envelope = checkpointManifestEnvelope(bytes);
	} catch {
		return [];
	}
	const value = envelope as {
		readonly formatVersion?: unknown;
		readonly snapshot?: unknown;
	} | null;
	if (
		value?.formatVersion === 5 &&
		isStreamedCheckpointManifest(value.snapshot)
	) {
		const { stateChunks, streams, segments } = value.snapshot;
		return [...stateChunks.values()].flatMap((digest) =>
			streams.has(digest)
				? [digest, ...streams.get(digest)!]
				: (segments?.get(digest) ?? [digest]),
		);
	}
	if (
		value?.formatVersion === 4 &&
		isSegmentedCheckpointManifest(value.snapshot)
	) {
		const { stateChunks, segments } = value.snapshot;
		return [...stateChunks.values()].flatMap(
			(digest) => segments.get(digest) ?? [digest],
		);
	}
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
		...(manifest.pendingSinkCommitBatches?.length && {
			pendingSinkCommitBatches: manifest.pendingSinkCommitBatches,
		}),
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
		validPendingCommitBatches(
			manifest.pendingSinkCommitBatches,
			manifest.checkpointId,
		) &&
		(manifest.workerGroupWorkerCount === undefined ||
			(Number.isSafeInteger(manifest.workerGroupWorkerCount) &&
				manifest.workerGroupWorkerCount > 1))
	);
}

function isSegmentedCheckpointManifest(
	value: unknown,
): value is SegmentedCheckpointManifest {
	if (!isChunkedCheckpointManifest(value)) return false;
	const manifest = value as Partial<SegmentedCheckpointManifest>;
	if (!(manifest.segments instanceof Map)) return false;
	const roots = new Set(value.stateChunks.values());
	return [...manifest.segments].every(
		([digest, parts]) =>
			roots.has(digest) &&
			Array.isArray(parts) &&
			parts.length > 0 &&
			parts.every(
				(part) => typeof part === "string" && /^[a-f0-9]{64}$/u.test(part),
			),
	);
}

function isStreamedCheckpointManifest(
	value: unknown,
): value is StreamedCheckpointManifest {
	if (!isChunkedCheckpointManifest(value)) return false;
	const manifest = value as Partial<StreamedCheckpointManifest>;
	if (!(manifest.streams instanceof Map)) return false;
	const roots = new Set(value.stateChunks.values());
	const validDigest = (digest: unknown) =>
		typeof digest === "string" && /^[a-f0-9]{64}$/u.test(digest);
	if (
		![...manifest.streams].every(
			([root, parts]) =>
				roots.has(root) && Array.isArray(parts) && parts.every(validDigest),
		)
	)
		return false;
	return (
		manifest.segments === undefined ||
		(isSegmentedCheckpointManifest({ ...value, segments: manifest.segments }) &&
			[...manifest.segments.keys()].every(
				(root) => !manifest.streams!.has(root),
			))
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
		validPendingCommitBatches(
			snapshot.pendingSinkCommitBatches,
			snapshot.checkpointId,
		) &&
		(snapshot.workerGroupWorkerCount === undefined ||
			(Number.isSafeInteger(snapshot.workerGroupWorkerCount) &&
				snapshot.workerGroupWorkerCount > 1))
	);
}

function validPendingCommitBatches(
	value: unknown,
	checkpointId: bigint,
): boolean {
	if (value === undefined) return true;
	if (!Array.isArray(value)) return false;
	let previous = 0n;
	for (const batch of value) {
		if (
			!batch ||
			typeof batch !== "object" ||
			typeof batch.checkpointId !== "bigint" ||
			batch.checkpointId <= previous ||
			batch.checkpointId >= checkpointId ||
			!(batch.commits instanceof Map) ||
			batch.commits.size === 0 ||
			![...batch.commits.keys()].every(
				(key) => Number.isSafeInteger(key) && key >= 0,
			)
		)
			return false;
		previous = batch.checkpointId;
	}
	return true;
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
