import { createHash } from "node:crypto";
import { readdir, rm, stat } from "node:fs/promises";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import {
	type CheckpointDescriptor,
	type CheckpointPhase,
	compareCheckpointPosition,
	InvalidCheckpointFileError,
	materializeCheckpoint,
	readCheckpointFile,
	readReferencedChunkDigests,
	type StoredCheckpointFile,
	verifyCheckpoint,
	type VerifiedChunks,
} from "./checkpoint-file-format.js";
import { isMissingFile, syncDirectory } from "./checkpoint-file-io.js";
import type { StreamCheckpointSnapshot } from "./checkpoint-storage.js";

const generationFilePattern = /^(\d+)-(prepared|complete)\.bin$/u;
const manifestInspectionLimitBytes = 1_048_576n;

export interface CheckpointPaths {
	readonly path: string;
	readonly historyDirectory: string;
	readonly chunkDirectory: string;
	readonly backupPath: string;
}

export function checkpointPaths(path: string): CheckpointPaths {
	return {
		path,
		historyDirectory: `${path}.history`,
		chunkDirectory: `${path}.chunks`,
		backupPath: `${path}.previous`,
	};
}

export interface SelectedCheckpoint {
	readonly snapshot: StreamCheckpointSnapshot;
	readonly file: StoredCheckpointFile;
}

interface CorruptGeneration {
	readonly checkpointId: bigint;
	readonly phase: CheckpointPhase;
	readonly error: unknown;
}

/**
 * Loads the newest stored checkpoint. Copies are compared by their state
 * digests, and only the selected copy's state is read. A copy of the newest
 * checkpoint that fails validation falls back to another copy of the same
 * checkpoint, never to an older checkpoint: sinks may already have committed
 * the newer checkpoint's output.
 */
export async function selectStoredCheckpoint(
	paths: CheckpointPaths,
	jobName: string,
	chunks: VerifiedChunks,
	stateKeys?: ReadonlySet<string>,
): Promise<SelectedCheckpoint | undefined> {
	const selected = await selectCheckpointCopy(
		paths,
		jobName,
		chunks,
		async (file) => {
			// A partial read must still reject damage in the rest of the checkpoint.
			if (stateKeys) await verifyCheckpoint(file, paths.chunkDirectory, chunks);
			return materializeCheckpoint(
				file,
				paths.chunkDirectory,
				chunks,
				stateKeys,
			);
		},
	);
	return selected
		? { snapshot: selected.value, file: selected.file }
		: undefined;
}

/** Selects a valid checkpoint without loading its streamed values. */
export async function selectVerifiedCheckpointFile(
	paths: CheckpointPaths,
	jobName: string,
	chunks: VerifiedChunks,
): Promise<StoredCheckpointFile | undefined> {
	const selected = await selectCheckpointCopy(paths, jobName, chunks, (file) =>
		verifyCheckpoint(file, paths.chunkDirectory, chunks),
	);
	return selected?.file;
}

async function selectCheckpointCopy<T>(
	paths: CheckpointPaths,
	jobName: string,
	chunks: VerifiedChunks,
	read: (file: StoredCheckpointFile) => Promise<T>,
): Promise<
	{ readonly value: T; readonly file: StoredCheckpointFile } | undefined
> {
	const { files, corrupt } = await readHistoryGenerations(paths, jobName);
	const legacy = new LegacyCheckpointCopies(paths, jobName);
	const candidates = [...files];
	const legacyCopy = await legacy.next();
	if (legacyCopy) candidates.push(legacyCopy);
	await assertConsistentGenerations(candidates, jobName, paths, chunks);
	while (candidates.length > 0) {
		const top = candidates.reduce((newest, file) =>
			compareCheckpointPosition(file.descriptor, newest.descriptor) > 0
				? file
				: newest,
		).descriptor;
		const newer = corrupt.find(
			(generation) => compareCheckpointPosition(generation, top) > 0,
		);
		if (newer) throw new InvalidCheckpointFileError(jobName, newer.error);
		for (const file of candidates.filter(
			(candidate) => compareCheckpointPosition(candidate.descriptor, top) === 0,
		)) {
			try {
				return { value: await read(file), file };
			} catch (error) {
				if (!(error instanceof InvalidCheckpointFileError)) throw error;
				candidates.splice(candidates.indexOf(file), 1);
				if (file === legacyCopy) {
					legacy.fail(error);
					const backup = await legacy.next();
					if (backup) candidates.push(backup);
				} else {
					corrupt.push({
						checkpointId: top.checkpointId,
						phase: top.phase,
						error,
					});
				}
			}
		}
	}
	const legacyError = legacy.error();
	if (legacyError && corrupt.length > 0) {
		throw new InvalidCheckpointFileError(
			jobName,
			new AggregateError(
				[legacyError, ...corrupt.map(({ error }) => error)],
				`Checkpoint files for job ${jobName} are invalid`,
			),
		);
	}
	if (legacyError) throw legacyError;
	if (corrupt.length > 0) {
		throw new InvalidCheckpointFileError(jobName, corrupt[0]!.error);
	}
	return undefined;
}

async function readHistoryGenerations(
	paths: CheckpointPaths,
	jobName: string,
): Promise<{ files: StoredCheckpointFile[]; corrupt: CorruptGeneration[] }> {
	let filenames: string[];
	try {
		filenames = await readdir(paths.historyDirectory);
	} catch (error) {
		if (isMissingFile(error)) return { files: [], corrupt: [] };
		throw error;
	}
	const files: StoredCheckpointFile[] = [];
	const corrupt: CorruptGeneration[] = [];
	for (const filename of filenames) {
		const match = generationFilePattern.exec(filename);
		if (!match) continue;
		const checkpointId = BigInt(match[1]!);
		const phase = match[2] as CheckpointPhase;
		try {
			const file = await readCheckpointFile(
				join(paths.historyDirectory, filename),
				jobName,
			);
			if (
				file.descriptor.checkpointId !== checkpointId ||
				file.descriptor.phase !== phase
			) {
				throw new InvalidCheckpointFileError(jobName);
			}
			files.push(file);
		} catch (error) {
			if (isMissingFile(error)) continue;
			if (!(error instanceof InvalidCheckpointFileError)) throw error;
			corrupt.push({ checkpointId, phase, error });
		}
	}
	return { files, corrupt };
}

/**
 * The primary checkpoint file and its backup, which older releases read.
 * The backup is only consulted when the primary is missing or invalid.
 */
class LegacyCheckpointCopies {
	private readonly pending: Array<"primary" | "backup"> = ["primary", "backup"];
	private current: "primary" | "backup" = "primary";
	private readonly errors = new Map<"primary" | "backup", unknown>();

	constructor(
		private readonly paths: CheckpointPaths,
		private readonly jobName: string,
	) {}

	async next(): Promise<StoredCheckpointFile | undefined> {
		for (let copy = this.pending.shift(); copy; copy = this.pending.shift()) {
			this.current = copy;
			try {
				return await readCheckpointFile(
					copy === "primary" ? this.paths.path : this.paths.backupPath,
					this.jobName,
				);
			} catch (error) {
				if (isMissingFile(error)) continue;
				if (!(error instanceof InvalidCheckpointFileError)) throw error;
				this.errors.set(copy, error);
			}
		}
		return undefined;
	}

	/** Records that the copy returned last failed to load. */
	fail(error: unknown): void {
		this.errors.set(this.current, error);
	}

	error(): unknown {
		const primary = this.errors.get("primary");
		const backup = this.errors.get("backup");
		if (primary && backup) {
			return new InvalidCheckpointFileError(
				this.jobName,
				new AggregateError(
					[primary, backup],
					`Checkpoint and backup files for job ${this.jobName} are invalid`,
				),
			);
		}
		return primary ?? backup;
	}
}

/**
 * Rejects stored copies of one checkpoint that disagree. Copies with equal
 * state digests agree; otherwise their state is loaded and compared, which
 * tolerates copies whose values serialize differently.
 */
async function assertConsistentGenerations(
	files: readonly StoredCheckpointFile[],
	jobName: string,
	paths: CheckpointPaths,
	chunks: VerifiedChunks,
): Promise<void> {
	for (const [index, left] of files.entries()) {
		for (const right of files.slice(index + 1)) {
			if (
				left.descriptor.checkpointId !== right.descriptor.checkpointId ||
				generationsAgree(left.descriptor, right.descriptor, digestsEqual)
			) {
				continue;
			}
			let snapshots: StreamCheckpointSnapshot[];
			try {
				snapshots = [
					await materializeCheckpoint(left, paths.chunkDirectory, chunks),
					await materializeCheckpoint(right, paths.chunkDirectory, chunks),
				];
			} catch (error) {
				// Invalid copies are skipped while selecting a checkpoint.
				if (error instanceof InvalidCheckpointFileError) continue;
				throw error;
			}
			const [leftSnapshot, rightSnapshot] = snapshots;
			if (
				!generationsAgree(
					{ ...leftSnapshot!, phase: left.descriptor.phase },
					{ ...rightSnapshot!, phase: right.descriptor.phase },
					isDeepStrictEqual,
				)
			) {
				throw new Error(
					`Checkpoint ${left.descriptor.checkpointId} has conflicting stored generations for job ${jobName}`,
				);
			}
		}
	}
}

interface ComparableCheckpoint<T> {
	readonly graphSignature: string;
	readonly phase: CheckpointPhase;
	readonly states: ReadonlyMap<string, T>;
	readonly pendingSinkCommits: ReadonlyMap<number, unknown>;
	readonly pendingSinkCommitBatches?: StreamCheckpointSnapshot["pendingSinkCommitBatches"];
}

type StatesEqual<T> = (
	left: ReadonlyMap<string, T>,
	right: ReadonlyMap<string, T>,
) => boolean;

function generationsAgree<T>(
	left: ComparableCheckpoint<T> | CheckpointDescriptor,
	right: ComparableCheckpoint<T> | CheckpointDescriptor,
	statesEqual: StatesEqual<T>,
): boolean {
	const [leftCheckpoint, rightCheckpoint] = [left, right].map(comparable<T>);
	if (leftCheckpoint!.phase !== rightCheckpoint!.phase) {
		const [prepared, completed] =
			leftCheckpoint!.phase === "prepared"
				? [leftCheckpoint!, rightCheckpoint!]
				: [rightCheckpoint!, leftCheckpoint!];
		return isValidPreparedCompletion(prepared, completed, statesEqual);
	}
	return (
		leftCheckpoint!.graphSignature === rightCheckpoint!.graphSignature &&
		statesEqual(leftCheckpoint!.states, rightCheckpoint!.states) &&
		isDeepStrictEqual(
			leftCheckpoint!.pendingSinkCommits,
			rightCheckpoint!.pendingSinkCommits,
		) &&
		isDeepStrictEqual(
			leftCheckpoint!.pendingSinkCommitBatches ?? [],
			rightCheckpoint!.pendingSinkCommitBatches ?? [],
		)
	);
}

function comparable<T>(
	checkpoint: ComparableCheckpoint<T> | CheckpointDescriptor,
): ComparableCheckpoint<T> {
	return "stateDigests" in checkpoint
		? {
				...checkpoint,
				states: checkpoint.stateDigests as ReadonlyMap<string, T>,
			}
		: checkpoint;
}

export function digestsEqual<T>(
	left: ReadonlyMap<string, T>,
	right: ReadonlyMap<string, T>,
): boolean {
	if (left.size !== right.size) return false;
	for (const [key, digest] of left) {
		if (right.get(key) !== digest) return false;
	}
	return true;
}

const legacyKeyedGraphSignaturePattern = /^v[78]:/u;

/**
 * A completed checkpoint may only change sink state: source and operator
 * state must match the prepared checkpoint. A prepared checkpoint written by
 * a release with legacy keyed-state partitioning (graph signatures v7 and v8)
 * is migrated before recovery completes it, which re-keys and repartitions
 * operator state under the new signature, so only the operators are compared.
 */
export function isValidPreparedCompletion<T>(
	prepared: Pick<ComparableCheckpoint<T>, "graphSignature" | "states">,
	completed: Pick<ComparableCheckpoint<T>, "graphSignature" | "states">,
	statesEqual: StatesEqual<T>,
): boolean {
	if (prepared.graphSignature !== completed.graphSignature) {
		if (
			!legacyKeyedGraphSignaturePattern.test(prepared.graphSignature) ||
			legacyKeyedGraphSignaturePattern.test(completed.graphSignature)
		) {
			return false;
		}
		const preparedOperators = new Set(
			[...graphStates(prepared.states).keys()].map(graphStateOwner),
		);
		for (const key of graphStates(completed.states).keys()) {
			if (!preparedOperators.has(graphStateOwner(key))) return false;
		}
	} else if (
		!statesEqual(graphStates(prepared.states), graphStates(completed.states))
	) {
		return false;
	}
	for (const key of prepared.states.keys()) {
		if (!isGraphStateKey(key) && !completed.states.has(key)) {
			return false;
		}
	}
	return true;
}

function isGraphStateKey(key: string): boolean {
	return key.startsWith("source:") || key.startsWith("operator:");
}

/** `operator:4:1` belongs to `operator:4`. */
function graphStateOwner(key: string): string {
	return key.split(":", 2).join(":");
}

function graphStates<T>(states: ReadonlyMap<string, T>): Map<string, T> {
	return new Map([...states].filter(([key]) => isGraphStateKey(key)));
}

/**
 * Rejects a save that would move the stored checkpoint backwards or change a
 * checkpoint that is already stored. State is compared by digest first and
 * only loaded when the digests differ.
 */
export async function assertCheckpointProgress(
	previous: CheckpointDescriptor | undefined,
	next: CheckpointDescriptor,
	nextSnapshot: () => Promise<StreamCheckpointSnapshot>,
	loadPrevious: () => Promise<StreamCheckpointSnapshot | undefined>,
): Promise<void> {
	if (!previous) return;
	const { checkpointId } = next;
	if (checkpointId < previous.checkpointId) {
		throw new Error(
			`Checkpoint ${checkpointId} cannot replace newer checkpoint ` +
				`${previous.checkpointId}`,
		);
	}
	if (checkpointId !== previous.checkpointId) return;
	if (previous.phase === "complete" && next.phase === "prepared") {
		throw new Error(
			`Completed checkpoint ${checkpointId} cannot be replaced by a prepared checkpoint`,
		);
	}
	const conflict = new Error(
		`Checkpoint ${checkpointId} has conflicting state`,
	);
	if (previous.phase === "prepared" && next.phase === "complete") {
		if (generationsAgree(previous, next, digestsEqual)) return;
		const stored = await loadPrevious();
		if (
			stored &&
			isValidPreparedCompletion(stored, await nextSnapshot(), isDeepStrictEqual)
		) {
			return;
		}
		throw conflict;
	}
	if (previous.graphSignature !== next.graphSignature) throw conflict;
	if (!digestsEqual(previous.stateDigests, next.stateDigests)) {
		const stored = await loadPrevious();
		if (
			!stored ||
			!isDeepStrictEqual(stored.states, (await nextSnapshot()).states)
		) {
			throw conflict;
		}
	}
	if (
		previous.phase === "prepared" &&
		(!isDeepStrictEqual(previous.pendingSinkCommits, next.pendingSinkCommits) ||
			!isDeepStrictEqual(
				previous.pendingSinkCommitBatches ?? [],
				next.pendingSinkCommitBatches ?? [],
			))
	) {
		throw new Error(
			`Prepared checkpoint ${checkpointId} has conflicting state`,
		);
	}
}

/** Keeps the generations of the two newest checkpoints and the latest one. */
export async function pruneCheckpointHistory(
	directory: string,
	latestCheckpointId: bigint,
): Promise<void> {
	const generations = (await readdir(directory)).flatMap((filename) => {
		const match = generationFilePattern.exec(filename);
		return match ? [{ filename, checkpointId: BigInt(match[1]!) }] : [];
	});
	const retainedIds = new Set(
		[...new Set(generations.map(({ checkpointId }) => checkpointId))]
			.sort((left, right) => (left < right ? 1 : left > right ? -1 : 0))
			.slice(0, 2),
	);
	retainedIds.add(latestCheckpointId);
	for (const { filename, checkpointId } of generations) {
		if (!retainedIds.has(checkpointId)) {
			await rm(join(directory, filename), { force: true });
		}
	}
	await syncDirectory(directory);
}

/** Paths of every checkpoint file that can reference state chunks. */
export async function checkpointManifestPaths(
	paths: CheckpointPaths,
): Promise<string[]> {
	const manifestPaths = [paths.path, paths.backupPath];
	try {
		const historyFiles = (await readdir(paths.historyDirectory))
			.filter((filename) => generationFilePattern.test(filename))
			.sort();
		manifestPaths.push(
			...historyFiles.map((filename) => join(paths.historyDirectory, filename)),
		);
	} catch (error) {
		if (!isMissingFile(error)) throw error;
	}
	return manifestPaths;
}

/**
 * Identifies the stored checkpoint files and the chunks they reference by
 * file metadata, so a process can tell whether another writer changed them.
 */
export async function checkpointFingerprint(
	paths: CheckpointPaths,
): Promise<string> {
	const hash = createHash("sha256");
	try {
		const directoryStats = await stat(paths.historyDirectory, {
			bigint: true,
		});
		hash.update(
			`history:${directoryStats.dev}:${directoryStats.ino}:${directoryStats.mtimeNs}:${directoryStats.ctimeNs}`,
		);
	} catch (error) {
		if (!isMissingFile(error)) throw error;
		hash.update("history:missing");
	}
	const chunkPaths = new Set<string>();
	for (const manifestPath of await checkpointManifestPaths(paths)) {
		hash.update(manifestPath);
		const size = await updateWithFileIdentity(hash, manifestPath);
		// Older formats store state inline, so only compact manifests are read.
		if (size === undefined || size > manifestInspectionLimitBytes) continue;
		for (const digest of await readReferencedChunkDigests(manifestPath)) {
			chunkPaths.add(join(paths.chunkDirectory, `${digest}.bin`));
		}
	}
	for (const chunkPath of [...chunkPaths].sort()) {
		hash.update(chunkPath);
		await updateWithFileIdentity(hash, chunkPath);
	}
	return hash.digest("hex");
}

async function updateWithFileIdentity(
	hash: ReturnType<typeof createHash>,
	path: string,
): Promise<bigint | undefined> {
	try {
		const fileStats = await stat(path, { bigint: true });
		hash.update(
			`${fileStats.dev}:${fileStats.ino}:${fileStats.size}:${fileStats.mtimeNs}:${fileStats.ctimeNs}`,
		);
		return fileStats.size;
	} catch (error) {
		if (!isMissingFile(error)) throw error;
		hash.update("missing");
		return undefined;
	}
}
