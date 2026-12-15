import { randomUUID } from "node:crypto";
import { mkdir, readdir, readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import {
	createOwnerFileIfMissing,
	ownerFileExists,
	parseProcessOwner,
	releaseOwnerFile,
	removeStaleOwnerFile,
} from "./process-owner.js";

const checkpointLockWaitTimeoutMs = 60_000;

export interface CheckpointLease {
	readonly path: string;
	readonly contents: string;
}

/** Serializes saves of one checkpoint path across processes. */
export async function acquireCheckpointSaveLock(
	lockPath: string,
): Promise<CheckpointLease> {
	await mkdir(dirname(lockPath), { recursive: true, mode: 0o700 });
	const waitStartedAt = Date.now();
	while (true) {
		await removeStaleOwnerFile(lockPath);
		const contents = await createOwnerFileIfMissing(lockPath);
		if (contents !== undefined) return { path: lockPath, contents };
		if (Date.now() - waitStartedAt >= checkpointLockWaitTimeoutMs) {
			throw new Error(
				`Timed out waiting for checkpoint save lock ${lockPath}` +
					(await describeLockHolder(lockPath)),
			);
		}
		await waitForOwnerFileRelease(lockPath);
	}
}

export function releaseCheckpointLease(lease: CheckpointLease): Promise<void> {
	return releaseOwnerFile(lease.path, lease.contents);
}

/**
 * Registers a chunk writer, so chunk cleanup keeps chunks that a save wrote
 * but no manifest references yet.
 */
export async function acquireCheckpointChunkWriter(
	chunkDirectory: string,
): Promise<CheckpointLease> {
	await mkdir(chunkDirectory, { recursive: true, mode: 0o700 });
	const gcLockPath = join(chunkDirectory, ".gc-lock");
	const waitStartedAt = Date.now();
	while (true) {
		await removeStaleOwnerFile(gcLockPath);
		if (await ownerFileExists(gcLockPath)) {
			if (Date.now() - waitStartedAt >= checkpointLockWaitTimeoutMs) {
				throw new Error(
					`Timed out waiting for checkpoint chunk cleanup lock ${gcLockPath}` +
						(await describeLockHolder(gcLockPath)),
				);
			}
			await waitForOwnerFileRelease(gcLockPath);
			continue;
		}
		const markerPath = join(
			chunkDirectory,
			`.writer-${process.pid}-${randomUUID()}.lock`,
		);
		const contents = await createOwnerFileIfMissing(markerPath);
		if (contents === undefined) continue;
		const lease = { path: markerPath, contents };
		try {
			await removeStaleOwnerFile(gcLockPath);
			if (!(await ownerFileExists(gcLockPath))) return lease;
		} catch (error) {
			await releaseCheckpointLease(lease);
			throw error;
		}
		await releaseCheckpointLease(lease);
	}
}

/**
 * Takes the chunk cleanup lock when no other cleanup or chunk writer is
 * active. Returns undefined when cleanup should be skipped this time.
 */
export async function tryAcquireChunkCleanupLock(
	chunkDirectory: string,
): Promise<CheckpointLease | undefined> {
	const gcLockPath = join(chunkDirectory, ".gc-lock");
	await removeStaleOwnerFile(gcLockPath);
	const contents = await createOwnerFileIfMissing(gcLockPath);
	if (contents === undefined) return undefined;
	const lease = { path: gcLockPath, contents };
	try {
		let hasActiveWriter = false;
		for (const filename of await readdir(chunkDirectory)) {
			if (!/^\.writer-.*\.lock$/u.test(filename)) continue;
			if (!(await removeStaleOwnerFile(join(chunkDirectory, filename)))) {
				hasActiveWriter = true;
			}
		}
		if (hasActiveWriter) {
			await releaseCheckpointLease(lease);
			return undefined;
		}
		return lease;
	} catch (error) {
		await releaseCheckpointLease(lease);
		throw error;
	}
}

/**
 * Names the process holding a lock. A lock from another host is never
 * removed automatically, so the message says how to clear it.
 */
async function describeLockHolder(path: string): Promise<string> {
	let contents: string;
	try {
		contents = await readFile(path, "utf8");
	} catch {
		return "";
	}
	const { pid, host } = parseProcessOwner(contents);
	return (
		`, held by process ${pid}${host === undefined ? "" : ` on host ${host}`}; ` +
		"if that process has stopped, delete the lock file"
	);
}

async function waitForOwnerFileRelease(path: string): Promise<void> {
	if (await removeStaleOwnerFile(path)) return;
	await new Promise<void>((resolvePromise) => setTimeout(resolvePromise, 10));
}
