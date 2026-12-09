import { createHash } from "node:crypto";
import { open, readdir, rm, stat } from "node:fs/promises";
import { join } from "node:path";

export async function closeFileHandleQuietly(handle: {
	close(): Promise<void>;
}): Promise<void> {
	try {
		await handle.close();
	} catch {
		// Preserve the write or sync error that triggered cleanup.
	}
}

/** Errors from opening or syncing a directory that do not affect file data. */
const unsupportedDirectorySyncCodes = new Set([
	"EISDIR",
	"EPERM",
	"EACCES",
	"EINVAL",
]);

/**
 * Flushes directory entries (renames and links) to disk. Windows cannot open
 * a directory as a file, so the sync is skipped there; filesystems that refuse
 * a directory handle are tolerated the same way.
 */
export async function syncDirectory(
	directory: string,
	platform: NodeJS.Platform = process.platform,
): Promise<void> {
	if (platform === "win32") return;
	let handle: Awaited<ReturnType<typeof open>> | undefined;
	try {
		handle = await open(directory, "r");
		await handle.sync();
	} catch (error) {
		if (!isUnsupportedDirectorySync(error)) throw error;
	} finally {
		if (handle) await closeFileHandleQuietly(handle);
	}
}

function isUnsupportedDirectorySync(error: unknown): boolean {
	return unsupportedDirectorySyncCodes.has(
		(error as NodeJS.ErrnoException).code ?? "",
	);
}

/** Writes bytes to a new file and flushes them before returning. */
export async function writeNewFileDurably(
	path: string,
	bytes: Uint8Array | string,
): Promise<void> {
	const handle = await open(path, "wx", 0o600);
	try {
		await handle.writeFile(bytes);
		await handle.sync();
	} finally {
		await closeFileHandleQuietly(handle);
	}
}

export function contentDigest(bytes: Uint8Array | string): string {
	return createHash("sha256").update(bytes).digest("hex");
}

export function isMissingFile(error: unknown): boolean {
	return (error as NodeJS.ErrnoException | undefined)?.code === "ENOENT";
}

export function isAlreadyExists(error: unknown): boolean {
	return (error as NodeJS.ErrnoException | undefined)?.code === "EEXIST";
}

/** Matches the random suffix of temporary and tombstone files. */
export const temporaryFileSuffix =
	"\\.[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\.(?:tmp|stale)";

/**
 * Removes leftovers of interrupted writes: files in `directory` whose names
 * match `pattern` and that were last modified more than `maxAgeMs` ago. Live
 * writers finish within that age, so their files are never removed. Cleanup
 * is best effort and never fails the caller.
 */
export async function removeStaleTemporaryFiles(
	directory: string,
	pattern: RegExp,
	maxAgeMs: number,
	now = Date.now(),
): Promise<number> {
	let filenames: string[];
	try {
		filenames = await readdir(directory);
	} catch {
		// A missing or unreadable directory has nothing to clean.
		return 0;
	}
	const paths = filenames
		.filter((filename) => pattern.test(filename))
		.map((filename) => join(directory, filename));
	// Another cleaner may remove a file first, so a failed stat is skipped.
	const stats = await Promise.allSettled(paths.map((path) => stat(path)));
	let removed = 0;
	for (const [index, result] of stats.entries()) {
		if (result.status === "rejected" || now - result.value.mtimeMs <= maxAgeMs)
			continue;
		await rm(paths[index]!, { force: true });
		removed += 1;
	}
	return removed;
}
