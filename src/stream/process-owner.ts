import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { link, readFile, rename, rm } from "node:fs/promises";
import { hostname } from "node:os";
import { dirname } from "node:path";
import {
	isAlreadyExists,
	isMissingFile,
	syncDirectory,
	writeNewFileDurably,
} from "./checkpoint-file-io.js";

/** Contents of a lock or owner file. */
export interface ProcessOwner {
	readonly pid: number;
	/** Host name of the machine that wrote the file; older files lack it. */
	readonly host?: string;
	/** Exact process start (`linux:<ticks since boot>`) where the OS reports it. */
	readonly processStart?: string;
	/** Approximate process start in epoch milliseconds. */
	readonly processStartTime?: number;
	/** Unique per owner file, so a replaced file never matches an old read. */
	readonly token?: string;
}

interface ProcessIdentity {
	readonly pid: number;
	readonly processStart: string | undefined;
	readonly processStartTime: number;
}

/**
 * Start times measured in different module instances or threads differ by a
 * few milliseconds; a restarted process that reuses the PID starts later.
 */
const approximateStartToleranceMs = 1_000;
const processIdentityKey = Symbol.for("flink-typescript.process-identity");

/**
 * Returns this process's identity. It is computed once per process (shared
 * through a global symbol by every copy of this module), so owner files
 * written by one module instance are recognized by another.
 */
export function currentProcessIdentity(): ProcessIdentity {
	const holder = globalThis as { [processIdentityKey]?: ProcessIdentity };
	const cached = holder[processIdentityKey];
	if (cached?.pid === process.pid) return cached;
	const ticks = processStartTicks(process.pid);
	const identity: ProcessIdentity = {
		pid: process.pid,
		processStart: ticks === undefined ? undefined : `linux:${ticks}`,
		processStartTime: Math.round(Date.now() - process.uptime() * 1_000),
	};
	holder[processIdentityKey] = identity;
	return identity;
}

/** Reads the start time of a process from procfs, where available. */
function processStartTicks(pid: number): string | undefined {
	let stat: string;
	try {
		stat = readFileSync(`/proc/${pid}/stat`, "utf8");
	} catch {
		return undefined;
	}
	// The command name can contain spaces, so fields are counted after it.
	// starttime is field 22 overall and the 20th field after the name.
	return stat
		.slice(stat.lastIndexOf(")") + 2)
		.split(" ")[19]
		?.match(/^\d+$/u)?.[0];
}

export function ownerFileContents(): string {
	const identity = currentProcessIdentity();
	return JSON.stringify({
		pid: identity.pid,
		host: hostname(),
		...(identity.processStart !== undefined && {
			processStart: identity.processStart,
		}),
		processStartTime: identity.processStartTime,
		token: randomUUID(),
	});
}

export function parseProcessOwner(contents: string): ProcessOwner {
	try {
		const value: unknown = JSON.parse(contents);
		if (value && typeof value === "object" && "pid" in value) {
			const owner = value as Record<string, unknown>;
			if (typeof owner.pid === "number") {
				return {
					pid: owner.pid,
					...(typeof owner.host === "string" && { host: owner.host }),
					...(typeof owner.processStart === "string" && {
						processStart: owner.processStart,
					}),
					...(typeof owner.processStartTime === "number" && {
						processStartTime: owner.processStartTime,
					}),
				};
			}
		}
	} catch {
		// Older lock files contain the PID as plain text.
	}
	return { pid: Number(contents) };
}

/**
 * Reports whether the process that wrote an owner file still runs. A reused
 * PID is detected from the recorded start time; without one, a live PID is
 * assumed to be the owner.
 *
 * An owner on another host is always reported alive: a PID says nothing
 * about processes elsewhere, so only an operator can tell that such an
 * owner has stopped. Files without a host are judged as local.
 */
export function isOwnerProcessAlive(owner: ProcessOwner): boolean {
	if (!Number.isSafeInteger(owner.pid) || owner.pid < 1) return false;
	if (owner.host !== undefined && owner.host !== hostname()) return true;
	const self = currentProcessIdentity();
	if (owner.pid === self.pid) return isSameProcessRun(owner, self);
	if (!isProcessAlive(owner.pid)) return false;
	if (owner.processStart === undefined) return true;
	const ticks = processStartTicks(owner.pid);
	return ticks === undefined || owner.processStart === `linux:${ticks}`;
}

function isSameProcessRun(owner: ProcessOwner, self: ProcessIdentity): boolean {
	if (owner.processStart !== undefined && self.processStart !== undefined) {
		return owner.processStart === self.processStart;
	}
	if (owner.processStartTime !== undefined) {
		return (
			Math.abs(owner.processStartTime - self.processStartTime) <=
			approximateStartToleranceMs
		);
	}
	return true;
}

function isProcessAlive(pid: number): boolean {
	try {
		process.kill(pid, 0);
		return true;
	} catch (error) {
		return (error as NodeJS.ErrnoException).code === "EPERM";
	}
}

/**
 * Atomically creates an owner file at `path`. Returns its contents, or
 * undefined when another owner already holds the path.
 */
export async function createOwnerFileIfMissing(
	path: string,
): Promise<string | undefined> {
	const contents = ownerFileContents();
	const temporaryPath = `${path}.${randomUUID()}.tmp`;
	try {
		await writeNewFileDurably(temporaryPath, contents);
		try {
			await link(temporaryPath, path);
		} catch (error) {
			if (isAlreadyExists(error)) return undefined;
			throw error;
		}
		await syncDirectory(dirname(path));
		return contents;
	} finally {
		await rm(temporaryPath, { force: true });
	}
}

export async function ownerFileExists(path: string): Promise<boolean> {
	try {
		await readFile(path, "utf8");
		return true;
	} catch (error) {
		if (isMissingFile(error)) return false;
		throw error;
	}
}

/**
 * Removes an owner file whose process has exited. Returns true when the file
 * is gone afterwards because of this call.
 */
export function removeStaleOwnerFile(path: string): Promise<boolean> {
	return removeOwnerFileIf(
		path,
		(contents) => !isOwnerProcessAlive(parseProcessOwner(contents)),
	);
}

/** Removes an owner file only if it still holds the given contents. */
export async function releaseOwnerFile(
	path: string,
	contents: string,
): Promise<void> {
	if (await removeOwnerFileIf(path, (current) => current === contents)) {
		await syncDirectory(dirname(path));
	}
}

/**
 * Removes `path` if `shouldRemove` accepts its contents. The file is first
 * renamed to a unique tombstone and checked again, so a file that another
 * process replaced after the first read is restored instead of deleted.
 */
export async function removeOwnerFileIf(
	path: string,
	shouldRemove: (contents: string) => boolean,
): Promise<boolean> {
	let contents: string;
	try {
		contents = await readFile(path, "utf8");
	} catch (error) {
		if (isMissingFile(error)) return false;
		throw error;
	}
	if (!shouldRemove(contents)) return false;
	const tombstone = `${path}.${randomUUID()}.stale`;
	try {
		await rename(path, tombstone);
	} catch (error) {
		if (isMissingFile(error)) return false;
		throw error;
	}
	try {
		if ((await readFile(tombstone, "utf8")) === contents) return true;
		// A new owner replaced the file after it was judged; put it back.
		try {
			await link(tombstone, path);
		} catch (error) {
			if (!isAlreadyExists(error)) throw error;
		}
		return false;
	} finally {
		await rm(tombstone, { force: true });
	}
}
