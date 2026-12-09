import { createHash, randomUUID } from "node:crypto";
import {
	existsSync,
	mkdirSync,
	readdirSync,
	readFileSync,
	renameSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { join, resolve, sep } from "node:path";
import { deserialize, serialize } from "node:v8";
import type {
	StateBackend,
	StateStorageScope,
	StateValueStorage,
} from "./managed-state.js";
import {
	isOwnerProcessAlive,
	ownerFileContents,
	parseProcessOwner,
} from "./process-owner.js";

/** Names the process that owns an execution directory. */
const executionOwnerFile = ".owner";

/**
 * Open stores by directory, shared by every backend in this process, so a
 * second owner of the same scope is detected even across backend instances.
 */
const openStateStores = new Map<string, FileStateValueStorage>();

interface MapStateMetadata {
	readonly size: number;
	readonly nextOrder: number;
}

interface StoredMapStateEntry {
	readonly mapKeyToken: string;
	readonly entry: { readonly key: unknown; readonly value: unknown };
	readonly order: number;
}

/** Options for {@link FileSpillStateBackend}. */
export interface FileSpillStateBackendOptions {
	/**
	 * Directory for the state files, resolved against the working directory.
	 * The backend creates it when needed.
	 */
	readonly directory: string;
}

/**
 * A state backend that keeps managed state values in local files instead of
 * the JavaScript heap. The files only back a running execution: each run
 * opens empty stores and restores state from its checkpoint, and an
 * execution's files are deleted when it ends. The backend creates its
 * directories and files with owner-only permissions, and on first use
 * removes files left by processes that have exited.
 */
export class FileSpillStateBackend implements StateBackend {
	private readonly directory: string;
	private started = false;

	/**
	 * Create a backend that stores state under `options.directory`.
	 *
	 * @throws TypeError if `options.directory` is empty.
	 */
	constructor(options: FileSpillStateBackendOptions) {
		if (!options.directory.trim()) {
			throw new TypeError("State backend directory must not be empty");
		}
		this.directory = resolve(options.directory);
	}

	/**
	 * Opens the store for one state scope. Opening a scope again (for example,
	 * when a job restarts) clears its files and invalidates the previous store:
	 * any later use of the previous store throws instead of reading or
	 * overwriting the new owner's state.
	 */
	createStateStorage(scope: StateStorageScope): StateValueStorage {
		validateStateStorageScope(scope);
		this.start();
		const executionDirectory = join(
			this.directory,
			stateScopeDigest(scope.storageExecutionId ?? scope.executionId),
		);
		const storeDirectory = join(
			executionDirectory,
			stateScopeDigest(
				JSON.stringify([
					scope.jobName,
					scope.operatorId,
					scope.subtaskIndex ?? null,
					scope.workerIndex ?? null,
					scope.storeName,
				]),
			),
		);
		openStateStores
			.get(storeDirectory)
			?.invalidate(
				`File spill state store for ${describeScope(scope)} was opened ` +
					"again; two live operators must not share one state scope",
			);
		claimExecutionDirectory(executionDirectory);
		rmSync(storeDirectory, { force: true, recursive: true });
		mkdirSync(storeDirectory, { recursive: true, mode: 0o700 });
		const storage = new FileStateValueStorage(storeDirectory);
		openStateStores.set(storeDirectory, storage);
		return storage;
	}

	/**
	 * Close every store of an execution and delete its files. The execution
	 * environment calls it when an execution ends; later use of a closed
	 * store throws.
	 */
	cleanupExecution(
		executionId: string,
		storageExecutionId = executionId,
	): void {
		const executionDirectory = join(
			this.directory,
			stateScopeDigest(storageExecutionId),
		);
		for (const [storeDirectory, storage] of openStateStores) {
			if (storeDirectory.startsWith(`${executionDirectory}${sep}`)) {
				storage.invalidate("File spill state store was closed");
				openStateStores.delete(storeDirectory);
			}
		}
		rmSync(executionDirectory, { force: true, recursive: true });
	}

	/**
	 * Removes execution directories left by processes that exited without
	 * cleaning up, such as a killed job.
	 */
	private start(): void {
		if (this.started) return;
		this.started = true;
		let entries: string[];
		try {
			entries = readdirSync(this.directory);
		} catch {
			return;
		}
		for (const entry of entries) {
			if (!/^[a-f0-9]{64}$/u.test(entry)) continue;
			const executionDirectory = join(this.directory, entry);
			let owner: string;
			try {
				owner = readFileSync(
					join(executionDirectory, executionOwnerFile),
					"utf8",
				);
			} catch {
				// A directory without an owner file may still be starting up.
				continue;
			}
			if (!isOwnerProcessAlive(parseProcessOwner(owner))) {
				rmSync(executionDirectory, { force: true, recursive: true });
			}
		}
	}
}

/** Records this process as the owner of an execution directory. */
function claimExecutionDirectory(executionDirectory: string): void {
	const ownerPath = join(executionDirectory, executionOwnerFile);
	if (existsSync(ownerPath)) return;
	mkdirSync(executionDirectory, { recursive: true, mode: 0o700 });
	writeFileSync(ownerPath, ownerFileContents(), { mode: 0o600 });
}

function describeScope(scope: StateStorageScope): string {
	return (
		`job ${scope.jobName} operator ${scope.operatorId}` +
		(scope.subtaskIndex === undefined ? "" : ` subtask ${scope.subtaskIndex}`) +
		(scope.workerIndex === undefined ? "" : ` worker ${scope.workerIndex}`) +
		` store ${scope.storeName}`
	);
}

class FileStateValueStorage implements StateValueStorage {
	readonly mapState: NonNullable<StateValueStorage["mapState"]> = {
		read: (keyToken, stateName) => this.readMapState(keyToken, stateName),
		write: (keyToken, stateName, entries) =>
			this.writeMapState(keyToken, stateName, entries),
		get: (keyToken, stateName, mapKeyToken) =>
			this.readMapEntry(keyToken, stateName, mapKeyToken),
		put: (keyToken, stateName, mapKeyToken, entry) =>
			this.writeMapEntry(keyToken, stateName, mapKeyToken, entry),
		has: (keyToken, stateName, mapKeyToken) =>
			this.hasMapEntry(keyToken, stateName, mapKeyToken),
		delete: (keyToken, stateName, mapKeyToken) =>
			this.deleteMapEntry(keyToken, stateName, mapKeyToken),
		size: (keyToken, stateName) => this.mapStateSize(keyToken, stateName),
	};

	private invalidation: string | undefined;

	constructor(private readonly directory: string) {}

	invalidate(reason: string): void {
		this.invalidation ??= reason;
	}

	read(keyToken: string, stateName: string): unknown {
		return deserialize(readFileSync(this.pathFor(keyToken, stateName)));
	}

	write(keyToken: string, stateName: string, value: unknown): void {
		const destination = this.pathFor(keyToken, stateName);
		this.writeAtomic(destination, serialize(value));
	}

	delete(keyToken: string, stateName: string): void {
		rmSync(this.pathFor(keyToken, stateName), { force: true });
		rmSync(this.mapDirectoryFor(keyToken, stateName), {
			force: true,
			recursive: true,
		});
	}

	private readMapState(
		keyToken: string,
		stateName: string,
	): Map<string, { readonly key: unknown; readonly value: unknown }> {
		const entries = new Map<
			string,
			{ readonly key: unknown; readonly value: unknown }
		>();
		const directory = this.mapDirectoryFor(keyToken, stateName);
		if (!existsSync(directory)) return entries;
		const storedEntries: Array<{
			readonly mapKeyToken: string;
			readonly entry: { readonly key: unknown; readonly value: unknown };
			readonly order: number;
		}> = [];
		for (const filename of readdirSync(directory)) {
			if (!filename.endsWith(".bin")) continue;
			const path = join(directory, filename);
			const stored = this.readStoredMapStateEntry(path);
			if (filename !== this.mapEntryFilename(stored.mapKeyToken)) {
				throw new Error("File spill MapState entry has an invalid key token");
			}
			storedEntries.push(stored);
		}
		storedEntries.sort((left, right) => left.order - right.order);
		for (let index = 0; index < storedEntries.length; index += 1) {
			const stored = storedEntries[index]!;
			if (index > 0 && storedEntries[index - 1]!.order === stored.order) {
				throw new Error("File spill MapState entry order is duplicated");
			}
			entries.set(stored.mapKeyToken, stored.entry);
		}
		return entries;
	}

	private writeMapState(
		keyToken: string,
		stateName: string,
		entries: ReadonlyMap<
			string,
			{ readonly key: unknown; readonly value: unknown }
		>,
	): void {
		const directory = this.mapDirectoryFor(keyToken, stateName);
		rmSync(directory, { force: true, recursive: true });
		if (entries.size === 0) return;
		mkdirSync(directory, { recursive: true, mode: 0o700 });
		let order = 0;
		for (const [mapKeyToken, entry] of entries) {
			this.writeMapEntryFile(directory, mapKeyToken, entry, order);
			order += 1;
		}
		this.writeMapMetadata(directory, {
			size: entries.size,
			nextOrder: entries.size,
		});
	}

	private readMapEntry(
		keyToken: string,
		stateName: string,
		mapKeyToken: string,
	): { readonly key: unknown; readonly value: unknown } | undefined {
		const path = this.mapEntryPath(keyToken, stateName, mapKeyToken);
		if (!existsSync(path)) return undefined;
		const stored = this.readStoredMapStateEntry(path);
		if (stored.mapKeyToken !== mapKeyToken) {
			throw new Error("File spill MapState entry is invalid");
		}
		return stored.entry;
	}

	private writeMapEntry(
		keyToken: string,
		stateName: string,
		mapKeyToken: string,
		entry: { readonly key: unknown; readonly value: unknown },
	): void {
		const directory = this.mapDirectoryFor(keyToken, stateName);
		mkdirSync(directory, { recursive: true, mode: 0o700 });
		const path = this.mapEntryPath(keyToken, stateName, mapKeyToken);
		const existed = existsSync(path);
		const previous = existed ? this.readStoredMapStateEntry(path) : undefined;
		if (previous && previous.mapKeyToken !== mapKeyToken) {
			throw new Error("File spill MapState key token collision");
		}
		const metadata = existed ? undefined : this.readMapStateMetadata(directory);
		this.writeMapEntryFile(
			directory,
			mapKeyToken,
			entry,
			previous?.order ?? metadata!.nextOrder,
		);
		if (!existed) {
			try {
				this.writeMapMetadata(directory, {
					size: metadata!.size + 1,
					nextOrder: metadata!.nextOrder + 1,
				});
			} catch (error) {
				rmSync(path, { force: true });
				throw error;
			}
		}
	}

	private hasMapEntry(
		keyToken: string,
		stateName: string,
		mapKeyToken: string,
	): boolean {
		return existsSync(this.mapEntryPath(keyToken, stateName, mapKeyToken));
	}

	private deleteMapEntry(
		keyToken: string,
		stateName: string,
		mapKeyToken: string,
	): boolean {
		const path = this.mapEntryPath(keyToken, stateName, mapKeyToken);
		if (!existsSync(path)) return false;
		const directory = this.mapDirectoryFor(keyToken, stateName);
		const metadata = this.readMapStateMetadata(directory);
		const previousValue = readFileSync(path);
		rmSync(path, { force: true });
		try {
			this.writeMapMetadata(directory, {
				size: Math.max(0, metadata.size - 1),
				nextOrder: metadata.nextOrder,
			});
		} catch (error) {
			this.writeAtomic(path, previousValue);
			throw error;
		}
		return true;
	}

	private mapStateSize(keyToken: string, stateName: string): number {
		const directory = this.mapDirectoryFor(keyToken, stateName);
		if (!existsSync(directory)) return 0;
		return this.readMapStateMetadata(directory).size;
	}

	private readMapStateMetadata(directory: string): MapStateMetadata {
		const metadataPath = this.mapSizePathForDirectory(directory);
		if (existsSync(metadataPath)) {
			const raw = readFileSync(metadataPath, "utf8");
			let parsed: unknown;
			try {
				parsed = JSON.parse(raw) as unknown;
			} catch {
				throw new Error("File spill MapState metadata is invalid");
			}
			if (!isMapStateMetadata(parsed)) {
				throw new Error("File spill MapState metadata is invalid");
			}
			return parsed;
		}

		let size = 0;
		let nextOrder = 0;
		for (const filename of readdirSync(directory)) {
			if (!filename.endsWith(".bin")) continue;
			const stored = this.readStoredMapStateEntry(join(directory, filename));
			size += 1;
			nextOrder = Math.max(nextOrder, stored.order + 1);
		}
		const metadata = { size, nextOrder };
		this.writeMapMetadata(directory, metadata);
		return metadata;
	}

	private writeMapMetadata(
		directory: string,
		metadata: MapStateMetadata,
	): void {
		if (
			!Number.isSafeInteger(metadata.size) ||
			metadata.size < 0 ||
			!Number.isSafeInteger(metadata.nextOrder) ||
			metadata.nextOrder < metadata.size
		) {
			throw new RangeError("File spill MapState metadata is invalid");
		}
		this.writeAtomic(
			this.mapSizePathForDirectory(directory),
			JSON.stringify(metadata),
		);
	}

	private writeMapEntryFile(
		directory: string,
		mapKeyToken: string,
		entry: { readonly key: unknown; readonly value: unknown },
		order: number,
	): void {
		const filename = this.mapEntryFilename(mapKeyToken);
		const path = join(directory, filename);
		if (existsSync(path)) {
			const previous = this.readStoredMapStateEntry(path);
			if (previous.mapKeyToken !== mapKeyToken) {
				throw new Error("File spill MapState key token collision");
			}
		}
		this.writeAtomic(path, serialize({ mapKeyToken, entry, order }));
	}

	private readStoredMapStateEntry(path: string): StoredMapStateEntry {
		const stored = deserialize(readFileSync(path)) as unknown;
		if (!isStoredMapStateEntry(stored)) {
			throw new Error("File spill MapState entry is invalid");
		}
		return stored;
	}

	private writeAtomic(path: string, value: Uint8Array | string): void {
		const temporaryPath = `${path}.${randomUUID()}.tmp`;
		try {
			writeFileSync(temporaryPath, value, { flag: "wx", mode: 0o600 });
			renameSync(temporaryPath, path);
		} finally {
			rmSync(temporaryPath, { force: true });
		}
	}

	private mapDirectoryFor(keyToken: string, stateName: string): string {
		return `${this.pathFor(keyToken, stateName)}.map`;
	}

	private mapSizePathForDirectory(directory: string): string {
		return join(directory, "_count");
	}

	private mapEntryPath(
		keyToken: string,
		stateName: string,
		mapKeyToken: string,
	): string {
		return join(
			this.mapDirectoryFor(keyToken, stateName),
			this.mapEntryFilename(mapKeyToken),
		);
	}

	private mapEntryFilename(mapKeyToken: string): string {
		return `${stateScopeDigest(mapKeyToken)}.bin`;
	}

	private pathFor(keyToken: string, stateName: string): string {
		// Every operation resolves its files here, so an invalidated store
		// cannot touch the files of the store that replaced it.
		if (this.invalidation !== undefined) throw new Error(this.invalidation);
		return join(
			this.directory,
			`${stateScopeDigest(`${keyToken}\u0000${stateName}`)}.bin`,
		);
	}
}

function stateScopeDigest(value: string): string {
	return createHash("sha256").update(value).digest("hex");
}

function isStoredMapStateEntry(value: unknown): value is StoredMapStateEntry {
	if (typeof value !== "object" || value === null) {
		return false;
	}
	const record = value as Record<string, unknown>;
	const entry = record.entry;
	return (
		typeof record.mapKeyToken === "string" &&
		Number.isSafeInteger(record.order) &&
		(record.order as number) >= 0 &&
		typeof entry === "object" &&
		entry !== null &&
		"key" in entry &&
		"value" in entry
	);
}

function isMapStateMetadata(value: unknown): value is MapStateMetadata {
	if (typeof value !== "object" || value === null) return false;
	const record = value as Record<string, unknown>;
	return (
		Number.isSafeInteger(record.size) &&
		(record.size as number) >= 0 &&
		Number.isSafeInteger(record.nextOrder) &&
		(record.nextOrder as number) >= (record.size as number)
	);
}

function validateStateStorageScope(scope: StateStorageScope): void {
	if (
		!scope.jobName.trim() ||
		!scope.executionId.trim() ||
		(!scope.storageExecutionId?.trim() &&
			scope.storageExecutionId !== undefined) ||
		!scope.storeName.trim()
	) {
		throw new TypeError("State storage scope names must not be empty");
	}
	if (!Number.isSafeInteger(scope.operatorId) || scope.operatorId < 0) {
		throw new RangeError(
			"State storage operator ID must be a non-negative integer",
		);
	}
	if (
		scope.subtaskIndex !== undefined &&
		(!Number.isSafeInteger(scope.subtaskIndex) || scope.subtaskIndex < 0)
	) {
		throw new RangeError(
			"State storage subtask index must be a non-negative integer",
		);
	}
	if (
		scope.workerIndex !== undefined &&
		(!Number.isSafeInteger(scope.workerIndex) || scope.workerIndex < 0)
	) {
		throw new RangeError(
			"State storage worker index must be a non-negative integer",
		);
	}
}
