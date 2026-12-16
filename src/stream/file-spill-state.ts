import { createHash, randomUUID } from "node:crypto";
import {
	closeSync,
	constants,
	copyFileSync,
	existsSync,
	fstatSync,
	ftruncateSync,
	linkSync,
	mkdirSync,
	openSync,
	readdirSync,
	readFileSync,
	readSync,
	renameSync,
	rmSync,
	writeFileSync,
	writeSync,
} from "node:fs";
import { join, resolve, sep } from "node:path";
import { deserialize, serialize } from "node:v8";
import type {
	KeyedStateKind,
	StateBackend,
	StateStorageScope,
	StateValueStorage,
	StateValueStorageSnapshot,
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
			const parsed = parseProcessOwner(owner);
			// The owner file can be visible before its contents are written.
			// Leave incomplete files alone while another process starts up.
			if (!Number.isSafeInteger(parsed.pid) || parsed.pid < 1) continue;
			if (!isOwnerProcessAlive(parsed)) {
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
	try {
		// Create the file exclusively, so a link at its path fails the write
		// instead of being followed.
		writeFileSync(ownerPath, ownerFileContents(), { mode: 0o600, flag: "wx" });
	} catch (error) {
		// Another store of this process claimed the directory first.
		if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
	}
}

function describeScope(scope: StateStorageScope): string {
	return (
		`job ${scope.jobName} operator ${scope.operatorId}` +
		(scope.subtaskIndex === undefined ? "" : ` subtask ${scope.subtaskIndex}`) +
		(scope.workerIndex === undefined ? "" : ` worker ${scope.workerIndex}`) +
		` store ${scope.storeName}`
	);
}

/** The built-in store serializes writes before returning. */
export function isFileStateValueStorage(
	storage: StateValueStorage | undefined,
): boolean {
	return storage instanceof FileStateValueStorage;
}

class FileStateValueStorage implements StateValueStorage {
	readonly mapState: NonNullable<StateValueStorage["mapState"]> = {
		read: (keyToken, stateName) => this.readMapState(keyToken, stateName),
		write: (keyToken, stateName, entries) =>
			this.change(keyToken, stateName, () =>
				this.writeMapState(keyToken, stateName, entries),
			),
		get: (keyToken, stateName, mapKeyToken) =>
			this.readMapEntry(keyToken, stateName, mapKeyToken),
		put: (keyToken, stateName, mapKeyToken, entry) =>
			this.change(keyToken, stateName, () =>
				this.writeMapEntry(keyToken, stateName, mapKeyToken, entry),
			),
		has: (keyToken, stateName, mapKeyToken) =>
			this.hasMapEntry(keyToken, stateName, mapKeyToken),
		delete: (keyToken, stateName, mapKeyToken) =>
			this.change(keyToken, stateName, () =>
				this.deleteMapEntry(keyToken, stateName, mapKeyToken),
			),
		size: (keyToken, stateName) => this.mapStateSize(keyToken, stateName),
		append: (keyToken, stateName, mapKeyToken, key, values) =>
			this.change(keyToken, stateName, () =>
				this.appendMapEntry(keyToken, stateName, mapKeyToken, key, values),
			),
	};

	private invalidation: string | undefined;
	private readonly snapshots = new Set<SpillSnapshot>();

	constructor(private readonly directory: string) {}

	invalidate(reason: string): void {
		this.invalidation ??= reason;
		for (const snapshot of this.snapshots) snapshot.close();
	}

	beginSnapshot(
		values: ReadonlyMap<string, ReadonlyMap<string, KeyedStateKind>>,
	): StateValueStorageSnapshot {
		if (this.invalidation !== undefined) throw new Error(this.invalidation);
		const snapshot = new SpillSnapshot(
			values,
			join(this.directory, `.snapshot-${randomUUID()}`),
			(key, name, kind, directory) =>
				this.freezeValue(key, name, kind, directory),
			(path, kind) => this.readFrozenValue(path, kind),
			(key, name, kind) => this.readSnapshot(key, name, kind),
			(key, name, frozen, kind, assertOpen, signal) =>
				this.readCooperatively(
					() =>
						frozen() ??
						(kind === "map"
							? this.mapDirectoryFor(key, name)
							: this.pathFor(key, name)),
					kind,
					assertOpen,
					signal,
				),
			(view) => this.snapshots.delete(view),
		);
		this.snapshots.add(snapshot);
		return snapshot;
	}

	/** Preserves old files for views that have yet to read them. */
	private change<T>(key: string, name: string, operation: () => T): T {
		for (const snapshot of this.snapshots) snapshot.preserve(key, name);
		return operation();
	}

	read(keyToken: string, stateName: string): unknown {
		const [value, ...appended] = readFrames(this.pathFor(keyToken, stateName));
		return withAppendedItems(value, appended, "File spill list state");
	}

	readSnapshot(
		keyToken: string,
		stateName: string,
		kind: KeyedStateKind,
	): unknown {
		if (kind === "map") return this.readMapState(keyToken, stateName, true);
		const [value, ...appended] = readFrames(
			this.pathFor(keyToken, stateName),
			true,
		);
		return withAppendedItems(value, appended, "File spill list state");
	}

	/** Reads collections in batches, following the frozen path after a live write. */
	private async readCooperatively(
		path: () => string,
		kind: KeyedStateKind,
		assertOpen: () => void,
		signal?: AbortSignal,
	): Promise<unknown> {
		let count = 0;
		let started = performance.now();
		const pause = () => {
			count++;
			if (
				count % 64 !== 0 &&
				(count % 16 !== 0 || performance.now() - started < 4)
			)
				return;
			return new Promise<void>((resolve) => setImmediate(resolve)).then(() => {
				assertOpen();
				signal?.throwIfAborted();
				started = performance.now();
			});
		};
		assertOpen();
		signal?.throwIfAborted();
		if (kind !== "map")
			return readStateFramesCooperatively(path(), false, pause);
		const directory = path();
		const entries = new Map<
			string,
			{ readonly key: unknown; readonly value: unknown }
		>();
		if (!existsSync(directory)) return entries;
		const files = readdirSync(directory).filter((file) =>
			file.endsWith(".bin"),
		);
		const stored: StoredMapStateEntry[] = [];
		for (const file of files) {
			assertOpen();
			signal?.throwIfAborted();
			const entry = await readStateFramesCooperatively(
				join(path(), file),
				true,
				pause,
			);
			if (
				!isStoredMapStateEntry(entry) ||
				file !== this.mapEntryFilename(entry.mapKeyToken)
			)
				throw new Error("File spill MapState entry has an invalid key token");
			stored.push(entry);
			const wait = pause();
			if (wait) await wait;
		}
		stored.sort((left, right) => left.order - right.order);
		for (const [index, entry] of stored.entries()) {
			if (index > 0 && stored[index - 1]!.order === entry.order)
				throw new Error("File spill MapState entry order is duplicated");
			entries.set(entry.mapKeyToken, entry.entry);
		}
		return entries;
	}

	/** Links the current files into a snapshot directory before a write. */
	private freezeValue(
		key: string,
		name: string,
		kind: KeyedStateKind,
		directory: string,
	): string {
		const source = this.pathFor(key, name);
		const destination = join(
			directory,
			stateScopeDigest(`${key}\u0000${name}`),
		);
		mkdirSync(directory, { recursive: true, mode: 0o700 });
		try {
			if (kind === "map") {
				mkdirSync(destination, { mode: 0o700 });
				const mapDirectory = this.mapDirectoryFor(key, name);
				if (existsSync(mapDirectory)) {
					for (const file of readdirSync(mapDirectory)) {
						if (file.endsWith(".bin"))
							linkOrCopyStateFile(
								join(mapDirectory, file),
								join(destination, file),
							);
					}
				}
			} else linkOrCopyStateFile(source, destination);
			return destination;
		} catch (error) {
			rmSync(destination, { force: true, recursive: true });
			throw error;
		}
	}

	private readFrozenValue(path: string, kind: KeyedStateKind): unknown {
		if (kind === "map") return this.readMapDirectory(path, true);
		const [value, ...appended] = readFrames(path, true);
		return withAppendedItems(value, appended, "File spill list state");
	}

	write(keyToken: string, stateName: string, value: unknown): void {
		this.change(keyToken, stateName, () => {
			const destination = this.pathFor(keyToken, stateName);
			this.writeAtomic(destination, encodeFrame(value));
		});
	}

	append(
		keyToken: string,
		stateName: string,
		values: readonly unknown[],
	): void {
		this.change(keyToken, stateName, () => {
			const path = this.pathFor(keyToken, stateName);
			if (existsSync(path)) appendFrame(path, encodeFrame(values));
			else this.writeAtomic(path, encodeFrame(values));
		});
	}

	delete(keyToken: string, stateName: string): void {
		this.change(keyToken, stateName, () => {
			rmSync(this.pathFor(keyToken, stateName), { force: true });
			rmSync(this.mapDirectoryFor(keyToken, stateName), {
				force: true,
				recursive: true,
			});
		});
	}

	private readMapState(
		keyToken: string,
		stateName: string,
		detached = false,
	): Map<string, { readonly key: unknown; readonly value: unknown }> {
		return this.readMapDirectory(
			this.mapDirectoryFor(keyToken, stateName),
			detached,
		);
	}

	private readMapDirectory(
		directory: string,
		detached: boolean,
	): Map<string, { readonly key: unknown; readonly value: unknown }> {
		const entries = new Map<
			string,
			{ readonly key: unknown; readonly value: unknown }
		>();
		if (!existsSync(directory)) return entries;
		const storedEntries: Array<{
			readonly mapKeyToken: string;
			readonly entry: { readonly key: unknown; readonly value: unknown };
			readonly order: number;
		}> = [];
		for (const filename of readdirSync(directory)) {
			if (!filename.endsWith(".bin")) continue;
			const path = join(directory, filename);
			const stored = this.readStoredMapStateEntry(path, detached);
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
		appended?: readonly unknown[],
	): void {
		const directory = this.mapDirectoryFor(keyToken, stateName);
		mkdirSync(directory, { recursive: true, mode: 0o700 });
		const path = this.mapEntryPath(keyToken, stateName, mapKeyToken);
		const existed = existsSync(path);
		const previous = existed ? this.readMapEntryHead(path) : undefined;
		if (previous && previous.mapKeyToken !== mapKeyToken) {
			throw new Error("File spill MapState key token collision");
		}
		const metadata = existed ? undefined : this.readMapStateMetadata(directory);
		this.writeMapEntryFile(
			directory,
			mapKeyToken,
			entry,
			previous?.order ?? metadata!.nextOrder,
			appended,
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

	/**
	 * Appends to the array value of an entry. Appends read only the entry's
	 * first frame, which holds its key and an empty array once the entry has
	 * been appended to, and add a frame with the new items.
	 */
	private appendMapEntry(
		keyToken: string,
		stateName: string,
		mapKeyToken: string,
		key: unknown,
		values: readonly unknown[],
	): boolean {
		const path = this.mapEntryPath(keyToken, stateName, mapKeyToken);
		if (!existsSync(path)) {
			this.writeMapEntry(
				keyToken,
				stateName,
				mapKeyToken,
				{ key, value: [] },
				values,
			);
			return true;
		}
		const head = this.readMapEntryHead(path);
		if (head.mapKeyToken !== mapKeyToken) {
			throw new Error("File spill MapState key token collision");
		}
		const list = head.entry.value;
		if (!Array.isArray(list)) return false;
		if (list.length === 0) {
			appendFrame(path, encodeFrame(values));
			return true;
		}
		// Items in the first frame mean that the entry was written whole, as
		// one frame. Move them out of it, so that later appends read only the
		// key.
		this.writeAtomic(
			path,
			mapEntryFrames({ ...head, entry: { key: head.entry.key, value: [] } }, [
				...list,
				...values,
			]),
		);
		return true;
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
			const stored = this.readMapEntryHead(join(directory, filename));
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
		appended?: readonly unknown[],
	): void {
		const filename = this.mapEntryFilename(mapKeyToken);
		const path = join(directory, filename);
		if (existsSync(path)) {
			const previous = this.readMapEntryHead(path);
			if (previous.mapKeyToken !== mapKeyToken) {
				throw new Error("File spill MapState key token collision");
			}
		}
		this.writeAtomic(
			path,
			mapEntryFrames({ mapKeyToken, entry, order }, appended),
		);
	}

	/** Reads an entry with the items appended to its value. */
	private readStoredMapStateEntry(
		path: string,
		detached = false,
	): StoredMapStateEntry {
		const [stored, ...appended] = readFrames(path, detached);
		if (!isStoredMapStateEntry(stored)) {
			throw new Error("File spill MapState entry is invalid");
		}
		withAppendedItems(
			stored.entry.value,
			appended,
			"File spill MapState entry",
		);
		return stored;
	}

	/**
	 * Reads an entry's first frame: its key token and order, and its value
	 * without the items appended to it.
	 */
	private readMapEntryHead(path: string): StoredMapStateEntry {
		const stored = readFirstFrame(path);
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

/** Retains files changed before a checkpoint has read them. */
class SpillSnapshot implements StateValueStorageSnapshot {
	private readonly remaining: Map<string, Map<string, KeyedStateKind>>;
	private readonly saved = new Map<string, Map<string, string>>();
	private readonly reading = new Set<string>();
	private readonly observed = new Map<string, Set<string>>();
	private closed = false;

	constructor(
		values: ReadonlyMap<string, ReadonlyMap<string, KeyedStateKind>>,
		private readonly directory: string,
		private readonly freeze: (
			key: string,
			name: string,
			kind: KeyedStateKind,
			directory: string,
		) => string,
		private readonly readFrozen: (
			path: string,
			kind: KeyedStateKind,
		) => unknown,
		private readonly readCurrent: (
			key: string,
			name: string,
			kind: KeyedStateKind,
		) => unknown,
		private readonly readCooperatively: (
			key: string,
			name: string,
			frozen: () => string | undefined,
			kind: KeyedStateKind,
			assertOpen: () => void,
			signal?: AbortSignal,
		) => Promise<unknown>,
		private readonly release: (snapshot: SpillSnapshot) => void,
	) {
		this.remaining = new Map(
			[...values].map(([key, names]) => [key, new Map(names)]),
		);
	}

	preserve(key: string, name: string): void {
		const observed = this.observed.get(key);
		observed?.delete(name);
		if (observed && !observed.size) this.observed.delete(key);
		const kind = this.remaining.get(key)?.get(name);
		if (kind === undefined) return;
		let values = this.saved.get(key);
		if (values?.has(name)) return;
		if (!values) {
			values = new Map();
			this.saved.set(key, values);
		}
		values.set(name, this.freeze(key, name, kind, this.directory));
	}

	isCurrent(key: string, name: string): boolean {
		if (this.closed) throw new Error("File spill snapshot was closed");
		if (!this.remaining.get(key)?.has(name))
			throw new Error("File spill snapshot value was not requested");
		return !this.saved.get(key)?.has(name);
	}

	read(key: string, name: string, kind: KeyedStateKind): unknown {
		this.assertReadable(key, name, kind);
		const values = this.saved.get(key);
		const frozen = values?.get(name);
		const value =
			frozen === undefined
				? this.readCurrent(key, name, kind)
				: this.readFrozen(frozen, kind);
		this.finishRead(key, name);
		return value;
	}

	async readAsync(
		key: string,
		name: string,
		kind: KeyedStateKind,
		signal?: AbortSignal,
	): Promise<{ readonly value: unknown; readonly isCurrent: () => boolean }> {
		this.assertReadable(key, name, kind);
		const token = JSON.stringify([key, name]);
		this.reading.add(token);
		try {
			const value = await this.readCooperatively(
				key,
				name,
				() => this.saved.get(key)?.get(name),
				kind,
				() => this.assertOpen(),
				signal,
			);
			this.assertOpen();
			signal?.throwIfAborted();
			const current = !this.saved.get(key)?.has(name);
			this.finishRead(key, name);
			// The caller resumes in a later microtask. Track intervening writes too.
			if (current) {
				let names = this.observed.get(key);
				if (!names) {
					names = new Set();
					this.observed.set(key, names);
				}
				names.add(name);
			}
			return {
				value,
				isCurrent: () => this.observed.get(key)?.has(name) ?? false,
			};
		} finally {
			this.reading.delete(token);
		}
	}

	private assertOpen(): void {
		if (this.closed) throw new Error("File spill snapshot was closed");
	}

	private assertReadable(
		key: string,
		name: string,
		kind: KeyedStateKind,
	): void {
		this.assertOpen();
		if (this.remaining.get(key)?.get(name) !== kind)
			throw new Error("File spill snapshot value was not requested");
		if (this.reading.has(JSON.stringify([key, name])))
			throw new Error("File spill snapshot value is being read");
	}

	private finishRead(key: string, name: string): void {
		const names = this.remaining.get(key)!;
		const values = this.saved.get(key);
		const frozen = values?.get(name);
		if (frozen !== undefined) rmSync(frozen, { force: true, recursive: true });
		names.delete(name);
		values?.delete(name);
		if (!names.size) this.remaining.delete(key);
		if (values && !values.size) this.saved.delete(key);
	}

	close(): void {
		if (this.closed) return;
		this.closed = true;
		this.remaining.clear();
		this.saved.clear();
		this.reading.clear();
		this.observed.clear();
		try {
			rmSync(this.directory, { force: true, recursive: true });
		} finally {
			this.release(this);
		}
	}
}

/**
 * Bytes of the length that precedes each frame of a state file. A file holds
 * its value in the first frame, and a frame for each batch of items appended
 * to that value since, so an append writes only the new items.
 */
const frameLengthBytes = 6;

/** Links a state file when possible, otherwise copies it without loading it into the heap. */
function linkOrCopyStateFile(source: string, destination: string): void {
	try {
		linkSync(source, destination);
	} catch (error) {
		const code = (error as NodeJS.ErrnoException).code;
		if (
			!code ||
			!["EPERM", "EXDEV", "ENOTSUP", "EOPNOTSUPP", "EMLINK"].includes(code)
		)
			throw error;
		copyFileSync(
			source,
			destination,
			constants.COPYFILE_EXCL | constants.COPYFILE_FICLONE,
		);
	}
}

/** Appends must detach a linked file before changing its contents. */
function detachLinkedStateFile(path: string): void {
	const temporary = `${path}.${randomUUID()}.tmp`;
	try {
		copyFileSync(
			path,
			temporary,
			constants.COPYFILE_EXCL | constants.COPYFILE_FICLONE,
		);
		renameSync(temporary, path);
	} finally {
		rmSync(temporary, { force: true });
	}
}

function encodeFrame(value: unknown): Buffer {
	const payload = serialize(value);
	const frame = Buffer.allocUnsafe(frameLengthBytes + payload.length);
	frame.writeUIntLE(payload.length, 0, frameLengthBytes);
	payload.copy(frame, frameLengthBytes);
	return frame;
}

/** The frames of a map entry file: the entry, then any appended items. */
function mapEntryFrames(
	stored: StoredMapStateEntry,
	appended: readonly unknown[] | undefined,
): Buffer {
	const head = encodeFrame(stored);
	return appended === undefined
		? head
		: Buffer.concat([head, encodeFrame(appended)]);
}

/** Reads the value of every frame of a state file. */
function readFrames(path: string, detached = false): unknown[] {
	if (detached) return [...detachedFrames(path)];
	const bytes = readFileSync(path);
	const values: unknown[] = [];
	let offset = 0;
	do {
		if (bytes.length - offset < frameLengthBytes) throw truncatedStateFile();
		const start = offset + frameLengthBytes;
		const end = start + bytes.readUIntLE(offset, frameLengthBytes);
		if (end > bytes.length) throw truncatedStateFile();
		values.push(deserialize(bytes.subarray(start, end)));
		offset = end;
	} while (offset < bytes.length);
	return values;
}

/** Decodes one frame at a time so a snapshot need not buffer the whole file. */
function* detachedFrames(path: string): Iterable<unknown> {
	const descriptor = openSync(path, "r");
	try {
		const size = fstatSync(descriptor).size;
		const header = Buffer.allocUnsafe(frameLengthBytes);
		const window = Buffer.allocUnsafe(Math.min(size, 256 * 1024));
		let offset = 0;
		let windowStart = 0;
		let windowLength = 0;
		const read = (target: Buffer) => {
			let copied = 0;
			while (copied < target.length) {
				if (offset >= windowStart + windowLength) {
					windowStart = offset;
					windowLength = readSync(
						descriptor,
						window,
						0,
						Math.min(window.length, size - offset),
						offset,
					);
					if (!windowLength) throw truncatedStateFile();
				}
				const start = offset - windowStart;
				const length = Math.min(target.length - copied, windowLength - start);
				window.copy(target, copied, start, start + length);
				copied += length;
				offset += length;
			}
		};
		do {
			if (size - offset < frameLengthBytes) throw truncatedStateFile();
			read(header);
			const length = header.readUIntLE(0, frameLengthBytes);
			if (length > size - offset) throw truncatedStateFile();
			// V8 can return views of its input. Each frame gets an unpooled buffer.
			const payload = Buffer.allocUnsafeSlow(length);
			read(payload);
			yield deserialize(payload);
		} while (offset < size);
	} finally {
		closeSync(descriptor);
	}
}

/** Keeps the file open across yields, so replacements cannot change the read. */
async function readStateFramesCooperatively(
	path: string,
	mapEntry: boolean,
	pause: () => Promise<void> | undefined,
): Promise<unknown> {
	let first = true;
	let value: unknown;
	for (const frame of detachedFrames(path)) {
		if (first) {
			if (mapEntry && !isStoredMapStateEntry(frame))
				throw new Error("File spill MapState entry is invalid");
			value = frame;
			first = false;
		} else {
			const target = mapEntry
				? (value as StoredMapStateEntry).entry.value
				: value;
			withAppendedItems(
				target,
				[frame],
				mapEntry ? "File spill MapState entry" : "File spill list state",
			);
		}
		const wait = pause();
		if (wait) await wait;
	}
	return value;
}

/** Reads the value of the first frame of a state file, and nothing after it. */
function readFirstFrame(path: string): unknown {
	const descriptor = openSync(path, "r");
	try {
		const header = Buffer.alloc(frameLengthBytes);
		readExactly(descriptor, header, 0);
		const payload = Buffer.allocUnsafe(header.readUIntLE(0, frameLengthBytes));
		readExactly(descriptor, payload, frameLengthBytes);
		return deserialize(payload);
	} finally {
		closeSync(descriptor);
	}
}

function readExactly(
	descriptor: number,
	buffer: Buffer,
	position: number,
): void {
	let read = 0;
	while (read < buffer.length) {
		const count = readSync(
			descriptor,
			buffer,
			read,
			buffer.length - read,
			position + read,
		);
		if (count === 0) throw truncatedStateFile();
		read += count;
	}
}

/**
 * Appends a frame to a state file. A failed write is cut off, so that later
 * reads do not take what it left for the start of a frame.
 */
function appendFrame(path: string, frame: Buffer): void {
	const descriptor = openSync(path, "r+");
	let closed = false;
	try {
		const stats = fstatSync(descriptor);
		if (stats.nlink > 1) {
			closeSync(descriptor);
			closed = true;
			detachLinkedStateFile(path);
			appendFrame(path, frame);
			return;
		}
		const size = stats.size;
		try {
			let written = 0;
			while (written < frame.length) {
				written += writeSync(
					descriptor,
					frame,
					written,
					frame.length - written,
					size + written,
				);
			}
		} catch (error) {
			ftruncateSync(descriptor, size);
			throw error;
		}
	} finally {
		if (!closed) closeSync(descriptor);
	}
}

/**
 * Pushes the items of later frames onto the array of the first frame, in
 * place, and returns it.
 */
function withAppendedItems(
	value: unknown,
	appended: readonly unknown[],
	description: string,
): unknown {
	if (appended.length === 0) return value;
	if (!Array.isArray(value)) {
		throw new Error(
			`${description} has items appended to a value that is not an array`,
		);
	}
	for (const items of appended) {
		// A loop, not push(...items): spread arguments overflow the stack for
		// large batches.
		for (const item of items as unknown[]) value.push(item);
	}
	return value;
}

function truncatedStateFile(): Error {
	return new Error("File spill state file is truncated");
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
