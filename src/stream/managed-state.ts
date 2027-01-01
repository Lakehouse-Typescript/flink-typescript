import type { CheckpointStreamPlan } from "./checkpoint-pending.js";
import { decimalKey, isSqlDecimal } from "./sql-decimal.js";
import { EventLoopSlicer } from "./event-loop-slicer.js";
import {
	checkpointStateHeader,
	deferredCheckpointEntries,
} from "./checkpoint-deferred.js";
import { isFileStateValueStorage } from "./file-spill-state.js";
import {
	canCloneCheckpointBatchItem,
	cloneCheckpointState,
	isImmutableCheckpointValue,
} from "./checkpoint-values.js";
import { isDeepStrictEqual, types as utilTypes } from "node:util";
import { MetricRegistry } from "./metrics.js";
import type { MetricGroup } from "./metrics.js";
import {
	cleanExpiredStateTtl,
	isStateTtlExpired,
	isResolvedStateTtl,
	sameStateTtl,
	migrateStateTtl,
	resolveStateTtl,
	ttlListState,
	ttlMapState,
	ttlValueState,
	type ResolvedStateTtlConfig,
	type StateTtlConfig,
	type TtlValue,
} from "./state-ttl.js";
export { FileSpillStateBackend } from "./file-spill-state.js";
export type { FileSpillStateBackendOptions } from "./file-spill-state.js";

const SMALL_INTEGER_KEY_TOKENS = Array.from(
	{ length: 4_096 },
	(_, value) => `number:${value}`,
);

/** Copy flat keyed records directly. Nested data keeps structured-clone semantics. */
function cloneStateEntry<K>(key: K): K {
	if (key === null) return key;
	if (typeof key !== "object") {
		return typeof key === "function" || typeof key === "symbol"
			? cloneCheckpointState(key)
			: key;
	}
	if (utilTypes.isProxy(key)) {
		return cloneCheckpointState(key);
	}
	if (Array.isArray(key)) {
		if (Object.getPrototypeOf(key) !== Array.prototype) {
			return cloneCheckpointState(key);
		}
		const names = Object.keys(key);
		if (names.length !== key.length) return cloneCheckpointState(key);
		for (let index = 0; index < names.length; index += 1) {
			if (names[index] !== String(index)) return cloneCheckpointState(key);
		}
		const copy = new Array<unknown>(key.length);
		for (let index = 0; index < key.length; index += 1) {
			const descriptor = Object.getOwnPropertyDescriptor(key, String(index));
			if (!descriptor) continue;
			if (
				!("value" in descriptor) ||
				!isImmutableCheckpointValue(descriptor.value)
			) {
				return cloneCheckpointState(key);
			}
			copy[index] = descriptor.value;
		}
		return copy as K;
	}
	if (Object.getPrototypeOf(key) !== Object.prototype) {
		return cloneCheckpointState(key);
	}
	const copy: Record<string, unknown> = {};
	for (const name of Object.keys(key)) {
		const descriptor = Object.getOwnPropertyDescriptor(key, name);
		if (
			!descriptor ||
			!("value" in descriptor) ||
			!isImmutableCheckpointValue(descriptor.value)
		) {
			return cloneCheckpointState(key);
		}
		if (name === "__proto__") {
			Object.defineProperty(copy, name, {
				value: descriptor.value,
				enumerable: true,
				writable: true,
				configurable: true,
			});
		} else {
			copy[name] = descriptor.value;
		}
	}
	return copy as K;
}

/** The kind of a state descriptor: value, list, or map state. */
export type KeyedStateKind = "value" | "list" | "map";

/** A checkpoint-boundary view of a state value store. */
export interface StateValueStorageSnapshot {
	/** Before reading, check whether the requested value is unchanged in the live store. */
	isCurrent(keyToken: string, stateName: string): boolean;
	/** Read a detached value as it was when the view was opened. Each value is read once. */
	read(keyToken: string, stateName: string, kind: KeyedStateKind): unknown;
	/** Optionally read a large value cooperatively, reporting whether it is still current. */
	readAsync?(
		keyToken: string,
		stateName: string,
		kind: KeyedStateKind,
		signal?: AbortSignal,
	): Promise<{ readonly value: unknown; readonly isCurrent: () => boolean }>;
	/** Release the view and any values retained for it. */
	close(): void;
}

/**
 * Holds the state values of one operator subtask store outside the heap,
 * for a custom `StateBackend`. The runtime keeps the keys in memory and
 * reads and writes each value by key token and state name. Every call is
 * synchronous. The runtime may change a value it read before writing it
 * back, and it always writes after a change.
 */
export interface StateValueStorage {
	/**
	 * Open a view of the requested values at this instant. Stores implementing
	 * this must preserve the view across subsequent writes and deletions.
	 * The runtime closes the view after reading or cancellation.
	 */
	beginSnapshot?(
		values: ReadonlyMap<string, ReadonlyMap<string, KeyedStateKind>>,
	): StateValueStorageSnapshot;
	/**
	 * Read a detached value for a checkpoint. The runtime may retain and
	 * mutate the returned value without changing the stored state. Map state
	 * is returned in the same form as `mapState.read`.
	 */
	readSnapshot?(
		keyToken: string,
		stateName: string,
		kind: KeyedStateKind,
	): unknown;
	/** Returns the value last written for the key and state, or `undefined`. */
	read(keyToken: string, stateName: string): unknown;
	/** Stores the value for the key and state, replacing the previous one. */
	write(keyToken: string, stateName: string, value: unknown): void;
	/** Removes the value for the key and state. */
	delete(keyToken: string, stateName: string): void;
	/**
	 * Appends `values` to the array stored for the key and state, or stores
	 * them as a new array when there is none, without reading the stored
	 * array; later reads return the array with the values at its end. List
	 * state uses it to add values. Without it, adding to a list reads the
	 * whole list and writes it back, so the cost grows with the list.
	 */
	append?(
		keyToken: string,
		stateName: string,
		values: readonly unknown[],
	): void;
	/**
	 * Per-entry access to map state, so single map entries are read and
	 * written without the whole map. Without it, a map state value is read
	 * and written whole, as a `Map` from map key token to key and value.
	 */
	readonly mapState?: {
		read(
			keyToken: string,
			stateName: string,
		): Map<string, { readonly key: unknown; readonly value: unknown }>;
		write(
			keyToken: string,
			stateName: string,
			entries: ReadonlyMap<
				string,
				{ readonly key: unknown; readonly value: unknown }
			>,
		): void;
		get(
			keyToken: string,
			stateName: string,
			mapKeyToken: string,
		): { readonly key: unknown; readonly value: unknown } | undefined;
		put(
			keyToken: string,
			stateName: string,
			mapKeyToken: string,
			entry: { readonly key: unknown; readonly value: unknown },
		): void;
		has(keyToken: string, stateName: string, mapKeyToken: string): boolean;
		delete(keyToken: string, stateName: string, mapKeyToken: string): boolean;
		size(keyToken: string, stateName: string): number;
		/**
		 * Appends `values` to the array stored as the entry's value, or
		 * stores a new entry of `key` and an array of `values` when there is
		 * none, without reading the stored array. Returns `false`, and
		 * changes nothing, when the stored value is not an array. Without it,
		 * `MapState.appendToList()` reads the entry and writes it back.
		 */
		append?(
			keyToken: string,
			stateName: string,
			mapKeyToken: string,
			key: unknown,
			values: readonly unknown[],
		): boolean;
	};
}

/** Identifies the operator subtask store a `StateValueStorage` is created for. */
export interface StateStorageScope {
	/** The name of the job. */
	readonly jobName: string;
	/** The run's execution ID; see `SourceContext.executionId`. */
	readonly executionId: string;
	/** Unique identifier for storage cleanup when jobs share a backend instance. */
	readonly storageExecutionId?: string;
	/** Graph ID of the operator. */
	readonly operatorId: number;
	/** Index of the operator subtask, when the operator runs in parallel. */
	readonly subtaskIndex?: number;
	/** Index of the worker, when the job runs in a worker group. */
	readonly workerIndex?: number;
	/**
	 * Which store of the operator: `"keyed-state"`, `"operator-state"`,
	 * `"broadcast-state"`, or a window store.
	 */
	readonly storeName: string;
}

/**
 * Creates the storage that operators keep managed state in, such as a
 * `FileSpillStateBackend`. Set it with
 * `StreamExecutionEnvironment.setStateBackend()`. Checkpoints still copy the
 * state into checkpoint storage.
 */
export interface StateBackend {
	/**
	 * Creates the storage of one operator subtask store. The runtime calls it
	 * in each execution attempt, when the operator opens, and writes any
	 * restored state into the new storage.
	 */
	createStateStorage(scope: StateStorageScope): StateValueStorage;
	/**
	 * Called once, synchronously, after an `execute()` or `submit()` run
	 * ends, to release the storage of all its attempts.
	 */
	cleanupExecution?(executionId: string, storageExecutionId?: string): void;
}

/** Common configuration for managed state descriptors. */
class TtlStateDescriptor {
	private ttlConfiguration: ResolvedStateTtlConfig | undefined;

	constructor(readonly name: string) {
		validateStateName(name);
	}

	/** The processing-time expiration configuration, when enabled. */
	get ttl(): ResolvedStateTtlConfig | undefined {
		return this.ttlConfiguration;
	}

	/** Enables processing-time TTL for keyed state using this descriptor. */
	enableTimeToLive(config: StateTtlConfig): this {
		this.ttlConfiguration = resolveStateTtl(config);
		return this;
	}
}

/**
 * Describes a value state: one value per key, or per operator subtask in
 * operator state. A function gets the state through its context's
 * `getState()`, usually in `open()`.
 *
 * @example
 * ```ts
 * const countDescriptor = new ValueStateDescriptor<number>("count", 0);
 *
 * clicks.keyBy((click) => click.userId).process<number>(() => {
 *   let count: ValueState<number>;
 *   return {
 *     open(context) {
 *       count = context.getState(countDescriptor);
 *     },
 *     processElement(_click, _context, output) {
 *       const next = (count.value() ?? 0) + 1;
 *       count.update(next);
 *       output.collect(next);
 *     },
 *   };
 * });
 * ```
 */
export class ValueStateDescriptor<T> extends TtlStateDescriptor {
	/** Marks the descriptor as value state. */
	readonly kind = "value" as const;
	/** Type-only marker that carries `T`; it holds no value at run time. */
	declare readonly __stateType?: (value: T) => T;

	/**
	 * @param name - Identifies the state in the operator and in checkpoints.
	 * One name can be used for only one kind of state.
	 * @param defaultValue - What `value()` returns, as a copy, for a key with
	 * no value.
	 * @throws TypeError when `name` is empty or only whitespace.
	 */
	constructor(
		/** Identifies the state in the operator and in checkpoints. */
		name: string,
		/** What `value()` returns, as a copy, for a key with no value. */
		readonly defaultValue?: T,
	) {
		super(name);
	}
}

/** Describes a list state: a list of values per key, or per operator subtask. */
export class ListStateDescriptor<T> extends TtlStateDescriptor {
	/** Marks the descriptor as list state. */
	readonly kind = "list" as const;
	/** Type-only marker that carries `T`; it holds no value at run time. */
	declare readonly __stateType?: (value: T) => T;

	/**
	 * @param name - Identifies the state in the operator and in checkpoints.
	 * @throws TypeError when `name` is empty or only whitespace.
	 */
	constructor(
		/** Identifies the state in the operator and in checkpoints. */
		name: string,
	) {
		super(name);
	}
}

/**
 * Describes a map state: a map per key, or per operator subtask. It also
 * describes broadcast state.
 */
export class MapStateDescriptor<UK, UV> extends TtlStateDescriptor {
	/** Marks the descriptor as map state. */
	readonly kind = "map" as const;
	// Takes and returns both types, so a descriptor is invariant in each.
	/** Type-only marker that carries `UK` and `UV`; it holds no value at run time. */
	declare readonly __stateType?: (key: UK, value: UV) => readonly [UK, UV];

	/**
	 * @param name - Identifies the state in the operator and in checkpoints.
	 * @throws TypeError when `name` is empty or only whitespace.
	 */
	constructor(
		/** Identifies the state in the operator and in checkpoints. */
		name: string,
	) {
		super(name);
	}
}

/**
 * One value for the current key. Keyed state methods act on the key of the
 * record or timer being processed, and throw outside such a callback. The
 * state stores copies, so changing a value after `update()` or after
 * reading it does not change the state.
 */
export interface ValueState<T> {
	/** Returns a copy of the value, or of the descriptor's default when there is none. */
	value(): T | undefined;
	/** Replaces the value with a copy of `value`. `undefined` clears it. */
	update(value: T | undefined): void;
	/** Removes the value. */
	clear(): void;
}

/** A list of values for the current key. It stores and returns copies. */
export interface ListState<T> {
	/** Returns a copy of the list; empty when there is none. */
	get(): readonly T[];
	/** Appends a copy of `value`. */
	add(value: T): void;
	/** Appends copies of `values`. */
	addAll(values: Iterable<T>): void;
	/** Replaces the list with copies of `values`. An empty list clears it. */
	update(values: Iterable<T>): void;
	/** Returns whether the list is empty. */
	isEmpty(): boolean;
	/** Removes the list. */
	clear(): void;
}

/**
 * A map for the current key. Map keys are compared by value, so equal
 * arrays, dates, and plain objects are the same key. Keys cannot contain
 * functions or symbols. It stores and returns copies.
 */
export interface MapState<UK, UV> {
	/** Returns a copy of the value for `key`, or `undefined`. */
	get(key: UK): UV | undefined;
	/** Sets the value for `key` to a copy of `value`. */
	put(key: UK, value: UV): void;
	/** Sets copies of each key and value. */
	putAll(values: Iterable<readonly [UK, UV]>): void;
	/** Removes `key`. Removing the last entry clears the state. */
	remove(key: UK): void;
	/** Returns whether the map has `key`. */
	contains(key: UK): boolean;
	/** Returns copies of the entries, in insertion order. */
	entries(): Iterable<readonly [UK, UV]>;
	/**
	 * Returns copies of the entries for which `predicate` returns true. The
	 * predicate gets copies, so it cannot change the state.
	 */
	entriesWhere(
		predicate: (key: UK, value: UV) => boolean,
	): Iterable<readonly [UK, UV]>;
	/**
	 * Appends a copy of `value` to the array stored under `key`, starting a
	 * new array when the key is missing. Throws when the stored value is not
	 * an array.
	 */
	appendToList?(
		key: UK,
		value: UV extends readonly (infer Item)[] ? Item : never,
	): void;
	/** Returns copies of the keys. */
	keys(): Iterable<UK>;
	/** Returns copies of the values. */
	values(): Iterable<UV>;
	/** Returns whether the map is empty. */
	isEmpty(): boolean;
	/** Removes every entry. */
	clear(): void;
}

/**
 * Broadcast state as `processElement()` sees it: readable, not writable.
 * Reads return copies.
 */
export interface ReadOnlyBroadcastState<UK, UV> {
	/** Returns a copy of the value for `key`, or `undefined`. */
	get(key: UK): UV | undefined;
	/** Returns whether the state has `key`. */
	contains(key: UK): boolean;
	/** Returns copies of the entries, in insertion order. */
	entries(): Iterable<readonly [UK, UV]>;
	/** Returns copies of the keys. */
	keys(): Iterable<UK>;
	/** Returns copies of the values. */
	values(): Iterable<UV>;
	/** Returns whether the state is empty. */
	isEmpty(): boolean;
}

/** Shared configuration for state descriptors. */
interface AnyTtlStateDescriptor {
	readonly name: string;
	readonly kind: KeyedStateKind;
	readonly ttl?: ResolvedStateTtlConfig | undefined;
}

/** Any map state descriptor, whatever its key and value types. */
export interface AnyMapStateDescriptor extends AnyTtlStateDescriptor {
	/** Marks the descriptor as map state. */
	readonly kind: "map";
	/** The state's name. */
	readonly name: string;
	/** Type marker only; never set at runtime. */
	readonly __stateType?: (key: never, value: never) => unknown;
}

/** Any value state descriptor, whatever its value type. */
export interface AnyValueStateDescriptor extends AnyTtlStateDescriptor {
	/** Marks the descriptor as value state. */
	readonly kind: "value";
	/** The state's name. */
	readonly name: string;
	/** The value returned for a key with no value. */
	readonly defaultValue?: unknown;
	/** Type marker only; never set at runtime. */
	readonly __stateType?: (value: never) => unknown;
}

/** Any list state descriptor, whatever its element type. */
export interface AnyListStateDescriptor extends AnyTtlStateDescriptor {
	/** Marks the descriptor as list state. */
	readonly kind: "list";
	/** The state's name. */
	readonly name: string;
	/** Type marker only; never set at runtime. */
	readonly __stateType?: (value: never) => unknown;
}

/** Any value, list, or map state descriptor, whatever its types. */
export type ManagedStateDescriptor =
	| AnyValueStateDescriptor
	| AnyListStateDescriptor
	| AnyMapStateDescriptor;

/** The state object a descriptor gives: `ValueState`, `ListState`, or `MapState`. */
export type ManagedStateValue<Descriptor extends ManagedStateDescriptor> =
	Descriptor extends ValueStateDescriptor<infer T>
		? ValueState<T>
		: Descriptor extends ListStateDescriptor<infer T>
			? ListState<T>
			: Descriptor extends MapStateDescriptor<infer K, infer V>
				? MapState<K, V>
				: never;

/**
 * Called by `applyToKeyedState()` for each key that has the state, with
 * the key and its state. The state acts on that key during the call.
 */
export type KeyedStateFunction<K, Descriptor extends ManagedStateDescriptor> = (
	key: K,
	state: ManagedStateValue<Descriptor>,
) => void | PromiseLike<void>;

/**
 * Broadcast state as `processBroadcastElement()` sees it: a map that each
 * subtask keeps its own copy of. Every subtask receives every broadcast
 * element, so updating it the same way keeps the copies equal. It stores
 * copies.
 */
export interface BroadcastState<UK, UV> extends ReadOnlyBroadcastState<UK, UV> {
	/** Sets the value for `key` to a copy of `value`. */
	put(key: UK, value: UV): void;
	/** Sets copies of each key and value. */
	putAll(values: Iterable<readonly [UK, UV]>): void;
	/** Removes `key`. */
	remove(key: UK): void;
	/** Removes every entry. */
	clear(): void;
}

/**
 * Gives access to managed state, which the runtime includes in checkpoints
 * and restores after a restart. One name can be used for only one kind of
 * state; asking for it as another kind throws.
 */
export interface ManagedStateContext {
	/** Returns the value state of the descriptor. */
	getState<T>(descriptor: ValueStateDescriptor<T>): ValueState<T>;
	/** Returns the list state of the descriptor. */
	getListState<T>(descriptor: ListStateDescriptor<T>): ListState<T>;
	/** Returns the map state of the descriptor. */
	getMapState<UK, UV>(descriptor: MapStateDescriptor<UK, UV>): MapState<UK, UV>;
}

/**
 * State access for a function on a keyed stream, passed to its `open()`.
 * The states it returns act on the key being processed, of type `K`.
 */
export interface KeyedStateContext<K> extends ManagedStateContext {
	/**
	 * Type marker only; never set at runtime. It makes a context for keys of
	 * type `K` assignable only to contexts for `K` or a wider key type.
	 */
	readonly __keyType?: () => K;
	/** Returns the metric group of the operator subtask. */
	getMetricGroup(): MetricGroup;
}

const ownedStateContexts = new WeakMap<
	object,
	<T>(descriptor: ValueStateDescriptor<T>) => ValueState<T>
>();

/** @internal Connects a runtime context to its private, owned state handles. */
export function registerOwnedStateContext<K>(
	context: KeyedStateContext<K>,
	backend: KeyedStateBackend<K>,
): void {
	ownedStateContexts.set(context, (descriptor) =>
		backend.getOwnedValueState(descriptor),
	);
}

/** @internal For built-in operators that never expose or retain mutable input references. */
export function ownedValueState<T>(
	context: ManagedStateContext,
	descriptor: ValueStateDescriptor<T>,
): ValueState<T> {
	if (context instanceof KeyedStateBackend)
		return context.getOwnedValueState(descriptor);
	return (
		ownedStateContexts.get(context)?.(descriptor) ??
		context.getState(descriptor)
	);
}

/**
 * State access for a function on a non-keyed stream: one set of states per
 * operator subtask. When a savepoint is restored at another parallelism,
 * `getListState()` lists are split evenly across the new subtasks, and
 * `getUnionListState()` lists go whole to every subtask. Value state and
 * non-empty map state cannot be redistributed.
 */
export interface OperatorStateContext extends ManagedStateContext {
	/**
	 * Returns list state that each subtask restores in full, the union of
	 * all subtasks' lists, after rescaling. A name cannot be used for both
	 * union and regular list state.
	 */
	getUnionListState<T>(descriptor: ListStateDescriptor<T>): ListState<T>;
}

interface KeyedStateEntry<K> {
	readonly key: K;
	readonly values: Map<string, unknown>;
}

const SPILLED_STATE_VALUE = Symbol("spilled-state-value");

/**
 * The saved form of the keyed state of one operator subtask, as stored in
 * checkpoints and savepoints.
 */
export interface KeyedStateSnapshot<K> {
	/** Format version of the snapshot. */
	readonly version: 1;
	/** Each key with state, by key token, with its values by state name. */
	readonly entries: ReadonlyMap<string, KeyedStateEntry<K>>;
	/** The kind of each state name that was used. */
	readonly descriptorKinds: ReadonlyMap<string, KeyedStateKind>;
	/** Names whose stored values include processing-time TTL timestamps. */
	readonly ttlConfigurations?: ReadonlyMap<string, ResolvedStateTtlConfig>;
}

/**
 * How operator list state moves to a new parallelism: split evenly, or the
 * union of all lists to every subtask.
 */
export type OperatorListStateRedistribution = "even-split" | "union";

/**
 * The saved form of the operator state of one subtask. A
 * `RichFunction.rescaleState()` hook receives and returns these.
 */
export interface OperatorStateSnapshot extends KeyedStateSnapshot<undefined> {
	/** How each list state moves to a new parallelism, by state name. */
	readonly listStateRedistributions?: ReadonlyMap<
		string,
		OperatorListStateRedistribution
	>;
	/** Names of the map states that hold broadcast state. */
	readonly broadcastStateNames?: ReadonlySet<string>;
}

/** Operator state of a kind that cannot move to a different parallelism. */
export class UnsupportedOperatorStateRedistributionError extends Error {
	/** Create the error; the message names the state and its kind. */
	constructor(stateName: string, kind: KeyedStateKind) {
		super(`Operator ${kind} state ${stateName} cannot be redistributed`);
		this.name = "UnsupportedOperatorStateRedistributionError";
	}
}

export class KeyedStateBackend<K> implements KeyedStateContext<K> {
	private readonly entries = new Map<string, KeyedStateEntry<K>>();
	private snapshotCopies = 0;
	private restoredState: boolean;
	// Values copied since the most recent capture can be changed in place.
	private snapshotWritableValues = new WeakSet<object>();
	private readonly descriptorKinds = new Map<string, KeyedStateKind>();
	private readonly ttlStateConfigurations = new Map<
		string,
		ResolvedStateTtlConfig
	>();
	private readonly openedTtlConfigurations = new Map<
		string,
		ResolvedStateTtlConfig | undefined
	>();
	private activeKeyToken: string | undefined;
	private activeKeyValue: K | undefined;
	private hasActiveKey = false;
	private readonly metricGroup: MetricGroup;

	constructor(
		snapshot?: unknown,
		metricGroup?: MetricGroup,
		private readonly stateValueStorage?: StateValueStorage,
	) {
		this.restoredState = snapshot !== undefined;
		this.metricGroup =
			metricGroup ?? new MetricRegistry().rootGroup.addGroup("unscoped");
		if (snapshot === undefined) {
			return;
		}
		if (!isKeyedStateSnapshot<K>(snapshot)) {
			throw new Error("Invalid restored keyed state snapshot");
		}
		// A spill store writes each value independently. Copy one value at a
		// time so restoring it does not also allocate a full second snapshot.
		const detachedReads = this.stateValueStorage?.readSnapshot !== undefined;
		const serializedWrites = isFileStateValueStorage(this.stateValueStorage);
		const cloned = detachedReads ? snapshot : cloneCheckpointState(snapshot);
		this.restoreMetadata(cloned);
		for (const [token, entry] of (serializedWrites
			? deferredCheckpointEntries(cloned)
			: undefined) ?? cloned.entries) {
			this.restoreEntry(
				token,
				entry as KeyedStateEntry<K>,
				detachedReads,
				serializedWrites,
			);
		}
	}

	/** Restore spill state in batches so cancellation and timers can run. */
	static async restore<K>(
		snapshot: unknown,
		metricGroup?: MetricGroup,
		storage?: StateValueStorage,
		signal?: AbortSignal,
	): Promise<KeyedStateBackend<K>> {
		signal?.throwIfAborted();
		if (snapshot === undefined || !isFileStateValueStorage(storage))
			return new KeyedStateBackend<K>(snapshot, metricGroup, storage);
		if (!isKeyedStateSnapshotHeader<K>(snapshot))
			throw new Error("Invalid restored keyed state snapshot");
		const backend = new KeyedStateBackend<K>(undefined, metricGroup, storage);
		backend.restoredState = true;
		backend.restoreMetadata(snapshot);
		const slice = new EventLoopSlicer();
		for (const [token, entry] of (deferredCheckpointEntries(snapshot) ??
			snapshot.entries) as Iterable<readonly [string, KeyedStateEntry<K>]>) {
			if (!isKeyedStateEntry(token, entry))
				throw new Error("Invalid restored keyed state snapshot");
			backend.restoreEntry(token, entry, true, true);
			if (slice.due()) {
				await slice.yield();
				signal?.throwIfAborted();
			}
		}
		signal?.throwIfAborted();
		return backend;
	}

	private restoreMetadata(snapshot: KeyedStateSnapshot<K>): void {
		for (const [name, kind] of snapshot.descriptorKinds) {
			this.descriptorKinds.set(name, kind);
		}
		for (const [name, config] of snapshot.ttlConfigurations ?? []) {
			this.ttlStateConfigurations.set(name, resolveStateTtl(config));
		}
	}

	private restoreEntry(
		token: string,
		entry: KeyedStateEntry<K>,
		detachedReads: boolean,
		serializedWrites: boolean,
	): void {
		const restoredEntry: KeyedStateEntry<K> = {
			key: detachedReads ? cloneCheckpointState(entry.key) : entry.key,
			values: new Map(),
		};
		this.entries.set(token, restoredEntry);
		for (const [name, value] of entry.values) {
			this.writeStateValue(
				token,
				restoredEntry,
				name,
				detachedReads && !serializedWrites
					? cloneCheckpointState(value)
					: value,
			);
		}
	}

	setCurrentKey(key: K): void {
		this.activeKeyToken = keyedValueToken(key);
		this.activeKeyValue =
			typeof key === "object" && key !== null ? cloneStateEntry(key) : key;
		this.hasActiveKey = true;
	}

	clearCurrentKey(): void {
		this.activeKeyToken = undefined;
		this.activeKeyValue = undefined;
		this.hasActiveKey = false;
	}

	clearKey(key: K): void {
		const token = keyedValueToken(key);
		const entry = this.entries.get(token);
		if (entry) this.clearEntry(token, entry);
		this.entries.delete(token);
	}

	mergeKeys(targetKey: K, sourceKeys: readonly K[]): void {
		const targetToken = keyedValueToken(targetKey);
		const now = this.ttlStateConfigurations.size > 0 ? Date.now() : 0;
		for (const sourceKey of sourceKeys) {
			const sourceToken = keyedValueToken(sourceKey);
			if (sourceToken === targetToken) continue;
			const source = this.entries.get(sourceToken);
			if (!source) continue;

			for (const [name, storedSourceValue] of source.values) {
				const kind = this.descriptorKinds.get(name);
				const sourceValue = this.readLiveStateValue(
					sourceToken,
					name,
					storedSourceValue,
					now,
				);
				if (sourceValue === undefined) continue;
				let target = this.entries.get(targetToken);
				if (!target) {
					target = { key: cloneStateEntry(targetKey), values: new Map() };
					this.entries.set(targetToken, target);
				}
				const targetValue = target.values.has(name)
					? this.readLiveStateValue(
							targetToken,
							name,
							target.values.get(name),
							now,
						)
					: undefined;
				const targetHasValue = targetValue !== undefined;
				if (kind === "value" && targetValue === undefined) {
					this.writeStateValue(
						targetToken,
						target,
						name,
						cloneCheckpointState(sourceValue),
					);
					continue;
				}
				if (kind === "map") {
					if (!(sourceValue instanceof Map)) {
						throw new Error(`Keyed MapState ${name} cannot be merged`);
					}
					if (targetValue !== undefined && !(targetValue instanceof Map)) {
						throw new Error(`Keyed MapState ${name} cannot be merged`);
					}
					const merged = new Map(
						(targetValue as Map<unknown, unknown> | undefined) ?? [],
					);
					for (const [entryKey, entryValue] of sourceValue) {
						if (!merged.has(entryKey)) {
							merged.set(
								cloneCheckpointState(entryKey),
								cloneCheckpointState(entryValue),
							);
						}
					}
					this.writeStateValue(targetToken, target, name, merged);
					continue;
				}
				if (kind !== "list") continue;
				if (!targetHasValue) {
					this.writeStateValue(
						targetToken,
						target,
						name,
						cloneCheckpointState(sourceValue),
					);
					continue;
				}
				if (!Array.isArray(targetValue) || !Array.isArray(sourceValue)) {
					throw new Error(`Keyed ListState ${name} cannot be merged`);
				}
				this.writeStateValue(targetToken, target, name, [
					...cloneCheckpointState(targetValue),
					...cloneCheckpointState(sourceValue),
				]);
			}
			this.clearEntry(sourceToken, source);
			this.entries.delete(sourceToken);
		}
	}

	async applyToKeyedState<Descriptor extends ManagedStateDescriptor>(
		descriptor: Descriptor,
		apply: KeyedStateFunction<K, Descriptor>,
	): Promise<void> {
		this.configureStateTtl(descriptor);
		const keys = [...this.entries.values()]
			.filter(({ values }) => values.has(descriptor.name))
			.map(({ key }) => cloneStateEntry(key));
		for (const key of keys) {
			const token = keyedValueToken(key);
			if (!this.entries.has(token)) continue;
			this.setCurrentKey(key);
			try {
				let state: ManagedStateValue<Descriptor>;
				if (descriptor instanceof ValueStateDescriptor) {
					state = this.getState(descriptor) as ManagedStateValue<Descriptor>;
				} else if (descriptor instanceof ListStateDescriptor) {
					state = this.getListState(
						descriptor,
					) as ManagedStateValue<Descriptor>;
				} else if (descriptor instanceof MapStateDescriptor) {
					state = this.getMapState(
						descriptor as MapStateDescriptor<unknown, unknown>,
					) as ManagedStateValue<Descriptor>;
				} else {
					throw new TypeError("Unsupported keyed state descriptor");
				}
				await apply(key, state);
			} finally {
				this.clearCurrentKey();
			}
		}
	}

	getState<T>(descriptor: ValueStateDescriptor<T>): ValueState<T> {
		this.configureStateTtl(descriptor);
		if (descriptor.ttl) {
			return ttlValueState(
				this.rawValueState(
					new ValueStateDescriptor<TtlValue<T>>(descriptor.name),
				),
				descriptor.ttl,
				descriptor.defaultValue,
			);
		}
		return this.rawValueState(descriptor);
	}

	/** @internal Mutable state for built-in operators, with snapshot copy-on-write. */
	getOwnedValueState<T>(descriptor: ValueStateDescriptor<T>): ValueState<T> {
		if (descriptor.ttl) throw new Error("Owned state does not support TTL");
		this.configureStateTtl(descriptor);
		return {
			value: () => {
				let value = this.currentStateValue(descriptor.name);
				if (value === undefined)
					return cloneCheckpointState(descriptor.defaultValue);
				if (
					value !== null &&
					typeof value === "object" &&
					(this.stateValueStorage ||
						(this.snapshotCopies && !this.snapshotWritableValues.has(value)))
				) {
					value = cloneCheckpointState(value);
					if (!this.stateValueStorage) {
						this.snapshotWritableValues.add(value as object);
						this.setCurrentStateValue(descriptor.name, value);
					}
				}
				return value as T;
			},
			update: (value) => {
				if (value === undefined) this.clearValue(descriptor.name);
				else {
					if (
						this.snapshotCopies &&
						value !== null &&
						typeof value === "object"
					)
						this.snapshotWritableValues.add(value);
					this.setCurrentStateValue(descriptor.name, value);
				}
			},
			clear: () => this.clearValue(descriptor.name),
		};
	}

	private rawValueState<T>(descriptor: ValueStateDescriptor<T>): ValueState<T> {
		this.registerDescriptor(descriptor.name, descriptor.kind);
		return {
			value: () => {
				const active = this.requireActiveKey();
				const values = this.entries.get(active)?.values;
				if (!values?.has(descriptor.name)) {
					return descriptor.defaultValue === undefined
						? undefined
						: cloneStateEntry(descriptor.defaultValue);
				}
				return cloneStateEntry(
					this.readStateValue(
						active,
						descriptor.name,
						values.get(descriptor.name),
					) as T,
				);
			},
			update: (value) => {
				if (value === undefined) {
					this.clearValue(descriptor.name);
					return;
				}
				this.setCurrentStateValue(descriptor.name, cloneStateEntry(value));
			},
			clear: () => this.clearValue(descriptor.name),
		};
	}

	getMetricGroup(): MetricGroup {
		return this.metricGroup;
	}

	getListState<T>(descriptor: ListStateDescriptor<T>): ListState<T> {
		this.configureStateTtl(descriptor);
		if (descriptor.ttl) {
			return ttlListState(
				this.rawListState(
					new ListStateDescriptor<TtlValue<T>>(descriptor.name),
				),
				descriptor.ttl,
			);
		}
		return this.rawListState(descriptor);
	}

	private rawListState<T>(descriptor: ListStateDescriptor<T>): ListState<T> {
		this.registerDescriptor(descriptor.name, descriptor.kind);
		return {
			get: () => {
				const stored = this.currentStateValue(descriptor.name);
				return stored === undefined ? [] : copyStateList(stored as T[]);
			},
			add: (value) =>
				this.appendToCurrentList(descriptor.name, [
					cloneCheckpointState(value),
				]),
			addAll: (items) => {
				const additions = [...items].map(cloneCheckpointState);
				if (additions.length > 0) {
					this.appendToCurrentList(descriptor.name, additions);
				}
			},
			update: (items) => {
				const values = [...items].map(cloneCheckpointState);
				if (values.length === 0) {
					this.clearValue(descriptor.name);
					return;
				}
				this.setCurrentStateValue(descriptor.name, values);
			},
			isEmpty: () => {
				const values = this.currentStateValue(descriptor.name);
				return values === undefined || (values as T[]).length === 0;
			},
			clear: () => this.clearValue(descriptor.name),
		};
	}

	getMapState<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
	): MapState<UK, UV> {
		this.configureStateTtl(descriptor);
		if (descriptor.ttl) {
			return ttlMapState(
				this.rawMapState(
					new MapStateDescriptor<UK, TtlValue<UV>>(descriptor.name),
				),
				descriptor.ttl,
			);
		}
		return this.rawMapState(descriptor);
	}

	private rawMapState<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
	): MapState<UK, UV> {
		this.registerDescriptor(descriptor.name, descriptor.kind);
		const readMap = (create: boolean) =>
			this.readCurrentMap<UK, UV>(descriptor.name, create);
		const shared = {
			entries: () => this.iterateMapEntries(readMap(false)),
			entriesWhere: (predicate: (key: UK, value: UV) => boolean) =>
				this.iterateMapEntries(readMap(false), predicate),
			keys: () =>
				copyStateList(
					[...(readMap(false)?.values() ?? [])].map(({ key }) => key),
					true,
				),
			values: () =>
				copyStateList(
					[...(readMap(false)?.values() ?? [])].map(({ value }) => value),
					true,
				),
			clear: () => this.clearValue(descriptor.name),
		};
		const spilled = this.stateValueStorage?.mapState;
		return spilled
			? { ...shared, ...this.spilledMapOperations(descriptor, spilled) }
			: { ...shared, ...this.heapMapOperations(descriptor, readMap) };
	}

	/** Reads the current key's map, creating an empty one when asked to. */
	private readCurrentMap<UK, UV>(
		stateName: string,
		create: boolean,
	): Map<string, { key: UK; value: UV }> | undefined {
		const active = this.requireActiveKey();
		const values = this.valuesForCurrentKey(create);
		const stored = values?.has(stateName)
			? this.readStateValue(active, stateName, values.get(stateName))
			: undefined;
		if (stored === undefined && create) {
			const map = new Map<string, { key: UK; value: UV }>();
			this.writeStateValue(active, this.entries.get(active)!, stateName, map);
			return map;
		}
		if (stored !== undefined && !(stored instanceof Map)) {
			throw new Error(`Restored MapState ${stateName} is invalid`);
		}
		return stored as Map<string, { key: UK; value: UV }> | undefined;
	}

	/** Map operations on a map held in memory for the current key. */
	private heapMapOperations<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
		readMap: (
			create: boolean,
		) => Map<string, { key: UK; value: UV }> | undefined,
	): Omit<
		MapState<UK, UV>,
		"entries" | "entriesWhere" | "keys" | "values" | "clear"
	> {
		const writableMap = (create: boolean) => {
			const map = readMap(create);
			if (!map || !this.snapshotCopies || this.snapshotWritableValues.has(map))
				return map;
			const copy = new Map(map);
			this.snapshotWritableValues.add(copy);
			this.setCurrentStateValue(descriptor.name, copy);
			return copy;
		};
		const putEntries = (items: Iterable<readonly [UK, UV]>) => {
			const map = writableMap(true)!;
			for (const [key, value] of items) {
				map.set(keyedValueToken(key), {
					key: cloneCheckpointState(key),
					value: cloneCheckpointState(value),
				});
			}
			this.setCurrentStateValue(descriptor.name, map);
		};
		return {
			get: (key) => {
				const stored = readMap(false)?.get(keyedValueToken(key));
				return stored === undefined
					? undefined
					: cloneCheckpointState(stored.value);
			},
			put: (key, value) => putEntries([[key, value]]),
			putAll: (items) => {
				const additions = [...items];
				if (additions.length > 0) putEntries(additions);
			},
			appendToList: (key, value) => {
				const map = writableMap(true)!;
				const token = keyedValueToken(key);
				let stored = map.get(token);
				if (
					stored &&
					this.snapshotCopies &&
					Array.isArray(stored.value) &&
					!this.snapshotWritableValues.has(stored)
				) {
					stored = { ...stored, value: [...stored.value] as UV };
					this.snapshotWritableValues.add(stored);
					map.set(token, stored);
				}
				if (!stored) {
					stored = {
						key: cloneCheckpointState(key),
						value: [] as unknown as UV,
					};
					if (this.snapshotCopies) this.snapshotWritableValues.add(stored);
					map.set(token, stored);
				}
				if (!Array.isArray(stored.value)) {
					throw listAppendError(descriptor.name);
				}
				(stored.value as unknown[]).push(cloneCheckpointState(value));
				this.setCurrentStateValue(descriptor.name, map);
			},
			remove: (key) => {
				const map = writableMap(false);
				map?.delete(keyedValueToken(key));
				if (map?.size === 0) {
					this.clearValue(descriptor.name);
				} else if (map) {
					this.setCurrentStateValue(descriptor.name, map);
				}
			},
			contains: (key) => readMap(false)?.has(keyedValueToken(key)) ?? false,
			isEmpty: () => (readMap(false)?.size ?? 0) === 0,
		};
	}

	/** Map operations that read and write single entries in spill storage. */
	private spilledMapOperations<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
		store: NonNullable<StateValueStorage["mapState"]>,
	): Omit<
		MapState<UK, UV>,
		"entries" | "entriesWhere" | "keys" | "values" | "clear"
	> {
		const name = descriptor.name;
		// The current key's state, marked as spilled when created.
		const activeKey = (create: boolean) => {
			const active = this.requireActiveKey();
			const values = this.valuesForCurrentKey(create);
			if (!values) return undefined;
			if (!values.has(name)) {
				if (!create) return undefined;
				values.set(name, SPILLED_STATE_VALUE);
			}
			return active;
		};
		const putEntry = (token: string, key: UK, value: UV) =>
			store.put(token, name, keyedValueToken(key), {
				key: cloneCheckpointState(key),
				value: cloneCheckpointState(value),
			});
		return {
			get: (key) => {
				const active = activeKey(false);
				const stored = active
					? store.get(active, name, keyedValueToken(key))
					: undefined;
				return stored === undefined
					? undefined
					: cloneCheckpointState(stored.value as UV);
			},
			put: (key, value) => putEntry(activeKey(true)!, key, value),
			putAll: (items) => {
				const additions = [...items];
				if (additions.length === 0) return;
				const token = activeKey(true)!;
				for (const [key, value] of additions) putEntry(token, key, value);
			},
			appendToList: (key, value) => {
				const active = activeKey(true)!;
				const token = keyedValueToken(key);
				const item = cloneCheckpointState(value);
				if (store.append) {
					// Writes only the new item, so appends cost the same however
					// long the list is.
					const appended = store.append(
						active,
						name,
						token,
						cloneCheckpointState(key),
						[item],
					);
					if (!appended) throw listAppendError(name);
					return;
				}
				const stored = store.get(active, name, token);
				const list = stored?.value ?? [];
				if (!Array.isArray(list)) throw listAppendError(name);
				store.put(active, name, token, {
					key: stored?.key ?? cloneCheckpointState(key),
					value: [...list, item],
				});
			},
			remove: (key) => {
				const active = activeKey(false);
				if (
					active &&
					store.delete(active, name, keyedValueToken(key)) &&
					store.size(active, name) === 0
				) {
					this.clearValue(name);
				}
			},
			contains: (key) => {
				const active = activeKey(false);
				return active ? store.has(active, name, keyedValueToken(key)) : false;
			},
			isEmpty: () => {
				const active = activeKey(false);
				return !active || store.size(active, name) === 0;
			},
		};
	}

	private iterateMapEntries<UK, UV>(
		stored: Map<string, { key: UK; value: UV }> | undefined,
		predicate: (key: UK, value: UV) => boolean = () => true,
	): Iterable<readonly [UK, UV]> {
		return {
			*[Symbol.iterator]() {
				// Iterate the entries as they were when iteration began, as
				// spilled state does, so a put() in the loop is not visited.
				const entries = stored
					? Array.from(
							stored.values(),
							({ key, value }) => [key, value] as const,
						)
					: [];
				for (const [storedKey, storedValue] of entries) {
					// The predicate gets copies, as with spilled state, so it
					// cannot change stored values on any backend.
					const key = cloneCheckpointState(storedKey);
					const value = cloneCheckpointState(storedValue);
					if (!predicate(key, value)) continue;
					yield [key, value] as const;
				}
			},
		};
	}

	/** Whether this backend can copy its state in batches. */
	get supportsBatchedSnapshots(): boolean {
		if (this.stateValueStorage)
			return (
				Boolean(this.stateValueStorage.beginSnapshot) &&
				this.entries.size >= 256
			);
		if (this.entries.size >= 256) return true;
		for (const entry of this.entries.values()) {
			for (const [name, value] of entry.values) {
				if (this.isLargeHeapCollection(name, value)) return true;
			}
		}
		return false;
	}

	private isLargeHeapCollection(name: string, value: unknown): boolean {
		const kind = this.descriptorKinds.get(name);
		return (
			(kind === "list" && Array.isArray(value) && value.length >= 256) ||
			(kind === "map" && value instanceof Map && value.size >= 256)
		);
	}

	/** Captures heap state in batches while preserving the state at the call boundary. */
	async snapshotAsync(signal?: AbortSignal): Promise<KeyedStateSnapshot<K>> {
		signal?.throwIfAborted();
		if (this.stateValueStorage?.beginSnapshot && this.supportsBatchedSnapshots)
			return this.snapshotSpilledAsync(signal);
		// A custom store may change independently. Read it at the barrier.
		if (!this.supportsBatchedSnapshots) return this.snapshot();
		this.snapshotCopies++;
		this.snapshotWritableValues = new WeakSet();
		try {
			const captured = [...this.entries].map(([token, entry]) => ({
				token,
				entry,
				values: [...entry.values],
			}));
			const descriptorKinds = new Map(this.descriptorKinds);
			const ttlConfigurations = new Map(this.ttlStateConfigurations);
			const now = ttlConfigurations.size ? Date.now() : 0;
			const entries = new Map<string, KeyedStateEntry<K>>();
			let copied = 0;
			let batchStarted = performance.now();
			for (const { token, entry, values } of captured) {
				const result = new Map<string, unknown>();
				for (const [name, value] of values) {
					const copiedValue = this.isLargeHeapCollection(name, value)
						? await this.copyCapturedHeapCollection(
								token,
								entry,
								name,
								value,
								descriptorKinds,
								ttlConfigurations,
								now,
								signal,
							)
						: this.copyCapturedHeapValue(
								token,
								entry,
								name,
								value,
								descriptorKinds,
								ttlConfigurations,
								now,
							);
					if (copiedValue.present) result.set(name, copiedValue.value);
					copied++;
					if (
						copied % 256 === 0 ||
						(copied % 16 === 0 && performance.now() - batchStarted >= 4)
					) {
						await new Promise<void>((resolve) => setImmediate(resolve));
						signal?.throwIfAborted();
						batchStarted = performance.now();
					}
				}
				if (result.size)
					entries.set(token, {
						key: cloneStateEntry(entry.key),
						values: result,
					});
			}
			return {
				version: 1,
				entries,
				descriptorKinds,
				...(ttlConfigurations.size > 0 && { ttlConfigurations }),
			};
		} finally {
			this.snapshotCopies--;
		}
	}

	/** @internal Captures a spill view for a file checkpoint without copying its values. */
	captureStreamedSnapshot(
		signal?: AbortSignal,
	): CheckpointStreamPlan<KeyedStateSnapshot<K>> | undefined {
		if (!this.stateValueStorage?.beginSnapshot || this.entries.size === 0)
			return undefined;
		return this.captureSpilledSnapshot(signal);
	}

	private async snapshotSpilledAsync(
		signal?: AbortSignal,
	): Promise<KeyedStateSnapshot<K>> {
		const plan = this.captureSpilledSnapshot(signal);
		try {
			for await (const [key, value] of plan.sections[0]!.read()) {
				(plan.template.entries as Map<string, KeyedStateEntry<K>>).set(
					key,
					value as KeyedStateEntry<K>,
				);
			}
			return plan.template;
		} finally {
			plan.sections[0]!.close();
		}
	}

	private captureSpilledSnapshot(
		signal?: AbortSignal,
	): CheckpointStreamPlan<KeyedStateSnapshot<K>> {
		const kinds = new Map(this.descriptorKinds);
		const configs = new Map(this.ttlStateConfigurations);
		const now = configs.size ? Date.now() : 0;
		const captured = [...this.entries].map(([token, entry]) => ({
			token,
			entry,
			values: [...entry.values],
		}));
		const required = new Map<string, Map<string, KeyedStateKind>>();
		for (const { token, values } of captured) {
			const names = new Map<string, KeyedStateKind>();
			for (const [name, value] of values) {
				if (value === SPILLED_STATE_VALUE) names.set(name, kinds.get(name)!);
			}
			if (names.size) required.set(token, names);
		}
		const view = this.stateValueStorage!.beginSnapshot!(required);
		const entries = new Map<string, KeyedStateEntry<K>>();
		let closed = false;
		const close = () => {
			if (closed) return;
			closed = true;
			signal?.removeEventListener("abort", close);
			view.close();
		};
		signal?.addEventListener("abort", close, { once: true });
		if (signal?.aborted) close();
		const read = async function* (this: KeyedStateBackend<K>) {
			let copied = 0;
			let batchStarted = performance.now();
			try {
				signal?.throwIfAborted();
				for (const { token, entry, values } of captured) {
					const result = new Map<string, unknown>();
					for (const [name, stored] of values) {
						const kind = kinds.get(name)!;
						const config = configs.get(name);
						let current =
							config &&
							(stored === SPILLED_STATE_VALUE
								? view.isCurrent(token, name)
								: Object.is(entry.values.get(name), stored));
						let value: unknown;
						if (
							stored === SPILLED_STATE_VALUE &&
							kind !== "value" &&
							view.readAsync
						) {
							const read = await view.readAsync(token, name, kind, signal);
							value = read.value;
							current = config && read.isCurrent();
						} else {
							value =
								stored === SPILLED_STATE_VALUE
									? view.read(token, name, kind)
									: cloneCheckpointState(stored);
							if (stored !== SPILLED_STATE_VALUE && config)
								current = Object.is(entry.values.get(name), stored);
						}
						if (config) {
							const cleaned = cleanExpiredStateTtl(kind, value, config, now);
							if (
								current &&
								cleaned.changed &&
								this.entries.get(token) === entry &&
								this.ttlStateConfigurations.get(name) === config
							) {
								if (cleaned.empty) {
									if (stored === SPILLED_STATE_VALUE)
										this.stateValueStorage!.delete(token, name);
									entry.values.delete(name);
									if (!entry.values.size) this.entries.delete(token);
								} else
									this.writeStateValue(
										token,
										entry,
										name,
										cloneCheckpointState(cleaned.value),
									);
							}
							if (!cleaned.empty) result.set(name, cleaned.value);
						} else result.set(name, value);
						copied++;
						if (
							copied % 64 === 0 ||
							(copied % 16 === 0 && performance.now() - batchStarted >= 4)
						) {
							await new Promise<void>((resolve) => setImmediate(resolve));
							signal?.throwIfAborted();
							batchStarted = performance.now();
						}
					}
					if (result.size)
						yield [
							token,
							{ key: cloneStateEntry(entry.key), values: result },
						] as const;
				}
			} catch (error) {
				signal?.throwIfAborted();
				throw error;
			} finally {
				close();
			}
		}.bind(this);
		return {
			template: {
				version: 1,
				entries,
				descriptorKinds: kinds,
				...(configs.size > 0 && { ttlConfigurations: configs }),
			},
			sections: [{ entries, read, close }],
		};
	}

	/** Copies large collections in batches. Writes use copy-on-write while this runs. */
	private async copyCapturedHeapCollection(
		token: string,
		entry: KeyedStateEntry<K>,
		name: string,
		value: unknown,
		kinds: ReadonlyMap<string, KeyedStateKind>,
		configs: ReadonlyMap<string, ResolvedStateTtlConfig>,
		now: number,
		signal?: AbortSignal,
	): Promise<{ present: false } | { present: true; value: unknown }> {
		const config = configs.get(name);
		const list = Array.isArray(value);
		const seen = this.restoredState ? new WeakMap<object, number>() : undefined;
		if (seen) seen.set(value as object, -1);
		let batchNumber = 0;
		const fallback = () =>
			this.copyCapturedHeapValue(
				token,
				entry,
				name,
				value,
				kinds,
				configs,
				now,
			);
		const copiedList: unknown[] = [];
		const copiedMap = new Map<unknown, unknown>();
		const retainedList: unknown[] = [];
		const retainedMap = new Map<unknown, unknown>();
		const batch: unknown[] = [];
		let count = 0;
		let batchStarted = performance.now();
		const flush = () => {
			if (!batch.length) return;
			const copied = cloneCheckpointState(batch);
			if (list) {
				for (const item of copied) copiedList.push(item);
			} else {
				for (const [key, item] of copied as [unknown, unknown][]) {
					copiedMap.set(key, item);
				}
			}
			batch.length = 0;
			batchNumber++;
		};
		const collect = (key: unknown, item: unknown) => {
			const stored = list ? item : (item as { value: unknown }).value;
			if (config && isStateTtlExpired(stored as TtlValue<unknown>, config, now))
				return;
			if (list) {
				batch.push(item);
				if (config) retainedList.push(item);
			} else {
				batch.push([key, item]);
				if (config) retainedMap.set(key, item);
			}
		};
		const items: Iterable<readonly [unknown, unknown]> = list
			? (value as unknown[]).entries()
			: (value as Map<unknown, unknown>).entries();
		for (const [key, item] of items) {
			if (
				this.restoredState &&
				list &&
				!Object.hasOwn(value as object, key as number)
			)
				return fallback();
			if (
				seen &&
				(!canCloneCheckpointBatchItem(key, batchNumber, seen) ||
					!canCloneCheckpointBatchItem(item, batchNumber, seen))
			)
				return fallback();
			collect(key, item);
			count++;
			if (
				count % 256 === 0 ||
				(count % 16 === 0 && performance.now() - batchStarted >= 4)
			) {
				flush();
				await new Promise<void>((resolve) => setImmediate(resolve));
				signal?.throwIfAborted();
				batchStarted = performance.now();
			}
		}
		// A restored array can also have enumerable properties beyond its indexes.
		if (
			this.restoredState &&
			list &&
			Object.keys(value as object).length !== (value as unknown[]).length
		)
			return fallback();
		flush();
		const empty = list ? copiedList.length === 0 : copiedMap.size === 0;
		const changed = count !== (list ? copiedList.length : copiedMap.size);
		if (
			config &&
			changed &&
			this.entries.get(token) === entry &&
			Object.is(entry.values.get(name), value) &&
			this.ttlStateConfigurations.get(name) === config
		) {
			if (empty) {
				entry.values.delete(name);
				if (!entry.values.size) this.entries.delete(token);
			} else {
				entry.values.set(name, list ? retainedList : retainedMap);
			}
		}
		return config && empty
			? { present: false }
			: { present: true, value: list ? copiedList : copiedMap };
	}

	private copyCapturedHeapValue(
		token: string,
		entry: KeyedStateEntry<K>,
		name: string,
		value: unknown,
		kinds: ReadonlyMap<string, KeyedStateKind>,
		configs: ReadonlyMap<string, ResolvedStateTtlConfig>,
		now: number,
	): { present: false } | { present: true; value: unknown } {
		const config = configs.get(name);
		if (config) {
			const cleaned = cleanExpiredStateTtl(
				kinds.get(name)!,
				value,
				config,
				now,
			);
			const unchanged =
				this.entries.get(token) === entry &&
				entry.values.has(name) &&
				Object.is(entry.values.get(name), value) &&
				this.ttlStateConfigurations.get(name) === config;
			if (cleaned.empty) {
				if (unchanged) {
					entry.values.delete(name);
					if (!entry.values.size) this.entries.delete(token);
				}
				return { present: false };
			}
			if (cleaned.changed) {
				value = cleaned.value;
				if (unchanged) entry.values.set(name, value);
			}
		}
		return { present: true, value: cloneCheckpointState(value) };
	}

	snapshot(): KeyedStateSnapshot<K> {
		// Detached spill reads can be transferred directly into the snapshot.
		// Other values need copies so subsequent state changes cannot reach it.
		const now = this.ttlStateConfigurations.size > 0 ? Date.now() : 0;
		const entries = new Map<string, KeyedStateEntry<K>>();
		for (const [token, entry] of this.entries) {
			const values = new Map<string, unknown>();
			let removed = false;
			for (const [name, value] of entry.values) {
				const readSnapshot = this.stateValueStorage?.readSnapshot;
				const kind = this.descriptorKinds.get(name);
				const detached =
					value === SPILLED_STATE_VALUE &&
					readSnapshot !== undefined &&
					kind !== undefined;
				let current = detached
					? readSnapshot.call(this.stateValueStorage, token, name, kind)
					: this.readStateValue(token, name, value);
				const config = this.ttlStateConfigurations.get(name);
				if (config && kind) {
					const cleaned = cleanExpiredStateTtl(kind, current, config, now);
					if (cleaned.empty) {
						if (value === SPILLED_STATE_VALUE)
							this.stateValueStorage!.delete(token, name);
						entry.values.delete(name);
						removed = true;
						continue;
					}
					if (cleaned.changed) {
						current = cleaned.value;
						// Keep the snapshot detached even when a custom store retains writes.
						this.writeStateValue(
							token,
							entry,
							name,
							cloneCheckpointState(current),
						);
					}
				}
				values.set(name, detached ? current : cloneCheckpointState(current));
			}
			if (removed && entry.values.size === 0) {
				this.entries.delete(token);
				continue;
			}
			entries.set(token, {
				key: cloneStateEntry(entry.key),
				values,
			});
		}
		return {
			version: 1 as const,
			entries,
			descriptorKinds: new Map(this.descriptorKinds),
			...(this.ttlStateConfigurations.size > 0 && {
				ttlConfigurations: new Map(this.ttlStateConfigurations),
			}),
		};
	}

	private configureStateTtl(descriptor: AnyTtlStateDescriptor): void {
		const { name, kind, ttl } = descriptor;
		this.registerDescriptor(name, kind);
		if (this.openedTtlConfigurations.has(name)) {
			const previous = this.openedTtlConfigurations.get(name);
			if (!sameStateTtl(previous, ttl)) {
				throw new Error(
					`Keyed state ${name} has inconsistent TTL configuration`,
				);
			}
			return;
		}
		const wasEnabled = this.ttlStateConfigurations.has(name);
		if (wasEnabled !== (ttl !== undefined)) {
			const now = Date.now();
			for (const [token, entry] of this.entries) {
				if (!entry.values.has(name)) continue;
				const value = this.readStateValue(token, name, entry.values.get(name));
				this.writeStateValue(
					token,
					entry,
					name,
					migrateStateTtl(kind, value, ttl !== undefined, now),
				);
			}
		}
		if (ttl) this.ttlStateConfigurations.set(name, ttl);
		else this.ttlStateConfigurations.delete(name);
		this.openedTtlConfigurations.set(name, ttl);
	}

	private registerDescriptor(name: string, kind: KeyedStateKind): void {
		const existing = this.descriptorKinds.get(name);
		if (existing !== undefined && existing !== kind) {
			throw new Error(
				`Keyed state ${name} was restored as ${existing} and requested as ${kind}`,
			);
		}
		this.descriptorKinds.set(name, kind);
	}

	private valuesForCurrentKey(
		create: boolean,
	): Map<string, unknown> | undefined {
		return this.entryForCurrentKey(create)?.values;
	}

	private entryForCurrentKey(create: boolean): KeyedStateEntry<K> | undefined {
		if (!this.hasActiveKey) {
			throw new Error("Keyed state can only be used during a keyed callback");
		}
		const token = this.activeKeyToken!;
		let entry = this.entries.get(token);
		if (!entry && create) {
			entry = {
				key: cloneStateEntry(this.activeKeyValue as K),
				values: new Map(),
			};
			this.entries.set(token, entry);
		}
		return entry;
	}

	private requireActiveKey(): string {
		if (!this.hasActiveKey) {
			throw new Error("Keyed state can only be used during a keyed callback");
		}
		return this.activeKeyToken!;
	}

	private currentStateValue(name: string): unknown | undefined {
		const active = this.requireActiveKey();
		const entry = this.entries.get(active);
		if (!entry?.values.has(name)) return undefined;
		return this.readStateValue(active, name, entry.values.get(name));
	}

	private setCurrentStateValue(name: string, value: unknown): void {
		const active = this.requireActiveKey();
		const entry = this.entryForCurrentKey(true)!;
		const values = entry.values;
		this.writeStateValue(active, entry, name, value);
		if (!values.has(name)) values.set(name, value);
	}

	/**
	 * Appends copies the caller made to the current key's list. Spill
	 * storage that can append writes only the additions; otherwise the list
	 * is read, extended, and written back, which on the heap costs nothing
	 * more because reads return the stored array.
	 */
	private appendToCurrentList(name: string, additions: unknown[]): void {
		const storage = this.stateValueStorage;
		if (storage?.append) {
			const active = this.requireActiveKey();
			const values = this.valuesForCurrentKey(true)!;
			storage.append(active, name, additions);
			values.set(name, SPILLED_STATE_VALUE);
			return;
		}
		const stored = this.currentStateValue(name);
		let list: unknown[];
		if (stored === undefined) {
			list = [];
		} else if (
			this.snapshotCopies &&
			!this.snapshotWritableValues.has(stored as object)
		) {
			list = [...(stored as unknown[])];
		} else {
			list = stored as unknown[];
		}
		if (this.snapshotCopies) this.snapshotWritableValues.add(list);
		// A loop, not push(...additions): spread arguments overflow the stack
		// for large batches.
		for (const addition of additions) list.push(addition);
		this.setCurrentStateValue(name, list);
	}

	private readStateValue(
		token: string,
		name: string,
		stored: unknown,
	): unknown {
		return stored === SPILLED_STATE_VALUE
			? this.descriptorKinds.get(name) === "map" &&
				this.stateValueStorage!.mapState
				? this.stateValueStorage!.mapState.read(token, name)
				: this.stateValueStorage!.read(token, name)
			: stored;
	}

	private readLiveStateValue(
		token: string,
		name: string,
		stored: unknown,
		now: number,
	): unknown {
		const value = this.readStateValue(token, name, stored);
		const config = this.ttlStateConfigurations.get(name);
		if (!config) return value;
		const result = cleanExpiredStateTtl(
			this.descriptorKinds.get(name)!,
			value,
			config,
			now,
		);
		return result.empty ? undefined : result.value;
	}

	private writeStateValue(
		token: string,
		entry: KeyedStateEntry<K>,
		name: string,
		value: unknown,
	): void {
		if (this.stateValueStorage) {
			if (
				this.descriptorKinds.get(name) === "map" &&
				this.stateValueStorage.mapState
			) {
				if (!(value instanceof Map)) {
					throw new Error(`Keyed MapState ${name} cannot be stored`);
				}
				this.stateValueStorage.mapState.write(
					token,
					name,
					value as Map<
						string,
						{ readonly key: unknown; readonly value: unknown }
					>,
				);
			} else {
				this.stateValueStorage.write(token, name, value);
			}
			entry.values.set(name, SPILLED_STATE_VALUE);
		} else {
			entry.values.set(name, value);
		}
	}

	private clearEntry(token: string, entry: KeyedStateEntry<K>): void {
		for (const [name, value] of entry.values) {
			if (value === SPILLED_STATE_VALUE) {
				this.stateValueStorage!.delete(token, name);
			}
		}
	}

	private clearValue(name: string): void {
		if (!this.hasActiveKey) {
			throw new Error("Keyed state can only be used during a keyed callback");
		}
		const active = this.activeKeyToken!;
		const entry = this.entries.get(active);
		if (!entry) {
			return;
		}
		if (entry.values.get(name) === SPILLED_STATE_VALUE) {
			this.stateValueStorage!.delete(active, name);
		}
		entry.values.delete(name);
		if (entry.values.size === 0) {
			this.entries.delete(active);
		}
	}
}

/**
 * Copies stored values for a caller, so changes to the copy cannot reach
 * state. Primitives cannot change, so a list of them only needs a new array,
 * and a list that is already new (`fresh`) needs no copy at all.
 */
function copyStateList<T>(values: T[], fresh = false): T[] {
	if (!Array.isArray(values) || !values.every(isImmutableCheckpointValue)) {
		return cloneCheckpointState(values);
	}
	return fresh ? values : values.slice();
}

function listAppendError(stateName: string): Error {
	return new Error(`MapState ${stateName} list append requires array values`);
}

export function appendMapListValue<K, T>(
	state: MapState<K, T[]>,
	key: K,
	value: T,
): void {
	if (state.appendToList) {
		state.appendToList(key, value);
		return;
	}
	state.put(key, [...(state.get(key) ?? []), value]);
}

export class OperatorStateBackend implements OperatorStateContext {
	private readonly state: KeyedStateBackend<undefined>;
	private readonly listStateRedistributions = new Map<
		string,
		OperatorListStateRedistribution
	>();
	private readonly broadcastStateNames = new Set<string>();
	private readonly plainMapStateNames = new Set<string>();

	constructor(snapshot?: unknown, stateValueStorage?: StateValueStorage) {
		if (snapshot !== undefined && !isOperatorStateSnapshot(snapshot)) {
			throw new Error("Invalid restored operator state snapshot");
		}
		const restored = snapshot as OperatorStateSnapshot | undefined;
		this.state = new KeyedStateBackend<undefined>(
			restored,
			undefined,
			stateValueStorage,
		);
		for (const [name, kind] of restored?.descriptorKinds ?? []) {
			if (kind === "list") {
				this.listStateRedistributions.set(
					name,
					restored?.listStateRedistributions?.get(name) ?? "even-split",
				);
			}
		}
		for (const [name, redistribution] of restored?.listStateRedistributions ??
			[]) {
			this.listStateRedistributions.set(name, redistribution);
		}
		for (const [name, kind] of restored?.descriptorKinds ?? []) {
			if (kind === "map" && !restored?.broadcastStateNames?.has(name)) {
				this.plainMapStateNames.add(name);
			}
		}
		for (const name of restored?.broadcastStateNames ?? []) {
			this.broadcastStateNames.add(name);
		}
		this.state.setCurrentKey(undefined);
	}

	getState<T>(descriptor: ValueStateDescriptor<T>): ValueState<T> {
		this.requireOperatorStateWithoutTtl(descriptor);
		return this.state.getState(descriptor);
	}

	getListState<T>(descriptor: ListStateDescriptor<T>): ListState<T> {
		return this.getListStateWithRedistribution(descriptor, "even-split");
	}

	getUnionListState<T>(descriptor: ListStateDescriptor<T>): ListState<T> {
		return this.getListStateWithRedistribution(descriptor, "union");
	}

	getMapState<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
	): MapState<UK, UV> {
		this.requireOperatorStateWithoutTtl(descriptor);
		if (this.broadcastStateNames.has(descriptor.name)) {
			throw new Error(
				`Operator map state ${descriptor.name} was restored as broadcast state`,
			);
		}
		this.plainMapStateNames.add(descriptor.name);
		return this.state.getMapState(descriptor);
	}

	getBroadcastState<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
	): BroadcastState<UK, UV> {
		this.requireOperatorStateWithoutTtl(descriptor);
		if (this.plainMapStateNames.has(descriptor.name)) {
			throw new Error(
				`Operator map state ${descriptor.name} was restored as regular map state`,
			);
		}
		this.broadcastStateNames.add(descriptor.name);
		return this.state.getMapState(descriptor);
	}

	snapshot(): OperatorStateSnapshot {
		return {
			...this.state.snapshot(),
			listStateRedistributions: new Map(this.listStateRedistributions),
			...(this.broadcastStateNames.size > 0 && {
				broadcastStateNames: new Set(this.broadcastStateNames),
			}),
		};
	}

	/** Whether this backend can copy its state in batches. */
	get supportsBatchedSnapshots(): boolean {
		return this.state.supportsBatchedSnapshots;
	}

	/** @internal Captures operator metadata alongside a versioned spill view. */
	captureStreamedSnapshot(
		signal?: AbortSignal,
	): CheckpointStreamPlan<OperatorStateSnapshot> | undefined {
		const plan = this.state.captureStreamedSnapshot(signal);
		if (!plan) return undefined;
		return {
			template: {
				...plan.template,
				listStateRedistributions: new Map(this.listStateRedistributions),
				...(this.broadcastStateNames.size > 0 && {
					broadcastStateNames: new Set(this.broadcastStateNames),
				}),
			},
			sections: plan.sections,
		};
	}

	/** Captures operator metadata with the same boundary as its managed state. */
	async snapshotAsync(signal?: AbortSignal): Promise<OperatorStateSnapshot> {
		const metadata = {
			listStateRedistributions: new Map(this.listStateRedistributions),
			...(this.broadcastStateNames.size > 0 && {
				broadcastStateNames: new Set(this.broadcastStateNames),
			}),
		};
		return { ...(await this.state.snapshotAsync(signal)), ...metadata };
	}

	private getListStateWithRedistribution<T>(
		descriptor: ListStateDescriptor<T>,
		redistribution: OperatorListStateRedistribution,
	): ListState<T> {
		this.requireOperatorStateWithoutTtl(descriptor);
		const previous = this.listStateRedistributions.get(descriptor.name);
		if (previous !== undefined && previous !== redistribution) {
			throw new Error(
				`Operator list state ${descriptor.name} was restored with ${previous} ` +
					`redistribution and requested with ${redistribution}`,
			);
		}
		const state = this.state.getListState(descriptor);
		this.listStateRedistributions.set(descriptor.name, redistribution);
		return state;
	}

	private requireOperatorStateWithoutTtl(descriptor: TtlStateDescriptor): void {
		if (descriptor.ttl)
			throw new Error(
				`State TTL is supported for keyed state only: ${descriptor.name}`,
			);
	}
}

export function isOperatorStateSnapshot(
	value: unknown,
): value is OperatorStateSnapshot {
	if (!isKeyedStateSnapshotHeader<undefined>(value)) {
		return false;
	}
	const snapshot = value as OperatorStateSnapshot;
	if (snapshot.ttlConfigurations?.size) return false;
	for (const [token, entry] of (deferredCheckpointEntries(snapshot) ??
		snapshot.entries) as Iterable<
		readonly [string, KeyedStateEntry<undefined>]
	>) {
		if (
			token !== "undefined" ||
			!isKeyedStateEntry(token, entry) ||
			entry.key !== undefined
		) {
			return false;
		}
	}
	const redistributions = snapshot.listStateRedistributions;
	if (redistributions !== undefined && !(redistributions instanceof Map)) {
		return false;
	}
	for (const [name, redistribution] of redistributions ?? []) {
		if (
			typeof name !== "string" ||
			!name.trim() ||
			snapshot.descriptorKinds.get(name) !== "list" ||
			(redistribution !== "even-split" && redistribution !== "union")
		) {
			return false;
		}
	}
	const broadcastStateNames = snapshot.broadcastStateNames;
	if (
		broadcastStateNames !== undefined &&
		!(broadcastStateNames instanceof Set)
	) {
		return false;
	}
	for (const name of broadcastStateNames ?? []) {
		if (
			typeof name !== "string" ||
			!name.trim() ||
			snapshot.descriptorKinds.get(name) !== "map"
		) {
			return false;
		}
	}
	return true;
}

export function rescaleOperatorState(
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
): ReadonlyMap<number | undefined, unknown> {
	validateOperatorStateParallelism(oldParallelism);
	validateOperatorStateParallelism(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error(
			"Operator state rescaling requires state from every saved subtask",
		);
	}
	const orderedSnapshots = orderOperatorSnapshots(states, oldParallelism);
	const descriptors = mergeOperatorDescriptors(orderedSnapshots);
	const { listValues, broadcastMapValues } = collectOperatorStateValues(
		orderedSnapshots,
		descriptors,
	);
	const valuesBySubtask = distributeOperatorStateValues(
		descriptors,
		listValues,
		broadcastMapValues,
		newParallelism,
	);
	const { descriptorKinds, listStateRedistributions, broadcastStateNames } =
		descriptors;
	const result = new Map<number | undefined, unknown>();
	for (let index = 0; index < newParallelism; index += 1) {
		const values = valuesBySubtask[index]!;
		const state: OperatorStateSnapshot = {
			version: 1,
			entries:
				values.size === 0
					? new Map()
					: new Map([["undefined", { key: undefined, values }]]),
			descriptorKinds,
			listStateRedistributions,
			...(broadcastStateNames.size > 0 && {
				broadcastStateNames: new Set(broadcastStateNames),
			}),
		};
		result.set(
			newParallelism === 1 ? undefined : index,
			cloneCheckpointState(state),
		);
	}
	return result;
}

interface MergedOperatorDescriptors {
	readonly descriptorKinds: Map<string, KeyedStateKind>;
	readonly listStateRedistributions: Map<
		string,
		OperatorListStateRedistribution
	>;
	readonly broadcastStateNames: Set<string>;
}

type BroadcastMapValues = Map<
	string,
	Map<string, { readonly key: unknown; readonly value: unknown }>
>;

/** Validates the saved snapshots and orders them by subtask index. */
function orderOperatorSnapshots(
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
): OperatorStateSnapshot[] {
	const orderedSnapshots: OperatorStateSnapshot[] = [];
	for (const [subtaskIndex, value] of states) {
		validateOperatorStateSubtaskIndex(subtaskIndex, oldParallelism);
		if (!isOperatorStateSnapshot(value)) {
			throw new Error(
				"Operator state rescaling requires a valid state snapshot",
			);
		}
		orderedSnapshots[subtaskIndex ?? 0] = value;
	}

	return orderedSnapshots;
}

/** Combines descriptor kinds and modes, rejecting subtasks that disagree. */
function mergeOperatorDescriptors(
	orderedSnapshots: readonly OperatorStateSnapshot[],
): MergedOperatorDescriptors {
	const descriptorKinds = new Map<string, KeyedStateKind>();
	const listStateRedistributions = new Map<
		string,
		OperatorListStateRedistribution
	>();
	const broadcastStateNames = new Set<string>();
	const mapStateModes = new Map<string, "regular" | "broadcast">();
	for (const snapshot of orderedSnapshots) {
		for (const [name, kind] of snapshot.descriptorKinds) {
			const previous = descriptorKinds.get(name);
			if (previous !== undefined && previous !== kind) {
				throw new Error(
					`Operator state ${name} has inconsistent descriptor kinds`,
				);
			}
			descriptorKinds.set(name, kind);
			if (kind === "map") {
				const mode = snapshot.broadcastStateNames?.has(name)
					? "broadcast"
					: "regular";
				const previousMode = mapStateModes.get(name);
				if (previousMode !== undefined && previousMode !== mode) {
					throw new Error(
						`Operator map state ${name} has inconsistent broadcast modes`,
					);
				}
				mapStateModes.set(name, mode);
				if (mode === "broadcast") {
					broadcastStateNames.add(name);
				}
			}
			if (kind === "list") {
				const redistribution =
					snapshot.listStateRedistributions?.get(name) ?? "even-split";
				const previousRedistribution = listStateRedistributions.get(name);
				if (
					previousRedistribution !== undefined &&
					previousRedistribution !== redistribution
				) {
					throw new Error(
						`Operator list state ${name} has inconsistent redistribution modes`,
					);
				}
				listStateRedistributions.set(name, redistribution);
			}
		}
	}

	return { descriptorKinds, listStateRedistributions, broadcastStateNames };
}

/** Gathers list items from every subtask and the shared broadcast maps. */
function collectOperatorStateValues(
	orderedSnapshots: readonly OperatorStateSnapshot[],
	{ descriptorKinds, broadcastStateNames }: MergedOperatorDescriptors,
): {
	readonly listValues: Map<string, unknown[]>;
	readonly broadcastMapValues: BroadcastMapValues;
} {
	const listValues = new Map<string, unknown[]>();
	const broadcastMapValues = new Map<
		string,
		Map<string, { readonly key: unknown; readonly value: unknown }>
	>();
	const seenBroadcastMaps = new Set<string>();
	for (const snapshot of orderedSnapshots) {
		const entry = snapshot.entries.get("undefined");
		for (const name of broadcastStateNames) {
			const restoredValue = entry?.values.get(name);
			if (restoredValue !== undefined && !(restoredValue instanceof Map)) {
				throw new Error(`Broadcast state ${name} is invalid`);
			}
			const values =
				(restoredValue as
					| Map<string, { readonly key: unknown; readonly value: unknown }>
					| undefined) ?? new Map();
			if (seenBroadcastMaps.has(name)) {
				if (!isDeepStrictEqual(broadcastMapValues.get(name), values)) {
					throw new Error(
						`Broadcast state ${name} differs between saved subtasks`,
					);
				}
			} else {
				broadcastMapValues.set(name, cloneCheckpointState(values));
				seenBroadcastMaps.add(name);
			}
		}
		if (!entry) {
			continue;
		}
		for (const [name, value] of entry.values) {
			if (!snapshot.descriptorKinds.has(name)) {
				throw new Error(`Operator state ${name} has no descriptor`);
			}
			const kind = descriptorKinds.get(name);
			if (kind === "list") {
				if (!Array.isArray(value)) {
					throw new Error(`Operator list state ${name} is invalid`);
				}
				const combined = listValues.get(name) ?? [];
				for (const item of cloneCheckpointState(value)) {
					combined.push(item);
				}
				listValues.set(name, combined);
			} else if (kind === "map") {
				if (!(value instanceof Map)) {
					throw new Error(`Operator map state ${name} is invalid`);
				}
				if (value.size === 0) {
					continue;
				}
				if (!broadcastStateNames.has(name)) {
					throw new UnsupportedOperatorStateRedistributionError(name, kind);
				}
				for (const [token, entry] of value) {
					if (
						typeof token !== "string" ||
						!entry ||
						typeof entry !== "object" ||
						!("key" in entry) ||
						!("value" in entry) ||
						keyedValueToken(entry.key) !== token
					) {
						throw new Error(`Operator map state ${name} has an invalid entry`);
					}
				}
			} else if (kind === "value") {
				throw new UnsupportedOperatorStateRedistributionError(name, kind);
			}
		}
	}

	return { listValues, broadcastMapValues };
}

/** Splits or unions list state and copies broadcast maps to each subtask. */
function distributeOperatorStateValues(
	{ descriptorKinds, listStateRedistributions }: MergedOperatorDescriptors,
	listValues: ReadonlyMap<string, unknown[]>,
	broadcastMapValues: BroadcastMapValues,
	newParallelism: number,
): Map<string, unknown>[] {
	const valuesBySubtask = Array.from(
		{ length: newParallelism },
		() => new Map<string, unknown>(),
	);
	for (const [name, kind] of descriptorKinds) {
		if (kind !== "list") {
			continue;
		}
		const values = listValues.get(name) ?? [];
		const redistribution = listStateRedistributions.get(name) ?? "even-split";
		if (redistribution === "union") {
			for (const subtaskValues of valuesBySubtask) {
				if (values.length > 0) {
					subtaskValues.set(name, cloneCheckpointState(values));
				}
			}
			continue;
		}
		const partitions = Array.from(
			{ length: newParallelism },
			() => [] as unknown[],
		);
		values.forEach((value, index) => {
			partitions[index % newParallelism]?.push(cloneCheckpointState(value));
		});
		for (let index = 0; index < newParallelism; index += 1) {
			const partition = partitions[index];
			if (partition && partition.length > 0) {
				valuesBySubtask[index]?.set(name, partition);
			}
		}
	}

	for (const [name, values] of broadcastMapValues) {
		for (const subtaskValues of valuesBySubtask) {
			subtaskValues.set(name, cloneCheckpointState(values));
		}
	}

	return valuesBySubtask;
}

/**
 * Returns the string that identifies a key in keyed state, key-group
 * routing, checkpoints, and savepoints. Tokens are persisted and compared
 * across processes. Changes to key equality or token encoding must account
 * for previously saved state.
 */
export function keyedValueToken(value: unknown): string {
	if (typeof value === "string") {
		return jsonEscapedCharacter.test(value)
			? `string:${JSON.stringify(value)}`
			: `string:"${value}"`;
	}
	if (typeof value === "number") return numberKeyToken(value);
	const token = primitiveKeyToken(value);
	if (token !== undefined) return token;
	if (Array.isArray(value)) {
		const arrayToken = primitiveArrayKeyToken(value);
		if (arrayToken !== undefined) return arrayToken;
	}
	return encodeKey(value, undefined);
}

/**
 * Matches the characters `JSON.stringify` escapes in a string: control
 * characters, quotes, backslashes, and surrogates, which it escapes when
 * unpaired. Paired surrogates also match and take the slow path.
 */
// biome-ignore lint/suspicious/noControlCharactersInRegex: these are the characters JSON escapes.
const jsonEscapedCharacter = /[\u0000-\u001f"\\\ud800-\udfff]/;

/** `JSON.stringify(value)` for a string, without the call when nothing needs escaping. */
function quoteKeyString(value: string): string {
	return jsonEscapedCharacter.test(value)
		? JSON.stringify(value)
		: `"${value}"`;
}

/** The token of a primitive key, or `undefined` for any other value. */
function primitiveKeyToken(value: unknown): string | undefined {
	if (value === null) return "null";
	switch (typeof value) {
		case "string":
			return jsonEscapedCharacter.test(value)
				? `string:${JSON.stringify(value)}`
				: `string:"${value}"`;
		case "number":
			return numberKeyToken(value);
		case "undefined":
			return "undefined";
		case "boolean":
			return value ? "boolean:true" : "boolean:false";
		case "bigint":
			return `bigint:${value.toString()}`;
	}
	return undefined;
}

function numberKeyToken(value: number): string {
	if (
		value > 0 &&
		value < SMALL_INTEGER_KEY_TOKENS.length &&
		Number.isInteger(value)
	) {
		return SMALL_INTEGER_KEY_TOKENS[value]!;
	}
	if (value === 0) return "number:0";
	if (Number.isNaN(value)) return "number:NaN";
	if (value === Number.POSITIVE_INFINITY) return "number:+Infinity";
	return `number:${value}`;
}

/**
 * The token of an array of primitives, such as a tuple key, built without
 * the general encoder. Returns `undefined` when an item is not a primitive.
 */
function primitiveArrayKeyToken(value: readonly unknown[]): string | undefined {
	if (value.length === 1 && !(0 in value)) return "array:[hole]";
	let token = "array:[";
	for (let index = 0; index < value.length; index += 1) {
		const item = value[index];
		const itemToken =
			item === undefined && !(index in value) ? "" : primitiveKeyToken(item);
		if (itemToken === undefined) return undefined;
		token += index === 0 ? itemToken : `,${itemToken}`;
	}
	return `${token}]`;
}

export function isKeyedStateSnapshot<K>(
	value: unknown,
): value is KeyedStateSnapshot<K> {
	if (!isKeyedStateSnapshotHeader<K>(value)) return false;
	for (const [token, entry] of deferredCheckpointEntries(value) ??
		value.entries) {
		if (!isKeyedStateEntry(token, entry)) return false;
	}
	return true;
}

/** Validates metadata without walking the potentially large keyed entries. */
export function isKeyedStateSnapshotHeader<K>(
	value: unknown,
): value is KeyedStateSnapshot<K> {
	if (!value || typeof value !== "object") {
		return false;
	}
	const snapshot = checkpointStateHeader(value) as Partial<
		KeyedStateSnapshot<K>
	>;
	if (
		snapshot.version !== 1 ||
		!(snapshot.entries instanceof Map) ||
		!(snapshot.descriptorKinds instanceof Map)
	) {
		return false;
	}
	for (const [name, kind] of snapshot.descriptorKinds) {
		if (
			typeof name !== "string" ||
			!name.trim() ||
			(kind !== "value" && kind !== "list" && kind !== "map")
		) {
			return false;
		}
	}
	if (
		snapshot.ttlConfigurations !== undefined &&
		!(snapshot.ttlConfigurations instanceof Map)
	)
		return false;
	for (const [name, config] of snapshot.ttlConfigurations ?? []) {
		if (
			typeof name !== "string" ||
			!snapshot.descriptorKinds.has(name) ||
			!isResolvedStateTtl(config)
		)
			return false;
	}
	return true;
}

/** Validates one keyed snapshot entry without traversing the other entries. */
export function isKeyedStateEntry(token: unknown, entry: unknown): boolean {
	if (
		typeof token !== "string" ||
		!entry ||
		typeof entry !== "object" ||
		!((entry as Partial<KeyedStateEntry<unknown>>).values instanceof Map)
	)
		return false;
	try {
		return keyedValueToken((entry as KeyedStateEntry<unknown>).key) === token;
	} catch {
		return false;
	}
}

function validateStateName(name: string): void {
	if (!name.trim()) {
		throw new TypeError("Keyed state descriptor name must not be empty");
	}
}

function validateOperatorStateParallelism(parallelism: number): void {
	if (!Number.isSafeInteger(parallelism) || parallelism < 1) {
		throw new RangeError(
			"Operator state parallelism must be a positive safe integer",
		);
	}
}

function validateOperatorStateSubtaskIndex(
	subtaskIndex: number | undefined,
	parallelism: number,
): void {
	if (
		(parallelism === 1 && subtaskIndex !== undefined) ||
		(parallelism > 1 &&
			(subtaskIndex === undefined ||
				!Number.isSafeInteger(subtaskIndex) ||
				subtaskIndex < 0 ||
				subtaskIndex >= parallelism))
	) {
		throw new Error(
			"Operator state snapshot has an invalid saved subtask index",
		);
	}
}

/**
 * Encodes any supported key. `ancestors` holds the objects that enclose
 * `value`, to reject cycles. It is created only when the encoder descends
 * from an object into another object, so keys whose objects hold only
 * primitives need no set.
 */
function encodeKey(value: unknown, ancestors: Set<object> | undefined): string {
	const token = primitiveKeyToken(value);
	if (token !== undefined) return token;
	if (typeof value !== "object") {
		throw new TypeError("Stream keys must be deterministic cloneable values");
	}
	return encodeObjectKey(value as object, ancestors);
}

function encodeObjectKey(
	value: object,
	ancestors: Set<object> | undefined,
): string {
	if (isSqlDecimal(value)) return `decimal:${decimalKey(value)}`;
	if (ancestors?.has(value)) {
		throw new TypeError("Stream keys must not contain cycles");
	}
	if (value instanceof Date) {
		return `date:${Number.isNaN(value.getTime()) ? "invalid" : value.toISOString()}`;
	}
	let path = ancestors;
	let entered = false;
	const encodeItem = (item: unknown): string => {
		const token = primitiveKeyToken(item);
		if (token !== undefined) return token;
		if (!entered) {
			path ??= new Set();
			path.add(value);
			entered = true;
		}
		return encodeKey(item, path);
	};
	try {
		if (Array.isArray(value)) {
			if (value.length === 1 && !(0 in value)) return "array:[hole]";
			const items = Array.from({ length: value.length }, (_, index) =>
				index in value ? encodeItem(value[index]) : "",
			);
			return `array:[${items.join(",")}]`;
		}
		if (value instanceof Map) {
			const entries = [...value]
				.map(([key, item]) => `${encodeItem(key)}=>${encodeItem(item)}`)
				.sort();
			return `map:{${entries.join(",")}}`;
		}
		if (value instanceof Set) {
			const entries = [...value].map(encodeItem).sort();
			return `set:{${entries.join(",")}}`;
		}
		const prototype = Object.getPrototypeOf(value);
		if (prototype !== Object.prototype && prototype !== null) {
			throw new TypeError(
				"Stream object keys must be plain objects or supported collections",
			);
		}
		const names = Object.keys(value);
		if (names.length === 0) return "object:{}";
		if (names.length === 1) {
			const name = names[0]!;
			return `object:{${quoteKeyString(name)}:${encodeItem((value as Record<string, unknown>)[name])}}`;
		}
		if (names.length === 2) {
			let first = names[0]!;
			let second = names[1]!;
			if (first > second) [first, second] = [second, first];
			const record = value as Record<string, unknown>;
			return `object:{${quoteKeyString(first)}:${encodeItem(record[first])},${quoteKeyString(second)}:${encodeItem(record[second])}}`;
		}
		names.sort();
		let token = "object:{";
		for (let index = 0; index < names.length; index += 1) {
			const name = names[index]!;
			const item = encodeItem((value as Record<string, unknown>)[name]);
			token += `${index === 0 ? "" : ","}${quoteKeyString(name)}:${item}`;
		}
		return `${token}}`;
	} finally {
		if (entered) path!.delete(value);
	}
}
