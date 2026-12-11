import {
	cloneCheckpointState,
	isImmutableCheckpointValue,
} from "./checkpoint-values.js";
import { isDeepStrictEqual, types as utilTypes } from "node:util";
import { MetricRegistry } from "./metrics.js";
import type { MetricGroup } from "./metrics.js";
export { FileSpillStateBackend } from "./file-spill-state.js";
export type { FileSpillStateBackendOptions } from "./file-spill-state.js";

const SMALL_INTEGER_KEY_TOKENS = Array.from(
	{ length: 4_096 },
	(_, value) => `number:${value}`,
);

/** Copies flat keys directly; nested keys keep structured-clone semantics. */
function cloneStateKey<K>(key: K): K {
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

/**
 * Holds the state values of one operator subtask store outside the heap,
 * for a custom `StateBackend`. The runtime keeps the keys in memory and
 * reads and writes each value by key token and state name. Every call is
 * synchronous. The runtime may change a value it read before writing it
 * back, and it always writes after a change.
 */
export interface StateValueStorage {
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
export class ValueStateDescriptor<T> {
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
		readonly name: string,
		/** What `value()` returns, as a copy, for a key with no value. */
		readonly defaultValue?: T,
	) {
		validateStateName(name);
	}
}

/** Describes a list state: a list of values per key, or per operator subtask. */
export class ListStateDescriptor<T> {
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
		readonly name: string,
	) {
		validateStateName(name);
	}
}

/**
 * Describes a map state: a map per key, or per operator subtask. It also
 * describes broadcast state.
 */
export class MapStateDescriptor<UK, UV> {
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
		readonly name: string,
	) {
		validateStateName(name);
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

/** Any map state descriptor, whatever its key and value types. */
export interface AnyMapStateDescriptor {
	/** Marks the descriptor as map state. */
	readonly kind: "map";
	/** The state's name. */
	readonly name: string;
	/** Type marker only; never set at runtime. */
	readonly __stateType?: (key: never, value: never) => unknown;
}

/** Any value state descriptor, whatever its value type. */
export interface AnyValueStateDescriptor {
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
export interface AnyListStateDescriptor {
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
	private readonly descriptorKinds = new Map<string, KeyedStateKind>();
	private activeKeyToken: string | undefined;
	private activeKeyValue: K | undefined;
	private hasActiveKey = false;
	private readonly metricGroup: MetricGroup;

	constructor(
		snapshot?: unknown,
		metricGroup?: MetricGroup,
		private readonly stateValueStorage?: StateValueStorage,
	) {
		this.metricGroup =
			metricGroup ?? new MetricRegistry().rootGroup.addGroup("unscoped");
		if (snapshot === undefined) {
			return;
		}
		if (!isKeyedStateSnapshot<K>(snapshot)) {
			throw new Error("Invalid restored keyed state snapshot");
		}
		const cloned = cloneCheckpointState(snapshot);
		for (const [name, kind] of cloned.descriptorKinds) {
			this.descriptorKinds.set(name, kind);
		}
		for (const [token, entry] of cloned.entries) {
			const restoredEntry: KeyedStateEntry<K> = {
				key: entry.key,
				values: new Map(),
			};
			this.entries.set(token, restoredEntry);
			for (const [name, value] of entry.values) {
				this.writeStateValue(token, restoredEntry, name, value);
			}
		}
	}

	setCurrentKey(key: K): void {
		this.activeKeyToken = keyedValueToken(key);
		this.activeKeyValue = key;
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
		for (const sourceKey of sourceKeys) {
			const sourceToken = keyedValueToken(sourceKey);
			if (sourceToken === targetToken) continue;
			const source = this.entries.get(sourceToken);
			if (!source) continue;

			for (const [name, storedSourceValue] of source.values) {
				const kind = this.descriptorKinds.get(name);
				const sourceValue = this.readStateValue(
					sourceToken,
					name,
					storedSourceValue,
				);
				let target = this.entries.get(targetToken);
				if (!target) {
					target = { key: cloneStateKey(targetKey), values: new Map() };
					this.entries.set(targetToken, target);
				}
				const targetHasValue = target.values.has(name);
				const targetValue = targetHasValue
					? this.readStateValue(targetToken, name, target.values.get(name))
					: undefined;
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
		this.registerDescriptor(descriptor.name, descriptor.kind);
		const keys = [...this.entries.values()]
			.filter(({ values }) => values.has(descriptor.name))
			.map(({ key }) => cloneStateKey(key));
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
		this.registerDescriptor(descriptor.name, descriptor.kind);
		return {
			value: () => {
				const active = this.requireActiveKey();
				const values = this.entries.get(active)?.values;
				if (!values?.has(descriptor.name)) {
					return descriptor.defaultValue === undefined
						? undefined
						: cloneCheckpointState(descriptor.defaultValue);
				}
				return cloneCheckpointState(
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
				this.setCurrentStateValue(descriptor.name, cloneCheckpointState(value));
			},
			clear: () => this.clearValue(descriptor.name),
		};
	}

	getMetricGroup(): MetricGroup {
		return this.metricGroup;
	}

	getListState<T>(descriptor: ListStateDescriptor<T>): ListState<T> {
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
		const putEntries = (items: Iterable<readonly [UK, UV]>) => {
			const map = readMap(true)!;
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
				const map = readMap(true)!;
				const token = keyedValueToken(key);
				let stored = map.get(token);
				if (!stored) {
					stored = {
						key: cloneCheckpointState(key),
						value: [] as unknown as UV,
					};
					map.set(token, stored);
				}
				if (!Array.isArray(stored.value)) {
					throw listAppendError(descriptor.name);
				}
				(stored.value as unknown[]).push(cloneCheckpointState(value));
				this.setCurrentStateValue(descriptor.name, map);
			},
			remove: (key) => {
				const map = readMap(false);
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
				for (const entry of stored?.values() ?? []) {
					// The predicate gets copies, as with spilled state, so it
					// cannot change stored values on any backend.
					const key = cloneCheckpointState(entry.key);
					const value = cloneCheckpointState(entry.value);
					if (!predicate(key, value)) continue;
					yield [key, value] as const;
				}
			},
		};
	}

	snapshot(): KeyedStateSnapshot<K> {
		// Keys and values are stored as copies that share no objects, so copying
		// each one alone gives the same snapshot as cloning them all at once,
		// and skips the ones that are immutable.
		const entries = new Map<string, KeyedStateEntry<K>>();
		for (const [token, entry] of this.entries) {
			const values = new Map<string, unknown>();
			for (const [name, value] of entry.values) {
				values.set(
					name,
					cloneCheckpointState(this.readStateValue(token, name, value)),
				);
			}
			entries.set(token, {
				key: cloneStateKey(entry.key),
				values,
			});
		}
		return {
			version: 1 as const,
			entries,
			descriptorKinds: new Map(this.descriptorKinds),
		};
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
				key: cloneStateKey(this.activeKeyValue as K),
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
		const list = stored === undefined ? [] : (stored as unknown[]);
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

	private getListStateWithRedistribution<T>(
		descriptor: ListStateDescriptor<T>,
		redistribution: OperatorListStateRedistribution,
	): ListState<T> {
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
}

export function isOperatorStateSnapshot(
	value: unknown,
): value is OperatorStateSnapshot {
	if (!isKeyedStateSnapshot<undefined>(value)) {
		return false;
	}
	const snapshot = value as OperatorStateSnapshot;
	for (const [token, entry] of snapshot.entries) {
		if (token !== "undefined" || entry.key !== undefined) {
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
 * across processes, so their format must never change: equal keys must
 * keep producing the same token as every earlier build.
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
	if (value === 0) return Object.is(value, -0) ? "number:-0" : "number:0";
	if (Number.isNaN(value)) return "number:NaN";
	if (value === Number.POSITIVE_INFINITY) return "number:+Infinity";
	return `number:${value}`;
}

/**
 * The token of an array of primitives, such as a tuple key, built without
 * the general encoder. Returns `undefined` when an item is not a primitive.
 */
function primitiveArrayKeyToken(value: readonly unknown[]): string | undefined {
	let token = "array:[";
	for (let index = 0; index < value.length; index += 1) {
		const item = value[index];
		// The general encoder maps the array, which skips holes and leaves
		// them empty in the joined token.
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
	if (!value || typeof value !== "object") {
		return false;
	}
	const snapshot = value as Partial<KeyedStateSnapshot<K>>;
	if (
		snapshot.version !== 1 ||
		!(snapshot.entries instanceof Map) ||
		!(snapshot.descriptorKinds instanceof Map)
	) {
		return false;
	}
	for (const [token, entry] of snapshot.entries) {
		if (
			typeof token !== "string" ||
			!entry ||
			typeof entry !== "object" ||
			!(entry.values instanceof Map)
		) {
			return false;
		}
		try {
			if (keyedValueToken(entry.key) !== token) {
				return false;
			}
		} catch {
			return false;
		}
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
	return true;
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
			return `array:[${value.map(encodeItem).join(",")}]`;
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
