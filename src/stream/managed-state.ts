import {
	cloneCheckpointState,
	isImmutableCheckpointValue,
} from "./checkpoint-storage.js";
import { isDeepStrictEqual } from "node:util";
import { MetricRegistry } from "./metrics.js";
import type { MetricGroup } from "./metrics.js";
export { FileSpillStateBackend } from "./file-spill-state.js";
export type { FileSpillStateBackendOptions } from "./file-spill-state.js";

const SMALL_INTEGER_KEY_TOKENS = Array.from(
	{ length: 4_096 },
	(_, value) => `number:${value}`,
);

export type KeyedStateKind = "value" | "list" | "map";

export interface StateValueStorage {
	read(keyToken: string, stateName: string): unknown;
	write(keyToken: string, stateName: string, value: unknown): void;
	delete(keyToken: string, stateName: string): void;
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
	};
}

export interface StateStorageScope {
	readonly jobName: string;
	readonly executionId: string;
	/** Unique identifier for storage cleanup when jobs share a backend instance. */
	readonly storageExecutionId?: string;
	readonly operatorId: number;
	readonly subtaskIndex?: number;
	readonly workerIndex?: number;
	readonly storeName: string;
}

export interface StateBackend {
	createStateStorage(scope: StateStorageScope): StateValueStorage;
	cleanupExecution?(executionId: string, storageExecutionId?: string): void;
}

export class ValueStateDescriptor<T> {
	readonly kind = "value" as const;
	declare readonly __stateType?: (value: T) => T;

	constructor(
		readonly name: string,
		readonly defaultValue?: T,
	) {
		validateStateName(name);
	}
}

export class ListStateDescriptor<T> {
	readonly kind = "list" as const;
	declare readonly __stateType?: (value: T) => T;

	constructor(readonly name: string) {
		validateStateName(name);
	}
}

export class MapStateDescriptor<UK, UV> {
	readonly kind = "map" as const;
	// Takes and returns both types, so a descriptor is invariant in each.
	declare readonly __stateType?: (key: UK, value: UV) => readonly [UK, UV];

	constructor(readonly name: string) {
		validateStateName(name);
	}
}

export interface ValueState<T> {
	value(): T | undefined;
	update(value: T | undefined): void;
	clear(): void;
}

export interface ListState<T> {
	get(): readonly T[];
	add(value: T): void;
	addAll(values: Iterable<T>): void;
	update(values: Iterable<T>): void;
	isEmpty(): boolean;
	clear(): void;
}

export interface MapState<UK, UV> {
	get(key: UK): UV | undefined;
	put(key: UK, value: UV): void;
	putAll(values: Iterable<readonly [UK, UV]>): void;
	remove(key: UK): void;
	contains(key: UK): boolean;
	entries(): Iterable<readonly [UK, UV]>;
	entriesWhere(
		predicate: (key: UK, value: UV) => boolean,
	): Iterable<readonly [UK, UV]>;
	appendToList?(
		key: UK,
		value: UV extends readonly (infer Item)[] ? Item : never,
	): void;
	keys(): Iterable<UK>;
	values(): Iterable<UV>;
	isEmpty(): boolean;
	clear(): void;
}

export interface ReadOnlyBroadcastState<UK, UV> {
	get(key: UK): UV | undefined;
	contains(key: UK): boolean;
	entries(): Iterable<readonly [UK, UV]>;
	keys(): Iterable<UK>;
	values(): Iterable<UV>;
	isEmpty(): boolean;
}

/** Any map state descriptor, whatever its key and value types. */
export interface AnyMapStateDescriptor {
	readonly kind: "map";
	readonly name: string;
	readonly __stateType?: (key: never, value: never) => unknown;
}

/** Any value state descriptor, whatever its value type. */
export interface AnyValueStateDescriptor {
	readonly kind: "value";
	readonly name: string;
	readonly defaultValue?: unknown;
	readonly __stateType?: (value: never) => unknown;
}

/** Any list state descriptor, whatever its element type. */
export interface AnyListStateDescriptor {
	readonly kind: "list";
	readonly name: string;
	readonly __stateType?: (value: never) => unknown;
}

/** Any value, list, or map state descriptor, whatever its types. */
export type ManagedStateDescriptor =
	| AnyValueStateDescriptor
	| AnyListStateDescriptor
	| AnyMapStateDescriptor;

export type ManagedStateValue<Descriptor extends ManagedStateDescriptor> =
	Descriptor extends ValueStateDescriptor<infer T>
		? ValueState<T>
		: Descriptor extends ListStateDescriptor<infer T>
			? ListState<T>
			: Descriptor extends MapStateDescriptor<infer K, infer V>
				? MapState<K, V>
				: never;

export type KeyedStateFunction<K, Descriptor extends ManagedStateDescriptor> = (
	key: K,
	state: ManagedStateValue<Descriptor>,
) => void | PromiseLike<void>;

export interface BroadcastState<UK, UV> extends ReadOnlyBroadcastState<UK, UV> {
	put(key: UK, value: UV): void;
	putAll(values: Iterable<readonly [UK, UV]>): void;
	remove(key: UK): void;
	clear(): void;
}

export interface ManagedStateContext {
	getState<T>(descriptor: ValueStateDescriptor<T>): ValueState<T>;
	getListState<T>(descriptor: ListStateDescriptor<T>): ListState<T>;
	getMapState<UK, UV>(descriptor: MapStateDescriptor<UK, UV>): MapState<UK, UV>;
}

// biome-ignore lint/correctness/noUnusedVariables: K names the key type for callers.
export interface KeyedStateContext<K> extends ManagedStateContext {
	getMetricGroup(): MetricGroup;
}

export interface OperatorStateContext extends ManagedStateContext {
	getUnionListState<T>(descriptor: ListStateDescriptor<T>): ListState<T>;
}

interface KeyedStateEntry<K> {
	readonly key: K;
	readonly values: Map<string, unknown>;
}

const SPILLED_STATE_VALUE = Symbol("spilled-state-value");

export interface KeyedStateSnapshot<K> {
	readonly version: 1;
	readonly entries: ReadonlyMap<string, KeyedStateEntry<K>>;
	readonly descriptorKinds: ReadonlyMap<string, KeyedStateKind>;
}

export type OperatorListStateRedistribution = "even-split" | "union";

export interface OperatorStateSnapshot extends KeyedStateSnapshot<undefined> {
	readonly listStateRedistributions?: ReadonlyMap<
		string,
		OperatorListStateRedistribution
	>;
	readonly broadcastStateNames?: ReadonlySet<string>;
}

/** Operator state of a kind that cannot move to a different parallelism. */
export class UnsupportedOperatorStateRedistributionError extends Error {
	constructor(stateName: string, kind: KeyedStateKind) {
		super(`Operator ${kind} state ${stateName} cannot be redistributed`);
		this.name = "UnsupportedOperatorStateRedistributionError";
	}
}

export class KeyedStateBackend<K> implements KeyedStateContext<K> {
	private readonly entries = new Map<string, KeyedStateEntry<K>>();
	private readonly descriptorKinds = new Map<string, KeyedStateKind>();
	private activeKey: { readonly token: string; readonly key: K } | undefined;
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
		this.activeKey = { token: keyedValueToken(key), key };
	}

	clearCurrentKey(): void {
		this.activeKey = undefined;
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
					target = { key: cloneCheckpointState(targetKey), values: new Map() };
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
			.map(({ key }) => cloneCheckpointState(key));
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
				const values = this.entries.get(active.token)?.values;
				if (!values?.has(descriptor.name)) {
					return descriptor.defaultValue === undefined
						? undefined
						: cloneCheckpointState(descriptor.defaultValue);
				}
				return cloneCheckpointState(
					this.readStateValue(
						active.token,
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
			add: (value) => {
				const stored = this.currentStateValue(descriptor.name);
				const list = stored === undefined ? [] : (stored as T[]);
				list.push(cloneCheckpointState(value));
				this.setCurrentStateValue(descriptor.name, list);
			},
			addAll: (items) => {
				const additions = [...items].map(cloneCheckpointState);
				if (additions.length === 0) {
					return;
				}
				const stored = this.currentStateValue(descriptor.name);
				const list = stored === undefined ? [] : (stored as T[]);
				// A loop, not push(...additions): spread arguments overflow the
				// stack for large batches.
				for (const addition of additions) list.push(addition);
				this.setCurrentStateValue(descriptor.name, list);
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
			? this.readStateValue(active.token, stateName, values.get(stateName))
			: undefined;
		if (stored === undefined && create) {
			const map = new Map<string, { key: UK; value: UV }>();
			this.writeStateValue(
				active.token,
				this.entries.get(active.token)!,
				stateName,
				map,
			);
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
					throw new Error(
						`MapState ${descriptor.name} list append requires array values`,
					);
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
					? store.get(active.token, name, keyedValueToken(key))
					: undefined;
				return stored === undefined
					? undefined
					: cloneCheckpointState(stored.value as UV);
			},
			put: (key, value) => putEntry(activeKey(true)!.token, key, value),
			putAll: (items) => {
				const additions = [...items];
				if (additions.length === 0) return;
				const { token } = activeKey(true)!;
				for (const [key, value] of additions) putEntry(token, key, value);
			},
			appendToList: (key, value) => {
				const active = activeKey(true)!;
				const token = keyedValueToken(key);
				const stored = store.get(active.token, name, token);
				const list = stored?.value ?? [];
				if (!Array.isArray(list)) {
					throw new Error(`MapState ${name} list append requires array values`);
				}
				store.put(active.token, name, token, {
					key: stored?.key ?? cloneCheckpointState(key),
					value: [...list, cloneCheckpointState(value)],
				});
			},
			remove: (key) => {
				const active = activeKey(false);
				if (
					active &&
					store.delete(active.token, name, keyedValueToken(key)) &&
					store.size(active.token, name) === 0
				) {
					this.clearValue(name);
				}
			},
			contains: (key) => {
				const active = activeKey(false);
				return active
					? store.has(active.token, name, keyedValueToken(key))
					: false;
			},
			isEmpty: () => {
				const active = activeKey(false);
				return !active || store.size(active.token, name) === 0;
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
				key: cloneCheckpointState(entry.key),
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
		const active = this.activeKey;
		if (!active) {
			throw new Error("Keyed state can only be used during a keyed callback");
		}
		let entry = this.entries.get(active.token);
		if (!entry && create) {
			entry = { key: cloneCheckpointState(active.key), values: new Map() };
			this.entries.set(active.token, entry);
		}
		return entry?.values;
	}

	private requireActiveKey(): { readonly token: string; readonly key: K } {
		const active = this.activeKey;
		if (!active) {
			throw new Error("Keyed state can only be used during a keyed callback");
		}
		return active;
	}

	private currentStateValue(name: string): unknown | undefined {
		const active = this.requireActiveKey();
		const entry = this.entries.get(active.token);
		if (!entry?.values.has(name)) return undefined;
		return this.readStateValue(active.token, name, entry.values.get(name));
	}

	private setCurrentStateValue(name: string, value: unknown): void {
		const active = this.requireActiveKey();
		const values = this.valuesForCurrentKey(true)!;
		const entry = this.entries.get(active.token)!;
		this.writeStateValue(active.token, entry, name, value);
		if (!values.has(name)) values.set(name, value);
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
		const active = this.activeKey;
		if (!active) {
			throw new Error("Keyed state can only be used during a keyed callback");
		}
		const entry = this.entries.get(active.token);
		if (!entry) {
			return;
		}
		if (entry.values.get(name) === SPILLED_STATE_VALUE) {
			this.stateValueStorage!.delete(active.token, name);
		}
		entry.values.delete(name);
		if (entry.values.size === 0) {
			this.entries.delete(active.token);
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

export function keyedValueToken(value: unknown): string {
	if (value === null) return "null";
	switch (typeof value) {
		case "undefined":
			return "undefined";
		case "boolean":
			return `boolean:${value}`;
		case "string":
			return `string:${JSON.stringify(value)}`;
		case "bigint":
			return `bigint:${value.toString()}`;
		case "number":
			if (Number.isNaN(value)) return "number:NaN";
			if (value === Number.POSITIVE_INFINITY) return "number:+Infinity";
			if (value === Number.NEGATIVE_INFINITY) return "number:-Infinity";
			if (Object.is(value, -0)) return "number:-0";
			if (
				Number.isSafeInteger(value) &&
				value >= 0 &&
				value < SMALL_INTEGER_KEY_TOKENS.length
			) {
				return SMALL_INTEGER_KEY_TOKENS[value]!;
			}
			return `number:${value}`;
	}
	return encodeKey(value, new Set());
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

type EncodableKey =
	| null
	| undefined
	| boolean
	| string
	| bigint
	| number
	| symbol
	| object
	| ((...args: never[]) => unknown);

function encodeKey(value: unknown, ancestors: Set<object>): string {
	const key = value as EncodableKey;
	if (key === null) {
		return "null";
	}
	switch (typeof key) {
		case "undefined":
			return "undefined";
		case "boolean":
			return `boolean:${key}`;
		case "string":
			return `string:${JSON.stringify(key)}`;
		case "bigint":
			return `bigint:${key.toString()}`;
		case "number":
			if (Number.isNaN(key)) return "number:NaN";
			if (key === Number.POSITIVE_INFINITY) return "number:+Infinity";
			if (key === Number.NEGATIVE_INFINITY) return "number:-Infinity";
			if (Object.is(key, -0)) return "number:-0";
			return `number:${key}`;
		case "symbol":
		case "function":
			throw new TypeError("Stream keys must be deterministic cloneable values");
		case "object":
			return encodeObjectKey(key, ancestors);
	}
}

function encodeObjectKey(value: object, ancestors: Set<object>): string {
	if (ancestors.has(value)) {
		throw new TypeError("Stream keys must not contain cycles");
	}
	if (value instanceof Date) {
		return `date:${Number.isNaN(value.getTime()) ? "invalid" : value.toISOString()}`;
	}
	ancestors.add(value);
	try {
		if (Array.isArray(value)) {
			return `array:[${value.map((item) => encodeKey(item, ancestors)).join(",")}]`;
		}
		if (value instanceof Map) {
			const entries = [...value]
				.map(
					([key, item]) =>
						`${encodeKey(key, ancestors)}=>${encodeKey(item, ancestors)}`,
				)
				.sort();
			return `map:{${entries.join(",")}}`;
		}
		if (value instanceof Set) {
			const entries = [...value]
				.map((item) => encodeKey(item, ancestors))
				.sort();
			return `set:{${entries.join(",")}}`;
		}
		const prototype = Object.getPrototypeOf(value);
		if (prototype !== Object.prototype && prototype !== null) {
			throw new TypeError(
				"Stream object keys must be plain objects or supported collections",
			);
		}
		const entries = Object.keys(value)
			.sort()
			.map(
				(key) =>
					`${JSON.stringify(key)}:${encodeKey((value as Record<string, unknown>)[key], ancestors)}`,
			);
		return `object:{${entries.join(",")}}`;
	} finally {
		ancestors.delete(value);
	}
}
