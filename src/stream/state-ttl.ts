import { cloneCheckpointState } from "./checkpoint-values.js";
import type { ListState, MapState, ValueState } from "./managed-state.js";

/** Processing-time expiration for managed state. */
export interface StateTtlConfig {
	/** Time since the last write or configured read, in milliseconds. */
	readonly ttlMs: number;
	/** Refresh the expiration time on reads as well as writes. Defaults to false. */
	readonly updateOnRead?: boolean;
	/** Controls the first read of an expired value. Defaults to hiding it. */
	readonly visibility?:
		| "never-return-expired"
		| "return-expired-if-not-cleaned-up";
}

export type ResolvedStateTtlConfig = Required<StateTtlConfig>;

export interface TtlValue<T> {
	readonly timestamp: number;
	readonly value: T;
}

export function resolveStateTtl(
	config: StateTtlConfig,
): ResolvedStateTtlConfig {
	if (!config || !Number.isSafeInteger(config.ttlMs) || config.ttlMs <= 0)
		throw new RangeError(
			"State TTL must be a positive safe integer in milliseconds",
		);
	if (
		config.updateOnRead !== undefined &&
		typeof config.updateOnRead !== "boolean"
	)
		throw new TypeError("State TTL updateOnRead must be a boolean");
	const visibility = config.visibility ?? "never-return-expired";
	if (
		visibility !== "never-return-expired" &&
		visibility !== "return-expired-if-not-cleaned-up"
	)
		throw new TypeError("Invalid state TTL visibility");
	return Object.freeze({
		ttlMs: config.ttlMs,
		updateOnRead: config.updateOnRead ?? false,
		visibility,
	});
}

function stamped<T>(value: T, timestamp = Date.now()): TtlValue<T> {
	return { timestamp, value };
}

export function isStateTtlExpired<T>(
	entry: TtlValue<T>,
	config: ResolvedStateTtlConfig,
	now: number,
): boolean {
	if (
		!entry ||
		!Number.isSafeInteger(entry.timestamp) ||
		!Object.hasOwn(entry, "value")
	)
		throw new Error("Invalid state TTL value");
	return now - entry.timestamp >= config.ttlMs;
}

export function ttlValueState<T>(
	raw: ValueState<TtlValue<T>>,
	config: ResolvedStateTtlConfig,
	defaultValue: T | undefined,
): ValueState<T> {
	return {
		value() {
			const entry = raw.value();
			if (entry === undefined) return cloneCheckpointState(defaultValue);
			const now = Date.now();
			if (isStateTtlExpired(entry, config, now)) {
				raw.clear();
				return config.visibility === "return-expired-if-not-cleaned-up"
					? entry.value
					: cloneCheckpointState(defaultValue);
			}
			if (config.updateOnRead) raw.update(stamped(entry.value, now));
			return entry.value;
		},
		update(value) {
			raw.update(value === undefined ? undefined : stamped(value));
		},
		clear: () => raw.clear(),
	};
}

export function ttlListState<T>(
	raw: ListState<TtlValue<T>>,
	config: ResolvedStateTtlConfig,
): ListState<T> {
	const read = (): T[] => {
		const entries = raw.get();
		const now = Date.now();
		const visible: T[] = [];
		const retained: TtlValue<T>[] = [];
		let changed = false;
		for (const entry of entries) {
			if (isStateTtlExpired(entry, config, now)) {
				changed = true;
				if (config.visibility === "return-expired-if-not-cleaned-up")
					visible.push(entry.value);
			} else {
				visible.push(entry.value);
				retained.push(config.updateOnRead ? stamped(entry.value, now) : entry);
				changed ||= config.updateOnRead;
			}
		}
		if (changed) raw.update(retained);
		return visible;
	};
	return {
		get: read,
		add: (value) => raw.add(stamped(value)),
		addAll(values) {
			const now = Date.now();
			raw.addAll([...values].map((value) => stamped(value, now)));
		},
		update(values) {
			const now = Date.now();
			raw.update([...values].map((value) => stamped(value, now)));
		},
		isEmpty: () => read().length === 0,
		clear: () => raw.clear(),
	};
}

export function ttlMapState<K, V>(
	raw: MapState<K, TtlValue<V>>,
	config: ResolvedStateTtlConfig,
): MapState<K, V> {
	const inspect = (
		key: K,
		entry: TtlValue<V> | undefined,
	): TtlValue<V> | undefined => {
		if (entry === undefined) return undefined;
		const now = Date.now();
		if (isStateTtlExpired(entry, config, now)) {
			raw.remove(key);
			return config.visibility === "return-expired-if-not-cleaned-up"
				? entry
				: undefined;
		}
		if (config.updateOnRead) raw.put(key, stamped(entry.value, now));
		return entry;
	};
	const read = (key: K): TtlValue<V> | undefined => inspect(key, raw.get(key));
	function* entries(): Iterable<readonly [K, V]> {
		for (const [key, entry] of raw.entries()) {
			const now = Date.now();
			const expired = isStateTtlExpired(entry, config, now);
			if (expired || config.updateOnRead) {
				// `raw.entries()` is a snapshot. The caller may have replaced or
				// removed this entry since, so expire or refresh the live one.
				const live = raw.get(key);
				if (live && isStateTtlExpired(live, config, now)) raw.remove(key);
				else if (live && config.updateOnRead)
					raw.put(key, stamped(live.value, now));
			}
			if (!expired || config.visibility === "return-expired-if-not-cleaned-up")
				yield [key, entry.value];
		}
	}
	return {
		get: (key) => read(key)?.value,
		put: (key, value) => raw.put(key, stamped(value)),
		putAll(values) {
			const now = Date.now();
			raw.putAll(
				[...values].map(([key, value]) => [key, stamped(value, now)] as const),
			);
		},
		remove: (key) => raw.remove(key),
		contains: (key) => read(key) !== undefined,
		entries,
		*entriesWhere(predicate) {
			for (const entry of entries()) if (predicate(...entry)) yield entry;
		},
		*keys() {
			for (const [key] of entries()) yield key;
		},
		*values() {
			for (const [, value] of entries()) yield value;
		},
		isEmpty() {
			for (const _entry of entries()) return false;
			return true;
		},
		clear: () => raw.clear(),
		appendToList(key, value) {
			const stored = raw.get(key);
			const now = Date.now();
			const entry =
				stored !== undefined && !isStateTtlExpired(stored, config, now)
					? stored
					: undefined;
			const previous = entry?.value;
			if (entry !== undefined && !Array.isArray(previous))
				throw new TypeError("State TTL map value is not a list");
			raw.put(
				key,
				stamped(
					[...((previous as unknown[] | undefined) ?? []), value] as V,
					now,
				),
			);
		},
	};
}

/** Converts stored values when a descriptor enables or disables TTL on restore. */
export function migrateStateTtl(
	kind: "value" | "list" | "map",
	value: unknown,
	enable: boolean,
	now: number,
): unknown {
	const convert = (item: unknown): unknown => {
		if (enable) return stamped(item, now);
		if (
			!item ||
			typeof item !== "object" ||
			!Number.isSafeInteger((item as TtlValue<unknown>).timestamp) ||
			!Object.hasOwn(item, "value")
		)
			throw new Error("Invalid state TTL value");
		return (item as TtlValue<unknown>).value;
	};
	if (kind === "value") return convert(value);
	if (kind === "list" && Array.isArray(value)) return value.map(convert);
	if (kind === "map" && value instanceof Map) {
		return new Map(
			[...value].map(([token, entry]) => [
				token,
				{ key: entry.key, value: convert(entry.value) },
			]),
		);
	}
	throw new Error("Invalid state TTL collection");
}

/** Removes expired entries during a checkpoint, preserving the stored shape. */
export function cleanExpiredStateTtl(
	kind: "value" | "list" | "map",
	value: unknown,
	config: ResolvedStateTtlConfig,
	now: number,
): { value: unknown; changed: boolean; empty: boolean } {
	if (kind === "value") {
		const isExpired = isStateTtlExpired(
			value as TtlValue<unknown>,
			config,
			now,
		);
		return { value, changed: isExpired, empty: isExpired };
	}
	if (kind === "list" && Array.isArray(value)) {
		const retained = value.filter(
			(entry) => !isStateTtlExpired(entry, config, now),
		);
		return {
			value: retained,
			changed: retained.length !== value.length,
			empty: retained.length === 0,
		};
	}
	if (kind === "map" && value instanceof Map) {
		const retained = new Map(
			[...value].filter(
				([, entry]) => !isStateTtlExpired(entry.value, config, now),
			),
		);
		return {
			value: retained,
			changed: retained.size !== value.size,
			empty: retained.size === 0,
		};
	}
	throw new Error("Invalid state TTL collection");
}

/** Compares the expiration policies of two state descriptors. */
export function sameStateTtl(
	left: ResolvedStateTtlConfig | undefined,
	right: ResolvedStateTtlConfig | undefined,
): boolean {
	return (
		left?.ttlMs === right?.ttlMs &&
		left?.updateOnRead === right?.updateOnRead &&
		left?.visibility === right?.visibility
	);
}

export function isResolvedStateTtl(
	value: unknown,
): value is ResolvedStateTtlConfig {
	if (!value || typeof value !== "object") return false;
	const config = value as Partial<ResolvedStateTtlConfig>;
	return (
		Number.isSafeInteger(config.ttlMs) &&
		(config.ttlMs ?? 0) > 0 &&
		typeof config.updateOnRead === "boolean" &&
		(config.visibility === "never-return-expired" ||
			config.visibility === "return-expired-if-not-cleaned-up")
	);
}

/** Checks that subtasks agree on the expiration policy of each state. */
export function mergeStateTtlConfigurations(
	configurations: Map<string, ResolvedStateTtlConfig | undefined>,
	snapshot: {
		readonly descriptorKinds: ReadonlyMap<string, unknown>;
		readonly ttlConfigurations?: ReadonlyMap<string, ResolvedStateTtlConfig>;
	},
): void {
	for (const name of snapshot.descriptorKinds.keys()) {
		const config = snapshot.ttlConfigurations?.get(name);
		if (
			configurations.has(name) &&
			!sameStateTtl(configurations.get(name), config)
		)
			throw new Error(`State ${name} has inconsistent TTL configuration`);
		configurations.set(name, config);
	}
}

export function enabledTtlConfigurations(
	configurations: ReadonlyMap<string, ResolvedStateTtlConfig | undefined>,
): Map<string, ResolvedStateTtlConfig> {
	const enabled = new Map<string, ResolvedStateTtlConfig>();
	for (const [name, config] of configurations)
		if (config) enabled.set(name, config);
	return enabled;
}
