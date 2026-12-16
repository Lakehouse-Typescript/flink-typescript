// Copies of checkpoint state. This module imports nothing, so state,
// exchange, and storage modules can all use it without import cycles.

/** A copy of a state value that later changes to the original cannot reach. */
export function cloneCheckpointState<T>(state: T): T {
	if (isImmutableCheckpointValue(state)) return state;
	const copy = structuredClone(state);
	return isPlainUnsharedTree(copy, 4) ? copy : detachSharedMemory(copy);
}

/** Fast path for the common case of plain records and arrays of primitives. */
function isPlainUnsharedTree(value: unknown, depth: number): boolean {
	if (value === null || typeof value !== "object") return true;
	if (depth === 0) return false;
	const prototype = Object.getPrototypeOf(value);
	if (
		prototype !== Object.prototype &&
		prototype !== Array.prototype &&
		prototype !== null
	)
		return false;
	const record = value as Record<string, unknown>;
	for (const key of Object.keys(record)) {
		if (!isPlainUnsharedTree(record[key], depth - 1)) return false;
	}
	return true;
}

/** Structured cloning shares SAB bytes. Replace them while preserving graph links. */
function detachSharedMemory<T>(state: T): T {
	const replacements = new WeakMap<object, object>();
	const visited = new WeakSet<object>();
	const pending: object[] = [];
	const resolve = (value: unknown): unknown => {
		if (value === null || typeof value !== "object") return value;
		const replacement = replacements.get(value);
		if (replacement) return replacement;
		if (value instanceof SharedArrayBuffer) {
			if (Reflect.get(value, "growable"))
				throw new TypeError("Growable shared buffers cannot be checkpointed");
			const copy = new SharedArrayBuffer(value.byteLength);
			new Uint8Array(copy).set(new Uint8Array(value, 0, copy.byteLength));
			replacements.set(value, copy);
			return copy;
		}
		if (ArrayBuffer.isView(value)) {
			if (!(value.buffer instanceof SharedArrayBuffer)) return value;
			const buffer = resolve(value.buffer) as SharedArrayBuffer;
			const copy =
				value instanceof DataView
					? new DataView(buffer, value.byteOffset, value.byteLength)
					: new (
							value.constructor as unknown as new (
								buffer: SharedArrayBuffer,
								offset: number,
								length: number,
							) => ArrayBufferView
						)(
							buffer,
							value.byteOffset,
							(value as unknown as { length: number }).length,
						);
			replacements.set(value, copy);
			return copy;
		}
		if (!visited.has(value)) {
			visited.add(value);
			const prototype = Object.getPrototypeOf(value);
			if (
				value instanceof Map ||
				value instanceof Set ||
				value instanceof Error ||
				Array.isArray(value) ||
				prototype === Object.prototype ||
				prototype === null
			)
				pending.push(value);
			else if (
				Object.prototype.toString.call(value) ===
					"[object WebAssembly.Memory]" &&
				(value as { buffer?: unknown }).buffer instanceof SharedArrayBuffer
			)
				throw new TypeError("Shared WebAssembly memory cannot be checkpointed");
		}
		return value;
	};
	const root = resolve(state);
	while (pending.length) {
		const value = pending.pop()!;
		if (value instanceof Map) {
			const entries: Array<readonly [unknown, unknown]> = [];
			let changed = false;
			for (const [key, item] of value) {
				const nextKey = resolve(key);
				const nextItem = resolve(item);
				changed ||= !Object.is(nextKey, key) || !Object.is(nextItem, item);
				entries.push([nextKey, nextItem]);
			}
			if (changed) {
				value.clear();
				for (const [key, item] of entries) value.set(key, item);
			}
		} else if (value instanceof Set) {
			const entries: unknown[] = [];
			let changed = false;
			for (const item of value) {
				const next = resolve(item);
				changed ||= !Object.is(next, item);
				entries.push(next);
			}
			if (changed) {
				value.clear();
				for (const item of entries) value.add(item);
			}
		} else if (value instanceof Error) {
			for (const key of Reflect.ownKeys(value)) {
				const item = Reflect.get(value, key);
				const next = resolve(item);
				if (next !== item) Reflect.set(value, key, next);
			}
		} else {
			const record = value as Record<string, unknown>;
			for (const key of Object.keys(record)) {
				const item = record[key];
				const next = resolve(item);
				if (next !== item) record[key] = next;
			}
		}
	}
	return root as T;
}

/**
 * Whether a value is a primitive that structuredClone returns unchanged, so
 * a copy of it needs no clone.
 */
export function isImmutableCheckpointValue(value: unknown): boolean {
	const type = typeof value;
	return (
		value === null ||
		(type !== "object" && type !== "function" && type !== "symbol")
	);
}

/** Checks whether separate batch clones can preserve a restored value's graph. */
export function canCloneCheckpointBatchItem(
	item: unknown,
	batch: number,
	seen: WeakMap<object, number>,
): boolean {
	if (item === null || typeof item !== "object") return true;
	const pending: object[] = [item];
	while (pending.length) {
		const value = pending.pop()!;
		const previous = seen.get(value);
		if (previous !== undefined) {
			if (previous !== batch) return false;
			continue;
		}
		seen.set(value, batch);
		const visit = (child: unknown) => {
			if (child !== null && typeof child === "object") pending.push(child);
		};
		if (
			Array.isArray(value) ||
			Object.getPrototypeOf(value) === Object.prototype ||
			Object.getPrototypeOf(value) === null
		) {
			for (const child of Object.values(value)) visit(child);
		} else if (value instanceof Map) {
			for (const [key, child] of value) {
				visit(key);
				visit(child);
			}
		} else if (value instanceof Set) {
			for (const child of value) visit(child);
		} else if (ArrayBuffer.isView(value)) {
			visit(value.buffer);
		} else if (
			!(
				value instanceof Date ||
				value instanceof RegExp ||
				value instanceof ArrayBuffer ||
				value instanceof SharedArrayBuffer
			)
		) {
			return false;
		}
	}
	return true;
}
