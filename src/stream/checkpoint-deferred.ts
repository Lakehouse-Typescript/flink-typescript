import { cloneCheckpointState } from "./checkpoint-values.js";
import {
	decodeCheckpointPart,
	parseCheckpointStream,
} from "./checkpoint-stream-format.js";

type Entry = readonly [string, unknown];

interface DeferredEntries {
	readonly header: Record<string, unknown>;
	read(): Iterable<Entry>;
}

const deferredEntries = new WeakMap<object, DeferredEntries>();
const deferredRoots = new WeakMap<
	object,
	{ fork(): unknown; materialized: boolean }
>();

/** A keyed snapshot's metadata, without reading its entries. */
export function checkpointStateHeader(value: unknown): unknown {
	return value && typeof value === "object"
		? (deferredEntries.get(value)?.header ?? value)
		: value;
}

/** Reads a deferred keyed snapshot one entry at a time. */
export function deferredCheckpointEntries(
	value: unknown,
): Iterable<Entry> | undefined {
	return value && typeof value === "object"
		? deferredEntries.get(value)?.read()
		: undefined;
}

/** Opens a recovery stream. Ordinary property access still returns a full Map. */
export function deferCheckpointStream(
	bytes: Uint8Array,
	parts: readonly string[],
	read: (digest: string) => Uint8Array,
): unknown {
	const { root, targets } = parseCheckpointStream(bytes, parts);
	const status = {
		materialized: false,
		fork: () => deferCheckpointStream(bytes, parts, read),
	};
	for (const [index, section] of root.sections.entries()) {
		let parent = root.template as Record<string, unknown>;
		for (const key of section.path.slice(0, -1))
			parent = parent[key] as Record<string, unknown>;
		if (parent.version !== 1 || !(parent.descriptorKinds instanceof Map))
			throw new Error("Invalid streamed keyed state");
		const target = targets[index]!;
		const header = { ...parent };
		const readEntries = function* (): Iterable<Entry> {
			const seen = new Set<string>();
			for (const digest of section.parts) {
				for (const entry of decodeCheckpointPart(read(digest))) {
					if (seen.has(entry[0]))
						throw new Error("Invalid checkpoint stream entry");
					seen.add(entry[0]);
					yield entry;
				}
			}
		};
		deferredEntries.set(parent, { header, read: readEntries });
		Object.defineProperty(parent, "entries", {
			enumerable: true,
			configurable: true,
			get() {
				status.materialized = true;
				try {
					for (const [key, value] of readEntries()) target.set(key, value);
				} catch (error) {
					target.clear();
					throw error;
				}
				deferredEntries.delete(parent);
				Object.defineProperty(parent, "entries", {
					value: target,
					enumerable: true,
					configurable: true,
					writable: true,
				});
				return target;
			},
			set(value: unknown) {
				status.materialized = true;
				deferredEntries.delete(parent);
				Object.defineProperty(parent, "entries", {
					value,
					enumerable: true,
					configurable: true,
					writable: true,
				});
			},
		});
	}
	if (root.template && typeof root.template === "object")
		deferredRoots.set(root.template, status);
	return root.template;
}

/** Copies ordinary state while keeping independent views of streamed state. */
export function cloneRestoredCheckpointStates(
	states: ReadonlyMap<string, unknown>,
): Map<string, unknown> {
	const ordinary = new Map<string, unknown>();
	for (const [key, value] of states) {
		const deferred =
			value && typeof value === "object" ? deferredRoots.get(value) : undefined;
		ordinary.set(key, deferred && !deferred.materialized ? undefined : value);
	}
	const cloned = cloneCheckpointState(ordinary);
	for (const [key, value] of states) {
		const deferred =
			value && typeof value === "object" ? deferredRoots.get(value) : undefined;
		if (deferred && !deferred.materialized) cloned.set(key, deferred.fork());
	}
	return cloned;
}
