import { EventLoopSlicer } from "./event-loop-slicer.js";
import { keyedValueToken } from "./managed-state.js";
import {
	checkpointStateHeader,
	deferredCheckpointEntries,
} from "./checkpoint-deferred.js";

/**
 * Reject old negative-zero key tokens before restoring state. Their owners
 * may differ from the owners of the canonical zero tokens.
 */
export function assertCurrentKeyTokens(state: unknown): void {
	for (const _ of currentKeyTokens(state)) {
		// Validation runs while iterating.
	}
}

/** Checks large restored states without blocking cancellation or timers. */
export async function assertCurrentKeyTokensAsync(
	state: unknown,
	signal?: AbortSignal,
): Promise<void> {
	signal?.throwIfAborted();
	const slice = new EventLoopSlicer();
	for (const _ of currentKeyTokens(state)) {
		if (slice.due()) {
			await slice.yield();
			signal?.throwIfAborted();
		}
	}
	signal?.throwIfAborted();
}

function* currentKeyTokens(state: unknown): Iterable<void> {
	if (state instanceof Map) {
		yield* checkKeyMap(state);
		return;
	}
	if (!state || typeof state !== "object") return;
	const snapshot = checkpointStateHeader(state) as Record<string, unknown>;
	if (snapshot.entries instanceof Map) {
		const kinds = snapshot.descriptorKinds;
		yield* checkKeyMap(
			deferredCheckpointEntries(state) ?? snapshot.entries,
			function* (entry) {
				if (!(kinds instanceof Map) || !(entry.values instanceof Map)) return;
				for (const [name, value] of entry.values) {
					if (kinds.get(name) === "map" && value instanceof Map)
						yield* checkKeyMap(value);
					yield;
				}
			},
		);
	}
	for (const field of ["timers", "processingTimers", "windows"]) {
		const entries = snapshot[field];
		if (entries instanceof Map) yield* checkKeyMap(entries);
	}
	for (const field of ["state", "globalState", "windowState"]) {
		yield* currentKeyTokens(snapshot[field]);
	}
}

function* checkKeyMap(
	entries: Iterable<readonly [unknown, unknown]>,
	visitEntry?: (entry: Record<string, unknown>) => Iterable<void>,
): Iterable<void> {
	for (const [token, entry] of entries) {
		yield;
		if (!entry || typeof entry !== "object") continue;
		const keyed = entry as Record<string, unknown>;
		if (
			typeof token === "string" &&
			token.includes("number:-0") &&
			"key" in keyed
		) {
			// Leave quoted strings unchanged when normalizing a token. Only a
			// whole `-0` is legacy: `-0.5` is an ordinary negative number.
			const normalized = token.replace(
				/"(?:\\.|[^"\\])*"|number:-0(?![\d.eE])/g,
				(part) => (part === "number:-0" ? "number:0" : part),
			);
			if (normalized !== token) {
				throw new Error(
					"Checkpoint contains legacy negative-zero keys. Migrate the keyed state before restoring it.",
				);
			}
		}
		if (
			typeof token === "string" &&
			token.includes("array:[]") &&
			"key" in keyed
		) {
			const current = keyedValueToken(keyed.key);
			if (current !== token && current.includes("array:[hole]")) {
				throw new Error(
					"Checkpoint contains legacy single-hole array keys. Migrate the keyed state before restoring it.",
				);
			}
		}
		if (visitEntry) yield* visitEntry(keyed);
	}
}
