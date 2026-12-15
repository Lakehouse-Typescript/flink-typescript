/**
 * Reject old negative-zero key tokens before restoring state. Their owners
 * may differ from the owners of the canonical zero tokens.
 */
export function assertCurrentKeyTokens(state: unknown): void {
	if (state instanceof Map) {
		checkKeyMap(state);
		return;
	}
	if (!state || typeof state !== "object") return;
	const snapshot = state as Record<string, unknown>;
	if (snapshot.entries instanceof Map) {
		const kinds = snapshot.descriptorKinds;
		checkKeyMap(snapshot.entries, (entry) => {
			if (!(kinds instanceof Map) || !(entry.values instanceof Map)) return;
			for (const [name, value] of entry.values) {
				if (kinds.get(name) === "map" && value instanceof Map)
					checkKeyMap(value);
			}
		});
	}
	for (const field of ["timers", "processingTimers", "windows"]) {
		const entries = snapshot[field];
		if (entries instanceof Map) checkKeyMap(entries);
	}
	for (const field of ["state", "globalState", "windowState"]) {
		assertCurrentKeyTokens(snapshot[field]);
	}
}

function checkKeyMap(
	entries: Map<unknown, unknown>,
	visitEntry?: (entry: Record<string, unknown>) => void,
): void {
	for (const [token, entry] of entries) {
		if (!entry || typeof entry !== "object") continue;
		const keyed = entry as Record<string, unknown>;
		if (
			typeof token === "string" &&
			token.includes("number:-0") &&
			"key" in keyed
		) {
			// Leave quoted strings unchanged when normalizing a token.
			const normalized = token.replace(
				/"(?:\\.|[^"\\])*"|number:-0/g,
				(part) => (part === "number:-0" ? "number:0" : part),
			);
			if (normalized !== token) {
				throw new Error(
					"Checkpoint contains legacy negative-zero keys. Migrate the keyed state before restoring it.",
				);
			}
		}
		visitEntry?.(keyed);
	}
}
