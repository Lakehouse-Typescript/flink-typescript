// Copies of checkpoint state. This module imports nothing, so state,
// exchange, and storage modules can all use it without import cycles.

/** A copy of a state value that later changes to the original cannot reach. */
export function cloneCheckpointState<T>(state: T): T {
	return isImmutableCheckpointValue(state) ? state : structuredClone(state);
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
