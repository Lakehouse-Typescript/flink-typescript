import type { PatternDefinition, PatternMatch } from "./cep.js";

/** Internal state for one active or completed pattern match. */
export interface PartialPatternMatch<T> {
	readonly nextStage: number;
	readonly events: PatternMatch<T>;
	readonly startedAt: number | undefined;
	readonly expiresAt: number | undefined;
	/** A variable stage has skipped an event since its last occurrence. */
	readonly ignored?: true;
	/** An until condition released the preceding greedy stage. */
	readonly greedyReleased?: true;
	/** Per-key event positions, present when after-match skipping is enabled. */
	readonly eventIds?: Readonly<Record<string, bigint | readonly bigint[]>>;
}

export function appendPatternEventId(
	ids: PartialPatternMatch<unknown>["eventIds"],
	name: string,
	sequence: bigint,
): Readonly<Record<string, bigint | readonly bigint[]>> {
	const previous = ids && Object.hasOwn(ids, name) ? ids[name] : undefined;
	return {
		...ids,
		[name]:
			previous === undefined
				? sequence
				: [...(typeof previous === "bigint" ? [previous] : previous), sequence],
	};
}

export function firstPatternEventId<T>(
	match: PartialPatternMatch<T>,
	name: string,
): bigint | undefined {
	const ids =
		match.eventIds && Object.hasOwn(match.eventIds, name)
			? match.eventIds[name]
			: undefined;
	return typeof ids === "bigint" ? ids : ids?.[0];
}

export function lastPatternEventId<T>(
	match: PartialPatternMatch<T>,
	name: string,
): bigint | undefined {
	const ids =
		match.eventIds && Object.hasOwn(match.eventIds, name)
			? match.eventIds[name]
			: undefined;
	return typeof ids === "bigint" ? ids : ids?.at(-1);
}

export function firstMatchedEventId<T>(
	match: PartialPatternMatch<T>,
	definition: PatternDefinition<T>,
): bigint | undefined {
	for (const stage of definition.stages) {
		const id = firstPatternEventId(match, stage.name);
		if (id !== undefined) return id;
	}
	return undefined;
}

export function lastMatchedEventId<T>(
	match: PartialPatternMatch<T>,
	definition: PatternDefinition<T>,
): bigint | undefined {
	for (let index = definition.stages.length - 1; index >= 0; index -= 1) {
		const id = lastPatternEventId(match, definition.stages[index]!.name);
		if (id !== undefined) return id;
	}
	return undefined;
}
