export type AfterMatchSkipKind =
	| "no-skip"
	| "skip-to-next"
	| "skip-past-last-event"
	| "skip-to-first"
	| "skip-to-last";

/** Selects which partial matches remain after a CEP match is emitted. */
export class AfterMatchSkipStrategy {
	private constructor(
		readonly kind: AfterMatchSkipKind,
		readonly patternName?: string,
		readonly throwOnMiss = false,
	) {
		Object.freeze(this);
	}

	/** Emit every match. This is the default. */
	static noSkip(): AfterMatchSkipStrategy {
		return new AfterMatchSkipStrategy("no-skip");
	}

	/** Discard other matches starting with the same event. */
	static skipToNext(): AfterMatchSkipStrategy {
		return new AfterMatchSkipStrategy("skip-to-next");
	}

	/** Discard matches starting at or before the last event of the match. */
	static skipPastLastEvent(): AfterMatchSkipStrategy {
		return new AfterMatchSkipStrategy("skip-past-last-event");
	}

	/** Resume at the first event in the named stage. */
	static skipToFirst(patternName: string): AfterMatchSkipStrategy {
		return new AfterMatchSkipStrategy("skip-to-first", skipName(patternName));
	}

	/** Resume at the last event in the named stage. */
	static skipToLast(patternName: string): AfterMatchSkipStrategy {
		return new AfterMatchSkipStrategy("skip-to-last", skipName(patternName));
	}

	/** Require a named stage after the first stage to be present in a match. */
	throwExceptionOnMiss(): AfterMatchSkipStrategy {
		if (this.kind !== "skip-to-first" && this.kind !== "skip-to-last") {
			throw new Error("Only named CEP skip strategies can throw on a miss");
		}
		return new AfterMatchSkipStrategy(this.kind, this.patternName, true);
	}
}

function skipName(name: string): string {
	if (typeof name !== "string" || name.trim().length === 0) {
		throw new TypeError("CEP skip stage name must be non-empty");
	}
	return name;
}

export function afterMatchSkipKey(strategy: AfterMatchSkipStrategy): string {
	return JSON.stringify([
		strategy.kind,
		strategy.patternName,
		strategy.throwOnMiss,
	]);
}
