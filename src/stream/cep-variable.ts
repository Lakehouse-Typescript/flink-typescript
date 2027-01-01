import type { PatternDefinition, PatternMatch, PatternStage } from "./cep.js";
import type {
	KeyedProcessContext,
	StreamCollector,
} from "./keyed-process-function.js";
import { appendPatternEventId } from "./cep-match-state.js";
import type { PartialPatternMatch } from "./cep-match-state.js";
import { patternMatchHeap } from "./cep-match-heap.js";

interface VariableStep<K, T> {
	readonly definition: PatternDefinition<T>;
	readonly value: T;
	readonly timestamp: number | undefined;
	readonly context: KeyedProcessContext<K>;
	readonly output: StreamCollector<PatternMatch<T>>;
	readonly tracking:
		| {
				readonly sequence: bigint;
				readonly completed: PartialPatternMatch<T>[];
		  }
		| undefined;
	readonly next: PartialPatternMatch<T>[];
}

/** Expire partial matches, releasing terminal negative stages at their deadline. */
export function expireVariableMatches<T>(
	definition: PatternDefinition<T>,
	matches: readonly PartialPatternMatch<T>[],
	time: number,
	complete: (match: PartialPatternMatch<T>) => void,
	timedOut?: PartialPatternMatch<T>[],
): readonly PartialPatternMatch<T>[] {
	return matches.filter((match) => {
		if (match.expiresAt === undefined || match.expiresAt > time) return true;
		if (
			definition.stages[match.nextStage]?.contiguity === "notFollowedBy" &&
			definition.stages
				.slice(match.nextStage)
				.every((stage) => stage.contiguity === "notFollowedBy")
		) {
			complete(completedMatch(match, definition.stages.length));
		} else timedOut?.push(match);
		return false;
	});
}

/** Advance a pattern with optional or variable-length stages by one event. */
export async function matchVariablePatternRecord<K, T>(
	definition: PatternDefinition<T>,
	value: T,
	timestamp: number | undefined,
	saved: readonly PartialPatternMatch<T>[],
	context: KeyedProcessContext<K>,
	output: StreamCollector<PatternMatch<T>>,
	tracking: VariableStep<K, T>["tracking"],
): Promise<readonly PartialPatternMatch<T>[]> {
	const step: VariableStep<K, T> = {
		definition,
		value,
		timestamp,
		context,
		output,
		tracking,
		next: [],
	};
	const time = timestamp ?? context.currentWatermark;
	for (const partial of saved) {
		if (partial.expiresAt === undefined || partial.expiresAt > time) {
			await exploreVariableMatch(step, partial, false);
		}
	}
	await exploreVariableMatch(
		step,
		{
			nextStage: 0,
			events: {},
			startedAt: undefined,
			expiresAt: undefined,
		},
		true,
	);
	return tracking ? patternMatchHeap(step.next, definition) : step.next;
}

/** Validate the event positions and stage counts in a restored match. */
export function validateVariableTrackedMatch<T>(
	match: PartialPatternMatch<T>,
	definition: PatternDefinition<T>,
	nextSequence: bigint,
	completed: boolean,
): void {
	const invalid = () => {
		throw new Error("Invalid CEP checkpoint state");
	};
	function releasedGreedyLoop() {
		let index = match.nextStage - 1;
		while (index >= 0 && isNegative(definition.stages[index]!)) index--;
		const loop = definition.stages[index];
		return loop?.greedy && loop.until;
	}
	if (
		!match ||
		typeof match !== "object" ||
		!Number.isSafeInteger(match.nextStage) ||
		match.nextStage < 0 ||
		match.nextStage > definition.stages.length ||
		(match.nextStage === definition.stages.length) !== completed ||
		!match.events ||
		typeof match.events !== "object" ||
		!match.eventIds ||
		typeof match.eventIds !== "object" ||
		(match.ignored !== undefined && match.ignored !== true) ||
		(match.greedyReleased !== undefined &&
			(match.greedyReleased !== true || completed || !releasedGreedyLoop()))
	)
		invalid();
	let previous = -1n;
	let total = 0;
	const eventIds = match.eventIds!;
	for (let index = 0; index < definition.stages.length; index += 1) {
		const stage = definition.stages[index]!;
		if (
			Object.hasOwn(match.events, stage.name) &&
			!Array.isArray(match.events[stage.name])
		)
			invalid();
		const events = stageEvents(match.events, stage.name);
		const count = events.length;
		if (
			(isNegative(stage) && count !== 0) ||
			count > maxOccurrences(stage) ||
			(index > match.nextStage && count > 0) ||
			(index < match.nextStage && !canLeave(stage, count)) ||
			(index === match.nextStage && count >= maxOccurrences(stage)) ||
			(index === match.nextStage &&
				match.ignored &&
				count === 0 &&
				!canLeave(stage, count))
		)
			invalid();
		if (count === 0) continue;
		const raw = Object.hasOwn(eventIds, stage.name)
			? eventIds[stage.name]
			: undefined;
		const ids = typeof raw === "bigint" ? [raw] : raw;
		if (!Array.isArray(ids) || ids.length !== count) invalid();
		for (const id of ids!) {
			if (typeof id !== "bigint" || id <= previous || id >= nextSequence)
				invalid();
			previous = id;
		}
		total += count;
	}
	if (total === 0 || (completed && match.ignored)) invalid();
}

/** Follow all transitions that can consume this event, including optional stages. */
async function exploreVariableMatch<K, T>(
	step: VariableStep<K, T>,
	partial: PartialPatternMatch<T>,
	starting: boolean,
): Promise<void> {
	let ignored = !!partial.ignored;
	let greedyReleased = !!partial.greedyReleased;
	let blocked = false;
	// A notFollowedBy remains active across skipped events and optional stages.
	const current = step.definition.stages[partial.nextStage];
	for (
		let index =
			current && stageEvents(partial.events, current.name).length === 0
				? partial.nextStage - 1
				: -1;
		index >= 0;
		index -= 1
	) {
		const stage = step.definition.stages[index]!;
		if (stageEvents(partial.events, stage.name).length > 0) break;
		if (
			stage.contiguity === "notFollowedBy" &&
			effectiveNotFollowedBy(step.definition, index) &&
			(await acceptsStage(stage, step.value, partial.events))
		)
			blocked = true;
	}
	for (
		let index = partial.nextStage;
		index < step.definition.stages.length;
		index += 1
	) {
		const stage = step.definition.stages[index]!;
		if (isNegative(stage)) {
			if (
				!greedyReleased &&
				(await greedyBlocks(
					step.definition,
					index,
					0,
					ignored,
					step.value,
					partial.events,
				))
			)
				return;
			const matches =
				(stage.contiguity !== "notFollowedBy" ||
					effectiveNotFollowedBy(step.definition, index)) &&
				(await acceptsStage(stage, step.value, partial.events));
			if (stage.contiguity === "notNext") {
				if (matches) return;
				if (index === step.definition.stages.length - 1) {
					const completed = completedMatch(
						partial,
						step.definition.stages.length,
					);
					if (step.tracking) step.tracking.completed.push(completed);
					else step.output.collect(completed.events, step.timestamp);
					return;
				}
			} else {
				if (effectiveNotFollowedBy(step.definition, index)) blocked ||= matches;
				if (index === step.definition.stages.length - 1) {
					if (!blocked && !starting)
						step.next.push({ ...partial, nextStage: index });
					return;
				}
			}
			ignored = false;
			continue;
		}
		const count = stageEvents(partial.events, stage.name).length;
		if (
			await blocksAfterRepetition(step, index, count, ignored, partial.events)
		)
			blocked = true;
		if (
			!greedyReleased &&
			(await greedyBlocks(
				step.definition,
				index,
				count,
				ignored,
				step.value,
				partial.events,
			))
		)
			return;
		const stops = stage.until
			? await stage.until(step.value, partial.events)
			: false;
		const accepts = await acceptsStage(stage, step.value, partial.events);
		const canProceed = !ignored && canLeave(stage, count);
		if (accepts && !stops)
			await takeVariableEvent(step, partial, index, count, starting, blocked);
		const contiguity =
			count === 0
				? stage.contiguity
				: (stage.repetitionContiguity ?? "followedBy");
		const canIgnore =
			contiguity === "followedByAny" ||
			(contiguity === "followedBy" && !accepts);
		if (!starting && !blocked && canIgnore && (count === 0 || !stops)) {
			step.next.push({
				nextStage: index,
				events: partial.events,
				startedAt: partial.startedAt,
				expiresAt: partial.expiresAt,
				...(partial.eventIds && { eventIds: partial.eventIds }),
				...((canProceed || ignored || count > 0) && { ignored: true as const }),
				...(greedyReleased && { greedyReleased: true as const }),
			});
		}
		if (!canProceed) return;
		ignored = false;
		greedyReleased = !!stage.greedy && stops;
	}
}

async function blocksAfterRepetition<K, T>(
	step: VariableStep<K, T>,
	index: number,
	count: number,
	ignored: boolean,
	events: PatternMatch<T>,
): Promise<boolean> {
	const stage = step.definition.stages[index]!;
	const minimum = stage.times ?? 1;
	let blocked = false;
	if (
		count > 0 &&
		(count < minimum || !ignored || stage.maxTimes === "unbounded")
	) {
		// Required repetitions keep checking while waiting for the minimum.
		// Optional bounded repetitions check until their first skipped event.
		// An unbounded loop keeps checking after it can exit.
		for (
			let next = index + 1;
			step.definition.stages[next]?.contiguity === "notFollowedBy";
			next += 1
		) {
			if (
				effectiveNotFollowedBy(step.definition, next) &&
				(await acceptsStage(step.definition.stages[next]!, step.value, events))
			)
				blocked = true;
		}
	}
	if (
		count >= minimum &&
		!ignored &&
		step.definition.stages[index + 1]?.contiguity === "notNext" &&
		(await acceptsStage(step.definition.stages[index + 1]!, step.value, events))
	)
		blocked = true;
	return blocked;
}

async function takeVariableEvent<K, T>(
	step: VariableStep<K, T>,
	partial: PartialPatternMatch<T>,
	index: number,
	count: number,
	starting: boolean,
	blocked: boolean,
): Promise<void> {
	const stage = step.definition.stages[index]!;
	const events = {
		...partial.events,
		[stage.name]: [...stageEvents(partial.events, stage.name), step.value],
	};
	const startedAt = starting ? step.timestamp : partial.startedAt;
	const expiresAt = starting
		? variableExpiry(startedAt, step.definition.withinMs)
		: partial.expiresAt;
	const nextStage = count + 1 >= maxOccurrences(stage) ? index + 1 : index;
	const next: PartialPatternMatch<T> = {
		nextStage,
		events,
		startedAt,
		expiresAt,
		...(step.tracking && {
			eventIds: appendPatternEventId(
				partial.eventIds,
				stage.name,
				step.tracking.sequence,
			),
		}),
	};
	if (
		await canFinishVariable(step.definition, next, step.value, partial.events)
	) {
		const completed = completedMatch(next, step.definition.stages.length);
		if (step.tracking) step.tracking.completed.push(completed);
		else step.output.collect(completed.events, step.timestamp);
	}
	if (!blocked && nextStage < step.definition.stages.length) {
		step.next.push(next);
		if (starting && expiresAt !== undefined)
			step.context.timerService().registerEventTimeTimer(expiresAt);
	}
}

async function canFinishVariable<T>(
	definition: PatternDefinition<T>,
	match: PartialPatternMatch<T>,
	value: T,
	previousEvents: PatternMatch<T>,
): Promise<boolean> {
	for (
		let index = match.nextStage;
		index < definition.stages.length;
		index += 1
	) {
		const stage = definition.stages[index]!;
		if (isNegative(stage)) {
			if (index === definition.stages.length - 1) return false;
			if (
				stage.contiguity === "notNext" &&
				(await acceptsStage(stage, value, previousEvents))
			)
				return false;
			continue;
		}
		const count = stageEvents(match.events, stage.name).length;
		if (!canLeave(stage, count)) return false;
		if (
			await greedyBlocks(definition, index, count, false, value, previousEvents)
		)
			return false;
	}
	return true;
}

async function greedyBlocks<T>(
	definition: PatternDefinition<T>,
	index: number,
	count: number,
	ignored: boolean,
	value: T,
	events: PatternMatch<T>,
): Promise<boolean> {
	if (index === 0 || count !== 0 || ignored) return false;
	let previousIndex = index - 1;
	while (
		previousIndex > 0 &&
		definition.stages[previousIndex]!.contiguity === "notFollowedBy"
	)
		previousIndex -= 1;
	const previous = definition.stages[previousIndex]!;
	return (
		!!previous.greedy &&
		maxOccurrences(previous) > (previous.times ?? 1) &&
		(!previous.until || !(await previous.until(value, events))) &&
		(await acceptsStage(previous, value, events))
	);
}

function stageEvents<T>(events: PatternMatch<T>, name: string): readonly T[] {
	return Object.hasOwn(events, name) ? events[name]! : [];
}

function maxOccurrences<T>(stage: PatternStage<T>): number {
	return stage.maxTimes === "unbounded"
		? Number.POSITIVE_INFINITY
		: (stage.maxTimes ?? stage.times ?? 1);
}

function canLeave<T>(stage: PatternStage<T>, count: number): boolean {
	if (isNegative(stage)) return count === 0;
	return count === 0 ? !!stage.optional : count >= (stage.times ?? 1);
}

function isNegative<T>(stage: PatternStage<T>): boolean {
	return stage.contiguity === "notNext" || stage.contiguity === "notFollowedBy";
}

function completedMatch<T>(
	match: PartialPatternMatch<T>,
	nextStage: number,
): PartialPatternMatch<T> {
	return {
		nextStage,
		events: match.events,
		startedAt: match.startedAt,
		expiresAt: match.expiresAt,
		...(match.eventIds && { eventIds: match.eventIds }),
	};
}

function effectiveNotFollowedBy<T>(
	definition: PatternDefinition<T>,
	index: number,
): boolean {
	// Flink compiles consecutive terminal exclusions into one pending state.
	if (definition.stages[index + 1]?.contiguity === "notFollowedBy") {
		while (definition.stages[index + 1]?.contiguity === "notFollowedBy")
			index += 1;
		if (index === definition.stages.length - 1) return false;
	}
	return definition.stages[index + 1]?.contiguity !== "notNext";
}

async function acceptsStage<T>(
	stage: PatternStage<T>,
	value: T,
	events: PatternMatch<T>,
): Promise<boolean> {
	for (const condition of stage.conditions)
		if (!(await condition(value, events))) return false;
	return true;
}

function variableExpiry(
	startedAt: number | undefined,
	within: number | undefined,
): number | undefined {
	if (startedAt === undefined || within === undefined) return undefined;
	const expiry = startedAt + within;
	if (!Number.isSafeInteger(expiry))
		throw new RangeError(
			"Pattern within interval exceeds the event-time range",
		);
	return expiry;
}
