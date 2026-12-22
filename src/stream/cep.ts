import {
	appendMapListValue,
	MapStateDescriptor,
	ownedValueState,
	ValueStateDescriptor,
} from "./managed-state.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import type { MapState, ValueState } from "./managed-state.js";
import type {
	KeyedProcessContext,
	KeyedProcessFunction,
	StreamCollector,
} from "./keyed-process-function.js";
import { OutputTag, type MaybePromise } from "./types.js";
import type { DataStream } from "./data-stream.js";
import { AfterMatchSkipStrategy, afterMatchSkipKey } from "./cep-skip.js";
import {
	appendPatternEventId,
	firstMatchedEventId,
	firstPatternEventId,
	lastMatchedEventId,
	lastPatternEventId,
} from "./cep-match-state.js";
import type { PartialPatternMatch } from "./cep-match-state.js";
import {
	filterPatternMatchHeap,
	patternMatchHeap,
	popPatternMatch,
	pushPatternMatch,
} from "./cep-match-heap.js";
import {
	expireVariableMatches,
	matchVariablePatternRecord,
	validateVariableTrackedMatch,
} from "./cep-variable.js";

/** The records of one pattern match, by stage name. */
export type PatternMatch<T> = Readonly<Record<string, readonly T[]>>;

/**
 * Decides whether a record matches a stage. `matched` holds the records that
 * matched the earlier stages of the same partial match.
 */
export type PatternCondition<T> = (
	value: T,
	matched: PatternMatch<T>,
) => MaybePromise<boolean>;

/**
 * How a stage follows the one before it: `"start"` for the first stage,
 * `"next"` for the very next record, `"followedBy"` for the first later
 * record that matches, and `"followedByAny"` for every later record that
 * matches. Negative stages use `"notNext"` or `"notFollowedBy"`.
 */
export type PatternContiguity =
	| "start"
	| "next"
	| "followedBy"
	| "followedByAny"
	| "notNext"
	| "notFollowedBy";

/** One stage of a compiled pattern. */
export interface PatternStage<T> {
	/** The stage name, under which a match holds the stage's records. */
	readonly name: string;
	/** How the stage follows the one before it. */
	readonly contiguity: PatternContiguity;
	/** The conditions a record must all meet to match the stage. */
	readonly conditions: readonly PatternCondition<T>[];
	/** Conditions depend only on the current event. */
	readonly eventOnly?: true;
	/** The minimum number of occurrences when this stage is present. Defaults to one. */
	readonly times?: number;
	/** The maximum number of occurrences, or `"unbounded"` for a loop. */
	readonly maxTimes?: number | "unbounded";
	/** Whether this stage may be omitted. */
	readonly optional?: boolean;
	/** Whether this stage takes matching events before the following stage. */
	readonly greedy?: boolean;
	/** Stops an unbounded loop when the condition accepts an event. */
	readonly until?: PatternCondition<T>;
	/** How repeated occurrences follow one another. Defaults to `followedBy`. */
	readonly repetitionContiguity?: "next" | "followedBy" | "followedByAny";
}

/** A compiled pattern, as `Pattern.compile()` returns it. */
export interface PatternDefinition<T> {
	/** The stages, in order. */
	readonly stages: readonly PatternStage<T>[];
	/** The total number of required occurrences when repetition is configured. */
	readonly occurrenceCount?: number;
	/** The pattern contains optional, variable-length, or negative stages. */
	readonly variable?: true;
	/** The strategy applied after a match is emitted. Defaults to no skipping. */
	readonly afterMatchSkip?: AfterMatchSkipStrategy;
	/** Explicit event-time ordering. A time bound also selects event time. */
	readonly timeDomain?: "event-time";
	/**
	 * The time from a match's first record within which its last record must
	 * come, when set with `within()`.
	 */
	readonly withinMs?: number;
	/** The name of the keyed state that holds partial matches. */
	readonly stateName: string;
}

interface MutablePatternStage<T> {
	readonly name: string;
	readonly contiguity: PatternContiguity;
	readonly conditions: PatternCondition<T>[];
	eventOnly: boolean;
	times?: number;
	maxTimes?: number | "unbounded";
	optional?: boolean;
	greedy?: boolean;
	until?: PatternCondition<T>;
	repetitionContiguity?: "next" | "followedBy" | "followedByAny";
}

/** Build a sequential event pattern for `KeyedStream.match()`. */
export class Pattern<T> {
	private readonly stages: MutablePatternStage<T>[];
	private withinMilliseconds: number | undefined;
	private eventTime = false;

	private constructor(
		name: string,
		private readonly afterMatchSkip: AfterMatchSkipStrategy,
	) {
		validatePatternName(name);
		this.stages = [
			{ name, contiguity: "start", conditions: [], eventOnly: true },
		];
	}

	/**
	 * Starts a pattern whose first stage is `name`.
	 *
	 * @throws Error if `name` is blank, contains `:`, or is `__proto__`,
	 * `constructor`, or `prototype`.
	 */
	static begin<T>(
		name: string,
		afterMatchSkip = AfterMatchSkipStrategy.noSkip(),
	): Pattern<T> {
		if (!(afterMatchSkip instanceof AfterMatchSkipStrategy)) {
			throw new TypeError("CEP after-match skip must be a strategy");
		}
		return new Pattern<T>(name, afterMatchSkip);
	}

	/** Add a condition to the current stage; multiple conditions are ANDed. */
	where(condition: PatternCondition<T>): this {
		if (typeof condition !== "function") {
			throw new TypeError("Pattern condition must be a function");
		}
		const current = this.stages.at(-1);
		if (!current) throw new Error("Pattern has no active stage");
		current.eventOnly = false;
		current.conditions.push(condition);
		return this;
	}

	/** Add a pure condition that only reads the current event. */
	whereEvent(condition: (value: T) => MaybePromise<boolean>): this {
		if (typeof condition !== "function")
			throw new TypeError("Pattern condition must be a function");
		this.stages.at(-1)!.conditions.push((value) => condition(value));
		return this;
	}

	/** Combine the current stage's conditions with another condition using OR. */
	or(condition: PatternCondition<T>): this {
		if (typeof condition !== "function")
			throw new TypeError("Pattern condition must be a function");
		const current = this.stages.at(-1)!;
		current.eventOnly = false;
		const previous = [...current.conditions];
		current.conditions.length = 0;
		current.conditions.push(
			previous.length === 0
				? condition
				: async (value, matched) => {
						for (const test of previous)
							if (!(await test(value, matched)))
								return condition(value, matched);
						return true;
					},
		);
		return this;
	}

	/** Require the next record to match the next stage. */
	next(name: string): this {
		return this.append(name, "next");
	}

	/** Skip nonmatching records until the first matching record for each start. */
	followedBy(name: string): this {
		return this.append(name, "followedBy");
	}

	/** Allow each later matching event to extend the current match. */
	followedByAny(name: string): this {
		return this.append(name, "followedByAny");
	}

	/** Reject the next record when it matches this stage. */
	notNext(name: string): this {
		return this.appendNegative(name, "notNext");
	}

	/** Reject matching records before the next positive stage. */
	notFollowedBy(name: string): this {
		return this.appendNegative(name, "notFollowedBy");
	}

	/** Require an exact number or a range of occurrences of the current stage. */
	times(count: number): this;
	times(from: number, to: number): this;
	times(from: number, ...rest: number[]): this {
		if (
			rest.length > 1 ||
			!Number.isSafeInteger(from) ||
			from < (rest.length ? 0 : 1) ||
			(rest.length === 1 &&
				(!Number.isSafeInteger(rest[0]) || rest[0]! < Math.max(1, from)))
		) {
			throw new RangeError(
				"Pattern times requires a positive safe count or a valid range",
			);
		}
		if (from === 0 && this.stages.at(-2)?.greedy)
			throw new Error("An optional stage cannot follow a greedy stage");
		this.setRepetition(Math.max(1, from), rest[0]);
		if (from === 0 && !this.stages.at(-1)!.optional) this.optional();
		return this;
	}

	/** Require one or more occurrences of the current stage. */
	oneOrMore(): this {
		return this.setRepetition(1, "unbounded");
	}

	/** Require at least `count` occurrences of the current stage. */
	timesOrMore(count: number): this {
		if (!Number.isSafeInteger(count) || count < 1) {
			throw new RangeError(
				"Pattern timesOrMore requires a positive safe integer",
			);
		}
		return this.setRepetition(count, "unbounded");
	}

	private setRepetition(min: number, max?: number | "unbounded"): this {
		const current = this.stages.at(-1)!;
		if (isNegativeStage(current))
			throw new Error("Negative CEP stages cannot be repeated");
		if (current.times !== undefined)
			throw new Error("Pattern times is already set");
		current.times = min;
		if (max !== undefined && max !== min) current.maxTimes = max;
		return this;
	}

	/** Allow the current stage to be omitted. */
	optional(): this {
		const current = this.stages.at(-1)!;
		if (isNegativeStage(current))
			throw new Error("Negative CEP stages cannot be optional");
		if (current.optional) throw new Error("Pattern optional is already set");
		if (this.stages.at(-2)?.greedy)
			throw new Error("An optional stage cannot follow a greedy stage");
		current.optional = true;
		return this;
	}

	/** Prefer occurrences of this repeated stage over the following stage. */
	greedy(): this {
		const current = this.stages.at(-1)!;
		if (current.times === undefined)
			throw new Error("Pattern repetition is not set");
		if (current.repetitionContiguity === "followedByAny")
			throw new Error("Greedy repetition cannot use combinations");
		current.greedy = true;
		return this;
	}

	/** Stop an unbounded stage when the condition accepts an event. */
	until(condition: PatternCondition<T>): this {
		if (typeof condition !== "function")
			throw new TypeError("Pattern condition must be a function");
		const current = this.stages.at(-1)!;
		if (current.maxTimes !== "unbounded")
			throw new Error("Pattern until requires an unbounded repetition");
		if (current.until) throw new Error("Pattern until is already set");
		current.until = condition;
		return this;
	}

	/** Require repeated occurrences to be adjacent. */
	consecutive(): this {
		return this.setRepetitionContiguity("next");
	}

	/** Allow every combination of repeated occurrences. */
	allowCombinations(): this {
		return this.setRepetitionContiguity("followedByAny");
	}

	private setRepetitionContiguity(contiguity: "next" | "followedByAny"): this {
		const current = this.stages.at(-1)!;
		if (current.times === undefined)
			throw new Error("Pattern repetition is not set");
		if (current.repetitionContiguity !== undefined) {
			throw new Error("Pattern repetition contiguity is already set");
		}
		if (contiguity === "followedByAny" && current.greedy) {
			throw new Error("Greedy repetition cannot use combinations");
		}
		current.repetitionContiguity = contiguity;
		return this;
	}

	/** Match in event-time order, even when the pattern has no time bound. */
	inEventTime(): this {
		this.eventTime = true;
		return this;
	}

	/** Bound the event-time interval from the first event through the last. */
	within(milliseconds: number): this {
		if (!Number.isSafeInteger(milliseconds) || milliseconds < 1) {
			throw new RangeError("Pattern within must be a positive safe integer");
		}
		this.withinMilliseconds =
			this.withinMilliseconds === undefined
				? milliseconds
				: Math.min(this.withinMilliseconds, milliseconds);
		return this;
	}

	/** Snapshot the builder for one execution operator. */
	compile(): PatternDefinition<T> {
		if (
			this.stages.at(-1)?.contiguity === "notFollowedBy" &&
			this.withinMilliseconds === undefined
		)
			throw new Error("A terminal notFollowedBy stage requires within()");
		const skipName = this.afterMatchSkip.patternName;
		if (
			skipName !== undefined &&
			!this.stages.some((stage) => stage.name === skipName)
		) {
			throw new Error(`CEP skip stage ${skipName} is not in the pattern`);
		}
		const repeated = this.stages.some((stage) => stage.times !== undefined);
		const negative = this.stages.some(isNegativeStage);
		const variable =
			negative ||
			this.stages.some(
				(stage) => stage.optional || stage.maxTimes !== undefined,
			);
		if (this.stages.every((stage) => stage.optional))
			throw new Error("CEP pattern can match an empty sequence");
		const occurrenceCount = variable
			? 0
			: this.stages.reduce((count, stage) => count + (stage.times ?? 1), 0);
		if (!Number.isSafeInteger(occurrenceCount))
			throw new RangeError(
				"Pattern occurrence count exceeds the safe integer range",
			);
		const stages = this.stages.map((stage) =>
			Object.freeze({
				name: stage.name,
				contiguity: stage.contiguity,
				conditions: Object.freeze([...stage.conditions]),
				...(stage.eventOnly && { eventOnly: true as const }),
				...(stage.times !== undefined && { times: stage.times }),
				...(stage.maxTimes !== undefined && { maxTimes: stage.maxTimes }),
				...(stage.optional && { optional: true }),
				...(stage.greedy && { greedy: true }),
				...(stage.until && { until: stage.until }),
				...(stage.repetitionContiguity && {
					repetitionContiguity: stage.repetitionContiguity,
				}),
			}),
		);
		const names = JSON.stringify(this.stages.map((stage) => stage.name));
		const settings = this.stages.map((stage) => [
			stage.times ?? 1,
			stage.maxTimes ?? stage.times ?? 1,
			!!stage.optional,
			!!stage.greedy,
			!!stage.until,
			stage.repetitionContiguity ?? "followedBy",
		]);
		const suffix = negative
			? `:negative:${JSON.stringify(this.stages.map((stage, index) => [stage.contiguity, settings[index]]))}`
			: variable
				? `:quantified:${JSON.stringify(settings)}`
				: repeated
					? `:times:${JSON.stringify(this.stages.map((stage) => [stage.times ?? 1, stage.repetitionContiguity ?? "followedBy"]))}`
					: "";
		return Object.freeze({
			stages: Object.freeze(stages),
			...(repeated && !variable && { occurrenceCount }),
			...(variable && { variable: true as const }),
			...(this.afterMatchSkip.kind !== "no-skip" && {
				afterMatchSkip: this.afterMatchSkip,
			}),
			...(this.eventTime && {
				timeDomain: "event-time" as const,
			}),
			...(this.withinMilliseconds !== undefined && {
				withinMs: this.withinMilliseconds,
			}),
			stateName: `cep:${names}${suffix}`,
		});
	}

	private append(name: string, contiguity: PatternContiguity): this {
		validatePatternName(name);
		if (this.stages.some((stage) => stage.name === name)) {
			throw new Error(`Pattern stage name ${name} is already in use`);
		}
		this.stages.push({ name, contiguity, conditions: [], eventOnly: true });
		return this;
	}

	private appendNegative(
		name: string,
		contiguity: "notNext" | "notFollowedBy",
	): this {
		if (this.stages.at(-1)?.optional)
			throw new Error("A negative CEP stage cannot follow an optional stage");
		return this.append(name, contiguity);
	}
}

function isNegativeStage(stage: {
	readonly contiguity: PatternContiguity;
}): boolean {
	return stage.contiguity === "notNext" || stage.contiguity === "notFollowedBy";
}

/** A record that waits for the watermark, as version 1 state saved it. */
interface PendingPatternEvent<T> {
	readonly timestamp: number;
	readonly sequence: bigint;
	readonly value: T;
}

/** The partial matches of one key, as saved in the pattern's value state. */
interface PatternProcessState<T> {
	readonly kind: "cep";
	readonly version: 2;
	readonly partialMatches: readonly PartialPatternMatch<T>[];
}

interface SkippingPatternProcessState<T> {
	readonly kind: "cep";
	readonly version: 3;
	readonly strategyKey: string;
	readonly nextSequence: bigint;
	readonly partialMatches: readonly PartialPatternMatch<T>[];
	readonly completedMatches: readonly PartialPatternMatch<T>[];
}

/**
 * The value state of builds before version 2, which also held the records
 * that wait for the watermark. Reading and writing it whole for each record
 * made bounded patterns quadratic in the number of waiting records.
 */
interface LegacyPatternProcessState<T> {
	readonly kind: "cep";
	readonly version: 1;
	readonly partialMatches: readonly PartialPatternMatch<T>[];
	readonly pendingEvents: readonly PendingPatternEvent<T>[];
	readonly nextSequence: bigint;
}

/** What a key's pattern value state holds, in any saved layout. */
interface SavedPatternState<T> {
	readonly partialMatches: readonly PartialPatternMatch<T>[];
	/** Waiting records, which only version 1 state holds. */
	readonly pendingEvents: readonly PendingPatternEvent<T>[];
}

/** The keyed states of a pattern operator. */
interface PatternStates<T> {
	/** The partial matches. */
	readonly matches: ValueState<
		PatternProcessState<T> | SkippingPatternProcessState<T>
	>;
	/**
	 * Records that wait for the watermark, by timestamp, in arrival order.
	 * Each timestamp has an event-time timer that matches its records, so
	 * buffering a record costs the same however many records wait.
	 */
	readonly pending: MapState<number, T[]>;
}

/** @internal Side outputs configured on a pattern stream. */
export interface PatternSideOutputs<T> {
	lateDataTag?: OutputTag<T>;
	timedOutTag?: OutputTag<PatternMatch<T>>;
}

/** Select one output for every completed event pattern. */
export class PatternStream<T> {
	private selected = false;

	/** @internal Wraps a stream of matches; use `match()`. */
	constructor(
		private readonly matches: DataStream<PatternMatch<T>>,
		private readonly options: PatternSideOutputs<T>,
	) {}

	/**
	 * Sends records at or behind the watermark to the side output of
	 * `select()`. Call this before selecting an event-time pattern.
	 */
	sideOutputLateData(tag: OutputTag<T>): this {
		if (this.selected)
			throw new Error("Configure CEP late data before select()");
		if (!(tag instanceof OutputTag))
			throw new TypeError("CEP late data requires an OutputTag");
		this.options.lateDataTag = tag;
		return this;
	}

	/**
	 * Sends expired partial matches to a side output of `select()`, timestamped
	 * at their deadline. Call this before selecting a pattern with `within()`.
	 */
	sideOutputTimedOut(tag: OutputTag<PatternMatch<T>>): this {
		if (this.selected)
			throw new Error("Configure CEP timed-out matches before select()");
		if (!(tag instanceof OutputTag))
			throw new TypeError("CEP timed-out matches require an OutputTag");
		this.options.timedOutTag = tag;
		return this;
	}

	/**
	 * Returns a stream of `selector`'s result for each match, with the
	 * timestamp at which the match is released. The default operator name is
	 * `"CEP Select"`.
	 */
	select<OUT>(
		selector: (match: PatternMatch<T>) => MaybePromise<OUT>,
		name = "CEP Select",
	): DataStream<OUT> {
		this.selected = true;
		return this.options.lateDataTag || this.options.timedOutTag
			? this.matches.mapWithSideOutputs(selector, name)
			: this.matches.map(selector, name);
	}
}

/** Create a managed keyed process function that detects pattern matches. */
export function createPatternProcessFunction<K, T>(
	definition: PatternDefinition<T>,
	lateDataTag?: OutputTag<T>,
	timedOutTag?: OutputTag<PatternMatch<T>>,
): KeyedProcessFunction<K, T, PatternMatch<T>> {
	if (
		definition.afterMatchSkip &&
		definition.afterMatchSkip.kind !== "no-skip"
	) {
		return createSkippingPatternProcessFunction(
			definition,
			definition.afterMatchSkip,
			lateDataTag,
			timedOutTag,
		);
	}
	const matchesDescriptor = new ValueStateDescriptor<
		PatternProcessState<T> | SkippingPatternProcessState<T>
	>(definition.stateName);
	const pendingDescriptor = new MapStateDescriptor<number, T[]>(
		`${definition.stateName}:pending`,
	);
	let states: PatternStates<T> | undefined;

	return {
		open(runtimeContext) {
			states = {
				matches: definition.variable
					? runtimeContext.getState(matchesDescriptor)
					: ownedValueState(runtimeContext, matchesDescriptor),
				pending: runtimeContext.getMapState(pendingDescriptor),
			};
		},
		async processElement(value, context, output) {
			const patternStates = requirePatternStates(states);
			if (isEventTimePattern(definition)) {
				bufferPatternEvent(patternStates.pending, value, context, lateDataTag);
				return;
			}
			// Unbounded patterns match records as they arrive, so they do not
			// depend on watermarks.
			const next = await matchPatternRecord(
				definition,
				value,
				context.timestamp,
				readPartialMatches(patternStates),
				context,
				output,
			);
			writePartialMatches(patternStates.matches, next);
		},
		async onTimer(timestamp, context, output) {
			if (context.timeDomain !== "event-time") return;
			const patternStates = requirePatternStates(states);
			let partialMatches = readPartialMatches(patternStates);
			const watermark =
				definition.stages.at(-1)?.contiguity === "notFollowedBy"
					? Math.max(timestamp, context.currentWatermark)
					: timestamp;
			const dueTimes = duePatternTimes(
				patternStates.pending,
				timestamp,
				watermark,
			);
			const advance = (time: number) => {
				if (
					isEventOnlyPair(definition) &&
					(partialMatches[0]?.expiresAt === undefined ||
						partialMatches[0].expiresAt > time)
				)
					return;
				const timedOut: PartialPatternMatch<T>[] | undefined = timedOutTag
					? []
					: undefined;
				partialMatches = expireVariableMatches(
					definition,
					partialMatches,
					time,
					(match) =>
						output.collect(
							match.events,
							Number.isFinite(time) ? time : Number.MAX_SAFE_INTEGER,
						),
					timedOut,
				);
				emitTimedOutMatches(timedOut, timedOutTag, context);
			};
			for (const time of dueTimes) {
				const due = patternStates.pending.get(time) ?? [];
				patternStates.pending.remove(time);
				if (time !== timestamp)
					context.timerService().deleteEventTimeTimer(time);
				advance(time);
				for (const value of due) {
					partialMatches = await matchPatternRecord(
						definition,
						value,
						time,
						partialMatches,
						context,
						output,
					);
				}
			}
			// Release pending matches after all records up to the watermark.
			advance(watermark);
			writePartialMatches(patternStates.matches, partialMatches);
		},
	};
}

/** Emit timeouts after matches released by the same time advance. */
function emitTimedOutMatches<K, T>(
	matches: readonly PartialPatternMatch<T>[] | undefined,
	tag: OutputTag<PatternMatch<T>> | undefined,
	context: KeyedProcessContext<K>,
): void {
	if (!tag) return;
	for (const match of matches ?? [])
		context.output(tag, cloneCheckpointState(match.events), match.expiresAt);
}

/**
 * Event-time patterns buffer each record until the watermark reaches it,
 * then match in timestamp order.
 */
function bufferPatternEvent<K, T>(
	pending: MapState<number, T[]>,
	value: T,
	context: KeyedProcessContext<K>,
	lateDataTag: OutputTag<T> | undefined,
): void {
	const timestamp = context.timestamp;
	if (timestamp === undefined) {
		throw new Error("Event-time CEP patterns require timestamped records");
	}
	if (!Number.isSafeInteger(timestamp)) {
		throw new Error("Event-time CEP patterns require safe integer timestamps");
	}
	if (timestamp <= context.currentWatermark) {
		if (lateDataTag) context.output(lateDataTag, value);
		return;
	}
	appendMapListValue(pending, timestamp, value);
	context.timerService().registerEventTimeTimer(timestamp);
}

function duePatternTimes<T>(
	pending: MapState<number, T[]>,
	timer: number,
	watermark: number,
): number[] {
	// A timer at the watermark is already the earliest outstanding timer.
	if (timer === watermark) return [timer];
	return [...pending.keys()]
		.filter((time) => time <= watermark)
		.sort((left, right) => left - right);
}

/**
 * Returns the current key's partial matches. Version 1 state also holds
 * waiting records; they move to the pending map first, ahead of records
 * buffered since the restore at the same timestamps, which arrived later.
 * Their timers were saved with them.
 */
function readPartialMatches<T>(
	states: PatternStates<T>,
): readonly PartialPatternMatch<T>[] {
	const saved = readPatternState<T>(states.matches.value());
	if (saved.pendingEvents.length > 0) {
		movePendingPatternEvents(states.pending, saved.pendingEvents);
		writePartialMatches(states.matches, saved.partialMatches);
	}
	return saved.partialMatches;
}

function movePendingPatternEvents<T>(
	pending: MapState<number, T[]>,
	events: readonly PendingPatternEvent<T>[],
): void {
	const byTimestamp = new Map<number, T[]>();
	for (const event of [...events].sort(comparePatternEvents)) {
		const values = byTimestamp.get(event.timestamp) ?? [];
		values.push(event.value);
		byTimestamp.set(event.timestamp, values);
	}
	for (const [timestamp, values] of byTimestamp) {
		const later = pending.get(timestamp) ?? [];
		pending.put(timestamp, [...values, ...later]);
	}
}

function writePartialMatches<T>(
	state: ValueState<PatternProcessState<T> | SkippingPatternProcessState<T>>,
	partialMatches: readonly PartialPatternMatch<T>[],
): void {
	if (partialMatches.length === 0) state.clear();
	else state.update({ kind: "cep", version: 2, partialMatches });
}

interface SkippingMatches<T> {
	nextSequence: bigint;
	partialMatches: readonly PartialPatternMatch<T>[];
	completedMatches: readonly PartialPatternMatch<T>[];
}

/** Create the operator that orders and prunes matches for an after-match strategy. */
function createSkippingPatternProcessFunction<K, T>(
	definition: PatternDefinition<T>,
	strategy: AfterMatchSkipStrategy,
	lateDataTag: OutputTag<T> | undefined,
	timedOutTag: OutputTag<PatternMatch<T>> | undefined,
): KeyedProcessFunction<K, T, PatternMatch<T>> {
	const matchesDescriptor = new ValueStateDescriptor<
		PatternProcessState<T> | SkippingPatternProcessState<T>
	>(definition.stateName);
	const pendingDescriptor = new MapStateDescriptor<number, T[]>(
		`${definition.stateName}:pending`,
	);
	let states: PatternStates<T> | undefined;
	return {
		open(runtimeContext) {
			states = {
				matches: runtimeContext.getState(matchesDescriptor),
				pending: runtimeContext.getMapState(pendingDescriptor),
			};
		},
		async processElement(value, context, output) {
			const current = requirePatternStates(states);
			if (isEventTimePattern(definition)) {
				bufferPatternEvent(current.pending, value, context, lateDataTag);
				return;
			}
			const matches = readSkippingMatches(current, definition, strategy);
			await processSkippingRecord(
				matches,
				definition,
				strategy,
				value,
				context.timestamp,
				context,
				output,
				timedOutTag,
			);
			writeSkippingMatches(current.matches, matches, strategy);
		},
		async onTimer(timestamp, context, output) {
			if (context.timeDomain !== "event-time") return;
			const current = requirePatternStates(states);
			const matches = readSkippingMatches(current, definition, strategy);
			const watermark = Math.max(timestamp, context.currentWatermark);
			// Drain buffered events up to this watermark before advancing time.
			// This releases held matches at the next event or watermark, as in Flink.
			const dueTimes = duePatternTimes(current.pending, timestamp, watermark);
			for (const time of dueTimes) {
				const due = current.pending.get(time) ?? [];
				current.pending.remove(time);
				if (time !== timestamp)
					context.timerService().deleteEventTimeTimer(time);
				for (const value of due) {
					await processSkippingRecord(
						matches,
						definition,
						strategy,
						value,
						time,
						context,
						output,
						timedOutTag,
					);
				}
			}
			advanceSkippingTime(
				matches,
				definition,
				strategy,
				watermark,
				output,
				Number.isFinite(watermark) ? watermark : Number.MAX_SAFE_INTEGER,
				timedOutTag,
				context,
			);
			writeSkippingMatches(current.matches, matches, strategy);
		},
	};
}

async function processSkippingRecord<K, T>(
	matches: SkippingMatches<T>,
	definition: PatternDefinition<T>,
	strategy: AfterMatchSkipStrategy,
	value: T,
	timestamp: number | undefined,
	context: KeyedProcessContext<K>,
	output: StreamCollector<PatternMatch<T>>,
	timedOutTag: OutputTag<PatternMatch<T>> | undefined,
): Promise<void> {
	advanceSkippingTime(
		matches,
		definition,
		strategy,
		timestamp ?? context.currentWatermark,
		output,
		timestamp,
		timedOutTag,
		context,
	);
	const tracking = {
		sequence: matches.nextSequence++,
		completed: [] as PartialPatternMatch<T>[],
	};
	matches.partialMatches = await matchPatternRecord(
		definition,
		value,
		timestamp,
		matches.partialMatches,
		context,
		output,
		tracking,
	);
	if (definition.variable) {
		const completed = [...matches.completedMatches];
		for (const candidate of patternMatchHeap(tracking.completed, definition)) {
			pushPatternMatch(completed, candidate, definition);
		}
		matches.completedMatches = completed;
	} else {
		matches.completedMatches = [
			...matches.completedMatches,
			...tracking.completed,
		];
	}
	releaseSkippingMatches(matches, definition, strategy, timestamp, output);
}

function advanceSkippingTime<K, T>(
	matches: SkippingMatches<T>,
	definition: PatternDefinition<T>,
	strategy: AfterMatchSkipStrategy,
	time: number,
	output: StreamCollector<PatternMatch<T>>,
	timestamp: number | undefined,
	timedOutTag: OutputTag<PatternMatch<T>> | undefined,
	context: KeyedProcessContext<K>,
): void {
	let expiredMatches: PartialPatternMatch<T>[] | undefined;
	const timedOut: PartialPatternMatch<T>[] | undefined = timedOutTag
		? []
		: undefined;
	const active = expireVariableMatches(
		definition,
		matches.partialMatches,
		time,
		(completed) => {
			// Completed negative matches share the same ordering as other matches.
			if (!expiredMatches) expiredMatches = [...matches.completedMatches];
			pushPatternMatch(expiredMatches, completed, definition);
		},
		timedOut,
	);
	if (expiredMatches) matches.completedMatches = expiredMatches;
	matches.partialMatches = definition.variable
		? patternMatchHeap(active, definition)
		: active;
	releaseSkippingMatches(matches, definition, strategy, timestamp, output);
	emitTimedOutMatches(timedOut, timedOutTag, context);
}

/** Release the earliest completed match once no earlier partial match can finish. */
function releaseSkippingMatches<T>(
	matches: SkippingMatches<T>,
	definition: PatternDefinition<T>,
	strategy: AfterMatchSkipStrategy,
	timestamp: number | undefined,
	output: StreamCollector<PatternMatch<T>>,
): void {
	if (definition.variable) {
		releaseVariableSkippingMatches(
			matches,
			definition,
			strategy,
			timestamp,
			output,
		);
		return;
	}
	const start = (match: PartialPatternMatch<T>) =>
		firstMatchedEventId(match, definition)!;
	matches.completedMatches = [...matches.completedMatches].sort(
		(left, right) =>
			start(left) < start(right) ? -1 : start(left) > start(right) ? 1 : 0,
	);
	while (matches.completedMatches.length > 0) {
		const candidate = matches.completedMatches[0]!;
		if (
			matches.partialMatches.some(
				(partial) => start(partial) < start(candidate),
			)
		)
			return;
		matches.completedMatches = matches.completedMatches.slice(1);
		const boundary = skippingBoundary(candidate, definition, strategy);
		if (boundary) {
			const keep = (match: PartialPatternMatch<T>) =>
				boundary.inclusive
					? start(match) > boundary.id
					: start(match) >= boundary.id;
			matches.partialMatches = matches.partialMatches.filter(keep);
			matches.completedMatches = matches.completedMatches.filter(keep);
		}
		output.collect(candidate.events, timestamp);
	}
}

function releaseVariableSkippingMatches<T>(
	matches: SkippingMatches<T>,
	definition: PatternDefinition<T>,
	strategy: AfterMatchSkipStrategy,
	timestamp: number | undefined,
	output: StreamCollector<PatternMatch<T>>,
): void {
	let completed = [...matches.completedMatches];
	while (completed.length > 0) {
		const candidate = completed[0]!;
		const partial = matches.partialMatches[0];
		if (
			partial &&
			firstMatchedEventId(partial, definition)! <
				firstMatchedEventId(candidate, definition)!
		)
			break;
		popPatternMatch(completed, definition);
		const boundary = skippingBoundary(candidate, definition, strategy);
		if (boundary) {
			const keep = (match: PartialPatternMatch<T>) =>
				boundary.inclusive
					? firstMatchedEventId(match, definition)! > boundary.id
					: firstMatchedEventId(match, definition)! >= boundary.id;
			matches.partialMatches = filterPatternMatchHeap(
				matches.partialMatches,
				keep,
				definition,
			);
			completed = [...filterPatternMatchHeap(completed, keep, definition)];
		}
		output.collect(candidate.events, timestamp);
	}
	matches.completedMatches = completed;
}

function skippingBoundary<T>(
	match: PartialPatternMatch<T>,
	definition: PatternDefinition<T>,
	strategy: AfterMatchSkipStrategy,
): { readonly id: bigint; readonly inclusive: boolean } | undefined {
	const first = firstMatchedEventId(match, definition)!;
	if (strategy.kind === "skip-to-next") return { id: first, inclusive: true };
	if (strategy.kind === "skip-past-last-event") {
		return {
			id: lastMatchedEventId(match, definition)!,
			inclusive: true,
		};
	}
	const name = strategy.patternName!;
	const id =
		strategy.kind === "skip-to-last"
			? lastPatternEventId(match, name)
			: firstPatternEventId(match, name);
	if (strategy.throwOnMiss && (id === undefined || id === first)) {
		throw new Error(
			`Cannot skip to CEP stage ${name} ${id === undefined ? "because it is missing" : "because it starts the match"}`,
		);
	}
	return id === undefined ? undefined : { id, inclusive: false };
}

function readSkippingMatches<T>(
	states: PatternStates<T>,
	definition: PatternDefinition<T>,
	strategy: AfterMatchSkipStrategy,
): SkippingMatches<T> {
	const raw: unknown = states.matches.value();
	if (raw && typeof raw === "object" && "version" in raw && raw.version === 3) {
		const saved = raw as Partial<SkippingPatternProcessState<T>>;
		if (
			saved.kind !== "cep" ||
			typeof saved.strategyKey !== "string" ||
			typeof saved.nextSequence !== "bigint" ||
			saved.nextSequence < 0n ||
			!Array.isArray(saved.partialMatches) ||
			!Array.isArray(saved.completedMatches)
		) {
			throw new Error("Invalid CEP checkpoint state");
		}
		if (saved.strategyKey !== afterMatchSkipKey(strategy)) {
			throw new Error(
				"CEP checkpoint uses a different after-match skip strategy",
			);
		}
		for (const partial of saved.partialMatches) {
			validateTrackedMatch(partial, definition, saved.nextSequence, false);
		}
		for (const completed of saved.completedMatches) {
			validateTrackedMatch(completed, definition, saved.nextSequence, true);
		}
		return {
			nextSequence: saved.nextSequence,
			partialMatches: saved.partialMatches,
			completedMatches: saved.completedMatches,
		};
	}
	const legacy = readPatternState<T>(raw);
	if (legacy.partialMatches.length > 0) {
		throw new Error(
			"Legacy CEP checkpoint has live matches without event positions; restore with the original strategy",
		);
	}
	if (legacy.pendingEvents.length > 0) {
		movePendingPatternEvents(states.pending, legacy.pendingEvents);
		states.matches.clear();
	}
	return { nextSequence: 0n, partialMatches: [], completedMatches: [] };
}

function validateTrackedMatch<T>(
	match: PartialPatternMatch<T>,
	definition: PatternDefinition<T>,
	nextSequence: bigint,
	completed: boolean,
): void {
	if (definition.variable) {
		validateVariableTrackedMatch(match, definition, nextSequence, completed);
		return;
	}
	if (
		!match ||
		typeof match !== "object" ||
		!Number.isSafeInteger(match.nextStage) ||
		match.nextStage < 1 ||
		match.nextStage > patternStageCount(definition) ||
		(match.nextStage === patternStageCount(definition)) !== completed ||
		!match.events ||
		typeof match.events !== "object" ||
		!match.eventIds ||
		typeof match.eventIds !== "object"
	) {
		throw new Error("Invalid CEP checkpoint state");
	}
	let previous = -1n;
	let remaining = match.nextStage;
	for (const stage of definition.stages) {
		if (remaining === 0) break;
		const count = Math.min(stage.times ?? 1, remaining);
		const rawIds = match.eventIds[stage.name];
		const ids = typeof rawIds === "bigint" ? [rawIds] : rawIds;
		const events = match.events[stage.name];
		if (
			!Array.isArray(ids) ||
			ids.length !== count ||
			!Array.isArray(events) ||
			events.length !== count
		) {
			throw new Error("Invalid CEP checkpoint state");
		}
		for (const id of ids) {
			if (typeof id !== "bigint" || id <= previous || id >= nextSequence)
				throw new Error("Invalid CEP checkpoint state");
			previous = id;
		}
		remaining -= count;
	}
}

function writeSkippingMatches<T>(
	state: ValueState<PatternProcessState<T> | SkippingPatternProcessState<T>>,
	matches: SkippingMatches<T>,
	strategy: AfterMatchSkipStrategy,
): void {
	if (
		matches.partialMatches.length === 0 &&
		matches.completedMatches.length === 0
	) {
		state.clear();
	} else {
		state.update({
			kind: "cep",
			version: 3,
			strategyKey: afterMatchSkipKey(strategy),
			...matches,
		});
	}
}

/**
 * Match one record against the saved partial matches, emit completed
 * matches, and return the partial matches to keep.
 */
async function matchPatternRecord<K, T>(
	definition: PatternDefinition<T>,
	value: T,
	timestamp: number | undefined,
	saved: readonly PartialPatternMatch<T>[],
	context: KeyedProcessContext<K>,
	output: StreamCollector<PatternMatch<T>>,
	tracking?: {
		readonly sequence: bigint;
		readonly completed: PartialPatternMatch<T>[];
	},
): Promise<readonly PartialPatternMatch<T>[]> {
	if (definition.variable) {
		return matchVariablePatternRecord(
			definition,
			value,
			timestamp,
			saved,
			context,
			output,
			tracking,
		);
	}
	if (!tracking && isEventOnlyPair(definition)) {
		const stage = definition.stages[1]!;
		const matches = saved as PartialPatternMatch<T>[];
		const eventTime = timestamp ?? context.currentWatermark;
		if (
			matches.length &&
			(await stageAccepts(stage, value, emptyPatternMatch<T>()))
		) {
			for (const partial of matches) {
				if (partial.expiresAt !== undefined && partial.expiresAt <= eventTime)
					continue;
				if (
					isEventTimePattern(definition) &&
					partial.startedAt !== undefined &&
					timestamp !== undefined &&
					timestamp < partial.startedAt
				)
					continue;
				completePatternMatch(
					extendPartialMatch(definition, partial, 1, value),
					timestamp,
					output,
					undefined,
				);
			}
			if (stage.contiguity !== "followedByAny") matches.length = 0;
		} else if (stage.contiguity === "next") matches.length = 0;
		const first = await startPartialMatch(definition, value, timestamp);
		if (
			first &&
			(first.expiresAt === undefined || first.expiresAt > eventTime)
		) {
			matches.push(first);
			if (first.expiresAt !== undefined)
				context.timerService().registerEventTimeTimer(first.expiresAt);
		}
		return matches;
	}
	const eventTime = timestamp ?? context.currentWatermark;
	const active = saved.filter(
		(partial) =>
			partial.expiresAt === undefined || partial.expiresAt > eventTime,
	);
	const next: PartialPatternMatch<T>[] = [];

	for (const partial of active) {
		const nextIndex = partial.nextStage;
		const stage = patternStageAt(definition, nextIndex);
		if (!stage) throw new Error("CEP state refers to an unknown pattern stage");
		if (
			isEventTimePattern(definition) &&
			partial.startedAt !== undefined &&
			timestamp !== undefined &&
			timestamp < partial.startedAt
		) {
			if (stage.contiguity !== "next") next.push(partial);
			continue;
		}
		if (
			!(await stageAccepts(
				stage,
				value,
				stage.conditions.length
					? cloneCheckpointState(partial.events)
					: partial.events,
			))
		) {
			if (stage.contiguity !== "next") next.push(partial);
			continue;
		}

		const extended = extendPartialMatch(
			definition,
			partial,
			nextIndex,
			value,
			tracking?.sequence,
		);
		if (extended.nextStage === patternStageCount(definition)) {
			completePatternMatch(extended, timestamp, output, tracking);
		} else {
			next.push(extended);
		}
		if (stage.contiguity === "followedByAny") next.push(partial);
	}

	const first = await startPartialMatch(
		definition,
		value,
		timestamp,
		tracking?.sequence,
	);
	if (first?.nextStage === patternStageCount(definition)) {
		completePatternMatch(first, timestamp, output, tracking);
	} else if (
		first &&
		(first.expiresAt === undefined || first.expiresAt > eventTime)
	) {
		next.push(first);
		if (first.expiresAt !== undefined) {
			context.timerService().registerEventTimeTimer(first.expiresAt);
		}
	}
	return next;
}

function isEventOnlyPair<T>(definition: PatternDefinition<T>): boolean {
	const stage = definition.stages[1];
	return (
		!definition.variable &&
		definition.occurrenceCount === undefined &&
		definition.stages.length === 2 &&
		stage?.eventOnly === true &&
		["next", "followedBy", "followedByAny"].includes(stage.contiguity)
	);
}

function completePatternMatch<T>(
	match: PartialPatternMatch<T>,
	timestamp: number | undefined,
	output: StreamCollector<PatternMatch<T>>,
	tracking: { readonly completed: PartialPatternMatch<T>[] } | undefined,
): void {
	if (tracking) tracking.completed.push(match);
	else output.collect(cloneCheckpointState(match.events), timestamp);
}

function isEventTimePattern<T>(definition: PatternDefinition<T>): boolean {
	return (
		definition.timeDomain === "event-time" || definition.withinMs !== undefined
	);
}

/** Start a new partial match when the record satisfies the first stage. */
async function startPartialMatch<T>(
	definition: PatternDefinition<T>,
	value: T,
	timestamp: number | undefined,
	sequence?: bigint,
): Promise<PartialPatternMatch<T> | undefined> {
	const firstStage = definition.stages[0]!;
	if (!(await stageAccepts(firstStage, value, emptyPatternMatch<T>()))) {
		return undefined;
	}
	const startedAt = timestamp;
	const expiresAt =
		definition.withinMs === undefined || startedAt === undefined
			? undefined
			: patternExpiry(startedAt, definition.withinMs);
	return extendPartialMatch(
		definition,
		{
			nextStage: 0,
			events: emptyPatternMatch<T>(),
			startedAt,
			expiresAt,
		},
		0,
		value,
		sequence,
	);
}

function extendPartialMatch<T>(
	definition: PatternDefinition<T>,
	partial: PartialPatternMatch<T>,
	stageIndex: number,
	value: T,
	sequence?: bigint,
): PartialPatternMatch<T> {
	const stage = patternStageAt(definition, stageIndex)!;
	const events: Record<string, readonly T[]> = { ...partial.events };
	const previous = Object.hasOwn(events, stage.name)
		? events[stage.name]
		: undefined;
	events[stage.name] = [...(previous ?? []), cloneCheckpointState(value)];
	return {
		nextStage: stageIndex + 1,
		events,
		startedAt: partial.startedAt,
		expiresAt: partial.expiresAt,
		...(sequence !== undefined && {
			eventIds: appendPatternEventId(partial.eventIds, stage.name, sequence),
		}),
	};
}

function patternStageCount<T>(definition: PatternDefinition<T>): number {
	return definition.occurrenceCount ?? definition.stages.length;
}

function patternStageAt<T>(
	definition: PatternDefinition<T>,
	index: number,
): PatternStage<T> | undefined {
	if (definition.occurrenceCount === undefined) return definition.stages[index];
	for (const stage of definition.stages) {
		const count = stage.times ?? 1;
		if (index < count) {
			return index === 0
				? stage
				: { ...stage, contiguity: stage.repetitionContiguity ?? "followedBy" };
		}
		index -= count;
	}
	return undefined;
}

async function stageAccepts<T>(
	stage: PatternStage<T>,
	value: T,
	matched: PatternMatch<T>,
): Promise<boolean> {
	for (const condition of stage.conditions) {
		if (!(await condition(value, matched))) return false;
	}
	return true;
}

/**
 * Reads a key's pattern value state in any layout: version 2, version 1,
 * which also holds waiting records, or the array of partial matches that
 * builds before version 1 saved.
 */
function readPatternState<T>(value: unknown): SavedPatternState<T> {
	if (value === undefined || value === null) {
		return { partialMatches: [], pendingEvents: [] };
	}
	if (Array.isArray(value)) {
		return {
			partialMatches: value as readonly PartialPatternMatch<T>[],
			pendingEvents: [],
		};
	}
	if (typeof value !== "object" || !("kind" in value)) {
		throw new Error("Invalid CEP checkpoint state");
	}
	if (
		value.kind === "cep" &&
		"version" in value &&
		value.version === 3 &&
		"strategyKey" in value &&
		typeof value.strategyKey === "string" &&
		"completedMatches" in value &&
		Array.isArray(value.completedMatches)
	) {
		throw new Error(
			"CEP checkpoint uses after-match skipping; restore with the original strategy",
		);
	}
	const state = value as Partial<
		PatternProcessState<T> | LegacyPatternProcessState<T>
	>;
	if (
		state.kind === "cep" &&
		state.version === 2 &&
		Array.isArray(state.partialMatches)
	) {
		return { partialMatches: state.partialMatches, pendingEvents: [] };
	}
	const legacy = state as Partial<LegacyPatternProcessState<T>>;
	if (
		legacy.kind !== "cep" ||
		legacy.version !== 1 ||
		!Array.isArray(legacy.partialMatches) ||
		!Array.isArray(legacy.pendingEvents) ||
		typeof legacy.nextSequence !== "bigint" ||
		legacy.nextSequence < 0n
	) {
		throw new Error("Invalid CEP checkpoint state");
	}
	return {
		partialMatches: legacy.partialMatches,
		pendingEvents: legacy.pendingEvents,
	};
}

function comparePatternEvents<T>(
	left: PendingPatternEvent<T>,
	right: PendingPatternEvent<T>,
): number {
	if (left.timestamp < right.timestamp) return -1;
	if (left.timestamp > right.timestamp) return 1;
	return left.sequence < right.sequence
		? -1
		: left.sequence > right.sequence
			? 1
			: 0;
}

function requirePatternStates<T>(
	states: PatternStates<T> | undefined,
): PatternStates<T> {
	if (!states) throw new Error("CEP state is not initialized");
	return states;
}

function emptyPatternMatch<T>(): PatternMatch<T> {
	return {};
}

function patternExpiry(startedAt: number, withinMs: number): number {
	const expiry = startedAt + withinMs;
	if (!Number.isSafeInteger(expiry)) {
		throw new RangeError(
			"Pattern within interval exceeds the event-time range",
		);
	}
	return expiry;
}

function validatePatternName(name: string): void {
	if (
		name.trim().length === 0 ||
		name.includes(":") ||
		name === "__proto__" ||
		name === "constructor" ||
		name === "prototype"
	) {
		throw new Error(
			"Pattern stage names must be non-empty and omit reserved names",
		);
	}
}
