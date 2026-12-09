import {
	appendMapListValue,
	MapStateDescriptor,
	ValueStateDescriptor,
} from "./managed-state.js";
import type { MapState, ValueState } from "./managed-state.js";
import type {
	KeyedProcessContext,
	KeyedProcessFunction,
	StreamCollector,
} from "./keyed-process-function.js";
import type { MaybePromise } from "./types.js";
import type { DataStream } from "./data-stream.js";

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
 * matches.
 */
export type PatternContiguity =
	| "start"
	| "next"
	| "followedBy"
	| "followedByAny";

/** One stage of a compiled pattern. */
export interface PatternStage<T> {
	/** The stage name, under which a match holds the stage's records. */
	readonly name: string;
	/** How the stage follows the one before it. */
	readonly contiguity: PatternContiguity;
	/** The conditions a record must all meet to match the stage. */
	readonly conditions: readonly PatternCondition<T>[];
}

/** A compiled pattern, as `Pattern.compile()` returns it. */
export interface PatternDefinition<T> {
	/** The stages, in order. */
	readonly stages: readonly PatternStage<T>[];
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
}

/** Build a sequential event pattern for `KeyedStream.match()`. */
export class Pattern<T> {
	private readonly stages: MutablePatternStage<T>[];
	private withinMilliseconds: number | undefined;

	private constructor(name: string) {
		validatePatternName(name);
		this.stages = [{ name, contiguity: "start", conditions: [] }];
	}

	/**
	 * Starts a pattern whose first stage is `name`.
	 *
	 * @throws Error if `name` is blank, contains `:`, or is `__proto__`,
	 * `constructor`, or `prototype`.
	 */
	static begin<T>(name: string): Pattern<T> {
		return new Pattern<T>(name);
	}

	/** Add a condition to the current stage; multiple conditions are ANDed. */
	where(condition: PatternCondition<T>): this {
		if (typeof condition !== "function") {
			throw new TypeError("Pattern condition must be a function");
		}
		const current = this.stages.at(-1);
		if (!current) throw new Error("Pattern has no active stage");
		current.conditions.push(condition);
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

	/** Emit a match for every later event that satisfies the next stage. */
	followedByAny(name: string): this {
		return this.append(name, "followedByAny");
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
		const stages = this.stages.map((stage) =>
			Object.freeze({
				name: stage.name,
				contiguity: stage.contiguity,
				conditions: Object.freeze([...stage.conditions]),
			}),
		);
		return Object.freeze({
			stages: Object.freeze(stages),
			...(this.withinMilliseconds !== undefined && {
				withinMs: this.withinMilliseconds,
			}),
			stateName: `cep:${JSON.stringify(this.stages.map((stage) => stage.name))}`,
		});
	}

	private append(name: string, contiguity: PatternContiguity): this {
		validatePatternName(name);
		if (this.stages.some((stage) => stage.name === name)) {
			throw new Error(`Pattern stage name ${name} is already in use`);
		}
		this.stages.push({ name, contiguity, conditions: [] });
		return this;
	}
}

interface PartialPatternMatch<T> {
	readonly nextStage: number;
	readonly events: PatternMatch<T>;
	readonly startedAt: number | undefined;
	readonly expiresAt: number | undefined;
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
	readonly matches: ValueState<PatternProcessState<T>>;
	/**
	 * Records that wait for the watermark, by timestamp, in arrival order.
	 * Each timestamp has an event-time timer that matches its records, so
	 * buffering a record costs the same however many records wait.
	 */
	readonly pending: MapState<number, T[]>;
}

/** Select one output for every completed event pattern. */
export class PatternStream<T> {
	/** @internal Wraps a stream of matches; use `match()`. */
	constructor(private readonly matches: DataStream<PatternMatch<T>>) {}

	/**
	 * Returns a stream of `selector`'s result for each match, with the
	 * timestamp of the record that completed the match. The default operator
	 * name is `"CEP Select"`.
	 */
	select<OUT>(
		selector: (match: PatternMatch<T>) => MaybePromise<OUT>,
		name = "CEP Select",
	): DataStream<OUT> {
		return this.matches.map(selector, name);
	}
}

/** Create a managed keyed process function that detects pattern matches. */
export function createPatternProcessFunction<K, T>(
	definition: PatternDefinition<T>,
): KeyedProcessFunction<K, T, PatternMatch<T>> {
	const matchesDescriptor = new ValueStateDescriptor<PatternProcessState<T>>(
		definition.stateName,
	);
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
			const patternStates = requirePatternStates(states);
			if (definition.withinMs !== undefined) {
				bufferPatternEvent(patternStates.pending, value, context);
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
			// Every waiting record has a timer at its timestamp, and timers fire
			// in timestamp order, so the records due now are the ones at this
			// timestamp.
			const due = patternStates.pending.get(timestamp) ?? [];
			patternStates.pending.remove(timestamp);
			for (const value of due) {
				partialMatches = await matchPatternRecord(
					definition,
					value,
					timestamp,
					partialMatches,
					context,
					output,
				);
			}
			writePartialMatches(
				patternStates.matches,
				partialMatches.filter(
					(partial) =>
						partial.expiresAt === undefined || partial.expiresAt > timestamp,
				),
			);
		},
	};
}

/**
 * Bounded patterns run in event time: buffer each record until the
 * watermark passes it, then match in timestamp order.
 */
function bufferPatternEvent<K, T>(
	pending: MapState<number, T[]>,
	value: T,
	context: KeyedProcessContext<K>,
): void {
	const timestamp = context.timestamp;
	if (timestamp === undefined) {
		throw new Error("Event-time CEP patterns require timestamped records");
	}
	if (!Number.isSafeInteger(timestamp)) {
		throw new Error("Event-time CEP patterns require safe integer timestamps");
	}
	if (timestamp <= context.currentWatermark) return;
	appendMapListValue(pending, timestamp, value);
	context.timerService().registerEventTimeTimer(timestamp);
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
		const byTimestamp = new Map<number, T[]>();
		for (const event of [...saved.pendingEvents].sort(comparePatternEvents)) {
			const values = byTimestamp.get(event.timestamp) ?? [];
			values.push(event.value);
			byTimestamp.set(event.timestamp, values);
		}
		for (const [timestamp, values] of byTimestamp) {
			const later = states.pending.get(timestamp) ?? [];
			states.pending.put(timestamp, [...values, ...later]);
		}
		writePartialMatches(states.matches, saved.partialMatches);
	}
	return saved.partialMatches;
}

function writePartialMatches<T>(
	state: ValueState<PatternProcessState<T>>,
	partialMatches: readonly PartialPatternMatch<T>[],
): void {
	if (partialMatches.length === 0) state.clear();
	else state.update({ kind: "cep", version: 2, partialMatches });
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
): Promise<readonly PartialPatternMatch<T>[]> {
	const eventTime = timestamp ?? context.currentWatermark;
	const active = saved.filter(
		(partial) =>
			partial.expiresAt === undefined || partial.expiresAt > eventTime,
	);
	const next: PartialPatternMatch<T>[] = [];

	for (const partial of active) {
		const nextIndex = partial.nextStage;
		const stage = definition.stages[nextIndex];
		if (!stage) throw new Error("CEP state refers to an unknown pattern stage");
		if (
			partial.expiresAt !== undefined &&
			timestamp !== undefined &&
			timestamp > partial.expiresAt
		) {
			continue;
		}
		if (
			partial.startedAt !== undefined &&
			timestamp !== undefined &&
			timestamp < partial.startedAt
		) {
			if (stage.contiguity !== "next") next.push(partial);
			continue;
		}
		if (!(await stageAccepts(stage, value, partial.events))) {
			if (stage.contiguity !== "next") next.push(partial);
			continue;
		}

		const extended = extendPartialMatch(definition, partial, nextIndex, value);
		if (extended.nextStage === definition.stages.length) {
			output.collect(extended.events, timestamp);
		} else {
			next.push(extended);
		}
		if (stage.contiguity === "followedByAny") next.push(partial);
	}

	const first = await startPartialMatch(definition, value, timestamp);
	if (first?.nextStage === definition.stages.length) {
		output.collect(first.events, timestamp);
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

/** Start a new partial match when the record satisfies the first stage. */
async function startPartialMatch<T>(
	definition: PatternDefinition<T>,
	value: T,
	timestamp: number | undefined,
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
	);
}

function extendPartialMatch<T>(
	definition: PatternDefinition<T>,
	partial: PartialPatternMatch<T>,
	stageIndex: number,
	value: T,
): PartialPatternMatch<T> {
	const stage = definition.stages[stageIndex]!;
	const events: Record<string, readonly T[]> = { ...partial.events };
	events[stage.name] = [...(events[stage.name] ?? []), value];
	return {
		nextStage: stageIndex + 1,
		events,
		startedAt: partial.startedAt,
		expiresAt: partial.expiresAt,
	};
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
