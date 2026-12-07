import { ValueStateDescriptor } from "./managed-state.js";
import type { ValueState } from "./managed-state.js";
import type { KeyedProcessFunction } from "./keyed-process-function.js";
import type { MaybePromise } from "./types.js";
import type { DataStream } from "./data-stream.js";

export type PatternMatch<T> = Readonly<Record<string, readonly T[]>>;

export type PatternCondition<T> = (
	value: T,
	matched: PatternMatch<T>,
) => MaybePromise<boolean>;

export type PatternContiguity =
	| "start"
	| "next"
	| "followedBy"
	| "followedByAny";

export interface PatternStage<T> {
	readonly name: string;
	readonly contiguity: PatternContiguity;
	readonly conditions: readonly PatternCondition<T>[];
}

export interface PatternDefinition<T> {
	readonly stages: readonly PatternStage<T>[];
	readonly withinMs?: number;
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

/** Select one output for every completed event pattern. */
export class PatternStream<T> {
	constructor(private readonly matches: DataStream<PatternMatch<T>>) {}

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
	const stateDescriptor = new ValueStateDescriptor<
		readonly PartialPatternMatch<T>[]
	>(definition.stateName);
	let partialMatches: ValueState<readonly PartialPatternMatch<T>[]> | undefined;

	const emitOrContinue = (
		partial: PartialPatternMatch<T>,
		stageIndex: number,
		value: T,
	): PartialPatternMatch<T> => {
		const stage = definition.stages[stageIndex]!;
		const events: Record<string, readonly T[]> = { ...partial.events };
		events[stage.name] = [...(events[stage.name] ?? []), value];
		return {
			nextStage: stageIndex + 1,
			events,
			startedAt: partial.startedAt,
			expiresAt: partial.expiresAt,
		};
	};

	const accepts = async (
		stage: PatternStage<T>,
		value: T,
		matched: PatternMatch<T>,
	): Promise<boolean> => {
		for (const condition of stage.conditions) {
			if (!(await condition(value, matched))) return false;
		}
		return true;
	};

	return {
		open(runtimeContext) {
			partialMatches = runtimeContext.getState(stateDescriptor);
		},
		async processElement(value, context, output) {
			const state = requirePatternState(partialMatches);
			const timestamp = context.timestamp;
			if (definition.withinMs !== undefined) {
				if (timestamp === undefined || !Number.isSafeInteger(timestamp)) {
					throw new Error(
						"Event-time CEP patterns require timestamped records",
					);
				}
			}
			const watermark = context.currentWatermark;
			const saved = state.value() ?? [];
			const active = saved.filter(
				(partial) =>
					partial.expiresAt === undefined || partial.expiresAt > watermark,
			);
			const next: PartialPatternMatch<T>[] = [];

			for (const partial of active) {
				const nextIndex = partial.nextStage;
				const stage = definition.stages[nextIndex];
				if (!stage)
					throw new Error("CEP state refers to an unknown pattern stage");
				if (
					partial.expiresAt !== undefined &&
					timestamp !== undefined &&
					timestamp >= partial.expiresAt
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
				if (!(await accepts(stage, value, partial.events))) {
					if (stage.contiguity !== "next") next.push(partial);
					continue;
				}

				const extended = emitOrContinue(partial, nextIndex, value);
				if (extended.nextStage === definition.stages.length) {
					output.collect(extended.events, timestamp);
				} else {
					next.push(extended);
				}
				if (stage.contiguity === "followedByAny") next.push(partial);
			}

			const firstStage = definition.stages[0]!;
			if (await accepts(firstStage, value, emptyPatternMatch<T>())) {
				const startedAt = timestamp;
				const expiresAt =
					definition.withinMs === undefined || startedAt === undefined
						? undefined
						: patternExpiry(startedAt, definition.withinMs);
				const first = emitOrContinue(
					{
						nextStage: 0,
						events: emptyPatternMatch<T>(),
						startedAt,
						expiresAt,
					},
					0,
					value,
				);
				if (first.nextStage === definition.stages.length) {
					output.collect(first.events, timestamp);
				} else if (expiresAt === undefined || expiresAt > watermark) {
					next.push(first);
					if (expiresAt !== undefined) {
						context.timerService().registerEventTimeTimer(expiresAt);
					}
				}
			}

			if (next.length === 0) state.clear();
			else state.update(next);
		},
		onTimer(timestamp, context) {
			if (context.timeDomain !== "event-time") return;
			const state = requirePatternState(partialMatches);
			const saved = state.value() ?? [];
			const remaining = saved.filter(
				(partial) =>
					partial.expiresAt === undefined || partial.expiresAt > timestamp,
			);
			if (remaining.length === 0) state.clear();
			else state.update(remaining);
		},
	};
}

function requirePatternState<T>(
	state: ValueState<readonly PartialPatternMatch<T>[]> | undefined,
): ValueState<readonly PartialPatternMatch<T>[]> {
	if (!state) throw new Error("CEP state is not initialized");
	return state;
}

function emptyPatternMatch<T>(): PatternMatch<T> {
	return {};
}

function patternExpiry(startedAt: number, withinMs: number): number {
	const expiry = startedAt + withinMs + 1;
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
