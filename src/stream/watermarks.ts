/**
 * Where a `WatermarkGenerator` sends watermarks and idleness changes for its
 * stream or split. Its methods work only while the runtime is calling
 * `onEvent()` or `onPeriodicEmit()`; at other times they throw.
 */
export interface WatermarkOutput {
	/**
	 * Advances the watermark to `timestamp`, and marks an idle input active.
	 * Timestamps at or below the current watermark leave its value unchanged.
	 * Changes from one callback are forwarded in the order they occur.
	 *
	 * @throws RangeError when `timestamp` is neither a safe integer nor `Infinity`.
	 */
	emitWatermark(timestamp: number): void;
	/** Marks the input active again after `markIdle()`. */
	markActive(): void;
	/** Marks the input idle, so it no longer holds back downstream watermarks. */
	markIdle(): void;
}

/**
 * Custom watermark logic for `WatermarkStrategy.forGenerator()`. The runtime
 * creates one generator per source split, or per stream when there are no
 * splits, in each execution attempt.
 */
export interface WatermarkGenerator<T> {
	/** Called for each record, with its event timestamp. */
	onEvent(event: T, eventTimestamp: number, output: WatermarkOutput): void;
	/**
	 * Called every auto-watermark interval; never when the interval is 0.
	 * Emit watermarks that depend on time rather than on records here.
	 */
	onPeriodicEmit(output: WatermarkOutput): void;
}

/**
 * Returns a record's event timestamp in milliseconds, as a number or a
 * `Date`. `previousTimestamp` is the timestamp the record had before. The
 * result must be a safe integer, or the job fails with a `RangeError`.
 */
export type WatermarkTimestampAssigner<T> = (
	event: T,
	previousTimestamp?: number,
) => number | Date;

/** Watermark alignment settings, from `WatermarkStrategy.withWatermarkAlignment()`. */
export interface WatermarkAlignmentConfig {
	/** Name of the group of sources or splits that are aligned with each other. */
	readonly group: string;
	/**
	 * How far, in milliseconds, a watermark may run ahead of the lowest
	 * watermark in the group before its input is paused.
	 */
	readonly maxAllowedDriftMs: number;
	/** Milliseconds between updates of the group's lowest watermark. */
	readonly updateIntervalMs: number;
}

/**
 * Generates watermarks, and optionally assigns timestamps, for records of
 * type `T`. The type comes from the timestamp assigner or watermark
 * generator. A strategy fits streams of `T` and of its subtypes, so a
 * strategy with neither, a `WatermarkStrategy<unknown>`, fits any stream.
 * A bare `WatermarkStrategy` annotation means `WatermarkStrategy<unknown>`
 * and does not accept a strategy typed for particular records.
 *
 * Except with `noWatermarks()`, every record needs an event timestamp, from
 * the source or a timestamp assigner, or the job fails. When the input ends,
 * a final watermark of `Infinity` fires all remaining event-time timers.
 * Strategies are immutable: each `with...()` method returns a new one.
 *
 * @example
 * ```ts
 * const strategy = WatermarkStrategy.forBoundedOutOfOrderness<Click>(5_000)
 *   .withTimestampAssigner((click) => click.at)
 *   .withIdleness(30_000);
 * const clicks = env.fromSource(clickSource, strategy, "Clicks");
 * ```
 */
export class WatermarkStrategy<T = unknown> {
	private constructor(
		/** Lateness allowed for bounded strategies, in milliseconds; 0 for the others. */
		readonly maxOutOfOrdernessMs: number,
		/** Milliseconds without records before an input counts as idle, if set. */
		readonly idleTimeoutMs?: number,
		/** Which factory method made the strategy: bounded, custom generator, or none. */
		readonly kind: "bounded" | "custom" | "none" = "bounded",
		private readonly generatorFactory?: () => WatermarkGenerator<T>,
		/** The assigner from `withTimestampAssigner()`, if any. */
		readonly timestampAssigner?: WatermarkTimestampAssigner<T>,
		/** The settings from `withWatermarkAlignment()`, if any. */
		readonly watermarkAlignment?: WatermarkAlignmentConfig,
	) {}

	/**
	 * Allows records to arrive up to `maxOutOfOrdernessMs` late. Every
	 * auto-watermark interval the watermark becomes the highest timestamp
	 * seen minus `maxOutOfOrdernessMs` minus 1.
	 *
	 * @throws RangeError when `maxOutOfOrdernessMs` is not a non-negative safe
	 * integer.
	 */
	static forBoundedOutOfOrderness<T = unknown>(
		maxOutOfOrdernessMs: number,
	): WatermarkStrategy<T> {
		if (!Number.isSafeInteger(maxOutOfOrdernessMs) || maxOutOfOrdernessMs < 0) {
			throw new RangeError(
				"Watermark out-of-orderness must be a non-negative safe integer",
			);
		}
		return new WatermarkStrategy<T>(maxOutOfOrdernessMs);
	}

	/**
	 * For timestamps that never decrease: `forBoundedOutOfOrderness(0)`,
	 * whose watermark trails the highest timestamp by 1 ms.
	 */
	static forMonotonousTimestamps<T = unknown>(): WatermarkStrategy<T> {
		return new WatermarkStrategy<T>(0);
	}

	/**
	 * Generates watermarks with custom logic. `generatorFactory` is called
	 * for each split or stream to create its `WatermarkGenerator`.
	 *
	 * @throws TypeError when `generatorFactory` is not a function.
	 */
	static forGenerator<T>(
		generatorFactory: () => WatermarkGenerator<T>,
	): WatermarkStrategy<T> {
		if (typeof generatorFactory !== "function") {
			throw new TypeError("Watermark generator factory must be a function");
		}
		return new WatermarkStrategy<T>(0, undefined, "custom", () =>
			generatorFactory(),
		);
	}

	/** Generates no watermarks, so records need no timestamps. */
	static noWatermarks<T = unknown>(): WatermarkStrategy<T> {
		return new WatermarkStrategy<T>(0, undefined, "none");
	}

	/**
	 * Returns this strategy with a timestamp assigner. The result's element
	 * type is the assigner's, which must fit this strategy's element type.
	 */
	withTimestampAssigner<U extends T>(
		assigner: WatermarkTimestampAssigner<U>,
	): WatermarkStrategy<U> {
		if (typeof assigner !== "function") {
			throw new TypeError("Timestamp assigner must be a function");
		}
		return new WatermarkStrategy<U>(
			this.maxOutOfOrdernessMs,
			this.idleTimeoutMs,
			this.kind,
			this.generatorFactory,
			assigner,
			this.watermarkAlignment,
		);
	}

	/**
	 * Returns this strategy with watermark alignment: a source or split whose
	 * watermark is more than `maxAllowedDriftMs` ahead of the lowest
	 * watermark in `group` is paused until the others catch up. The lowest
	 * watermark is updated every `updateIntervalMs`. All strategies in one
	 * group must use the same drift and interval.
	 *
	 * @throws Error for a `noWatermarks()` strategy.
	 * @throws TypeError when `group` is empty.
	 * @throws RangeError when `maxAllowedDriftMs` is not a non-negative safe
	 * integer, or `updateIntervalMs` is not an integer from 1 to 2147483647.
	 */
	withWatermarkAlignment(
		group: string,
		maxAllowedDriftMs: number,
		updateIntervalMs = 1_000,
	): WatermarkStrategy<T> {
		if (this.kind === "none") {
			throw new Error("Watermark alignment requires a watermark strategy");
		}
		if (typeof group !== "string" || group.trim().length === 0) {
			throw new TypeError("Watermark alignment group must not be empty");
		}
		if (!Number.isSafeInteger(maxAllowedDriftMs) || maxAllowedDriftMs < 0) {
			throw new RangeError(
				"Maximum watermark drift must be a non-negative safe integer",
			);
		}
		if (
			!Number.isSafeInteger(updateIntervalMs) ||
			updateIntervalMs < 1 ||
			updateIntervalMs > 2_147_483_647
		) {
			throw new RangeError(
				"Watermark alignment update interval must be a positive safe integer",
			);
		}
		return new WatermarkStrategy<T>(
			this.maxOutOfOrdernessMs,
			this.idleTimeoutMs,
			this.kind,
			this.generatorFactory,
			this.timestampAssigner,
			{ group: group.trim(), maxAllowedDriftMs, updateIntervalMs },
		);
	}

	/**
	 * Creates a generator with the `forGenerator()` factory. Returns
	 * `undefined` for strategies that were not made with `forGenerator()`.
	 *
	 * @throws TypeError when the factory returns something that is not a
	 * `WatermarkGenerator`.
	 */
	createWatermarkGenerator(): WatermarkGenerator<T> | undefined {
		if (!this.generatorFactory) return undefined;
		const generator = this.generatorFactory();
		if (
			!generator ||
			typeof generator.onEvent !== "function" ||
			typeof generator.onPeriodicEmit !== "function"
		) {
			throw new TypeError(
				"Watermark generator factory returned an invalid generator",
			);
		}
		return generator;
	}

	/**
	 * Returns this strategy with idleness detection: an input or split that
	 * produces no records for `idleTimeoutMs` is marked idle until its next
	 * record, so it does not hold back the watermark.
	 *
	 * @throws RangeError when `idleTimeoutMs` is not an integer from 1 to
	 * 2147483647.
	 */
	withIdleness(idleTimeoutMs: number): WatermarkStrategy<T> {
		if (
			!Number.isSafeInteger(idleTimeoutMs) ||
			idleTimeoutMs < 1 ||
			idleTimeoutMs > 2_147_483_647
		) {
			throw new RangeError(
				"Watermark idle timeout must be a positive safe integer",
			);
		}
		return new WatermarkStrategy<T>(
			this.maxOutOfOrdernessMs,
			idleTimeoutMs,
			this.kind,
			this.generatorFactory,
			this.timestampAssigner,
			this.watermarkAlignment,
		);
	}
}

export function boundedOutOfOrdernessWatermark(
	maxTimestamp: number,
	maxOutOfOrdernessMs: number,
): number {
	const candidate = BigInt(maxTimestamp) - BigInt(maxOutOfOrdernessMs) - 1n;
	const minimum = BigInt(Number.MIN_SAFE_INTEGER);
	return Number(candidate < minimum ? minimum : candidate);
}
