export interface WatermarkOutput {
	emitWatermark(timestamp: number): void;
	markActive(): void;
	markIdle(): void;
}

export interface WatermarkGenerator<T> {
	onEvent(event: T, eventTimestamp: number, output: WatermarkOutput): void;
	onPeriodicEmit(output: WatermarkOutput): void;
}

export type WatermarkTimestampAssigner<T> = (
	event: T,
	previousTimestamp?: number,
) => number | Date;

export interface WatermarkAlignmentConfig {
	readonly group: string;
	readonly maxAllowedDriftMs: number;
	readonly updateIntervalMs: number;
}

/**
 * Generates watermarks, and optionally assigns timestamps, for records of
 * type `T`. The type comes from the timestamp assigner or watermark
 * generator. A strategy fits streams of `T` and of its subtypes, so a
 * strategy with neither, a `WatermarkStrategy<unknown>`, fits any stream.
 * A bare `WatermarkStrategy` annotation means `WatermarkStrategy<unknown>`
 * and does not accept a strategy typed for particular records.
 */
export class WatermarkStrategy<T = unknown> {
	private constructor(
		readonly maxOutOfOrdernessMs: number,
		readonly idleTimeoutMs?: number,
		readonly kind: "bounded" | "custom" | "none" = "bounded",
		private readonly generatorFactory?: () => WatermarkGenerator<T>,
		readonly timestampAssigner?: WatermarkTimestampAssigner<T>,
		readonly watermarkAlignment?: WatermarkAlignmentConfig,
	) {}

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

	static forMonotonousTimestamps<T = unknown>(): WatermarkStrategy<T> {
		return new WatermarkStrategy<T>(0);
	}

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
