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

export class WatermarkStrategy {
	private constructor(
		readonly maxOutOfOrdernessMs: number,
		readonly idleTimeoutMs?: number,
		readonly kind: "bounded" | "custom" | "none" = "bounded",
		private readonly generatorFactory?: () => WatermarkGenerator<unknown>,
		readonly timestampAssigner?: WatermarkTimestampAssigner<unknown>,
		readonly watermarkAlignment?: WatermarkAlignmentConfig,
	) {}

	static forBoundedOutOfOrderness(
		maxOutOfOrdernessMs: number,
	): WatermarkStrategy {
		if (!Number.isSafeInteger(maxOutOfOrdernessMs) || maxOutOfOrdernessMs < 0) {
			throw new RangeError(
				"Watermark out-of-orderness must be a non-negative safe integer",
			);
		}
		return new WatermarkStrategy(maxOutOfOrdernessMs);
	}

	static forMonotonousTimestamps(): WatermarkStrategy {
		return new WatermarkStrategy(0);
	}

	static forGenerator<T>(
		generatorFactory: () => WatermarkGenerator<T>,
	): WatermarkStrategy {
		if (typeof generatorFactory !== "function") {
			throw new TypeError("Watermark generator factory must be a function");
		}
		return new WatermarkStrategy(
			0,
			undefined,
			"custom",
			() => generatorFactory() as WatermarkGenerator<unknown>,
		);
	}

	static noWatermarks(): WatermarkStrategy {
		return new WatermarkStrategy(0, undefined, "none");
	}

	withTimestampAssigner<T>(
		assigner: WatermarkTimestampAssigner<T>,
	): WatermarkStrategy {
		if (typeof assigner !== "function") {
			throw new TypeError("Timestamp assigner must be a function");
		}
		return new WatermarkStrategy(
			this.maxOutOfOrdernessMs,
			this.idleTimeoutMs,
			this.kind,
			this.generatorFactory,
			assigner as WatermarkTimestampAssigner<unknown>,
			this.watermarkAlignment,
		);
	}

	withWatermarkAlignment(
		group: string,
		maxAllowedDriftMs: number,
		updateIntervalMs = 1_000,
	): WatermarkStrategy {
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
		return new WatermarkStrategy(
			this.maxOutOfOrdernessMs,
			this.idleTimeoutMs,
			this.kind,
			this.generatorFactory,
			this.timestampAssigner,
			{ group: group.trim(), maxAllowedDriftMs, updateIntervalMs },
		);
	}

	createWatermarkGenerator(): WatermarkGenerator<unknown> | undefined {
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

	withIdleness(idleTimeoutMs: number): WatermarkStrategy {
		if (
			!Number.isSafeInteger(idleTimeoutMs) ||
			idleTimeoutMs < 1 ||
			idleTimeoutMs > 2_147_483_647
		) {
			throw new RangeError(
				"Watermark idle timeout must be a positive safe integer",
			);
		}
		return new WatermarkStrategy(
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
