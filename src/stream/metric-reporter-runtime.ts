import type {
	MetricRegistry,
	MetricReporterContext,
	MetricReporterErrorPhase,
	MetricReporterFactory,
	MetricReporterOptions,
} from "./metrics.js";

export interface MetricReporterRegistration {
	readonly factory: MetricReporterFactory;
	readonly options: MetricReporterOptions;
}

interface ActiveMetricReporter {
	readonly reporter: Awaited<ReturnType<MetricReporterFactory>>;
	readonly options: MetricReporterOptions;
	timer: ReturnType<typeof setInterval> | undefined;
	inFlight: Promise<void> | undefined;
}

const DEFAULT_REPORT_INTERVAL_MS = 10_000;
const MAX_TIMER_DELAY_MS = 2_147_483_647;

export class MetricReporterRuntime {
	private readonly active: ActiveMetricReporter[] = [];

	constructor(
		private readonly registry: MetricRegistry,
		private readonly registrations: readonly MetricReporterRegistration[],
		private readonly context: MetricReporterContext,
	) {}

	async start(): Promise<void> {
		for (const registration of this.registrations) {
			let reporter: Awaited<ReturnType<MetricReporterFactory>>;
			try {
				reporter = await registration.factory(this.context);
			} catch (error) {
				reportReporterError(registration.options, error, "factory");
				continue;
			}
			if (
				!reporter ||
				typeof reporter !== "object" ||
				typeof reporter.report !== "function"
			) {
				reportReporterError(
					registration.options,
					new TypeError("Metric reporter must provide report()"),
					"factory",
				);
				continue;
			}

			const active: ActiveMetricReporter = {
				reporter,
				options: registration.options,
				timer: undefined,
				inFlight: undefined,
			};
			try {
				await reporter.open?.(this.context);
			} catch (error) {
				reportReporterError(registration.options, error, "open");
				await closeReporter(active);
				continue;
			}

			active.timer = setInterval(
				() => this.scheduleReport(active),
				registration.options.intervalMs ?? DEFAULT_REPORT_INTERVAL_MS,
			);
			this.active.push(active);
		}
	}

	async close(): Promise<void> {
		for (const active of this.active) {
			if (active.timer !== undefined) clearInterval(active.timer);
		}
		await Promise.all(this.active.map(closeReporter));
		this.active.length = 0;
	}

	private scheduleReport(active: ActiveMetricReporter): void {
		if (active.inFlight) return;
		const report = Promise.resolve()
			.then(() => active.reporter.report(this.registry.snapshot()))
			.catch((error: unknown) => {
				reportReporterError(active.options, error, "report");
			})
			.finally(() => {
				if (active.inFlight === report) active.inFlight = undefined;
			});
		active.inFlight = report;
	}
}

export function validateMetricReporterOptions(
	options: MetricReporterOptions,
): void {
	if (!options || typeof options !== "object") {
		throw new TypeError("Metric reporter options must be an object");
	}
	const intervalMs = options.intervalMs ?? DEFAULT_REPORT_INTERVAL_MS;
	if (
		!Number.isSafeInteger(intervalMs) ||
		intervalMs < 1 ||
		intervalMs > MAX_TIMER_DELAY_MS
	) {
		throw new RangeError(
			"Metric reporter intervalMs must be an integer from 1 to 2147483647",
		);
	}
	if (options.onError !== undefined && typeof options.onError !== "function") {
		throw new TypeError("Metric reporter onError must be a function");
	}
}

async function closeReporter(active: ActiveMetricReporter): Promise<void> {
	await active.inFlight;
	try {
		await active.reporter.close?.();
	} catch (error) {
		reportReporterError(active.options, error, "close");
	}
}

function reportReporterError(
	options: MetricReporterOptions,
	error: unknown,
	phase: MetricReporterErrorPhase,
): void {
	if (options.onError) {
		try {
			options.onError(error, phase);
			return;
		} catch (callbackError) {
			console.warn("Metric reporter error handler failed:", callbackError);
		}
	}
	console.warn(`Metric reporter ${phase} failed:`, error);
}
