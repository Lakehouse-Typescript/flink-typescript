import { isSourceSplitFinished, withAbort } from "./async-iterable.js";
import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import { checkpointTriggersFromContext } from "./checkpoint-triggers.js";
import type { CheckpointTriggerReader } from "./checkpoint-triggers.js";
import type {
	SourceContext,
	StreamCheckpointBarrier,
	StreamElement,
	StreamRecord,
	StreamSideOutput,
	StreamWatermark,
	StreamWatermarkStatus,
} from "./types.js";
import {
	isStreamCheckpointBarrier,
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
	resumedWatermark,
} from "./types.js";
import {
	boundedOutOfOrdernessWatermark,
	type WatermarkStrategy,
} from "./watermarks.js";
import type { WatermarkGenerator, WatermarkOutput } from "./watermarks.js";
import { watermarkAlignmentParticipantId } from "./watermark-alignment.js";
import type { WatermarkAlignmentRuntime } from "./watermark-alignment.js";
import { validateParallelism } from "./local-exchange.js";
import { ObservedInput } from "./observed-input.js";

const DEFAULT_SPLIT_KEY = "0";
const TIMER_TICK = Symbol("watermark-timer-tick");

type SplitStatus = "active" | "idle";
type WatermarkChange = StreamWatermark | StreamWatermarkStatus;

interface WatermarkSplitSnapshot {
	readonly splitId?: string;
	readonly sourceOperatorId?: number;
	readonly sourceSubtaskIndex?: number;
	readonly maximumTimestamp?: number;
	readonly currentWatermark: number;
}

interface WatermarkGeneratorSnapshot {
	readonly currentWatermark: number;
	readonly splits?: readonly WatermarkSplitSnapshot[];
	/** State written before split-aware source watermark generation. */
	readonly maximumTimestamp?: number;
}

interface WatermarkSplitState {
	readonly key: string;
	readonly splitId: string | undefined;
	sourceOperatorId: number | undefined;
	sourceSubtaskIndex: number | undefined;
	readonly generator: WatermarkGenerator<unknown> | undefined;
	maximumTimestamp: number | undefined;
	currentWatermark: number;
	status: SplitStatus;
	lastActivityAt: number;
	paused: boolean;
	timedOut?: boolean;
}

/**
 * Generate watermarks per source split and combine them into one subtask
 * output: the minimum over active splits, or idle when no split is active.
 * A split leaves the combination, and the checkpointed state, once its reader
 * reports it finished.
 *
 * Like Flink's timestamps-and-watermarks operator, the generator replaces
 * event time: it ignores watermarks and watermark statuses that upstream
 * operators emit, except the end-of-input watermark. It follows those that
 * source readers emit for a split, and, when `followsSource` is set because
 * the strategy was given to `fromSource()`, those the source emits without
 * a split.
 */
export function generateSplitAwareWatermarks<T>(
	input: AsyncIterable<StreamElement<T>>,
	context: SourceContext,
	strategy: WatermarkStrategy<T>,
	nodeId: number,
	followsSource = false,
): AsyncIterable<StreamElement<T>> {
	return new SplitAwareWatermarkGenerator<T>(
		context,
		strategy,
		nodeId,
		followsSource,
	).run(input);
}

/**
 * Split watermark states keyed by split identity. The active split count and
 * the minimum active watermark are maintained incrementally, so processing a
 * record never scans every split.
 */
class SplitStateTable {
	private readonly states = new Map<string, WatermarkSplitState>();
	private activeCount = 0;
	private routableCount = 0;
	private timestampedCount = 0;
	/** Minimum watermark over active splits, valid unless `minimumStale`. */
	private minimumWatermark = Number.POSITIVE_INFINITY;
	/** Number of active splits whose watermark equals `minimumWatermark`. */
	private minimumCount = 0;
	private minimumStale = false;

	get size(): number {
		return this.states.size;
	}

	get hasActive(): boolean {
		return this.activeCount > 0;
	}

	/** Whether any split can be paused through source reader control. */
	get hasRoutable(): boolean {
		return this.routableCount > 0;
	}

	get hasTimestamped(): boolean {
		return this.timestampedCount > 0;
	}

	get(key: string): WatermarkSplitState | undefined {
		return this.states.get(key);
	}

	values(): IterableIterator<WatermarkSplitState> {
		return this.states.values();
	}

	add(state: WatermarkSplitState): void {
		this.states.set(state.key, state);
		if (isRoutableSplit(state)) this.routableCount += 1;
		if (state.maximumTimestamp !== undefined) this.timestampedCount += 1;
		if (state.status === "active") this.enterActive(state.currentWatermark);
	}

	delete(key: string): boolean {
		const state = this.states.get(key);
		if (!state) return false;
		this.states.delete(key);
		if (isRoutableSplit(state)) this.routableCount -= 1;
		if (state.maximumTimestamp !== undefined) this.timestampedCount -= 1;
		if (state.status === "active") this.leaveActive(state.currentWatermark);
		return true;
	}

	/** Change a split status; returns whether it changed. */
	setStatus(state: WatermarkSplitState, status: SplitStatus): boolean {
		if (state.status === status) return false;
		const wasActive = state.status === "active";
		state.status = status;
		if (wasActive) this.leaveActive(state.currentWatermark);
		else if (status === "active") this.enterActive(state.currentWatermark);
		return true;
	}

	setWatermark(state: WatermarkSplitState, watermark: number): void {
		if (state.status !== "active") {
			state.currentWatermark = watermark;
			return;
		}
		this.leaveActive(state.currentWatermark);
		state.currentWatermark = watermark;
		this.enterActive(watermark);
	}

	setMaximumTimestamp(state: WatermarkSplitState, timestamp: number): void {
		if (state.maximumTimestamp === undefined) this.timestampedCount += 1;
		state.maximumTimestamp = timestamp;
	}

	setRoute(
		state: WatermarkSplitState,
		sourceOperatorId: number | undefined,
		sourceSubtaskIndex: number | undefined,
	): void {
		const wasRoutable = isRoutableSplit(state);
		state.sourceOperatorId = sourceOperatorId;
		state.sourceSubtaskIndex = sourceSubtaskIndex;
		if (!wasRoutable && isRoutableSplit(state)) this.routableCount += 1;
	}

	minimumActiveWatermark(): number | undefined {
		if (this.activeCount === 0) return undefined;
		if (this.minimumStale) this.recomputeMinimum();
		return this.minimumWatermark;
	}

	maximumWatermark(): number | undefined {
		let maximum: number | undefined;
		for (const state of this.states.values()) {
			if (maximum === undefined || state.currentWatermark > maximum) {
				maximum = state.currentWatermark;
			}
		}
		return maximum;
	}

	private enterActive(watermark: number): void {
		this.activeCount += 1;
		if (this.minimumStale) return;
		if (watermark < this.minimumWatermark) {
			this.minimumWatermark = watermark;
			this.minimumCount = 1;
		} else if (watermark === this.minimumWatermark) {
			this.minimumCount += 1;
		}
	}

	private leaveActive(watermark: number): void {
		this.activeCount -= 1;
		if (this.activeCount === 0) {
			this.minimumWatermark = Number.POSITIVE_INFINITY;
			this.minimumCount = 0;
			this.minimumStale = false;
			return;
		}
		if (this.minimumStale || watermark !== this.minimumWatermark) return;
		this.minimumCount -= 1;
		if (this.minimumCount === 0) this.minimumStale = true;
	}

	private recomputeMinimum(): void {
		let minimum = Number.POSITIVE_INFINITY;
		let count = 0;
		for (const state of this.states.values()) {
			if (state.status !== "active") continue;
			if (state.currentWatermark < minimum) {
				minimum = state.currentWatermark;
				count = 1;
			} else if (state.currentWatermark === minimum) {
				count += 1;
			}
		}
		this.minimumWatermark = minimum;
		this.minimumCount = count;
		this.minimumStale = false;
	}
}

/** One watermark generator subtask registered with the alignment runtime. */
class SplitAlignmentParticipant {
	/** Aborts when a checkpoint starts, to end the wait in progress. */
	private checkpointStarted: AbortController | undefined;
	/** Set once the final barrier arrived: only the end of input follows. */
	private inputEnded = false;

	constructor(
		private readonly runtime: WatermarkAlignmentRuntime,
		private readonly participantId: string,
		private readonly signal: AbortSignal,
		/** Set when the job checkpoints. */
		private readonly checkpoints: CheckpointTriggerReader | undefined,
	) {}

	reportWatermark(watermark: number): void | Promise<void> {
		return this.runtime.reportWatermark(this.participantId, watermark);
	}

	reportStatus(status: SplitStatus): void | Promise<void> {
		return this.runtime.reportStatus(this.participantId, status);
	}

	finish(): void | Promise<void> {
		return this.runtime.finish(this.participantId);
	}

	/**
	 * Waits while this subtask is ahead of its group, unless a checkpoint needs
	 * its barrier. The barrier is still behind the generator then, and the rest
	 * of the group may be unable to catch up until it arrives, so the generator
	 * reads on and waits again once the barrier has passed.
	 */
	async waitUntilAllowed(): Promise<void> {
		const { checkpoints, participantId, runtime, signal } = this;
		if (!checkpoints) {
			await runtime.waitUntilAllowed(participantId, signal);
			return;
		}
		if (this.inputEnded || checkpoints.pendingCheckpointId !== undefined) {
			signal.throwIfAborted();
			return;
		}
		const started = this.nextCheckpointStart(checkpoints);
		try {
			await runtime.waitUntilAllowed(participantId, started);
		} catch (error) {
			signal.throwIfAborted();
			if (!started.aborted) throw error;
		}
	}

	/**
	 * Records that the barrier of a checkpoint reached the generator. It passes
	 * a final barrier on only after the end of input, so it stops waiting then.
	 */
	receivedBarrier({ checkpointId, isTerminal }: StreamCheckpointBarrier): void {
		if (isTerminal) this.inputEnded = true;
		const pending = this.checkpoints?.pendingCheckpointId;
		if (pending !== undefined && pending <= checkpointId) {
			this.checkpoints!.markHandled(checkpointId);
		}
	}

	close(): void {
		this.checkpoints?.close();
	}

	private nextCheckpointStart(checkpoints: CheckpointTriggerReader) {
		let controller = this.checkpointStarted;
		if (!controller || controller.signal.aborted) {
			const next = new AbortController();
			controller = next;
			this.checkpointStarted = next;
			const { signal } = this;
			const onAbort = () => next.abort(signal.reason);
			signal.addEventListener("abort", onAbort, { once: true });
			if (signal.aborted) onAbort();
			void checkpoints
				.waitForCheckpoint(signal)
				.then(
					() => next.abort(),
					// The job stops, which aborts the wait through its own signal.
					() => {},
				)
				.finally(() => signal.removeEventListener("abort", onAbort));
		}
		return controller.signal;
	}

	alignmentState() {
		return this.runtime.getAlignmentState(this.participantId, this.signal);
	}
}

interface SplitPauseGroup {
	readonly sourceOperatorId: number;
	readonly sourceSubtaskIndex: number;
	readonly splitsToPause: string[];
	readonly splitsToResume: string[];
	readonly updates: WatermarkSplitState[];
}

class SplitAwareWatermarkGenerator<T> {
	private readonly splits = new SplitStateTable();
	private stateKey!: string;
	private idleTimeoutMs: number | undefined;
	private intervalMs = 0;
	private emitOnEvent = false;
	private alignment: SplitAlignmentParticipant | undefined;
	private currentWatermark = Number.NEGATIVE_INFINITY;
	private outputStatus: SplitStatus = "active";
	private nextPeriodicEmissionAt = Number.POSITIVE_INFINITY;
	private nextAlignmentPollAt = Number.POSITIVE_INFINITY;
	/** Lower bound of the next idleness deadline; exact when not stale. */
	private nextIdleCheckAt = Number.POSITIVE_INFINITY;
	private idleCheckStale = true;
	private defaultSplitObserved = false;
	private explicitSplitMode = false;
	private terminalCheckpoint: StreamCheckpointBarrier | undefined;
	private callbackState: WatermarkSplitState | undefined;
	private callbackChanges: WatermarkChange[] | undefined;
	private cachedSplitId: string | undefined;
	private cachedOperatorId: number | undefined;
	private cachedSubtaskIndex: number | undefined;
	private cachedState: WatermarkSplitState | undefined;
	private readonly watermarkOutput: WatermarkOutput = {
		emitWatermark: (timestamp) => {
			this.applySplitWatermark(this.requireCallbackState(), timestamp);
			this.captureCallbackChanges();
		},
		markActive: () => {
			const state = this.requireCallbackState();
			if (state.status !== "idle") return;
			this.setSplitStatus(state, "active");
			state.lastActivityAt = Date.now();
			this.captureCallbackChanges();
		},
		markIdle: () => {
			const state = this.requireCallbackState();
			if (state.status !== "active") return;
			this.setSplitStatus(state, "idle");
			this.captureCallbackChanges();
		},
	};

	constructor(
		private readonly context: SourceContext,
		private readonly strategy: WatermarkStrategy<T>,
		private readonly nodeId: number,
		private readonly followsSource: boolean,
	) {}

	async *run(
		input: AsyncIterable<StreamElement<T>>,
	): AsyncGenerator<StreamElement<T>> {
		await this.initialize();
		const iterator = withAbort(input, this.context.signal)[
			Symbol.asyncIterator
		]();
		let nextInput = new ObservedInput(Promise.resolve(iterator.next()));
		try {
			while (true) {
				const event = await this.nextEvent(nextInput);
				if (event === TIMER_TICK) {
					yield* this.onTimer(Date.now());
					continue;
				}
				if (event.done) break;
				const element = event.value;
				if ("kind" in element) yield* this.onControlElement(element);
				else yield* this.onRecord(element);
				// A ready input can keep winning the race and starve timer ticks.
				// Check deadlines after each event so periodic watermarks still move.
				yield* this.onTimer(Date.now());
				nextInput = new ObservedInput(Promise.resolve(iterator.next()));
			}
		} finally {
			this.alignment?.close();
			await iterator.return?.();
		}
		yield* this.finish();
	}

	private async initialize(): Promise<void> {
		const { context, strategy } = this;
		this.stateKey = checkpointStateKey(
			"operator",
			this.nodeId,
			context.subtaskIndex,
		);
		const restored = readWatermarkGeneratorSnapshot(
			context.restoredState.get(this.stateKey),
		);
		this.currentWatermark = resumedWatermark(restored?.currentWatermark);
		const idleTimeoutMs = strategy.idleTimeoutMs;
		this.idleTimeoutMs = idleTimeoutMs;
		if (strategy.watermarkAlignment) {
			if (!context.watermarkAlignment) {
				throw new Error("Watermark alignment coordinator is unavailable");
			}
			this.alignment = new SplitAlignmentParticipant(
				context.watermarkAlignment,
				watermarkAlignmentParticipantId(this.nodeId, context.subtaskIndex),
				context.signal,
				context.checkpointingEnabled
					? checkpointTriggersFromContext(context)?.subscribe()
					: undefined,
			);
		}
		this.intervalMs =
			context.autoWatermarkIntervalMs ??
			(idleTimeoutMs === undefined ? 0 : 200);
		this.emitOnEvent =
			strategy.kind === "bounded" &&
			context.autoWatermarkIntervalMs === undefined &&
			idleTimeoutMs === undefined;
		if (this.intervalMs > 0) {
			this.nextPeriodicEmissionAt = Date.now() + this.intervalMs;
		}
		if (strategy.watermarkAlignment) {
			this.nextAlignmentPollAt =
				Date.now() + strategy.watermarkAlignment.updateIntervalMs;
		}
		// A finished input's split watermarks and timestamp maxima would
		// advance the fresh timeline before the new records arrive.
		this.restoreSplitStates(
			restored?.currentWatermark === Number.POSITIVE_INFINITY
				? undefined
				: restored?.splitStates,
		);
		if (this.alignment && this.currentWatermark !== Number.NEGATIVE_INFINITY) {
			await this.alignment.reportWatermark(this.currentWatermark);
		}
	}

	private restoreSplitStates(
		saved: ReadonlyMap<string, WatermarkSplitSnapshot> | undefined,
	): void {
		this.defaultSplitObserved = saved?.has(DEFAULT_SPLIT_KEY) ?? false;
		for (const split of saved?.values() ?? []) {
			if (split.splitId !== undefined) this.explicitSplitMode = true;
			this.addSplitState(
				split.splitId,
				split.sourceOperatorId,
				split.sourceSubtaskIndex,
				split,
			);
		}
		if (
			this.splits.size === 0 &&
			(this.idleTimeoutMs !== undefined || this.strategy.kind === "custom")
		) {
			this.addSplitState(undefined, undefined, undefined);
		}
	}

	/** Wait for the next input element or for the earliest timer deadline. */
	private nextEvent(
		nextInput: ObservedInput<IteratorResult<StreamElement<T>>>,
	): Promise<IteratorResult<StreamElement<T>> | typeof TIMER_TICK> {
		const deadline = this.nextDeadline();
		return new Promise((resolve, reject) => {
			let settled = false;
			let timer: ReturnType<typeof setTimeout> | undefined;
			let unsubscribe = () => {};
			const cleanup = () => {
				unsubscribe();
				if (timer !== undefined) clearTimeout(timer);
			};
			unsubscribe = nextInput.listen((outcome) => {
				settled = true;
				cleanup();
				if (outcome.ok) resolve(outcome.value);
				else reject(outcome.error);
			});
			if (!settled && deadline !== Number.POSITIVE_INFINITY) {
				timer = setTimeout(
					() => {
						cleanup();
						resolve(TIMER_TICK);
					},
					Math.max(1, Math.min(deadline - Date.now(), 2_147_483_647)),
				);
			}
		});
	}

	private nextDeadline(): number {
		let deadline = this.idleDeadline();
		if (
			this.periodicEmissionEnabled() &&
			this.nextPeriodicEmissionAt < deadline
		) {
			deadline = this.nextPeriodicEmissionAt;
		}
		if (
			this.strategy.watermarkAlignment &&
			this.nextAlignmentPollAt < deadline
		) {
			deadline = this.nextAlignmentPollAt;
		}
		return deadline;
	}

	/**
	 * Earliest time an active split could become idle. Record activity only
	 * moves deadlines later, so a cached value stays a safe lower bound: the
	 * timer may wake early, and the tick recomputes it exactly.
	 */
	private idleDeadline(): number {
		const idleTimeoutMs = this.idleTimeoutMs;
		if (idleTimeoutMs === undefined) return Number.POSITIVE_INFINITY;
		if (this.idleCheckStale) {
			let deadline = Number.POSITIVE_INFINITY;
			for (const state of this.splits.values()) {
				if (state.status === "active" && !state.paused) {
					deadline = Math.min(deadline, state.lastActivityAt + idleTimeoutMs);
				}
			}
			this.nextIdleCheckAt = deadline;
			this.idleCheckStale = false;
		}
		return this.nextIdleCheckAt;
	}

	private periodicEmissionEnabled(): boolean {
		return (
			this.intervalMs > 0 &&
			this.strategy.kind !== "none" &&
			(this.strategy.kind === "custom" || this.splits.hasTimestamped)
		);
	}

	private async *onTimer(tickAt: number): AsyncGenerator<StreamElement<T>> {
		if (
			this.periodicEmissionEnabled() &&
			tickAt >= this.nextPeriodicEmissionAt
		) {
			this.nextPeriodicEmissionAt = tickAt + this.intervalMs;
			yield* this.emitPeriodicWatermarks();
		}
		const alignmentConfig = this.strategy.watermarkAlignment;
		if (alignmentConfig && tickAt >= this.nextAlignmentPollAt) {
			this.nextAlignmentPollAt = tickAt + alignmentConfig.updateIntervalMs;
			await this.waitForAlignmentProgress();
		} else if (this.alignment && !this.splits.hasRoutable) {
			await this.alignment.waitUntilAllowed();
		}
		if (this.idleTimeoutMs !== undefined) {
			yield* this.markIdleSplits(tickAt, this.idleTimeoutMs);
		}
	}

	private async *emitPeriodicWatermarks(): AsyncGenerator<StreamElement<T>> {
		for (const state of this.splits.values()) {
			if (state.paused || state.timedOut) continue;
			if (this.strategy.kind === "custom" && state.generator) {
				yield* this.invokeGenerator(state, true);
			} else if (
				this.strategy.kind === "bounded" &&
				state.maximumTimestamp !== undefined
			) {
				const candidate = boundedOutOfOrdernessWatermark(
					state.maximumTimestamp,
					this.strategy.maxOutOfOrdernessMs,
				);
				if (candidate > state.currentWatermark) {
					yield* this.emitSplitWatermark(state, candidate);
				}
			}
		}
	}

	private async *markIdleSplits(
		tickAt: number,
		idleTimeoutMs: number,
	): AsyncGenerator<StreamElement<T>> {
		for (const state of this.splits.values()) {
			if (
				state.status === "active" &&
				!state.paused &&
				tickAt - state.lastActivityAt >= idleTimeoutMs
			) {
				state.timedOut = true;
				this.setSplitStatus(state, "idle");
				if (this.outputNeedsReconcile()) yield* this.reconcileOutput();
				await this.updateSplitPauseState();
			}
		}
		this.idleCheckStale = true;
	}

	private async *onControlElement(
		element:
			| StreamWatermark
			| StreamWatermarkStatus
			| StreamCheckpointBarrier
			| StreamSideOutput,
	): AsyncGenerator<StreamElement<T>> {
		if (isStreamCheckpointBarrier(element)) {
			this.alignment?.receivedBarrier(element);
			if (element.isTerminal) {
				this.terminalCheckpoint = element;
			} else {
				yield withCheckpointState(element, this.stateKey, this.snapshot());
			}
		} else if (isStreamSideOutput(element)) {
			yield* this.onSideOutput(element);
		} else if (isStreamWatermarkStatus(element)) {
			if (isSourceSplitFinished(element)) {
				yield* this.onSplitFinished(element);
			} else if (this.followsInput(element)) {
				yield* this.onSplitStatus(element);
			}
		} else if (isStreamWatermark(element)) {
			assertWatermarkTimestamp(element.timestamp);
			if (
				this.followsInput(element) ||
				element.timestamp === Number.POSITIVE_INFINITY
			) {
				yield* this.onSplitWatermark(element);
			}
		} else {
			yield* this.onRecord(element as StreamRecord<T>);
		}
	}

	/**
	 * Whether a watermark or status in the input comes from a source reader
	 * rather than from an upstream operator, whose event time this generator
	 * replaces. Only readers tag them with a split, and generators drop the
	 * tag.
	 */
	private followsInput(
		element: StreamWatermark | StreamWatermarkStatus,
	): boolean {
		return this.followsSource || element.sourceSplitId !== undefined;
	}

	private async *onSideOutput(
		element: StreamSideOutput,
	): AsyncGenerator<StreamElement<T>> {
		const state = this.stateFor(undefined);
		state.lastActivityAt = Date.now();
		if (state.status === "idle") this.setSplitStatus(state, "active");
		if (this.outputNeedsReconcile()) yield* this.reconcileOutput();
		yield element;
	}

	private async *onSplitStatus(
		element: StreamWatermarkStatus,
	): AsyncGenerator<StreamElement<T>> {
		const state = this.stateFor(
			element.sourceSplitId,
			element.sourceOperatorId,
			element.sourceSubtaskIndex,
		);
		this.setSplitStatus(state, element.status);
		if (element.status === "active") state.lastActivityAt = Date.now();
		if (this.outputNeedsReconcile()) yield* this.reconcileOutput();
		if (this.alignment && this.splits.hasRoutable) {
			await this.updateSplitPauseState();
		}
	}

	/** Drop a finished split from the combined watermark and from state. */
	private async *onSplitFinished(
		element: StreamWatermarkStatus,
	): AsyncGenerator<StreamElement<T>> {
		if (element.sourceSplitId === undefined) return;
		const key = splitStateKey(
			element.sourceSplitId,
			element.sourceOperatorId,
			element.sourceSubtaskIndex,
		);
		if (!this.deleteSplitState(key)) return;
		if (this.outputNeedsReconcile()) yield* this.reconcileOutput();
	}

	private async *onSplitWatermark(
		element: StreamWatermark,
	): AsyncGenerator<StreamElement<T>> {
		assertWatermarkTimestamp(element.timestamp);
		const state = this.stateFor(
			element.sourceSplitId,
			element.sourceOperatorId,
			element.sourceSubtaskIndex,
		);
		if (element.timestamp > state.currentWatermark) {
			this.splits.setWatermark(state, element.timestamp);
		}
		this.setSplitStatus(state, "active");
		state.lastActivityAt = Date.now();
		if (this.outputNeedsReconcile()) yield* this.reconcileOutput();
		if (this.alignment && this.splits.hasRoutable) {
			await this.updateSplitPauseState();
		}
	}

	private async *onRecord(
		element: StreamRecord<T>,
	): AsyncGenerator<StreamElement<T>> {
		const state = this.stateFor(
			element.sourceSplitId,
			element.sourceOperatorId,
			element.sourceSubtaskIndex,
		);
		state.lastActivityAt = Date.now();
		if (state.status === "idle") this.setSplitStatus(state, "active");
		if (this.outputNeedsReconcile()) yield* this.reconcileOutput();
		const timestamp = element.timestamp;
		if (timestamp === undefined) {
			if (this.strategy.kind !== "none") {
				throw new Error(
					"Watermark generation requires assigned event timestamps",
				);
			}
			yield withoutSourceSplitId(element);
		} else {
			assertEventTimestamp(timestamp);
			if (this.strategy.kind === "bounded") {
				this.observeTimestamp(state, timestamp);
			}
			yield withoutSourceSplitId(element);
			if (this.strategy.kind === "custom" && state.generator) {
				yield* this.invokeGenerator(state, false, element.value, timestamp);
			} else if (this.emitOnEvent) {
				const candidate = boundedOutOfOrdernessWatermark(
					state.maximumTimestamp ?? timestamp,
					this.strategy.maxOutOfOrdernessMs,
				);
				if (candidate > state.currentWatermark) {
					yield* this.emitSplitWatermark(state, candidate);
				}
			}
		}
		if (this.alignment) await this.waitForAlignmentProgress();
	}

	private observeTimestamp(state: WatermarkSplitState, timestamp: number) {
		const isFirstTimestamp = state.maximumTimestamp === undefined;
		this.splits.setMaximumTimestamp(
			state,
			isFirstTimestamp
				? timestamp
				: Math.max(state.maximumTimestamp!, timestamp),
		);
		if (isFirstTimestamp && this.intervalMs > 0) {
			this.nextPeriodicEmissionAt = Date.now() + this.intervalMs;
		}
	}

	private outputNeedsReconcile(): boolean {
		if ((this.splits.hasActive ? "active" : "idle") !== this.outputStatus) {
			return true;
		}
		const minimum = this.splits.minimumActiveWatermark();
		return minimum !== undefined && minimum > this.currentWatermark;
	}

	private async *reconcileOutput(): AsyncGenerator<StreamElement<T>> {
		yield* this.publishOutputChanges(this.takeOutputChanges());
	}

	/** Advances the combined output, retaining each transition in order. */
	private takeOutputChanges(): WatermarkChange[] {
		const changes: WatermarkChange[] = [];
		const nextStatus = this.splits.hasActive ? "active" : "idle";
		if (nextStatus === "active" && this.outputStatus !== nextStatus) {
			this.outputStatus = nextStatus;
			changes.push(watermarkStatusElement(nextStatus));
		}
		// When every split is idle, flush the highest watermark so the result
		// does not depend on the order in which the splits became idle.
		const nextWatermark = this.splits.hasActive
			? this.splits.minimumActiveWatermark()
			: this.outputStatus !== "idle"
				? this.splits.maximumWatermark()
				: undefined;
		if (nextWatermark !== undefined && nextWatermark > this.currentWatermark) {
			this.currentWatermark = nextWatermark;
			changes.push(watermarkElement(nextWatermark));
		}
		if (nextStatus === "idle" && this.outputStatus !== nextStatus) {
			this.outputStatus = nextStatus;
			changes.push(watermarkStatusElement(nextStatus));
		}
		return changes;
	}

	private async *publishOutputChanges(
		changes: readonly WatermarkChange[],
	): AsyncGenerator<StreamElement<T>> {
		let advanced = false;
		for (const change of changes) {
			if (change.kind === "watermark-status") {
				if (this.alignment) await this.alignment.reportStatus(change.status);
				yield change;
			} else {
				if (this.alignment)
					await this.alignment.reportWatermark(change.timestamp);
				yield change;
				advanced = true;
			}
		}
		// A callback can become idle after advancing. Report all transitions
		// before waiting for alignment so that idleness can release other inputs.
		if (changes.length > 0) await this.updateSplitPauseState();
		if (advanced && this.alignment && this.outputStatus === "active") {
			await this.waitForAlignmentProgress();
		}
	}

	/** Emitting even a stale watermark marks an idle split active. */
	private applySplitWatermark(
		state: WatermarkSplitState,
		timestamp: number,
	): void {
		assertWatermarkTimestamp(timestamp);
		if (state.status === "idle") {
			this.setSplitStatus(state, "active");
			state.lastActivityAt = Date.now();
		}
		if (timestamp <= state.currentWatermark) return;
		this.splits.setWatermark(state, timestamp);
		state.lastActivityAt = Date.now();
	}

	private async *emitSplitWatermark(
		state: WatermarkSplitState,
		timestamp: number,
	): AsyncGenerator<StreamElement<T>> {
		this.applySplitWatermark(state, timestamp);
		if (this.outputNeedsReconcile()) yield* this.reconcileOutput();
		await this.updateSplitPauseState();
	}

	private async *invokeGenerator(
		state: WatermarkSplitState,
		periodic: boolean,
		value?: unknown,
		timestamp = 0,
	): AsyncGenerator<StreamElement<T>> {
		let callbackError: unknown;
		let callbackFailed = false;
		const changes: WatermarkChange[] = [];
		this.callbackState = state;
		this.callbackChanges = changes;
		try {
			if (periodic) state.generator!.onPeriodicEmit(this.watermarkOutput);
			else state.generator!.onEvent(value, timestamp, this.watermarkOutput);
		} catch (error) {
			callbackFailed = true;
			callbackError = error;
		} finally {
			this.callbackState = undefined;
			this.callbackChanges = undefined;
		}
		if (callbackFailed) throw callbackError;
		yield* this.publishOutputChanges(changes);
		await this.updateSplitPauseState();
	}

	/** Capture each synchronous callback transition before the next one. */
	private captureCallbackChanges(): void {
		for (const change of this.takeOutputChanges()) {
			this.callbackChanges!.push(change);
		}
	}

	private requireCallbackState(): WatermarkSplitState {
		if (!this.callbackState) {
			throw new Error(
				"Watermark output is only available during generator callbacks",
			);
		}
		return this.callbackState;
	}

	private async waitForAlignmentProgress(): Promise<void> {
		if (this.splits.hasRoutable && this.context.sourceReaderControl) {
			await this.updateSplitPauseState();
		} else {
			await this.alignment!.waitUntilAllowed();
		}
	}

	/** Pause splits that drift beyond the alignment window; resume the rest. */
	private async updateSplitPauseState(): Promise<void> {
		const readerControl = this.context.sourceReaderControl;
		if (!this.alignment || !readerControl || !this.splits.hasRoutable) return;
		const alignment = await this.alignment.alignmentState();
		const groups = new Map<string, SplitPauseGroup>();
		for (const state of this.splits.values()) {
			if (!isRoutableSplit(state)) continue;
			const alignedWatermark = alignment.alignedWatermark;
			const shouldPause =
				state.status === "active" &&
				alignedWatermark !== undefined &&
				Number.isSafeInteger(alignedWatermark) &&
				Number.isSafeInteger(state.currentWatermark) &&
				BigInt(state.currentWatermark) - BigInt(alignedWatermark) >
					BigInt(alignment.maxAllowedDriftMs);
			if (shouldPause === state.paused) continue;
			const group = pauseGroupFor(groups, state);
			(shouldPause ? group.splitsToPause : group.splitsToResume).push(
				state.splitId!,
			);
			group.updates.push(state);
		}
		for (const group of groups.values()) {
			await readerControl.pauseOrResumeSplits(
				group.sourceOperatorId,
				group.sourceSubtaskIndex,
				group.splitsToPause,
				group.splitsToResume,
				this.context.signal,
			);
			for (const state of group.updates) {
				state.paused = !state.paused;
				if (!state.paused) {
					state.lastActivityAt = Date.now();
					this.idleCheckStale = true;
				}
			}
		}
	}

	private async *finish(): AsyncGenerator<StreamElement<T>> {
		if (this.outputStatus === "idle") {
			this.outputStatus = "active";
			if (this.alignment) await this.alignment.reportStatus("active");
			yield watermarkStatusElement("active");
		}
		if (this.currentWatermark < Number.POSITIVE_INFINITY) {
			this.currentWatermark = Number.POSITIVE_INFINITY;
			yield watermarkElement(Number.POSITIVE_INFINITY);
		}
		if (this.alignment) await this.alignment.finish();
		if (this.terminalCheckpoint) {
			yield withCheckpointState(
				this.terminalCheckpoint,
				this.stateKey,
				this.snapshot(),
			);
		}
	}

	private snapshot(): WatermarkGeneratorSnapshot {
		const splits: WatermarkSplitSnapshot[] = [];
		for (const state of this.splits.values()) {
			splits.push({
				...(state.splitId !== undefined && { splitId: state.splitId }),
				...(state.sourceOperatorId !== undefined && {
					sourceOperatorId: state.sourceOperatorId,
				}),
				...(state.sourceSubtaskIndex !== undefined && {
					sourceSubtaskIndex: state.sourceSubtaskIndex,
				}),
				...(state.maximumTimestamp !== undefined && {
					maximumTimestamp: state.maximumTimestamp,
				}),
				currentWatermark: state.currentWatermark,
			});
		}
		return { currentWatermark: this.currentWatermark, splits };
	}

	private setSplitStatus(state: WatermarkSplitState, status: SplitStatus) {
		if (this.splits.setStatus(state, status) && status === "active") {
			state.timedOut = false;
			this.idleCheckStale = true;
		}
	}

	private stateFor(
		splitId: string | undefined,
		sourceOperatorId?: number,
		sourceSubtaskIndex?: number,
	): WatermarkSplitState {
		const cached = this.cachedState;
		if (
			cached &&
			splitId === this.cachedSplitId &&
			sourceOperatorId === this.cachedOperatorId &&
			sourceSubtaskIndex === this.cachedSubtaskIndex
		) {
			return cached;
		}
		if (splitId !== undefined) {
			validateSplitMetadata(splitId, sourceOperatorId, sourceSubtaskIndex);
			if (!this.explicitSplitMode) {
				this.explicitSplitMode = true;
				if (!this.defaultSplitObserved)
					this.deleteSplitState(DEFAULT_SPLIT_KEY);
			}
		} else {
			this.defaultSplitObserved = true;
		}
		const key = splitStateKey(splitId, sourceOperatorId, sourceSubtaskIndex);
		let state = this.splits.get(key);
		if (!state) {
			state = this.addSplitState(splitId, sourceOperatorId, sourceSubtaskIndex);
		} else if (
			sourceOperatorId !== undefined &&
			state.sourceOperatorId === undefined
		) {
			this.splits.setRoute(state, sourceOperatorId, sourceSubtaskIndex);
		}
		this.cachedSplitId = splitId;
		this.cachedOperatorId = sourceOperatorId;
		this.cachedSubtaskIndex = sourceSubtaskIndex;
		this.cachedState = state;
		return state;
	}

	private addSplitState(
		splitId: string | undefined,
		sourceOperatorId: number | undefined,
		sourceSubtaskIndex: number | undefined,
		saved?: WatermarkSplitSnapshot,
	): WatermarkSplitState {
		const state: WatermarkSplitState = {
			key: splitStateKey(splitId, sourceOperatorId, sourceSubtaskIndex),
			splitId,
			sourceOperatorId,
			sourceSubtaskIndex,
			generator: this.strategy.createWatermarkGenerator(),
			maximumTimestamp: saved?.maximumTimestamp,
			currentWatermark: resumedWatermark(saved?.currentWatermark),
			status: "active",
			lastActivityAt: Date.now(),
			paused: false,
		};
		this.splits.add(state);
		this.idleCheckStale = true;
		return state;
	}

	private deleteSplitState(key: string): boolean {
		this.cachedState = undefined;
		return this.splits.delete(key);
	}
}

function pauseGroupFor(
	groups: Map<string, SplitPauseGroup>,
	state: WatermarkSplitState,
): SplitPauseGroup {
	const key = `${state.sourceOperatorId}:${state.sourceSubtaskIndex}`;
	let group = groups.get(key);
	if (!group) {
		group = {
			sourceOperatorId: state.sourceOperatorId!,
			sourceSubtaskIndex: state.sourceSubtaskIndex!,
			splitsToPause: [],
			splitsToResume: [],
			updates: [],
		};
		groups.set(key, group);
	}
	return group;
}

function isRoutableSplit(state: WatermarkSplitState): boolean {
	return (
		state.splitId !== undefined &&
		state.sourceOperatorId !== undefined &&
		state.sourceSubtaskIndex !== undefined
	);
}

function validateSplitMetadata(
	splitId: string,
	sourceOperatorId: number | undefined,
	sourceSubtaskIndex: number | undefined,
): void {
	if (typeof splitId !== "string" || splitId.length === 0) {
		throw new TypeError("Source split IDs must be non-empty strings");
	}
	if (
		(sourceOperatorId === undefined) !== (sourceSubtaskIndex === undefined) ||
		(sourceOperatorId !== undefined &&
			(!Number.isSafeInteger(sourceOperatorId) || sourceOperatorId < 1)) ||
		(sourceSubtaskIndex !== undefined &&
			(!Number.isSafeInteger(sourceSubtaskIndex) || sourceSubtaskIndex < 0))
	) {
		throw new TypeError("Source split control metadata is invalid");
	}
}

export function rescaleWatermarkGeneratorState(
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
): ReadonlyMap<number | undefined, unknown> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error(
			"Watermark generator rescaling requires state from every subtask",
		);
	}
	let currentWatermark = Number.POSITIVE_INFINITY;
	for (const [subtaskIndex, value] of states) {
		if (
			(oldParallelism === 1 &&
				subtaskIndex !== undefined &&
				subtaskIndex !== 0) ||
			(oldParallelism > 1 &&
				(subtaskIndex === undefined ||
					!Number.isSafeInteger(subtaskIndex) ||
					subtaskIndex < 0 ||
					subtaskIndex >= oldParallelism))
		) {
			throw new Error(
				"Watermark generator rescaling has an invalid subtask index",
			);
		}
		const snapshot = readWatermarkGeneratorSnapshot(value);
		currentWatermark = Math.min(
			currentWatermark,
			snapshot?.currentWatermark ?? Number.NEGATIVE_INFINITY,
		);
	}
	const result = new Map<number | undefined, unknown>();
	for (let index = 0; index < newParallelism; index += 1) {
		result.set(newParallelism === 1 ? undefined : index, {
			currentWatermark,
		} satisfies WatermarkGeneratorSnapshot);
	}
	return result;
}

function readWatermarkGeneratorSnapshot(value: unknown):
	| (WatermarkGeneratorSnapshot & {
			readonly splitStates: ReadonlyMap<string, WatermarkSplitSnapshot>;
	  })
	| undefined {
	if (value === undefined) return undefined;
	if (!value || typeof value !== "object") {
		throw new Error("Invalid restored watermark generator state");
	}
	const snapshot = value as Partial<WatermarkGeneratorSnapshot>;
	if (!isWatermarkValue(snapshot.currentWatermark)) {
		throw new Error("Invalid restored watermark generator state");
	}
	const splitStates = new Map<string, WatermarkSplitSnapshot>();
	if (snapshot.splits !== undefined && !Array.isArray(snapshot.splits)) {
		throw new Error("Invalid restored watermark generator split state");
	}
	for (const state of snapshot.splits ?? []) {
		if (
			!state ||
			typeof state !== "object" ||
			(state.splitId !== undefined &&
				(typeof state.splitId !== "string" || state.splitId.length === 0)) ||
			(state.sourceOperatorId === undefined) !==
				(state.sourceSubtaskIndex === undefined) ||
			(state.sourceOperatorId !== undefined &&
				(!Number.isSafeInteger(state.sourceOperatorId) ||
					state.sourceOperatorId < 1)) ||
			(state.sourceSubtaskIndex !== undefined &&
				(!Number.isSafeInteger(state.sourceSubtaskIndex) ||
					state.sourceSubtaskIndex < 0)) ||
			(state.maximumTimestamp !== undefined &&
				!Number.isSafeInteger(state.maximumTimestamp)) ||
			!isWatermarkValue(state.currentWatermark)
		) {
			throw new Error("Invalid restored watermark generator split state");
		}
		const key = splitStateKey(
			state.splitId,
			state.sourceOperatorId,
			state.sourceSubtaskIndex,
		);
		if (splitStates.has(key)) {
			throw new Error("Restored watermark state has duplicate source splits");
		}
		splitStates.set(key, {
			...(state.splitId !== undefined && { splitId: state.splitId }),
			...(state.sourceOperatorId !== undefined && {
				sourceOperatorId: state.sourceOperatorId,
			}),
			...(state.sourceSubtaskIndex !== undefined && {
				sourceSubtaskIndex: state.sourceSubtaskIndex,
			}),
			...(state.maximumTimestamp !== undefined && {
				maximumTimestamp: state.maximumTimestamp,
			}),
			currentWatermark: state.currentWatermark,
		});
	}
	if (
		snapshot.maximumTimestamp !== undefined &&
		!Number.isSafeInteger(snapshot.maximumTimestamp)
	) {
		throw new Error("Invalid restored watermark generator state");
	}
	if (
		snapshot.maximumTimestamp !== undefined &&
		!splitStates.has(DEFAULT_SPLIT_KEY)
	) {
		splitStates.set(DEFAULT_SPLIT_KEY, {
			maximumTimestamp: snapshot.maximumTimestamp,
			currentWatermark: snapshot.currentWatermark,
		});
	}
	return {
		currentWatermark: snapshot.currentWatermark,
		...(snapshot.splits !== undefined && { splits: snapshot.splits }),
		...(snapshot.maximumTimestamp !== undefined && {
			maximumTimestamp: snapshot.maximumTimestamp,
		}),
		splitStates,
	};
}

function splitStateKey(
	splitId: string | undefined,
	sourceOperatorId?: number,
	sourceSubtaskIndex?: number,
): string {
	if (splitId === undefined) return DEFAULT_SPLIT_KEY;
	if (sourceOperatorId !== undefined && sourceSubtaskIndex !== undefined) {
		return `2:${sourceOperatorId}:${sourceSubtaskIndex}:${splitId.length}:${splitId}`;
	}
	return `1:${splitId}`;
}

function withoutSourceSplitId<T>(record: StreamRecord<T>): StreamRecord<T> {
	return { value: record.value, timestamp: record.timestamp };
}

function watermarkElement(timestamp: number): StreamWatermark {
	return { kind: "watermark", timestamp };
}

function watermarkStatusElement(
	status: "active" | "idle",
): StreamWatermarkStatus {
	return { kind: "watermark-status", status };
}

function assertWatermarkTimestamp(timestamp: number): void {
	if (
		!Number.isSafeInteger(timestamp) &&
		timestamp !== Number.POSITIVE_INFINITY
	) {
		throw new RangeError(
			"Watermarks must be safe integer milliseconds or Infinity",
		);
	}
}

function assertEventTimestamp(timestamp: number): void {
	if (!Number.isSafeInteger(timestamp)) {
		throw new RangeError("Stream timestamps must be safe integer milliseconds");
	}
}

function isWatermarkValue(value: unknown): value is number {
	return (
		typeof value === "number" &&
		!Number.isNaN(value) &&
		(Number.isSafeInteger(value) ||
			value === Number.POSITIVE_INFINITY ||
			value === Number.NEGATIVE_INFINITY)
	);
}
