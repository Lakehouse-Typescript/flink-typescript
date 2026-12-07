import { withAbort } from "./async-iterable.js";
import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import type {
	SourceContext,
	StreamCheckpointBarrier,
	StreamElement,
	StreamRecord,
} from "./types.js";
import {
	isStreamCheckpointBarrier,
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
} from "./types.js";
import {
	boundedOutOfOrdernessWatermark,
	WatermarkStrategy,
} from "./watermarks.js";
import type { WatermarkGenerator, WatermarkOutput } from "./watermarks.js";
import { watermarkAlignmentParticipantId } from "./watermark-alignment.js";
import { validateParallelism } from "./local-exchange.js";

const DEFAULT_SPLIT_KEY = "0";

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
	readonly splitId: string | undefined;
	sourceOperatorId: number | undefined;
	sourceSubtaskIndex: number | undefined;
	readonly generator: WatermarkGenerator<unknown> | undefined;
	maximumTimestamp: number | undefined;
	currentWatermark: number;
	status: "active" | "idle";
	lastActivityAt: number;
	paused: boolean;
}

export function generateSplitAwareWatermarks<T>(
	input: AsyncIterable<StreamElement<T>>,
	context: SourceContext,
	strategy: WatermarkStrategy,
	nodeId: number,
): AsyncIterable<StreamElement<T>> {
	return (async function* () {
		const stateKey = checkpointStateKey(
			"operator",
			nodeId,
			context.subtaskIndex,
		);
		const restored = readWatermarkGeneratorSnapshot(
			context.restoredState.get(stateKey),
		);
		let currentWatermark =
			restored?.currentWatermark ?? Number.NEGATIVE_INFINITY;
		const splitStates = new Map<string, WatermarkSplitState>();
		const idleTimeoutMs = strategy.idleTimeoutMs;
		const alignmentParticipantId = strategy.watermarkAlignment
			? watermarkAlignmentParticipantId(nodeId, context.subtaskIndex)
			: undefined;
		if (alignmentParticipantId && !context.watermarkAlignment) {
			throw new Error("Watermark alignment coordinator is unavailable");
		}

		const intervalMs =
			context.autoWatermarkIntervalMs ??
			(idleTimeoutMs === undefined ? 0 : 200);
		const emitOnEvent =
			strategy.kind === "bounded" &&
			context.autoWatermarkIntervalMs === undefined &&
			idleTimeoutMs === undefined;
		let nextPeriodicEmissionAt =
			intervalMs > 0 ? Date.now() + intervalMs : Number.POSITIVE_INFINITY;
		let nextAlignmentPollAt = strategy.watermarkAlignment
			? Date.now() + strategy.watermarkAlignment.updateIntervalMs
			: Number.POSITIVE_INFINITY;
		let outputStatus: "active" | "idle" = "active";
		let defaultSplitObserved =
			restored?.splitStates.has(DEFAULT_SPLIT_KEY) ?? false;
		let explicitSplitMode = [...(restored?.splitStates.values() ?? [])].some(
			({ splitId }) => splitId !== undefined,
		);

		const createSplitState = (
			splitId: string | undefined,
			saved?: WatermarkSplitSnapshot,
		): WatermarkSplitState => ({
			splitId,
			sourceOperatorId: saved?.sourceOperatorId,
			sourceSubtaskIndex: saved?.sourceSubtaskIndex,
			generator: strategy.createWatermarkGenerator(),
			maximumTimestamp: saved?.maximumTimestamp,
			currentWatermark: saved?.currentWatermark ?? Number.NEGATIVE_INFINITY,
			status: "active",
			lastActivityAt: Date.now(),
			paused: false,
		});
		for (const saved of restored?.splitStates.values() ?? []) {
			splitStates.set(
				splitStateKey(
					saved.splitId,
					saved.sourceOperatorId,
					saved.sourceSubtaskIndex,
				),
				createSplitState(saved.splitId, saved),
			);
		}
		if (
			splitStates.size === 0 &&
			(idleTimeoutMs !== undefined || strategy.kind === "custom")
		) {
			splitStates.set(DEFAULT_SPLIT_KEY, createSplitState(undefined));
		}

		const stateFor = (
			splitId: string | undefined,
			sourceOperatorId?: number,
			sourceSubtaskIndex?: number,
		): WatermarkSplitState => {
			if (splitId !== undefined) {
				if (typeof splitId !== "string" || splitId.length === 0) {
					throw new TypeError("Source split IDs must be non-empty strings");
				}
				if (
					(sourceOperatorId === undefined) !==
						(sourceSubtaskIndex === undefined) ||
					(sourceOperatorId !== undefined &&
						(!Number.isSafeInteger(sourceOperatorId) ||
							sourceOperatorId < 1)) ||
					(sourceSubtaskIndex !== undefined &&
						(!Number.isSafeInteger(sourceSubtaskIndex) ||
							sourceSubtaskIndex < 0))
				) {
					throw new TypeError("Source split control metadata is invalid");
				}
				if (!explicitSplitMode) {
					explicitSplitMode = true;
					if (!defaultSplitObserved) splitStates.delete(DEFAULT_SPLIT_KEY);
				}
			} else {
				defaultSplitObserved = true;
			}
			const key = splitStateKey(splitId, sourceOperatorId, sourceSubtaskIndex);
			let state = splitStates.get(key);
			if (!state) {
				state = createSplitState(splitId);
				state.sourceOperatorId = sourceOperatorId;
				state.sourceSubtaskIndex = sourceSubtaskIndex;
				splitStates.set(key, state);
			} else if (
				sourceOperatorId !== undefined &&
				state.sourceOperatorId === undefined
			) {
				state.sourceOperatorId = sourceOperatorId;
				state.sourceSubtaskIndex = sourceSubtaskIndex;
			}
			return state;
		};

		let callbackOutput: StreamElement<T>[] | undefined;
		let callbackSplitState: WatermarkSplitState | undefined;
		let terminalCheckpoint: StreamCheckpointBarrier | undefined;
		const watermarkOutput: WatermarkOutput = {
			emitWatermark(timestamp) {
				const state = requireOutputState();
				const emissions = requireOutputEmissions();
				assertWatermarkTimestamp(timestamp);
				if (timestamp <= state.currentWatermark) return;
				if (state.status === "idle") {
					state.status = "active";
					emissions.push(watermarkStatusElement("active"));
				}
				state.currentWatermark = timestamp;
				state.lastActivityAt = Date.now();
				emissions.push(watermarkElement(timestamp));
			},
			markActive() {
				const state = requireOutputState();
				if (state.status === "idle") {
					state.status = "active";
					state.lastActivityAt = Date.now();
					requireOutputEmissions().push(watermarkStatusElement("active"));
				}
			},
			markIdle() {
				const state = requireOutputState();
				if (state.status === "active") {
					state.status = "idle";
					requireOutputEmissions().push(watermarkStatusElement("idle"));
				}
			},
		};

		async function* reconcileOutputStatus(): AsyncGenerator<StreamElement<T>> {
			const nextStatus = [...splitStates.values()].some(
				(state) => state.status === "active",
			)
				? "active"
				: "idle";
			if (nextStatus === outputStatus) return;
			outputStatus = nextStatus;
			if (alignmentParticipantId) {
				await context.watermarkAlignment!.reportStatus(
					alignmentParticipantId,
					nextStatus,
				);
			}
			yield watermarkStatusElement(nextStatus);
			await updateSplitPauseState();
		}

		async function* reconcileOutputWatermark(): AsyncGenerator<
			StreamElement<T>
		> {
			let hasActiveSplit = false;
			let nextWatermark = Number.POSITIVE_INFINITY;
			for (const state of splitStates.values()) {
				if (state.status !== "active") continue;
				hasActiveSplit = true;
				nextWatermark = Math.min(nextWatermark, state.currentWatermark);
			}
			if (!hasActiveSplit || nextWatermark <= currentWatermark) return;
			currentWatermark = nextWatermark;
			if (alignmentParticipantId) {
				await context.watermarkAlignment!.reportWatermark(
					alignmentParticipantId,
					currentWatermark,
				);
			}
			yield watermarkElement(currentWatermark);
			if (alignmentParticipantId) {
				await waitForAlignmentProgress();
			}
		}

		function hasRoutableSplitState(): boolean {
			return [...splitStates.values()].some(
				(state) =>
					state.splitId !== undefined &&
					state.sourceOperatorId !== undefined &&
					state.sourceSubtaskIndex !== undefined,
			);
		}

		async function waitForAlignmentProgress(): Promise<void> {
			if (hasRoutableSplitState() && context.sourceReaderControl) {
				await updateSplitPauseState();
			} else {
				await context.watermarkAlignment!.waitUntilAllowed(
					alignmentParticipantId!,
					context.signal,
				);
			}
		}

		async function updateSplitPauseState(): Promise<void> {
			if (
				!alignmentParticipantId ||
				!context.watermarkAlignment ||
				!context.sourceReaderControl ||
				!hasRoutableSplitState()
			)
				return;
			const alignment = await context.watermarkAlignment.getAlignmentState(
				alignmentParticipantId,
				context.signal,
			);
			const grouped = new Map<
				string,
				{
					readonly sourceOperatorId: number;
					readonly sourceSubtaskIndex: number;
					readonly splitsToPause: string[];
					readonly splitsToResume: string[];
					readonly updates: Array<{
						readonly state: WatermarkSplitState;
						readonly paused: boolean;
					}>;
				}
			>();
			for (const state of splitStates.values()) {
				if (
					state.splitId === undefined ||
					state.sourceOperatorId === undefined ||
					state.sourceSubtaskIndex === undefined
				)
					continue;
				const alignedWatermark = alignment.alignedWatermark;
				const shouldPause =
					state.status === "active" &&
					alignedWatermark !== undefined &&
					Number.isSafeInteger(alignedWatermark) &&
					Number.isSafeInteger(state.currentWatermark) &&
					BigInt(state.currentWatermark) - BigInt(alignedWatermark) >
						BigInt(alignment.maxAllowedDriftMs);
				if (shouldPause === state.paused) continue;
				const key = `${state.sourceOperatorId}:${state.sourceSubtaskIndex}`;
				let group = grouped.get(key);
				if (!group) {
					group = {
						sourceOperatorId: state.sourceOperatorId,
						sourceSubtaskIndex: state.sourceSubtaskIndex,
						splitsToPause: [],
						splitsToResume: [],
						updates: [],
					};
					grouped.set(key, group);
				}
				(shouldPause ? group.splitsToPause : group.splitsToResume).push(
					state.splitId,
				);
				group.updates.push({ state, paused: shouldPause });
			}
			for (const group of grouped.values()) {
				await context.sourceReaderControl.pauseOrResumeSplits(
					group.sourceOperatorId,
					group.sourceSubtaskIndex,
					group.splitsToPause,
					group.splitsToResume,
					context.signal,
				);
				for (const update of group.updates) {
					update.state.paused = update.paused;
					if (!update.paused) update.state.lastActivityAt = Date.now();
				}
			}
		}

		async function* publishGeneratorEmissions(
			emissions: readonly StreamElement<T>[],
		): AsyncGenerator<StreamElement<T>> {
			for (const emission of emissions) {
				if (isStreamWatermarkStatus(emission)) {
					yield* reconcileOutputStatus();
					yield* reconcileOutputWatermark();
				} else if (isStreamWatermark(emission)) {
					yield* reconcileOutputStatus();
					yield* reconcileOutputWatermark();
				}
				await updateSplitPauseState();
			}
		}

		async function* invokeWatermarkGenerator(
			state: WatermarkSplitState,
			callback: (output: WatermarkOutput) => void,
		): AsyncGenerator<StreamElement<T>> {
			const emissions: StreamElement<T>[] = [];
			let callbackError: unknown;
			let callbackFailed = false;
			callbackOutput = emissions;
			callbackSplitState = state;
			try {
				callback(watermarkOutput);
			} catch (error) {
				callbackFailed = true;
				callbackError = error;
			} finally {
				callbackOutput = undefined;
				callbackSplitState = undefined;
			}
			if (callbackFailed) throw callbackError;
			yield* publishGeneratorEmissions(emissions);
		}

		function snapshotState(): WatermarkGeneratorSnapshot {
			return {
				currentWatermark,
				splits: [...splitStates.values()].map(
					({
						splitId,
						sourceOperatorId,
						sourceSubtaskIndex,
						maximumTimestamp,
						currentWatermark: splitWatermark,
					}) => ({
						...(splitId !== undefined && { splitId }),
						...(sourceOperatorId !== undefined && { sourceOperatorId }),
						...(sourceSubtaskIndex !== undefined && { sourceSubtaskIndex }),
						...(maximumTimestamp !== undefined && { maximumTimestamp }),
						currentWatermark: splitWatermark,
					}),
				),
			};
		}

		if (
			alignmentParticipantId &&
			currentWatermark !== Number.NEGATIVE_INFINITY
		) {
			await context.watermarkAlignment!.reportWatermark(
				alignmentParticipantId,
				currentWatermark,
			);
		}

		const iterator = withAbort(input, context.signal)[Symbol.asyncIterator]();
		let nextInput = Promise.resolve(iterator.next());
		let inputCompleted = false;
		try {
			while (!inputCompleted) {
				const now = Date.now();
				let idleAt = Number.POSITIVE_INFINITY;
				if (idleTimeoutMs !== undefined) {
					for (const state of splitStates.values()) {
						if (state.status === "active" && !state.paused) {
							idleAt = Math.min(idleAt, state.lastActivityAt + idleTimeoutMs);
						}
					}
				}
				const untilIdle =
					idleAt === Number.POSITIVE_INFINITY
						? Number.POSITIVE_INFINITY
						: Math.max(0, idleAt - now);
				const periodicEmissionEnabled =
					intervalMs > 0 &&
					strategy.kind !== "none" &&
					(strategy.kind === "custom" ||
						[...splitStates.values()].some(
							(state) => state.maximumTimestamp !== undefined,
						));
				const watermarkInterval = periodicEmissionEnabled
					? Math.max(0, nextPeriodicEmissionAt - now)
					: Number.POSITIVE_INFINITY;
				const alignmentInterval = strategy.watermarkAlignment
					? Math.max(0, nextAlignmentPollAt - now)
					: Number.POSITIVE_INFINITY;
				const waitMs = Math.min(
					untilIdle,
					watermarkInterval,
					alignmentInterval,
				);
				let result: IteratorResult<StreamElement<T>>;

				if (Number.isFinite(waitMs)) {
					let timer: ReturnType<typeof setTimeout> | undefined;
					const event = await Promise.race([
						nextInput.then((next) => ({ kind: "input" as const, next })),
						new Promise<{ kind: "timer" }>((resolve) => {
							timer = setTimeout(
								() => resolve({ kind: "timer" }),
								Math.max(1, waitMs),
							);
						}),
					]).finally(() => {
						if (timer !== undefined) clearTimeout(timer);
					});
					if (event.kind === "timer") {
						const tickAt = Date.now();
						if (periodicEmissionEnabled && tickAt >= nextPeriodicEmissionAt) {
							nextPeriodicEmissionAt = tickAt + intervalMs;
							for (const state of splitStates.values()) {
								if (state.paused) continue;
								if (strategy.kind === "custom" && state.generator) {
									yield* invokeWatermarkGenerator(state, (output) =>
										state.generator!.onPeriodicEmit(output),
									);
								} else if (
									strategy.kind === "bounded" &&
									state.maximumTimestamp !== undefined
								) {
									const candidate = boundedOutOfOrdernessWatermark(
										state.maximumTimestamp,
										strategy.maxOutOfOrdernessMs,
									);
									if (candidate > state.currentWatermark) {
										yield* invokeWatermarkGenerator(state, (output) =>
											output.emitWatermark(candidate),
										);
									}
								}
							}
						}
						if (strategy.watermarkAlignment && tickAt >= nextAlignmentPollAt) {
							nextAlignmentPollAt =
								tickAt + strategy.watermarkAlignment.updateIntervalMs;
							await waitForAlignmentProgress();
						} else if (alignmentParticipantId && !hasRoutableSplitState()) {
							await context.watermarkAlignment!.waitUntilAllowed(
								alignmentParticipantId,
								context.signal,
							);
						}
						if (idleTimeoutMs !== undefined) {
							for (const state of splitStates.values()) {
								if (
									state.status === "active" &&
									!state.paused &&
									tickAt - state.lastActivityAt >= idleTimeoutMs
								) {
									yield* invokeWatermarkGenerator(state, (output) =>
										output.markIdle(),
									);
								}
							}
						}
						continue;
					}
					result = event.next;
				} else {
					result = await nextInput;
				}

				if (result.done) {
					inputCompleted = true;
					break;
				}
				const element = result.value;
				if (isStreamCheckpointBarrier(element)) {
					if (element.isTerminal) {
						terminalCheckpoint = element;
					} else {
						yield withCheckpointState(element, stateKey, snapshotState());
					}
				} else if (isStreamSideOutput(element)) {
					const state = stateFor(undefined);
					state.lastActivityAt = Date.now();
					if (state.status === "idle") {
						state.status = "active";
					}
					yield* reconcileOutputStatus();
					yield* reconcileOutputWatermark();
					yield element;
				} else if (isStreamWatermarkStatus(element)) {
					const state = stateFor(
						element.sourceSplitId,
						element.sourceOperatorId,
						element.sourceSubtaskIndex,
					);
					state.status = element.status;
					if (element.status === "active") state.lastActivityAt = Date.now();
					yield* reconcileOutputStatus();
					yield* reconcileOutputWatermark();
					if (alignmentParticipantId && hasRoutableSplitState()) {
						await updateSplitPauseState();
					}
				} else if (isStreamWatermark(element)) {
					assertWatermarkTimestamp(element.timestamp);
					const state = stateFor(
						element.sourceSplitId,
						element.sourceOperatorId,
						element.sourceSubtaskIndex,
					);
					if (element.timestamp > state.currentWatermark) {
						state.currentWatermark = element.timestamp;
					}
					state.status = "active";
					state.lastActivityAt = Date.now();
					yield* reconcileOutputStatus();
					yield* reconcileOutputWatermark();
					if (alignmentParticipantId && hasRoutableSplitState()) {
						await updateSplitPauseState();
					}
				} else {
					const sourceSplitId =
						"sourceSplitId" in element ? element.sourceSplitId : undefined;
					const sourceOperatorId =
						"sourceOperatorId" in element
							? element.sourceOperatorId
							: undefined;
					const sourceSubtaskIndex =
						"sourceSubtaskIndex" in element
							? element.sourceSubtaskIndex
							: undefined;
					const state = stateFor(
						sourceSplitId,
						sourceOperatorId,
						sourceSubtaskIndex,
					);
					state.lastActivityAt = Date.now();
					if (state.status === "idle") {
						state.status = "active";
					}
					yield* reconcileOutputStatus();
					yield* reconcileOutputWatermark();
					const timestamp = element.timestamp;
					if (timestamp === undefined) {
						if (strategy.kind !== "none") {
							throw new Error(
								"Watermark generation requires assigned event timestamps",
							);
						}
						yield withoutSourceSplitId(element);
					} else {
						assertEventTimestamp(timestamp);
						if (strategy.kind === "bounded") {
							const isFirstTimestamp = state.maximumTimestamp === undefined;
							state.maximumTimestamp =
								state.maximumTimestamp === undefined
									? timestamp
									: Math.max(state.maximumTimestamp, timestamp);
							if (isFirstTimestamp && intervalMs > 0) {
								nextPeriodicEmissionAt = Date.now() + intervalMs;
							}
						}
						yield withoutSourceSplitId(element);
						if (strategy.kind === "custom" && state.generator) {
							yield* invokeWatermarkGenerator(state, (output) =>
								state.generator!.onEvent(element.value, timestamp, output),
							);
						} else if (emitOnEvent) {
							const candidate = boundedOutOfOrdernessWatermark(
								state.maximumTimestamp ?? timestamp,
								strategy.maxOutOfOrdernessMs,
							);
							if (candidate > state.currentWatermark) {
								yield* invokeWatermarkGenerator(state, (output) =>
									output.emitWatermark(candidate),
								);
							}
						}
					}
					if (alignmentParticipantId) await waitForAlignmentProgress();
				}
				nextInput = Promise.resolve(iterator.next());
			}
		} finally {
			await iterator.return?.();
		}
		if (isOutputIdle()) {
			outputStatus = "active";
			if (alignmentParticipantId) {
				await context.watermarkAlignment!.reportStatus(
					alignmentParticipantId,
					"active",
				);
			}
			yield watermarkStatusElement("active");
		}
		if (currentWatermark < Number.POSITIVE_INFINITY) {
			currentWatermark = Number.POSITIVE_INFINITY;
			yield watermarkElement(Number.POSITIVE_INFINITY);
		}
		if (alignmentParticipantId) {
			await context.watermarkAlignment!.finish(alignmentParticipantId);
		}
		if (terminalCheckpoint) {
			yield withCheckpointState(terminalCheckpoint, stateKey, snapshotState());
		}

		function requireOutputState(): WatermarkSplitState {
			if (!callbackSplitState) {
				throw new Error(
					"Watermark output is only available during generator callbacks",
				);
			}
			return callbackSplitState;
		}

		function isOutputIdle(): boolean {
			return outputStatus === "idle";
		}

		function requireOutputEmissions(): StreamElement<T>[] {
			return callbackOutput!;
		}
	})();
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

function watermarkElement(timestamp: number): StreamElement<never> {
	return { kind: "watermark", timestamp };
}

function watermarkStatusElement(
	status: "active" | "idle",
): StreamElement<never> {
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
