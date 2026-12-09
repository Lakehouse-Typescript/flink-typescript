import { SOURCE_SPLIT_FINISHED_STATUS } from "./async-iterable.js";
import { validateParallelism } from "./local-exchange.js";
import { cloneCheckpointState } from "./checkpoint-storage.js";
import type {
	CheckpointableStreamSource,
	ParallelCheckpointableStreamSource,
	SourceReaderContext,
	SourceReaderEvent,
	SourceReaderInfo,
	SplitEnumeratorContext,
	SplitStreamSource,
	StreamInput,
	StreamSourceReader,
} from "./types.js";
import type { WorkerSourceReaderAction } from "./worker-exchange.js";
import type { WorkerRuntimeContext } from "./worker-exchange.js";

interface SplitSourceCheckpoint {
	readonly version: 1;
	readonly readerState: readonly unknown[];
	readonly enumeratorState?: unknown;
}

/** Adapt a split source to the checkpointed reader contract used by the graph. */
export function toParallelCheckpointableSource<
	T,
	SplitT,
	EnumeratorState,
	SourceEventT,
>(
	source: SplitStreamSource<T, SplitT, EnumeratorState, SourceEventT>,
): ParallelCheckpointableStreamSource<T> {
	const adapted: ParallelCheckpointableStreamSource<T> = {
		supportsRestore: true,
		snapshotState: () => undefined,
		restoreState: () => {},
		rescaleSubtaskStates: (oldParallelism, newParallelism, states, context) =>
			source.rescaleSubtaskStates
				? source.rescaleSubtaskStates.call(
						source,
						oldParallelism,
						newParallelism,
						states,
						context,
					)
				: rescaleSplitSourceStates(oldParallelism, newParallelism, states),
		async createSubtaskSources(parallelism, context, restoredStates) {
			validateParallelism(parallelism);
			if (restoredStates.length !== parallelism) {
				throw new Error(
					"Split source requires restored state for every source reader",
				);
			}

			const runtime = context.workerRuntime;
			const sourceId = context.operatorId;
			if (sourceId === undefined) {
				throw new Error("Split source requires its graph operator ID");
			}
			const ownsEnumerator = !runtime || runtime.workerIndex === 0;
			const restoredEnumeratorState = readSplitSourceCheckpoint(
				restoredStates[0],
				0,
			)?.enumeratorState as EnumeratorState | undefined;
			const enumerator = ownsEnumerator
				? await source.createEnumerator(context, restoredEnumeratorState)
				: undefined;
			const registeredReaders = new Map<number, SourceReaderInfo>();
			const registerReader = async (
				subtaskIndex: number,
				readerInfo: SourceReaderInfo,
			) => {
				validateSubtaskIndex(subtaskIndex, parallelism);
				const previous = registeredReaders.get(subtaskIndex);
				if (previous?.workerId === readerInfo.workerId) return;
				registeredReaders.set(subtaskIndex, readerInfo);
				try {
					await enumerator?.addReader?.(subtaskIndex);
				} catch (error) {
					if (previous) registeredReaders.set(subtaskIndex, previous);
					else registeredReaders.delete(subtaskIndex);
					throw error;
				}
			};
			const localSubtasks = new Set(
				runtime?.schedule
					? runtime.schedule.tasks
							.filter(
								(task) =>
									task.kind === "operator" &&
									task.id === context.operatorId &&
									task.workerId === runtime.workerId,
							)
							.map((task) => task.subtaskIndex)
					: Array.from({ length: parallelism }, (_, index) => index),
			);
			const readers = new Map<
				number,
				{
					readonly reader: StreamSourceReader<T, SplitT, SourceEventT>;
					readonly context: SourceReaderContext<SourceEventT>;
					readonly unregisterRemoteHandler?: () => void;
					readonly unregisterControl?: () => void;
				}
			>();

			const readerContext = (
				subtaskIndex: number,
			): SourceReaderContext<SourceEventT> => ({
				...context,
				subtaskIndex,
				currentParallelism: () => parallelism,
				requestSplit: async () => {
					if (runtime && runtime.workerCount > 1 && runtime.workerIndex !== 0) {
						await runtime.exchange.requestSourceSplit(
							sourceId,
							subtaskIndex,
							context.signal,
							runtime.workerId,
						);
						return;
					}
					if (!enumerator?.handleSplitRequest) {
						throw new Error(
							"The source split enumerator cannot handle split requests",
						);
					}
					await enumerator.handleSplitRequest(
						subtaskIndex,
						runtime?.workerId ?? "local",
					);
				},
				sendSourceEventToCoordinator: async (event) => {
					if (runtime && runtime.workerCount > 1 && runtime.workerIndex !== 0) {
						await runtime.exchange.sendSourceEventToEnumerator(
							sourceId,
							subtaskIndex,
							event,
							context.signal,
						);
						return;
					}
					await enumerator?.handleSourceEvent?.(
						subtaskIndex,
						structuredClone(event),
					);
				},
			});

			try {
				for (const subtaskIndex of localSubtasks) {
					const readerContextForSubtask = readerContext(subtaskIndex);
					const reader = await source.createReader(readerContextForSubtask);
					const target: {
						readonly reader: StreamSourceReader<T, SplitT, SourceEventT>;
						readonly context: SourceReaderContext<SourceEventT>;
						unregisterRemoteHandler?: () => void;
						unregisterControl?: () => void;
					} = { reader, context: readerContextForSubtask };
					readers.set(subtaskIndex, target);
					await reader.restoreState(
						(readSplitSourceCheckpoint(
							restoredStates[subtaskIndex],
							subtaskIndex,
						)?.readerState as readonly SplitT[] | undefined) ?? [],
						readerContextForSubtask,
					);
					if (context.sourceReaderControl) {
						target.unregisterControl =
							context.sourceReaderControl.registerReader(
								sourceId,
								subtaskIndex,
								async (splitsToPause, splitsToResume) => {
									if (!reader.pauseOrResumeSplits) {
										throw new Error(
											"Source reader must implement pauseOrResumeSplits for split watermark alignment",
										);
									}
									await reader.pauseOrResumeSplits(
										splitsToPause,
										splitsToResume,
									);
								},
							);
					}
					if (runtime && runtime.workerCount > 1 && runtime.workerIndex !== 0) {
						target.unregisterRemoteHandler =
							runtime.exchange.registerSourceReader(
								sourceId,
								subtaskIndex,
								async (action) => applySplitAction(reader, action),
							);
						await runtime.exchange.registerSourceReaderAtEnumerator(
							sourceId,
							subtaskIndex,
							runtime.workerId,
							context.signal,
						);
					}
				}
			} catch (error) {
				await closeReaders(readers.values());
				await Promise.resolve()
					.then(() => enumerator?.close?.(context))
					.catch(() => {});
				throw error;
			}

			let unregisterEnumerator: (() => void) | undefined;
			let unregisterReaderFinished: (() => void) | undefined;
			let releaseEnumeratorRequests!: () => void;
			const enumeratorStarted = new Promise<void>((resolve) => {
				releaseEnumeratorRequests = resolve;
			});
			const finishedSubtasks = new Set<number>();
			let enumeratorStartCompleted = false;
			let enumeratorClosed = false;
			const closeEnumeratorIfComplete = async () => {
				if (
					!enumerator ||
					enumeratorClosed ||
					!enumeratorStartCompleted ||
					finishedSubtasks.size < parallelism
				)
					return;
				enumeratorClosed = true;
				unregisterEnumerator?.();
				unregisterReaderFinished?.();
				await enumerator.close?.(context);
			};
			const markReaderFinished = async (subtaskIndex: number) => {
				validateSubtaskIndex(subtaskIndex, parallelism);
				finishedSubtasks.add(subtaskIndex);
				await closeEnumeratorIfComplete();
			};
			const reportReaderFinished = async (subtaskIndex: number) => {
				if (runtime && runtime.workerCount > 1 && runtime.workerIndex !== 0) {
					await runtime.exchange.reportSourceReaderFinished(
						sourceId,
						subtaskIndex,
					);
				} else {
					await markReaderFinished(subtaskIndex);
				}
			};
			try {
				if (enumerator) {
					const enumeratorContext: SplitEnumeratorContext<
						SplitT,
						SourceEventT
					> = {
						...context,
						parallelism,
						currentParallelism: () => parallelism,
						registeredReaders: () => new Map(registeredReaders),
						assignSplit: async (subtaskIndex, split) => {
							validateSubtaskIndex(subtaskIndex, parallelism);
							const target = readers.get(subtaskIndex);
							if (target) {
								await target.reader.addSplits([split]);
								return;
							}
							if (!runtime || runtime.workerCount < 2) {
								throw new Error(
									`Source reader ${subtaskIndex} is not available`,
								);
							}
							const targetWorker = workerIndexForSubtask(
								runtime,
								sourceId,
								subtaskIndex,
							);
							await runtime.exchange.assignSourceSplit(
								sourceId,
								targetWorker,
								subtaskIndex,
								{ kind: "assign", split },
								context.signal,
							);
						},
						signalNoMoreSplits: async (subtaskIndex) => {
							validateSubtaskIndex(subtaskIndex, parallelism);
							const target = readers.get(subtaskIndex);
							if (target) {
								await target.reader.notifyNoMoreSplits?.();
								return;
							}
							if (!runtime || runtime.workerCount < 2) {
								throw new Error(
									`Source reader ${subtaskIndex} is not available`,
								);
							}
							const targetWorker = workerIndexForSubtask(
								runtime,
								sourceId,
								subtaskIndex,
							);
							await runtime.exchange.assignSourceSplit(
								sourceId,
								targetWorker,
								subtaskIndex,
								{ kind: "no-more" },
								context.signal,
							);
						},
						sendEventToSourceReader: async (subtaskIndex, event) => {
							validateSubtaskIndex(subtaskIndex, parallelism);
							const target = readers.get(subtaskIndex);
							if (target) {
								await target.reader.handleSourceEvent?.(structuredClone(event));
								return;
							}
							if (!runtime || runtime.workerCount < 2) {
								throw new Error(
									`Source reader ${subtaskIndex} is not available`,
								);
							}
							const targetWorker = workerIndexForSubtask(
								runtime,
								sourceId,
								subtaskIndex,
							);
							await runtime.exchange.sendSourceEventToReader(
								sourceId,
								targetWorker,
								subtaskIndex,
								event,
								context.signal,
							);
						},
					};
					if (runtime && runtime.workerCount > 1) {
						unregisterEnumerator = runtime.exchange.registerSourceEnumerator(
							sourceId,
							async (subtaskIndex, action) => {
								await enumeratorStarted;
								if (action.kind === "reader-registered") {
									await registerReader(subtaskIndex, {
										subtaskIndex,
										workerId: action.workerId,
									});
								} else if (action.kind === "split-request") {
									if (!enumerator.handleSplitRequest) {
										throw new Error(
											"The source split enumerator cannot handle split requests",
										);
									}
									await enumerator.handleSplitRequest(
										subtaskIndex,
										action.requesterWorkerId,
									);
								} else if (action.kind === "reader-control") {
									if (!context.sourceReaderControl) {
										throw new Error(
											"Source reader control runtime is unavailable",
										);
									}
									await context.sourceReaderControl.pauseOrResumeSplits(
										sourceId,
										subtaskIndex,
										action.splitsToPause,
										action.splitsToResume,
										context.signal,
									);
								} else {
									await enumerator.handleSourceEvent?.(
										subtaskIndex,
										action.event as SourceEventT,
									);
								}
							},
						);
						unregisterReaderFinished =
							runtime.exchange.registerSourceReaderFinished(
								sourceId,
								async (subtaskIndex) => {
									await enumeratorStarted;
									await markReaderFinished(subtaskIndex);
								},
							);
					}
					await enumerator.start(enumeratorContext);
					enumeratorStartCompleted = true;
					releaseEnumeratorRequests();
					for (const subtaskIndex of readers.keys()) {
						await registerReader(subtaskIndex, {
							subtaskIndex,
							workerId: runtime?.workerId ?? "local",
						});
					}
					await closeEnumeratorIfComplete();
				}
				await Promise.all(
					[...readers.values()].map(({ reader, context: readerCtx }) =>
						reader.start?.(readerCtx),
					),
				);
			} catch (error) {
				releaseEnumeratorRequests();
				await closeReaders(readers.values());
				unregisterEnumerator?.();
				unregisterReaderFinished?.();
				await enumerator?.close?.(context);
				throw error;
			}

			return Array.from({ length: parallelism }, (_, subtaskIndex) => {
				const target = readers.get(subtaskIndex);
				if (!target) {
					return emptyCheckpointableSource<T>();
				}
				const { reader, context: readerCtx } = target;
				let readerClosed = false;
				const closeReader = async () => {
					if (readerClosed) return;
					readerClosed = true;
					try {
						target.unregisterRemoteHandler?.();
						target.unregisterControl?.();
						await reader.close?.(readerCtx);
					} finally {
						await reportReaderFinished(subtaskIndex);
					}
				};
				const sourceReaderSource: CheckpointableStreamSource<T> = {
					supportsRestore: true,
					checkpointMode: "request",
					openWithCheckpoints: async () => {
						let input: StreamInput<SourceReaderEvent<T>>;
						try {
							input = await reader.read(readerCtx);
						} catch (error) {
							await closeReader();
							throw error;
						}
						return (async function* () {
							for await (const event of toAsyncIterable(
								input as StreamInput<SplitSourceReaderEvent<T>>,
							)) {
								yield event.kind === "split-finished"
									? splitFinishedEvent(event)
									: event;
							}
						})();
					},
					snapshotState: async (_sourceContext, checkpointId) => {
						const readerState = await reader.snapshotState(
							readerCtx,
							checkpointId,
						);
						return {
							version: 1,
							readerState,
							...(subtaskIndex === 0 &&
								enumerator && {
									enumeratorState: await enumerator.snapshotState(
										context,
										checkpointId,
									),
								}),
						} satisfies SplitSourceCheckpoint;
					},
					...(reader.notifyCheckpointComplete !== undefined ||
					(subtaskIndex === 0 &&
						enumerator?.notifyCheckpointComplete !== undefined)
						? {
								notifyCheckpointComplete: async (checkpointId: bigint) => {
									await reader.notifyCheckpointComplete?.(checkpointId);
									if (subtaskIndex === 0) {
										await enumerator?.notifyCheckpointComplete?.(checkpointId);
									}
								},
							}
						: {}),
					...(reader.notifyCheckpointAborted !== undefined ||
					(subtaskIndex === 0 &&
						enumerator?.notifyCheckpointAborted !== undefined)
						? {
								notifyCheckpointAborted: async (checkpointId: bigint) => {
									await reader.notifyCheckpointAborted?.(checkpointId);
									if (subtaskIndex === 0) {
										await enumerator?.notifyCheckpointAborted?.(checkpointId);
									}
								},
							}
						: {}),
					close: () => closeReader(),
					restoreState: () => {},
				};
				return sourceReaderSource;
			});
		},
	};
	return adapted;
}

export function isSplitStreamSource<T>(
	source: unknown,
): source is SplitStreamSource<T, unknown, unknown, unknown> {
	return (
		typeof source === "object" &&
		source !== null &&
		typeof (source as Partial<SplitStreamSource<T, unknown, unknown, unknown>>)
			.createEnumerator === "function" &&
		typeof (source as Partial<SplitStreamSource<T, unknown, unknown, unknown>>)
			.createReader === "function"
	);
}

/** Redistribute split-reader snapshots round-robin and retain enumerator state. */
export function rescaleSplitSourceStates(
	oldParallelism: number,
	newParallelism: number,
	states: ReadonlyMap<number | undefined, unknown>,
): ReadonlyMap<number | undefined, unknown> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error("Split source rescaling requires state from every reader");
	}

	const snapshots = new Array<SplitSourceCheckpoint | undefined>(
		oldParallelism,
	);
	for (const [savedSubtaskIndex, value] of states) {
		const subtaskIndex =
			savedSubtaskIndex === undefined && oldParallelism === 1
				? 0
				: savedSubtaskIndex;
		if (subtaskIndex === undefined) {
			throw new RangeError(
				"Split source state has an invalid saved reader index",
			);
		}
		validateSubtaskIndex(subtaskIndex, oldParallelism);
		const snapshot = readSplitSourceCheckpoint(value, subtaskIndex);
		if (!snapshot) {
			throw new Error(`Split source state is missing reader ${subtaskIndex}`);
		}
		snapshots[subtaskIndex] = snapshot;
	}

	const splitPartitions = Array.from(
		{ length: newParallelism },
		() => [] as unknown[],
	);
	let splitIndex = 0;
	for (const snapshot of snapshots) {
		for (const split of snapshot!.readerState) {
			splitPartitions[splitIndex % newParallelism]!.push(
				cloneCheckpointState(split),
			);
			splitIndex += 1;
		}
	}

	const firstSnapshot = snapshots[0]!;
	const hasEnumeratorState = Object.prototype.hasOwnProperty.call(
		firstSnapshot,
		"enumeratorState",
	);
	return new Map(
		Array.from({ length: newParallelism }, (_, subtaskIndex) => [
			newParallelism === 1 ? undefined : subtaskIndex,
			{
				version: 1 as const,
				readerState: splitPartitions[subtaskIndex]!,
				...(subtaskIndex === 0 &&
					hasEnumeratorState && {
						enumeratorState: cloneCheckpointState(
							firstSnapshot.enumeratorState,
						),
					}),
			} satisfies SplitSourceCheckpoint,
		]),
	);
}

function readSplitSourceCheckpoint(
	value: unknown,
	subtaskIndex: number,
): SplitSourceCheckpoint | undefined {
	if (value === undefined) return undefined;
	if (
		!value ||
		typeof value !== "object" ||
		!("version" in value) ||
		value.version !== 1 ||
		!("readerState" in value) ||
		!Array.isArray(value.readerState) ||
		(subtaskIndex !== 0 && "enumeratorState" in value)
	) {
		throw new Error(`Invalid split source state for reader ${subtaskIndex}`);
	}
	return value as SplitSourceCheckpoint;
}

function validateSubtaskIndex(subtaskIndex: number, parallelism: number): void {
	if (
		!Number.isSafeInteger(subtaskIndex) ||
		subtaskIndex < 0 ||
		subtaskIndex >= parallelism
	) {
		throw new RangeError("Split assignment targets an invalid source reader");
	}
}

async function applySplitAction<T, SplitT, SourceEventT>(
	reader: StreamSourceReader<T, SplitT, SourceEventT>,
	action: WorkerSourceReaderAction,
): Promise<void> {
	if (action.kind === "assign") {
		await reader.addSplits([action.split as SplitT]);
	} else if (action.kind === "no-more") {
		await reader.notifyNoMoreSplits?.();
	} else if (action.kind === "pause-resume") {
		if (!reader.pauseOrResumeSplits) {
			throw new Error(
				"Source reader must implement pauseOrResumeSplits for split watermark alignment",
			);
		}
		await reader.pauseOrResumeSplits(
			action.splitsToPause,
			action.splitsToResume,
		);
	} else {
		await reader.handleSourceEvent?.(action.event as SourceEventT);
	}
}

function workerIndexForSubtask(
	runtime: WorkerRuntimeContext,
	sourceId: number,
	subtaskIndex: number,
): number {
	const task = runtime.schedule?.tasks.find(
		(candidate) =>
			candidate.kind === "operator" &&
			candidate.id === sourceId &&
			candidate.subtaskIndex === subtaskIndex,
	);
	if (!task) {
		throw new Error(
			`Source reader ${subtaskIndex} is absent from the worker schedule`,
		);
	}
	const workerIndex = runtime.schedule!.workerLoads.findIndex(
		({ workerId }) => workerId === task.workerId,
	);
	if (workerIndex < 0) {
		throw new Error(`Source reader ${subtaskIndex} has an unknown worker`);
	}
	return workerIndex;
}

async function closeReaders<T, SplitT, SourceEventT>(
	readers: Iterable<{
		readonly reader: StreamSourceReader<T, SplitT, SourceEventT>;
		readonly context: SourceReaderContext<SourceEventT>;
		readonly unregisterRemoteHandler?: () => void;
		readonly unregisterControl?: () => void;
	}>,
): Promise<void> {
	await Promise.allSettled(
		[...readers].map(
			async ({
				reader,
				context,
				unregisterRemoteHandler,
				unregisterControl,
			}) => {
				unregisterRemoteHandler?.();
				unregisterControl?.();
				await reader.close?.(context);
			},
		),
	);
}

function emptyCheckpointableSource<T>(): CheckpointableStreamSource<T> {
	return {
		supportsRestore: true,
		open: () => [],
		snapshotState: () => undefined,
		restoreState: () => {},
	};
}

/**
 * Reader event that announces a split finished: the reader emits no more
 * events for it, so watermark generation stops waiting for its progress.
 * Readers yield it from `read()` after the split's last event.
 */
export interface SourceSplitFinishedEvent {
	readonly kind: "split-finished";
	readonly splitId: string;
}

/** Events a split source reader may emit from `read()`. */
export type SplitSourceReaderEvent<T> =
	| SourceReaderEvent<T>
	| SourceSplitFinishedEvent;

/** Carry a finished split through the source as a split status event. */
function splitFinishedEvent<T>(
	event: SourceSplitFinishedEvent,
): SourceReaderEvent<T> {
	if (typeof event.splitId !== "string" || event.splitId.length === 0) {
		throw new TypeError("Finished source split IDs must be non-empty strings");
	}
	return {
		kind: "watermark-status",
		status: SOURCE_SPLIT_FINISHED_STATUS as "idle",
		splitId: event.splitId,
	};
}

function toAsyncIterable<T>(
	input: Iterable<T> | AsyncIterable<T>,
): AsyncIterable<T> {
	if (Symbol.asyncIterator in Object(input)) {
		return input as AsyncIterable<T>;
	}
	return (async function* () {
		yield* input as Iterable<T>;
	})();
}
