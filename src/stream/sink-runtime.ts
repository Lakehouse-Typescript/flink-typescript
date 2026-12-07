import {
	cloneCheckpointState,
	mergeCheckpointStates,
} from "./checkpoint-storage.js";
import type { StreamSinkRegistration } from "./graph.js";
import type {
	SinkContext,
	SinkWriterContext,
	StreamCheckpointBarrier,
	StreamElement,
	StreamRecord,
	StreamSink,
	StreamSinkFactory,
} from "./types.js";
import { isPromiseLike } from "./types.js";
import {
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	readStreamIteratorNext,
} from "./async-iterable.js";
import type { StreamFastNextIterator } from "./async-iterable.js";
import { createOperatorInputMetrics, subtaskMetricGroup } from "./metrics.js";
import type { OperatorInputMetrics } from "./metrics.js";
import { workerSubtaskIndices } from "./local-exchange.js";

const parallelSinkStateMarker = "flink-typescript.parallel-sink-state.v1";

interface ParallelSinkState {
	readonly marker: typeof parallelSinkStateMarker;
	readonly parallelism: number;
	readonly writers: ReadonlyMap<number, unknown>;
}

interface WriterGroup<T, TResult> {
	readonly parallelism: number;
	readonly writerSubtaskIndices: readonly number[];
	readonly writers: readonly StreamSink<T, TResult>[];
	readonly contexts: readonly SinkWriterContext[];
}

interface PendingBarrierAck {
	readonly entries: Map<
		number,
		{
			readonly barrier: StreamCheckpointBarrier;
			readonly committable: unknown;
		}
	>;
	readonly promise: Promise<void>;
	readonly resolve: () => void;
	readonly reject: (error: unknown) => void;
}

interface ParallelCheckpointAcknowledger {
	acknowledge(
		writerIndex: number,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
	): Promise<void>;
	fail(error: unknown): void;
	close(): void;
}

export function createSinkRegistration<T, TResult>(
	id: number,
	nodeId: number,
	sinkOrFactory: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
	name: string,
	inputPartitioner?: StreamSinkRegistration["inputPartitioner"],
): StreamSinkRegistration {
	const factory = isStreamSinkFactory(sinkOrFactory)
		? sinkOrFactory
		: undefined;
	const singleSink = factory
		? undefined
		: (sinkOrFactory as StreamSink<T, TResult>);
	const sinkName = name;
	const stateKey = sinkOrFactory.stateKey ?? name;
	const parallelismSetting = { value: 1 };
	const writerGroups = new Map<string, WriterGroup<T, TResult>>();
	const groupKey = (context: SinkContext) => context.executionId;
	const groupFor = (context: SinkContext): WriterGroup<T, TResult> => {
		const group = writerGroups.get(groupKey(context));
		if (!group) {
			throw new Error(`Sink ${sinkName} has no initialized writer group`);
		}
		return group;
	};

	const registration: StreamSinkRegistration = {
		id,
		nodeId,
		name: sinkName,
		stateKey,
		get parallelism() {
			return parallelismSetting.value;
		},
		supportsParallelism: factory !== undefined,
		...(inputPartitioner && { inputPartitioner }),
		...(inputPartitioner && { inputPartitioning: inputPartitioner.kind }),
		...(factory && {
			mergeCheckpointState: mergeParallelSinkCheckpointStates,
		}),
		setParallelism(parallelism) {
			if (!factory && parallelism !== 1) {
				throw new Error(
					`Sink ${sinkName} requires a writer factory for parallelism above one`,
				);
			}
			parallelismSetting.value = parallelism;
		},
		initialize: async (context) => {
			if (!factory) return;
			const saved = readParallelSinkState(
				context.restoredState.get(stateKey),
				parallelismSetting.value,
			);
			if (saved.parallelism !== parallelismSetting.value) {
				throw new Error(
					`Sink ${sinkName} state uses parallelism ${saved.parallelism}; ` +
						`this graph uses ${parallelismSetting.value}`,
				);
			}
			const writerSubtaskIndices = workerSubtaskIndices(
				context.workerRuntime,
				"sink",
				id,
				parallelismSetting.value,
			);
			const contexts = writerSubtaskIndices.map((writerIndex) =>
				writerContext(
					context,
					sinkName,
					stateKey,
					writerIndex,
					saved.writers.get(writerIndex),
				),
			);
			const writers: StreamSink<T, TResult>[] = [];
			try {
				for (const writerContext of contexts) {
					const writer = await factory.createWriter(writerContext);
					if (!writer || typeof writer.write !== "function") {
						throw new TypeError(`Sink ${sinkName} created an invalid writer`);
					}
					writers.push(writer);
				}
			} catch (error) {
				await closeWriters(writers, contexts.slice(0, writers.length));
				throw error;
			}
			writerGroups.set(groupKey(context), {
				parallelism: parallelismSetting.value,
				writerSubtaskIndices,
				writers,
				contexts,
			});
		},
		open: async (context) => {
			const group = factory
				? groupFor(context)
				: {
						parallelism: 1,
						writerSubtaskIndices: [0],
						writers: [singleSink!],
						contexts: [context],
					};
			for (const [index, writer] of group.writers.entries()) {
				const writerContext = group.contexts[index]!;
				await writer.open?.(writerContext);
			}
		},
		...(factory || singleSink?.restoreState
			? {
					restoreState: async (context: SinkContext) => {
						if (!factory) return singleSink?.restoreState?.(context);
						const group = groupFor(context);
						const states = new Map(
							readParallelSinkState(
								context.restoredState.get(stateKey),
								parallelismSetting.value,
							).writers,
						);
						for (const [writerIndex, writer] of group.writers.entries()) {
							const writerSubtaskIndex =
								group.writerSubtaskIndices[writerIndex]!;
							const writerContext = group.contexts[writerIndex]!;
							const restored = await writer.restoreState?.(
								withPendingCheckpointCommit(context, writerContext),
							);
							if (restored !== undefined) {
								states.set(writerSubtaskIndex, cloneCheckpointState(restored));
							}
							updateWriterContextState(
								writerContext,
								stateKey,
								states.get(writerSubtaskIndex),
							);
						}
						return encodeParallelSinkState(parallelismSetting.value, states);
					},
				}
			: {}),
		...(factory?.rescaleState && {
			rescaleState: async (
				oldParallelism: number,
				newParallelism: number,
				state: unknown,
				context: SinkContext,
			) => {
				const saved = readParallelSinkState(state, oldParallelism);
				const states =
					saved.writers.size === 0
						? new Map<number, unknown>()
						: await factory.rescaleState!(
								saved.parallelism,
								newParallelism,
								saved.writers,
								context,
							);
				validateWriterStates(states, newParallelism, sinkName);
				return encodeParallelSinkState(newParallelism, states);
			},
		}),
		...(factory || singleSink?.commitCheckpoint
			? {
					commitCheckpoint: async (
						barrier: StreamCheckpointBarrier,
						committable: unknown,
						context: SinkContext,
					) => {
						if (!factory) {
							return singleSink?.commitCheckpoint?.(
								barrier,
								committable,
								context,
							);
						}
						const group = groupFor(context);
						const committables = readWriterCommittables(
							committable,
							parallelismSetting.value,
							sinkName,
						);
						const states = new Map<number, unknown>();
						for (const [writerIndex, writer] of group.writers.entries()) {
							const writerSubtaskIndex =
								group.writerSubtaskIndices[writerIndex]!;
							if (!committables.has(writerSubtaskIndex)) {
								throw new Error(
									`Sink ${sinkName} is missing writer ${writerSubtaskIndex} committable`,
								);
							}
							const writerContext = group.contexts[writerIndex]!;
							const nextState = await writer.commitCheckpoint?.(
								barrier,
								committables.get(writerSubtaskIndex),
								withPendingCheckpointCommit(context, writerContext),
							);
							const state =
								nextState === undefined
									? writerContext.restoredState.get(stateKey)
									: nextState;
							if (state !== undefined) {
								states.set(writerSubtaskIndex, cloneCheckpointState(state));
								updateWriterContextState(writerContext, stateKey, state);
							}
						}
						return encodeParallelSinkState(parallelismSetting.value, states);
					},
				}
			: {}),
		close: async (context) => {
			if (!factory) {
				await singleSink?.close?.(context);
				return;
			}
			const group = writerGroups.get(groupKey(context));
			if (!group) return;
			writerGroups.delete(groupKey(context));
			await closeWriters(group.writers, group.contexts);
		},
		write: (elements, context) =>
			factory
				? writeParallelSink(
						groupFor(context),
						[elements as AsyncIterable<StreamElement<T>>],
						context,
						stateKey,
						sinkName,
					)
				: singleSink!.write(
						recordsWithMetrics(
							elements as AsyncIterable<StreamElement<T>>,
							createOperatorInputMetrics(context.getMetricGroup()),
							async (barrier) => {
								const committable = await singleSink!.prepareCheckpoint?.(
									barrier,
									context,
								);
								if (!context.acknowledgeCheckpoint) {
									throw new Error(
										"Checkpoint barrier received without a coordinator",
									);
								}
								await context.acknowledgeCheckpoint(barrier, committable);
							},
						),
						context,
					),
		...(factory && {
			writeParallel: (inputs, context) =>
				writeParallelSink(
					groupFor(context),
					inputs as readonly AsyncIterable<StreamElement<T>>[],
					context,
					stateKey,
					sinkName,
				),
		}),
	};
	return registration;
}

async function writeParallelSink<T, TResult>(
	group: WriterGroup<T, TResult>,
	inputs: readonly AsyncIterable<StreamElement<T>>[],
	context: SinkContext,
	stateKey: string,
	sinkName: string,
): Promise<unknown> {
	if (inputs.length !== group.parallelism) {
		throw new Error(
			`Sink ${sinkName} received ${inputs.length} inputs for ` +
				`${group.parallelism} subtasks`,
		);
	}
	const acknowledger = parallelCheckpointAcknowledger(
		group.writers.length,
		context,
	);
	const writes = group.writers.map((writer, writerIndex) => {
		const writerSubtaskIndex = group.writerSubtaskIndices[writerIndex]!;
		const input = inputs[writerSubtaskIndex];
		if (!input) {
			throw new Error(
				`Sink ${sinkName} is missing writer ${writerSubtaskIndex}`,
			);
		}
		const writerContext = group.contexts[writerIndex]!;
		const records = recordsWithMetrics(
			input,
			createOperatorInputMetrics(writerContext.getMetricGroup()),
			async (barrier) => {
				const committable = await writer.prepareCheckpoint?.(
					barrier,
					writerContext,
				);
				await acknowledger.acknowledge(
					writerSubtaskIndex,
					barrier,
					committable,
				);
			},
		);
		return Promise.resolve().then(() => writer.write(records, writerContext));
	});
	for (const write of writes) {
		write.catch((error: unknown) => acknowledger.fail(error));
	}
	try {
		const results = await Promise.all(writes);
		return results.length === 1 ? results[0] : results;
	} finally {
		acknowledger.close();
		for (const writerContext of group.contexts) {
			updateWriterContextState(
				writerContext,
				stateKey,
				writerContext.restoredState.get(stateKey),
			);
		}
	}
}

function recordsWithMetrics<T>(
	input: AsyncIterable<StreamElement<T>>,
	metrics: OperatorInputMetrics,
	onCheckpoint: (barrier: StreamCheckpointBarrier) => Promise<void>,
): AsyncIterable<StreamRecord<T>> {
	return {
		[Symbol.asyncIterator]() {
			const iterator = input[Symbol.asyncIterator]();
			const fastNext = (iterator as StreamFastNextIterator<StreamElement<T>>)[
				STREAM_FAST_NEXT
			];
			const fastNextRecordsOnly =
				(iterator as StreamFastNextIterator<StreamElement<T>>)[
					STREAM_FAST_NEXT_RECORDS_ONLY
				] === true;
			const recordInput = metrics.recordInput;
			const recordRecordInput = metrics.recordRecordInput;
			let prefetchedElement: StreamElement<T> | undefined;
			let hasPrefetchedElement = false;
			const done = (): IteratorResult<StreamRecord<T>> => ({
				value: undefined,
				done: true,
			});
			const process = (
				initial: IteratorResult<StreamElement<T>>,
			):
				| IteratorResult<StreamRecord<T>>
				| Promise<IteratorResult<StreamRecord<T>>> => {
				let result = initial;
				while (true) {
					if (result.done) return done();
					const element = result.value;
					const elementKind = (
						element as StreamElement<T> & {
							readonly kind?: unknown;
						}
					).kind;
					if (elementKind !== undefined) {
						recordInput(element);
						switch (elementKind) {
							case "checkpoint":
								return onCheckpoint(element as StreamCheckpointBarrier).then(
									() => next(),
								);
							case "watermark":
							case "watermark-status":
							case "side-output":
								break;
							default:
								return { value: element as StreamRecord<T>, done: false };
						}
					} else {
						recordRecordInput();
						return { value: element as StreamRecord<T>, done: false };
					}
					const nextResult = readStreamIteratorNext(iterator);
					if (isPromiseLike(nextResult)) {
						return Promise.resolve(nextResult).then(process);
					}
					result = nextResult;
				}
			};
			const next = ():
				| IteratorResult<StreamRecord<T>>
				| Promise<IteratorResult<StreamRecord<T>>> => {
				const result = hasPrefetchedElement
					? (() => {
							hasPrefetchedElement = false;
							return { value: prefetchedElement!, done: false };
						})()
					: readStreamIteratorNext(iterator);
				return isPromiseLike(result)
					? Promise.resolve(result).then(process)
					: process(result);
			};
			return {
				next: next as AsyncIterator<StreamRecord<T>>["next"],
				[STREAM_FAST_NEXT]() {
					if (!fastNext || hasPrefetchedElement) return undefined;
					const element = fastNext();
					if (element === undefined || element === STREAM_FAST_NEXT_DONE)
						return element;
					if (fastNextRecordsOnly) {
						recordRecordInput();
						return element as StreamRecord<T>;
					}
					if ("kind" in element) {
						prefetchedElement = element;
						hasPrefetchedElement = true;
						return undefined;
					}
					recordRecordInput();
					return element;
				},
				async return(): Promise<IteratorResult<StreamRecord<T>>> {
					await iterator.return?.();
					return done();
				},
			};
		},
	};
}

function parallelCheckpointAcknowledger(
	writerCount: number,
	context: SinkContext,
): ParallelCheckpointAcknowledger {
	const pending = new Map<bigint, PendingBarrierAck>();
	let closed = false;
	const fail = (error: unknown) => {
		for (const barrier of pending.values()) barrier.reject(error);
		pending.clear();
	};
	const onAbort = () => fail(context.signal.reason);
	context.signal.addEventListener("abort", onAbort, { once: true });

	return {
		async acknowledge(writerIndex, barrier, committable) {
			if (closed) throw new Error("Sink checkpoint acknowledger is closed");
			let checkpoint = pending.get(barrier.checkpointId);
			if (!checkpoint) {
				let resolve!: () => void;
				let reject!: (error: unknown) => void;
				const promise = new Promise<void>((done, failPromise) => {
					resolve = done;
					reject = failPromise;
				});
				promise.catch(() => {});
				checkpoint = { entries: new Map(), promise, resolve, reject };
				pending.set(barrier.checkpointId, checkpoint);
			}
			checkpoint.entries.set(writerIndex, { barrier, committable });
			if (checkpoint.entries.size === writerCount) {
				const entries = [...checkpoint.entries.entries()];
				const mergedBarrier: StreamCheckpointBarrier = {
					kind: "checkpoint",
					checkpointId: barrier.checkpointId,
					states: mergeCheckpointStates(
						...entries.map(([, entry]) => entry.barrier.states),
					),
				};
				const writerCommittables = new Map(
					entries.map(([index, entry]) => [index, entry.committable]),
				);
				if (!context.acknowledgeCheckpoint) {
					const error = new Error(
						"Checkpoint barrier received without a coordinator",
					);
					checkpoint.reject(error);
					pending.delete(barrier.checkpointId);
				} else {
					const active = checkpoint;
					void context
						.acknowledgeCheckpoint(mergedBarrier, {
							writers: writerCommittables,
						})
						.then(active.resolve, active.reject)
						.finally(() => {
							pending.delete(barrier.checkpointId);
						});
				}
			}
			return checkpoint.promise;
		},
		fail,
		close() {
			closed = true;
			context.signal.removeEventListener("abort", onAbort);
			fail(new Error("Sink checkpoint acknowledger closed before completion"));
		},
	};
}

function isStreamSinkFactory<T, TResult>(
	sink: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
): sink is StreamSinkFactory<T, TResult> {
	return (
		typeof (sink as Partial<StreamSinkFactory<T, TResult>>).createWriter ===
		"function"
	);
}

function writerContext(
	context: SinkContext,
	sinkName: string,
	stateKey: string,
	writerIndex: number,
	state: unknown,
): SinkWriterContext {
	const restoredState = new Map(context.restoredState);
	if (state === undefined) restoredState.delete(stateKey);
	else restoredState.set(stateKey, cloneCheckpointState(state));
	return {
		...context,
		sinkName,
		subtaskIndex: writerIndex,
		restoredState,
		metricGroup: subtaskMetricGroup(context.metricGroup, writerIndex),
		getMetricGroup: () => subtaskMetricGroup(context.metricGroup, writerIndex),
	};
}

function updateWriterContextState(
	context: SinkContext,
	stateKey: string,
	state: unknown,
): void {
	const restoredState = context.restoredState as Map<string, unknown>;
	if (state === undefined) restoredState.delete(stateKey);
	else restoredState.set(stateKey, cloneCheckpointState(state));
}

function withPendingCheckpointCommit(
	context: SinkContext,
	writerContext: SinkContext,
): SinkContext {
	return context.hasPendingCheckpointCommit === undefined
		? writerContext
		: {
				...writerContext,
				hasPendingCheckpointCommit: context.hasPendingCheckpointCommit,
			};
}

function closeWriters<T, TResult>(
	writers: readonly StreamSink<T, TResult>[],
	contexts: readonly SinkContext[],
): Promise<void> {
	return (async () => {
		let firstFailure: unknown;
		let failed = false;
		for (const [index, writer] of writers.entries()) {
			const context = contexts[index]!;
			try {
				await writer.close?.(context);
			} catch (error) {
				if (!failed) {
					failed = true;
					firstFailure = error;
				}
			}
		}
		if (failed) throw firstFailure;
	})();
}

function encodeParallelSinkState(
	parallelism: number,
	writers: ReadonlyMap<number, unknown>,
): ParallelSinkState {
	validateWriterStates(writers, parallelism, "parallel sink");
	return {
		marker: parallelSinkStateMarker,
		parallelism,
		writers: new Map(
			[...writers].map(([index, state]) => [
				index,
				cloneCheckpointState(state),
			]),
		),
	};
}

function readParallelSinkState(
	value: unknown,
	defaultParallelism: number,
): {
	readonly parallelism: number;
	readonly writers: ReadonlyMap<number, unknown>;
} {
	if (value === undefined) {
		return { parallelism: defaultParallelism, writers: new Map() };
	}
	if (
		value &&
		typeof value === "object" &&
		(value as Partial<ParallelSinkState>).marker === parallelSinkStateMarker
	) {
		const snapshot = value as Partial<ParallelSinkState>;
		if (
			!Number.isSafeInteger(snapshot.parallelism) ||
			snapshot.parallelism! < 1 ||
			!(snapshot.writers instanceof Map)
		) {
			throw new Error("Invalid parallel sink writer state");
		}
		validateWriterStates(
			snapshot.writers,
			snapshot.parallelism!,
			"parallel sink",
		);
		return { parallelism: snapshot.parallelism!, writers: snapshot.writers };
	}
	return { parallelism: 1, writers: new Map([[0, value]]) };
}

export function parallelSinkStateParallelism(
	value: unknown,
): number | undefined {
	return value === undefined
		? undefined
		: readParallelSinkState(value, 1).parallelism;
}

export function mergeParallelSinkCheckpointStates(
	previous: unknown,
	next: unknown,
): unknown {
	const left = readParallelSinkState(previous, 1);
	const right = readParallelSinkState(next, left.parallelism);
	if (left.parallelism !== right.parallelism) {
		throw new Error(
			"Parallel sink checkpoint states have different parallelism",
		);
	}
	const writers = new Map(left.writers);
	for (const [writerIndex, state] of right.writers) {
		if (writers.has(writerIndex)) {
			throw new Error(
				`Parallel sink writer ${writerIndex} was committed by multiple workers`,
			);
		}
		writers.set(writerIndex, cloneCheckpointState(state));
	}
	return encodeParallelSinkState(left.parallelism, writers);
}

function validateWriterStates(
	states: ReadonlyMap<number, unknown>,
	parallelism: number,
	sinkName: string,
): void {
	for (const index of states.keys()) {
		if (!Number.isSafeInteger(index) || index < 0 || index >= parallelism) {
			throw new Error(
				`Sink ${sinkName} returned invalid writer state index ${index}`,
			);
		}
	}
}

function readWriterCommittables(
	value: unknown,
	parallelism: number,
	sinkName: string,
): ReadonlyMap<number, unknown> {
	if (!value || typeof value !== "object") {
		throw new Error(
			`Sink ${sinkName} has invalid parallel checkpoint committables`,
		);
	}
	const writers = (value as { readonly writers?: unknown }).writers;
	if (!(writers instanceof Map) || writers.size === 0) {
		throw new Error(
			`Sink ${sinkName} has invalid parallel checkpoint committables`,
		);
	}
	for (const index of writers.keys()) {
		if (!Number.isSafeInteger(index) || index < 0 || index >= parallelism) {
			throw new Error(
				`Sink ${sinkName} has invalid writer ${index} committable`,
			);
		}
	}
	return writers as ReadonlyMap<number, unknown>;
}
