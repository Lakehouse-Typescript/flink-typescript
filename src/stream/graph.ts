import {
	asMaybeAsyncIterable,
	markAbortSafe,
	mergeStreamElements,
	STREAM_FAST_NEXT_ABORT_NEUTRAL,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_CHECKS_ABORT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_NO_FALLBACK,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	STREAM_FAST_NEXT_READERS,
	readStreamIteratorNext,
} from "./async-iterable.js";
import type {
	StreamFastNextIterator,
	StreamFastNextReaderSet,
} from "./async-iterable.js";
import { AsyncBroadcast } from "./async-broadcast.js";
import { isPromiseLike } from "./types.js";
import {
	checkpointStateKey,
	cloneCheckpointState,
} from "./checkpoint-storage.js";
import {
	CheckpointTriggerCoordinator,
	checkpointTriggersFromContext,
} from "./checkpoint-triggers.js";
import type { CheckpointTriggerReader } from "./checkpoint-triggers.js";
import type {
	CheckpointableStreamSource,
	MaybePromise,
	ParallelCheckpointableStreamSource,
	SinkContext,
	StreamCheckpointBarrier,
	StreamElement,
	StreamInput,
	StreamSourceEvent,
	StreamRecord,
	SourceContext,
	StreamSink,
	StreamSinkFactory,
	StreamSource,
} from "./types.js";
import {
	isSplitStreamSource,
	toParallelCheckpointableSource,
} from "./source-api.js";
import {
	keyedShuffle,
	partitionStream,
	roundRobinShuffle,
	validateParallelism,
	workerBroadcast,
	workerKeyedShuffle,
	workerPartition,
	workerSubtaskIndices,
	withProducerSubtask,
	defaultMaxParallelism,
	validateKeyGroupParallelism,
	validateMaxParallelism,
} from "./local-exchange.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import type { StreamEdgePartitioner } from "./local-exchange.js";
import { createSinkRegistration } from "./sink-runtime.js";
import {
	createOperatorIoMetrics,
	observeOperatorInput,
	observeOperatorOutput,
	operatorMetricGroup,
	subtaskMetricGroup,
} from "./metrics.js";
import type { OperatorIoMetrics } from "./metrics.js";
import type { WatermarkAlignmentConfig } from "./watermarks.js";

export type StreamNodeFactory = (
	inputs: readonly AsyncIterable<StreamElement<unknown>>[],
	context: SourceContext,
) => AsyncIterable<StreamElement<unknown>>;

export type StreamNodeStateRescaler = (
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
	context: SourceContext,
	oldMaxParallelism?: number,
	newMaxParallelism?: number,
	oldKeyGroupHashAlgorithm?: KeyGroupHashAlgorithm,
	newKeyGroupHashAlgorithm?: KeyGroupHashAlgorithm,
) => MaybePromise<ReadonlyMap<number | undefined, unknown>>;

export type StreamInputPartitioning =
	| StreamEdgePartitioner["kind"]
	| "broadcast"
	| "keyed";

export type StreamSideOutputMode = "drop" | "emit" | "accept";

export interface StreamNode {
	readonly id: number;
	readonly name: string;
	uid: string;
	uidIsExplicit: boolean;
	readonly stateKind: "source" | "operator";
	readonly parallelism: number;
	readonly maxParallelism?: number;
	readonly maxParallelismExplicit?: boolean;
	readonly keyedStateful?: boolean;
	readonly parallelizable: boolean;
	readonly coordinatorPlacement?: "worker-zero";
	readonly inputPartitioning?: StreamInputPartitioning;
	readonly inputPartitionings?: readonly (
		| StreamInputPartitioning
		| undefined
	)[];
	readonly rescaleState?: StreamNodeStateRescaler;
	readonly watermarkAlignment?: WatermarkAlignmentConfig;
	readonly parents: readonly number[];
	readonly processElement?: (
		element: StreamElement<unknown>,
		context: SourceContext,
	) => MaybePromise<StreamElement<unknown> | undefined>;
	readonly processElementInPlace?: (
		element: StreamRecord<unknown>,
		context: SourceContext,
	) => MaybePromise<void>;
	readonly processElementInPlaceSync?: boolean;
	readonly sideOutputMode?: StreamSideOutputMode;
	readonly create: StreamNodeFactory;
}

export interface StreamSinkRegistration {
	readonly id: number;
	readonly nodeId: number;
	readonly name: string;
	readonly stateKey: string;
	readonly parallelism: number;
	readonly supportsParallelism: boolean;
	readonly inputPartitioner?: StreamEdgePartitioner;
	readonly inputPartitioning?: StreamEdgePartitioner["kind"];
	setParallelism(parallelism: number): void;
	initialize?(context: SinkContext): Promise<void>;
	open?(context: SinkContext): Promise<void>;
	close?(context: SinkContext): Promise<void>;
	readonly restoreState?: (context: SinkContext) => Promise<unknown>;
	readonly rescaleState?: (
		oldParallelism: number,
		newParallelism: number,
		state: unknown,
		context: SinkContext,
	) => Promise<unknown>;
	readonly mergeCheckpointState?: (previous: unknown, next: unknown) => unknown;
	readonly commitCheckpoint?: (
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		context: SinkContext,
	) => Promise<unknown>;
	readonly write: (
		elements: AsyncIterable<StreamElement<unknown>>,
		context: SinkContext,
	) => Promise<unknown>;
	readonly writeParallel?: (
		inputs: readonly AsyncIterable<StreamElement<unknown>>[],
		context: SinkContext,
	) => Promise<unknown>;
}

export interface ExecutionPlanNode {
	readonly id: number;
	readonly name: string;
	readonly uid: string;
	readonly parallelism: number;
	readonly maxParallelism?: number;
	readonly inputs: readonly number[];
	readonly coordinatorPlacement?: "worker-zero";
	readonly inputPartitioning?: StreamInputPartitioning;
	readonly inputPartitionings?: readonly (
		| StreamInputPartitioning
		| undefined
	)[];
}

export type StreamInputDistribution =
	| {
			readonly kind: "partition";
			readonly partitioner?: StreamEdgePartitioner;
	  }
	| { readonly kind: "broadcast" }
	| {
			readonly kind: "keyed";
			readonly keySelector: (value: unknown) => MaybePromise<unknown>;
	  };

export interface StreamExecutionPlan {
	readonly nodes: readonly ExecutionPlanNode[];
	readonly sinks: readonly {
		readonly id: number;
		readonly name: string;
		readonly input: number;
		readonly parallelism: number;
		readonly inputPartitioning?: StreamEdgePartitioner["kind"];
	}[];
}

export class StreamGraphBuilder {
	private nextNodeId = 1;
	private nextSinkId = 1;
	private readonly nodes: StreamNode[] = [];
	private readonly sinks: StreamSinkRegistration[] = [];
	private readonly parallelismByNode = new Map<
		number,
		{
			value: number;
			maxParallelism: number;
			maxParallelismExplicit: boolean;
		}
	>();
	private readonly keyedStateByNode = new Map<number, { value: boolean }>();

	addSource<T>(name: string, source: StreamSource<T>): number {
		const id = this.nextNodeId++;
		const splitSource = isSplitStreamSource<T>(source);
		const parallelSource =
			splitSource || isParallelCheckpointableStreamSource(source);
		const parallelCheckpointableSource = splitSource
			? toParallelCheckpointableSource(source)
			: (source as ParallelCheckpointableStreamSource<T>);
		const rescaleSubtaskStates = parallelSource
			? parallelCheckpointableSource.rescaleSubtaskStates
			: undefined;
		const nodeParallelism = {
			value: 1,
			maxParallelism: defaultMaxParallelism(1),
			maxParallelismExplicit: false,
		};
		const node: StreamNode = {
			id,
			name,
			uid: defaultOperatorUid(id),
			uidIsExplicit: false,
			stateKind: "source",
			get parallelism() {
				return nodeParallelism.value;
			},
			get maxParallelism() {
				return nodeParallelism.maxParallelism;
			},
			get maxParallelismExplicit() {
				return nodeParallelism.maxParallelismExplicit;
			},
			parallelizable: parallelSource,
			...(splitSource && { coordinatorPlacement: "worker-zero" as const }),
			...(rescaleSubtaskStates && {
				rescaleState: (states, oldParallelism, newParallelism, context) =>
					rescaleSubtaskStates.call(
						source,
						oldParallelism,
						newParallelism,
						states,
						context,
					),
			}),
			parents: [],
			create: (_inputs, context) => {
				const operatorContext = withOperatorMetricGroup(
					context,
					id,
					name,
					undefined,
					nodeParallelism.value,
				);
				const localSubtasks = workerSubtaskIndices(
					operatorContext.workerRuntime,
					"operator",
					id,
					nodeParallelism.value,
				);
				const trackProducerSubtask = this.sourceNeedsProducerSubtask(id);
				if (
					operatorContext.workerRuntime?.schedule &&
					localSubtasks.length === 0
				) {
					return mergeStreamElements([]);
				}
				const useDistributedReaders =
					(operatorContext.workerRuntime?.workerCount ?? 1) > 1;
				if (
					(!parallelSource || !splitSource) &&
					nodeParallelism.value === 1 &&
					!useDistributedReaders &&
					!operatorContext.restoredState.has(
						checkpointStateKey("source", id, 0),
					)
				) {
					const sourceContext = withSubtaskMetricGroup(
						operatorContext,
						operatorContext.subtaskIndex,
					);
					const metrics = createOperatorIoMetrics(
						sourceContext.metricGroup!,
						0,
					);
					let abortSafe = false;
					const output = this.readSource(
						id,
						source,
						sourceContext,
						metrics,
						(safe) => (abortSafe = safe),
					);
					return withProducerSubtask(
						markAbortSafe(output, () => abortSafe),
						id,
						1,
						0,
					);
				}
				return this.readParallelSource(
					id,
					parallelCheckpointableSource,
					nodeParallelism.value,
					operatorContext,
					localSubtasks,
					trackProducerSubtask,
				);
			},
		};
		this.nodes.push(node);
		this.parallelismByNode.set(id, nodeParallelism);
		return id;
	}

	addTransform<T, U>(
		inputId: number,
		name: string,
		transform: (
			input: AsyncIterable<StreamElement<T>>,
			context: SourceContext,
		) => AsyncIterable<StreamElement<U>>,
		parallelism = 1,
		parallelizable = false,
		rescaleState?: StreamNodeStateRescaler,
		inputPartitioner?: StreamEdgePartitioner,
		manualIoMetrics = false,
		watermarkAlignment?: WatermarkAlignmentConfig,
		processElement?: (
			element: StreamElement<T>,
			context: SourceContext,
		) => MaybePromise<StreamElement<U> | undefined>,
		processElementInPlace?: (
			element: StreamRecord<T>,
			context: SourceContext,
		) => MaybePromise<void>,
		processElementInPlaceSync = false,
		sideOutputMode: StreamSideOutputMode = "drop",
	): number {
		validateParallelism(parallelism);
		const id = this.nextNodeId++;
		const nodeParallelism = {
			value: parallelism,
			maxParallelism: defaultMaxParallelism(parallelism),
			maxParallelismExplicit: false,
		};
		const keyedState = { value: false };
		const node: StreamNode = {
			id,
			name,
			uid: defaultOperatorUid(id),
			uidIsExplicit: false,
			stateKind: "operator",
			get parallelism() {
				return nodeParallelism.value;
			},
			get maxParallelism() {
				return nodeParallelism.maxParallelism;
			},
			get maxParallelismExplicit() {
				return nodeParallelism.maxParallelismExplicit;
			},
			get keyedStateful() {
				return keyedState.value;
			},
			parallelizable,
			...(watermarkAlignment && { watermarkAlignment }),
			...(inputPartitioner && { inputPartitioning: inputPartitioner.kind }),
			...(rescaleState && { rescaleState }),
			parents: [inputId],
			...(processElement && {
				processElement: (
					element: StreamElement<unknown>,
					context: SourceContext,
				) =>
					processElement(element as StreamElement<T>, context) as MaybePromise<
						StreamElement<unknown> | undefined
					>,
			}),
			...(processElementInPlace && {
				processElementInPlace: (
					element: StreamRecord<unknown>,
					context: SourceContext,
				) => processElementInPlace(element as StreamRecord<T>, context),
			}),
			...(processElementInPlace &&
				processElementInPlaceSync && {
					processElementInPlaceSync: true,
				}),
			sideOutputMode,
			create: (inputs, context) => {
				const operatorContext = withOperatorMetricGroup(
					context,
					id,
					name,
					nodeParallelism.maxParallelism,
					nodeParallelism.value,
				);
				const input = inputs[0];
				if (!input) {
					throw new Error(`Operator ${name} has no input stream`);
				}
				let typedInput = input as AsyncIterable<StreamElement<T>>;
				const parentParallelism = this.nodes.find(
					(candidate) => candidate.id === inputId,
				)!.parallelism;
				const defaultPartitioner =
					parentParallelism === nodeParallelism.value
						? ({ kind: "forward" } as const)
						: ({ kind: "rebalance" } as const);
				const workerRuntime = operatorContext.workerRuntime;
				const distributed = (workerRuntime?.workerCount ?? 1) > 1;
				const localSubtasks = workerSubtaskIndices(
					workerRuntime,
					"operator",
					id,
					nodeParallelism.value,
				);
				if (!parallelizable || nodeParallelism.value === 1) {
					if (distributed) {
						const partitioner = inputPartitioner ?? defaultPartitioner;
						typedInput = mergeStreamElements(
							workerPartition(
								typedInput,
								partitioner,
								parentParallelism,
								nodeParallelism.value,
								operatorContext.signal,
								workerRuntime!,
								`operator-input-${id}`,
								"operator",
								id,
							),
						) as AsyncIterable<StreamElement<T>>;
					} else if (inputPartitioner) {
						typedInput = mergeStreamElements(
							partitionStream(
								typedInput,
								inputPartitioner,
								parentParallelism,
								nodeParallelism.value,
								operatorContext.signal,
							),
						) as AsyncIterable<StreamElement<T>>;
					}
					if (distributed && localSubtasks.length === 0) {
						return mergeStreamElements([]);
					}
				}
				if (!parallelizable || nodeParallelism.value === 1) {
					const metrics = manualIoMetrics
						? undefined
						: createOperatorIoMetrics(
								subtaskMetricGroup(
									operatorContext.metricGroup,
									operatorContext.subtaskIndex,
								),
								1,
							);
					const inputWithMetrics = metrics
						? observeOperatorInput(typedInput, metrics)
						: typedInput;
					const transformed = transform(
						inputWithMetrics,
						operatorContext,
					) as AsyncIterable<StreamElement<unknown>>;
					const output = metrics
						? observeOperatorOutput(transformed, metrics)
						: transformed;
					return nodeParallelism.value === 1
						? withProducerSubtask(output, id, 1, 0)
						: output;
				}
				const partitioner = inputPartitioner ?? defaultPartitioner;
				const subtaskInputs = distributed
					? workerPartition(
							typedInput,
							partitioner,
							parentParallelism,
							nodeParallelism.value,
							operatorContext.signal,
							workerRuntime!,
							`operator-input-${id}`,
							"operator",
							id,
						)
					: partitionStream(
							typedInput,
							partitioner,
							parentParallelism,
							nodeParallelism.value,
							operatorContext.signal,
						);
				return mergeStreamElements(
					localSubtasks.map((subtaskIndex) => {
						const subtaskInput = subtaskInputs[subtaskIndex]!;
						const metrics = manualIoMetrics
							? undefined
							: createOperatorIoMetrics(
									subtaskMetricGroup(operatorContext.metricGroup, subtaskIndex),
									1,
								);
						const inputWithMetrics = metrics
							? observeOperatorInput(subtaskInput, metrics)
							: subtaskInput;
						const transformed = transform(inputWithMetrics, {
							...operatorContext,
							subtaskIndex,
						}) as AsyncIterable<StreamElement<unknown>>;
						const output = metrics
							? observeOperatorOutput(transformed, metrics)
							: transformed;
						return withProducerSubtask(
							output,
							id,
							nodeParallelism.value,
							subtaskIndex,
						);
					}),
				);
			},
		};
		this.nodes.push(node);
		this.parallelismByNode.set(id, nodeParallelism);
		this.keyedStateByNode.set(id, keyedState);
		return id;
	}

	addTwoInputTransform<T1, T2, U>(
		inputIds: readonly [number, number],
		name: string,
		transform: (
			inputs: readonly [
				AsyncIterable<StreamElement<T1>>,
				AsyncIterable<StreamElement<T2>>,
			],
			context: SourceContext,
		) => AsyncIterable<StreamElement<U>>,
		parallelism = 1,
		rescaleState?: StreamNodeStateRescaler,
		inputDistributions: readonly [
			StreamInputDistribution,
			StreamInputDistribution,
		] = [{ kind: "partition" }, { kind: "broadcast" }],
		sideOutputMode: StreamSideOutputMode = "drop",
	): number {
		validateParallelism(parallelism);
		const id = this.nextNodeId++;
		const nodeParallelism = {
			value: parallelism,
			maxParallelism: defaultMaxParallelism(parallelism),
			maxParallelismExplicit: false,
		};
		const keyedState = {
			value:
				Boolean(rescaleState) &&
				inputDistributions.some(
					(distribution) => distribution.kind === "keyed",
				),
		};
		const node: StreamNode = {
			id,
			name,
			uid: defaultOperatorUid(id),
			uidIsExplicit: false,
			stateKind: "operator",
			get parallelism() {
				return nodeParallelism.value;
			},
			get maxParallelism() {
				return nodeParallelism.maxParallelism;
			},
			get maxParallelismExplicit() {
				return nodeParallelism.maxParallelismExplicit;
			},
			get keyedStateful() {
				return keyedState.value;
			},
			parallelizable: true,
			...(inputDistributions[0].kind === "keyed"
				? { inputPartitioning: "keyed" as const }
				: inputDistributions[0].kind === "partition" &&
					inputDistributions[0].partitioner && {
						inputPartitioning: inputDistributions[0].partitioner.kind,
					}),
			inputPartitionings: inputDistributions.map((distribution) =>
				distribution.kind === "broadcast"
					? "broadcast"
					: distribution.kind === "keyed"
						? "keyed"
						: distribution.partitioner?.kind,
			),
			...(rescaleState && { rescaleState }),
			sideOutputMode,
			parents: [...inputIds],
			create: (inputs, context) => {
				const operatorContext = withOperatorMetricGroup(
					context,
					id,
					name,
					nodeParallelism.maxParallelism,
					nodeParallelism.value,
				);
				const firstInput = inputs[0] as
					| AsyncIterable<StreamElement<T1>>
					| undefined;
				const secondInput = inputs[1] as
					| AsyncIterable<StreamElement<T2>>
					| undefined;
				if (!firstInput || !secondInput) {
					throw new Error(`Operator ${name} requires two input streams`);
				}
				const distributeInput = <T>(
					input: AsyncIterable<StreamElement<T>>,
					inputIndex: 0 | 1,
				): readonly AsyncIterable<StreamElement<T>>[] => {
					const distribution = inputDistributions[inputIndex];
					if (distribution.kind === "broadcast") {
						const workerRuntime = operatorContext.workerRuntime;
						if (workerRuntime && workerRuntime.workerCount > 1) {
							return workerBroadcast(
								input,
								nodeParallelism.value,
								operatorContext.signal,
								workerRuntime,
								`broadcast-input-${id}-${inputIndex}`,
								id,
							);
						}
						if (nodeParallelism.value === 1) return [input];
						const broadcast = new AsyncBroadcast(
							input,
							nodeParallelism.value,
							operatorContext.signal,
						);
						return Array.from({ length: nodeParallelism.value }, () =>
							broadcast.subscribe(),
						);
					}
					if (distribution.kind === "keyed") {
						const workerRuntime = operatorContext.workerRuntime;
						return workerRuntime && workerRuntime.workerCount > 1
							? workerKeyedShuffle(
									input,
									nodeParallelism.value,
									distribution.keySelector,
									operatorContext.signal,
									workerRuntime,
									`keyed-input-${id}-${inputIndex}`,
									id,
									nodeParallelism.maxParallelism,
								)
							: keyedShuffle(
									input,
									nodeParallelism.value,
									distribution.keySelector,
									operatorContext.signal,
									nodeParallelism.maxParallelism,
								);
					}
					const parentParallelism = this.nodes.find(
						(candidate) => candidate.id === inputIds[inputIndex],
					)!.parallelism;
					if (distribution.partitioner) {
						return operatorContext.workerRuntime &&
							operatorContext.workerRuntime.workerCount > 1
							? workerPartition(
									input,
									distribution.partitioner,
									parentParallelism,
									nodeParallelism.value,
									operatorContext.signal,
									operatorContext.workerRuntime,
									`partitioned-input-${id}-${inputIndex}`,
									"operator",
									id,
								)
							: partitionStream(
									input,
									distribution.partitioner,
									parentParallelism,
									nodeParallelism.value,
									operatorContext.signal,
								);
					}
					if (
						operatorContext.workerRuntime &&
						operatorContext.workerRuntime.workerCount > 1
					) {
						return workerPartition(
							input,
							{ kind: "rebalance" },
							parentParallelism,
							nodeParallelism.value,
							operatorContext.signal,
							operatorContext.workerRuntime,
							`partitioned-input-${id}-${inputIndex}`,
							"operator",
							id,
						);
					}
					if (nodeParallelism.value === 1) return [input];
					return roundRobinShuffle(
						input,
						nodeParallelism.value,
						operatorContext.signal,
					);
				};
				const firstInputs = distributeInput(firstInput, 0);
				const secondInputs = distributeInput(secondInput, 1);
				const runSubtask = (
					subtaskIndex: number,
				): AsyncIterable<StreamElement<U>> => {
					const subtaskContext = {
						...operatorContext,
						subtaskIndex,
					};
					const metrics = createOperatorIoMetrics(
						subtaskMetricGroup(operatorContext.metricGroup, subtaskIndex),
						2,
					);
					const output = transform(
						[
							observeOperatorInput(firstInputs[subtaskIndex]!, metrics, 0),
							observeOperatorInput(secondInputs[subtaskIndex]!, metrics, 1),
						],
						subtaskContext,
					);
					return observeOperatorOutput(output, metrics);
				};

				const localSubtasks = workerSubtaskIndices(
					operatorContext.workerRuntime,
					"operator",
					id,
					nodeParallelism.value,
				);
				if (
					operatorContext.workerRuntime?.schedule &&
					localSubtasks.length === 0
				)
					return mergeStreamElements([]);
				return mergeStreamElements(
					localSubtasks.map((subtaskIndex) =>
						withProducerSubtask(
							runSubtask(subtaskIndex),
							id,
							nodeParallelism.value,
							subtaskIndex,
						),
					),
				);
			},
		};
		this.nodes.push(node);
		this.parallelismByNode.set(id, nodeParallelism);
		this.keyedStateByNode.set(id, keyedState);
		return id;
	}

	setParallelism(nodeId: number, parallelism: number): void {
		validateParallelism(parallelism);
		const node = this.nodes.find((candidate) => candidate.id === nodeId);
		if (!node) {
			throw new Error(`Stream graph references unknown node ${nodeId}`);
		}
		if (!node.parallelizable) {
			if (parallelism !== node.parallelism) {
				throw new Error(
					`Operator ${node.name} does not support local parallelism changes`,
				);
			}
			return;
		}
		const setting = this.parallelismByNode.get(nodeId)!;
		if (setting.maxParallelismExplicit) {
			validateKeyGroupParallelism(parallelism, setting.maxParallelism);
		}
		setting.value = parallelism;
		if (!setting.maxParallelismExplicit) {
			setting.maxParallelism = defaultMaxParallelism(parallelism);
		}
	}

	setMaxParallelism(nodeId: number, maxParallelism: number): void {
		validateMaxParallelism(maxParallelism);
		const node = this.nodes.find((candidate) => candidate.id === nodeId);
		if (!node) {
			throw new Error(`Stream graph references unknown node ${nodeId}`);
		}
		const setting = this.parallelismByNode.get(nodeId)!;
		validateKeyGroupParallelism(setting.value, maxParallelism);
		setting.maxParallelism = maxParallelism;
		setting.maxParallelismExplicit = true;
	}

	adoptMaxParallelism(nodeId: number, maxParallelism: number): void {
		validateMaxParallelism(maxParallelism);
		const node = this.nodes.find((candidate) => candidate.id === nodeId);
		if (!node) {
			throw new Error(`Stream graph references unknown node ${nodeId}`);
		}
		const setting = this.parallelismByNode.get(nodeId)!;
		if (setting.maxParallelismExplicit) {
			if (setting.maxParallelism !== maxParallelism) {
				throw new Error(
					`Operator ${node.name} uses max parallelism ${setting.maxParallelism}; ` +
						`the savepoint uses ${maxParallelism}`,
				);
			}
			return;
		}
		validateKeyGroupParallelism(setting.value, maxParallelism);
		setting.maxParallelism = maxParallelism;
	}

	markNodeKeyedStateful(nodeId: number): void {
		const keyedState = this.keyedStateByNode.get(nodeId);
		if (!keyedState) {
			throw new Error(
				`Stream graph references unknown keyed operator ${nodeId}`,
			);
		}
		keyedState.value = true;
	}

	setUid(nodeId: number, uid: string): void {
		if (typeof uid !== "string" || uid.trim().length === 0) {
			throw new TypeError("Operator UID must not be empty");
		}
		const node = this.nodes.find((candidate) => candidate.id === nodeId);
		if (!node) {
			throw new Error(`Stream graph references unknown node ${nodeId}`);
		}
		if (
			this.nodes.some(
				(candidate) => candidate.id !== nodeId && candidate.uid === uid,
			)
		) {
			throw new Error(`Duplicate operator UID ${uid}`);
		}
		node.uid = uid;
		node.uidIsExplicit = true;
	}

	addUnion(inputIds: readonly number[], name: string): number {
		if (inputIds.length < 2) {
			throw new RangeError("Union requires at least two input streams");
		}
		const id = this.nextNodeId++;
		const nodeParallelism = {
			value: 1,
			maxParallelism: defaultMaxParallelism(1),
			maxParallelismExplicit: false,
		};
		this.nodes.push({
			id,
			name,
			uid: defaultOperatorUid(id),
			uidIsExplicit: false,
			stateKind: "operator",
			get parallelism() {
				return nodeParallelism.value;
			},
			get maxParallelism() {
				return nodeParallelism.maxParallelism;
			},
			get maxParallelismExplicit() {
				return nodeParallelism.maxParallelismExplicit;
			},
			keyedStateful: false,
			parallelizable: false,
			parents: [...inputIds],
			create: (inputs, context) => {
				const operatorContext = withOperatorMetricGroup(
					context,
					id,
					name,
					undefined,
					1,
				);
				const localSubtasks = workerSubtaskIndices(
					operatorContext.workerRuntime,
					"operator",
					id,
					1,
				);
				if (
					operatorContext.workerRuntime &&
					operatorContext.workerRuntime.workerCount > 1
				) {
					const distributedInputs = inputs.map((input, inputIndex) => {
						const parentId = inputIds[inputIndex];
						const parentParallelism = this.nodes.find(
							(node) => node.id === parentId,
						)!.parallelism;
						return workerPartition(
							input,
							{ kind: "rebalance" },
							parentParallelism,
							1,
							operatorContext.signal,
							operatorContext.workerRuntime!,
							`union-input-${id}-${inputIndex}`,
							"operator",
							id,
						)[0]!;
					});
					if (
						operatorContext.workerRuntime.schedule &&
						localSubtasks.length === 0
					) {
						return mergeStreamElements([]);
					}
					const metrics = createOperatorIoMetrics(
						subtaskMetricGroup(operatorContext.metricGroup, 0),
						inputs.length,
					);
					return observeOperatorOutput(
						mergeStreamElements(
							distributedInputs.map((input, inputIndex) =>
								observeOperatorInput(input, metrics, inputIndex),
							),
						),
						metrics,
					);
				}
				const metrics = createOperatorIoMetrics(
					subtaskMetricGroup(operatorContext.metricGroup, 0),
					inputs.length,
				);
				const observedInputs = inputs.map((input, inputIndex) =>
					observeOperatorInput(input, metrics, inputIndex),
				);
				return observeOperatorOutput(
					mergeStreamElements(observedInputs),
					metrics,
				);
			},
		});
		this.parallelismByNode.set(id, nodeParallelism);
		this.keyedStateByNode.set(id, { value: false });
		return id;
	}

	addSink<T, TResult>(
		nodeId: number,
		sink: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
		name: string,
		inputPartitioner?: StreamEdgePartitioner,
	): number {
		const id = this.nextSinkId++;
		this.sinks.push(
			createSinkRegistration(id, nodeId, sink, name, inputPartitioner),
		);
		return id;
	}

	setSinkParallelism(sinkId: number, parallelism: number): void {
		validateParallelism(parallelism);
		const sink = this.sinks.find((candidate) => candidate.id === sinkId);
		if (!sink) {
			throw new Error(`Stream graph references unknown sink ${sinkId}`);
		}
		sink.setParallelism(parallelism);
	}

	executionGraph(): {
		readonly nodes: readonly StreamNode[];
		readonly sinks: readonly StreamSinkRegistration[];
	} {
		if (this.sinks.length === 0) {
			throw new Error(
				"Add at least one sink before executing the stream graph",
			);
		}
		const reachable = new Set<number>();
		const visit = (id: number) => {
			if (reachable.has(id)) {
				return;
			}
			const node = this.nodes.find((candidate) => candidate.id === id);
			if (!node) {
				throw new Error(`Stream graph references unknown node ${id}`);
			}
			reachable.add(id);
			for (const parent of node.parents) {
				visit(parent);
			}
		};
		for (const sink of this.sinks) {
			visit(sink.nodeId);
		}
		const nodes = this.nodes.filter((node) => reachable.has(node.id));
		const known = new Set<number>();
		for (const node of nodes) {
			for (const parent of node.parents) {
				if (!known.has(parent)) {
					throw new Error(
						`Stream graph is not topologically ordered at node ${node.id}`,
					);
				}
			}
			known.add(node.id);
		}
		return { nodes, sinks: [...this.sinks] };
	}

	executionPlan(): StreamExecutionPlan {
		const graph = this.executionGraph();
		return {
			nodes: graph.nodes.map((node) => ({
				id: node.id,
				name: node.name,
				uid: node.uid,
				parallelism: node.parallelism,
				...(node.maxParallelism !== undefined && {
					maxParallelism: node.maxParallelism,
				}),
				inputs: node.parents,
				...(node.coordinatorPlacement && {
					coordinatorPlacement: node.coordinatorPlacement,
				}),
				...(node.inputPartitioning && {
					inputPartitioning: node.inputPartitioning,
				}),
				...(node.inputPartitionings && {
					inputPartitionings: node.inputPartitionings,
				}),
			})),
			sinks: graph.sinks.map((sink) => ({
				id: sink.id,
				name: sink.name,
				input: sink.nodeId,
				parallelism: sink.parallelism,
				...(sink.inputPartitioning && {
					inputPartitioning: sink.inputPartitioning,
				}),
			})),
		};
	}

	private readSource<T>(
		id: number,
		source: StreamSource<T>,
		context: SourceContext,
		metrics?: OperatorIoMetrics,
		onReadMode?: (abortSafe: boolean) => void,
	): AsyncIterable<StreamElement<T>> {
		const checkpointable =
			typeof source === "function"
				? undefined
				: (source as CheckpointableStreamSource<T>);
		if (!context.checkpointingEnabled && !checkpointable?.openWithCheckpoints) {
			return this.readUncheckpointedSource(
				id,
				source,
				context,
				metrics,
				onReadMode,
			);
		}
		return this.readSourceWithCheckpoints(
			id,
			source,
			context,
			metrics,
			onReadMode,
		);
	}

	private readUncheckpointedSource<T>(
		id: number,
		source: StreamSource<T>,
		context: SourceContext,
		metrics?: OperatorIoMetrics,
		onReadMode?: (abortSafe: boolean) => void,
	): AsyncIterable<StreamElement<T>> {
		const checkpointable =
			typeof source === "function"
				? undefined
				: (source as CheckpointableStreamSource<T>);
		const closeSource = async () => checkpointable?.close?.(context);
		const recordOutput = metrics
			? (value: T): StreamElement<T> => {
					metrics.recordRecordOutput();
					return { value, timestamp: undefined };
				}
			: (value: T): StreamElement<T> => ({ value, timestamp: undefined });
		return asMaybeAsyncIterable({
			[Symbol.asyncIterator]() {
				let iterator: Iterator<T> | AsyncIterator<T> | undefined;
				let sourceFastNext: StreamFastNextIterator<T>[typeof STREAM_FAST_NEXT];
				let sourceFastNextAbortNeutral = false;
				let sourceFastNextNoFallback = false;
				let synchronous = false;
				let openStarted = false;
				let opening: Promise<void> | undefined;
				let finished = false;
				let closed = false;
				let fastClose: Promise<void> | undefined;

				const close = async (returnIterator: boolean): Promise<void> => {
					if (closed) return;
					closed = true;
					if (returnIterator) {
						try {
							await iterator?.return?.();
						} catch {
							// Preserve the original source or execution failure.
						}
					}
					await closeSource();
				};
				const finishFastSource = ():
					| typeof STREAM_FAST_NEXT_DONE
					| undefined => {
					finished = true;
					const closing = checkpointable?.close?.(context);
					if (isPromiseLike(closing)) {
						closed = true;
						fastClose = Promise.resolve(closing).then(() => undefined);
						return undefined;
					}
					closed = true;
					return STREAM_FAST_NEXT_DONE;
				};
				const initialize = (input: StreamInput<T>): void => {
					const opened = sourceIterator(input);
					iterator = opened.iterator;
					const fastIterator = iterator as StreamFastNextIterator<T>;
					sourceFastNext = fastIterator[STREAM_FAST_NEXT];
					sourceFastNextAbortNeutral =
						fastIterator[STREAM_FAST_NEXT_ABORT_NEUTRAL] === true;
					sourceFastNextNoFallback =
						fastIterator[STREAM_FAST_NEXT_NO_FALLBACK] === true &&
						sourceFastNext !== undefined &&
						checkpointable?.close === undefined;
					synchronous = opened.synchronous;
					onReadMode?.(synchronous);
				};
				const open = (): void | Promise<void> => {
					if (openStarted) return opening;
					openStarted = true;
					let input: StreamInput<T> | Promise<StreamInput<T>>;
					try {
						input = checkpointable
							? checkpointable.open
								? checkpointable.open(context)
								: (() => {
										throw new Error(
											`Source ${id} does not provide an open function`,
										);
									})()
							: (
									source as (
										context: SourceContext,
									) => StreamInput<T> | Promise<StreamInput<T>>
								)(context);
						if (isPromiseLike(input)) {
							opening = Promise.resolve(input)
								.then((openedInput) => {
									initialize(openedInput);
									opening = undefined;
								})
								.catch(async (error: unknown) => {
									onReadMode?.(false);
									await close(false);
									throw error;
								});
							return opening;
						}
						initialize(input);
						return;
					} catch (error) {
						onReadMode?.(false);
						opening = Promise.resolve(close(false)).then(() => {
							throw error;
						});
						return opening;
					}
				};
				const done = (): IteratorResult<StreamElement<T>> => ({
					value: undefined,
					done: true,
				});
				const fail = (
					error: unknown,
				): Promise<IteratorResult<StreamElement<T>>> => {
					finished = true;
					return close(true).then(() => {
						throw error;
					});
				};
				const nextAsync = async (): Promise<
					IteratorResult<StreamElement<T>>
				> => {
					try {
						if (context.signal.aborted) throw context.signal.reason;
						const result = await nextSourceValue(
							() => Promise.resolve(iterator!.next()),
							context.signal,
						);
						if (context.signal.aborted) throw context.signal.reason;
						if (result.done) {
							finished = true;
							await close(false);
							return done();
						}
						return { value: recordOutput(result.value), done: false };
					} catch (error) {
						finished = true;
						await close(true);
						throw error;
					}
				};
				const next = ():
					| IteratorResult<StreamElement<T>>
					| Promise<IteratorResult<StreamElement<T>>> => {
					if (finished) {
						const pendingClose = fastClose;
						if (pendingClose) {
							return pendingClose.then(() => {
								if (fastClose === pendingClose) fastClose = undefined;
								return done();
							});
						}
						return done();
					}
					const opened = open();
					if (isPromiseLike(opened)) {
						return opened.then(() => next());
					}
					if (synchronous) {
						try {
							context.signal.throwIfAborted();
							const result = (iterator as Iterator<T>).next();
							context.signal.throwIfAborted();
							if (result.done) {
								finished = true;
								return close(false).then(done);
							}
							return { value: recordOutput(result.value), done: false };
						} catch (error) {
							return fail(error);
						}
					}
					return nextAsync();
				};

				return {
					next,
					get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
						return true;
					},
					get [STREAM_FAST_NEXT_NO_FALLBACK]() {
						return sourceFastNextNoFallback && synchronous && !fastClose;
					},
					[STREAM_FAST_NEXT](signal?: AbortSignal, abortChecked = false) {
						if (finished) return fastClose ? undefined : STREAM_FAST_NEXT_DONE;
						if (sourceFastNextNoFallback && synchronous) {
							const readSignal = signal ?? context.signal;
							if (!abortChecked && readSignal.aborted) {
								throw readSignal.reason;
							}
							const fastValue = sourceFastNext!(readSignal, abortChecked);
							if (!sourceFastNextAbortNeutral && readSignal.aborted) {
								throw readSignal.reason;
							}
							if (fastValue === STREAM_FAST_NEXT_DONE) {
								return finishFastSource();
							}
							metrics?.recordRecordOutput();
							return { value: fastValue as T, timestamp: undefined };
						}
						if (!openStarted) {
							const opened = open();
							if (isPromiseLike(opened)) return undefined;
						}
						if (!synchronous) return undefined;
						const readSignal = signal ?? context.signal;
						if (!abortChecked && readSignal.aborted) throw readSignal.reason;
						const fastValue = sourceFastNext?.(readSignal, abortChecked);
						if (
							sourceFastNext &&
							!sourceFastNextAbortNeutral &&
							readSignal.aborted
						)
							throw readSignal.reason;
						if (fastValue === STREAM_FAST_NEXT_DONE) {
							return finishFastSource();
						}
						if (fastValue !== undefined) return recordOutput(fastValue);
						const result = (iterator as Iterator<T>).next();
						if (readSignal.aborted) throw readSignal.reason;
						if (result.done) return finishFastSource();
						return recordOutput(result.value);
					},
					async return(): Promise<IteratorResult<StreamElement<T>>> {
						if (!openStarted) {
							finished = true;
							return done();
						}
						try {
							await opening;
						} catch {
							finished = true;
							return done();
						}
						finished = true;
						try {
							await fastClose;
						} catch {
							// Preserve the original source or execution failure.
						}
						await close(true);
						return done();
					},
				};
			},
		});
	}

	private async *readSourceWithCheckpoints<T>(
		id: number,
		source: StreamSource<T>,
		context: SourceContext,
		metrics?: OperatorIoMetrics,
		onReadMode?: (abortSafe: boolean) => void,
	): AsyncGenerator<StreamElement<T>, void, unknown> {
		const checkpointable =
			typeof source === "function"
				? undefined
				: (source as CheckpointableStreamSource<T>);
		const closeSource = async () => {
			await checkpointable?.close?.(context);
		};
		const recordOutput = (element: StreamElement<T>) => {
			metrics?.recordOutput(element);
			return element;
		};
		const stateKey = checkpointStateKey("source", id, context.subtaskIndex);
		const triggerCoordinator = context.checkpointingEnabled
			? checkpointTriggersFromContext(context)
			: undefined;
		if (context.checkpointingEnabled && !triggerCoordinator) {
			throw new Error("Checkpoint trigger coordinator is unavailable");
		}
		if (
			context.checkpointingEnabled &&
			(!checkpointable || checkpointable.supportsRestore === false)
		) {
			await closeSource().catch(() => {});
			throw new Error(
				`Source ${id} must implement checkpoint snapshot and restore support`,
			);
		}
		const triggerReader = triggerCoordinator?.subscribe();
		if (context.checkpointingEnabled) {
			const restored = context.restoredState.get(stateKey);
			try {
				await checkpointable!.restoreState(restored, context);
			} catch (error) {
				triggerReader?.close(error);
				await closeSource().catch(() => {});
				throw error;
			}
		}
		const checkpointListener =
			checkpointable &&
			(checkpointable.notifyCheckpointComplete ||
				checkpointable.notifyCheckpointAborted)
				? {
						...(checkpointable.notifyCheckpointComplete && {
							notifyCheckpointComplete: (checkpointId: bigint) =>
								checkpointable.notifyCheckpointComplete!.call(
									checkpointable,
									checkpointId,
									context,
								),
						}),
						...(checkpointable.notifyCheckpointAborted && {
							notifyCheckpointAborted: (checkpointId: bigint) =>
								checkpointable.notifyCheckpointAborted!.call(
									checkpointable,
									checkpointId,
									context,
								),
						}),
					}
				: undefined;
		const unregisterCheckpointListener =
			triggerCoordinator && checkpointListener
				? triggerCoordinator.registerCheckpointListener(checkpointListener)
				: undefined;

		if (checkpointable?.openWithCheckpoints) {
			onReadMode?.(false);
			let input: StreamInput<StreamSourceEvent<T>>;
			try {
				input = await checkpointable.openWithCheckpoints(context);
			} catch (error) {
				triggerReader?.close(error);
				unregisterCheckpointListener?.();
				await closeSource().catch(() => {});
				throw error;
			}
			let iterator:
				| Iterator<StreamSourceEvent<T>>
				| AsyncIterator<StreamSourceEvent<T>>;
			try {
				iterator = sourceIterator(input).iterator;
			} catch (error) {
				triggerReader?.close(error);
				unregisterCheckpointListener?.();
				await closeSource().catch(() => {});
				throw error;
			}
			let sourceFinished = false;
			let safeState: unknown;
			let hasSafeState = false;
			let recordsSinceSafeState = false;
			let pendingCheckpointId: bigint | undefined;
			let next = observeRejection(
				nextSourceValue(
					() => Promise.resolve().then(() => iterator.next()),
					context.signal,
				),
			);
			const captureCheckpointRequest = () => {
				if (pendingCheckpointId !== undefined) {
					return;
				}
				const requested = triggerReader?.pendingCheckpointId;
				if (requested !== undefined) {
					pendingCheckpointId = requested;
				}
			};
			const emitBarrier = (
				checkpointId: bigint,
				state: unknown,
				isTerminal = false,
			) => {
				if (triggerReader?.pendingCheckpointId === checkpointId) {
					triggerReader.markHandled(checkpointId);
				}
				pendingCheckpointId = undefined;
				return {
					kind: "checkpoint" as const,
					checkpointId,
					states: new Map([[stateKey, cloneCheckpointState(state)]]),
					...(isTerminal && { isTerminal: true as const }),
				};
			};
			try {
				while (true) {
					context.signal.throwIfAborted();
					const event =
						pendingCheckpointId === undefined && triggerReader
							? await raceSourceWithCheckpoint(next, triggerReader)
							: { kind: "source" as const, result: await next };
					context.signal.throwIfAborted();
					if (event.kind === "checkpoint-request") {
						pendingCheckpointId = event.checkpointId;
						if (checkpointable.checkpointMode === "request") {
							safeState = cloneCheckpointState(
								await checkpointable.snapshotState(context, event.checkpointId),
							);
							hasSafeState = true;
							recordsSinceSafeState = false;
							yield recordOutput(emitBarrier(event.checkpointId, safeState));
						} else if (hasSafeState && !recordsSinceSafeState) {
							yield recordOutput(emitBarrier(event.checkpointId, safeState));
						}
						continue;
					}

					captureCheckpointRequest();
					const sourceEvent = event.result;
					if (sourceEvent.done) {
						sourceFinished = true;
						break;
					}
					const sourceEventValue = sourceEvent.value;
					if (sourceEventValue.kind === "checkpoint") {
						if (context.checkpointingEnabled) {
							safeState = cloneCheckpointState(
								await checkpointable.snapshotState(
									context,
									pendingCheckpointId,
								),
							);
							hasSafeState = true;
							recordsSinceSafeState = false;
							captureCheckpointRequest();
							if (pendingCheckpointId !== undefined) {
								yield recordOutput(emitBarrier(pendingCheckpointId, safeState));
							}
						}
					} else if (sourceEventValue.kind === "record") {
						if (
							context.checkpointingEnabled &&
							hasSafeState &&
							!recordsSinceSafeState
						) {
							captureCheckpointRequest();
							if (pendingCheckpointId !== undefined) {
								yield recordOutput(emitBarrier(pendingCheckpointId, safeState));
							}
						}
						recordsSinceSafeState = true;
						yield recordOutput({
							value: sourceEventValue.value,
							timestamp: sourceEventValue.timestamp,
							...sourceSplitMetadata(
								sourceEventValue.splitId,
								id,
								context.subtaskIndex ?? 0,
							),
						});
						captureCheckpointRequest();
						if (
							checkpointable.checkpointMode === "request" &&
							pendingCheckpointId !== undefined
						) {
							safeState = cloneCheckpointState(
								await checkpointable.snapshotState(
									context,
									pendingCheckpointId,
								),
							);
							hasSafeState = true;
							recordsSinceSafeState = false;
							yield recordOutput(emitBarrier(pendingCheckpointId, safeState));
						}
					} else if (sourceEventValue.kind === "watermark") {
						yield recordOutput({
							kind: "watermark",
							timestamp: sourceEventValue.timestamp,
							...sourceSplitMetadata(
								sourceEventValue.splitId,
								id,
								context.subtaskIndex ?? 0,
							),
						});
						captureCheckpointRequest();
						if (
							checkpointable.checkpointMode === "request" &&
							pendingCheckpointId !== undefined
						) {
							safeState = cloneCheckpointState(
								await checkpointable.snapshotState(
									context,
									pendingCheckpointId,
								),
							);
							hasSafeState = true;
							recordsSinceSafeState = false;
							yield recordOutput(emitBarrier(pendingCheckpointId, safeState));
						}
					} else if (sourceEventValue.kind === "watermark-status") {
						yield recordOutput({
							kind: "watermark-status",
							status: sourceEventValue.status,
							...sourceSplitMetadata(
								sourceEventValue.splitId,
								id,
								context.subtaskIndex ?? 0,
							),
						});
						captureCheckpointRequest();
						if (
							checkpointable.checkpointMode === "request" &&
							pendingCheckpointId !== undefined
						) {
							safeState = cloneCheckpointState(
								await checkpointable.snapshotState(
									context,
									pendingCheckpointId,
								),
							);
							hasSafeState = true;
							recordsSinceSafeState = false;
							yield recordOutput(emitBarrier(pendingCheckpointId, safeState));
						}
					} else {
						throw new Error(`Source ${id} emitted an invalid source event`);
					}
					captureCheckpointRequest();
					next = observeRejection(
						nextSourceValue(
							() => Promise.resolve().then(() => iterator.next()),
							context.signal,
						),
					);
				}
				if (context.checkpointingEnabled) {
					const checkpointId = await finalCheckpointId(
						pendingCheckpointId,
						triggerReader,
						triggerCoordinator!,
					);
					const state = await checkpointable.snapshotState(
						context,
						checkpointId,
					);
					yield recordOutput(emitBarrier(checkpointId, state, true));
				}
			} finally {
				triggerReader?.close();
				if (!sourceFinished) {
					try {
						await iterator.return?.();
					} catch {
						// Preserve the original source or checkpoint failure.
					}
				}
				unregisterCheckpointListener?.();
				await closeSource();
			}
			return;
		}

		let input: StreamInput<T>;
		try {
			input = checkpointable
				? checkpointable.open
					? await checkpointable.open(context)
					: (() => {
							throw new Error(`Source ${id} does not provide an open function`);
						})()
				: await (
						source as (
							context: SourceContext,
						) => StreamInput<T> | Promise<StreamInput<T>>
					)(context);
		} catch (error) {
			triggerReader?.close(error);
			unregisterCheckpointListener?.();
			await closeSource().catch(() => {});
			throw error;
		}
		let iterator: Iterator<T> | AsyncIterator<T>;
		let synchronousInput: boolean;
		try {
			const source = sourceIterator(input as StreamInput<T>);
			iterator = source.iterator;
			synchronousInput = source.synchronous;
			onReadMode?.(!context.checkpointingEnabled && synchronousInput);
		} catch (error) {
			triggerReader?.close(error);
			unregisterCheckpointListener?.();
			await closeSource().catch(() => {});
			throw error;
		}
		if (!context.checkpointingEnabled && synchronousInput) {
			const syncIterator = iterator as Iterator<T>;
			let sourceFinished = false;
			try {
				while (true) {
					context.signal.throwIfAborted();
					const result = syncIterator.next();
					context.signal.throwIfAborted();
					if (result.done) {
						sourceFinished = true;
						break;
					}
					yield recordOutput({ value: result.value, timestamp: undefined });
				}
			} finally {
				if (!sourceFinished) {
					try {
						await syncIterator.return?.();
					} catch {
						// Preserve the original source or execution failure.
					}
				}
				unregisterCheckpointListener?.();
				await closeSource();
			}
			return;
		}
		let sourceFinished = false;
		let pendingCheckpointId: bigint | undefined;
		let lastSafeState: unknown;
		if (context.checkpointingEnabled) {
			try {
				lastSafeState = cloneCheckpointState(
					await checkpointable!.snapshotState(context),
				);
			} catch (error) {
				triggerReader?.close(error);
				try {
					await iterator.return?.();
				} catch {
					// Preserve the original snapshot failure.
				}
				unregisterCheckpointListener?.();
				await closeSource().catch(() => {});
				throw error;
			}
		}
		let next = observeRejection(
			nextSourceValue(
				() => Promise.resolve().then(() => iterator.next()),
				context.signal,
			),
		);
		const captureCheckpointRequest = () => {
			if (pendingCheckpointId !== undefined) {
				return;
			}
			const requested = triggerReader?.pendingCheckpointId;
			if (requested !== undefined) {
				pendingCheckpointId = requested;
			}
		};
		const emitBarrier = (
			checkpointId: bigint,
			state: unknown,
			isTerminal = false,
		) => {
			if (triggerReader?.pendingCheckpointId === checkpointId) {
				triggerReader.markHandled(checkpointId);
			}
			pendingCheckpointId = undefined;
			return {
				kind: "checkpoint" as const,
				checkpointId,
				states: new Map([[stateKey, cloneCheckpointState(state)]]),
				...(isTerminal && { isTerminal: true as const }),
			};
		};
		try {
			while (true) {
				context.signal.throwIfAborted();
				const event =
					pendingCheckpointId === undefined && triggerReader
						? await raceSourceWithCheckpoint(next, triggerReader)
						: { kind: "source" as const, result: await next };
				if (event.kind === "checkpoint-request") {
					pendingCheckpointId = event.checkpointId;
					if (checkpointable?.checkpointMode !== "end") {
						yield recordOutput(emitBarrier(event.checkpointId, lastSafeState));
					}
					continue;
				}

				captureCheckpointRequest();
				if (event.result.done) {
					sourceFinished = true;
					break;
				}
				context.signal.throwIfAborted();
				if (
					context.checkpointingEnabled &&
					checkpointable?.checkpointMode !== "end"
				) {
					lastSafeState = cloneCheckpointState(
						await checkpointable!.snapshotState(context, pendingCheckpointId),
					);
				}
				yield recordOutput({ value: event.result.value, timestamp: undefined });
				captureCheckpointRequest();
				if (
					pendingCheckpointId !== undefined &&
					checkpointable?.checkpointMode !== "end"
				) {
					yield recordOutput(emitBarrier(pendingCheckpointId, lastSafeState));
				}
				next = observeRejection(
					nextSourceValue(
						() => Promise.resolve().then(() => iterator.next()),
						context.signal,
					),
				);
			}
			if (context.checkpointingEnabled && checkpointable) {
				const checkpointId = await finalCheckpointId(
					pendingCheckpointId,
					triggerReader,
					triggerCoordinator!,
				);
				const state = await checkpointable.snapshotState(context, checkpointId);
				yield recordOutput(emitBarrier(checkpointId, state, true));
			}
		} finally {
			triggerReader?.close();
			if (!sourceFinished) {
				try {
					await iterator.return?.();
				} catch {
					// Preserve the original source or checkpoint failure.
				}
			}
			unregisterCheckpointListener?.();
			await closeSource();
		}
	}

	private readParallelSource<T>(
		id: number,
		source: ParallelCheckpointableStreamSource<T>,
		parallelism: number,
		context: SourceContext,
		assignedSubtasks: readonly number[],
		trackProducerSubtask: boolean,
	): AsyncIterable<StreamElement<T>> {
		const graph = this;
		let initializedReaders = 0;
		let synchronousReaders = 0;
		let initializationStarted = false;
		let initialization: Promise<void> | undefined;
		let mergedIterator: AsyncIterator<StreamElement<T>> | undefined;
		let mergedFastNext: StreamFastNextIterator<
			StreamElement<T>
		>[typeof STREAM_FAST_NEXT];
		let readerFastNexts: StreamFastNextIterator<
			StreamElement<T>
		>[typeof STREAM_FAST_NEXT][] = [];
		let directFastReaders:
			| StreamFastNextReaderSet<StreamElement<T>>
			| undefined;
		let prefetchedElements: (StreamElement<T> | undefined)[] = [];
		let hasPrefetchedElements = new Uint8Array(0);
		let prefetchedErrors: unknown[] = [];
		let hasPrefetchedErrors = new Uint8Array(0);
		let returnReaders: (() => Promise<void>)[] = [];
		let directSourceMerge = false;
		let nextDirectSource = 0;
		let directRecordsRemaining = 0;
		let endedDirectSources = new Uint8Array(0);
		let endedDirectSourceCount = 0;
		let directSourceNoFallback = false;
		let readersProduceRecordsOnly = false;
		let completed = false;
		const initialize = (signal?: AbortSignal): void | Promise<void> => {
			if (initializationStarted) return initialization;
			initializationStarted = true;
			const readSignal = signal ?? context.signal;
			if (readSignal.aborted) throw readSignal.reason;
			if (context.signal.aborted) throw context.signal.reason;
			if (context.checkpointingEnabled && source.supportsRestore === false) {
				throw new Error(`Source ${id} does not support checkpoint restoration`);
			}
			const restoredStates = Array.from(
				{ length: parallelism },
				(_, subtaskIndex) => {
					const subtaskStateKey = checkpointStateKey(
						"source",
						id,
						subtaskIndex,
					);
					if (context.restoredState.has(subtaskStateKey)) {
						return context.restoredState.get(subtaskStateKey);
					}
					return parallelism === 1 && subtaskIndex === 0
						? context.restoredState.get(checkpointStateKey("source", id))
						: undefined;
				},
			);
			const initializeReaders = (
				sources: readonly CheckpointableStreamSource<T>[],
				readerSignal: AbortSignal,
			): void => {
				if (readerSignal.aborted) throw readerSignal.reason;
				if (context.signal.aborted) throw context.signal.reason;
				if (sources.length !== parallelism) {
					throw new Error(
						`Source ${id} created ${sources.length} reader sources for ` +
							`parallelism ${parallelism}`,
					);
				}
				const readers = assignedSubtasks.map((subtaskIndex) => {
					const subtaskSource = sources[subtaskIndex];
					if (!subtaskSource) {
						throw new Error(`Source ${id} is missing reader ${subtaskIndex}`);
					}
					const sourceContext = withSubtaskMetricGroup(context, subtaskIndex);
					const metrics = createOperatorIoMetrics(
						sourceContext.metricGroup!,
						0,
					);
					const reader = graph.readSource(
						id,
						subtaskSource,
						sourceContext,
						metrics,
						(abortSafe) => {
							initializedReaders += 1;
							if (abortSafe) synchronousReaders += 1;
						},
					);
					return trackProducerSubtask
						? withProducerSubtask(reader, id, parallelism, subtaskIndex)
						: reader;
				});
				const readerIterators = readers.map((reader) =>
					reader[Symbol.asyncIterator](),
				);
				readersProduceRecordsOnly = readerIterators.every(
					(reader) =>
						(reader as StreamFastNextIterator<StreamElement<T>>)[
							STREAM_FAST_NEXT_RECORDS_ONLY
						] === true,
				);
				readerFastNexts = readerIterators.map(
					(reader) =>
						(reader as StreamFastNextIterator<StreamElement<T>>)[
							STREAM_FAST_NEXT
						],
				);
				prefetchedElements = new Array(readers.length);
				hasPrefetchedElements = new Uint8Array(readers.length);
				prefetchedErrors = new Array(readers.length);
				hasPrefetchedErrors = new Uint8Array(readers.length);
				endedDirectSources = new Uint8Array(readers.length);
				endedDirectSourceCount = 0;
				returnReaders = [];
				const sharedReaders = readerIterators.map((reader, index) => {
					let returnPromise: Promise<void> | undefined;
					const returnReader = (): Promise<void> => {
						if (!returnPromise) {
							returnPromise = Promise.resolve(reader.return?.()).then(
								() => undefined,
							);
						}
						return returnPromise;
					};
					returnReaders.push(returnReader);
					const iterator = {
						next: ():
							| IteratorResult<StreamElement<T>>
							| Promise<IteratorResult<StreamElement<T>>> => {
							if (hasPrefetchedErrors[index]) {
								hasPrefetchedErrors[index] = 0;
								const error = prefetchedErrors[index];
								prefetchedErrors[index] = undefined;
								throw error;
							}
							if (hasPrefetchedElements[index]) {
								hasPrefetchedElements[index] = 0;
								const element = prefetchedElements[index]!;
								prefetchedElements[index] = undefined;
								return {
									value: element,
									done: false,
								};
							}
							return reader.next();
						},
						async return() {
							await returnReader();
							return { value: undefined, done: true };
						},
					};
					return asMaybeAsyncIterable({
						[Symbol.asyncIterator]: () => iterator,
					});
				});
				directSourceMerge = false;
				if (
					!context.checkpointingEnabled &&
					!trackProducerSubtask &&
					readerFastNexts.length > 0 &&
					readerFastNexts.every((fastNext) => fastNext !== undefined)
				) {
					directSourceMerge = true;
					for (let index = 0; index < readerFastNexts.length; index += 1) {
						try {
							const element = readerFastNexts[index]!(readerSignal, true);
							if (
								element === undefined ||
								element === STREAM_FAST_NEXT_DONE ||
								"kind" in element
							) {
								if (
									element !== undefined &&
									element !== STREAM_FAST_NEXT_DONE
								) {
									prefetchedElements[index] = element;
									hasPrefetchedElements[index] = 1;
								}
								directSourceMerge = false;
								break;
							}
							prefetchedElements[index] = element;
							hasPrefetchedElements[index] = 1;
						} catch (error) {
							prefetchedErrors[index] = error;
							hasPrefetchedErrors[index] = 1;
							directSourceMerge = false;
							break;
						}
					}
				}
				directRecordsRemaining = directSourceMerge ? readerFastNexts.length : 0;
				directSourceNoFallback =
					directSourceMerge &&
					readerIterators.every(
						(reader) =>
							(reader as StreamFastNextIterator<StreamElement<T>>)[
								STREAM_FAST_NEXT_NO_FALLBACK
							] === true,
					);
				directFastReaders = directSourceNoFallback
					? {
							readers: readerFastNexts.map((readFastNext) => readFastNext!),
							get nextIndex() {
								return nextDirectSource;
							},
							get prefetchedCount() {
								return directRecordsRemaining;
							},
							takePrefetched(index) {
								if (!hasPrefetchedElements[index]) return undefined;
								hasPrefetchedElements[index] = 0;
								const element = prefetchedElements[index]!;
								prefetchedElements[index] = undefined;
								directRecordsRemaining -= 1;
								return element;
							},
						}
					: undefined;
				mergedIterator =
					mergeStreamElements(sharedReaders)[Symbol.asyncIterator]();
				mergedFastNext = (
					mergedIterator as StreamFastNextIterator<StreamElement<T>>
				)[STREAM_FAST_NEXT];
			};
			const sources = source.createSubtaskSources(
				parallelism,
				{ ...context, operatorId: id },
				restoredStates,
			);
			if (isPromiseLike(sources)) {
				initialization = Promise.resolve(sources).then((resolved) => {
					initializeReaders(resolved, readSignal);
					initialization = undefined;
				});
				return initialization;
			}
			initializeReaders(sources, readSignal);
		};
		const done = (): IteratorResult<StreamElement<T>> => ({
			value: undefined,
			done: true,
		});
		const takeDirectRecord = (
			signal: AbortSignal,
		): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined => {
			const sourceCount = readerFastNexts.length;
			if (directRecordsRemaining > 0) {
				const index = nextDirectSource;
				const element = prefetchedElements[index]!;
				prefetchedElements[index] = undefined;
				hasPrefetchedElements[index] = 0;
				directRecordsRemaining -= 1;
				nextDirectSource = index + 1;
				if (nextDirectSource === sourceCount) nextDirectSource = 0;
				return element;
			}
			for (let attempt = 0; attempt < sourceCount; attempt += 1) {
				const index = nextDirectSource;
				if (endedDirectSources[index]) {
					nextDirectSource = index + 1;
					if (nextDirectSource === sourceCount) nextDirectSource = 0;
					continue;
				}
				const element = readerFastNexts[index]!(signal, true);
				if (element === STREAM_FAST_NEXT_DONE) {
					endedDirectSources[index] = 1;
					endedDirectSourceCount += 1;
					nextDirectSource = index + 1;
					if (nextDirectSource === sourceCount) nextDirectSource = 0;
					if (endedDirectSourceCount === sourceCount) {
						directSourceMerge = false;
						return STREAM_FAST_NEXT_DONE;
					}
					continue;
				}
				if (element === undefined) {
					directSourceMerge = false;
					return undefined;
				}
				if (
					(element as StreamElement<T> & { readonly kind?: unknown }).kind !==
					undefined
				) {
					prefetchedElements[index] = element;
					hasPrefetchedElements[index] = 1;
					directSourceMerge = false;
					return undefined;
				}
				nextDirectSource = index + 1;
				if (nextDirectSource === sourceCount) nextDirectSource = 0;
				return element;
			}
			directSourceMerge = false;
			return STREAM_FAST_NEXT_DONE;
		};
		const nextDirectRecord = (
			signal: AbortSignal,
		): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined => {
			if (!directSourceMerge) return undefined;
			if (signal.aborted) throw signal.reason;
			return takeDirectRecord(signal);
		};
		const next = ():
			| IteratorResult<StreamElement<T>>
			| Promise<IteratorResult<StreamElement<T>>> => {
			if (completed) return done();
			let initialized: void | Promise<void>;
			try {
				initialized = initialize();
			} catch (error) {
				completed = true;
				return Promise.reject(error);
			}
			if (isPromiseLike(initialized)) {
				return initialized.then(
					() => next(),
					(error: unknown) => {
						completed = true;
						throw error;
					},
				);
			}
			try {
				const directElement = nextDirectRecord(context.signal);
				if (directElement === STREAM_FAST_NEXT_DONE) {
					completed = true;
					return done();
				}
				if (directElement !== undefined) {
					return { value: directElement, done: false };
				}
				const result = readStreamIteratorNext(mergedIterator!);
				if (isPromiseLike(result)) {
					return Promise.resolve(result).then(
						(ready) => {
							if (ready.done) completed = true;
							return ready;
						},
						(error: unknown) => {
							completed = true;
							throw error;
						},
					);
				}
				if (result.done) completed = true;
				return result;
			} catch (error) {
				completed = true;
				return Promise.reject(error);
			}
		};
		const iterator: AsyncIterator<StreamElement<T>> &
			StreamFastNextIterator<StreamElement<T>> = {
			next: next as AsyncIterator<StreamElement<T>>["next"],
			[STREAM_FAST_NEXT_CHECKS_ABORT]: true,
			get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
				return readersProduceRecordsOnly;
			},
			get [STREAM_FAST_NEXT_NO_FALLBACK]() {
				return directSourceMerge && directSourceNoFallback;
			},
			get [STREAM_FAST_NEXT_READERS]() {
				return directSourceNoFallback ? directFastReaders : undefined;
			},
			[STREAM_FAST_NEXT](signal?: AbortSignal) {
				if (completed) return STREAM_FAST_NEXT_DONE;
				const readSignal = signal ?? context.signal;
				if (readSignal.aborted) throw readSignal.reason;
				if (!initializationStarted) {
					const initialized = initialize(readSignal);
					if (isPromiseLike(initialized)) return undefined;
				}
				if (directSourceMerge) {
					let directElement:
						| StreamElement<T>
						| typeof STREAM_FAST_NEXT_DONE
						| undefined;
					if (directSourceNoFallback && directRecordsRemaining === 0) {
						const sourceCount = readerFastNexts.length;
						const index = nextDirectSource;
						if (endedDirectSources[index]) {
							directElement = takeDirectRecord(readSignal);
						} else {
							directElement = readerFastNexts[index]!(readSignal, true);
							nextDirectSource = index + 1;
							if (nextDirectSource === sourceCount) nextDirectSource = 0;
							if (directElement === STREAM_FAST_NEXT_DONE) {
								endedDirectSources[index] = 1;
								endedDirectSourceCount += 1;
								if (endedDirectSourceCount === sourceCount) {
									directSourceMerge = false;
								} else {
									directElement = takeDirectRecord(readSignal);
								}
							} else if (directElement === undefined) {
								directSourceMerge = false;
							}
						}
					} else {
						directElement = takeDirectRecord(readSignal);
					}
					if (directElement === STREAM_FAST_NEXT_DONE) {
						completed = true;
						return STREAM_FAST_NEXT_DONE;
					}
					if (directElement !== undefined) return directElement;
				}
				if (!mergedFastNext) return undefined;
				const result = mergedFastNext();
				if (result === STREAM_FAST_NEXT_DONE) completed = true;
				return result;
			},
			async return(): Promise<IteratorResult<StreamElement<T>>> {
				if (!initializationStarted) {
					completed = true;
					return done();
				}
				try {
					await initialization;
				} catch {
					completed = true;
					return done();
				}
				completed = true;
				await mergedIterator?.return?.();
				await Promise.all(returnReaders.map((returnReader) => returnReader()));
				return done();
			},
		};
		const output: AsyncIterable<StreamElement<T>> = {
			[Symbol.asyncIterator]: () => iterator,
		};
		return markAbortSafe(
			output,
			() =>
				assignedSubtasks.length > 0 &&
				initializedReaders === assignedSubtasks.length &&
				synchronousReaders === assignedSubtasks.length,
		);
	}

	private sourceNeedsProducerSubtask(sourceId: number): boolean {
		for (const node of this.nodes) {
			const inputIndex = node.parents.indexOf(sourceId);
			if (inputIndex < 0 || node.parallelism === 1) continue;
			const partitioning =
				node.inputPartitionings?.[inputIndex] ?? node.inputPartitioning;
			if (
				partitioning === undefined ||
				partitioning === "forward" ||
				partitioning === "rebalance" ||
				partitioning === "rescale"
			) {
				return true;
			}
		}
		for (const sink of this.sinks) {
			if (sink.nodeId !== sourceId || sink.parallelism === 1) continue;
			const partitioning = sink.inputPartitioner?.kind;
			if (
				partitioning === undefined ||
				partitioning === "forward" ||
				partitioning === "rebalance" ||
				partitioning === "rescale"
			) {
				return true;
			}
		}
		return false;
	}
}

function withOperatorMetricGroup(
	context: SourceContext,
	operatorId: number,
	operatorName: string,
	maxParallelism?: number,
	operatorParallelism?: number,
): SourceContext {
	return {
		...context,
		...(maxParallelism !== undefined && { maxParallelism }),
		...(operatorParallelism !== undefined && { operatorParallelism }),
		metricGroup: operatorMetricGroup(
			context.metricGroup,
			operatorId,
			operatorName,
		),
	};
}

function withSubtaskMetricGroup(
	context: SourceContext,
	subtaskIndex: number | undefined,
): SourceContext {
	return {
		...context,
		...(subtaskIndex !== undefined && { subtaskIndex }),
		metricGroup: subtaskMetricGroup(context.metricGroup, subtaskIndex),
	};
}

function defaultOperatorUid(nodeId: number): string {
	return `auto-${nodeId}`;
}

function sourceSplitMetadata(
	splitId: unknown,
	sourceOperatorId: number,
	sourceSubtaskIndex: number,
): {
	readonly sourceSplitId?: string;
	readonly sourceOperatorId?: number;
	readonly sourceSubtaskIndex?: number;
} {
	if (splitId === undefined) return {};
	if (typeof splitId !== "string" || splitId.length === 0) {
		throw new TypeError("Source split IDs must be non-empty strings");
	}
	return { sourceSplitId: splitId, sourceOperatorId, sourceSubtaskIndex };
}

function isParallelCheckpointableStreamSource<T>(
	source: StreamSource<T>,
): source is ParallelCheckpointableStreamSource<T> {
	return (
		typeof source !== "function" &&
		typeof (source as Partial<ParallelCheckpointableStreamSource<T>>)
			.createSubtaskSources === "function"
	);
}

function finalCheckpointId(
	pendingCheckpointId: bigint | undefined,
	reader: ReturnType<CheckpointTriggerCoordinator["subscribe"]> | undefined,
	coordinator: CheckpointTriggerCoordinator,
): bigint {
	return (
		pendingCheckpointId ??
		reader?.pendingCheckpointId ??
		coordinator.requestCheckpoint()
	);
}

async function raceSourceWithCheckpoint<T>(
	source: Promise<IteratorResult<T>>,
	triggerReader: CheckpointTriggerReader,
): Promise<
	| { readonly kind: "source"; readonly result: IteratorResult<T> }
	| { readonly kind: "checkpoint-request"; readonly checkpointId: bigint }
> {
	const waitController = new AbortController();
	try {
		return await Promise.race([
			source.then((result) => ({ kind: "source" as const, result })),
			triggerReader
				.waitForCheckpoint(waitController.signal)
				.then((checkpointId) => ({
					kind: "checkpoint-request" as const,
					checkpointId,
				})),
		]);
	} finally {
		waitController.abort(new Error("Source read completed before checkpoint"));
	}
}

async function nextSourceValue<T>(
	readNext: () => Promise<IteratorResult<T>>,
	signal: AbortSignal,
): Promise<IteratorResult<T>> {
	signal.throwIfAborted();
	const next = readNext();
	let onAbort!: () => void;
	const aborted = new Promise<never>((_resolve, reject) => {
		onAbort = () => reject(signal.reason);
		signal.addEventListener("abort", onAbort, { once: true });
	});
	try {
		return await Promise.race([next, aborted]);
	} finally {
		signal.removeEventListener("abort", onAbort);
	}
}

function sourceIterator<T>(input: StreamInput<T>): {
	readonly iterator: Iterator<T> | AsyncIterator<T>;
	readonly synchronous: boolean;
} {
	const asyncIterator = (input as AsyncIterable<T>)[Symbol.asyncIterator];
	return typeof asyncIterator === "function"
		? { iterator: asyncIterator.call(input), synchronous: false }
		: {
				iterator: (input as Iterable<T>)[Symbol.iterator](),
				synchronous: true,
			};
}

function observeRejection<T>(promise: Promise<T>): Promise<T> {
	promise.catch(() => {});
	return promise;
}
