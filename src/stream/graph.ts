import {
	asMaybeAsyncIterable,
	DETACHED_CLEANUP_GRACE_MS,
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
	StreamFastNextReader,
	StreamFastNextReaderSet,
} from "./async-iterable.js";
import { AsyncBroadcast } from "./async-broadcast.js";
import { isPromiseLike } from "./types.js";
import { checkpointStateKey } from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import {
	type CheckpointTriggerCoordinator,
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

/** How a one-input transform node runs. Every field is optional. */
export interface TransformNodeOptions<T, U> {
	/** Subtasks that run the node. Defaults to 1. */
	readonly parallelism?: number | undefined;
	/**
	 * Whether the runtime may run one copy of the transform per subtask.
	 * Operators that partition their own input leave it false.
	 */
	readonly parallelizable?: boolean | undefined;
	/** Redistributes the node's checkpoint state when parallelism changes. */
	readonly rescaleState?: StreamNodeStateRescaler | undefined;
	/** How records reach the node's subtasks. */
	readonly inputPartitioner?: StreamEdgePartitioner | undefined;
	/** Whether the transform records its own input and output metrics. */
	readonly manualIoMetrics?: boolean | undefined;
	readonly watermarkAlignment?: WatermarkAlignmentConfig | undefined;
	/** A per-element form of the transform that fused pipelines call directly. */
	readonly processElement?:
		| ((
				element: StreamElement<T>,
				context: SourceContext,
		  ) => MaybePromise<StreamElement<U> | undefined>)
		| undefined;
	/** Rewrites a record's value in place instead of allocating a new record. */
	readonly processElementInPlace?:
		| ((element: StreamRecord<T>, context: SourceContext) => MaybePromise<void>)
		| undefined;
	/** Whether `processElementInPlace` never returns a promise. */
	readonly processElementInPlaceSync?: boolean | undefined;
	/** What the node does with side outputs. Defaults to "drop". */
	readonly sideOutputMode?: StreamSideOutputMode | undefined;
}

/** How a two-input transform node runs. Every field is optional. */
export interface TwoInputTransformNodeOptions {
	/** Subtasks that run the node. Defaults to 1. */
	readonly parallelism?: number | undefined;
	/** Redistributes the node's checkpoint state when parallelism changes. */
	readonly rescaleState?: StreamNodeStateRescaler | undefined;
	/**
	 * How each input reaches the subtasks. Defaults to partitioning the first
	 * input and broadcasting the second.
	 */
	readonly inputDistributions?:
		| readonly [StreamInputDistribution, StreamInputDistribution]
		| undefined;
	/** What the node does with side outputs. Defaults to "drop". */
	readonly sideOutputMode?: StreamSideOutputMode | undefined;
}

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
				const trackProducerSubtask = this.nodeNeedsProducerSubtask(id);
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
					const output = readSourceInput(
						id,
						source,
						sourceContext,
						metrics,
						(safe) => (abortSafe = safe),
					);
					return markAbortSafe(output, () => abortSafe);
				}
				return readParallelSource(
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
		options: TransformNodeOptions<T, U> = {},
	): number {
		const {
			parallelism = 1,
			parallelizable = false,
			rescaleState,
			inputPartitioner,
			manualIoMetrics = false,
			watermarkAlignment,
			processElement,
			processElementInPlace,
			processElementInPlaceSync = false,
			sideOutputMode = "drop",
		} = options;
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
			create: (inputs, context) =>
				this.createTransformOutput(
					{
						id,
						name,
						inputId,
						nodeParallelism,
						parallelizable,
						inputPartitioner,
						manualIoMetrics,
						transform,
					},
					inputs,
					context,
				),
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
		options: TwoInputTransformNodeOptions = {},
	): number {
		const {
			parallelism = 1,
			rescaleState,
			inputDistributions = [{ kind: "partition" }, { kind: "broadcast" }],
			sideOutputMode = "drop",
		} = options;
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
			create: (inputs, context) =>
				this.createTwoInputOutput(
					{
						id,
						name,
						inputIds,
						nodeParallelism,
						inputDistributions,
						transform,
					},
					inputs,
					context,
				),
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
					`Operator ${node.name} runs at parallelism ${node.parallelism} and cannot ` +
						`change it after it is created. For a keyed operator, call ` +
						`setParallelism() on the KeyedStream before reduce(), aggregate(), ` +
						`process(), or a window`,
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

	private createTransformOutput<T, U>(
		spec: OneInputTransformSpec<T, U>,
		inputs: readonly AsyncIterable<StreamElement<unknown>>[],
		context: SourceContext,
	): AsyncIterable<StreamElement<unknown>> {
		const { id, name, nodeParallelism } = spec;
		const parallelism = nodeParallelism.value;
		const operatorContext = withOperatorMetricGroup(
			context,
			id,
			name,
			nodeParallelism.maxParallelism,
			parallelism,
		);
		const input = inputs[0] as AsyncIterable<StreamElement<T>> | undefined;
		if (!input) {
			throw new Error(`Operator ${name} has no input stream`);
		}
		const parentParallelism = this.parallelismOf(spec.inputId);
		const workerRuntime = operatorContext.workerRuntime;
		const distributed = (workerRuntime?.workerCount ?? 1) > 1;
		const localSubtasks = workerSubtaskIndices(
			workerRuntime,
			"operator",
			id,
			parallelism,
		);
		const partitioner =
			spec.inputPartitioner ??
			(parentParallelism === parallelism
				? ({ kind: "forward" } as const)
				: ({ kind: "rebalance" } as const));
		const partitionInput = () =>
			distributed
				? workerPartition(
						input,
						partitioner,
						parentParallelism,
						parallelism,
						operatorContext.signal,
						workerRuntime!,
						`operator-input-${id}`,
						"operator",
						id,
					)
				: partitionStream(
						input,
						partitioner,
						parentParallelism,
						parallelism,
						operatorContext.signal,
					);
		const runSubtask = (
			subtaskInput: AsyncIterable<StreamElement<T>>,
			subtaskContext: SourceContext,
			subtaskIndex: number | undefined,
		): AsyncIterable<StreamElement<unknown>> => {
			const metrics = spec.manualIoMetrics
				? undefined
				: createOperatorIoMetrics(
						subtaskMetricGroup(operatorContext.metricGroup, subtaskIndex),
						1,
					);
			const transformed = spec.transform(
				metrics ? observeOperatorInput(subtaskInput, metrics) : subtaskInput,
				subtaskContext,
			) as AsyncIterable<StreamElement<unknown>>;
			return metrics
				? observeOperatorOutput(transformed, metrics)
				: transformed;
		};
		if (!spec.parallelizable || parallelism === 1) {
			const subtaskInput =
				distributed || spec.inputPartitioner
					? (mergeStreamElements(partitionInput()) as AsyncIterable<
							StreamElement<T>
						>)
					: input;
			if (distributed && localSubtasks.length === 0) {
				return mergeStreamElements([]);
			}
			return runSubtask(
				subtaskInput,
				operatorContext,
				operatorContext.subtaskIndex,
			);
		}
		const subtaskInputs = partitionInput();
		const tagProducer = this.nodeNeedsProducerSubtask(id);
		return mergeStreamElements(
			localSubtasks.map((subtaskIndex) => {
				const output = runSubtask(
					subtaskInputs[subtaskIndex]!,
					{ ...operatorContext, subtaskIndex },
					subtaskIndex,
				);
				return tagProducer
					? withProducerSubtask(output, id, parallelism, subtaskIndex)
					: output;
			}),
		);
	}

	private createTwoInputOutput<T1, T2, U>(
		spec: TwoInputTransformSpec<T1, T2, U>,
		inputs: readonly AsyncIterable<StreamElement<unknown>>[],
		context: SourceContext,
	): AsyncIterable<StreamElement<unknown>> {
		const { id, name, nodeParallelism } = spec;
		const parallelism = nodeParallelism.value;
		const operatorContext = withOperatorMetricGroup(
			context,
			id,
			name,
			nodeParallelism.maxParallelism,
			parallelism,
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
		const distribute = <T>(
			input: AsyncIterable<StreamElement<T>>,
			inputIndex: 0 | 1,
		): readonly AsyncIterable<StreamElement<T>>[] =>
			distributeTwoInputStream(
				input,
				spec.inputDistributions[inputIndex],
				inputIndex,
				id,
				nodeParallelism,
				() => this.parallelismOf(spec.inputIds[inputIndex]),
				operatorContext,
			);
		const firstInputs = distribute(firstInput, 0);
		const secondInputs = distribute(secondInput, 1);
		const localSubtasks = workerSubtaskIndices(
			operatorContext.workerRuntime,
			"operator",
			id,
			parallelism,
		);
		if (operatorContext.workerRuntime?.schedule && localSubtasks.length === 0) {
			return mergeStreamElements([]);
		}
		const tagProducer = this.nodeNeedsProducerSubtask(id);
		return mergeStreamElements(
			localSubtasks.map((subtaskIndex) => {
				const metrics = createOperatorIoMetrics(
					subtaskMetricGroup(operatorContext.metricGroup, subtaskIndex),
					2,
				);
				const output = observeOperatorOutput(
					spec.transform(
						[
							observeOperatorInput(firstInputs[subtaskIndex]!, metrics, 0),
							observeOperatorInput(secondInputs[subtaskIndex]!, metrics, 1),
						],
						{ ...operatorContext, subtaskIndex },
					) as AsyncIterable<StreamElement<unknown>>,
					metrics,
				);
				return tagProducer
					? withProducerSubtask(output, id, parallelism, subtaskIndex)
					: output;
			}),
		);
	}

	private parallelismOf(nodeId: number): number {
		return this.nodes.find((candidate) => candidate.id === nodeId)!.parallelism;
	}

	/**
	 * Reports whether an edge leaving the node routes records by the subtask
	 * that produced them, so the node must tag its parallel outputs.
	 */
	/**
	 * Whether a consumer of the node routes records by their producer subtask.
	 * Tagging records costs a wrapper and a lookup per record, so other
	 * outputs skip it.
	 */
	private nodeNeedsProducerSubtask(nodeId: number): boolean {
		for (const node of this.nodes) {
			const inputIndex = node.parents.indexOf(nodeId);
			if (inputIndex < 0 || node.parallelism === 1) continue;
			const partitioning =
				node.inputPartitionings?.[inputIndex] ?? node.inputPartitioning;
			if (routesByProducerSubtask(partitioning)) return true;
		}
		for (const sink of this.sinks) {
			if (sink.nodeId !== nodeId || sink.parallelism === 1) continue;
			if (routesByProducerSubtask(sink.inputPartitioner?.kind)) return true;
		}
		return false;
	}
}

interface NodeParallelismSetting {
	value: number;
	maxParallelism: number;
	maxParallelismExplicit: boolean;
}

interface OneInputTransformSpec<T, U> {
	readonly id: number;
	readonly name: string;
	readonly inputId: number;
	readonly nodeParallelism: NodeParallelismSetting;
	readonly parallelizable: boolean;
	readonly inputPartitioner: StreamEdgePartitioner | undefined;
	readonly manualIoMetrics: boolean;
	readonly transform: (
		input: AsyncIterable<StreamElement<T>>,
		context: SourceContext,
	) => AsyncIterable<StreamElement<U>>;
}

interface TwoInputTransformSpec<T1, T2, U> {
	readonly id: number;
	readonly name: string;
	readonly inputIds: readonly [number, number];
	readonly nodeParallelism: NodeParallelismSetting;
	readonly inputDistributions: readonly [
		StreamInputDistribution,
		StreamInputDistribution,
	];
	readonly transform: (
		inputs: readonly [
			AsyncIterable<StreamElement<T1>>,
			AsyncIterable<StreamElement<T2>>,
		],
		context: SourceContext,
	) => AsyncIterable<StreamElement<U>>;
}

function routesByProducerSubtask(
	partitioning: StreamInputPartitioning | undefined,
): boolean {
	return (
		partitioning === undefined ||
		partitioning === "forward" ||
		partitioning === "rebalance" ||
		partitioning === "rescale"
	);
}

function distributeTwoInputStream<T>(
	input: AsyncIterable<StreamElement<T>>,
	distribution: StreamInputDistribution,
	inputIndex: 0 | 1,
	nodeId: number,
	nodeParallelism: NodeParallelismSetting,
	parentParallelism: () => number,
	context: SourceContext,
): readonly AsyncIterable<StreamElement<T>>[] {
	const parallelism = nodeParallelism.value;
	const workerRuntime =
		context.workerRuntime && context.workerRuntime.workerCount > 1
			? context.workerRuntime
			: undefined;
	if (distribution.kind === "broadcast") {
		if (workerRuntime) {
			return workerBroadcast(
				input,
				parallelism,
				context.signal,
				workerRuntime,
				`broadcast-input-${nodeId}-${inputIndex}`,
				nodeId,
			);
		}
		if (parallelism === 1) return [input];
		const broadcast = new AsyncBroadcast(input, parallelism, context.signal);
		return Array.from({ length: parallelism }, () => broadcast.subscribe());
	}
	if (distribution.kind === "keyed") {
		return workerRuntime
			? workerKeyedShuffle(
					input,
					parallelism,
					distribution.keySelector,
					context.signal,
					workerRuntime,
					`keyed-input-${nodeId}-${inputIndex}`,
					nodeId,
					nodeParallelism.maxParallelism,
				)
			: keyedShuffle(
					input,
					parallelism,
					distribution.keySelector,
					context.signal,
					nodeParallelism.maxParallelism,
				);
	}
	if (workerRuntime) {
		return workerPartition(
			input,
			distribution.partitioner ?? { kind: "rebalance" },
			parentParallelism(),
			parallelism,
			context.signal,
			workerRuntime,
			`partitioned-input-${nodeId}-${inputIndex}`,
			"operator",
			nodeId,
		);
	}
	if (distribution.partitioner) {
		return partitionStream(
			input,
			distribution.partitioner,
			parentParallelism(),
			parallelism,
			context.signal,
		);
	}
	if (parallelism === 1) return [input];
	return roundRobinShuffle(input, parallelism, context.signal);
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
	if (signal.aborted) {
		// The read itself aborted the job, so no abort event will follow.
		observeRejection(next);
		throw signal.reason;
	}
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

type SourceReadModeListener = (abortSafe: boolean) => void;

/** Everything a source reader needs to open and read one source subtask. */
interface SourceRead<T> {
	readonly id: number;
	readonly source: StreamSource<T>;
	readonly checkpointable: CheckpointableStreamSource<T> | undefined;
	readonly context: SourceContext;
	readonly metrics: OperatorIoMetrics | undefined;
	readonly onReadMode: SourceReadModeListener | undefined;
}

type SourceReadEvent<R> =
	| { readonly kind: "source"; readonly result: IteratorResult<R> }
	| { readonly kind: "checkpoint-request"; readonly checkpointId: bigint };

function readSourceInput<T>(
	id: number,
	source: StreamSource<T>,
	context: SourceContext,
	metrics?: OperatorIoMetrics,
	onReadMode?: SourceReadModeListener,
): AsyncIterable<StreamElement<T>> {
	const checkpointable =
		typeof source === "function"
			? undefined
			: (source as CheckpointableStreamSource<T>);
	const read: SourceRead<T> = {
		id,
		source,
		checkpointable,
		context,
		metrics,
		onReadMode,
	};
	if (checkpointable?.openWithCheckpoints) return readSourceEvents(read);
	if (context.checkpointingEnabled) return readCheckpointedRecords(read);
	return asMaybeAsyncIterable({
		[Symbol.asyncIterator]: () => new UncheckpointedSourceIterator(read),
	});
}

function openSourceInput<T>(
	read: SourceRead<T>,
): StreamInput<T> | Promise<StreamInput<T>> {
	const { checkpointable, context } = read;
	if (!checkpointable) {
		return (
			read.source as (
				context: SourceContext,
			) => StreamInput<T> | Promise<StreamInput<T>>
		)(context);
	}
	if (!checkpointable.open) {
		throw new Error(`Source ${read.id} does not provide an open function`);
	}
	return checkpointable.open(context);
}

async function closeSourceRead<T>(read: SourceRead<T>): Promise<void> {
	await read.checkpointable?.close?.(read.context);
}

/** Reads a source without checkpoints, synchronously when the input allows. */
class UncheckpointedSourceIterator<T> {
	private iterator: Iterator<T> | AsyncIterator<T> | undefined;
	private sourceFastNext: StreamFastNextReader<T> | undefined;
	private sourceFastNextAbortNeutral = false;
	private sourceFastNextNoFallback = false;
	private synchronous = false;
	private openStarted = false;
	private opening: Promise<void> | undefined;
	private finished = false;
	private closed = false;
	private fastClose: Promise<void> | undefined;
	private readonly signal: AbortSignal;
	private readonly metrics: OperatorIoMetrics | undefined;

	constructor(private readonly read: SourceRead<T>) {
		this.signal = read.context.signal;
		this.metrics = read.metrics;
	}

	get [STREAM_FAST_NEXT_RECORDS_ONLY](): boolean {
		return true;
	}

	get [STREAM_FAST_NEXT_NO_FALLBACK](): boolean {
		return this.sourceFastNextNoFallback && this.synchronous && !this.fastClose;
	}

	readonly [STREAM_FAST_NEXT] = (
		signal?: AbortSignal,
		abortChecked = false,
	): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined => {
		if (this.finished)
			return this.fastClose ? undefined : STREAM_FAST_NEXT_DONE;
		const readSignal = signal ?? this.signal;
		if (this.sourceFastNextNoFallback && this.synchronous) {
			if (!abortChecked && readSignal.aborted) throw readSignal.reason;
			const readFastNext = this.sourceFastNext!;
			const fastValue = readFastNext(readSignal, abortChecked);
			if (!this.sourceFastNextAbortNeutral && readSignal.aborted) {
				throw readSignal.reason;
			}
			if (fastValue === STREAM_FAST_NEXT_DONE) return this.finishFastSource();
			this.metrics?.recordRecordOutput();
			return { value: fastValue as T, timestamp: undefined };
		}
		if (!this.openStarted && isPromiseLike(this.open())) return undefined;
		if (!this.synchronous) return undefined;
		if (!abortChecked && readSignal.aborted) throw readSignal.reason;
		const readFastNext = this.sourceFastNext;
		if (readFastNext) {
			const fastValue = readFastNext(readSignal, abortChecked);
			if (!this.sourceFastNextAbortNeutral && readSignal.aborted) {
				throw readSignal.reason;
			}
			if (fastValue === STREAM_FAST_NEXT_DONE) return this.finishFastSource();
			if (fastValue !== undefined) return this.output(fastValue);
		}
		const result = (this.iterator as Iterator<T>).next();
		if (readSignal.aborted) throw readSignal.reason;
		if (result.done) return this.finishFastSource();
		return this.output(result.value);
	};

	next():
		| IteratorResult<StreamElement<T>>
		| Promise<IteratorResult<StreamElement<T>>> {
		if (this.finished) {
			const pendingClose = this.fastClose;
			if (pendingClose) {
				return pendingClose.then(() => {
					if (this.fastClose === pendingClose) this.fastClose = undefined;
					return doneResult<StreamElement<T>>();
				});
			}
			return doneResult();
		}
		const opened = this.open();
		if (isPromiseLike(opened)) return opened.then(() => this.next());
		if (!this.synchronous) return this.nextAsync();
		const signal = this.signal;
		try {
			signal.throwIfAborted();
			const result = (this.iterator as Iterator<T>).next();
			signal.throwIfAborted();
			if (result.done) {
				this.finished = true;
				return this.close(false).then(() => doneResult());
			}
			return { value: this.output(result.value), done: false };
		} catch (error) {
			this.finished = true;
			return this.close(true).then(() => {
				throw error;
			});
		}
	}

	async return(): Promise<IteratorResult<StreamElement<T>>> {
		if (!this.openStarted) {
			this.finished = true;
			return doneResult();
		}
		try {
			await this.opening;
		} catch {
			this.finished = true;
			return doneResult();
		}
		this.finished = true;
		try {
			await this.fastClose;
		} catch {
			// Preserve the original source or execution failure.
		}
		await this.close(true);
		return doneResult();
	}

	private output(value: T): StreamElement<T> {
		this.metrics?.recordRecordOutput();
		return { value, timestamp: undefined };
	}

	private async nextAsync(): Promise<IteratorResult<StreamElement<T>>> {
		const signal = this.signal;
		try {
			if (signal.aborted) throw signal.reason;
			const iterator = this.iterator!;
			const result = await nextSourceValue(
				() => Promise.resolve(iterator.next()),
				signal,
			);
			if (signal.aborted) throw signal.reason;
			if (result.done) {
				this.finished = true;
				await this.close(false);
				return doneResult();
			}
			return { value: this.output(result.value), done: false };
		} catch (error) {
			this.finished = true;
			await this.close(true);
			throw error;
		}
	}

	private open(): void | Promise<void> {
		if (this.openStarted) return this.opening;
		this.openStarted = true;
		try {
			const input = openSourceInput(this.read);
			if (isPromiseLike(input)) {
				this.opening = Promise.resolve(input)
					.then((openedInput) => {
						this.initialize(openedInput);
						this.opening = undefined;
					})
					.catch((error: unknown) => this.failOpen(error));
			} else {
				this.initialize(input);
			}
		} catch (error) {
			this.opening = this.failOpen(error);
		}
		// A fast read can start the open and return before anyone awaits it.
		if (this.opening) observeRejection(this.opening);
		return this.opening;
	}

	private async failOpen(error: unknown): Promise<never> {
		this.read.onReadMode?.(false);
		await this.close(false);
		throw error;
	}

	private initialize(input: StreamInput<T>): void {
		const opened = sourceIterator(input);
		this.iterator = opened.iterator;
		const fastIterator = opened.iterator as StreamFastNextIterator<T>;
		this.sourceFastNext = fastIterator[STREAM_FAST_NEXT];
		this.sourceFastNextAbortNeutral =
			fastIterator[STREAM_FAST_NEXT_ABORT_NEUTRAL] === true;
		this.sourceFastNextNoFallback =
			fastIterator[STREAM_FAST_NEXT_NO_FALLBACK] === true &&
			this.sourceFastNext !== undefined &&
			this.read.checkpointable?.close === undefined;
		this.synchronous = opened.synchronous;
		this.read.onReadMode?.(this.synchronous);
	}

	private finishFastSource(): typeof STREAM_FAST_NEXT_DONE | undefined {
		this.finished = true;
		const closing = this.read.checkpointable?.close?.(this.read.context);
		this.closed = true;
		if (!isPromiseLike(closing)) return STREAM_FAST_NEXT_DONE;
		// The close can fail before the reader asks for the end of the input.
		this.fastClose = observeRejection(
			Promise.resolve(closing).then(() => undefined),
		);
		return undefined;
	}

	private async close(returnIterator: boolean): Promise<void> {
		if (this.closed) return;
		this.closed = true;
		if (returnIterator) {
			await returnSourceIterator(this.iterator, this.read.context.signal);
		}
		await closeSourceRead(this.read);
	}
}

/** Checkpoint barrier bookkeeping shared by the checkpointed source readers. */
class SourceCheckpointSession<T> {
	pendingCheckpointId: bigint | undefined;
	private safeState: unknown;
	private hasSafeState = false;
	private recordsSinceSafeState = false;
	/** The checkpoint of the last barrier this source emitted. */
	private lastBarrierId: bigint | undefined;

	private constructor(
		private readonly read: SourceRead<T>,
		private readonly stateKey: string,
		private readonly triggerCoordinator:
			| CheckpointTriggerCoordinator
			| undefined,
		private readonly triggerReader: CheckpointTriggerReader | undefined,
		private readonly unregisterCheckpointListener: (() => void) | undefined,
	) {}

	/** Restores the source and subscribes it to checkpoint requests. */
	static async open<T>(
		read: SourceRead<T>,
	): Promise<SourceCheckpointSession<T>> {
		const { checkpointable, context } = read;
		const stateKey = checkpointStateKey(
			"source",
			read.id,
			context.subtaskIndex,
		);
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
			await closeSourceRead(read).catch(() => {});
			throw new Error(
				`Source ${read.id} must implement checkpoint snapshot and restore support`,
			);
		}
		const triggerReader = triggerCoordinator?.subscribe();
		if (context.checkpointingEnabled) {
			try {
				await checkpointable!.restoreState(
					context.restoredState.get(stateKey),
					context,
				);
			} catch (error) {
				triggerReader?.close(error);
				await closeSourceRead(read).catch(() => {});
				throw error;
			}
		}
		return new SourceCheckpointSession(
			read,
			stateKey,
			triggerCoordinator,
			triggerReader,
			triggerCoordinator && checkpointable
				? registerSourceCheckpointListener(
						triggerCoordinator,
						checkpointable,
						context,
					)
				: undefined,
		);
	}

	/** Whether the saved state covers exactly the records emitted so far. */
	get safeStateIsCurrent(): boolean {
		return this.hasSafeState && !this.recordsSinceSafeState;
	}

	/** Runs a source opening step and releases the session when it fails. */
	async openInput<I>(open: () => I | Promise<I>): Promise<I> {
		try {
			return await open();
		} catch (error) {
			await this.abort(error);
			throw error;
		}
	}

	/** Releases the session after a startup failure, keeping that failure. */
	async abort(
		error: unknown,
		iterator?: Iterator<unknown> | AsyncIterator<unknown>,
	): Promise<void> {
		this.triggerReader?.close(error);
		await returnSourceIterator(iterator, this.read.context.signal);
		this.unregisterCheckpointListener?.();
		await closeSourceRead(this.read).catch(() => {});
	}

	/** Releases the session once reading stops. */
	async finish(
		iterator: Iterator<unknown> | AsyncIterator<unknown>,
		sourceFinished: boolean,
	): Promise<void> {
		this.triggerReader?.close();
		if (!sourceFinished) {
			await returnSourceIterator(iterator, this.read.context.signal);
		}
		this.unregisterCheckpointListener?.();
		await closeSourceRead(this.read);
	}

	/** Takes a checkpoint request that arrived while the source was busy. */
	capturePending(): bigint | undefined {
		if (this.pendingCheckpointId === undefined) {
			this.pendingCheckpointId = this.triggerReader?.pendingCheckpointId;
		}
		return this.pendingCheckpointId;
	}

	/** Waits for the next source result or a checkpoint request. */
	readEvent<R>(next: Promise<IteratorResult<R>>): Promise<SourceReadEvent<R>> {
		return this.pendingCheckpointId === undefined && this.triggerReader
			? raceSourceWithCheckpoint(next, this.triggerReader)
			: next.then((result) => ({ kind: "source" as const, result }));
	}

	markRecordEmitted(): void {
		this.recordsSinceSafeState = true;
	}

	async snapshot(checkpointId?: bigint): Promise<void> {
		this.safeState = cloneSourceState(
			await this.read.checkpointable!.snapshotState(
				this.read.context,
				checkpointId,
			),
		);
		this.hasSafeState = true;
		this.recordsSinceSafeState = false;
	}

	/** Emits a barrier that carries the saved state. */
	barrier(checkpointId: bigint): StreamElement<T> {
		return this.emitBarrier(checkpointId, this.safeState, false);
	}

	/** Snapshots the finished source and emits its final barrier. */
	async terminalBarrier(): Promise<StreamElement<T>> {
		const checkpointId = await this.finalCheckpointId();
		const state = await this.read.checkpointable!.snapshotState(
			this.read.context,
			checkpointId,
		);
		return this.emitBarrier(checkpointId, state, true);
	}

	output(element: StreamElement<T>): StreamElement<T> {
		this.read.metrics?.recordOutput(element);
		return element;
	}

	/**
	 * Picks the checkpoint for the final barrier. A source emits at most one
	 * barrier per checkpoint, so when the active checkpoint is one it already
	 * emitted (another source started it), the final barrier waits for that
	 * checkpoint to settle and joins the next one.
	 */
	private async finalCheckpointId(): Promise<bigint> {
		const pending =
			this.pendingCheckpointId ?? this.triggerReader?.pendingCheckpointId;
		if (pending !== undefined) return pending;
		const coordinator = this.triggerCoordinator!;
		let checkpointId = coordinator.requestCheckpoint();
		while (
			this.lastBarrierId !== undefined &&
			checkpointId <= this.lastBarrierId
		) {
			try {
				await coordinator.waitForCompletion(checkpointId);
			} catch (error) {
				// An expired or aborted checkpoint makes room for the next one;
				// a closed coordinator fails the source.
				if (!coordinator.isOpen()) throw error;
			}
			checkpointId = coordinator.requestCheckpoint();
		}
		return checkpointId;
	}

	private emitBarrier(
		checkpointId: bigint,
		state: unknown,
		isTerminal: boolean,
	): StreamElement<T> {
		if (this.triggerReader?.pendingCheckpointId === checkpointId) {
			this.triggerReader.markHandled(checkpointId);
		}
		this.pendingCheckpointId = undefined;
		this.lastBarrierId = checkpointId;
		return this.output({
			kind: "checkpoint",
			checkpointId,
			states: new Map([[this.stateKey, cloneSourceState(state)]]),
			...(isTerminal && { isTerminal: true as const }),
		});
	}
}

function registerSourceCheckpointListener<T>(
	coordinator: CheckpointTriggerCoordinator,
	source: CheckpointableStreamSource<T>,
	context: SourceContext,
): (() => void) | undefined {
	const { notifyCheckpointComplete, notifyCheckpointAborted } = source;
	if (!notifyCheckpointComplete && !notifyCheckpointAborted) return undefined;
	return coordinator.registerCheckpointListener({
		...(notifyCheckpointComplete && {
			notifyCheckpointComplete: (checkpointId: bigint) =>
				notifyCheckpointComplete.call(source, checkpointId, context),
		}),
		...(notifyCheckpointAborted && {
			notifyCheckpointAborted: (checkpointId: bigint) =>
				notifyCheckpointAborted.call(source, checkpointId, context),
		}),
	});
}

/** Reads a source that reports its own checkpoint-safe positions. */
async function* readSourceEvents<T>(
	read: SourceRead<T>,
): AsyncGenerator<StreamElement<T>, void, unknown> {
	const { id, context } = read;
	const checkpointable = read.checkpointable!;
	const session = await SourceCheckpointSession.open(read);
	read.onReadMode?.(false);
	const iterator = await session.openInput(
		async () =>
			sourceIterator(await checkpointable.openWithCheckpoints!(context))
				.iterator,
	);
	const checkpointing = Boolean(context.checkpointingEnabled);
	const snapshotOnRequest = checkpointable.checkpointMode === "request";
	const subtaskIndex = context.subtaskIndex ?? 0;
	let sourceFinished = false;
	try {
		let next = prefetchSourceValue(iterator, context.signal);
		while (true) {
			context.signal.throwIfAborted();
			const event = await session.readEvent(next);
			context.signal.throwIfAborted();
			if (event.kind === "checkpoint-request") {
				session.pendingCheckpointId = event.checkpointId;
				if (snapshotOnRequest) await session.snapshot(event.checkpointId);
				if (snapshotOnRequest || session.safeStateIsCurrent) {
					yield session.barrier(event.checkpointId);
				}
				continue;
			}
			session.capturePending();
			if (event.result.done) {
				sourceFinished = true;
				break;
			}
			const sourceEvent = event.result.value;
			if (sourceEvent.kind === "checkpoint") {
				if (checkpointing) {
					await session.snapshot(session.pendingCheckpointId);
					const pending = session.capturePending();
					if (pending !== undefined) yield session.barrier(pending);
				}
			} else {
				const isRecord = sourceEvent.kind === "record";
				if (isRecord && checkpointing && session.safeStateIsCurrent) {
					const pending = session.capturePending();
					if (pending !== undefined) yield session.barrier(pending);
				}
				const element = sourceEventElement(sourceEvent, id, subtaskIndex);
				if (isRecord) session.markRecordEmitted();
				yield session.output(element);
				const pending = session.capturePending();
				if (snapshotOnRequest && pending !== undefined) {
					await session.snapshot(pending);
					yield session.barrier(pending);
				}
			}
			session.capturePending();
			next = prefetchSourceValue(iterator, context.signal);
		}
		if (checkpointing) yield await session.terminalBarrier();
	} finally {
		await session.finish(iterator, sourceFinished);
	}
}

function sourceEventElement<T>(
	event: StreamSourceEvent<T>,
	sourceId: number,
	subtaskIndex: number,
): StreamElement<T> {
	switch (event.kind) {
		case "record":
			return {
				value: event.value,
				timestamp: event.timestamp,
				...sourceSplitMetadata(event.splitId, sourceId, subtaskIndex),
			};
		case "watermark":
			return {
				kind: "watermark",
				timestamp: event.timestamp,
				...sourceSplitMetadata(event.splitId, sourceId, subtaskIndex),
			};
		case "watermark-status":
			return {
				kind: "watermark-status",
				status: event.status,
				...sourceSplitMetadata(event.splitId, sourceId, subtaskIndex),
			};
		default:
			throw new Error(`Source ${sourceId} emitted an invalid source event`);
	}
}

/**
 * Reads a plain checkpointed source and emits a barrier for each checkpoint
 * request. A barrier carries the state for exactly the records before it.
 *
 * The source is snapshotted when a barrier needs it, not for each record,
 * because a synchronous read cannot overlap a request. An asynchronous read
 * can stay pending through a request. Unless the source declares that its
 * snapshot is safe at any time (`checkpointMode: "request"`), the reader
 * snapshots before each asynchronous read so that the barrier can be emitted
 * without waiting for that read.
 */
async function* readCheckpointedRecords<T>(
	read: SourceRead<T>,
): AsyncGenerator<StreamElement<T>, void, unknown> {
	const { context } = read;
	const session = await SourceCheckpointSession.open(read);
	const { iterator, synchronous } = await session.openInput(async () =>
		sourceIterator(await openSourceInput(read)),
	);
	read.onReadMode?.(false);
	try {
		await session.snapshot();
	} catch (error) {
		await session.abort(error, iterator);
		throw error;
	}
	const checkpointMode = read.checkpointable!.checkpointMode;
	const barrierOnRequest = checkpointMode !== "end";
	let sourceFinished = false;
	try {
		if (synchronous) {
			const syncIterator = iterator as Iterator<T>;
			while (true) {
				context.signal.throwIfAborted();
				const pending = session.capturePending();
				if (pending !== undefined && barrierOnRequest) {
					if (!session.safeStateIsCurrent) await session.snapshot(pending);
					yield session.barrier(pending);
					continue;
				}
				const result = syncIterator.next();
				context.signal.throwIfAborted();
				if (result.done) {
					sourceFinished = true;
					break;
				}
				session.markRecordEmitted();
				yield session.output({ value: result.value, timestamp: undefined });
			}
		} else {
			const snapshotBeforeRead = checkpointMode === undefined;
			let next = prefetchSourceValue(iterator, context.signal);
			while (true) {
				context.signal.throwIfAborted();
				const event = await session.readEvent(next);
				if (event.kind === "checkpoint-request") {
					session.pendingCheckpointId = event.checkpointId;
					if (barrierOnRequest) {
						if (!session.safeStateIsCurrent) {
							await session.snapshot(event.checkpointId);
						}
						yield session.barrier(event.checkpointId);
					}
					continue;
				}
				session.capturePending();
				if (event.result.done) {
					sourceFinished = true;
					break;
				}
				context.signal.throwIfAborted();
				if (snapshotBeforeRead) {
					await session.snapshot(session.pendingCheckpointId);
				} else {
					session.markRecordEmitted();
				}
				yield session.output({
					value: event.result.value,
					timestamp: undefined,
				});
				const pending = session.capturePending();
				if (pending !== undefined && barrierOnRequest) {
					if (!session.safeStateIsCurrent) await session.snapshot(pending);
					yield session.barrier(pending);
				}
				next = prefetchSourceValue(iterator, context.signal);
			}
		}
		yield await session.terminalBarrier();
	} finally {
		await session.finish(iterator, sourceFinished);
	}
}

/** Reads the subtasks of a parallel source that run on this worker. */
function readParallelSource<T>(
	id: number,
	source: ParallelCheckpointableStreamSource<T>,
	parallelism: number,
	context: SourceContext,
	assignedSubtasks: readonly number[],
	trackProducerSubtask: boolean,
): AsyncIterable<StreamElement<T>> {
	const reader = new ParallelSourceReader(
		id,
		source,
		parallelism,
		context,
		assignedSubtasks,
		trackProducerSubtask,
	);
	const output: AsyncIterable<StreamElement<T>> = {
		[Symbol.asyncIterator]: () => reader as AsyncIterator<StreamElement<T>>,
	};
	return markAbortSafe(output, () => reader.readsWithoutAbortRace());
}

/**
 * Merges the readers of a parallel source. When every reader can read
 * records synchronously, records are taken round-robin from the readers
 * without going through the generic stream merge.
 */
class ParallelSourceReader<T> {
	private initializedReaders = 0;
	private synchronousReaders = 0;
	private initializationStarted = false;
	private initialization: Promise<void> | undefined;
	private mergedIterator: AsyncIterator<StreamElement<T>> | undefined;
	private mergedFastNext: StreamFastNextReader<StreamElement<T>> | undefined;
	private readerFastNexts: (
		| StreamFastNextReader<StreamElement<T>>
		| undefined
	)[] = [];
	private directFastReaders:
		| StreamFastNextReaderSet<StreamElement<T>>
		| undefined;
	private prefetchedElements: (StreamElement<T> | undefined)[] = [];
	private hasPrefetchedElements = new Uint8Array(0);
	private prefetchedErrors: unknown[] = [];
	private hasPrefetchedErrors = new Uint8Array(0);
	private returnReaders: (() => Promise<void>)[] = [];
	private directSourceMerge = false;
	private nextDirectSource = 0;
	private directRecordsRemaining = 0;
	private endedDirectSources = new Uint8Array(0);
	private endedDirectSourceCount = 0;
	private directSourceNoFallback = false;
	private readersProduceRecordsOnly = false;
	private completed = false;

	constructor(
		private readonly id: number,
		private readonly source: ParallelCheckpointableStreamSource<T>,
		private readonly parallelism: number,
		private readonly context: SourceContext,
		private readonly assignedSubtasks: readonly number[],
		private readonly trackProducerSubtask: boolean,
	) {}

	readonly [STREAM_FAST_NEXT_CHECKS_ABORT] = true;

	get [STREAM_FAST_NEXT_RECORDS_ONLY](): boolean {
		return this.readersProduceRecordsOnly;
	}

	get [STREAM_FAST_NEXT_NO_FALLBACK](): boolean {
		return this.directSourceMerge && this.directSourceNoFallback;
	}

	get [STREAM_FAST_NEXT_READERS]():
		| StreamFastNextReaderSet<StreamElement<T>>
		| undefined {
		return this.directSourceNoFallback ? this.directFastReaders : undefined;
	}

	readsWithoutAbortRace(): boolean {
		const assigned = this.assignedSubtasks.length;
		return (
			assigned > 0 &&
			this.initializedReaders === assigned &&
			this.synchronousReaders === assigned
		);
	}

	readonly next = ():
		| IteratorResult<StreamElement<T>>
		| Promise<IteratorResult<StreamElement<T>>> => {
		if (this.completed) return doneResult();
		let initialized: void | Promise<void>;
		try {
			initialized = this.initialize();
		} catch (error) {
			this.completed = true;
			return Promise.reject(error);
		}
		if (isPromiseLike(initialized)) {
			return initialized.then(
				() => this.next(),
				(error: unknown) => {
					this.completed = true;
					throw error;
				},
			);
		}
		try {
			let directElement:
				| StreamElement<T>
				| typeof STREAM_FAST_NEXT_DONE
				| undefined;
			if (this.directSourceMerge) {
				const signal = this.context.signal;
				if (signal.aborted) throw signal.reason;
				directElement = this.takeDirectRecord(signal);
			}
			if (directElement === STREAM_FAST_NEXT_DONE) {
				this.completed = true;
				return doneResult();
			}
			if (directElement !== undefined) {
				return { value: directElement, done: false };
			}
			const result = readStreamIteratorNext(this.mergedIterator!);
			if (isPromiseLike(result)) {
				return Promise.resolve(result).then(
					(ready) => {
						if (ready.done) this.completed = true;
						return ready;
					},
					(error: unknown) => {
						this.completed = true;
						throw error;
					},
				);
			}
			if (result.done) this.completed = true;
			return result;
		} catch (error) {
			this.completed = true;
			return Promise.reject(error);
		}
	};

	readonly [STREAM_FAST_NEXT] = (
		signal?: AbortSignal,
	): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined => {
		if (this.completed) return STREAM_FAST_NEXT_DONE;
		const readSignal = signal ?? this.context.signal;
		if (readSignal.aborted) throw readSignal.reason;
		if (
			!this.initializationStarted &&
			isPromiseLike(this.initialize(readSignal))
		) {
			return undefined;
		}
		if (this.directSourceMerge) {
			const directElement =
				this.directSourceNoFallback && this.directRecordsRemaining === 0
					? this.readNextDirectSource(readSignal)
					: this.takeDirectRecord(readSignal);
			if (directElement === STREAM_FAST_NEXT_DONE) {
				this.completed = true;
				return STREAM_FAST_NEXT_DONE;
			}
			if (directElement !== undefined) return directElement;
		}
		const mergedFastNext = this.mergedFastNext;
		if (!mergedFastNext) return undefined;
		const result = mergedFastNext();
		if (result === STREAM_FAST_NEXT_DONE) this.completed = true;
		return result;
	};

	async return(): Promise<IteratorResult<StreamElement<T>>> {
		if (!this.initializationStarted) {
			this.completed = true;
			return doneResult();
		}
		try {
			await this.initialization;
		} catch {
			this.completed = true;
			return doneResult();
		}
		this.completed = true;
		await this.mergedIterator?.return?.();
		await Promise.all(this.returnReaders.map((returnReader) => returnReader()));
		return doneResult();
	}

	private initialize(signal?: AbortSignal): void | Promise<void> {
		if (this.initializationStarted) return this.initialization;
		this.initializationStarted = true;
		const { context, id } = this;
		const readSignal = signal ?? context.signal;
		if (readSignal.aborted) throw readSignal.reason;
		if (context.signal.aborted) throw context.signal.reason;
		if (context.checkpointingEnabled && this.source.supportsRestore === false) {
			throw new Error(`Source ${id} does not support checkpoint restoration`);
		}
		const sources = this.source.createSubtaskSources(
			this.parallelism,
			{ ...context, operatorId: id },
			this.restoredSubtaskStates(),
		);
		if (!isPromiseLike(sources)) {
			this.initializeReaders(sources, readSignal);
			return;
		}
		// A fast read can start initialization and return before anyone awaits it.
		this.initialization = observeRejection(
			Promise.resolve(sources).then((resolved) => {
				this.initializeReaders(resolved, readSignal);
				this.initialization = undefined;
			}),
		);
		return this.initialization;
	}

	private restoredSubtaskStates(): unknown[] {
		const { context, id, parallelism } = this;
		return Array.from({ length: parallelism }, (_, subtaskIndex) => {
			const subtaskStateKey = checkpointStateKey("source", id, subtaskIndex);
			if (context.restoredState.has(subtaskStateKey)) {
				return context.restoredState.get(subtaskStateKey);
			}
			return parallelism === 1 && subtaskIndex === 0
				? context.restoredState.get(checkpointStateKey("source", id))
				: undefined;
		});
	}

	private initializeReaders(
		sources: readonly CheckpointableStreamSource<T>[],
		readerSignal: AbortSignal,
	): void {
		if (readerSignal.aborted) throw readerSignal.reason;
		if (this.context.signal.aborted) throw this.context.signal.reason;
		if (sources.length !== this.parallelism) {
			throw new Error(
				`Source ${this.id} created ${sources.length} reader sources for ` +
					`parallelism ${this.parallelism}`,
			);
		}
		const readers = this.assignedSubtasks.map((subtaskIndex) =>
			this.openReader(sources, subtaskIndex),
		);
		const readerIterators = readers.map(
			(reader) =>
				reader[Symbol.asyncIterator]() as AsyncIterator<StreamElement<T>> &
					StreamFastNextIterator<StreamElement<T>>,
		);
		this.readersProduceRecordsOnly = readerIterators.every(
			(reader) => reader[STREAM_FAST_NEXT_RECORDS_ONLY] === true,
		);
		this.readerFastNexts = readerIterators.map(
			(reader) => reader[STREAM_FAST_NEXT],
		);
		const readerCount = readerIterators.length;
		this.prefetchedElements = new Array(readerCount);
		this.hasPrefetchedElements = new Uint8Array(readerCount);
		this.prefetchedErrors = new Array(readerCount);
		this.hasPrefetchedErrors = new Uint8Array(readerCount);
		this.endedDirectSources = new Uint8Array(readerCount);
		this.endedDirectSourceCount = 0;
		this.returnReaders = [];
		const sharedReaders = readerIterators.map((reader, index) =>
			this.sharedReader(reader, index),
		);
		this.directSourceMerge = this.prefetchDirectRecords(readerSignal);
		this.directRecordsRemaining = this.directSourceMerge ? readerCount : 0;
		this.directSourceNoFallback =
			this.directSourceMerge &&
			readerIterators.every(
				(reader) => reader[STREAM_FAST_NEXT_NO_FALLBACK] === true,
			);
		this.directFastReaders = this.directSourceNoFallback
			? this.createDirectFastReaders()
			: undefined;
		this.mergedIterator =
			mergeStreamElements(sharedReaders)[Symbol.asyncIterator]();
		this.mergedFastNext = (
			this.mergedIterator as StreamFastNextIterator<StreamElement<T>>
		)[STREAM_FAST_NEXT];
	}

	private openReader(
		sources: readonly CheckpointableStreamSource<T>[],
		subtaskIndex: number,
	): AsyncIterable<StreamElement<T>> {
		const subtaskSource = sources[subtaskIndex];
		if (!subtaskSource) {
			throw new Error(`Source ${this.id} is missing reader ${subtaskIndex}`);
		}
		const sourceContext = withSubtaskMetricGroup(this.context, subtaskIndex);
		const reader = readSourceInput(
			this.id,
			subtaskSource,
			sourceContext,
			createOperatorIoMetrics(sourceContext.metricGroup!, 0),
			(abortSafe) => {
				this.initializedReaders += 1;
				if (abortSafe) this.synchronousReaders += 1;
			},
		);
		return this.trackProducerSubtask
			? withProducerSubtask(reader, this.id, this.parallelism, subtaskIndex)
			: reader;
	}

	/** Wraps a reader so the merge first sees what the direct merge prefetched. */
	private sharedReader(
		reader: AsyncIterator<StreamElement<T>>,
		index: number,
	): AsyncIterable<StreamElement<T>> {
		let returnPromise: Promise<void> | undefined;
		const returnReader = (): Promise<void> => {
			returnPromise ??= Promise.resolve(reader.return?.()).then(
				() => undefined,
			);
			return returnPromise;
		};
		this.returnReaders.push(returnReader);
		const iterator = {
			next: ():
				| IteratorResult<StreamElement<T>>
				| Promise<IteratorResult<StreamElement<T>>> => {
				if (this.hasPrefetchedErrors[index]) {
					this.hasPrefetchedErrors[index] = 0;
					const error = this.prefetchedErrors[index];
					this.prefetchedErrors[index] = undefined;
					throw error;
				}
				if (this.hasPrefetchedElements[index]) {
					this.hasPrefetchedElements[index] = 0;
					const element = this.prefetchedElements[index]!;
					this.prefetchedElements[index] = undefined;
					return { value: element, done: false };
				}
				return reader.next();
			},
			async return() {
				await returnReader();
				return { value: undefined, done: true };
			},
		};
		return asMaybeAsyncIterable({ [Symbol.asyncIterator]: () => iterator });
	}

	/** Reads one record from each reader to see if the direct merge applies. */
	private prefetchDirectRecords(readerSignal: AbortSignal): boolean {
		const fastNexts = this.readerFastNexts;
		if (
			this.context.checkpointingEnabled ||
			this.trackProducerSubtask ||
			fastNexts.length === 0 ||
			!fastNexts.every((fastNext) => fastNext !== undefined)
		) {
			return false;
		}
		for (let index = 0; index < fastNexts.length; index += 1) {
			let element: StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined;
			try {
				element = fastNexts[index]!(readerSignal, true);
			} catch (error) {
				this.prefetchedErrors[index] = error;
				this.hasPrefetchedErrors[index] = 1;
				return false;
			}
			if (element === undefined || element === STREAM_FAST_NEXT_DONE) {
				return false;
			}
			this.prefetchedElements[index] = element;
			this.hasPrefetchedElements[index] = 1;
			if ("kind" in element) return false;
		}
		return true;
	}

	private createDirectFastReaders(): StreamFastNextReaderSet<StreamElement<T>> {
		const reader = this;
		return {
			readers: this.readerFastNexts.map((readFastNext) => readFastNext!),
			get nextIndex() {
				return reader.nextDirectSource;
			},
			get prefetchedCount() {
				return reader.directRecordsRemaining;
			},
			takePrefetched(index) {
				if (!reader.hasPrefetchedElements[index]) return undefined;
				reader.hasPrefetchedElements[index] = 0;
				const element = reader.prefetchedElements[index]!;
				reader.prefetchedElements[index] = undefined;
				reader.directRecordsRemaining -= 1;
				return element;
			},
		};
	}

	/** Reads the next reader in turn while no record is prefetched. */
	private readNextDirectSource(
		signal: AbortSignal,
	): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined {
		const sourceCount = this.readerFastNexts.length;
		const index = this.nextDirectSource;
		if (this.endedDirectSources[index]) return this.takeDirectRecord(signal);
		const element = this.readerFastNexts[index]!(signal, true);
		this.nextDirectSource = index + 1 === sourceCount ? 0 : index + 1;
		if (element === undefined) {
			this.directSourceMerge = false;
		} else if (element === STREAM_FAST_NEXT_DONE) {
			this.endedDirectSources[index] = 1;
			this.endedDirectSourceCount += 1;
			if (this.endedDirectSourceCount === sourceCount) {
				this.directSourceMerge = false;
				return STREAM_FAST_NEXT_DONE;
			}
			return this.takeDirectRecord(signal);
		}
		return element;
	}

	/** Takes the next record in turn, starting with the prefetched ones. */
	private takeDirectRecord(
		signal: AbortSignal,
	): StreamElement<T> | typeof STREAM_FAST_NEXT_DONE | undefined {
		const sourceCount = this.readerFastNexts.length;
		if (this.directRecordsRemaining > 0) {
			const index = this.nextDirectSource;
			const element = this.prefetchedElements[index]!;
			this.prefetchedElements[index] = undefined;
			this.hasPrefetchedElements[index] = 0;
			this.directRecordsRemaining -= 1;
			this.nextDirectSource = index + 1 === sourceCount ? 0 : index + 1;
			return element;
		}
		for (let attempt = 0; attempt < sourceCount; attempt += 1) {
			const index = this.nextDirectSource;
			const following = index + 1 === sourceCount ? 0 : index + 1;
			if (this.endedDirectSources[index]) {
				this.nextDirectSource = following;
				continue;
			}
			const element = this.readerFastNexts[index]!(signal, true);
			if (element === STREAM_FAST_NEXT_DONE) {
				this.endedDirectSources[index] = 1;
				this.endedDirectSourceCount += 1;
				this.nextDirectSource = following;
				if (this.endedDirectSourceCount === sourceCount) break;
				continue;
			}
			if (element === undefined) {
				this.directSourceMerge = false;
				return undefined;
			}
			if (
				(element as StreamElement<T> & { readonly kind?: unknown }).kind !==
				undefined
			) {
				this.prefetchedElements[index] = element;
				this.hasPrefetchedElements[index] = 1;
				this.directSourceMerge = false;
				return undefined;
			}
			this.nextDirectSource = following;
			return element;
		}
		this.directSourceMerge = false;
		return STREAM_FAST_NEXT_DONE;
	}
}

function doneResult<T>(): IteratorResult<T> {
	return { value: undefined, done: true };
}

/** Starts the next read of an asynchronous source; its failure is kept. */
function prefetchSourceValue<T>(
	iterator: Iterator<T> | AsyncIterator<T>,
	signal: AbortSignal,
): Promise<IteratorResult<T>> {
	return observeRejection(
		nextSourceValue(
			() => Promise.resolve().then(() => iterator.next()),
			signal,
		),
	);
}

/**
 * Closes a source iterator, but stops waiting for the close once the job has
 * been aborted for the cleanup grace period. An async generator paused on an
 * await queues its return() behind that await, which may never finish; the
 * close then keeps running in the background.
 */
async function returnSourceIterator(
	iterator: Iterator<unknown> | AsyncIterator<unknown> | undefined,
	signal: AbortSignal,
	graceMs = DETACHED_CLEANUP_GRACE_MS,
): Promise<void> {
	let closing: unknown;
	try {
		closing = iterator?.return?.();
	} catch {
		// Preserve the original source or execution failure.
		return;
	}
	if (!isPromiseLike(closing)) return;
	// A failed close keeps the original source or execution failure.
	const closed = Promise.resolve(closing).then(
		() => undefined,
		() => undefined,
	);
	await new Promise<void>((resolve) => {
		let timer: ReturnType<typeof setTimeout> | undefined;
		const startGrace = () => {
			timer = setTimeout(finish, graceMs);
		};
		const finish = () => {
			clearTimeout(timer);
			signal.removeEventListener("abort", startGrace);
			resolve();
		};
		void closed.then(finish);
		if (signal.aborted) startGrace();
		else signal.addEventListener("abort", startGrace, { once: true });
	});
}

/** Copies source state for a checkpoint; primitive states need no copy. */
function cloneSourceState<T>(state: T): T {
	switch (typeof state) {
		case "number":
		case "string":
		case "boolean":
		case "bigint":
		case "undefined":
			return state;
		default:
			return state === null ? state : cloneCheckpointState(state);
	}
}
