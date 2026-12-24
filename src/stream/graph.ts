import { markAbortSafe, mergeStreamElements } from "./async-iterable.js";
import { AsyncBroadcast } from "./async-broadcast.js";
import { checkpointStateKey } from "./checkpoint-storage.js";
import type {
	MaybePromise,
	ParallelCheckpointableStreamSource,
	SinkDeliveryGuarantee,
	SinkContext,
	StreamCheckpointBarrier,
	StreamElement,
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
import type { WatermarkAlignmentConfig } from "./watermarks.js";
import {
	isParallelCheckpointableStreamSource,
	readParallelSource,
	readSourceInput,
	withSubtaskMetricGroup,
} from "./source-runtime.js";

export type StreamNodeFactory = (
	inputs: readonly AsyncIterable<StreamElement<unknown>>[],
	context: SourceContext,
) => AsyncIterable<StreamElement<unknown>>;

/**
 * Redistributes a node's saved states, by subtask index or under
 * `undefined` at parallelism 1, when restored state was saved at another
 * parallelism, max parallelism, or key-group hash. Returns the new states
 * by subtask index.
 *
 * Graph nodes take a {@link StateRescaler} instead; the package root still
 * exports this positional form.
 */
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

/** The saved state of one operator, and the layout to redistribute it to. */
export interface StateRescaleRequest {
	/** The saved state of each old subtask, by subtask index. */
	readonly states: ReadonlyMap<number | undefined, unknown>;
	readonly oldParallelism: number;
	readonly newParallelism: number;
	readonly context: SourceContext;
	/** Defaults to `oldParallelism`. */
	readonly oldMaxParallelism?: number | undefined;
	/** Defaults to `newParallelism`. */
	readonly newMaxParallelism?: number | undefined;
	/** Defaults to Flink's key group hash. */
	readonly oldKeyGroupHashAlgorithm?: KeyGroupHashAlgorithm | undefined;
	/** Defaults to Flink's key group hash. */
	readonly newKeyGroupHashAlgorithm?: KeyGroupHashAlgorithm | undefined;
}

/**
 * Redistributes the saved state of a node's subtasks to its new subtasks,
 * by new subtask index.
 */
export type StateRescaler = (
	request: StateRescaleRequest,
) => MaybePromise<ReadonlyMap<number | undefined, unknown>>;

/**
 * How records reach a node's subtasks in the execution plan: a partitioner
 * kind such as `"rebalance"`, `"forward"`, or `"custom"`, `"keyed"` for
 * keyed inputs, or `"broadcast"`.
 */
export type StreamInputPartitioning =
	| StreamEdgePartitioner["kind"]
	| "broadcast"
	| "keyed";

export type StreamSideOutputMode = "drop" | "emit" | "accept" | "forward";

/** How a one-input transform node runs. Every field is optional. */
export interface TransformNodeOptions<T, U> {
	/** Subtasks that run the node. Defaults to 1. */
	readonly parallelism?: number | undefined;
	/**
	 * Whether the runtime may run one copy of the transform per subtask.
	 * Operators that partition their own input leave it false.
	 */
	readonly parallelizable?: boolean | undefined;
	/**
	 * Whether the transform partitions its input by key across the workers
	 * of a group itself, as keyed operators do. It then runs on every worker,
	 * including one that runs none of its subtasks, so that the worker's
	 * records and end of input reach the keyed exchange.
	 */
	readonly partitionsInputByKey?: boolean | undefined;
	/** Redistributes the node's checkpoint state when parallelism changes. */
	readonly rescaleState?: StateRescaler | undefined;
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
	/** Marks a synchronous, record-only transform. */
	readonly processRecordSync?:
		| ((
				record: StreamRecord<T>,
				context: SourceContext,
		  ) => StreamRecord<U> | undefined)
		| undefined;
	/** What the node does with side outputs. Defaults to "drop". */
	readonly sideOutputMode?: StreamSideOutputMode | undefined;
}

/** How a two-input transform node runs. Every field is optional. */
export interface TwoInputTransformNodeOptions {
	/** Subtasks that run the node. Defaults to 1. */
	readonly parallelism?: number | undefined;
	/** Redistributes the node's checkpoint state when parallelism changes. */
	readonly rescaleState?: StateRescaler | undefined;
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
	readonly rescaleState?: StateRescaler;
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
	readonly processRecordSync?: (
		record: StreamRecord<unknown>,
		context: SourceContext,
	) => StreamRecord<unknown> | undefined;
	readonly sideOutputMode?: StreamSideOutputMode;
	readonly create: StreamNodeFactory;
}

export interface StreamSinkRegistration {
	readonly id: number;
	readonly nodeId: number;
	readonly name: string;
	readonly stateKey: string;
	readonly deliveryGuarantee?: SinkDeliveryGuarantee;
	readonly requestedDeliveryGuarantee?: SinkDeliveryGuarantee;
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
	/** Captures sink state when all local writers have no checkpoint hooks. */
	readonly checkpointStateWithoutCommit?: (context: SinkContext) => unknown;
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

/** A source or operator in a {@link StreamExecutionPlan}. */
export interface ExecutionPlanNode {
	/** The node's ID in the job graph. */
	readonly id: number;
	/** The operator name. */
	readonly name: string;
	/** The UID set with `uid()`, or a generated `auto-<id>` UID. */
	readonly uid: string;
	/** Number of subtasks that run the node. */
	readonly parallelism: number;
	/** The node's max parallelism: the number of key groups for keyed state. */
	readonly maxParallelism?: number;
	/** IDs of the nodes that feed this one, in input order. */
	readonly inputs: readonly number[];
	/** `"worker-zero"` for a split source: its subtask 0 runs on worker 0. */
	readonly coordinatorPlacement?: "worker-zero";
	/**
	 * How records reach the node's subtasks from its first input, when an
	 * operator or partitioning method sets it. Absent for the default.
	 */
	readonly inputPartitioning?: StreamInputPartitioning;
	/** How records reach a two-input node, for each input in order. */
	readonly inputPartitionings?: readonly (
		| StreamInputPartitioning
		| undefined
	)[];
}

/**
 * How one input of a two-input node reaches its subtasks: partitioned, by
 * an optional partitioner (rebalanced by default), broadcast to every
 * subtask, or routed by the key that `keySelector` returns.
 */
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

/**
 * The job graph that `execute()` would run, from `executionPlan()`, as
 * `scheduleExecutionPlan()` takes it.
 */
export interface StreamExecutionPlan {
	/** Sources and operators that feed a sink. */
	readonly nodes: readonly ExecutionPlanNode[];
	/**
	 * Each sink's ID, name, input node ID, parallelism, and the partitioning
	 * of its input when set.
	 */
	readonly sinks: readonly {
		readonly id: number;
		readonly name: string;
		readonly input: number;
		readonly parallelism: number;
		readonly deliveryGuarantee?: SinkDeliveryGuarantee;
		readonly requestedDeliveryGuarantee?: SinkDeliveryGuarantee;
		readonly inputPartitioning?: StreamEdgePartitioner["kind"];
	}[];
}

export class StreamGraphBuilder {
	private nextNodeId = 1;
	private nextSinkId = 1;
	private readonly nodes: StreamNode[] = [];
	private readonly operatorUids = new Set<string>();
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
		const parallelCheckpointableSource:
			| ParallelCheckpointableStreamSource<T>
			| undefined = splitSource
			? toParallelCheckpointableSource(source)
			: isParallelCheckpointableStreamSource(source)
				? source
				: undefined;
		const parallelSource = parallelCheckpointableSource !== undefined;
		const rescaleSubtaskStates =
			parallelCheckpointableSource?.rescaleSubtaskStates;
		const nodeParallelism = {
			value: 1,
			maxParallelism: defaultMaxParallelism(1),
			maxParallelismExplicit: false,
		};
		const node: StreamNode = {
			id,
			name,
			uid: this.defaultOperatorUid(id),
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
				rescaleState: ({ states, oldParallelism, newParallelism, context }) =>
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
				// A source without subtask readers runs at parallelism 1. In a
				// worker group it reads on the one worker that runs subtask 0.
				if (
					!parallelCheckpointableSource ||
					(!splitSource &&
						nodeParallelism.value === 1 &&
						!useDistributedReaders &&
						!operatorContext.restoredState.has(
							checkpointStateKey("source", id, 0),
						))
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
			partitionsInputByKey = false,
			rescaleState,
			inputPartitioner,
			manualIoMetrics = false,
			watermarkAlignment,
			processElement,
			processElementInPlace,
			processElementInPlaceSync = false,
			processRecordSync,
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
			uid: this.defaultOperatorUid(id),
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
			...(processRecordSync && {
				processRecordSync: (
					record: StreamRecord<unknown>,
					context: SourceContext,
				) =>
					processRecordSync(record as StreamRecord<T>, context) as
						| StreamRecord<unknown>
						| undefined,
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
						partitionsInputByKey,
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
			uid: this.defaultOperatorUid(id),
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
			...(rescaleState && { rescaleState: rescaleTwoInputState(rescaleState) }),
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
		if (node.uid !== uid && this.operatorUids.has(uid)) {
			throw new Error(`Duplicate operator UID ${uid}`);
		}
		this.operatorUids.delete(node.uid);
		this.operatorUids.add(uid);
		node.uid = uid;
		node.uidIsExplicit = true;
	}

	private defaultOperatorUid(nodeId: number): string {
		const base = `auto-${nodeId}`;
		let uid = base;
		let suffix = 0;
		while (this.operatorUids.has(uid)) {
			uid = `${base}-${++suffix}`;
		}
		this.operatorUids.add(uid);
		return uid;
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
			uid: this.defaultOperatorUid(id),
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
		requestedDeliveryGuarantee?: SinkDeliveryGuarantee,
	): number {
		const id = this.nextSinkId++;
		this.sinks.push(
			createSinkRegistration(
				id,
				nodeId,
				sink,
				name,
				inputPartitioner,
				requestedDeliveryGuarantee,
			),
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
				...(sink.deliveryGuarantee && {
					deliveryGuarantee: sink.deliveryGuarantee,
				}),
				...(sink.requestedDeliveryGuarantee && {
					requestedDeliveryGuarantee: sink.requestedDeliveryGuarantee,
				}),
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
		const inputPartitioner =
			partitioner.kind === "keyed" && this.nodeHasSingleConsumer(spec.inputId)
				? { ...partitioner, tagKeyInPlace: true }
				: partitioner;
		const partitionInput = () =>
			distributed
				? workerPartition(
						input,
						inputPartitioner,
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
						inputPartitioner,
						parentParallelism,
						parallelism,
						operatorContext.signal,
					);
		const trackProducerSubtask =
			spec.partitionsInputByKey &&
			parallelism > 1 &&
			this.nodeNeedsProducerSubtask(id);
		const inputIsExclusive =
			spec.partitionsInputByKey && this.nodeHasSingleConsumer(spec.inputId);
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
				spec.partitionsInputByKey
					? {
							...subtaskContext,
							...(inputIsExclusive && { inputIsExclusive: true }),
							trackProducerSubtask,
						}
					: subtaskContext,
			) as AsyncIterable<StreamElement<unknown>>;
			return metrics
				? observeOperatorOutput(transformed, metrics)
				: transformed;
		};
		if (!spec.parallelizable || parallelism === 1) {
			let subtaskInput = input;
			if (spec.partitionsInputByKey) {
				// The operator exchanges its input by key itself. Another exchange
				// before that one could overtake records of the same key.
			} else if (distributed) {
				const subtaskInputs = partitionInput();
				if (localSubtasks.length === 0) return mergeStreamElements([]);
				// Merge only the inputs of this worker's subtasks. The input of a
				// subtask on another worker ends only when the whole exchange
				// does, so merging it would hold back every checkpoint barrier.
				subtaskInput = mergeStreamElements(
					localSubtasks.map((subtaskIndex) => subtaskInputs[subtaskIndex]!),
				);
			} else if (spec.inputPartitioner) {
				subtaskInput = mergeStreamElements(partitionInput());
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

	/** Whether exactly one transform or sink reads this node's output. */
	private nodeHasSingleConsumer(nodeId: number): boolean {
		let consumers = 0;
		for (const node of this.nodes) {
			for (const parent of node.parents) {
				if (parent === nodeId && ++consumers > 1) return false;
			}
		}
		for (const sink of this.sinks) {
			if (sink.nodeId === nodeId && ++consumers > 1) return false;
		}
		return consumers === 1;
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
	readonly partitionsInputByKey: boolean;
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

/**
 * Two-input operators run their single subtask with index 0. State rescalers
 * use an undefined index for single-subtask snapshots.
 */
function rescaleTwoInputState(rescale: StateRescaler): StateRescaler {
	return async (request) => {
		let states = request.states;
		if (request.oldParallelism === 1 && states.has(0)) {
			if (states.has(undefined))
				throw new Error(
					"Two-input state has duplicate single-subtask snapshots",
				);
			const normalized = new Map(states);
			normalized.set(undefined, normalized.get(0));
			normalized.delete(0);
			states = normalized;
		}
		const result = await rescale({ ...request, states });
		if (request.newParallelism !== 1 || !result.has(undefined)) return result;
		const indexed = new Map(result);
		indexed.set(0, indexed.get(undefined));
		indexed.delete(undefined);
		return indexed;
	};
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
