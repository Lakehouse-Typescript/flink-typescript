import { checkpointStateKey } from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import { assertCurrentKeyTokens } from "./key-token-compatibility.js";
import type {
	StreamCheckpointSnapshot,
	StreamSavepointOperatorState,
	StreamSavepointSnapshot,
	StreamSavepointStorage,
} from "./checkpoint-storage.js";
import type {
	StreamGraphBuilder,
	StreamInputPartitioning,
	StreamNode,
	StreamSinkRegistration,
} from "./graph.js";
import { FLINK_KEY_GROUP_HASH_ALGORITHM } from "./local-exchange.js";
import type {
	KeyGroupHashAlgorithm,
	StreamEdgePartitioner,
} from "./local-exchange.js";
import { UnsupportedOperatorStateRedistributionError } from "./managed-state.js";
import { sinkMetricGroup } from "./metrics.js";
import { parallelSinkStateParallelism } from "./sink-runtime.js";
import type { SinkContext, SourceContext } from "./types.js";

export function legacyExecutionGraphSignature(graph: {
	readonly nodes: readonly {
		readonly id: number;
		readonly name: string;
		readonly uid: string;
		readonly uidIsExplicit: boolean;
		readonly stateKind: "source" | "operator";
		readonly parallelism: number;
		readonly maxParallelism?: number;
		readonly maxParallelismExplicit?: boolean;
		readonly keyedStateful?: boolean;
		readonly parents: readonly number[];
		readonly inputPartitioning?: StreamInputPartitioning;
		readonly inputPartitionings?: readonly (
			| StreamInputPartitioning
			| undefined
		)[];
	}[];
	readonly sinks: readonly {
		readonly id: number;
		readonly nodeId: number;
		readonly name: string;
		readonly stateKey: string;
		readonly parallelism: number;
		readonly inputPartitioning?: StreamEdgePartitioner["kind"];
	}[];
}): string {
	return `v7:${JSON.stringify({
		nodes: graph.nodes.map(
			({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				parents,
				inputPartitioning,
				inputPartitionings,
			}) => ({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				parents,
				...(inputPartitioning && { inputPartitioning }),
				...(inputPartitionings && { inputPartitionings }),
			}),
		),
		sinks: graph.sinks.map(
			({ id, nodeId, name, stateKey, parallelism, inputPartitioning }) => ({
				id,
				nodeId,
				name,
				stateKey,
				parallelism,
				...(inputPartitioning && { inputPartitioning }),
			}),
		),
	})}`;
}

export function executionGraphSignature(
	graph: Parameters<typeof legacyExecutionGraphSignature>[0],
): string {
	return `v9:${JSON.stringify({
		keyGroupHashAlgorithm: FLINK_KEY_GROUP_HASH_ALGORITHM,
		nodes: graph.nodes.map(
			({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				maxParallelism,
				parents,
				inputPartitioning,
				inputPartitionings,
			}) => ({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				...(maxParallelism !== undefined && { maxParallelism }),
				parents,
				...(inputPartitioning && { inputPartitioning }),
				...(inputPartitionings && { inputPartitionings }),
			}),
		),
		sinks: graph.sinks.map(
			({ id, nodeId, name, stateKey, parallelism, inputPartitioning }) => ({
				id,
				nodeId,
				name,
				stateKey,
				parallelism,
				...(inputPartitioning && { inputPartitioning }),
			}),
		),
	})}`;
}

export function legacyFNVKeyGroupExecutionGraphSignature(
	graph: Parameters<typeof legacyExecutionGraphSignature>[0],
): string {
	return `v8:${JSON.stringify({
		nodes: graph.nodes.map(
			({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				maxParallelism,
				parents,
				inputPartitioning,
				inputPartitionings,
			}) => ({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parallelism,
				...(maxParallelism !== undefined && { maxParallelism }),
				parents,
				...(inputPartitioning && { inputPartitioning }),
				...(inputPartitionings && { inputPartitionings }),
			}),
		),
		sinks: graph.sinks.map(
			({ id, nodeId, name, stateKey, parallelism, inputPartitioning }) => ({
				id,
				nodeId,
				name,
				stateKey,
				parallelism,
				...(inputPartitioning && { inputPartitioning }),
			}),
		),
	})}`;
}

function executionGraphTopologySignature(graph: {
	readonly nodes: readonly {
		readonly id: number;
		readonly name: string;
		readonly uid: string;
		readonly uidIsExplicit: boolean;
		readonly stateKind: "source" | "operator";
		readonly parents: readonly number[];
		readonly inputPartitioning?: StreamInputPartitioning;
		readonly inputPartitionings?: readonly (
			| StreamInputPartitioning
			| undefined
		)[];
	}[];
	readonly sinks: readonly {
		readonly id: number;
		readonly nodeId: number;
		readonly name: string;
		readonly stateKey: string;
		readonly inputPartitioning?: StreamEdgePartitioner["kind"];
	}[];
}): string {
	return `topology-v1:${JSON.stringify({
		nodes: graph.nodes.map(
			({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parents,
				inputPartitioning,
				inputPartitionings,
			}) => ({
				id,
				name,
				uid,
				uidIsExplicit,
				stateKind,
				parents,
				...(inputPartitioning && { inputPartitioning }),
				...(inputPartitionings && { inputPartitionings }),
			}),
		),
		sinks: graph.sinks.map(
			({ id, nodeId, name, stateKey, inputPartitioning }) => ({
				id,
				nodeId,
				name,
				stateKey,
				...(inputPartitioning && { inputPartitioning }),
			}),
		),
	})}`;
}

export class RunningSavepointRequests {
	private readonly requests: {
		readonly path: string;
		readonly resolve: (path: string) => void;
		readonly reject: (error: unknown) => void;
	}[] = [];
	private closed = false;

	constructor(
		private readonly storage: StreamSavepointStorage,
		private readonly graph: ReturnType<StreamGraphBuilder["executionGraph"]>,
		private readonly checkpointingEnabled: boolean,
	) {}

	trigger(path: string): Promise<string> {
		if (typeof path !== "string" || path.trim().length === 0) {
			return Promise.reject(new TypeError("Savepoint path must not be empty"));
		}
		if (!this.checkpointingEnabled) {
			return Promise.reject(
				new Error("Enable checkpointing before triggering a savepoint"),
			);
		}
		if (this.closed) {
			return Promise.reject(new Error("The stream job is no longer running"));
		}
		return new Promise((resolve, reject) => {
			this.requests.push({ path, resolve, reject });
		});
	}

	checkpointCompleted(
		snapshot: StreamCheckpointSnapshot,
		loadSnapshot?: () => Promise<StreamCheckpointSnapshot | undefined>,
	): Promise<void> {
		const requests = this.requests.splice(0);
		if (requests.length === 0) {
			return Promise.resolve();
		}
		const complete = (loaded: StreamCheckpointSnapshot | undefined) => {
			if (
				!loaded ||
				loaded.checkpointId !== snapshot.checkpointId ||
				loaded.jobName !== snapshot.jobName ||
				loaded.graphSignature !== snapshot.graphSignature
			)
				throw new Error(
					"The checkpoint for this savepoint is no longer available",
				);
			this.saveRequests(requests, loaded);
		};
		if (!loadSnapshot) {
			complete(snapshot);
			return Promise.resolve();
		}
		return loadSnapshot()
			.then(complete)
			.catch((error: unknown) => {
				for (const request of requests) request.reject(error);
			});
	}

	private saveRequests(
		requests: {
			readonly path: string;
			readonly resolve: (path: string) => void;
			readonly reject: (error: unknown) => void;
		}[],
		snapshot: StreamCheckpointSnapshot,
	): void {
		let savepoint: StreamSavepointSnapshot;
		try {
			savepoint = checkpointToSavepoint(snapshot, this.graph);
		} catch (error) {
			for (const request of requests) {
				request.reject(error);
			}
			return;
		}
		for (const request of requests) {
			void Promise.resolve()
				.then(() =>
					this.storage.save(request.path, cloneCheckpointState(savepoint)),
				)
				.then(
					() => request.resolve(request.path),
					(error) => request.reject(error),
				);
		}
	}

	close(reason: unknown): void {
		this.closed = true;
		for (const request of this.requests.splice(0)) {
			request.reject(reason);
		}
	}
}

export function checkpointToSavepoint(
	snapshot: StreamCheckpointSnapshot,
	graph: ReturnType<StreamGraphBuilder["executionGraph"]>,
): StreamSavepointSnapshot {
	const legacyModuloHashSignature =
		snapshot.graphSignature === legacyExecutionGraphSignature(graph);
	const legacyFNVKeyGroupSignature =
		snapshot.graphSignature === legacyFNVKeyGroupExecutionGraphSignature(graph);
	if (
		snapshot.graphSignature !== executionGraphSignature(graph) &&
		!legacyModuloHashSignature &&
		!legacyFNVKeyGroupSignature
	) {
		throw new Error(
			`Checkpoint for job ${snapshot.jobName} does not match the current graph`,
		);
	}
	const nodesById = new Map(graph.nodes.map((node) => [node.id, node]));
	const operatorStates = new Map<string, Map<number | undefined, unknown>>();
	const sinkStates = new Map<string, unknown>();
	for (const [key, state] of snapshot.states) {
		const parsed = parseNodeStateKey(key);
		if (!parsed) {
			sinkStates.set(key, cloneCheckpointState(state));
			continue;
		}
		const node = nodesById.get(parsed.id);
		if (!node || node.stateKind !== parsed.kind) {
			throw new Error(`Checkpoint state ${key} has no matching graph operator`);
		}
		let states = operatorStates.get(node.uid);
		if (!states) {
			states = new Map();
			operatorStates.set(node.uid, states);
		}
		states.set(parsed.subtaskIndex, cloneCheckpointState(state));
	}
	return {
		jobName: snapshot.jobName,
		graphSignature: snapshot.graphSignature,
		topologySignature: executionGraphTopologySignature(graph),
		checkpointId: snapshot.checkpointId,
		operators: graph.nodes.map((node) => ({
			uid: node.uid,
			uidIsExplicit: node.uidIsExplicit,
			kind: node.stateKind,
			parallelism: node.parallelism,
			...(node.maxParallelism !== undefined &&
				!(legacyModuloHashSignature && node.keyedStateful) && {
					maxParallelism: node.maxParallelism,
				}),
			...(node.keyedStateful &&
				!legacyModuloHashSignature && {
					keyGroupHashAlgorithm: legacyFNVKeyGroupSignature
						? ("token-fnv-v1" as const)
						: FLINK_KEY_GROUP_HASH_ALGORITHM,
				}),
			states: operatorStates.get(node.uid) ?? new Map(),
		})),
		sinkStates,
	};
}

export async function restoreSavepointState(
	savepoint: StreamSavepointSnapshot,
	graph: ReturnType<StreamGraphBuilder["executionGraph"]>,
	allowNonRestoredState: boolean,
	context: SourceContext,
	graphBuilder: StreamGraphBuilder,
): Promise<Map<string, unknown>> {
	const nodesByUid = new Map(graph.nodes.map((node) => [node.uid, node]));
	for (const saved of savepoint.operators) {
		const node = nodesByUid.get(saved.uid);
		if (
			node?.keyedStateful &&
			saved.states.size > 0 &&
			saved.maxParallelism !== undefined &&
			!node.maxParallelismExplicit
		) {
			graphBuilder.adoptMaxParallelism(node.id, saved.maxParallelism);
		}
	}
	const sameGraph =
		savepoint.graphSignature === executionGraphSignature(graph) ||
		savepoint.graphSignature ===
			legacyFNVKeyGroupExecutionGraphSignature(graph) ||
		savepoint.graphSignature === legacyExecutionGraphSignature(graph);
	const sameTopology =
		savepoint.topologySignature !== undefined &&
		savepoint.topologySignature === executionGraphTopologySignature(graph);
	const restore: SavepointRestore = {
		savepoint,
		allowNonRestoredState,
		context,
		graphMatches: sameGraph || sameTopology,
		states: new Map(),
	};
	for (const saved of savepoint.operators) {
		await restoreOperatorState(saved, nodesByUid.get(saved.uid), restore);
	}
	await restoreSinkStates(graph.sinks, restore);
	return restore.states;
}

/** The savepoint being restored and the checkpoint state restored so far. */
interface SavepointRestore {
	readonly savepoint: StreamSavepointSnapshot;
	readonly allowNonRestoredState: boolean;
	readonly context: SourceContext;
	/** Whether the graph, or at least its topology, matches the savepoint. */
	readonly graphMatches: boolean;
	readonly states: Map<string, unknown>;
}

/**
 * Restores the saved state of one operator, and rescales it when the
 * parallelism, max parallelism, or key-group hash changed. State that
 * cannot be restored is skipped when non-restored state is allowed.
 */
async function restoreOperatorState(
	saved: StreamSavepointOperatorState,
	node: StreamNode | undefined,
	restore: SavepointRestore,
): Promise<void> {
	const { savepoint, allowNonRestoredState } = restore;
	const hasState = saved.states.size > 0;
	if (hasState && !restore.graphMatches && !saved.uidIsExplicit) {
		if (!allowNonRestoredState) {
			throw new Error(
				`Savepoint state for operator UID ${saved.uid} uses a generated UID; ` +
					"assign a stable UID before migrating graph changes",
			);
		}
		return;
	}
	if (!node) {
		if (hasState && !allowNonRestoredState) {
			throw new Error(
				`Savepoint state for operator UID ${saved.uid} has no matching operator`,
			);
		}
		return;
	}
	if (node.keyedStateful) {
		for (const state of saved.states.values()) assertCurrentKeyTokens(state);
	}
	if (node.stateKind !== saved.kind) {
		if (hasState) {
			throw new Error(
				`Savepoint operator UID ${saved.uid} changed from ${saved.kind} ` +
					`to ${node.stateKind}`,
			);
		}
		return;
	}
	const savedMaxParallelism = saved.maxParallelism ?? saved.parallelism;
	const currentMaxParallelism = node.maxParallelism!;
	const keyedMaxParallelismChanged =
		hasState &&
		node.keyedStateful &&
		savedMaxParallelism !== currentMaxParallelism;
	const savedHashAlgorithm: KeyGroupHashAlgorithm =
		saved.keyGroupHashAlgorithm ??
		(savepoint.graphSignature.startsWith("v7:") ||
		savepoint.graphSignature.startsWith("v8:")
			? "token-fnv-v1"
			: FLINK_KEY_GROUP_HASH_ALGORITHM);
	const keyedHashAlgorithmChanged =
		hasState &&
		node.keyedStateful &&
		savedHashAlgorithm !== FLINK_KEY_GROUP_HASH_ALGORITHM;
	if (
		keyedMaxParallelismChanged &&
		saved.maxParallelism !== undefined &&
		node.maxParallelismExplicit
	) {
		if (allowNonRestoredState) return;
		throw new Error(
			`Savepoint operator UID ${saved.uid} uses max parallelism ` +
				`${saved.maxParallelism}; this graph uses ${currentMaxParallelism}`,
		);
	}
	if (
		hasState &&
		(node.parallelism !== saved.parallelism ||
			keyedMaxParallelismChanged ||
			keyedHashAlgorithmChanged)
	) {
		await restoreRescaledOperatorState(
			saved,
			node,
			savedMaxParallelism,
			savedHashAlgorithm,
			restore,
		);
		return;
	}
	for (const [subtaskIndex, state] of saved.states) {
		restore.states.set(
			checkpointStateKey(saved.kind, node.id, subtaskIndex),
			cloneCheckpointState(state),
		);
	}
}

/** Redistributes the saved state of one operator to its new subtasks. */
async function restoreRescaledOperatorState(
	saved: StreamSavepointOperatorState,
	node: StreamNode,
	savedMaxParallelism: number,
	savedHashAlgorithm: KeyGroupHashAlgorithm,
	restore: SavepointRestore,
): Promise<void> {
	const { allowNonRestoredState } = restore;
	if (!node.rescaleState) {
		if (allowNonRestoredState) {
			return;
		}
		throw new Error(
			`Savepoint operator UID ${saved.uid} has parallelism ` +
				`${saved.parallelism}; this graph uses ${node.parallelism} and ` +
				"the operator does not support state redistribution",
		);
	}
	let rescaled: ReadonlyMap<number | undefined, unknown>;
	try {
		rescaled = await node.rescaleState({
			states: saved.states,
			oldParallelism: saved.parallelism,
			newParallelism: node.parallelism,
			context: restore.context,
			oldMaxParallelism: savedMaxParallelism,
			newMaxParallelism: node.maxParallelism!,
			oldKeyGroupHashAlgorithm: savedHashAlgorithm,
			newKeyGroupHashAlgorithm: FLINK_KEY_GROUP_HASH_ALGORITHM,
		});
	} catch (error) {
		if (
			allowNonRestoredState &&
			error instanceof UnsupportedOperatorStateRedistributionError
		) {
			return;
		}
		throw error;
	}
	for (const [subtaskIndex, state] of rescaled) {
		if (
			subtaskIndex !== undefined &&
			(!Number.isSafeInteger(subtaskIndex) ||
				subtaskIndex < 0 ||
				subtaskIndex >= node.parallelism)
		) {
			throw new Error(
				`State rescaler for operator UID ${saved.uid} returned invalid ` +
					`subtask index ${subtaskIndex}`,
			);
		}
		restore.states.set(
			checkpointStateKey(saved.kind, node.id, subtaskIndex),
			cloneCheckpointState(state),
		);
	}
}

/** Restores saved sink state, and rescales it when the parallelism changed. */
async function restoreSinkStates(
	sinks: readonly StreamSinkRegistration[],
	restore: SavepointRestore,
): Promise<void> {
	const { allowNonRestoredState, context, states } = restore;
	const sinksByStateKey = new Map(sinks.map((sink) => [sink.stateKey, sink]));
	for (const [stateKey, state] of restore.savepoint.sinkStates) {
		const sink = sinksByStateKey.get(stateKey);
		if (!sink) {
			if (!allowNonRestoredState) {
				throw new Error(
					`Savepoint sink state ${stateKey} has no matching sink`,
				);
			}
			continue;
		}
		const savedParallelism = parallelSinkStateParallelism(state);
		if (
			savedParallelism !== undefined &&
			savedParallelism !== sink.parallelism
		) {
			if (!sink.rescaleState) {
				if (allowNonRestoredState) continue;
				throw new Error(
					`Savepoint sink ${sink.name} has parallelism ${savedParallelism}; ` +
						`this graph uses ${sink.parallelism} and the sink does not support ` +
						"state redistribution",
				);
			}
			const sinkContext: SinkContext = {
				...context,
				sinkName: sink.name,
				metricGroup: sinkMetricGroup(context.metricGroup, sink.id, sink.name),
				getMetricGroup: () =>
					sinkMetricGroup(context.metricGroup, sink.id, sink.name),
			};
			const rescaled = await sink.rescaleState(
				savedParallelism,
				sink.parallelism,
				state,
				sinkContext,
			);
			states.set(stateKey, cloneCheckpointState(rescaled));
			continue;
		}
		states.set(stateKey, cloneCheckpointState(state));
	}
}

function parseNodeStateKey(key: string):
	| {
			readonly kind: "source" | "operator";
			readonly id: number;
			readonly subtaskIndex: number | undefined;
	  }
	| undefined {
	const match = /^(source|operator):(\d+)(?::(\d+))?$/.exec(key);
	if (!match) {
		return undefined;
	}
	const id = Number(match[2]);
	const subtaskIndex = match[3] === undefined ? undefined : Number(match[3]);
	if (
		!Number.isSafeInteger(id) ||
		id < 1 ||
		(subtaskIndex !== undefined &&
			(!Number.isSafeInteger(subtaskIndex) || subtaskIndex < 0))
	) {
		throw new Error(`Invalid checkpoint state key ${key}`);
	}
	return {
		kind: match[1] as "source" | "operator",
		id,
		subtaskIndex,
	};
}

export async function migrateLegacyKeyedCheckpointSnapshot(
	snapshot: StreamCheckpointSnapshot,
	graph: ReturnType<StreamGraphBuilder["executionGraph"]>,
	graphSignature: string,
	context: SourceContext,
): Promise<StreamCheckpointSnapshot> {
	const states = new Map(snapshot.states);
	for (const node of graph.nodes) {
		if (!node.keyedStateful || !node.rescaleState) {
			continue;
		}
		const nodeStates = new Map<number | undefined, unknown>();
		const oldStateKeys: string[] = [];
		for (const [key, state] of states) {
			const parsed = parseNodeStateKey(key);
			if (parsed?.id === node.id && parsed.kind === node.stateKind) {
				nodeStates.set(parsed.subtaskIndex, state);
				oldStateKeys.push(key);
			}
		}
		if (nodeStates.size === 0) continue;
		const oldMaxParallelism = snapshot.graphSignature.startsWith("v7:")
			? node.parallelism
			: node.maxParallelism!;
		const rescaled = await node.rescaleState({
			states: nodeStates,
			oldParallelism: node.parallelism,
			newParallelism: node.parallelism,
			context,
			oldMaxParallelism,
			newMaxParallelism: node.maxParallelism!,
			oldKeyGroupHashAlgorithm: "token-fnv-v1",
			newKeyGroupHashAlgorithm: FLINK_KEY_GROUP_HASH_ALGORITHM,
		});
		for (const key of oldStateKeys) states.delete(key);
		for (const [subtaskIndex, state] of rescaled) {
			if (
				subtaskIndex !== undefined &&
				(!Number.isSafeInteger(subtaskIndex) ||
					subtaskIndex < 0 ||
					subtaskIndex >= node.parallelism)
			) {
				throw new Error(
					`State rescaler for operator UID ${node.uid} returned invalid ` +
						`subtask index ${subtaskIndex}`,
				);
			}
			states.set(
				checkpointStateKey(node.stateKind, node.id, subtaskIndex),
				cloneCheckpointState(state),
			);
		}
	}
	return { ...snapshot, graphSignature, states };
}
