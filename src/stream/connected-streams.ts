import {
	FLINK_KEY_GROUP_HASH_ALGORITHM,
	validateParallelism,
} from "./local-exchange.js";
import { rescaleOperatorState } from "./managed-state.js";
import { rescaleKeyedProcessState as rescaleKeyedProcessSnapshots } from "./keyed-process-function.js";
import { broadcastProcessTransform } from "./broadcast-process-function.js";
import type { BroadcastProcessFunction } from "./broadcast-process-function.js";
import {
	coFlatMapTransform,
	keyedCoProcessTransform,
	coMapTransform,
	coProcessTransform,
	rescaleCoProcessState,
} from "./co-process-function.js";
import type {
	CoFlatMapFunction,
	KeyedCoProcessFunction,
	CoMapFunction,
	CoProcessFunction,
} from "./co-process-function.js";
import {
	keyedBroadcastProcessTransform,
	rescaleKeyedBroadcastProcessState,
} from "./keyed-broadcast-process-function.js";
import type { KeyedBroadcastProcessFunction } from "./keyed-broadcast-process-function.js";
import type { BroadcastStream, DataStream } from "./data-stream.js";
import type { MaybePromise } from "./types.js";

function connectedInputDistributions<IN1, IN2>(
	firstStream: DataStream<IN1>,
	secondStream: DataStream<IN2>,
) {
	return [
		{
			kind: "partition" as const,
			...(firstStream.inputPartitioner && {
				partitioner: firstStream.inputPartitioner,
			}),
		},
		{
			kind: "partition" as const,
			...(secondStream.inputPartitioner && {
				partitioner: secondStream.inputPartitioner,
			}),
		},
	] as const;
}

/**
 * Two streams connected by `DataStream.connect()`, for one operator with a
 * callback per input. Each input keeps the partitioning it was given. The
 * operator runs at parallelism 1 until `setParallelism()` is called on the
 * stream it returns.
 */
export class ConnectedStreams<IN1, IN2> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		/** The stream whose records go to the first callback. */
		readonly firstStream: DataStream<IN1>,
		/** The stream whose records go to the second callback. */
		readonly secondStream: DataStream<IN2>,
	) {}

	/**
	 * Partitions both inputs by key, so that records of either input with the
	 * same key reach the same subtask and can share keyed state.
	 */
	keyBy<K>(
		firstKeySelector: (value: IN1) => MaybePromise<K>,
		secondKeySelector: (value: IN2) => MaybePromise<K>,
	): KeyedConnectedStreams<K, IN1, IN2> {
		return new KeyedConnectedStreams(
			this.firstStream,
			this.secondStream,
			firstKeySelector,
			secondKeySelector,
		);
	}

	/**
	 * Maps the first input's records with `map1()` and the second's with
	 * `map2()`, keeping each record's timestamp. Pass a factory to give each
	 * subtask its own function; a single one works only at parallelism 1, and
	 * execution fails otherwise. The default operator name is `"Co-Map"`.
	 */
	map<OUT>(
		mapper: CoMapFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	map<OUT>(
		createMapper: () => CoMapFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	map<OUT>(
		mapperOrFactory:
			| CoMapFunction<IN1, IN2, OUT>
			| (() => CoMapFunction<IN1, IN2, OUT>),
		name = "Co-Map",
	): DataStream<OUT> {
		const isFactory = typeof mapperOrFactory === "function";
		const nodeId = this.firstStream.environment.addTwoInputTransform<
			IN1,
			IN2,
			OUT
		>(
			[this.firstStream.nodeId, this.secondStream.nodeId],
			name,
			coMapTransform(
				() =>
					isFactory
						? (mapperOrFactory as () => CoMapFunction<IN1, IN2, OUT>)()
						: (mapperOrFactory as CoMapFunction<IN1, IN2, OUT>),
				name,
				!isFactory,
			),
			{
				inputDistributions: connectedInputDistributions(
					this.firstStream,
					this.secondStream,
				),
			},
		);
		return this.firstStream.environment.stream<OUT>(nodeId);
	}

	/**
	 * Like `map()`, with `flatMap1()` and `flatMap2()` emitting any number of
	 * records through a collector. The default operator name is
	 * `"Co-Flat Map"`.
	 */
	flatMap<OUT>(
		mapper: CoFlatMapFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	flatMap<OUT>(
		createMapper: () => CoFlatMapFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	flatMap<OUT>(
		mapperOrFactory:
			| CoFlatMapFunction<IN1, IN2, OUT>
			| (() => CoFlatMapFunction<IN1, IN2, OUT>),
		name = "Co-Flat Map",
	): DataStream<OUT> {
		const isFactory = typeof mapperOrFactory === "function";
		const nodeId = this.firstStream.environment.addTwoInputTransform<
			IN1,
			IN2,
			OUT
		>(
			[this.firstStream.nodeId, this.secondStream.nodeId],
			name,
			coFlatMapTransform(
				() =>
					isFactory
						? (mapperOrFactory as () => CoFlatMapFunction<IN1, IN2, OUT>)()
						: (mapperOrFactory as CoFlatMapFunction<IN1, IN2, OUT>),
				name,
				!isFactory,
			),
			{
				inputDistributions: connectedInputDistributions(
					this.firstStream,
					this.secondStream,
				),
			},
		);
		return this.firstStream.environment.stream<OUT>(nodeId);
	}

	/**
	 * Runs a `CoProcessFunction`, with operator state, timers, and side
	 * outputs. Its state and timers are saved with checkpoints. Pass a factory
	 * to give each subtask its own function; a single one works only at
	 * parallelism 1, and execution fails otherwise. The default operator name
	 * is `"Co-Process Function"`.
	 */
	process<OUT>(
		processor: CoProcessFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		createProcessor: () => CoProcessFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		processorOrFactory:
			| CoProcessFunction<IN1, IN2, OUT>
			| (() => CoProcessFunction<IN1, IN2, OUT>),
		name = "Co-Process Function",
	): DataStream<OUT> {
		const isFactory = typeof processorOrFactory === "function";
		let nodeId = 0;
		nodeId = this.firstStream.environment.addTwoInputTransform<IN1, IN2, OUT>(
			[this.firstStream.nodeId, this.secondStream.nodeId],
			name,
			coProcessTransform(
				() =>
					isFactory
						? (processorOrFactory as () => CoProcessFunction<IN1, IN2, OUT>)()
						: (processorOrFactory as CoProcessFunction<IN1, IN2, OUT>),
				() => nodeId,
				name,
				!isFactory,
			),
			{
				rescaleState: rescaleCoProcessState,
				inputDistributions: connectedInputDistributions(
					this.firstStream,
					this.secondStream,
				),
				sideOutputMode: "emit",
			},
		);
		return this.firstStream.environment.stream<OUT>(nodeId);
	}
}

function keyedConnectedInputDistributions<K, IN1, IN2>(
	firstKeySelector: (value: IN1) => MaybePromise<K>,
	secondKeySelector: (value: IN2) => MaybePromise<K>,
) {
	return [
		{
			kind: "keyed" as const,
			keySelector: (value: unknown) => firstKeySelector(value as IN1),
		},
		{
			kind: "keyed" as const,
			keySelector: (value: unknown) => secondKeySelector(value as IN2),
		},
	] as const;
}

/**
 * Two connected streams partitioned by key, so that records of either input
 * with the same key reach the same subtask. The operator runs at parallelism
 * 1 until `setParallelism()` is called on the stream it returns.
 */
export class KeyedConnectedStreams<K, IN1, IN2> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		/** The stream whose records go to the first callback. */
		readonly firstStream: DataStream<IN1>,
		/** The stream whose records go to the second callback. */
		readonly secondStream: DataStream<IN2>,
		/** Selects the key of a record of the first stream. */
		readonly firstKeySelector: (value: IN1) => MaybePromise<K>,
		/** Selects the key of a record of the second stream. */
		readonly secondKeySelector: (value: IN2) => MaybePromise<K>,
	) {
		if (firstStream.environment !== secondStream.environment) {
			throw new Error(
				"Connected stream inputs must belong to the same execution environment",
			);
		}
	}

	/**
	 * Like `ConnectedStreams.map()`, with both inputs partitioned by key. The
	 * default operator name is `"Co-Map"`.
	 */
	map<OUT>(
		mapper: CoMapFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	map<OUT>(
		createMapper: () => CoMapFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	map<OUT>(
		mapperOrFactory:
			| CoMapFunction<IN1, IN2, OUT>
			| (() => CoMapFunction<IN1, IN2, OUT>),
		name = "Co-Map",
	): DataStream<OUT> {
		const isFactory = typeof mapperOrFactory === "function";
		const nodeId = this.firstStream.environment.addTwoInputTransform<
			IN1,
			IN2,
			OUT
		>(
			[this.firstStream.nodeId, this.secondStream.nodeId],
			name,
			coMapTransform(
				() =>
					isFactory
						? (mapperOrFactory as () => CoMapFunction<IN1, IN2, OUT>)()
						: (mapperOrFactory as CoMapFunction<IN1, IN2, OUT>),
				name,
				!isFactory,
			),
			{
				inputDistributions: keyedConnectedInputDistributions(
					this.firstKeySelector,
					this.secondKeySelector,
				),
			},
		);
		return this.firstStream.environment.stream<OUT>(nodeId);
	}

	/**
	 * Like `ConnectedStreams.flatMap()`, with both inputs partitioned by key.
	 * The default operator name is `"Co-Flat Map"`.
	 */
	flatMap<OUT>(
		mapper: CoFlatMapFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	flatMap<OUT>(
		createMapper: () => CoFlatMapFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	flatMap<OUT>(
		mapperOrFactory:
			| CoFlatMapFunction<IN1, IN2, OUT>
			| (() => CoFlatMapFunction<IN1, IN2, OUT>),
		name = "Co-Flat Map",
	): DataStream<OUT> {
		const isFactory = typeof mapperOrFactory === "function";
		const nodeId = this.firstStream.environment.addTwoInputTransform<
			IN1,
			IN2,
			OUT
		>(
			[this.firstStream.nodeId, this.secondStream.nodeId],
			name,
			coFlatMapTransform(
				() =>
					isFactory
						? (mapperOrFactory as () => CoFlatMapFunction<IN1, IN2, OUT>)()
						: (mapperOrFactory as CoFlatMapFunction<IN1, IN2, OUT>),
				name,
				!isFactory,
			),
			{
				inputDistributions: keyedConnectedInputDistributions(
					this.firstKeySelector,
					this.secondKeySelector,
				),
			},
		);
		return this.firstStream.environment.stream<OUT>(nodeId);
	}

	/**
	 * Runs a `KeyedCoProcessFunction`, whose two callbacks share keyed state
	 * and timers for the current key. State and timers are saved with
	 * checkpoints and move with their keys on rescale. Pass a factory to give
	 * each subtask its own function; a single one works only at parallelism
	 * 1, and execution fails otherwise. The default operator name is
	 * `"Keyed Co-Process Function"`.
	 */
	process<OUT>(
		processor: KeyedCoProcessFunction<K, IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		createProcessor: () => KeyedCoProcessFunction<K, IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		processorOrFactory:
			| KeyedCoProcessFunction<K, IN1, IN2, OUT>
			| (() => KeyedCoProcessFunction<K, IN1, IN2, OUT>),
		name = "Keyed Co-Process Function",
	): DataStream<OUT> {
		const isFactory = typeof processorOrFactory === "function";
		let nodeId = 0;
		nodeId = this.firstStream.environment.addTwoInputTransform<IN1, IN2, OUT>(
			[this.firstStream.nodeId, this.secondStream.nodeId],
			name,
			keyedCoProcessTransform(
				() =>
					isFactory
						? (
								processorOrFactory as () => KeyedCoProcessFunction<
									K,
									IN1,
									IN2,
									OUT
								>
							)()
						: (processorOrFactory as KeyedCoProcessFunction<K, IN1, IN2, OUT>),
				this.firstKeySelector,
				this.secondKeySelector,
				() => nodeId,
				name,
				!isFactory,
			),
			{
				rescaleState: (
					states,
					oldParallelism,
					newParallelism,
					_context,
					oldMaxParallelism,
					newMaxParallelism,
					oldHash,
					newHash,
				) =>
					rescaleKeyedProcessSnapshots<K>(
						states,
						oldParallelism,
						newParallelism,
						undefined,
						oldMaxParallelism ?? oldParallelism,
						newMaxParallelism ?? newParallelism,
						oldHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
						newHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
					),
				inputDistributions: keyedConnectedInputDistributions(
					this.firstKeySelector,
					this.secondKeySelector,
				),
				sideOutputMode: "emit",
			},
		);
		return this.firstStream.environment.stream<OUT>(nodeId);
	}
}

/**
 * A stream connected to a broadcast stream by `DataStream.connect()`. The
 * regular stream keeps its partitioning, and every subtask of the operator
 * receives every broadcast record. The operator runs at parallelism 1 until
 * `setParallelism()` is called on the stream it returns.
 */
export class BroadcastConnectedStreams<IN1, IN2> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		/** The stream whose records go to `processElement()`. */
		readonly regularStream: DataStream<IN1>,
		/** The stream whose records go to `processBroadcastElement()`. */
		readonly broadcastStream: BroadcastStream<IN2>,
	) {}

	/**
	 * Runs a `BroadcastProcessFunction`. Broadcast records can update the
	 * broadcast state named by the broadcast stream's descriptors, which
	 * regular records can only read. Checkpoints save the broadcast state, and
	 * each subtask restores all of it. Pass a factory to give each subtask its
	 * own function; a single one works only at parallelism 1, and execution
	 * fails otherwise. The default operator name is
	 * `"Broadcast Process Function"`.
	 */
	process<OUT>(
		processor: BroadcastProcessFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		createProcessor: () => BroadcastProcessFunction<IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		processorOrFactory:
			| BroadcastProcessFunction<IN1, IN2, OUT>
			| (() => BroadcastProcessFunction<IN1, IN2, OUT>),
		name = "Broadcast Process Function",
	): DataStream<OUT> {
		const isFactory = typeof processorOrFactory === "function";
		let nodeId = 0;
		nodeId = this.regularStream.environment.addTwoInputTransform<IN1, IN2, OUT>(
			[this.regularStream.nodeId, this.broadcastStream.nodeId],
			name,
			broadcastProcessTransform(
				() =>
					isFactory
						? (
								processorOrFactory as () => BroadcastProcessFunction<
									IN1,
									IN2,
									OUT
								>
							)()
						: (processorOrFactory as BroadcastProcessFunction<IN1, IN2, OUT>),
				() => nodeId,
				name,
				new Set(
					this.broadcastStream.stateDescriptors.map(
						({ name: stateName }) => stateName,
					),
				),
				!isFactory,
			),
			{
				rescaleState: (states, oldParallelism, newParallelism) =>
					rescaleOperatorState(states, oldParallelism, newParallelism),
				inputDistributions: [
					{
						kind: "partition",
						...(this.regularStream.inputPartitioner && {
							partitioner: this.regularStream.inputPartitioner,
						}),
					},
					{ kind: "broadcast" },
				],
				sideOutputMode: "emit",
			},
		);
		return this.regularStream.environment.stream<OUT>(nodeId);
	}
}

/**
 * A keyed stream connected to a broadcast stream by `KeyedStream.connect()`.
 * The keyed records are partitioned by key, and every subtask of the
 * operator receives every broadcast record. The operator runs at the keyed
 * stream's parallelism.
 */
export class KeyedBroadcastConnectedStreams<K, IN1, IN2> {
	private readonly parallelism: number;

	/** @internal Created by the stream API, not by callers. */
	constructor(
		/** The stream that was keyed; its records go to `processElement()`. */
		readonly keyedStream: DataStream<IN1>,
		/** The stream whose records go to `processBroadcastElement()`. */
		readonly broadcastStream: BroadcastStream<IN2>,
		/** Selects the key of a record of `keyedStream`. */
		readonly keySelector: (value: IN1) => MaybePromise<K>,
		parallelism = 1,
	) {
		if (keyedStream.environment !== broadcastStream.environment) {
			throw new Error(
				"Connected stream inputs must belong to the same execution environment",
			);
		}
		this.parallelism = validateParallelism(parallelism);
	}

	/**
	 * Runs a `KeyedBroadcastProcessFunction`. Keyed records get keyed state
	 * and timers for their key and can only read broadcast state; broadcast
	 * records can update broadcast state and reach the keyed state of every
	 * key with `applyToKeyedState()`. Checkpoints save both; keyed state and
	 * timers move with their keys on rescale, and each subtask restores all
	 * of the broadcast state. The default operator name is
	 * `"Keyed Broadcast Process Function"`.
	 *
	 * @throws Error if a single function, not a factory, is given while the
	 * keyed stream's parallelism is above 1.
	 */
	process<OUT>(
		processor: KeyedBroadcastProcessFunction<K, IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		createProcessor: () => KeyedBroadcastProcessFunction<K, IN1, IN2, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		processorOrFactory:
			| KeyedBroadcastProcessFunction<K, IN1, IN2, OUT>
			| (() => KeyedBroadcastProcessFunction<K, IN1, IN2, OUT>),
		name = "Keyed Broadcast Process Function",
	): DataStream<OUT> {
		const isFactory = typeof processorOrFactory === "function";
		if (this.parallelism > 1 && !isFactory) {
			throw new Error(
				"Parallel keyed broadcast process functions must be created by a factory",
			);
		}
		let nodeId = 0;
		nodeId = this.keyedStream.environment.addTwoInputTransform<IN1, IN2, OUT>(
			[this.keyedStream.nodeId, this.broadcastStream.nodeId],
			name,
			keyedBroadcastProcessTransform(
				() =>
					isFactory
						? (
								processorOrFactory as () => KeyedBroadcastProcessFunction<
									K,
									IN1,
									IN2,
									OUT
								>
							)()
						: (processorOrFactory as KeyedBroadcastProcessFunction<
								K,
								IN1,
								IN2,
								OUT
							>),
				this.keySelector,
				() => nodeId,
				name,
				new Set(
					this.broadcastStream.stateDescriptors.map(
						({ name: stateName }) => stateName,
					),
				),
				!isFactory,
			),
			{
				parallelism: this.parallelism,
				rescaleState: (
					states,
					oldParallelism,
					newParallelism,
					_context,
					oldMaxParallelism,
					newMaxParallelism,
					oldHash,
					newHash,
				) =>
					rescaleKeyedBroadcastProcessState(
						states,
						oldParallelism,
						newParallelism,
						oldMaxParallelism ?? oldParallelism,
						newMaxParallelism ?? newParallelism,
						oldHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
						newHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
					),
				inputDistributions: [
					{
						kind: "keyed",
						keySelector: (value) => this.keySelector(value as IN1),
					},
					{ kind: "broadcast" },
				],
				sideOutputMode: "emit",
			},
		);
		return this.keyedStream.environment.stream<OUT>(nodeId);
	}
}
