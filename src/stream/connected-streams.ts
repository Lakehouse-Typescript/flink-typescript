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

export class ConnectedStreams<IN1, IN2> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		readonly firstStream: DataStream<IN1>,
		readonly secondStream: DataStream<IN2>,
	) {}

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

export class KeyedConnectedStreams<K, IN1, IN2> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		readonly firstStream: DataStream<IN1>,
		readonly secondStream: DataStream<IN2>,
		readonly firstKeySelector: (value: IN1) => MaybePromise<K>,
		readonly secondKeySelector: (value: IN2) => MaybePromise<K>,
	) {
		if (firstStream.environment !== secondStream.environment) {
			throw new Error(
				"Connected stream inputs must belong to the same execution environment",
			);
		}
	}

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

export class BroadcastConnectedStreams<IN1, IN2> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		readonly regularStream: DataStream<IN1>,
		readonly broadcastStream: BroadcastStream<IN2>,
	) {}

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

export class KeyedBroadcastConnectedStreams<K, IN1, IN2> {
	private readonly parallelism: number;

	/** @internal Created by the stream API, not by callers. */
	constructor(
		readonly keyedStream: DataStream<IN1>,
		readonly broadcastStream: BroadcastStream<IN2>,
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
