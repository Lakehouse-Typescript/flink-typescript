import { mergeStreamElements } from "./async-iterable.js";
import {
	keyedProcessTransform,
	rescaleKeyedProcessState,
} from "./keyed-process-function.js";
import type {
	KeyedOnTimerContext,
	KeyedProcessContext,
	KeyedProcessFunction,
	KeyedProcessStateExtension,
	KeyedTimerService,
	StreamCollector,
} from "./keyed-process-function.js";
import {
	KeyedStateBackend,
	OperatorStateBackend,
	rescaleOperatorState,
} from "./managed-state.js";
import type {
	BroadcastState,
	KeyedStateContext,
	KeyedStateFunction,
	ManagedStateDescriptor,
	MapStateDescriptor,
	ReadOnlyBroadcastState,
} from "./managed-state.js";
import {
	FLINK_KEY_GROUP_HASH_ALGORITHM,
	readRoutedKey,
} from "./local-exchange.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import type { MaybePromise, SourceContext, StreamElement } from "./types.js";
import { isStreamControlElement, OutputTag } from "./types.js";

export interface KeyedBroadcastProcessReadOnlyContext<K> {
	timestamp(): number | undefined;
	currentProcessingTime(): number;
	currentWatermark(): number;
	getCurrentKey(): K;
	timerService(): KeyedTimerService;
	getBroadcastState<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
	): ReadOnlyBroadcastState<UK, UV>;
	output<T>(tag: OutputTag<T>, value: T): void;
}

export interface KeyedBroadcastProcessContext<K> {
	timestamp(): number | undefined;
	currentProcessingTime(): number;
	currentWatermark(): number;
	getBroadcastState<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
	): BroadcastState<UK, UV>;
	applyToKeyedState<Descriptor extends ManagedStateDescriptor>(
		descriptor: Descriptor,
		apply: KeyedStateFunction<K, Descriptor>,
	): Promise<void>;
	output<T>(tag: OutputTag<T>, value: T): void;
}

export interface KeyedBroadcastProcessOnTimerContext<K>
	extends KeyedBroadcastProcessReadOnlyContext<K> {
	timestamp(): number;
	readonly timeDomain: "event-time" | "processing-time";
}

export interface KeyedBroadcastProcessFunction<K, IN1, IN2, OUT> {
	open?(runtimeContext: KeyedStateContext<K>): MaybePromise<void>;
	processElement(
		value: IN1,
		context: KeyedBroadcastProcessReadOnlyContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	processBroadcastElement(
		value: IN2,
		context: KeyedBroadcastProcessContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	onTimer?(
		timestamp: number,
		context: KeyedBroadcastProcessOnTimerContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	close?(): MaybePromise<void>;
}

interface TaggedInput<IN1, IN2> {
	readonly side: "keyed" | "broadcast";
	readonly value: IN1 | IN2;
	readonly routedKeyFound: boolean;
	readonly routedKey?: unknown;
}

export function keyedBroadcastProcessTransform<K, IN1, IN2, OUT>(
	createFunction: () => KeyedBroadcastProcessFunction<K, IN1, IN2, OUT>,
	keySelector: (value: IN1) => MaybePromise<K>,
	getOperatorId: () => number,
	operatorName: string,
	broadcastStateNames: ReadonlySet<string>,
	usesSharedInstance = false,
): (
	inputs: readonly AsyncIterable<StreamElement<unknown>>[],
	context: SourceContext,
) => AsyncIterable<StreamElement<OUT>> {
	return async function* (inputs, context) {
		if (
			usesSharedInstance &&
			context.subtaskIndex !== undefined &&
			context.operatorParallelism !== 1
		) {
			throw new Error(
				"Parallel keyed broadcast process functions must be created by a factory",
			);
		}
		const keyedInput = inputs[0];
		const broadcastInput = inputs[1];
		if (!keyedInput || !broadcastInput) {
			throw new Error(`Operator ${operatorName} requires two input streams`);
		}

		const operator = createFunction();
		let keyedStateBackend: KeyedStateBackend<K> | undefined;
		let operatorStateBackend: OperatorStateBackend | undefined;
		const keyedProcessor: KeyedProcessFunction<
			K,
			TaggedInput<IN1, IN2>,
			OUT
		> = {
			open: async (runtimeContext) => {
				keyedStateBackend = runtimeContext as KeyedStateBackend<K>;
				await operator.open?.(runtimeContext);
			},
			processElement: async (value, keyedContext, output) => {
				if (value.side === "keyed") {
					await operator.processElement(
						value.value as IN1,
						createReadOnlyContext(
							keyedContext,
							operatorStateBackend!,
							broadcastStateNames,
						),
						output,
					);
					return;
				}

				const keyedBackend = keyedStateBackend!;
				keyedBackend.clearCurrentKey();
				await operator.processBroadcastElement(
					value.value as IN2,
					createMutableContext(
						keyedContext.timestamp,
						keyedContext.currentWatermark,
						keyedBackend,
						operatorStateBackend!,
						broadcastStateNames,
						keyedContext.output,
					),
					output,
				);
			},
			onTimer: (timestamp, timerContext, output) =>
				operator.onTimer?.(
					timestamp,
					createOnTimerContext(
						timerContext,
						operatorStateBackend!,
						broadcastStateNames,
					),
					output,
				),
			close: () => operator.close?.(),
		};
		const extension: KeyedProcessStateExtension = {
			restore(snapshot) {
				operatorStateBackend = new OperatorStateBackend(
					snapshot,
					context.createStateValueStorage?.(
						getOperatorId(),
						context.subtaskIndex,
						"broadcast-state",
					),
				);
				return operatorStateBackend;
			},
			snapshot(state) {
				return (state as OperatorStateBackend).snapshot();
			},
		};
		const selector = async (value: TaggedInput<IN1, IN2>): Promise<K> => {
			if (value.side === "broadcast") return undefined as K;
			if (value.routedKeyFound) return value.routedKey as K;
			return keySelector(value.value as IN1);
		};
		const taggedInputs = mergeStreamElements<TaggedInput<IN1, IN2>>([
			tagInput<IN1, IN2>(keyedInput, "keyed"),
			tagInput<IN1, IN2>(broadcastInput, "broadcast"),
		]);
		yield* keyedProcessTransform(
			selector,
			keyedProcessor,
			getOperatorId,
			context.subtaskIndex,
			extension,
		)(taggedInputs, context);
	};
}

export function rescaleKeyedBroadcastProcessState<K>(
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
	oldMaxParallelism = oldParallelism,
	newMaxParallelism = newParallelism,
	oldKeyGroupHashAlgorithm: KeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
	newKeyGroupHashAlgorithm: KeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
): ReadonlyMap<number | undefined, unknown> {
	return rescaleKeyedProcessState(
		states,
		oldParallelism,
		newParallelism,
		(operatorStates, previousParallelism, nextParallelism) =>
			rescaleOperatorState(
				operatorStates,
				previousParallelism,
				nextParallelism,
			),
		oldMaxParallelism,
		newMaxParallelism,
		oldKeyGroupHashAlgorithm,
		newKeyGroupHashAlgorithm,
	);
}

async function* tagInput<IN1, IN2>(
	input: AsyncIterable<StreamElement<unknown>>,
	side: TaggedInput<IN1, IN2>["side"],
): AsyncGenerator<StreamElement<TaggedInput<IN1, IN2>>, void, unknown> {
	for await (const element of input) {
		if (isStreamControlElement(element)) {
			yield element;
		} else {
			const routed = readRoutedKey<unknown, unknown>(element);
			yield {
				...element,
				value: {
					side,
					value: element.value as IN1 | IN2,
					routedKeyFound: routed.found,
					...(routed.found && { routedKey: routed.key }),
				},
			};
		}
	}
}

function createReadOnlyContext<K>(
	context: KeyedProcessContext<K>,
	operatorStateBackend: OperatorStateBackend,
	allowedStateNames: ReadonlySet<string>,
): KeyedBroadcastProcessReadOnlyContext<K> {
	return {
		timestamp: () => context.timestamp,
		currentProcessingTime: () => context.timerService().currentProcessingTime(),
		currentWatermark: () => context.currentWatermark,
		getCurrentKey: () => context.key,
		timerService: context.timerService,
		getBroadcastState: <UK, UV>(descriptor: MapStateDescriptor<UK, UV>) =>
			readOnlyMapState(
				getBroadcastState(descriptor, operatorStateBackend, allowedStateNames),
			),
		output: context.output,
	};
}

function createMutableContext<K>(
	timestamp: number | undefined,
	currentWatermark: number,
	keyedStateBackend: KeyedStateBackend<K>,
	operatorStateBackend: OperatorStateBackend,
	allowedStateNames: ReadonlySet<string>,
	output: KeyedProcessContext<K>["output"],
): KeyedBroadcastProcessContext<K> {
	return {
		timestamp: () => timestamp,
		currentProcessingTime: () => Date.now(),
		currentWatermark: () => currentWatermark,
		getBroadcastState: <UK, UV>(descriptor: MapStateDescriptor<UK, UV>) =>
			getBroadcastState(descriptor, operatorStateBackend, allowedStateNames),
		applyToKeyedState: (descriptor, apply) =>
			keyedStateBackend.applyToKeyedState(descriptor, apply),
		output,
	};
}

function createOnTimerContext<K>(
	context: KeyedOnTimerContext<K>,
	operatorStateBackend: OperatorStateBackend,
	allowedStateNames: ReadonlySet<string>,
): KeyedBroadcastProcessOnTimerContext<K> {
	return {
		timestamp: () => context.timestamp,
		currentProcessingTime: () => context.timerService().currentProcessingTime(),
		currentWatermark: () => context.currentWatermark,
		getCurrentKey: () => context.key,
		timerService: context.timerService,
		getBroadcastState: <UK, UV>(descriptor: MapStateDescriptor<UK, UV>) =>
			readOnlyMapState(
				getBroadcastState(descriptor, operatorStateBackend, allowedStateNames),
			),
		output: context.output,
		timeDomain: context.timeDomain,
	};
}

function getBroadcastState<K, V>(
	descriptor: MapStateDescriptor<K, V>,
	stateBackend: OperatorStateBackend,
	allowedStateNames: ReadonlySet<string>,
): BroadcastState<K, V> {
	if (!allowedStateNames.has(descriptor.name)) {
		throw new Error(
			`Broadcast state ${descriptor.name} was not registered on the input stream`,
		);
	}
	return stateBackend.getBroadcastState(descriptor);
}

function readOnlyMapState<K, V>(
	state: ReadOnlyBroadcastState<K, V>,
): ReadOnlyBroadcastState<K, V> {
	return {
		get: (key) => state.get(key),
		contains: (key) => state.contains(key),
		entries: () => state.entries(),
		keys: () => state.keys(),
		values: () => state.values(),
		isEmpty: () => state.isEmpty(),
	};
}
