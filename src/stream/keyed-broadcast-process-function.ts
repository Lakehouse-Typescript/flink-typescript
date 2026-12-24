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
	type KeyedStateBackend,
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
import { FLINK_KEY_GROUP_HASH_ALGORITHM } from "./local-exchange.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import {
	tagInput,
	twoInputs,
	type TaggedInput as TaggedTwoInput,
} from "./co-process-function.js";
import { rejectSharedParallelInstance } from "./rich-functions.js";
import type { MaybePromise, SourceContext, StreamElement } from "./types.js";
import type { OutputTag } from "./types.js";

/**
 * Context of a `processElement()` call for a keyed record: the record's
 * key and timers, and broadcast state to read.
 */
export interface KeyedBroadcastProcessReadOnlyContext<K> {
	/** Returns the timestamp of the record or timer, if it has one. */
	timestamp(): number | undefined;
	/** Returns the current time, `Date.now()`. */
	currentProcessingTime(): number;
	/** Returns the operator's watermark when the call started. */
	currentWatermark(): number;
	/** Returns the key of the record or timer being processed. */
	getCurrentKey(): K;
	/** Returns the timers of the current key. */
	timerService(): KeyedTimerService;
	/**
	 * Returns the broadcast state of `descriptor`, read-only.
	 *
	 * @throws Error when the descriptor was not passed to `broadcast()`.
	 */
	getBroadcastState<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
	): ReadOnlyBroadcastState<UK, UV>;
	/**
	 * Sends `value` to the side output `tag`, with the record's or timer's
	 * timestamp. Outputs are emitted when the call resolves.
	 */
	output<T>(tag: OutputTag<T>, value: T): void;
}

/**
 * Context of a `processBroadcastElement()` call. A broadcast record has no
 * key, so there are no timers, and keyed state is reached only through
 * `applyToKeyedState()`.
 */
export interface KeyedBroadcastProcessContext<K> {
	/** Returns the timestamp of the broadcast record, if it has one. */
	timestamp(): number | undefined;
	/** Returns the current time, `Date.now()`. */
	currentProcessingTime(): number;
	/** Returns the operator's watermark when the call started. */
	currentWatermark(): number;
	/**
	 * Returns the broadcast state of `descriptor`, writable.
	 *
	 * @throws Error when the descriptor was not passed to `broadcast()`.
	 */
	getBroadcastState<UK, UV>(
		descriptor: MapStateDescriptor<UK, UV>,
	): BroadcastState<UK, UV>;
	/**
	 * Calls `apply` for each key of this subtask that has state for
	 * `descriptor`, one key at a time, with that key's state.
	 */
	applyToKeyedState<Descriptor extends ManagedStateDescriptor>(
		descriptor: Descriptor,
		apply: KeyedStateFunction<K, Descriptor>,
	): Promise<void>;
	/**
	 * Sends `value` to the side output `tag`, with the broadcast record's
	 * timestamp. Outputs are emitted when the call resolves.
	 */
	output<T>(tag: OutputTag<T>, value: T): void;
}

/** Context of a `KeyedBroadcastProcessFunction.onTimer()` call. */
export interface KeyedBroadcastProcessOnTimerContext<K>
	extends KeyedBroadcastProcessReadOnlyContext<K> {
	/** Returns the timer's timestamp. */
	timestamp(): number;
	/** Whether an event-time or a processing-time timer fired. */
	readonly timeDomain: "event-time" | "processing-time";
}

/**
 * Processes a keyed stream connected to a broadcast stream. Every subtask
 * receives every broadcast record and keeps its own copy of the broadcast
 * state, so broadcast records must update it the same way everywhere. The
 * runtime calls `open()` before the first record, `processElement()` for
 * each keyed record, `processBroadcastElement()` for each broadcast record,
 * `onTimer()` for each timer, and `close()` at the end. Keyed state,
 * broadcast state, and timers are included in checkpoints.
 */
export interface KeyedBroadcastProcessFunction<K, IN1, IN2, OUT> {
	/**
	 * Called once per attempt before the first record. Get keyed state
	 * handles here; they act on the current key in later calls.
	 */
	open?(runtimeContext: KeyedStateContext<K>): MaybePromise<void>;
	/** Called for each keyed record, with that record's key as the current key. */
	processElement(
		value: IN1,
		context: KeyedBroadcastProcessReadOnlyContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/** Called for each broadcast record, with no current key. */
	processBroadcastElement(
		value: IN2,
		context: KeyedBroadcastProcessContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/**
	 * Called when a timer fires. A timer registered again for the same
	 * timestamp waits until time advances again.
	 */
	onTimer?(
		timestamp: number,
		context: KeyedBroadcastProcessOnTimerContext<K>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/**
	 * Called once when the inputs end or the attempt fails. When the attempt
	 * is already failing, an error from `close()` is ignored.
	 */
	close?(): MaybePromise<void>;
}

type InputSide = "keyed" | "broadcast";

type TaggedInput<IN1, IN2> = TaggedTwoInput<IN1, IN2, InputSide>;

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
		rejectSharedParallelInstance(
			context,
			usesSharedInstance,
			"keyed broadcast process",
		);
		const [keyedInput, broadcastInput] = twoInputs(inputs, operatorName);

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
			tagInput<IN1, IN2, InputSide>(keyedInput, "keyed"),
			tagInput<IN1, IN2, InputSide>(broadcastInput, "broadcast"),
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

export function rescaleKeyedBroadcastProcessState(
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
