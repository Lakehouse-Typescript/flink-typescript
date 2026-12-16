import { mergeStreamElements } from "./async-iterable.js";
import { captureCheckpointState } from "./checkpoint-pending.js";
import {
	checkpointStateKey,
	withIsolatedCheckpointState,
} from "./checkpoint-storage.js";
import {
	OperatorStateBackend,
	type BroadcastState,
	type MapStateDescriptor,
	type ReadOnlyBroadcastState,
} from "./managed-state.js";
import type { StreamCollector } from "./keyed-process-function.js";
import {
	tagInput,
	twoInputs,
	type TaggedInput as TaggedTwoInput,
} from "./co-process-function.js";
import {
	closeUserFunction,
	createOperatorRuntimeContext,
	rejectSharedParallelInstance,
	type OperatorRuntimeContext,
} from "./rich-functions.js";
import type { SourceContext, StreamElement, StreamRecord } from "./types.js";
import { isStreamCheckpointBarrier, isStreamControlElement } from "./types.js";

/**
 * Context of a `processElement()` call for a record of the non-broadcast
 * input: the record's timestamp, and broadcast state to read.
 */
export interface BroadcastProcessReadOnlyContext {
	/** Returns the timestamp of the record, if it has one. */
	timestamp(): number | undefined;
	/** Returns the current time, `Date.now()`. */
	currentProcessingTime(): number;
	/**
	 * Returns the broadcast state of `descriptor`, read-only.
	 *
	 * @throws Error when the descriptor was not passed to `broadcast()`.
	 */
	getBroadcastState<K, V>(
		descriptor: MapStateDescriptor<K, V>,
	): ReadOnlyBroadcastState<K, V>;
}

/** Context of a `processBroadcastElement()` call, with writable broadcast state. */
export interface BroadcastProcessContext
	extends BroadcastProcessReadOnlyContext {
	/**
	 * Returns the broadcast state of `descriptor`, writable.
	 *
	 * @throws Error when the descriptor was not passed to `broadcast()`.
	 */
	getBroadcastState<K, V>(
		descriptor: MapStateDescriptor<K, V>,
	): BroadcastState<K, V>;
}

/**
 * Processes a non-keyed stream connected to a broadcast stream. Every
 * subtask receives every broadcast record and keeps its own copy of the
 * broadcast state, so broadcast records must update it the same way
 * everywhere. The runtime calls `open()` before the first record,
 * `processElement()` for each record of the first input,
 * `processBroadcastElement()` for each broadcast record, and `close()` at
 * the end. Broadcast and operator state are included in checkpoints.
 */
export interface BroadcastProcessFunction<IN1, IN2, OUT> {
	/** Called once per attempt before the first record, with operator state. */
	open?(context: OperatorRuntimeContext): void | PromiseLike<void>;
	/** Called for each record of the non-broadcast input. */
	processElement(
		value: IN1,
		context: BroadcastProcessReadOnlyContext,
		output: StreamCollector<OUT>,
	): void | PromiseLike<void>;
	/** Called for each broadcast record. */
	processBroadcastElement(
		value: IN2,
		context: BroadcastProcessContext,
		output: StreamCollector<OUT>,
	): void | PromiseLike<void>;
	/**
	 * Called once when the inputs end or the attempt fails. When the attempt
	 * is already failing, an error from `close()` is ignored.
	 */
	close?(): void | PromiseLike<void>;
}

type InputSide = "regular" | "broadcast";

type TaggedInput<IN1, IN2> = TaggedTwoInput<IN1, IN2, InputSide>;

export function broadcastProcessTransform<IN1, IN2, OUT>(
	createFunction: () => BroadcastProcessFunction<IN1, IN2, OUT>,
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
			"broadcast process",
		);
		const [regularInput, broadcastInput] = twoInputs(inputs, operatorName);

		const operatorId = getOperatorId();
		const stateKey = checkpointStateKey(
			"operator",
			operatorId,
			context.subtaskIndex,
		);
		const stateBackend = new OperatorStateBackend(
			context.restoredState.get(stateKey),
			context.createStateValueStorage?.(
				operatorId,
				context.subtaskIndex,
				"operator-state",
			),
		);
		const operator = createFunction();
		let opened = false;
		let failing = false;
		const inputsWithSide = mergeStreamElements<TaggedInput<IN1, IN2>>([
			tagInput<IN1, IN2, InputSide>(regularInput, "regular"),
			tagInput<IN1, IN2, InputSide>(broadcastInput, "broadcast"),
		]);

		try {
			opened = true;
			await operator.open?.(
				createOperatorRuntimeContext(
					context,
					operatorId,
					operatorName,
					stateBackend,
				),
			);
			for await (const element of inputsWithSide) {
				context.signal.throwIfAborted();
				if (isStreamCheckpointBarrier(element)) {
					yield withIsolatedCheckpointState(
						element,
						stateKey,
						captureCheckpointState(stateBackend, context.signal),
					);
					continue;
				}
				if (isStreamControlElement(element)) {
					yield element as StreamElement<OUT>;
					continue;
				}

				const record = element as StreamRecord<TaggedInput<IN1, IN2>>;
				const output: StreamElement<OUT>[] = [];
				const collector: StreamCollector<OUT> = {
					collect(value, timestamp = record.timestamp) {
						output.push({ value, timestamp });
					},
				};
				if (record.value.side === "regular") {
					await operator.processElement(
						record.value.value as IN1,
						createReadOnlyContext(
							record.timestamp,
							stateBackend,
							broadcastStateNames,
						),
						collector,
					);
				} else {
					await operator.processBroadcastElement(
						record.value.value as IN2,
						createMutableContext(
							record.timestamp,
							stateBackend,
							broadcastStateNames,
						),
						collector,
					);
				}
				yield* output;
			}
		} catch (error) {
			failing = true;
			throw error;
		} finally {
			if (opened) {
				await closeUserFunction(() => operator.close?.(), failing);
			}
		}
	};
}

function createReadOnlyContext(
	timestamp: number | undefined,
	stateBackend: OperatorStateBackend,
	allowedStateNames: ReadonlySet<string>,
): BroadcastProcessReadOnlyContext {
	return {
		timestamp: () => timestamp,
		currentProcessingTime: () => Date.now(),
		getBroadcastState: <K, V>(descriptor: MapStateDescriptor<K, V>) =>
			readOnlyMapState(
				getBroadcastState(descriptor, stateBackend, allowedStateNames),
			),
	};
}

function createMutableContext(
	timestamp: number | undefined,
	stateBackend: OperatorStateBackend,
	allowedStateNames: ReadonlySet<string>,
): BroadcastProcessContext {
	return {
		timestamp: () => timestamp,
		currentProcessingTime: () => Date.now(),
		getBroadcastState: <K, V>(descriptor: MapStateDescriptor<K, V>) =>
			getBroadcastState(descriptor, stateBackend, allowedStateNames),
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
