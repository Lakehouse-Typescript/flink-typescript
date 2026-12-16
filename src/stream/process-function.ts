import {
	checkpointStateKey,
	withIsolatedCheckpointState,
} from "./checkpoint-storage.js";
import { captureCheckpointState } from "./checkpoint-pending.js";
import { OperatorStateBackend } from "./managed-state.js";
import type {
	MaybePromise,
	OutputTag,
	SourceContext,
	StreamElement,
} from "./types.js";
import {
	isStreamCheckpointBarrier,
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
} from "./types.js";
import type { RichFunction } from "./rich-functions.js";
import {
	closeUserFunction,
	createOperatorRuntimeContext,
	rejectSharedParallelInstance,
} from "./rich-functions.js";
import { collector, type StreamCollector } from "./keyed-process-function.js";

/**
 * Time services of a non-keyed process function. Timers need a keyed
 * stream: the register and delete methods throw here.
 */
export interface ProcessFunctionTimerService {
	/** Returns the current time, `Date.now()`. */
	currentProcessingTime(): number;
	/** Returns the highest watermark the operator subtask has received. */
	currentWatermark(): number;
	/** Throws: timers need a keyed stream; use `keyBy(...).process(...)`. */
	registerEventTimeTimer(timestamp: number): void;
	/** Throws: timers need a keyed stream. */
	deleteEventTimeTimer(timestamp: number): void;
	/** Throws: timers need a keyed stream. */
	registerProcessingTimeTimer(timestamp: number): void;
	/** Throws: timers need a keyed stream. */
	deleteProcessingTimeTimer(timestamp: number): void;
}

/** Context of one `ProcessFunction.processElement()` call. */
export interface ProcessFunctionContext {
	/** Returns the timestamp of the record being processed, if it has one. */
	timestamp(): number | undefined;
	/** Returns the time services. */
	timerService(): ProcessFunctionTimerService;
	/**
	 * Sends `value` to the side output `tag`, with the record's timestamp.
	 * Outputs are emitted when `processElement()` resolves.
	 */
	output<T>(tag: OutputTag<T>, value: T): void;
}

/**
 * Context of a `ProcessFunction.onTimer()` call. Non-keyed streams cannot
 * register timers, so the runtime does not call `onTimer()` yet.
 */
export interface ProcessFunctionOnTimerContext extends ProcessFunctionContext {
	/** Returns the timer's timestamp. */
	timestamp(): number;
	/** Whether an event-time or a processing-time timer fired. */
	readonly timeDomain: "event-time" | "processing-time";
}

/**
 * Processes each record of a non-keyed stream, for `DataStream.process()`.
 * The runtime calls `open()` with an `OperatorRuntimeContext` before the
 * first record, `processElement()` for each record, and `close()` when the
 * input ends or the attempt fails. Its operator state is included in
 * checkpoints.
 */
export interface ProcessFunction<IN, OUT> extends RichFunction {
	/**
	 * Called for each record. Outputs collected with `output.collect()` get
	 * the record's timestamp unless they pass their own, and are emitted
	 * when the call resolves.
	 */
	processElement(
		value: IN,
		context: ProcessFunctionContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/** Not called yet: non-keyed streams cannot register timers. */
	onTimer?(
		timestamp: number,
		context: ProcessFunctionOnTimerContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
}

export function processFunctionTransform<IN, OUT>(
	createFunction: () => ProcessFunction<IN, OUT>,
	getOperatorId: () => number,
	operatorName: string,
	usesSharedInstance = false,
): (
	input: AsyncIterable<StreamElement<IN>>,
	context: SourceContext,
) => AsyncIterable<StreamElement<OUT>> {
	return async function* (input, context) {
		context.signal.throwIfAborted();
		rejectSharedParallelInstance(context, usesSharedInstance, "process");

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
		const runtimeContext = createOperatorRuntimeContext(
			context,
			operatorId,
			operatorName,
			stateBackend,
		);
		let currentWatermark = Number.NEGATIVE_INFINITY;
		let opened = false;
		let failing = false;

		try {
			opened = true;
			await operator.open?.(runtimeContext);

			for await (const element of input) {
				context.signal.throwIfAborted();
				if (isStreamCheckpointBarrier(element)) {
					yield withIsolatedCheckpointState(
						element,
						stateKey,
						captureCheckpointState(stateBackend, context.signal),
					);
					continue;
				}
				if (isStreamSideOutput(element)) {
					yield element;
					continue;
				}
				if (isStreamWatermark(element)) {
					currentWatermark = Math.max(currentWatermark, element.timestamp);
					yield element;
					continue;
				}
				if (isStreamWatermarkStatus(element)) {
					yield element;
					continue;
				}

				const emitted: StreamElement<OUT>[] = [];
				const timerService = createTimerService(() => currentWatermark);
				await operator.processElement(
					element.value,
					{
						timestamp: () => element.timestamp,
						timerService: () => timerService,
						output: <T>(tag: OutputTag<T>, value: T) => {
							emitted.push({
								kind: "side-output",
								tagId: tag.id,
								value,
								timestamp: element.timestamp,
							});
						},
					},
					collector(emitted, element.timestamp),
				);
				yield* emitted;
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

function createTimerService(
	getCurrentWatermark: () => number,
): ProcessFunctionTimerService {
	const unavailable = (): never => {
		throw new Error(
			"Timer registration requires a keyed stream; call keyBy(...).process(...)",
		);
	};
	return {
		currentProcessingTime: () => Date.now(),
		currentWatermark: getCurrentWatermark,
		registerEventTimeTimer: unavailable,
		deleteEventTimeTimer: unavailable,
		registerProcessingTimeTimer: unavailable,
		deleteProcessingTimeTimer: unavailable,
	};
}
