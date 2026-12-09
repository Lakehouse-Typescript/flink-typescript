import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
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

export interface ProcessFunctionTimerService {
	currentProcessingTime(): number;
	currentWatermark(): number;
	registerEventTimeTimer(timestamp: number): void;
	deleteEventTimeTimer(timestamp: number): void;
	registerProcessingTimeTimer(timestamp: number): void;
	deleteProcessingTimeTimer(timestamp: number): void;
}

export interface ProcessFunctionContext {
	timestamp(): number | undefined;
	timerService(): ProcessFunctionTimerService;
	output<T>(tag: OutputTag<T>, value: T): void;
}

export interface ProcessFunctionOnTimerContext extends ProcessFunctionContext {
	timestamp(): number;
	readonly timeDomain: "event-time" | "processing-time";
}

export interface ProcessFunction<IN, OUT> extends RichFunction {
	processElement(
		value: IN,
		context: ProcessFunctionContext,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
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
					yield withCheckpointState(element, stateKey, stateBackend.snapshot());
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
