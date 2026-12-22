import { mergeStreamElements } from "./async-iterable.js";
import {
	keyedShuffle,
	readsWithAbort,
	workerKeyedShuffle,
	workerSubtaskIndices,
	withProducerSubtask,
} from "./local-exchange.js";
import type { MaybePromise, SourceContext, StreamElement } from "./types.js";
import {
	createOperatorIoMetrics,
	observeOperatorInput,
	observeOperatorOutput,
	subtaskMetricGroup,
} from "./metrics.js";
import type { OperatorIoMetrics } from "./metrics.js";

/** Runs one subtask of a keyed operator over the records routed to it. */
export type KeyedSubtaskRunner<T, U> = (
	input: AsyncIterable<StreamElement<T>>,
	subtaskIndex: number | undefined,
	metrics: OperatorIoMetrics,
	keysRouted: boolean,
) => AsyncIterable<StreamElement<U>>;

export function parallelKeyedOperator<T, U, K>(
	input: AsyncIterable<StreamElement<T>>,
	context: SourceContext,
	operatorId: number,
	parallelism: number,
	selector: (value: T) => MaybePromise<K>,
	runSubtask: KeyedSubtaskRunner<T, U>,
	trackLateRecordsDropped = false,
	recordInputInline = false,
	keySelectorIsSync = false,
	selectKeyInSubtask = false,
): AsyncIterable<StreamElement<U>> {
	const run = (
		taskInput: AsyncIterable<StreamElement<T>>,
		subtaskIndex: number | undefined,
		keysRouted = true,
	): AsyncIterable<StreamElement<U>> => {
		const metrics = createOperatorIoMetrics(
			subtaskMetricGroup(context.metricGroup, subtaskIndex),
			1,
			{ trackLateRecordsDropped },
		);
		const observedInput = recordInputInline
			? taskInput
			: observeOperatorInput(taskInput, metrics);
		return observeOperatorOutput(
			runSubtask(observedInput, subtaskIndex, metrics, keysRouted),
			metrics,
		);
	};
	const workerRuntime = context.workerRuntime;
	const distributedRuntime =
		workerRuntime && workerRuntime.workerCount > 1 ? workerRuntime : undefined;
	if (parallelism === 1 && !distributedRuntime) {
		// A single subtask can select its own key without tagging every record.
		const keysRouted = !(selectKeyInSubtask && keySelectorIsSync);
		const [subtaskInput] = keyedShuffle(
			keysRouted ? input : readsWithAbort(input, context.signal),
			parallelism,
			selector,
			context.signal,
			context.maxParallelism ?? parallelism,
			keysRouted,
			keySelectorIsSync,
			context.inputIsExclusive ?? false,
		);
		if (!subtaskInput) {
			throw new Error("Keyed input is missing for subtask 0");
		}
		return withProducerSubtask(
			run(subtaskInput, undefined, keysRouted),
			operatorId,
			1,
			0,
		);
	}
	const inputs = distributedRuntime
		? workerKeyedShuffle(
				input,
				parallelism,
				selector,
				context.signal,
				distributedRuntime,
				`keyed-operator-${operatorId}`,
				operatorId,
				context.maxParallelism ?? parallelism,
				keySelectorIsSync,
				context.inputIsExclusive ?? false,
			)
		: keyedShuffle(
				input,
				parallelism,
				selector,
				context.signal,
				context.maxParallelism ?? parallelism,
				true,
				keySelectorIsSync,
				context.inputIsExclusive ?? false,
			);
	return mergeStreamElements(
		workerSubtaskIndices(
			workerRuntime,
			"operator",
			operatorId,
			parallelism,
		).map((subtaskIndex) => {
			const subtaskInput = inputs[subtaskIndex];
			if (!subtaskInput) {
				throw new Error(`Keyed input is missing for subtask ${subtaskIndex}`);
			}
			const output = run(
				subtaskInput,
				parallelism === 1 ? undefined : subtaskIndex,
			);
			return context.trackProducerSubtask === false
				? output
				: withProducerSubtask(output, operatorId, parallelism, subtaskIndex);
		}),
	);
}
