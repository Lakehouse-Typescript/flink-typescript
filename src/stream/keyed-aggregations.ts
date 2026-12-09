// The rolling aggregations of a KeyedStream: the keyed reduce operator, and
// the reducers that sum(), min(), max(), minBy() and maxBy() run on it.

import { transformAsyncIterable } from "./async-iterable.js";
import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import { readRoutedKey } from "./local-exchange.js";
import { keyedValueToken } from "./managed-state.js";
import type { OperatorIoMetrics } from "./metrics.js";
import type { MaybePromise, SourceContext, StreamElement } from "./types.js";
import {
	isPromiseLike,
	isStreamCheckpointBarrier,
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
} from "./types.js";
import {
	compareKeyedComparableValues,
	copyAggregateResult,
	keyedComparableValue,
	numericAggregateValue,
	recordElement,
} from "./window-runtime.js";
import type { KeyedComparableValue } from "./window-runtime.js";

/** Combines a key's previous aggregate with its current record. */
export type KeyedReducer<T> = (previous: T, current: T) => MaybePromise<T>;

/**
 * Runs one subtask of a keyed reduce operator: emits a copy of each key's
 * running reduction, and saves the latest value of each key, as keyed state,
 * with each checkpoint barrier. It records its own input metrics.
 */
export function keyedReduceSubtask<K, T>(
	context: SourceContext,
	nodeId: number,
	selector: (value: T) => MaybePromise<K>,
	reducer: KeyedReducer<T>,
): (
	taskInput: AsyncIterable<StreamElement<T>>,
	subtaskIndex: number | undefined,
	metrics: OperatorIoMetrics,
) => AsyncIterable<StreamElement<T>> {
	return (taskInput, subtaskIndex, metrics) => {
		const stateKey = checkpointStateKey("operator", nodeId, subtaskIndex);
		const restored = context.restoredState.get(stateKey);
		const state =
			restored instanceof Map
				? new Map(restored as Map<string, { key: K; value: T }>)
				: new Map<string, { key: K; value: T }>();
		return transformAsyncIterable(taskInput, (element) => {
			if ("kind" in element) metrics.recordInput(element);
			else metrics.recordRecordInput();
			if (isStreamCheckpointBarrier(element)) {
				return withCheckpointState(element, stateKey, new Map(state));
			}
			if (isStreamSideOutput(element)) return element;
			if (isStreamWatermark(element)) return element;
			if (isStreamWatermarkStatus(element)) return element;

			const routed = readRoutedKey<T, K>(element);
			const selected = routed.found
				? (routed.key as K)
				: selector(element.value);
			const reduceForKey = (key: K) => {
				const token = keyedValueToken(key);
				const previous = state.get(token);
				const reduced = previous
					? reducer(previous.value, element.value)
					: element.value;
				const emit = (value: T) => {
					state.set(token, {
						key: previous ? previous.key : cloneCheckpointState(key),
						value,
					});
					// The state keeps `value`; emit a copy that later stages
					// and later reductions can change independently.
					return recordElement({
						...element,
						value: copyAggregateResult(value),
					});
				};
				return isPromiseLike(reduced)
					? Promise.resolve(reduced).then(emit)
					: emit(reduced);
			};
			return isPromiseLike(selected)
				? Promise.resolve(selected).then(reduceForKey)
				: reduceForKey(selected);
		});
	};
}

/**
 * The reducer of `KeyedStream.sum()`: of the records themselves, or, with a
 * selector, of the number it reads, stored back with `update`.
 *
 * @throws TypeError if a selector comes without `update`, or `update`
 * without a selector.
 */
export function numericFieldReducer<T>(
	selectorOrName?: ((value: T) => MaybePromise<number>) | string,
	update?: (value: T, aggregate: number) => MaybePromise<T>,
): KeyedReducer<T> {
	const hasSelector = typeof selectorOrName === "function";
	if (hasSelector && typeof update !== "function") {
		throw new TypeError("Record aggregations require an updater function");
	}
	if (!hasSelector && update !== undefined) {
		throw new TypeError(
			"A keyed aggregation updater requires a numeric selector",
		);
	}
	const selector = hasSelector
		? (selectorOrName as (value: T) => MaybePromise<number>)
		: (value: T) => numericAggregateValue(value);
	const updateValue = hasSelector
		? update!
		: (_value: T, aggregate: number) => aggregate as T;

	return async (previous, current) => {
		const previousValue = numericAggregateValue(await selector(previous));
		const currentValue = numericAggregateValue(await selector(current));
		return updateValue(current, previousValue + currentValue);
	};
}

/**
 * The reducer of `KeyedStream.min()` and `max()`: of the records themselves,
 * or, with a selector, of the value it reads, stored back with `update`.
 *
 * @throws TypeError if a selector comes without `update`, or `update`
 * without a selector.
 */
export function comparableFieldReducer<T>(
	operation: "min" | "max",
	selectorOrName?: ((value: T) => MaybePromise<KeyedComparableValue>) | string,
	update?: (value: T, aggregate: KeyedComparableValue) => MaybePromise<T>,
): KeyedReducer<T> {
	const hasSelector = typeof selectorOrName === "function";
	if (hasSelector && typeof update !== "function") {
		throw new TypeError("Record aggregations require an updater function");
	}
	if (!hasSelector && update !== undefined) {
		throw new TypeError("A keyed aggregation updater requires a selector");
	}
	const selector = hasSelector
		? (selectorOrName as (value: T) => MaybePromise<KeyedComparableValue>)
		: (value: T) => keyedComparableValue(value);
	const updateValue = hasSelector
		? update!
		: (_value: T, aggregate: KeyedComparableValue) => aggregate as T;

	return async (previous, current) => {
		const previousValue = keyedComparableValue(await selector(previous));
		const currentValue = keyedComparableValue(await selector(current));
		const comparison = compareKeyedComparableValues(
			currentValue,
			previousValue,
		);
		const aggregate =
			operation === "min"
				? comparison < 0
					? currentValue
					: previousValue
				: comparison > 0
					? currentValue
					: previousValue;
		return updateValue(current, aggregate);
	};
}

/**
 * The reducer of `KeyedStream.minBy()`: keeps the record with the smaller
 * value, the earlier one on a tie unless `first` is false.
 */
export function minByReducer<T>(
	selector: (value: T) => MaybePromise<KeyedComparableValue>,
	first: boolean,
): KeyedReducer<T> {
	return async (previous, current) => {
		const previousValue = keyedComparableValue(await selector(previous));
		const currentValue = keyedComparableValue(await selector(current));
		const comparison = compareKeyedComparableValues(
			currentValue,
			previousValue,
		);
		return comparison < 0 || (comparison === 0 && !first) ? current : previous;
	};
}

/**
 * The reducer of `KeyedStream.maxBy()`: keeps the record with the larger
 * value, the earlier one on a tie unless `first` is false.
 */
export function maxByReducer<T>(
	selector: (value: T) => MaybePromise<KeyedComparableValue>,
	first: boolean,
): KeyedReducer<T> {
	return async (previous, current) => {
		const previousValue = keyedComparableValue(await selector(previous));
		const currentValue = keyedComparableValue(await selector(current));
		const comparison = compareKeyedComparableValues(
			currentValue,
			previousValue,
		);
		return comparison > 0 || (comparison === 0 && !first) ? current : previous;
	};
}
