// The rolling aggregations of a KeyedStream: the keyed reduce operator, and
// the reducers that sum(), min(), max(), minBy() and maxBy() run on it.

import {
	transformAsyncIterable,
	transformSyncAsyncIterable,
} from "./async-iterable.js";
import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import { keyedValueToken } from "./managed-state.js";
import { hasRoutedKey, routedKeyRequired } from "./routed-key.js";
import type { KeyedSubtaskRunner } from "./parallel-keyed-operator.js";
import type {
	MaybePromise,
	SourceContext,
	StreamElement,
	StreamRecord,
} from "./types.js";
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

type KeyedReduceState<K, T> = Map<string, { key: K; value: T }>;
type SmallIntegerKeyedReduceCache<K, T> = {
	entries: Array<{ key: K; value: T } | undefined> | undefined;
};

const SMALL_INTEGER_REDUCE_CACHE_LIMIT = 1_024;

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
	reducerIsSync = false,
	selectorIsSync = false,
): KeyedSubtaskRunner<T, T> {
	return (taskInput, subtaskIndex, metrics, keysRouted = true) => {
		const stateKey = checkpointStateKey("operator", nodeId, subtaskIndex);
		const restored = context.restoredState.get(stateKey);
		const state: KeyedReduceState<K, T> = new Map();
		if (restored instanceof Map) {
			for (const [token, entry] of restored as KeyedReduceState<K, T>) {
				state.set(token, { key: entry.key, value: entry.value });
			}
		}
		const smallIntegerStateCache:
			| SmallIntegerKeyedReduceCache<K, T>
			| undefined = reducerIsSync ? { entries: undefined } : undefined;
		const reduceSyncRecord = (key: K, record: StreamRecord<T>) =>
			reduceKeyedRecordSync(
				key,
				record,
				state,
				reducer as (previous: T, current: T) => T,
				smallIntegerStateCache!,
			);
		const reduceRecord = reducerIsSync
			? reduceSyncRecord
			: (key: K, record: StreamRecord<T>) =>
					reduceKeyedRecord(key, record, state, reducer);
		if (reducerIsSync && selectorIsSync) {
			return transformSyncAsyncIterable<StreamElement<T>, StreamElement<T>>(
				taskInput,
				(element) => {
					if ("kind" in element) metrics.recordInput(element);
					else metrics.recordRecordInput();
					if (isStreamCheckpointBarrier(element)) {
						return withCheckpointState(element, stateKey, new Map(state));
					}
					if (isStreamSideOutput(element)) return element;
					if (isStreamWatermark(element)) return element;
					if (isStreamWatermarkStatus(element)) return element;

					const record = element as StreamRecord<T>;
					const key =
						keysRouted && hasRoutedKey(record)
							? (routedKeyRequired(record) as K)
							: (selector(record.value) as K);
					return reduceSyncRecord(key, record);
				},
			);
		}
		return transformAsyncIterable<StreamElement<T>, StreamElement<T>>(
			taskInput,
			(element) => {
				if ("kind" in element) metrics.recordInput(element);
				else metrics.recordRecordInput();
				if (isStreamCheckpointBarrier(element)) {
					return withCheckpointState(element, stateKey, new Map(state));
				}
				if (isStreamSideOutput(element)) return element;
				if (isStreamWatermark(element)) return element;
				if (isStreamWatermarkStatus(element)) return element;

				const record = element as StreamRecord<T>;
				const selected =
					keysRouted && hasRoutedKey(record)
						? (routedKeyRequired(record) as K)
						: selector(record.value);
				return isPromiseLike(selected)
					? Promise.resolve(selected).then((key) => reduceRecord(key, record))
					: reduceRecord(selected, record);
			},
		);
	};
}

function reduceKeyedRecordSync<K, T>(
	key: K,
	record: StreamRecord<T>,
	state: KeyedReduceState<K, T>,
	reducer: (previous: T, current: T) => T,
	smallIntegerStateCache: SmallIntegerKeyedReduceCache<K, T>,
): StreamElement<T> {
	const smallKey = smallIntegerKey(key);
	let token: string | undefined;
	let previous: { key: K; value: T } | undefined;
	if (smallKey !== undefined) {
		let entries = smallIntegerStateCache.entries;
		if (entries === undefined) {
			entries = new Array(SMALL_INTEGER_REDUCE_CACHE_LIMIT);
			smallIntegerStateCache.entries = entries;
		}
		previous = entries[smallKey];
		if (previous === undefined) {
			token = keyedValueToken(key);
			previous = state.get(token);
			if (previous !== undefined) entries[smallKey] = previous;
		}
	} else {
		token = keyedValueToken(key);
		previous = state.get(token);
	}
	const reduced = previous
		? reducer(previous.value, record.value)
		: record.value;
	if (previous) {
		previous.value = reduced;
	} else {
		const entry = { key: cloneCheckpointState(key), value: reduced };
		state.set(token ?? keyedValueToken(key), entry);
		if (smallKey !== undefined) {
			smallIntegerStateCache.entries![smallKey] = entry;
		}
	}
	return recordElement({ ...record, value: copyAggregateResult(reduced) });
}

function smallIntegerKey(key: unknown): number | undefined {
	return typeof key === "number" &&
		key >= 0 &&
		key < SMALL_INTEGER_REDUCE_CACHE_LIMIT &&
		(key | 0) === key &&
		(key !== 0 || !Object.is(key, -0))
		? key
		: undefined;
}

function reduceKeyedRecord<K, T>(
	key: K,
	record: StreamRecord<T>,
	state: KeyedReduceState<K, T>,
	reducer: KeyedReducer<T>,
): MaybePromise<StreamElement<T>> {
	const token = keyedValueToken(key);
	const previous = state.get(token);
	const reduced = previous
		? reducer(previous.value, record.value)
		: record.value;
	if (isPromiseLike(reduced)) {
		return Promise.resolve(reduced).then((value) =>
			emitKeyedReduction(token, key, previous, record, state, value),
		);
	}
	return emitKeyedReduction(token, key, previous, record, state, reduced);
}

function emitKeyedReduction<K, T>(
	token: string,
	key: K,
	previous: { key: K; value: T } | undefined,
	record: StreamRecord<T>,
	state: KeyedReduceState<K, T>,
	value: T,
): StreamElement<T> {
	if (previous) {
		previous.value = value;
	} else {
		state.set(token, { key: cloneCheckpointState(key), value });
	}
	// The state keeps `value`; later stages can change this emitted copy.
	return recordElement({ ...record, value: copyAggregateResult(value) });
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
