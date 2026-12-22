// The per-record code of the stream API's one-input operators: map, filter,
// flatMap, timestamp assignment, side outputs, the rich function variants,
// and forEach sinks. DataStream and KeyedStream register these as graph
// nodes; this module only processes records.

import type { TimestampAssigner } from "./data-stream.js";
import { EventLoopSlicer } from "./event-loop-slicer.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import { keyPartitionForToken } from "./local-exchange.js";
import { keyedValueToken } from "./managed-state.js";
import type {
	MaybePromise,
	OutputTag,
	SinkContext,
	StreamElement,
	StreamFlatMap,
	StreamPredicate,
	StreamRecord,
	StreamSink,
	StreamSinkFactory,
	StreamTransform,
} from "./types.js";
import {
	isPromiseLike,
	isStreamCheckpointBarrier,
	isStreamControlElement,
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
} from "./types.js";
import { recordElement, timestampMilliseconds } from "./window-runtime.js";

/**
 * An operator that fused chains can call one element at a time.
 * `processElement` handles any element and returns a new record; unfused, it
 * runs over the operator's input. `processElementInPlace` rewrites a record
 * instead. Both must give the same result, as
 * test/record-operator-forms.test.mjs checks.
 */
export interface ElementOperator<T, U> {
	readonly processElement: (
		element: StreamElement<T>,
	) => MaybePromise<StreamElement<U>>;
	readonly processElementInPlace: (
		element: StreamRecord<T>,
	) => MaybePromise<void>;
}

/** The element forms of `DataStream.map()`. */
export function mapOperator<T, U>(
	mapper: StreamTransform<T, U>,
): ElementOperator<T, U> {
	const processElement = (
		element: StreamElement<T>,
	): MaybePromise<StreamElement<U>> => {
		if (isStreamControlElement(element)) return element as StreamElement<U>;
		const mapped = mapper(element.value);
		const createRecord = (value: U) => recordElement({ ...element, value });
		return isPromiseLike(mapped)
			? Promise.resolve(mapped).then(createRecord)
			: createRecord(mapped);
	};
	const processElementInPlace = (
		element: StreamRecord<T>,
	): MaybePromise<void> => {
		const mapped = mapper(element.value);
		const assign = (value: U): void => {
			(element as { value: unknown }).value = value;
		};
		return isPromiseLike(mapped)
			? Promise.resolve(mapped).then(assign)
			: assign(mapped);
	};
	return { processElement, processElementInPlace };
}

/** The element forms of `DataStream.mapSync()`, which never wait. */
export function mapSyncOperator<T, U>(
	mapper: (value: T) => U,
): ElementOperator<T, U> {
	const processElement = (element: StreamElement<T>): StreamElement<U> => {
		if (isStreamControlElement(element)) return element as StreamElement<U>;
		return recordElement({ ...element, value: mapper(element.value) });
	};
	const processElementInPlace = (element: StreamRecord<T>): void => {
		(element as { value: unknown }).value = mapper(element.value);
	};
	return { processElement, processElementInPlace };
}

/** The element forms of `DataStream.assignTimestamps()`. */
export function assignTimestampsOperator<T>(
	assigner: TimestampAssigner<T>,
): ElementOperator<T, T> {
	const processElement = (
		element: StreamElement<T>,
	): MaybePromise<StreamElement<T>> => {
		if (isStreamControlElement(element)) return element;
		const assigned = assigner(element.value, element.timestamp);
		const assign = (value: number | Date) =>
			recordElement({
				...element,
				timestamp: timestampMilliseconds(value),
			});
		return isPromiseLike(assigned) ? assigned.then(assign) : assign(assigned);
	};
	const processElementInPlace = (
		element: StreamRecord<T>,
	): MaybePromise<void> => {
		const assigned = assigner(element.value, element.timestamp);
		const assign = (value: number | Date): void => {
			(element as { timestamp: number | undefined }).timestamp =
				timestampMilliseconds(value);
		};
		return isPromiseLike(assigned) ? assigned.then(assign) : assign(assigned);
	};
	return { processElement, processElementInPlace };
}

/** The element forms of `DataStream.assignTimestampsSync()`. */
export function assignTimestampsSyncOperator<T>(
	assigner: (value: T, previousTimestamp: number | undefined) => number | Date,
): ElementOperator<T, T> {
	const processElement = (element: StreamElement<T>): StreamElement<T> => {
		if (isStreamControlElement(element)) return element;
		return recordElement({
			...element,
			timestamp: timestampMilliseconds(
				assigner(element.value, element.timestamp),
			),
		});
	};
	const processElementInPlace = (element: StreamRecord<T>): void => {
		(element as { timestamp: number | undefined }).timestamp =
			timestampMilliseconds(assigner(element.value, element.timestamp));
	};
	return { processElement, processElementInPlace };
}

/**
 * The element form of `KeyedStream.map()`. Unlike `mapOperator()`, it
 * settles a returned promise-like through `Promise.resolve()`.
 */
export function keyedMapElement<T, U>(
	mapper: StreamTransform<T, U>,
): (element: StreamElement<T>) => MaybePromise<StreamElement<U>> {
	return (element) => {
		if (isStreamControlElement(element)) return element as StreamElement<U>;
		const mapped = mapper(element.value);
		const createRecord = (value: U) => recordElement({ ...element, value });
		return isPromiseLike(mapped)
			? Promise.resolve(mapped).then(createRecord)
			: createRecord(mapped);
	};
}

/**
 * The element form of `filter()` on both streams: the element, or
 * `undefined` to drop it. It stays synchronous while the predicate is.
 */
export function filterElement<T>(
	predicate: StreamPredicate<T>,
): (element: StreamElement<T>) => MaybePromise<StreamElement<T> | undefined> {
	return (element) => {
		if (isStreamControlElement(element)) return element;
		const accepted = predicate(element.value);
		if (isPromiseLike(accepted)) {
			return Promise.resolve(accepted).then((shouldEmit) =>
				shouldEmit ? element : undefined,
			);
		}
		return accepted ? element : undefined;
	};
}

/** The element form of `filterSync()`, which never checks for a promise. */
export function filterSyncElement<T>(
	predicate: (value: T) => boolean,
): (element: StreamElement<T>) => StreamElement<T> | undefined {
	return (element) => {
		if (isStreamControlElement(element)) return element;
		return predicate(element.value) ? element : undefined;
	};
}

/** The transform of `flatMap()` on both streams. */
export function flatMapTransform<T, U>(
	mapper: StreamFlatMap<T, U>,
): (input: AsyncIterable<StreamElement<T>>) => AsyncIterable<StreamElement<U>> {
	return async function* (input) {
		const slicer = new EventLoopSlicer();
		for await (const element of input) {
			if (slicer.due()) await slicer.yield();
			if (isStreamControlElement(element)) {
				yield element;
				continue;
			}
			const mapped = mapper(element.value);
			const values = isPromiseLike(mapped) ? await mapped : mapped;
			if (!Array.isArray(values)) {
				for await (const value of values) {
					yield recordElement({ ...element, value });
				}
				continue;
			}
			// As `for await` would, but without its awaits for plain values.
			for (const item of values as readonly MaybePromise<U>[]) {
				const value = isPromiseLike(item) ? await item : item;
				yield recordElement({ ...element, value });
			}
		}
	};
}

/** The transform of `KeyedStream.assignTimestamps()`. */
export function keyedAssignTimestampsTransform<T>(
	assigner: TimestampAssigner<T>,
): (input: AsyncIterable<StreamElement<T>>) => AsyncIterable<StreamElement<T>> {
	return async function* (input) {
		for await (const element of input) {
			if (isStreamControlElement(element)) {
				yield element;
				continue;
			}
			const assigned = assigner(element.value, element.timestamp);
			const timestamp = timestampMilliseconds(
				isPromiseLike(assigned) ? await assigned : assigned,
			);
			yield recordElement({ ...element, timestamp });
		}
	};
}

/** Passes every element through unchanged. */
export async function* forwardElements<T>(
	input: AsyncIterable<StreamElement<T>>,
): AsyncIterable<StreamElement<T>> {
	yield* input;
}

/**
 * The transform of `getSideOutput()`: the side output records of `tag` as
 * records, with the checkpoint barriers and watermarks.
 */
export function sideOutputTransform<T, U>(
	tag: OutputTag<U>,
): (input: AsyncIterable<StreamElement<T>>) => AsyncIterable<StreamElement<U>> {
	return async function* (input) {
		const slicer = new EventLoopSlicer();
		for await (const element of input) {
			if (slicer.due()) await slicer.yield();
			if (
				isStreamCheckpointBarrier(element) ||
				isStreamWatermark(element) ||
				isStreamWatermarkStatus(element)
			) {
				yield element;
			} else if (isStreamSideOutput(element) && element.tagId === tag.id) {
				yield recordElement({
					value: element.value as U,
					timestamp: element.timestamp,
				});
			}
		}
	};
}

/** Maps a record with a rich map function, for `mapRich()` on both streams. */
export async function* mapRichRecord<T, U>(
	operator: { readonly map: StreamTransform<T, U> },
	element: StreamRecord<T>,
): AsyncIterable<StreamElement<U>> {
	yield recordElement({
		...element,
		value: await operator.map(element.value),
	});
}

/** Flat maps a record with a rich function, for `DataStream.flatMapRich()`. */
export async function* flatMapRichRecord<T, U>(
	operator: { readonly flatMap: StreamFlatMap<T, U> },
	element: StreamRecord<T>,
): AsyncIterable<StreamElement<U>> {
	const mapped = operator.flatMap(element.value);
	const values = isPromiseLike(mapped) ? await mapped : mapped;
	if (!Array.isArray(values)) {
		for await (const value of values) {
			yield recordElement({ ...element, value });
		}
		return;
	}
	for (const item of values as readonly MaybePromise<U>[]) {
		const value = isPromiseLike(item) ? await item : item;
		yield recordElement({ ...element, value });
	}
}

/** Flat maps a record with a rich function, for `KeyedStream.flatMapRich()`. */
export async function* keyedFlatMapRichRecord<T, U>(
	operator: { readonly flatMap: StreamFlatMap<T, U> },
	element: StreamRecord<T>,
): AsyncIterable<StreamElement<U>> {
	const values = await operator.flatMap(element.value);
	for await (const value of values) {
		yield recordElement({ ...element, value });
	}
}

/** Filters a record with a rich function, for `filterRich()` on both streams. */
export async function* filterRichRecord<T>(
	operator: { readonly filter: StreamPredicate<T> },
	element: StreamRecord<T>,
): AsyncIterable<StreamElement<T>> {
	if (await operator.filter(element.value)) {
		yield element;
	}
}

/**
 * Places a keyed async wait operator's records in flight on rescale: on the
 * new subtask of their key.
 */
export function keyedRecordPartitioner<T, K>(
	selector: (value: T) => MaybePromise<K>,
): (
	record: StreamRecord<T>,
	parallelism: number,
	maxParallelism: number,
	hashAlgorithm: KeyGroupHashAlgorithm,
) => Promise<number> {
	return async (record, parallelism, maxParallelism, hashAlgorithm) =>
		keyPartitionForToken(
			keyedValueToken(await selector(record.value)),
			parallelism,
			maxParallelism,
			hashAlgorithm,
		);
}

/** The signature of the callback that `forEach()` sinks call per record. */
export type ForEachConsumer<T> = (
	value: T,
	timestamp: number | undefined,
	context: SinkContext,
) => MaybePromise<void>;

/**
 * The sink of `DataStream.forEach()`: one writer that calls `consume` for
 * each record and returns how many it handled.
 */
export function forEachRecordSink<T>(
	consume: ForEachConsumer<T>,
	name: string,
): StreamSink<T, number> {
	return {
		name,
		deliveryGuarantee: "at-least-once",
		async write(records, context) {
			let count = 0;
			for await (const { value, timestamp } of records) {
				context.signal.throwIfAborted();
				await consume(value, timestamp, context);
				count += 1;
			}
			return count;
		},
	};
}

/**
 * The sink of `KeyedStream.forEach()`: a writer per subtask that calls
 * `consume` for each record and returns how many it handled.
 */
export function keyedForEachSink<T>(
	consume: ForEachConsumer<T>,
	name: string,
): StreamSinkFactory<T, number> {
	return {
		name,
		deliveryGuarantee: "at-least-once",
		createWriter(context) {
			return {
				async write(records) {
					let count = 0;
					for await (const { value, timestamp } of records) {
						context.signal.throwIfAborted();
						await consume(value, timestamp, context);
						count += 1;
					}
					return count;
				},
			};
		},
	};
}
