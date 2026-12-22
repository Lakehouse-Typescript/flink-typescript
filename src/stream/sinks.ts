import type { StreamRecord, StreamSink } from "./types.js";
import type { MaybePromise } from "./types.js";

/**
 * Receives each record's value and event timestamp, `undefined` when none is
 * assigned. A returned promise is awaited before the next record.
 */
export type RecordConsumer<T> = (
	value: T,
	timestamp: number | undefined,
) => MaybePromise<void>;

/**
 * Create a sink that calls `consume` for each record and waits for it. It
 * runs as one writer, at parallelism 1, and its value is the number of
 * records it handled. The default sink name is `"For Each Sink"`.
 * `DataStream.forEach()` does the same and also passes the sink context.
 */
export function forEachSink<T>(
	consume: RecordConsumer<T>,
	name = "For Each Sink",
): StreamSink<T, number> {
	return {
		name,
		deliveryGuarantee: "at-least-once",
		async write(records, context) {
			let count = 0;
			for await (const { value, timestamp } of records) {
				context.signal.throwIfAborted();
				await consume(value, timestamp);
				count += 1;
			}
			return count;
		},
	};
}

/**
 * Create a sink that keeps every record in memory, for small bounded jobs
 * and tests. It runs as one writer, at parallelism 1, and its value is the
 * records in arrival order, each with its value and timestamp. Read it with
 * `DataStreamSink.valueFrom()`. The default sink name is `"Collect Sink"`.
 */
export function collectSink<T>(
	name = "Collect Sink",
): StreamSink<T, readonly StreamRecord<T>[]> {
	return {
		name,
		deliveryGuarantee: "at-least-once",
		async write(records, context) {
			const values: StreamRecord<T>[] = [];
			for await (const record of records) {
				context.signal.throwIfAborted();
				values.push(record);
			}
			return values;
		},
	};
}
