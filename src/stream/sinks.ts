import type { StreamRecord, StreamSink } from "./types.js";
import type { MaybePromise } from "./types.js";

export type RecordConsumer<T> = (
	value: T,
	timestamp: number | undefined,
) => MaybePromise<void>;

export function forEachSink<T>(
	consume: RecordConsumer<T>,
	name = "For Each Sink",
): StreamSink<T, number> {
	return {
		name,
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

export function collectSink<T>(
	name = "Collect Sink",
): StreamSink<T, readonly StreamRecord<T>[]> {
	return {
		name,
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
