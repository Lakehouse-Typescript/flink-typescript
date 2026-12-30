import { EventLoopSlicer } from "./event-loop-slicer.js";
import type {
	CheckpointableStreamSource,
	SourceContext,
	SourceReaderEvent,
	StreamInput,
} from "./types.js";

/** A Beam StreamEvent. All timestamps and processing clock readings use milliseconds. */
export type BeamEvent<T> =
	| {
			readonly kind: "element";
			readonly timestamp: number;
			readonly value: T;
	  }
	| {
			readonly kind: "watermark" | "processingTime";
			readonly timestamp: number;
	  };

/** A Beam PCollection, a TestStream, or a factory that opens a fresh event log. */
export type BeamEventInput<T> =
	| {
			iterateEvents(options: {
				readonly signal: AbortSignal;
			}): AsyncIterable<BeamEvent<T>>;
	  }
	| Iterable<BeamEvent<T>>
	| ((signal: AbortSignal) => StreamInput<BeamEvent<T>>);

export interface BeamSourceOptions {
	/**
	 * Identifies a deterministic, replayable sequence, including its transforms.
	 * Set this to enable checkpoint recovery. Reopening a collection re-executes
	 * its prefix, so use immutable inputs and side-effect-free transforms.
	 */
	readonly replayId?: string;
}

interface Position {
	offset: number;
	watermark: number;
	clock: number;
}

function start(): Position {
	return { offset: 0, watermark: Number.NEGATIVE_INFINITY, clock: 0 };
}

const maxTimestamp = 8_640_000_000_000_000;

function isTimestamp(value: number): boolean {
	return Number.isSafeInteger(value) && Math.abs(value) <= maxTimestamp;
}

function restoredPosition(state: unknown, replayId: string): Position {
	if (state === undefined) {
		return start();
	}
	if (state && typeof state === "object") {
		const {
			version,
			replayId: id,
			offset,
			watermark,
			clock,
		} = state as Record<string, unknown>;
		if (
			version === 1 &&
			id === replayId &&
			typeof offset === "number" &&
			Number.isSafeInteger(offset) &&
			offset >= 0 &&
			typeof watermark === "number" &&
			(isTimestamp(watermark) ||
				Math.abs(watermark) === Number.POSITIVE_INFINITY) &&
			typeof clock === "number" &&
			Number.isSafeInteger(clock) &&
			clock >= 0 &&
			(offset > 0 || (watermark === Number.NEGATIVE_INFINITY && clock === 0))
		) {
			return { offset, watermark, clock };
		}
	}
	throw new Error("Invalid Beam source checkpoint or mismatched replayId");
}

function convert<T>(
	event: BeamEvent<T>,
	position: Position,
): SourceReaderEvent<T> | undefined {
	if (position.watermark === Number.POSITIVE_INFINITY) {
		throw new Error("Beam event after final watermark");
	}
	if (position.offset === Number.MAX_SAFE_INTEGER) {
		throw new RangeError("Beam source offset exceeds the safe integer range");
	}
	const { timestamp } = event;
	position.offset++;
	switch (event.kind) {
		case "element":
			if (!isTimestamp(timestamp)) {
				throw new RangeError("Invalid Beam element timestamp");
			}
			return { kind: "record", value: event.value, timestamp };
		case "watermark":
			if (
				(!isTimestamp(timestamp) && timestamp !== Number.POSITIVE_INFINITY) ||
				timestamp <= position.watermark
			) {
				throw new RangeError("Expected an increasing Beam watermark");
			}
			position.watermark = timestamp;
			// Beam closes [start, end) at end. Flink closes it at end - 1.
			return { kind: "watermark", timestamp: timestamp - 1 };
		case "processingTime":
			if (!Number.isSafeInteger(timestamp) || timestamp < position.clock) {
				throw new RangeError("Invalid Beam processing clock");
			}
			position.clock = timestamp;
			return undefined;
		default:
			throw new TypeError("Unknown Beam stream event");
	}
}

function* remaining<T>(events: readonly BeamEvent<T>[], offset: number) {
	if (offset > events.length) {
		throw new Error("Beam input ended before the checkpoint");
	}
	for (let index = offset; index < events.length; index++) {
		yield events[index]!;
	}
}

function openEvents<T>(
	input: BeamEventInput<T>,
	signal: AbortSignal,
	offset: number,
): StreamInput<BeamEvent<T>> {
	if (typeof input === "function") {
		return input(signal);
	}
	if ("iterateEvents" in input) {
		return input.iterateEvents({ signal });
	}
	if (Array.isArray(input)) {
		return remaining<T>(input, offset);
	}
	return input;
}

function openIterator<T>(
	events: StreamInput<T>,
	opened: WeakSet<object>,
): StreamInput<T> {
	function remember<I extends object>(iterator: I): I {
		if (opened.has(iterator)) {
			throw new Error(
				"Beam event iterator already consumed. Supply a factory that creates a fresh iterator",
			);
		}
		opened.add(iterator);
		return iterator;
	}
	if (Symbol.asyncIterator in events) {
		const iterator = remember(events[Symbol.asyncIterator]());
		return { [Symbol.asyncIterator]: () => iterator };
	}
	const iterator = remember(events[Symbol.iterator]());
	return { [Symbol.iterator]: () => iterator };
}

/**
 * Reads Beam event time into a Flink job. Processing-time ticks drive Beam,
 * while Flink uses its own processing clock. The caller owns the input.
 */
export function beamSource<T>(
	input: BeamEventInput<T>,
	{ replayId }: BeamSourceOptions = {},
): CheckpointableStreamSource<T> {
	if (
		replayId !== undefined &&
		(typeof replayId !== "string" || !replayId.trim())
	) {
		throw new TypeError("Expected a nonempty Beam replayId");
	}
	const readers = new WeakMap<SourceContext, Position>();
	const opened = new WeakSet<object>();
	return {
		supportsRestore: replayId !== undefined,
		checkpointMode: "read-boundary",
		restoreState(state, context) {
			if (!replayId) {
				throw new Error("Set replayId to enable Beam checkpoint recovery");
			}
			readers.set(context, restoredPosition(state, replayId));
		},
		snapshotState(context) {
			const position = readers.get(context);
			if (!replayId || !position) {
				throw new Error("Beam reader has no checkpoint position");
			}
			return { version: 1, replayId, ...position };
		},
		async *openWithCheckpoints(context) {
			const { signal } = context;
			signal.throwIfAborted();
			const saved = readers.get(context) ?? start();
			const position = Array.isArray(input) ? { ...saved } : start();
			const events = openEvents(input, signal, saved.offset);
			const slice = new EventLoopSlicer();
			// A checkpoint taken during replay must retain the original offset.
			for await (const event of openIterator(events, opened)) {
				signal.throwIfAborted();
				const output = convert<T>(event, position);
				// During replay or long runs of ticks, the sink cannot yield for us.
				if (
					(position.offset <= saved.offset || output?.kind !== "record") &&
					slice.due()
				) {
					await slice.yield();
					signal.throwIfAborted();
				}
				if (position.offset <= saved.offset) {
					if (
						position.offset === saved.offset &&
						(position.watermark !== saved.watermark ||
							position.clock !== saved.clock)
					) {
						throw new Error("Beam clocks changed before the checkpoint");
					}
					continue;
				}
				if (replayId && position.offset === saved.offset + 1) {
					readers.set(context, position);
				}
				if (output) {
					yield output;
				}
			}
			if (position.offset < saved.offset) {
				throw new Error("Beam input ended before the checkpoint");
			}
		},
		close(context) {
			readers.delete(context);
		},
	};
}
