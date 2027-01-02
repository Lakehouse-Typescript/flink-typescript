import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import type { DataStream } from "./data-stream.js";
import { assertTableChange, type TableChange } from "./table-aggregation.js";
import { compareRows } from "./table-rank.js";
import {
	readSqlColumn,
	TableQueryError,
	type ParsedSqlRank,
} from "./table-sql.js";
import {
	isStreamCheckpointBarrier,
	isStreamWatermark,
	type StreamRecord,
} from "./types.js";

type Row = Record<string, unknown>;

interface TimeEntry {
	readonly row: Row;
	readonly time: number;
	readonly ordinal: number;
	readonly timestamp: number | undefined;
}

interface TimeOrderState {
	readonly definition: string;
	entries: TimeEntry[];
	watermark: number;
	nextOrdinal: number;
	remainingOffset: number;
	remainingFetch: number | undefined;
	timeKind: "number" | "date" | undefined;
}

// Keep the earliest buffered row at the root so a watermark visits only rows
// it can release. Secondary sort columns are compared when rows are released.
function earlier(left: TimeEntry, right: TimeEntry): boolean {
	return (
		left.time < right.time ||
		(left.time === right.time && left.ordinal < right.ordinal)
	);
}

function siftTimeDown(entries: TimeEntry[], start: number): void {
	let index = start;
	const entry = entries[index]!;
	while (index * 2 + 1 < entries.length) {
		let child = index * 2 + 1;
		if (
			child + 1 < entries.length &&
			earlier(entries[child + 1]!, entries[child]!)
		)
			child++;
		if (!earlier(entries[child]!, entry)) break;
		entries[index] = entries[child]!;
		index = child;
	}
	entries[index] = entry;
}

function pushTimeEntry(entries: TimeEntry[], entry: TimeEntry): void {
	let index = entries.length;
	entries.push(entry);
	while (index > 0) {
		const parent = Math.floor((index - 1) / 2);
		if (!earlier(entry, entries[parent]!)) break;
		entries[index] = entries[parent]!;
		index = parent;
	}
	entries[index] = entry;
}

function popTimeEntry(entries: TimeEntry[]): TimeEntry {
	const first = entries[0]!;
	const last = entries.pop()!;
	if (entries.length) {
		entries[0] = last;
		siftTimeDown(entries, 0);
	}
	return first;
}

function eventTime(value: unknown): { time: number; kind: "number" | "date" } {
	const kind = value instanceof Date ? "date" : "number";
	const time = value instanceof Date ? value.getTime() : value;
	if (typeof time !== "number" || !Number.isSafeInteger(time))
		throw new TableQueryError(
			"Event time must be a date or safe integer milliseconds",
		);
	return { time, kind };
}

/** Orders append-only rows as their event-time watermark advances. */
export function eventTimeSortTable(
	input: DataStream<TableChange<Row>>,
	orderBy: ParsedSqlRank["orderBy"],
	offset: number,
	fetch: number | undefined,
	options: { readonly uid?: string } = {},
): DataStream<Row> {
	const timeColumn = orderBy[0]!.column;
	const spec: ParsedSqlRank = {
		partitionBy: [],
		orderBy,
		limit: Number.MAX_SAFE_INTEGER,
	};
	const definition = JSON.stringify([orderBy, offset, fetch ?? null]);
	let nodeId = 0;
	nodeId = input.environment.addTransform<TableChange<Row>, Row>(
		input.nodeId,
		"SQL Event Time Order",
		async function* (source, context) {
			const key = checkpointStateKey("operator", nodeId, context.subtaskIndex);
			const restored = context.restoredState.get(key) as
				| TimeOrderState
				| undefined;
			if (restored && restored.definition !== definition)
				throw new TableQueryError(
					"Restored ordering has a different definition",
				);
			const state: TimeOrderState = restored
				? cloneCheckpointState(restored)
				: {
						definition,
						entries: [],
						watermark: Number.NEGATIVE_INFINITY,
						nextOrdinal: 0,
						remainingOffset: offset,
						remainingFetch: fetch,
						timeKind: undefined,
					};
			// Older checkpoints store entries in arrival order.
			if (restored) {
				// End of input closes only the previous run.
				if (state.watermark === Number.POSITIVE_INFINITY)
					state.watermark = Number.NEGATIVE_INFINITY;
				for (
					let index = Math.floor(state.entries.length / 2) - 1;
					index >= 0;
					index--
				)
					siftTimeDown(state.entries, index);
			}
			function* advance(watermark: number): Iterable<StreamRecord<Row>> {
				if (watermark <= state.watermark) return;
				state.watermark = watermark;
				const ready: TimeEntry[] = [];
				while (
					state.entries[0] !== undefined &&
					state.entries[0].time <= watermark
				)
					ready.push(popTimeEntry(state.entries));
				ready.sort(
					(a, b) => compareRows(a.row, b.row, spec) || a.ordinal - b.ordinal,
				);
				for (const entry of ready) {
					if (state.remainingOffset) {
						state.remainingOffset--;
						continue;
					}
					if (state.remainingFetch === 0) break;
					if (state.remainingFetch !== undefined) state.remainingFetch--;
					yield { value: entry.row, timestamp: entry.timestamp };
				}
				if (state.remainingFetch === 0) state.entries = [];
			}
			for await (const element of source) {
				if (isStreamWatermark(element)) {
					if (element.timestamp <= state.watermark) continue;
					yield* advance(element.timestamp);
					yield element;
				} else if (isStreamCheckpointBarrier(element)) {
					if (
						element.isTerminal &&
						state.watermark < Number.POSITIVE_INFINITY
					) {
						yield* advance(Number.POSITIVE_INFINITY);
						yield { kind: "watermark", timestamp: Number.POSITIVE_INFINITY };
					}
					yield withCheckpointState(element, key, state);
				} else if ("kind" in element) {
					yield element;
				} else {
					const change = element.value;
					assertTableChange(change);
					if (change.kind !== "insert")
						throw new TableQueryError(
							"Event time ordering requires append-only input",
						);
					const { time, kind } = eventTime(
						readSqlColumn(change.row, timeColumn),
					);
					if (state.timeKind !== undefined && state.timeKind !== kind)
						throw new TableQueryError(
							"Event time values must have matching types",
						);
					state.timeKind = kind;
					if (time <= state.watermark || state.remainingFetch === 0) continue;
					compareRows(change.row, change.row, spec);
					if (!Number.isSafeInteger(state.nextOrdinal))
						throw new TableQueryError("Ordering sequence exhausted");
					pushTimeEntry(state.entries, {
						row: change.row,
						time,
						ordinal: state.nextOrdinal++,
						timestamp: element.timestamp,
					});
				}
			}
			if (state.watermark < Number.POSITIVE_INFINITY) {
				yield* advance(Number.POSITIVE_INFINITY);
				yield { kind: "watermark", timestamp: Number.POSITIVE_INFINITY };
			}
		},
	);
	const result = input.environment.stream<Row>(nodeId);
	return options.uid === undefined ? result : result.uid(options.uid);
}
