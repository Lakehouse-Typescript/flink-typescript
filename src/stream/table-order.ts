import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import type { DataStream } from "./data-stream.js";
import { assertTableChange, type TableChange } from "./table-aggregation.js";
import { compareRows, rankTable, rowToken } from "./table-rank.js";
import { eventTimeSortTable } from "./table-time-order.js";
import { TableQueryError, type ParsedSqlRank } from "./table-sql.js";
import {
	isStreamCheckpointBarrier,
	isStreamWatermark,
	isStreamWatermarkStatus,
	type StreamCheckpointBarrier,
} from "./types.js";

type Row = Record<string, unknown>;

interface SortEntry {
	readonly row: Row;
	readonly token: string;
	readonly ordinal: number;
	readonly timestamp: number | undefined;
}

interface SortState {
	readonly definition: string;
	readonly entries: SortEntry[];
	nextOrdinal: number;
}

export type OrderedTableStream =
	| { readonly kind: "rows"; readonly stream: DataStream<Row> }
	| { readonly kind: "changes"; readonly stream: DataStream<TableChange<Row>> };

/** Plans a global sort or a streaming limit over table changes. */
export function orderTable(
	input: DataStream<TableChange<Row>>,
	orderBy: ParsedSqlRank["orderBy"],
	offset: number,
	fetch: number | undefined,
	updating: boolean,
	eventTime: boolean,
	options: { readonly uid?: string; readonly parallelism?: number } = {},
): OrderedTableStream {
	if (options.parallelism !== undefined && options.parallelism !== 1)
		throw new RangeError("Global ordering requires parallelism 1");
	if (eventTime && fetch !== 0)
		return {
			kind: "rows",
			stream: eventTimeSortTable(input, orderBy, offset, fetch, options),
		};
	if (fetch === undefined)
		return {
			kind: "rows",
			stream: sortTable(input, orderBy, offset, updating, options),
		};
	if (fetch === 0)
		return {
			kind: "rows",
			stream: input.filterSync(() => false).mapSync((change) => change.row),
		};
	const ranked = rankTable(
		input,
		{
			partitionBy: [],
			orderBy,
			limit: offset + fetch,
			...(offset ? { projectionIndex: 0 } : {}),
		},
		updating,
		options,
	);
	return {
		kind: "changes",
		stream: ranked
			.filterSync((change) => change.row.rank > offset)
			.mapSync((change) => ({ kind: change.kind, row: change.row.row })),
	};
}

/** Sorts a finite input after it ends, retaining changes through checkpoints. */
export function sortTable(
	input: DataStream<TableChange<Row>>,
	orderBy: ParsedSqlRank["orderBy"],
	offset: number,
	updating: boolean,
	options: { readonly uid?: string; readonly parallelism?: number } = {},
): DataStream<Row> {
	if (options.parallelism !== undefined && options.parallelism !== 1)
		throw new RangeError("Global ordering requires parallelism 1");
	const spec: ParsedSqlRank = {
		partitionBy: [],
		orderBy,
		limit: Number.MAX_SAFE_INTEGER,
	};
	const definition = JSON.stringify([orderBy, offset, updating]);
	let nodeId = 0;
	nodeId = input.environment.addTransform<TableChange<Row>, Row>(
		input.nodeId,
		"SQL Order By",
		async function* (source, context) {
			const key = checkpointStateKey("operator", nodeId, context.subtaskIndex);
			const restored = context.restoredState.get(key) as SortState | undefined;
			if (restored && restored.definition !== definition)
				throw new TableQueryError(
					"Restored ordering has a different definition",
				);
			const state: SortState = restored ?? {
				definition,
				entries: [],
				nextOrdinal: 0,
			};
			let terminal: StreamCheckpointBarrier | undefined;
			for await (const element of source) {
				// Buffered rows must precede the final watermark.
				if (isStreamWatermark(element) || isStreamWatermarkStatus(element))
					continue;
				if (isStreamCheckpointBarrier(element)) {
					if (element.isTerminal) terminal = element;
					else yield withCheckpointState(element, key, state);
				} else if ("kind" in element) {
					yield element;
				} else {
					const change = element.value;
					assertTableChange(change);
					const token = rowToken(change.row);
					if (change.kind === "delete" || change.kind === "update-before") {
						if (!updating)
							throw new TableQueryError(
								"Append-only ordering received a retraction",
							);
						const index = state.entries.findIndex(
							(entry) => entry.token === token,
						);
						if (index < 0)
							throw new TableQueryError("Cannot retract a missing sorted row");
						state.entries.splice(index, 1);
						continue;
					}
					compareRows(change.row, change.row, spec);
					if (!Number.isSafeInteger(state.nextOrdinal))
						throw new TableQueryError("Ordering sequence exhausted");
					state.entries.push({
						row: change.row,
						token,
						ordinal: state.nextOrdinal++,
						timestamp: element.timestamp,
					});
				}
			}
			state.entries.sort(
				(a, b) => compareRows(a.row, b.row, spec) || a.ordinal - b.ordinal,
			);
			for (const entry of state.entries.slice(offset))
				yield { value: entry.row, timestamp: entry.timestamp };
			state.entries.length = 0;
			yield { kind: "watermark", timestamp: Number.POSITIVE_INFINITY };
			if (terminal) yield withCheckpointState(terminal, key, state);
		},
	);
	const result = input.environment.stream<Row>(nodeId);
	return options.uid === undefined ? result : result.uid(options.uid);
}
