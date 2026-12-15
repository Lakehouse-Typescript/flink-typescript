import type { DataStream } from "./data-stream.js";
import {
	keyedValueToken,
	ValueStateDescriptor,
	type ValueState,
} from "./managed-state.js";
import {
	assertTableChange,
	normalizeNumeric,
	type TableChange,
} from "./table-aggregation.js";
import {
	readSqlColumn,
	TableQueryError,
	type ParsedSqlRank,
} from "./table-sql.js";

type Row = Record<string, unknown>;
type RankedRow = { readonly row: Row; readonly rank: number };
type Entry = {
	readonly row: Row;
	readonly token: string;
	readonly ordinal: number;
};
interface RankState {
	readonly definition: string;
	readonly entries: Entry[];
	nextOrdinal: number;
}

/** Maintains the first N rows per partition, including rows exposed by retractions. */
export function rankTable(
	input: DataStream<TableChange<Row>>,
	spec: ParsedSqlRank,
	updating: boolean,
	options: { readonly uid?: string; readonly parallelism?: number } = {},
	inputColumns?: readonly string[],
): DataStream<TableChange<RankedRow>> {
	if (
		!spec.partitionBy.length &&
		options.parallelism !== undefined &&
		options.parallelism !== 1
	)
		throw new RangeError("Global ranking requires parallelism 1");
	const definition = JSON.stringify([
		spec.partitionBy,
		spec.orderBy,
		spec.limit,
		updating,
		spec.projectionIndex !== undefined,
		inputColumns ?? null,
	]);
	const keyed = input
		.keyBySync((change) => {
			assertTableChange(change);
			return spec.partitionBy.map((column) =>
				normalizeNumeric(readSqlColumn(change.row, column) ?? null),
			);
		})
		.setParallelism(options.parallelism ?? 1);
	const descriptor = new ValueStateDescriptor<RankState>("table-rank");
	const result = keyed.process<TableChange<RankedRow>>(() => {
		let state: ValueState<RankState>;
		return {
			open(context) {
				state = context.getState(descriptor);
			},
			processElement(change, _context, output) {
				const current = state.value() ?? {
					definition,
					entries: [],
					nextOrdinal: 0,
				};
				if (current.definition !== definition)
					throw new TableQueryError(
						"Restored ranking has a different definition",
					);
				const before = current.entries.slice(0, spec.limit);
				applyRankChange(current, change, spec, updating);
				emitRankChanges(
					before,
					current.entries.slice(0, spec.limit),
					spec.projectionIndex !== undefined,
					(value) => output.collect(value),
				);
				if (current.entries.length) state.update(current);
				else state.clear();
			},
		};
	}, "Table Rank");
	return options.uid === undefined ? result : result.uid(options.uid);
}

/** Emits each window's final ranking and releases its keyed state at close. */
export function windowRankTable(
	input: DataStream<TableChange<Row>>,
	spec: ParsedSqlRank,
	updating: boolean,
	endColumn: string,
	options: { readonly uid?: string; readonly parallelism?: number } = {},
	inputColumns?: readonly string[],
): DataStream<RankedRow> {
	const definition = JSON.stringify([
		spec.partitionBy,
		spec.orderBy,
		spec.limit,
		updating,
		endColumn,
		inputColumns ?? null,
	]);
	const keyed = input
		.keyBySync((change) => {
			assertTableChange(change);
			return spec.partitionBy.map((column) =>
				normalizeNumeric(readSqlColumn(change.row, column) ?? null),
			);
		})
		.setParallelism(options.parallelism ?? 1);
	const descriptor = new ValueStateDescriptor<RankState>("window-table-rank");
	const result = keyed.process<RankedRow>(() => {
		let state: ValueState<RankState>;
		return {
			open(context) {
				state = context.getState(descriptor);
			},
			processElement(change, context) {
				const end = readSqlColumn(change.row, endColumn);
				if (typeof end !== "number" || !Number.isSafeInteger(end))
					throw new TableQueryError("Window end must be a safe integer");
				const deadline = end - 1;
				if (deadline <= context.currentWatermark) return;
				const current = state.value() ?? {
					definition,
					entries: [],
					nextOrdinal: 0,
				};
				if (current.definition !== definition)
					throw new TableQueryError(
						"Restored ranking has a different definition",
					);
				applyRankChange(current, change, spec, updating);
				if (current.entries.length) {
					state.update(current);
					context.timerService().registerEventTimeTimer(deadline);
				} else {
					state.clear();
					context.timerService().deleteEventTimeTimer(deadline);
				}
			},
			onTimer(timestamp, _context, output) {
				const current = state.value();
				if (!current) return;
				if (current.definition !== definition)
					throw new TableQueryError(
						"Restored ranking has a different definition",
					);
				for (const [index, entry] of current.entries
					.slice(0, spec.limit)
					.entries())
					output.collect({ row: entry.row, rank: index + 1 }, timestamp);
				state.clear();
			},
		};
	}, "SQL Window Rank");
	return options.uid === undefined ? result : result.uid(options.uid);
}

function rowToken(row: Row): string {
	return keyedValueToken(
		Object.fromEntries(
			Object.entries(row)
				.filter(([, value]) => value != null)
				.map(([column, value]) => [column, normalizeNumeric(value)]),
		),
	);
}

function applyRankChange(
	state: RankState,
	change: TableChange<Row>,
	spec: ParsedSqlRank,
	updating: boolean,
): void {
	const token = rowToken(change.row);
	if (change.kind === "delete" || change.kind === "update-before") {
		if (!updating)
			throw new TableQueryError("Append-only ranking received a retraction");
		const index = state.entries.findIndex((entry) => entry.token === token);
		if (index < 0)
			throw new TableQueryError("Cannot retract a missing ranked row");
		state.entries.splice(index, 1);
		return;
	}
	for (const order of spec.orderBy)
		rankScalar(readSqlColumn(change.row, order.column));
	if (!Number.isSafeInteger(state.nextOrdinal))
		throw new TableQueryError("Ranking sequence exhausted");
	const entry = { row: change.row, token, ordinal: state.nextOrdinal++ };
	let low = 0;
	let high = state.entries.length;
	while (low < high) {
		const middle = Math.floor((low + high) / 2);
		if (compareRows(entry.row, state.entries[middle]!.row, spec) < 0)
			high = middle;
		else low = middle + 1;
	}
	state.entries.splice(low, 0, entry);
	if (!updating && state.entries.length > spec.limit)
		state.entries.length = spec.limit;
}

function rankScalar(
	value: unknown,
): { type: string; value: string | number | bigint | boolean } | null {
	if (value == null) return null;
	if (value instanceof Date && Number.isFinite(value.getTime()))
		return { type: "date", value: value.getTime() };
	if (typeof value === "number" && Number.isFinite(value))
		return { type: "number", value };
	if (typeof value === "bigint") return { type: "number", value };
	if (typeof value === "string" || typeof value === "boolean")
		return { type: typeof value, value };
	throw new TableQueryError(
		"Ranking requires finite numbers, dates, strings or booleans",
	);
}

function compareRows(left: Row, right: Row, spec: ParsedSqlRank): number {
	for (const order of spec.orderBy) {
		const a = rankScalar(readSqlColumn(left, order.column));
		const b = rankScalar(readSqlColumn(right, order.column));
		if (!a || !b) {
			if (a !== b) return (a === null) === order.nullsFirst ? -1 : 1;
			continue;
		}
		if (a.type !== b.type)
			throw new TableQueryError("Ranking requires matching scalar types");
		const comparison =
			(a.value as number) < (b.value as number)
				? -1
				: (a.value as number) > (b.value as number)
					? 1
					: 0;
		if (comparison) return order.descending ? -comparison : comparison;
	}
	return 0;
}

function emitRankChanges(
	before: readonly Entry[],
	after: readonly Entry[],
	includeRank: boolean,
	emit: (change: TableChange<RankedRow>) => void,
): void {
	if (!includeRank) {
		const counts = (entries: readonly Entry[]) => {
			const result = new Map<
				string,
				{ entry: Entry; count: number; rank: number }
			>();
			entries.forEach((entry, index) => {
				const previous = result.get(entry.token);
				if (previous) previous.count++;
				else result.set(entry.token, { entry, count: 1, rank: index + 1 });
			});
			return result;
		};
		const old = counts(before);
		const next = counts(after);
		for (const [token, { entry, count, rank }] of old)
			for (let i = next.get(token)?.count ?? 0; i < count; i++)
				emit({ kind: "delete", row: { row: entry.row, rank } });
		for (const [token, { entry, count, rank }] of next)
			for (let i = old.get(token)?.count ?? 0; i < count; i++)
				emit({ kind: "insert", row: { row: entry.row, rank } });
		return;
	}
	for (let i = 0; i < Math.max(before.length, after.length); i++) {
		const old = before[i];
		const next = after[i];
		if (old?.token === next?.token) continue;
		if (old)
			emit({
				kind: next ? "update-before" : "delete",
				row: { row: old.row, rank: i + 1 },
			});
		if (next)
			emit({
				kind: old ? "update-after" : "insert",
				row: { row: next.row, rank: i + 1 },
			});
	}
}
