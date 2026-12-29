import type { DataStream } from "./data-stream.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import {
	compareDecimalNumbers,
	isSqlDecimal,
	type SqlDecimal,
} from "./sql-decimal.js";
import {
	keyedValueToken,
	ownedValueState,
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
type RankedEntry = { readonly entry: Entry; readonly rank: number };
interface RankState {
	readonly definition: string;
	readonly entries: Entry[];
	nextOrdinal: number;
}

interface VisibleRanks {
	length: number;
	ordered: boolean;
	readonly first: Map<string, RankedEntry & { count: number }>;
}
type RankEdit = { readonly index: number; readonly insert?: Entry };
type EmitRank = (change: TableChange<RankedRow>) => void;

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
		...(spec.kind ? [spec.kind] : []),
		...(spec.filter ? [{ filter: spec.filter }] : []),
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
		const visible = new WeakMap<RankState, VisibleRanks>();
		return {
			open(context) {
				state = ownedValueState(context, descriptor);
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
				if (spec.limit === 0) return;
				applyRankChange(current, change, spec, updating, visible, (value) => {
					if (matchesRank(value.row.rank, spec))
						output.collect(cloneCheckpointState(value));
				});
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
		...(spec.kind ? [spec.kind] : []),
		...(spec.filter ? [{ filter: spec.filter }] : []),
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
		const visible = new WeakMap<RankState, VisibleRanks>();
		return {
			open(context) {
				state = ownedValueState(context, descriptor);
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
				if (spec.limit === 0) return;
				applyRankChange(current, change, spec, updating, visible);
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
				for (const { entry, rank } of rankedEntries(current.entries, spec))
					if (matchesRank(rank, spec))
						output.collect(
							{ row: cloneCheckpointState(entry.row), rank },
							timestamp,
						);
				state.clear();
			},
		};
	}, "SQL Window Rank");
	return options.uid === undefined ? result : result.uid(options.uid);
}

export function rowToken(row: Row): string {
	return keyedValueToken(
		Object.fromEntries(
			Object.entries(row)
				.filter(([, value]) => value != null)
				.map(([column, value]) => [column, normalizeNumeric(value)]),
		),
	);
}

function prepareRankEdit(
	state: RankState,
	change: TableChange<Row>,
	spec: ParsedSqlRank,
	updating: boolean,
): RankEdit {
	const token = rowToken(change.row);
	if (change.kind === "delete" || change.kind === "update-before") {
		if (!updating)
			throw new TableQueryError("Append-only ranking received a retraction");
		const index = state.entries.findIndex((entry) => entry.token === token);
		if (index < 0)
			throw new TableQueryError("Cannot retract a missing ranked row");
		return { index };
	}
	for (const order of spec.orderBy)
		rankScalar(readSqlColumn(change.row, order.column));
	if (!Number.isSafeInteger(state.nextOrdinal))
		throw new TableQueryError("Ranking sequence exhausted");
	const entry = {
		row: cloneCheckpointState(change.row),
		token,
		ordinal: state.nextOrdinal++,
	};
	let low = 0;
	let high = state.entries.length;
	while (low < high) {
		const middle = Math.floor((low + high) / 2);
		if (compareRows(entry.row, state.entries[middle]!.row, spec) < 0)
			high = middle;
		else low = middle + 1;
	}
	return { index: low, insert: entry };
}

function applyRankChange(
	state: RankState,
	change: TableChange<Row>,
	spec: ParsedSqlRank,
	updating: boolean,
	cache: WeakMap<RankState, VisibleRanks>,
	emit?: EmitRank,
): void {
	const { entries } = state;
	const { index, insert } = prepareRankEdit(state, change, spec, updating);
	const includeRank =
		spec.projectionIndex !== undefined || spec.filter !== undefined;
	if (!spec.kind) {
		const before = emit ? entries.slice(0, spec.limit) : [];
		if (insert) entries.splice(index, 0, insert);
		else entries.splice(index, 1);
		if (!updating && entries.length > spec.limit) entries.length = spec.limit;
		if (emit)
			emitRankChanges(before, entries.slice(0, spec.limit), includeRank, emit);
		return;
	}
	const visible = cache.get(state);
	if (visible) {
		if (index > visible.length || (!insert && index === visible.length)) {
			// Changes strictly below the cutoff can only matter after a retraction.
			if (!insert) entries.splice(index, 1);
			else if (updating) entries.splice(index, 0, insert);
			return;
		}
		if (
			insert
				? insertStablePeer(
						entries,
						index,
						insert,
						visible,
						spec,
						updating,
						emit,
					)
				: retractStablePeer(entries, index, visible, spec, emit)
		)
			return;
	}
	// Recompute in arrival order within each peer group when ranks can move.
	// This also rebuilds the transient index after restore or copy-on-write.
	const before =
		emit && (visible?.ordered ? visible : visibleRanks(entries, spec));
	if (insert) entries.splice(index, 0, insert);
	else entries.splice(index, 1);
	const after = visibleRanks(entries, spec);
	if (!updating) entries.length = after.length;
	cache.set(state, after);
	if (emit && before) emitTiedRankChanges(before, after, includeRank, emit);
}

function visibleRanks(
	entries: readonly Entry[],
	spec: ParsedSqlRank,
): VisibleRanks {
	const ranked = rankedEntries(entries, spec);
	const first: VisibleRanks["first"] = new Map();
	for (const { entry, rank } of ranked) {
		const old = first.get(entry.token);
		if (old) old.count++;
		else first.set(entry.token, { entry, rank, count: 1 });
	}
	return { length: ranked.length, first, ordered: true };
}

function retractStablePeer(
	entries: Entry[],
	index: number,
	visible: VisibleRanks,
	spec: ParsedSqlRank,
	emit: EmitRank | undefined,
): boolean {
	const removed = entries[index]!;
	const old = visible.first.get(removed.token)!;
	// RANK can expose a new group below the cutoff. DENSE_RANK can only
	// change later ranks when the last member of this group leaves.
	if (index < entries.length - 1) {
		if (spec.kind === "rank") {
			const last = entries[visible.length - 1]!;
			if (
				visible.first.get(last.token)!.rank !== old.rank ||
				(visible.length < entries.length && visible.length <= spec.limit)
			)
				return false;
		} else {
			const peer = (other: Entry | undefined) =>
				other && visible.first.get(other.token)?.rank === old.rank;
			if (!peer(entries[index - 1]) && !peer(entries[index + 1])) return false;
		}
	}
	entries.splice(index, 1);
	visible.length--;
	if (old.count === 1) visible.first.delete(removed.token);
	else {
		// The representative of a duplicate can move past other tokens.
		const entry = entries.find((item) => item.token === removed.token)!;
		visible.first.set(removed.token, {
			entry,
			rank: old.rank,
			count: old.count - 1,
		});
		visible.ordered = false;
	}
	emit?.({ kind: "delete", row: { row: removed.row, rank: old.rank } });
	return true;
}

function insertStablePeer(
	entries: Entry[],
	index: number,
	insert: Entry,
	visible: VisibleRanks,
	spec: ParsedSqlRank,
	updating: boolean,
	emit: EmitRank | undefined,
): boolean {
	// The upper-bound search puts a new peer immediately after its group.
	// RANK shifts later groups. DENSE_RANK leaves their ranks unchanged.
	const previous = entries[index - 1];
	if (!previous) return false;
	const prior = visible.first.get(previous.token)!;
	const tied = compareRows(previous.row, insert.row, spec) === 0;
	if (index < visible.length && (!tied || spec.kind === "rank")) return false;
	const rank = tied
		? prior.rank
		: spec.kind === "rank"
			? index + 1
			: prior.rank + 1;
	if (rank <= spec.limit || updating) entries.splice(index, 0, insert);
	if (rank <= spec.limit) {
		// A new token inside a dense group precedes later tokens in the
		// changelog, even though Map.set appends it at the end.
		const first = visible.first.get(insert.token) ?? {
			entry: insert,
			rank,
			count: 0,
		};
		if (first.count++ === 0) {
			visible.first.set(insert.token, first);
			if (index < visible.length) visible.ordered = false;
		}
		visible.length++;
		// SQL-equivalent duplicates can have different JS representations.
		// Emit the first one, just like the ordered changelog comparison.
		emit?.({ kind: "insert", row: { row: first.entry.row, rank } });
	}
	return true;
}

function rankedEntries(
	entries: readonly Entry[],
	spec: ParsedSqlRank,
): RankedEntry[] {
	if (!spec.kind)
		return entries
			.slice(0, spec.limit)
			.map((entry, index) => ({ entry, rank: index + 1 }));
	const result: RankedEntry[] = [];
	let rank = 0;
	for (const [index, entry] of entries.entries()) {
		if (!index || compareRows(entries[index - 1]!.row, entry.row, spec) !== 0)
			rank = spec.kind === "rank" ? index + 1 : rank + 1;
		if (rank > spec.limit) break;
		result.push({ entry, rank });
	}
	return result;
}

function matchesRank(rank: number, spec: ParsedSqlRank): boolean {
	const filter = spec.filter;
	if (!filter) return true;
	switch (filter.operator) {
		case "eq":
			return rank === filter.value;
		case "ne":
			return rank !== filter.value;
		case "gt":
			return rank > filter.value;
		case "ge":
			return rank >= filter.value;
	}
}

function emitTiedRankChanges(
	before: VisibleRanks,
	after: VisibleRanks,
	includeRank: boolean,
	emit: EmitRank,
): void {
	// A token includes the ordering columns, so all its copies are peers.
	// Compare their ranks directly, keeping deletions before insertions.
	const difference = (
		kind: "insert" | "delete",
		from: VisibleRanks,
		to: VisibleRanks,
	) => {
		for (const [token, { entry, rank, count }] of from.first) {
			const other = to.first.get(token);
			const retained =
				other && (!includeRank || other.rank === rank) ? other.count : 0;
			for (let i = retained; i < count; i++)
				emit({ kind, row: { row: entry.row, rank } });
		}
	};
	difference("delete", before, after);
	difference("insert", after, before);
}

function rankScalar(value: unknown): {
	type: string;
	value: string | number | bigint | boolean | SqlDecimal;
} | null {
	if (value == null) return null;
	if (isSqlDecimal(value)) return { type: "number", value };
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

export function compareRows(
	left: Row,
	right: Row,
	spec: Pick<ParsedSqlRank, "orderBy">,
): number {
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
			isSqlDecimal(a.value) || isSqlDecimal(b.value)
				? compareDecimalNumbers(
						a.value as number | bigint | SqlDecimal,
						b.value as number | bigint | SqlDecimal,
					)
				: (a.value as number) < (b.value as number)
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
