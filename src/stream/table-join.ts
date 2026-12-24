import type { DataStream } from "./data-stream.js";
import { isSqlDecimal, type SqlDecimal } from "./sql-decimal.js";
import {
	keyedValueToken,
	MapStateDescriptor,
	ValueStateDescriptor,
	type MapState,
	type ValueState,
} from "./managed-state.js";
import {
	assertTableChange,
	normalizeNumeric,
	type TableChange,
} from "./table-aggregation.js";
import { readSqlColumn, TableQueryError } from "./table-sql.js";

/** A scalar or tuple of scalars used for an equi-join. */
type TableJoinScalar =
	| string
	| number
	| bigint
	| SqlDecimal
	| boolean
	| Date
	| null
	| undefined;

export type TableJoinKey = TableJoinScalar | readonly TableJoinScalar[];

/** Keys and projection for a regular inner join. */
export interface TableJoinOptions<
	Left extends object,
	Right extends object,
	Result extends object,
> {
	readonly leftKey: (row: Left) => TableJoinKey;
	readonly rightKey: (row: Right) => TableJoinKey;
	/** Match nulls in the indicated key positions using SQL null-safe equality. */
	readonly nullSafeKeys?: readonly boolean[];
	readonly select: (left: Left, right: Right) => Result;
	/** Additional deterministic condition evaluated for rows with equal keys. */
	readonly matches?: (left: Left, right: Right) => boolean;
	readonly parallelism?: number;
	readonly uid?: string;
}

/** Keys and projection for a regular left outer join. */
export interface TableLeftJoinOptions<
	Left extends object,
	Right extends object,
	Result extends object,
> extends Omit<TableJoinOptions<Left, Right, Result>, "select"> {
	readonly select: (left: Left, right: Right | null) => Result;
}

/** Keys and projection for a regular right outer join. */
export interface TableRightJoinOptions<
	Left extends object,
	Right extends object,
	Result extends object,
> extends Omit<TableJoinOptions<Left, Right, Result>, "select"> {
	readonly select: (left: Left | null, right: Right) => Result;
}

/** Keys and projection for a regular full outer join. */
export interface TableFullJoinOptions<
	Left extends object,
	Right extends object,
	Result extends object,
> extends Omit<TableJoinOptions<Left, Right, Result>, "select"> {
	readonly select: (left: Left | null, right: Right | null) => Result;
}

export type TableJoinKind = "inner" | "left" | "right" | "full";

interface WindowJoinBounds {
	readonly leftStart: string;
	readonly leftEnd: string;
	readonly rightStart: string;
	readonly rightEnd: string;
	readonly leftKeys: readonly string[];
	readonly rightKeys: readonly string[];
}

type SqlRow = Record<string, unknown>;

/** Materializes a SQL window join when both input watermarks close the window. */
export function windowJoinTables(
	left: DataStream<TableChange<SqlRow>>,
	right: DataStream<TableChange<SqlRow>>,
	options: TableFullJoinOptions<SqlRow, SqlRow, SqlRow>,
	kind: TableJoinKind,
	bounds: WindowJoinBounds,
): DataStream<SqlRow> {
	validateNullSafeKeys(options.nullSafeKeys);
	const definition = JSON.stringify([
		kind,
		bounds,
		Boolean(options.matches),
		...(options.nullSafeKeys?.some(Boolean) ? [options.nullSafeKeys] : []),
	]);
	const tagged = left
		.mapSync<JoinInput<SqlRow, SqlRow>>(
			(change) => ({ side: "left", change }),
			"Window Join Left",
		)
		.union(
			right.mapSync<JoinInput<SqlRow, SqlRow>>(
				(change) => ({ side: "right", change }),
				"Window Join Right",
			),
		);
	const keyed = tagged.keyBySync((input) => {
		assertTableChange(input.change);
		const [start, end] = windowJoinBounds(input.change.row, input.side, bounds);
		const key =
			input.side === "left"
				? options.leftKey(input.change.row)
				: options.rightKey(input.change.row);
		return [start, end, ...joinKey(key, input.side, options.nullSafeKeys)];
	});
	const partitioned =
		options.parallelism === undefined
			? keyed
			: keyed.setParallelism(options.parallelism);
	const leftDescriptor = new MapStateDescriptor<string, JoinRow<SqlRow>>(
		"window-join-left",
	);
	const rightDescriptor = new MapStateDescriptor<string, JoinRow<SqlRow>>(
		"window-join-right",
	);
	const definitionDescriptor = new ValueStateDescriptor<string>(
		"window-join-definition",
	);
	const result = partitioned.process<SqlRow>(() => {
		let leftRows: MapState<string, JoinRow<SqlRow>>;
		let rightRows: MapState<string, JoinRow<SqlRow>>;
		let savedDefinition: ValueState<string>;
		return {
			open(context) {
				leftRows = context.getMapState(leftDescriptor);
				rightRows = context.getMapState(rightDescriptor);
				savedDefinition = context.getState(definitionDescriptor);
			},
			processElement(input, context) {
				const current = savedDefinition.value();
				if (current !== undefined && current !== definition)
					throw new TableQueryError(
						"Restored window join has a different definition",
					);
				const [, end] = windowJoinBounds(input.change.row, input.side, bounds);
				const deadline = end - 1;
				if (deadline <= context.currentWatermark) return;
				const positive =
					input.change.kind === "insert" ||
					input.change.kind === "update-after";
				const rows = input.side === "left" ? leftRows : rightRows;
				const change = checkBagChange(rows, input.change.row, positive);
				applyBagChange(rows, change, input.change.row, positive);
				savedDefinition.update(definition);
				context.timerService().registerEventTimeTimer(deadline);
			},
			onTimer(timestamp, _context, output) {
				if (savedDefinition.value() !== definition)
					throw new TableQueryError(
						"Restored window join has a different definition",
					);
				emitWindowJoin(leftRows, rightRows, options, kind, (row) =>
					output.collect(row, timestamp),
				);
				leftRows.clear();
				rightRows.clear();
				savedDefinition.clear();
			},
		};
	}, "SQL Window Join");
	return options.uid === undefined ? result : result.uid(options.uid);
}

function windowJoinBounds(
	row: SqlRow,
	side: "left" | "right",
	bounds: WindowJoinBounds,
): readonly [number, number] {
	const start = readSqlColumn(
		row,
		side === "left" ? bounds.leftStart : bounds.rightStart,
	);
	const end = readSqlColumn(
		row,
		side === "left" ? bounds.leftEnd : bounds.rightEnd,
	);
	if (
		typeof start !== "number" ||
		typeof end !== "number" ||
		!Number.isSafeInteger(start) ||
		!Number.isSafeInteger(end) ||
		end <= start
	)
		throw new TableQueryError("Window join requires valid window bounds");
	return [start, end];
}

function emitWindowJoin(
	left: MapState<string, JoinRow<SqlRow>>,
	right: MapState<string, JoinRow<SqlRow>>,
	options: TableFullJoinOptions<SqlRow, SqlRow, SqlRow>,
	kind: TableJoinKind,
	emit: (row: SqlRow) => void,
): void {
	const matchedRight = new Set<string>();
	for (const [, l] of left.entries()) {
		let matched = false;
		for (const [token, r] of right.entries()) {
			if (options.matches && !options.matches(l.row, r.row)) continue;
			matched = true;
			matchedRight.add(token);
			for (let i = 0; i < l.count; i++)
				for (let j = 0; j < r.count; j++) emit(options.select(l.row, r.row));
		}
		if (!matched && (kind === "left" || kind === "full"))
			for (let i = 0; i < l.count; i++) emit(options.select(l.row, null));
	}
	if (kind === "right" || kind === "full")
		for (const [token, r] of right.entries())
			if (!matchedRight.has(token))
				for (let i = 0; i < r.count; i++) emit(options.select(null, r.row));
}

type JoinInput<Left extends object, Right extends object> =
	| { readonly side: "left"; readonly change: TableChange<Left> }
	| { readonly side: "right"; readonly change: TableChange<Right> };

interface JoinRow<Row extends object> {
	readonly row: Row;
	readonly count: number;
	readonly matchCount?: number;
}

interface JoinCounts {
	left: number;
	right: number;
	readonly definition?: string;
}

/** Builds a symmetric, checkpointed join over two changelogs. */
export function joinTables<
	Left extends object,
	Right extends object,
	Result extends object,
>(
	left: DataStream<TableChange<Left>>,
	right: DataStream<TableChange<Right>>,
	options: TableFullJoinOptions<Left, Right, Result>,
	kind: TableJoinKind,
): DataStream<TableChange<Result>> {
	if (
		!options ||
		typeof options.leftKey !== "function" ||
		typeof options.rightKey !== "function" ||
		typeof options.select !== "function" ||
		(options.matches !== undefined && typeof options.matches !== "function")
	) {
		throw new TypeError(
			"Table joins require two key selectors and a projection",
		);
	}
	const { leftKey, rightKey, select, matches, nullSafeKeys } = options;
	validateNullSafeKeys(nullSafeKeys);
	const definition =
		`${kind}:${matches ? "conditional" : "equi"}` +
		(nullSafeKeys?.some(Boolean)
			? `:null-safe:${nullSafeKeys.map(Number).join("")}`
			: "");
	const leftOuter = kind === "left" || kind === "full";
	const rightOuter = kind === "right" || kind === "full";
	const tagged = left
		.mapSync<JoinInput<Left, Right>>(
			(change) => ({ side: "left", change }),
			"Join Left",
		)
		.union(
			right.mapSync<JoinInput<Left, Right>>(
				(change) => ({ side: "right", change }),
				"Join Right",
			),
		);
	const keyed = tagged.keyBySync((input) => {
		if (input.side === "left") {
			assertTableChange(input.change);
			return joinKey(leftKey(input.change.row), "left", nullSafeKeys);
		}
		assertTableChange(input.change);
		return joinKey(rightKey(input.change.row), "right", nullSafeKeys);
	});
	const partitioned =
		options.parallelism === undefined
			? keyed
			: keyed.setParallelism(options.parallelism);
	const countsDescriptor = new ValueStateDescriptor<JoinCounts>("join-counts");
	const leftDescriptor = new MapStateDescriptor<string, JoinRow<Left>>(
		"join-left",
	);
	const rightDescriptor = new MapStateDescriptor<string, JoinRow<Right>>(
		"join-right",
	);
	const result = partitioned.process<TableChange<Result>>(() => {
		let counts: ValueState<JoinCounts>;
		let leftRows: MapState<string, JoinRow<Left>>;
		let rightRows: MapState<string, JoinRow<Right>>;
		return {
			open(context) {
				counts = context.getState(countsDescriptor);
				leftRows = context.getMapState(leftDescriptor);
				rightRows = context.getMapState(rightDescriptor);
			},
			processElement(input, _context, output) {
				const current = counts.value() ?? { left: 0, right: 0, definition };
				if (
					current.definition !== undefined &&
					current.definition !== definition
				)
					throw new TableQueryError("Restored join has a different definition");
				const emit = (
					kind: "insert" | "delete",
					l: Left | null,
					r: Right | null,
				) => output.collect({ kind, row: select(l, r) });
				if (matches) {
					dispatchMatchingChange(
						input,
						leftRows,
						rightRows,
						matches,
						leftOuter,
						rightOuter,
						emit,
					);
					current[input.side] +=
						input.change.kind === "insert" ||
						input.change.kind === "update-after"
							? 1
							: -1;
					if (current.left === 0 && current.right === 0) counts.clear();
					else counts.update(current);
					return;
				}
				if (input.side === "left") {
					const { row, kind } = input.change;
					const positive = kind === "insert" || kind === "update-after";
					const change = checkBagChange(leftRows, row, positive);
					const outputKind = positive ? "insert" : "delete";
					if (current.right === 0 && leftOuter) emit(outputKind, row, null);
					const firstMatch = positive && current.left === 0;
					const lastMatch = !positive && current.left === 1;
					for (const [, entry] of rightRows.entries()) {
						for (let i = 0; i < entry.count; i += 1) {
							if (rightOuter && firstMatch) emit("delete", null, entry.row);
							emit(outputKind, row, entry.row);
							if (rightOuter && lastMatch) emit("insert", null, entry.row);
						}
					}
					applyBagChange(leftRows, change, row, positive);
					current.left += positive ? 1 : -1;
				} else {
					const { row, kind } = input.change;
					const positive = kind === "insert" || kind === "update-after";
					const change = checkBagChange(rightRows, row, positive);
					if (current.left === 0 && rightOuter)
						emit(positive ? "insert" : "delete", null, row);
					const firstMatch = positive && current.right === 0;
					const lastMatch = !positive && current.right === 1;
					for (const [, entry] of leftRows.entries()) {
						for (let i = 0; i < entry.count; i += 1) {
							if (leftOuter && firstMatch) emit("delete", entry.row, null);
							emit(positive ? "insert" : "delete", entry.row, row);
							if (leftOuter && lastMatch) emit("insert", entry.row, null);
						}
					}
					applyBagChange(rightRows, change, row, positive);
					current.right += positive ? 1 : -1;
				}
				if (current.left === 0 && current.right === 0) counts.clear();
				else counts.update(current);
			},
		};
	}, "Table Join");
	return options.uid === undefined ? result : result.uid(options.uid);
}

function dispatchMatchingChange<Left extends object, Right extends object>(
	input: JoinInput<Left, Right>,
	left: MapState<string, JoinRow<Left>>,
	right: MapState<string, JoinRow<Right>>,
	matches: (left: Left, right: Right) => boolean,
	leftOuter: boolean,
	rightOuter: boolean,
	emit: (
		kind: "insert" | "delete",
		left: Left | null,
		right: Right | null,
	) => void,
): void {
	if (input.side === "left") {
		processMatchingChange({
			change: input.change,
			own: left,
			other: right,
			ownOuter: leftOuter,
			otherOuter: rightOuter,
			matches,
			emitOwn: (kind, row) => emit(kind, row, null),
			emitOther: (kind, row) => emit(kind, null, row),
			emitPair: (kind, l, r) => emit(kind, l, r),
		});
	} else {
		processMatchingChange({
			change: input.change,
			own: right,
			other: left,
			ownOuter: rightOuter,
			otherOuter: leftOuter,
			matches: (r, l) => matches(l, r),
			emitOwn: (kind, row) => emit(kind, null, row),
			emitOther: (kind, row) => emit(kind, row, null),
			emitPair: (kind, r, l) => emit(kind, l, r),
		});
	}
}

interface MatchingChange<Own extends object, Other extends object> {
	readonly change: TableChange<Own>;
	readonly own: MapState<string, JoinRow<Own>>;
	readonly other: MapState<string, JoinRow<Other>>;
	readonly ownOuter: boolean;
	readonly otherOuter: boolean;
	readonly matches: (own: Own, other: Other) => boolean;
	readonly emitOwn: (kind: "insert" | "delete", row: Own) => void;
	readonly emitOther: (kind: "insert" | "delete", row: Other) => void;
	readonly emitPair: (
		kind: "insert" | "delete",
		own: Own,
		other: Other,
	) => void;
}

/** Track matches per row when an equality key has an additional condition. */
function processMatchingChange<Own extends object, Other extends object>(
	options: MatchingChange<Own, Other>,
): void {
	const {
		change,
		own,
		other,
		ownOuter,
		otherOuter,
		matches,
		emitOwn,
		emitOther,
		emitPair,
	} = options;
	const { row, kind } = change;
	const positive = kind === "insert" || kind === "update-after";
	const token = keyedValueToken(row);
	const entry = own.get(token);
	if (!positive && !entry)
		throw new TableQueryError("Cannot retract a missing join row");
	if (entry && entry.matchCount === undefined)
		throw new TableQueryError("Restored join has a different condition");
	let matchCount = 0;
	for (const [otherToken, candidate] of other.entries()) {
		if (candidate.matchCount === undefined)
			throw new TableQueryError("Restored join has a different condition");
		if (!matches(row, candidate.row)) continue;
		matchCount += candidate.count;
		if (otherOuter && positive && candidate.matchCount === 0) {
			for (let i = 0; i < candidate.count; i += 1)
				emitOther("delete", candidate.row);
		}
		for (let i = 0; i < candidate.count; i += 1) {
			emitPair(positive ? "insert" : "delete", row, candidate.row);
		}
		const next = candidate.matchCount + (positive ? 1 : -1);
		if (next < 0)
			throw new TableQueryError("Cannot retract a missing join match");
		if (otherOuter && !positive && next === 0) {
			for (let i = 0; i < candidate.count; i += 1)
				emitOther("insert", candidate.row);
		}
		other.put(otherToken, { ...candidate, matchCount: next });
	}
	if (ownOuter && matchCount === 0)
		emitOwn(positive ? "insert" : "delete", row);
	const count = (entry?.count ?? 0) + (positive ? 1 : -1);
	if (count === 0) own.remove(token);
	else own.put(token, { row, count, matchCount });
}

export function validateNullSafeKeys(
	keys: readonly boolean[] | undefined,
): void {
	if (
		keys !== undefined &&
		(!Array.isArray(keys) ||
			!keys.length ||
			keys.some((key) => typeof key !== "boolean"))
	)
		throw new TableQueryError(
			"Null-safe key positions must be a nonempty boolean array",
		);
}

/** Ordinary nulls and NaN are isolated by side. */
export function joinKey(
	key: TableJoinKey,
	side: "left" | "right",
	nullSafeKeys?: readonly boolean[],
): readonly unknown[] {
	const parts: readonly unknown[] = Array.isArray(key) ? key : [key];
	if (parts.length === 0)
		throw new TableQueryError("Join keys must not be empty");
	if (nullSafeKeys && nullSafeKeys.length !== parts.length)
		throw new TableQueryError(
			"Null-safe key positions must match the join key length",
		);
	for (const part of parts) {
		if (
			part != null &&
			!isSqlDecimal(part) &&
			!(part instanceof Date && Number.isFinite(part.getTime())) &&
			!["string", "number", "bigint", "boolean"].includes(typeof part)
		) {
			throw new TableQueryError("Join keys must contain scalar values");
		}
	}
	if (
		parts.some(
			(part, index) =>
				(part == null && !nullSafeKeys?.[index]) ||
				(typeof part === "number" && Number.isNaN(part)),
		)
	) {
		return [0, side];
	}
	return [
		1,
		...parts.map((part) => (part == null ? null : normalizeNumeric(part))),
	];
}

function checkBagChange<Row extends object>(
	bag: MapState<string, JoinRow<Row>>,
	row: Row,
	positive: boolean,
): { token: string; count: number } {
	const token = keyedValueToken(row);
	const entry = bag.get(token);
	if (!positive && !entry)
		throw new TableQueryError("Cannot retract a missing join row");
	return { token, count: entry?.count ?? 0 };
}

function applyBagChange<Row extends object>(
	bag: MapState<string, JoinRow<Row>>,
	{ token, count }: { token: string; count: number },
	row: Row,
	positive: boolean,
): void {
	const next = count + (positive ? 1 : -1);
	if (next === 0) bag.remove(token);
	else bag.put(token, { row, count: next });
}
