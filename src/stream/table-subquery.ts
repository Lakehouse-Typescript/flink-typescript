import type { DataStream } from "./data-stream.js";
import { isSqlDecimal } from "./sql-decimal.js";
import {
	aggregateWindowChanges,
	normalizeNumeric,
	tableAggregateProjections,
	type TableChange,
} from "./table-aggregation.js";
import type { TableJoinKey } from "./table-join.js";
import { broadcastMarkJoinTable, markJoinTable } from "./table-mark-join.js";
import { setMultiplicity } from "./table-set.js";
import { keyedValueToken } from "./managed-state.js";
import { compareRows } from "./table-rank.js";
import {
	evaluateSubqueryPredicate,
	readSqlColumn,
	readSqlProjection,
	sqlIn,
	TableQueryError,
	type ParsedSelectQuery,
	type ParsedSqlSubquery,
} from "./table-sql.js";

type Row = Record<string, unknown>;

export interface SubqueryRow {
	readonly row: Row;
	readonly marks: readonly unknown[];
}

interface Bounds {
	readonly start: string;
	readonly end: string;
	readonly nullable?: object;
	readonly drain?: { required: boolean };
}

function qualify(row: Row, alias: string): Row {
	const result = { ...row };
	for (const [column, value] of Object.entries(row)) {
		const qualified = `${alias}.${column}`;
		if (!Object.hasOwn(result, qualified)) result[qualified] = value;
	}
	return result;
}

function boundsOf(row: Row, bounds: Bounds): readonly [number, number] {
	const start = readSqlColumn(row, bounds.start);
	const end = readSqlColumn(row, bounds.end);
	if (
		typeof start !== "number" ||
		typeof end !== "number" ||
		!Number.isSafeInteger(start) ||
		!Number.isSafeInteger(end) ||
		end <= start
	)
		throw new TableQueryError("Subquery requires valid window bounds");
	return [start, end];
}

function sharedWindow(
	subquery: ParsedSqlSubquery,
	left?: Bounds,
	right?: Bounds,
) {
	if (!left || !right || left.nullable || right.nullable) return undefined;
	const matches = (l: string, r: string) =>
		subquery.leftKeys.some(
			(key, index) =>
				(key === l || key.endsWith(`.${l}`)) && subquery.rightKeys[index] === r,
		);
	if (!matches(left.start, right.start) || !matches(left.end, right.end))
		return undefined;
	if (left.drain) left.drain.required = true;
	if (right.drain) right.drain.required = true;
	return {
		leftBounds: (row: SubqueryRow) => boundsOf(row.row, left),
		rightBounds: (row: Row) => boundsOf(row, right),
	};
}

/** Adds one SQL predicate result to each left row. */
export function planSubqueryMark(
	left: DataStream<TableChange<SubqueryRow>>,
	right: DataStream<TableChange<Row>>,
	query: ParsedSelectQuery,
	subquery: ParsedSqlSubquery,
	leftBounds: Bounds | undefined,
	rightBounds: Bounds | undefined,
	options: { readonly uid?: string; readonly parallelism?: number },
): {
	readonly changes: DataStream<TableChange<SubqueryRow>>;
	readonly windowed: boolean;
} {
	const window = sharedWindow(subquery, leftBounds, rightBounds);
	const outer = (row: Row) => qualify(row, query.viewAlias);
	const evaluate = ({ row }: SubqueryRow, candidates: Iterable<Row>) =>
		evaluateMark(outer(row), candidates, subquery);
	const mark = {
		select: (leftRow: SubqueryRow, mark: unknown): SubqueryRow => ({
			row: leftRow.row,
			marks: [...leftRow.marks, mark],
		}),
		definition: JSON.stringify([
			query.viewName,
			query.viewAlias,
			subquery.definition,
			subquery.leftKeys,
			subquery.rightKeys,
			window !== undefined,
			...(subquery.nullSafeKeys ? [subquery.nullSafeKeys] : []),
		]),
		...options,
	};
	if (subquery.leftKeys.length === 0)
		return {
			changes: broadcastMarkJoinTable(left, right, {
				...mark,
				prepare: (candidates) => {
					const rows = [...candidates];
					if (
						!subquery.outerReferences?.length &&
						!subquery.subqueries?.length &&
						!subquery.projectionSubqueries?.length &&
						!subquery.aggregation?.havingSubqueries?.length &&
						!subquery.setBase &&
						!subquery.setOperations?.length
					) {
						const evaluate = prepareIndependentMark(subquery, rows);
						return ({ row }) => evaluate(outer(row));
					}
					return ({ row }) => evaluateMark(outer(row), rows, subquery);
				},
			}),
			windowed: false,
		};
	const changes = markJoinTable(left, right, {
		leftKey: ({ row }) =>
			subquery.leftKeys.map((key) =>
				readSqlColumn(outer(row), key),
			) as TableJoinKey,
		rightKey: (row) =>
			subquery.rightKeys.map((key) => readSqlColumn(row, key)) as TableJoinKey,
		evaluate,
		...(subquery.nullSafeKeys && { nullSafeKeys: subquery.nullSafeKeys }),
		...(window && { window }),
		...mark,
	});
	return { changes, windowed: window !== undefined };
}

/** Evaluate an independent subquery once per right-side change. */
function prepareIndependentMark(
	subquery: ParsedSqlSubquery,
	rows: readonly Row[],
): (outer: Row) => unknown {
	let evaluate: ((outer: Row) => unknown) | undefined;
	return (outer) => {
		if (!evaluate) {
			if (subquery.kind !== "in") {
				const result = evaluateMark({}, rows, subquery);
				evaluate = () => result;
			} else {
				const values = Array.from(
					subqueryRows({}, rows, subquery),
					(row) => row[0],
				);
				const types = new Set(
					values.filter((value) => value != null).map(scalarType),
				);
				const type = types.size === 1 ? types.values().next().value : undefined;
				const index = type ? new Map<string, unknown>() : undefined;
				const hasNull = values.some((value) => value == null);
				if (index)
					for (const value of values)
						if (value != null)
							index.set(keyedValueToken(normalizeNumeric(value)), value);
				evaluate = (row) => {
					const value = subquery.leftValue!(row);
					if (!index || !type || scalarType(value) !== type || value == null)
						return sqlIn(value, values);
					const candidate = index.get(keyedValueToken(normalizeNumeric(value)));
					if (candidate !== undefined && sqlIn(value, [candidate]) === true)
						return true;
					return hasNull ? null : false;
				};
			}
		}
		return evaluate(outer);
	};
}

export interface SubquerySource {
	readonly subquery: ParsedSqlSubquery;
	readonly changes: DataStream<TableChange<Row>>;
	readonly columns: readonly string[] | undefined;
}

/** Tracks changes from every scope of a nested subquery. */
export function planNestedSubqueryMark(
	left: DataStream<TableChange<SubqueryRow>>,
	sources: readonly SubquerySource[],
	query: ParsedSelectQuery,
	root: ParsedSqlSubquery,
	options: { readonly uid?: string; readonly parallelism?: number },
): DataStream<TableChange<SubqueryRow>> {
	const indices = new Map(
		sources.map(({ subquery }, index) => [subquery, index]),
	);
	const streams = sources.map(({ changes }, source) =>
		changes.mapSync<TableChange<Row>>((change) => ({
			kind: change.kind,
			row: { source, value: change.row },
		})),
	);
	let right = streams[0]!;
	for (const stream of streams.slice(1)) right = right.union(stream);
	return broadcastMarkJoinTable(left, right, {
		definition: JSON.stringify([
			query.viewName,
			query.viewAlias,
			root.definition,
		]),
		prepare: (candidates) => {
			const rows: Row[][] = sources.map(() => []);
			for (const candidate of candidates)
				rows[candidate.source as number]!.push(candidate.value as Row);
			const nested: NestedRows = {
				rows,
				indices,
				columns: new Map(
					sources.map(({ subquery, columns }) => [subquery, columns]),
				),
				indexes: new Map(),
			};
			return ({ row }) =>
				evaluateMark(qualify(row, query.viewAlias), rows[0]!, root, nested);
		},
		select: (leftRow, mark) => ({
			row: leftRow.row,
			marks: [...leftRow.marks, mark],
		}),
		...options,
	});
}

interface NestedRows {
	readonly rows: readonly (readonly Row[])[];
	readonly indices: ReadonlyMap<ParsedSqlSubquery, number>;
	readonly columns: ReadonlyMap<
		ParsedSqlSubquery,
		readonly string[] | undefined
	>;
	readonly indexes: Map<ParsedSqlSubquery, CandidateIndex | null>;
}

type ScalarType = "number" | "string" | "boolean";

interface CandidateIndex {
	readonly types: readonly (ScalarType | undefined)[];
	readonly rows: ReadonlyMap<string, readonly Row[]>;
}

function scalarType(value: unknown): ScalarType | undefined {
	if (
		typeof value === "number" ||
		typeof value === "bigint" ||
		isSqlDecimal(value)
	)
		return "number";
	if (typeof value === "string") return "string";
	if (typeof value === "boolean") return "boolean";
	return undefined;
}

/** Builds an index only when each key column has a consistent SQL scalar type. */
function candidateIndex(
	rows: readonly Row[],
	columns: readonly string[],
): CandidateIndex | null {
	const types: (ScalarType | undefined)[] = columns.map(() => undefined);
	const buckets = new Map<string, Row[]>();
	for (const row of rows) {
		const values = columns.map((column) => readSqlColumn(row, column));
		if (values.some((value) => value == null)) continue;
		for (const [index, value] of values.entries()) {
			const type = scalarType(value);
			if (!type || (types[index] !== undefined && types[index] !== type))
				return null;
			types[index] = type;
		}
		const key = keyedValueToken(values.map(normalizeNumeric));
		const bucket = buckets.get(key);
		if (bucket) bucket.push(row);
		else buckets.set(key, [row]);
	}
	return { types, rows: buckets };
}

function matchingCandidates(
	outer: Row,
	subquery: ParsedSqlSubquery,
	rows: readonly Row[],
	nested: NestedRows,
): readonly Row[] {
	if (!subquery.leftKeys.length) return rows;
	let index = nested.indexes.get(subquery);
	if (index === undefined) {
		index = candidateIndex(rows, subquery.rightKeys);
		nested.indexes.set(subquery, index);
	}
	// A scan preserves SQL comparison errors for incompatible scalar types.
	if (!index) return rows;
	const values = subquery.leftKeys.map((column) =>
		readSqlColumn(outer, column),
	);
	if (
		values.some(
			(value, position) =>
				value == null ||
				!scalarType(value) ||
				scalarType(value) !== index.types[position],
		)
	)
		return rows;
	return index.rows.get(keyedValueToken(values.map(normalizeNumeric))) ?? [];
}

function scopedRow(outer: Row, inner: Row, subquery: ParsedSqlSubquery): Row {
	if (subquery.query.sourceLess) return { ...outer, ...inner };
	const aliases = [
		subquery.innerAlias,
		...(subquery.query.join ? [subquery.query.join.rightAlias] : []),
		...(subquery.query.additionalJoins ?? []).map((join) => join.rightAlias),
	];
	const scope = { ...outer };
	for (const column of Object.keys(scope))
		if (
			!column.includes(".") ||
			aliases.some((alias) => column.startsWith(`${alias}.`))
		)
			delete scope[column];
	return {
		...scope,
		...(subquery.query.join ? inner : qualify(inner, subquery.innerAlias)),
	};
}

function subqueryRows(
	outer: Row,
	candidates: Iterable<Row>,
	subquery: ParsedSqlSubquery,
	nested?: NestedRows,
	projectValues = true,
): Iterable<readonly unknown[]> {
	const selected = nested
		? matchingCandidates(outer, subquery, candidates as readonly Row[], nested)
		: candidates;
	function withScalars(row: Row, beforeAggregation: boolean): Row {
		if (!projectValues || !subquery.projectionSubqueries) return row;
		const result = { ...row };
		for (const child of subquery.projectionSubqueries) {
			if (Boolean(child.beforeAggregation) !== beforeAggregation) continue;
			const index = nested!.indices.get(child)!;
			result[child.resultColumn!] = evaluateMark(
				row,
				nested!.rows[index]!,
				child,
				nested,
			);
		}
		return result;
	}
	function* matchingRows(): Iterable<Row> {
		for (const inner of selected) {
			const row = scopedRow(outer, inner, subquery);
			const marks = subquery.subqueries?.map((child) =>
				evaluateMark(
					row,
					nested!.rows[nested!.indices.get(child)!]!,
					child,
					nested,
				),
			);
			if (subquery.matches(row, marks)) yield withScalars(row, true);
		}
	}
	function project(row: Row): readonly unknown[] {
		// A simple EXISTS only needs row presence. Set operations and ordering
		// can depend on projected values, so their operands still project.
		if (!projectValues) return [];
		row = withScalars(row, false);
		const projections = subquery.resultProjections;
		return projections === "*"
			? (nested?.columns.get(subquery) ?? []).map((column) =>
					readSqlColumn(row, column),
				)
			: projections.map((projection) => readSqlProjection(row, projection));
	}
	function* candidateRows(): Iterable<SubqueryCandidate> {
		const aggregation = subquery.aggregation;
		if (aggregation) {
			if (
				!projectValues &&
				!aggregation.having &&
				!aggregation.havingSubqueries
			) {
				// A global aggregate produces one row even for empty input.
				if (
					!aggregation.groupBy.length ||
					aggregation.groupingSets?.sets.some((set) => !set.length)
				)
					yield { row: outer, values: [] };
				else
					for (const row of matchingRows()) {
						yield { row, values: [] };
						break;
					}
				return;
			}
			function* inserts(): Iterable<TableChange<Row>> {
				for (const row of matchingRows()) yield { kind: "insert", row };
			}
			const required = projectValues
				? aggregation.aggregates
				: (aggregation.havingAggregates ?? []);
			const aggregates = tableAggregateProjections(
				required,
				subquery.query.numericTypes,
			);
			for (const row of aggregateWindowChanges(
				inserts(),
				aggregation.groupBy,
				aggregates,
				true,
				aggregation.groupingSets,
			)) {
				const group = scopedRow(outer, row, subquery);
				const marks = aggregation.havingSubqueries?.map((child) =>
					evaluateMark(
						group,
						nested!.rows[nested!.indices.get(child)!]!,
						child,
						nested,
					),
				);
				if (
					!aggregation.having ||
					evaluateSubqueryPredicate(aggregation.having, group, marks ?? [])
				)
					yield { row: group, values: project(group) };
			}
		} else {
			for (const row of matchingRows()) yield { row, values: project(row) };
		}
	}
	function* values(): Iterable<readonly unknown[]> {
		for (const candidate of candidateRows()) yield candidate.values;
	}
	if (subquery.order && !subquery.setOperations && !subquery.setBase)
		return orderSubqueryRows(
			candidateRows(),
			subquery,
			nested,
			subquery.distinct ?? false,
		);
	let result: Iterable<readonly unknown[]> = subquery.setBase
		? subqueryRows(outer, candidates, subquery.setBase, nested)
		: subquery.distinct
			? distinctSubqueryRows(values())
			: values();
	for (const operation of subquery.setOperations ?? []) {
		const right = operation.right;
		result = combineSubqueryRows(
			result,
			subqueryRows(
				outer,
				nested!.rows[nested!.indices.get(right)!]!,
				right,
				nested,
			),
			operation.kind,
			operation.all,
		);
	}
	if (subquery.order) {
		function* projected(): Iterable<SubqueryCandidate> {
			for (const values of result) yield { row: {}, values };
		}
		return orderSubqueryRows(projected(), subquery, nested, false);
	}
	return result;
}

interface SubqueryCandidate {
	readonly row: Row;
	readonly values: readonly unknown[];
}

function orderSubqueryRows(
	candidates: Iterable<SubqueryCandidate>,
	subquery: ParsedSqlSubquery,
	nested: NestedRows | undefined,
	distinct: boolean,
): Iterable<readonly unknown[]> {
	const order = subquery.order!;
	const columns =
		subquery.resultProjections === "*"
			? (nested?.columns.get(subquery) ?? [])
			: subquery.resultProjections.map(({ alias }) => alias);
	const keys = order.keys.map((key, index) => ({
		column: String(index),
		descending: key.descending,
		nullsFirst: key.nullsFirst,
	}));
	const spec = {
		partitionBy: [],
		orderBy: keys,
		limit: Number.MAX_SAFE_INTEGER,
	};
	const seen = new Set<string>();
	const entries: { values: readonly unknown[]; key: Row }[] = [];
	for (const { row, values } of candidates) {
		if (distinct) {
			const token = subqueryRowKey(values);
			if (seen.has(token)) continue;
			seen.add(token);
		}
		const scope = {
			...row,
			...Object.fromEntries(
				columns.map((column, index) => [column, values[index]]),
			),
		};
		const key = Object.fromEntries(
			order.keys.map(({ evaluate }, index) => [
				String(index),
				evaluate(scope, values),
			]),
		);
		compareRows(key, key, spec);
		entries.push({ values, key });
	}
	entries.sort((a, b) => compareRows(a.key, b.key, spec));
	return entries
		.slice(
			order.offset,
			order.fetch === undefined ? undefined : order.offset + order.fetch,
		)
		.map(({ values }) => values);
}

function subqueryRowKey(row: readonly unknown[]): string {
	return keyedValueToken(
		row.map((value) => (value == null ? null : normalizeNumeric(value))),
	);
}

function* distinctSubqueryRows(
	rows: Iterable<readonly unknown[]>,
): Iterable<readonly unknown[]> {
	const seen = new Set<string>();
	for (const row of rows) {
		const key = subqueryRowKey(row);
		if (!seen.has(key)) {
			seen.add(key);
			yield row;
		}
	}
}

function* combineSubqueryRows(
	left: Iterable<readonly unknown[]>,
	right: Iterable<readonly unknown[]>,
	operation: "union" | "intersect" | "except",
	all: boolean,
): Iterable<readonly unknown[]> {
	if (operation === "union" && all) {
		yield* left;
		yield* right;
		return;
	}
	const counts = new Map<
		string,
		{ row: readonly unknown[]; left: number; right: number }
	>();
	for (const [side, rows] of [
		["left", left],
		["right", right],
	] as const)
		for (const row of rows) {
			const key = subqueryRowKey(row);
			const entry = counts.get(key) ?? { row, left: 0, right: 0 };
			entry[side]++;
			counts.set(key, entry);
		}
	for (const entry of counts.values())
		for (
			let count = setMultiplicity(operation, all, entry.left, entry.right);
			count > 0;
			count--
		)
			yield entry.row;
}

function evaluateMark(
	outer: Row,
	candidates: Iterable<Row>,
	subquery: ParsedSqlSubquery,
	nested?: NestedRows,
): unknown {
	const needsValues =
		subquery.kind !== "exists" ||
		Boolean(subquery.setOperations || subquery.setBase || subquery.order);
	const rows = subqueryRows(outer, candidates, subquery, nested, needsValues);
	if (subquery.kind === "exists") {
		for (const _row of rows) return true;
		return false;
	}
	if (subquery.kind === "scalar") {
		const iterator = rows[Symbol.iterator]();
		const first = iterator.next();
		if (first.done) return null;
		if (!iterator.next().done)
			throw new TableQueryError("Scalar subquery returned more than one row");
		return first.value[0] ?? null;
	}
	function* values(): Iterable<unknown> {
		for (const row of rows) yield row[0];
	}
	return sqlIn(subquery.leftValue!(outer), values());
}
