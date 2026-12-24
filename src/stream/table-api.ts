import {
	materialize,
	type MaterializedView,
	type MaterializedViewOptions,
} from "./materialized-view.js";
import { createHash } from "node:crypto";
import { isSqlDecimal } from "./sql-decimal.js";
import {
	widerSqlNumericType,
	type SqlColumnTypes,
	type SqlNumericType,
} from "./table-sql-number.js";
import type { DataStream } from "./data-stream.js";
import type { StreamExecutionEnvironment } from "./execution-environment.js";
import type { MaybePromise } from "./types.js";
import { ListStateDescriptor } from "./managed-state.js";
import {
	TableQueryError,
	evaluateSubqueryPredicate,
	readSqlColumn,
	readSqlProjection,
	sqlProjectionColumns,
	sqlProjectionNumericType,
	sqlNullCoalesceColumns,
	sqlAggregationColumns,
	sqlHasAggregate,
	validateSqlGrouping,
	validateSqlGroupingDeterminism,
} from "./table-sql.js";
import type {
	ParsedSelectQuery,
	ParsedSqlJoin,
	ParsedSqlTableJoin,
	ParsedSqlUnnestJoin,
	ParsedSqlSubquery,
	SqlColumnProjection,
	SqlAggregateProjection,
	SqlDerived,
	SqlCommonTableExpression,
	SqlGroupingSourceResolver,
	SqlValues,
	SqlOverAggregate,
	SqlOverNavigation,
} from "./table-sql.js";
import {
	aggregateTable,
	tableAggregateProjections,
} from "./table-aggregation.js";
import {
	hasWindowBounds,
	isWindowProjection,
	planSqlWindow,
	planSqlWindowRelation,
	planSqlWindowRows,
	validateWindowColumns,
} from "./table-window.js";
import {
	materializeProcessingTime,
	normalizeProcessingChanges,
	processingTimeRow,
} from "./table-processing-time.js";
import { distinctTable, type TableDistinctOptions } from "./table-distinct.js";
import {
	setOperationTable,
	type TableSetOperation,
	type TableSetOptions,
} from "./table-set.js";
import {
	parseSetExpression,
	type SqlSetExpression,
} from "./table-set-query.js";
import { rankTable, windowRankTable } from "./table-rank.js";
import { overTable } from "./table-over.js";
import { navigationTable } from "./table-navigation.js";
import { sqlUnnestNullRow, sqlUnnestRows } from "./table-unnest.js";
import { orderTable } from "./table-order.js";
import {
	tableOrderSpec,
	type TableOrderColumn,
	type TableOrderOptions,
} from "./table-order-options.js";
import type { SqlOrderSpec } from "./table-order-query.js";
import {
	planNestedSubqueryMark,
	planSubqueryMark,
	type SubqueryRow,
	type SubquerySource,
} from "./table-subquery.js";
import type {
	TableAggregation,
	TableAggregationResult,
	TableChange,
} from "./table-aggregation.js";
import {
	joinTables,
	windowJoinTables,
	type TableFullJoinOptions,
	type TableJoinKind,
	type TableJoinKey,
	type TableJoinOptions,
	type TableLeftJoinOptions,
	type TableRightJoinOptions,
} from "./table-join.js";
import { compareSqlEquality } from "./table-sql-comparison.js";
import {
	temporalJoinTables,
	type TableEventTime,
	type TableLeftTemporalJoinOptions,
	type TableTemporalJoinOptions,
} from "./table-temporal-join.js";

interface WindowBounds {
	readonly start: string;
	readonly end: string;
	readonly drain?: { required: boolean };
	/** Both sides of a full join can be null until their bounds are coalesced. */
	readonly nullable?: { readonly start: string; readonly end: string };
}

const windowBounds = new WeakMap<object, WindowBounds>();
const eventTimeColumns = new WeakMap<object, string>();
const orderedColumns = new WeakMap<object, string>();
const sqlMultisetColumns = new WeakMap<object, ReadonlySet<string>>();
const sqlColumnTypes = new WeakMap<
	object,
	ReadonlyMap<string, SqlNumericType>
>();
const unsafeTemporalFilters = new WeakSet<object>();

function withUnsafeTemporalFilter<Row extends object>(
	table: Table<Row>,
): Table<Row> {
	unsafeTemporalFilters.add(table);
	return table;
}

function inheritUnsafeTemporalFilter<Row extends object>(
	table: Table<Row>,
	source: object,
): Table<Row> {
	return unsafeTemporalFilters.has(source)
		? withUnsafeTemporalFilter(table)
		: table;
}

function validateTemporalVersionFilter(table: object): void {
	if (unsafeTemporalFilters.has(table))
		throw new TableQueryError(
			"Temporal join versioned views require deterministic filters on primary-key columns",
		);
}

function hasUnsafeSqlTemporalFilter(
	query: ParsedSelectQuery,
	view: TemporaryView,
): boolean {
	if (unsafeTemporalFilters.has(view.table as object)) return true;
	if (!query.predicate) return false;
	const keys = view.primaryKey;
	return (
		!keys ||
		Boolean(query.subqueries || query.volatilePredicate) ||
		!query.predicateColumns ||
		query.predicateColumns.some(
			(column) => !keys.includes(singleTableColumn(column, query.viewAlias)),
		)
	);
}

function withOrderedColumn<Row extends object>(
	table: Table<Row>,
	column: string | undefined,
): Table<Row> {
	if (column) orderedColumns.set(table, column);
	return table;
}

function withEventTimeColumn<Row extends object>(
	table: Table<Row>,
	column: string | undefined,
): Table<Row> {
	if (column) eventTimeColumns.set(table, column);
	return table;
}

function withWindowBounds<Row extends object>(
	table: Table<Row>,
	bounds: WindowBounds | undefined,
): Table<Row> {
	if (bounds) windowBounds.set(table, bounds);
	return table;
}

function withSqlMultisetColumns<Row extends object>(
	table: Table<Row>,
	columns: ReadonlySet<string> | undefined,
): Table<Row> {
	if (columns?.size) sqlMultisetColumns.set(table, columns);
	return table;
}

function projectedSqlMultisets(
	columns: ReadonlySet<string> | undefined,
	projections: ParsedSelectQuery["projections"],
	alias: string,
): ReadonlySet<string> | undefined {
	if (!columns?.size || projections === "*") return columns;
	const result = new Set<string>();
	for (const projection of projections) {
		if ("star" in projection && projection.star) {
			for (const column of columns) result.add(column);
		} else if (
			!("aggregate" in projection) &&
			!projection.expression &&
			!projection.coalesce &&
			(columns.has(projection.column) ||
				columns.has(singleTableColumn(projection.column, alias)))
		) {
			result.add(projection.alias);
		}
	}
	return result;
}

function projectedWindowBounds(
	bounds: WindowBounds | undefined,
	projections: ParsedSelectQuery["projections"],
	alias?: string,
): WindowBounds | undefined {
	if (!bounds || projections === "*") return bounds;
	if (projections.some((item) => "star" in item)) return bounds;
	if (bounds.nullable)
		return projectedNullableBounds(bounds, projections, alias);
	const name = (column: string) =>
		projections.find(
			(item) =>
				!("aggregate" in item) &&
				!("coalesce" in item) &&
				!("expression" in item) &&
				(item.column === column ||
					(alias !== undefined &&
						singleTableColumn(item.column, alias) === column)),
		)?.alias;
	const start = name(bounds.start);
	const end = name(bounds.end);
	return start !== undefined && end !== undefined
		? { ...bounds, start, end }
		: undefined;
}

function projectedNullableBounds(
	bounds: WindowBounds,
	projections: Exclude<ParsedSelectQuery["projections"], "*">,
	alias?: string,
): WindowBounds | undefined {
	const other = bounds.nullable!;
	const same = (column: unknown, expected: string) =>
		typeof column === "string" &&
		(column === expected ||
			(alias !== undefined && singleTableColumn(column, alias) === expected));
	const coalesced = (first: string, second: string) =>
		projections.find((item) => {
			if (!("coalesce" in item) || !item.coalesce) return false;
			const columns = sqlNullCoalesceColumns(item.coalesce);
			return (
				columns?.length === 2 &&
				((same(columns[0], first) && same(columns[1], second)) ||
					(same(columns[0], second) && same(columns[1], first)))
			);
		})?.alias;
	const start = coalesced(bounds.start, other.start);
	const end = coalesced(bounds.end, other.end);
	if (start !== undefined && end !== undefined) return { start, end };
	const renamed = (column: string) =>
		projections.find(
			(item) =>
				!("aggregate" in item) &&
				!("coalesce" in item) &&
				!("expression" in item) &&
				same(item.column, column),
		)?.alias;
	const leftStart = renamed(bounds.start);
	const leftEnd = renamed(bounds.end);
	const rightStart = renamed(other.start);
	const rightEnd = renamed(other.end);
	return leftStart !== undefined &&
		leftEnd !== undefined &&
		rightStart !== undefined &&
		rightEnd !== undefined
		? {
				start: leftStart,
				end: leftEnd,
				nullable: { start: rightStart, end: rightEnd },
			}
		: undefined;
}

function groupedWindowBounds(
	bounds: WindowBounds | undefined,
	groupBy: readonly string[],
	alias: string,
): WindowBounds | undefined {
	if (!bounds || bounds.nullable) return undefined;
	const name = (column: string) =>
		groupBy.find(
			(group) => group === column || singleTableColumn(group, alias) === column,
		);
	const start = name(bounds.start);
	const end = name(bounds.end);
	return start !== undefined && end !== undefined
		? { ...bounds, start, end }
		: undefined;
}

/**
 * A table of object rows backed by a {@link DataStream}. Each
 * operation adds an operator to the stream and returns a new `Table`; call
 * {@link Table.toDataStream} or {@link Table.toChangelogStream} to attach
 * a sink or other stream operators.
 * Create one with {@link TableEnvironment.fromDataStream},
 * {@link TableEnvironment.from}, or {@link TableEnvironment.sqlQuery}.
 */
export class Table<Row extends object> {
	private changes: DataStream<TableChange<Row>> | undefined;

	/** Whether this table emits changes to previously emitted rows. */
	get isUpdating(): boolean {
		return this.changes !== undefined;
	}

	/**
	 * Wrap `stream` as a table of `environment`. Prefer
	 * {@link TableEnvironment.fromDataStream}.
	 *
	 * @throws Error if `stream` belongs to another execution environment.
	 */
	constructor(
		/** The execution environment the table's stream belongs to. */
		readonly environment: StreamExecutionEnvironment,
		private readonly stream: DataStream<Row>,
	) {
		if (stream.environment !== environment) {
			throw new Error(
				"Table and DataStream must belong to the same execution environment",
			);
		}
	}

	/** Wrap a stream of row changes from the same execution environment. */
	static fromChangelogStream<Row extends object>(
		environment: StreamExecutionEnvironment,
		stream: DataStream<TableChange<Row>>,
	): Table<Row> {
		const table = new Table(environment, stream as unknown as DataStream<Row>);
		table.changes = stream;
		return table;
	}

	/**
	 * Keep the rows for which `predicate` returns or resolves to `true`. Adds
	 * a filter operator named `name`.
	 */
	where(
		predicate: (row: Row) => MaybePromise<boolean>,
		name = "Table Filter",
	): Table<Row> {
		if (this.changes) {
			const changes = this.changes
				.filter((change) => predicate(change.row))
				.mapSync(
					(change): TableChange<Row> => ({
						kind:
							change.kind === "update-before"
								? "delete"
								: change.kind === "update-after"
									? "insert"
									: change.kind,
						row: change.row,
					}),
					name,
				);
			return withUnsafeTemporalFilter(
				withOrderedColumn(
					withEventTimeColumn(
						withWindowBounds(
							Table.fromChangelogStream(this.environment, changes),
							windowBounds.get(this),
						),
						eventTimeColumns.get(this),
					),
					orderedColumns.get(this),
				),
			);
		}
		return withUnsafeTemporalFilter(
			withOrderedColumn(
				withEventTimeColumn(
					withWindowBounds(
						new Table(this.environment, this.stream.filter(predicate, name)),
						windowBounds.get(this),
					),
					eventTimeColumns.get(this),
				),
				orderedColumns.get(this),
			),
		);
	}

	/** Same as {@link Table.where}. */
	filter(
		predicate: (row: Row) => MaybePromise<boolean>,
		name = "Table Filter",
	): Table<Row> {
		return this.where(predicate, name);
	}

	/**
	 * Map each row to the object that `project` returns or resolves to, for
	 * renamed or computed columns. Adds a map operator named `name`.
	 */
	select<Selected extends object>(
		project: (row: Row) => MaybePromise<Selected>,
		name = "Table Select",
	): Table<Selected> {
		if (this.changes) {
			const changes = this.changes.map<TableChange<Selected>>(
				async (change) => ({
					kind: change.kind,
					row: (await project(change.row)) as Selected,
				}),
				name,
			);
			return inheritUnsafeTemporalFilter(
				Table.fromChangelogStream(this.environment, changes),
				this,
			);
		}
		return inheritUnsafeTemporalFilter(
			new Table(this.environment, this.stream.map(project, name)),
			this,
		);
	}

	/**
	 * Keep only the named columns of each row, with their types. Each output
	 * row has every named column as an own property, `undefined` when the
	 * input row lacks it.
	 *
	 * @throws TypeError if no column or a duplicate column is named. The job
	 * fails with a `TypeError` for a row that is not an object record.
	 */
	selectColumns<const Column extends keyof Row & string>(
		...columns: readonly Column[]
	): Table<Pick<Row, Column>> {
		if (columns.length === 0) {
			throw new TypeError("Table column selection must not be empty");
		}
		const distinct = new Set(columns);
		if (distinct.size !== columns.length) {
			throw new TypeError("Table column selection must not contain duplicates");
		}
		const select = (row: Row): Pick<Row, Column> => {
			assertTableRow(row);
			// Own properties only, defined rather than assigned, so a column
			// named `__proto__` or `constructor` is copied as plain data.
			const selected: Record<string, unknown> = {};
			for (const column of columns) {
				Object.defineProperty(selected, column, {
					configurable: true,
					enumerable: true,
					value: Object.hasOwn(row, column) ? row[column] : undefined,
					writable: true,
				});
			}
			return selected as Pick<Row, Column>;
		};
		const bounds = projectedWindowBounds(
			windowBounds.get(this),
			columns.map((column) => ({ column, alias: column })),
		);
		const time = eventTimeColumns.get(this);
		const timeColumn =
			time && columns.includes(time as Column) ? time : undefined;
		const ordered = orderedColumns.get(this);
		const orderedColumn =
			ordered && columns.includes(ordered as Column) ? ordered : undefined;
		const inheritFilter = (table: Table<Pick<Row, Column>>) =>
			inheritUnsafeTemporalFilter(table, this);
		if (this.changes) {
			return inheritFilter(
				withOrderedColumn(
					withEventTimeColumn(
						withWindowBounds(
							Table.fromChangelogStream(
								this.environment,
								this.changes.mapSync(
									(change) => ({ kind: change.kind, row: select(change.row) }),
									"Table Select",
								),
							),
							bounds,
						),
						timeColumn,
					),
					orderedColumn,
				),
			);
		}
		return inheritFilter(
			withOrderedColumn(
				withEventTimeColumn(
					withWindowBounds(
						new Table(
							this.environment,
							this.stream.mapSync(select, "Table Select"),
						),
						bounds,
					),
					timeColumn,
				),
				orderedColumn,
			),
		);
	}

	/**
	 * Order rows by scalar columns. A limit maintains a streaming changelog.
	 * An event-time column declared on a view can emit rows on watermarks.
	 */
	orderBy(options: TableOrderOptions<TableOrderColumn<Row>>): Table<Row> {
		const { orderBy, offset, fetch } = tableOrderSpec(options);
		const time = eventTimeColumns.get(this);
		const eventTime =
			!this.isUpdating &&
			time === orderBy[0]!.column &&
			!orderBy[0]!.descending;
		const ordered = orderTable(
			this.toChangelogStream() as unknown as DataStream<
				TableChange<Record<string, unknown>>
			>,
			orderBy,
			offset,
			fetch,
			this.isUpdating,
			eventTime,
			options,
		);
		const table =
			ordered.kind === "rows"
				? new Table(
						this.environment,
						ordered.stream as unknown as DataStream<Row>,
					)
				: Table.fromChangelogStream(
						this.environment,
						ordered.stream as unknown as DataStream<TableChange<Row>>,
					);
		if (time) eventTimeColumns.set(table, time);
		return inheritUnsafeTemporalFilter(table, this);
	}

	/** Keep one row for each distinct value, tracking retractions when needed. */
	distinct(options: TableDistinctOptions = {}): Table<Row> {
		const changes = distinctTable(this.toChangelogStream(), options);
		const result = this.isUpdating
			? Table.fromChangelogStream(this.environment, changes)
			: new Table(
					this.environment,
					changes.mapSync((change) => change.row, "Distinct Rows"),
				);
		return inheritUnsafeTemporalFilter(
			withWindowBounds(result, windowBounds.get(this)),
			this,
		);
	}

	/** Combine distinct rows from both tables. */
	union(other: Table<Row>, options: TableSetOptions = {}): Table<Row> {
		return this.setTable(other, "union", false, options);
	}

	/** Combine all rows from both tables, preserving duplicates. */
	unionAll(other: Table<Row>, options: TableSetOptions = {}): Table<Row> {
		return this.setTable(other, "union", true, options);
	}

	/** Keep distinct rows present in both tables. */
	intersect(other: Table<Row>, options: TableSetOptions = {}): Table<Row> {
		return this.setTable(other, "intersect", false, options);
	}

	/** Keep each row as many times as it occurs in both tables. */
	intersectAll(other: Table<Row>, options: TableSetOptions = {}): Table<Row> {
		return this.setTable(other, "intersect", true, options);
	}

	/** Keep distinct rows from this table that are absent from the other. */
	minus(other: Table<Row>, options: TableSetOptions = {}): Table<Row> {
		return this.setTable(other, "except", false, options);
	}

	/** Subtract the other table's row counts from this table's counts. */
	minusAll(other: Table<Row>, options: TableSetOptions = {}): Table<Row> {
		return this.setTable(other, "except", true, options);
	}

	private setTable(
		other: Table<Row>,
		operation: TableSetOperation,
		all: boolean,
		options: TableSetOptions,
	): Table<Row> {
		if (other.environment !== this.environment)
			throw new Error(
				"Set tables must belong to the same execution environment",
			);
		const changes = setOperationTable(
			this.toChangelogStream(),
			other.toChangelogStream(),
			operation,
			all,
			options,
		);
		const result =
			!this.isUpdating && !other.isUpdating && operation !== "except"
				? new Table(
						this.environment,
						changes.mapSync((change) => change.row),
					)
				: Table.fromChangelogStream(this.environment, changes);
		inheritUnsafeTemporalFilter(result, this);
		return inheritUnsafeTemporalFilter(result, other);
	}

	/**
	 * Aggregate rows by columns. Each group emits inserts, updates and deletes
	 * as its state changes. State is checkpointed and redistributed by key.
	 */
	aggregate<const Options extends TableAggregation<keyof Row & string>>(
		options: Options,
	): Table<TableAggregationResult<Row, Options>> {
		const changes = aggregateTable(
			this.toChangelogStream() as unknown as DataStream<
				TableChange<Record<string, unknown>>
			>,
			options,
			undefined,
			this.isUpdating,
		);
		const result = Table.fromChangelogStream(
			this.environment,
			changes,
		) as unknown as Table<TableAggregationResult<Row, Options>>;
		const bounds = windowBounds.get(this);
		const groups = new Set<string>(options.groupBy);
		return inheritUnsafeTemporalFilter(
			withWindowBounds(
				result,
				bounds &&
					!bounds.nullable &&
					groups.has(bounds.start) &&
					groups.has(bounds.end)
					? bounds
					: undefined,
			),
			this,
		);
	}

	/** Join matching rows from two tables using scalar or tuple keys. */
	join<Other extends object, Result extends object>(
		other: Table<Other>,
		options: TableJoinOptions<Row, Other, Result>,
	): Table<Result> {
		return this.joinTable(other, options, "inner");
	}

	/** Join matching rows and retain left rows without a match. */
	leftJoin<Other extends object, Result extends object>(
		other: Table<Other>,
		options: TableLeftJoinOptions<Row, Other, Result>,
	): Table<Result> {
		return this.joinTable(other, options, "left");
	}

	/** Join matching rows and retain right rows without a match. */
	rightJoin<Other extends object, Result extends object>(
		other: Table<Other>,
		options: TableRightJoinOptions<Row, Other, Result>,
	): Table<Result> {
		return this.joinTable(other, options, "right");
	}

	/** Join matching rows and retain unmatched rows from both tables. */
	fullJoin<Other extends object, Result extends object>(
		other: Table<Other>,
		options: TableFullJoinOptions<Row, Other, Result>,
	): Table<Result> {
		return this.joinTable(other, options, "full");
	}

	/** Join each row to the latest version at its event time. */
	temporalJoin<Other extends object, Result extends object>(
		other: Table<Other>,
		options: TableTemporalJoinOptions<Row, Other, Result>,
	): Table<Result> {
		return this.temporalJoinTable(other, options, false);
	}

	/** Keep each row even when no version exists at its event time. */
	leftTemporalJoin<Other extends object, Result extends object>(
		other: Table<Other>,
		options: TableLeftTemporalJoinOptions<Row, Other, Result>,
	): Table<Result> {
		return this.temporalJoinTable(other, options, true);
	}

	private temporalJoinTable<Other extends object, Result extends object>(
		other: Table<Other>,
		options:
			| TableTemporalJoinOptions<Row, Other, Result>
			| TableLeftTemporalJoinOptions<Row, Other, Result>,
		outer: boolean,
	): Table<Result> {
		if (other.environment !== this.environment)
			throw new Error(
				"Joined tables must belong to the same execution environment",
			);
		validateTemporalVersionFilter(other);
		return temporalResult(
			this,
			temporalJoinTables(
				this.toChangelogStream(),
				other.toChangelogStream(),
				options,
				outer,
			),
		);
	}

	private joinTable<Other extends object, Result extends object>(
		other: Table<Other>,
		options:
			| TableJoinOptions<Row, Other, Result>
			| TableLeftJoinOptions<Row, Other, Result>
			| TableRightJoinOptions<Row, Other, Result>
			| TableFullJoinOptions<Row, Other, Result>,
		kind: TableJoinKind,
	): Table<Result> {
		if (other.environment !== this.environment) {
			throw new Error(
				"Joined tables must belong to the same execution environment",
			);
		}
		if (typeof options?.select !== "function") {
			throw new TypeError("Table joins require a projection");
		}
		const select = (left: Row | null, right: Other | null) =>
			options.select(left as Row, right as Other);
		const changes = joinTables(
			this.toChangelogStream(),
			other.toChangelogStream(),
			{ ...options, select },
			kind,
		);
		const result = Table.fromChangelogStream(this.environment, changes);
		inheritUnsafeTemporalFilter(result, this);
		return inheritUnsafeTemporalFilter(result, other);
	}

	/** The stream of this table's rows, to attach sinks or operators to. */
	toDataStream(): DataStream<Row> {
		if (this.changes)
			throw new TableQueryError("Updating tables require toChangelogStream()");
		return this.stream;
	}

	/** Attach a checkpointed view that follows inserts, updates and deletes. */
	materialize(options: MaterializedViewOptions<Row>): MaterializedView<Row> {
		return materialize(this.toChangelogStream(), options);
	}

	/** Convert this table to row changes. Append-only rows become inserts. */
	toChangelogStream(): DataStream<TableChange<Row>> {
		return (
			this.changes ??
			this.stream.mapSync<TableChange<Row>>(
				(row) => ({ kind: "insert", row }),
				"Table Changelog",
			)
		);
	}
}

/** Options for a temporary view registered with `createTemporaryView()`. */
export interface TemporaryViewOptions {
	/**
	 * The view's column names. With a schema, SQL queries that name any other
	 * column fail when the query is planned. A declared column missing from a
	 * row reads as SQL NULL either way.
	 */
	readonly columns?: readonly string[];
	/** SQL numeric types for columns whose JavaScript values can be ambiguous. */
	readonly columnTypes?: Readonly<Record<string, SqlNumericType>>;
	/** A virtual column containing the processing time in epoch milliseconds. */
	readonly processingTimeColumn?: string;
	/** A timestamp column whose stream supplies matching event-time watermarks. */
	readonly eventTimeColumn?: string;
	/** Columns identifying each versioned row for event-time temporal joins. */
	readonly primaryKey?: readonly string[];
	/** A column whose values arrive in ascending order within each OVER partition. */
	readonly orderedColumn?: string;
}

/** Options for operators created while planning a SQL query. */
export interface SqlQueryOptions {
	readonly aggregate?: Pick<TableAggregation, "parallelism" | "uid">;
	/** State and parallelism for a window TVF projected without grouping. */
	readonly window?: Pick<TableAggregation, "parallelism" | "uid">;
	readonly join?: Pick<TableAggregation, "parallelism" | "uid">;
	readonly distinct?: TableDistinctOptions;
	/** State and parallelism for a ROW_NUMBER Top-N query. */
	readonly rank?: Pick<TableAggregation, "parallelism" | "uid">;
	/** State and parallelism for ordered OVER aggregates. */
	readonly over?: Pick<TableAggregation, "parallelism" | "uid">;
	/** State and parallelism for SQL ordering. */
	readonly order?: Pick<TableAggregation, "parallelism" | "uid"> & {
		readonly input?: SqlQueryOptions;
	};
	/** State and parallelism for SQL subquery predicates. */
	readonly subquery?: Pick<TableAggregation, "parallelism" | "uid">;
	/** Configure a set operation and its two query operands. */
	readonly set?: TableSetOptions & {
		readonly left?: SqlQueryOptions;
		readonly right?: SqlQueryOptions;
	};
}

interface TemporaryView {
	readonly table: unknown;
	readonly columns: ReadonlySet<string> | undefined;
	readonly columnTypes?: ReadonlyMap<string, SqlNumericType>;
	readonly multisetColumns?: ReadonlySet<string>;
	readonly processingTimeColumn?: string;
	readonly processingTimeSource?: unknown;
	readonly eventTimeColumn?: string;
	readonly primaryKey?: readonly string[];
	readonly orderedColumn?: string;
}

interface PlannedSqlTable {
	readonly table: Table<Record<string, unknown>>;
	readonly columns: readonly string[] | undefined;
	readonly columnTypes?: ReadonlyMap<string, SqlNumericType>;
	readonly primaryKey?: readonly string[];
}

function validateSqlOperatorOptions(
	query: ParsedSelectQuery,
	options: SqlQueryOptions,
): void {
	if (options.join && !query.join)
		throw new TableQueryError("Join options require a JOIN query");
	if (options.window && !isWindowProjection(query))
		throw new TableQueryError(
			"Window options require an ungrouped window projection",
		);
}

interface JoinColumn {
	readonly side: "left" | "right";
	readonly column: string;
}

function planSqlJoin(
	query: ParsedSelectQuery,
	left: TemporaryView,
	right: TemporaryView,
	options: SqlQueryOptions["join"],
): Table<Record<string, unknown>> {
	const join = query.join!;
	if (join.source !== "table")
		throw new TableQueryError("Expected a table join");
	if (query.projections === "*") {
		if ((join.kind === "left" || join.kind === "full") && !right.columns) {
			throw new TableQueryError(
				"SELECT * requires columns for the nullable right view",
			);
		}
		if ((join.kind === "right" || join.kind === "full") && !left.columns) {
			throw new TableQueryError(
				"SELECT * requires columns for the nullable left view",
			);
		}
	}
	for (const [view, keys] of [
		[left, join.leftKeys],
		[right, join.rightKeys],
	] as const) {
		for (const key of keys) {
			if (view.columns && !view.columns.has(key))
				throw new TableQueryError(`Unknown column ${key}`);
		}
	}
	const columns = new Map<string, JoinColumn>();
	for (const { column, position } of query.columnReferences) {
		columns.set(column, resolveJoinColumn(column, position, join, left, right));
	}
	const select = (
		l: Record<string, unknown> | null,
		r: Record<string, unknown> | null,
	) => {
		const row: Record<string, unknown> = {};
		addJoinColumns(row, join.leftAlias, l, left.columns);
		addJoinColumns(row, join.rightAlias, r, right.columns);
		for (const [name, { side, column }] of columns) {
			if (
				name === `${join.leftAlias}.${column}` ||
				name === `${join.rightAlias}.${column}`
			)
				continue;
			const source = side === "left" ? l : r;
			putColumn(row, name, source ? readSqlColumn(source, column) : null);
		}
		return row;
	};
	const joinOptions = {
		leftKey: (row: Record<string, unknown>) =>
			join.leftKeys.map((key) => readSqlColumn(row, key)) as TableJoinKey,
		rightKey: (row: Record<string, unknown>) =>
			join.rightKeys.map((key) => readSqlColumn(row, key)) as TableJoinKey,
		...(join.nullSafeKeys && { nullSafeKeys: join.nullSafeKeys }),
		select,
		...(join.condition && {
			matches: (l: Record<string, unknown>, r: Record<string, unknown>) =>
				join.condition!(select(l, r)),
		}),
		...(options?.uid !== undefined && { uid: options.uid }),
		...(options?.parallelism !== undefined && {
			parallelism: options.parallelism,
		}),
	};
	const l = left.table as Table<Record<string, unknown>>;
	const r = right.table as Table<Record<string, unknown>>;
	if (join.temporal)
		validateTemporalProbeTime(
			join,
			left.eventTimeColumn && `${join.leftAlias}.${left.eventTimeColumn}`,
		);
	const result = join.temporal
		? applySqlTemporalJoin(
				l,
				r,
				left.eventTimeColumn!,
				right,
				join,
				joinOptions,
			)
		: applySqlJoin(l, r, join, joinOptions);
	const multisets = new Set<string>();
	for (const column of left.multisetColumns ?? [])
		multisets.add(`${join.leftAlias}.${column}`);
	for (const column of right.multisetColumns ?? [])
		multisets.add(`${join.rightAlias}.${column}`);
	for (const [name, { side, column }] of columns)
		if ((side === "left" ? left : right).multisetColumns?.has(column))
			multisets.add(name);
	return withSqlMultisetColumns(result, multisets);
}

function validateTemporalProbeTime(
	join: ParsedSqlTableJoin,
	probeTime: string | undefined,
): void {
	if (!probeTime || join.temporal?.leftTime !== probeTime)
		throw new TableQueryError(
			"Temporal join requires a live probe event-time column",
		);
}

function applySqlTemporalJoin(
	left: Table<Record<string, unknown>>,
	right: Table<Record<string, unknown>>,
	leftTime: string,
	rightView: TemporaryView,
	join: ParsedSqlTableJoin,
	options: TableFullJoinOptions<
		Record<string, unknown>,
		Record<string, unknown>,
		Record<string, unknown>
	>,
): Table<Record<string, unknown>> {
	const temporal = join.temporal!;
	const rightTime = rightView.eventTimeColumn;
	const primaryKey = rightView.primaryKey;
	validateTemporalVersionFilter(rightView.table as object);
	if (!rightTime || !primaryKey?.length)
		throw new TableQueryError(
			"Temporal join requires a versioned view with an event-time column and primary key",
		);
	const indexes = primaryKey.map((key) => join.rightKeys.indexOf(key));
	if (indexes.some((index) => index < 0))
		throw new TableQueryError(
			"Temporal join equality must cover the versioned view's primary key",
		);
	const extra = join.rightKeys
		.map((_, index) => index)
		.filter((index) => !indexes.includes(index));
	const select = (
		l: Record<string, unknown>,
		r: Record<string, unknown> | null,
	) => options.select(l, r);
	const matches =
		join.condition || extra.length
			? (l: Record<string, unknown>, r: Record<string, unknown>) =>
					(!join.condition || join.condition(select(l, r))) &&
					extra.every(
						(index) =>
							compareSqlEquality(
								readSqlColumn(l, join.leftKeys[index]!),
								readSqlColumn(r, join.rightKeys[index]!),
								Boolean(join.nullSafeKeys?.[index]),
							) === true,
					)
			: undefined;
	const changes = temporalJoinTables(
		left.toChangelogStream(),
		right.toChangelogStream(),
		{
			leftKey: (row) =>
				indexes.map((index) =>
					readSqlColumn(row, join.leftKeys[index]!),
				) as TableJoinKey,
			rightKey: (row) =>
				primaryKey.map((key) => {
					const value = readSqlColumn(row, key);
					if (
						!isSqlDecimal(value) &&
						typeof value !== "string" &&
						typeof value !== "number" &&
						typeof value !== "bigint" &&
						typeof value !== "boolean"
					)
						throw new TableQueryError(
							"Temporal join primary keys must be non-null scalar values",
						);
					return value;
				}),
			leftTime: (row) => readSqlColumn(row, leftTime) as TableEventTime,
			rightTime: (row) => readSqlColumn(row, rightTime) as TableEventTime,
			...(join.nullSafeKeys && {
				nullSafeKeys: indexes.map(
					(index) => join.nullSafeKeys![index] ?? false,
				),
			}),
			...(matches && { matches }),
			select,
			...(options.uid !== undefined && { uid: options.uid }),
			...(options.parallelism !== undefined && {
				parallelism: options.parallelism,
			}),
		},
		join.kind === "left",
		JSON.stringify([
			join.kind,
			join.viewName,
			temporal,
			primaryKey,
			rightTime,
			join.leftKeys,
			join.rightKeys,
			join.nullSafeKeys,
		]),
		true,
	);
	return temporalResult(left, changes);
}

function temporalResult<Row extends object, Result extends object>(
	left: Table<Row>,
	changes: DataStream<TableChange<Result>>,
): Table<Result> {
	const table = left.isUpdating
		? Table.fromChangelogStream(left.environment, changes)
		: new Table(
				left.environment,
				changes.mapSync((change) => change.row, "Temporal Join Rows"),
			);
	return inheritUnsafeTemporalFilter(table, left);
}

function applySqlJoin(
	left: Table<Record<string, unknown>>,
	right: Table<Record<string, unknown>>,
	join: ParsedSqlTableJoin,
	options: TableFullJoinOptions<
		Record<string, unknown>,
		Record<string, unknown>,
		Record<string, unknown>
	>,
	leftQualified = false,
	leftBounds?: WindowBounds,
): Table<Record<string, unknown>> {
	const l = leftBounds ?? windowBounds.get(left);
	const r = windowBounds.get(right);
	const equal = (a: string, b: string) =>
		join.leftKeys.some(
			(key, index) => key === a && join.rightKeys[index] === b,
		);
	if (
		l &&
		r &&
		!l.nullable &&
		!r.nullable &&
		equal(l.start, r.start) &&
		equal(l.end, r.end)
	) {
		if (l.drain) l.drain.required = true;
		if (r.drain) r.drain.required = true;
		const rows = windowJoinTables(
			left.toChangelogStream(),
			right.toChangelogStream(),
			options,
			join.kind,
			{
				leftStart: l.start,
				leftEnd: l.end,
				rightStart: r.start,
				rightEnd: r.end,
				leftKeys: join.leftKeys,
				rightKeys: join.rightKeys,
			},
		);
		const result = new Table(left.environment, rows);
		const leftName = (column: string) =>
			leftQualified ? column : `${join.leftAlias}.${column}`;
		const rightName = (column: string) => `${join.rightAlias}.${column}`;
		if (join.kind === "full")
			return withWindowBounds(result, {
				start: leftName(l.start),
				end: leftName(l.end),
				nullable: { start: rightName(r.start), end: rightName(r.end) },
			});
		const bounds = join.kind === "right" ? r : l;
		const name = join.kind === "right" ? rightName : leftName;
		return withWindowBounds(result, {
			start: name(bounds.start),
			end: name(bounds.end),
		});
	}
	switch (join.kind) {
		case "inner":
			return left.join(right, options);
		case "left":
			return left.leftJoin(right, options);
		case "right":
			return left.rightJoin(right, options);
		case "full":
			return left.fullJoin(right, options);
	}
}

function chainedJoinOptions(
	options: SqlQueryOptions["join"],
	index: number,
): NonNullable<SqlQueryOptions["join"]> {
	return {
		...(options?.parallelism !== undefined && {
			parallelism: options.parallelism,
		}),
		...(options?.uid !== undefined && { uid: `${options.uid}/${index + 1}` }),
	};
}

function planSqlJoins(
	query: ParsedSelectQuery,
	views: ReadonlyMap<string, TemporaryView>,
	options: SqlQueryOptions["join"],
): Table<Record<string, unknown>> {
	const first = query.join!;
	const joins = [first, ...(query.additionalJoins ?? [])];
	validateChainedViews(query, views, joins);
	const base = views.get(query.viewAlias)!;
	const previous = new Map([[query.viewAlias, base]]);
	let probeTime =
		base.eventTimeColumn && `${query.viewAlias}.${base.eventTimeColumn}`;
	let table: Table<Record<string, unknown>>;
	let bounds = new Map<string, WindowBounds>();
	let start = 0;
	if (first.source === "table") {
		const right = views.get(first.rightAlias)!;
		table = planSqlJoin(
			{ ...query, projections: [], columnReferences: [] },
			base,
			right,
			options,
		);
		previous.set(first.rightAlias, right);
		if (!first.temporal) probeTime = undefined;
		bounds = joinedAliasBounds(
			new Map(),
			query.viewAlias,
			windowBounds.get(base.table as object),
			"inner",
		);
		bounds = joinedAliasBounds(
			bounds,
			first.rightAlias,
			windowBounds.get(right.table as object),
			first.kind,
		);
		if (!windowBounds.has(table)) bounds.clear();
		start = 1;
	} else {
		table = qualifySqlSourceTable(
			base.table as Table<Record<string, unknown>>,
			query.viewAlias,
			base,
		);
		bounds = joinedAliasBounds(
			new Map(),
			query.viewAlias,
			windowBounds.get(base.table as object),
			"inner",
		);
		if (!windowBounds.has(table)) bounds.clear();
	}
	for (let index = start; index < joins.length; index += 1) {
		const join = joins[index]!;
		if (join.source === "unnest") {
			const priorBounds = [...bounds.values()][0];
			table = planSqlUnnest(table, previous, join);
			if (priorBounds) withWindowBounds(table, priorBounds);
			previous.set(join.rightAlias, views.get(join.rightAlias)!);
			continue;
		}
		const next = views.get(join.rightAlias)!;
		const leftBounds = [...bounds.values()].find(
			(candidate) =>
				join.leftKeys.includes(candidate.start) &&
				join.leftKeys.includes(candidate.end),
		);
		table = planChainedJoin(
			table,
			previous,
			next,
			join,
			chainedJoinOptions(options, index),
			probeTime,
			leftBounds,
		);
		if (!join.temporal) probeTime = undefined;
		bounds = windowBounds.has(table)
			? joinedAliasBounds(
					bounds,
					join.rightAlias,
					windowBounds.get(next.table as object),
					join.kind,
				)
			: new Map();
		previous.set(join.rightAlias, next);
	}
	const aliases = new Map<string, string>();
	for (const { column, position } of query.columnReferences) {
		const qualified = resolveChainedColumn(column, position, views);
		if (column !== qualified) aliases.set(column, qualified);
	}
	const exposedNames = (column: string) => [
		column,
		...[...aliases]
			.filter(([, qualified]) => qualified === column)
			.map(([name]) => name),
	];
	const selectedBounds = [...bounds.values()]
		.flatMap((candidate) =>
			exposedNames(candidate.start).flatMap((start) =>
				exposedNames(candidate.end).map((end) => ({
					...candidate,
					start,
					end,
				})),
			),
		)
		.find(
			(candidate) =>
				(!query.groupBy ||
					(query.groupBy.includes(candidate.start) &&
						query.groupBy.includes(candidate.end))) &&
				projectedWindowBounds(candidate, query.projections) !== undefined,
		);
	if (selectedBounds) withWindowBounds(table, selectedBounds);
	const nullable = windowBounds.get(table);
	if (nullable?.nullable) {
		const exposed = exposedNullableBounds(nullable, exposedNames).find(
			(candidate) =>
				projectedWindowBounds(candidate, query.projections) !== undefined,
		);
		if (exposed) withWindowBounds(table, exposed);
	}
	const inheritedMultisets = new Set<string>();
	for (const [alias, view] of previous)
		for (const column of view.multisetColumns ?? [])
			inheritedMultisets.add(`${alias}.${column}`);
	for (const [name, qualified] of aliases)
		if (inheritedMultisets.has(qualified)) inheritedMultisets.add(name);
	if (aliases.size)
		table = withWindowBounds(
			table.select((row) => {
				const result = { ...row };
				for (const [name, qualified] of aliases)
					putColumn(
						result,
						name,
						readChainedColumn(row, name, qualified, views),
					);
				return result;
			}),
			windowBounds.get(table),
		);
	return withSqlMultisetColumns(table, inheritedMultisets);
}

function exposedNullableBounds(
	bounds: WindowBounds,
	names: (column: string) => readonly string[],
): WindowBounds[] {
	const other = bounds.nullable!;
	return names(bounds.start).flatMap((start) =>
		names(bounds.end).flatMap((end) =>
			names(other.start).flatMap((otherStart) =>
				names(other.end).map((otherEnd) => ({
					start,
					end,
					nullable: { start: otherStart, end: otherEnd },
				})),
			),
		),
	);
}

function joinedAliasBounds(
	previous: Map<string, WindowBounds>,
	alias: string,
	bounds: WindowBounds | undefined,
	kind: TableJoinKind,
): Map<string, WindowBounds> {
	const result =
		kind === "right" || kind === "full"
			? new Map<string, WindowBounds>()
			: new Map(previous);
	if (bounds && (kind === "inner" || kind === "right"))
		result.set(alias, {
			start: `${alias}.${bounds.start}`,
			end: `${alias}.${bounds.end}`,
		});
	return result;
}

function validateChainedViews(
	query: ParsedSelectQuery,
	views: ReadonlyMap<string, TemporaryView>,
	joins: readonly ParsedSqlJoin[],
): void {
	for (const { column, position } of query.columnReferences)
		resolveChainedColumn(column, position, views);
	if (query.projections !== "*") return;
	const nullable = new Set<string>();
	const preceding = [joins[0]!.leftAlias];
	for (const join of joins) {
		if (join.kind === "left" || join.kind === "full")
			nullable.add(join.rightAlias);
		if (join.kind === "right" || join.kind === "full")
			for (const alias of preceding) nullable.add(alias);
		preceding.push(join.rightAlias);
	}
	for (const alias of nullable) {
		if (
			!views.get(alias)?.columns &&
			!joins.some(
				(join) => join.source === "unnest" && join.rightAlias === alias,
			)
		)
			throw new TableQueryError(
				"SELECT * requires columns for each nullable view",
			);
	}
}

function resolveChainedColumn(
	name: string,
	position: number | undefined,
	views: ReadonlyMap<string, TemporaryView>,
): string {
	for (const [alias, view] of views) {
		if (!name.startsWith(`${alias}.`)) continue;
		const column = name.slice(alias.length + 1);
		if (view.columns && !view.columns.has(column))
			throw new TableQueryError(`Unknown column ${name}`, position);
		return name;
	}
	const candidates: string[] = [];
	const unknown: string[] = [];
	for (const [alias, view] of views) {
		if (!view.columns) unknown.push(alias);
		else if (view.columns.has(name)) candidates.push(`${alias}.${name}`);
	}
	if (candidates.length > 1)
		throw new TableQueryError(`Ambiguous column ${name}`, position);
	if (candidates.length === 1) return candidates[0]!;
	if (unknown.length === 1) return `${unknown[0]}.${name}`;
	if (unknown.length > 1)
		throw new TableQueryError(`Qualify join column ${name}`, position);
	throw new TableQueryError(`Unknown column ${name}`, position);
}

function readChainedColumn(
	row: Readonly<Record<string, unknown>>,
	name: string,
	qualified: string,
	views: ReadonlyMap<string, TemporaryView>,
): unknown {
	if (!name.includes("."))
		for (const [alias, view] of views) {
			const candidate = `${alias}.${name}`;
			if (
				!view.columns &&
				candidate !== qualified &&
				Object.hasOwn(row, candidate)
			)
				throw new TableQueryError(`Ambiguous column ${name}`);
		}
	return readSqlColumn(row, qualified);
}

function prepareJoinedSubquery(
	subquery: ParsedSqlSubquery,
	views: ReadonlyMap<string, TemporaryView>,
	table: Table<Record<string, unknown>>,
): Table<Record<string, unknown>> {
	const aliases = new Map<string, string>();
	for (const column of subquery.innerColumns) {
		const resolved = resolveChainedColumn(column, undefined, views);
		if (column !== resolved) aliases.set(column, resolved);
	}
	if (!aliases.size) return table;
	return withWindowBounds(
		table.select((row) => {
			const result = { ...row };
			for (const [column, resolved] of aliases)
				putColumn(
					result,
					column,
					readChainedColumn(row, column, resolved, views),
				);
			return result;
		}),
		windowBounds.get(table),
	);
}

function planChainedJoin(
	left: Table<Record<string, unknown>>,
	previous: ReadonlyMap<string, TemporaryView>,
	right: TemporaryView,
	join: ParsedSqlTableJoin,
	options: NonNullable<SqlQueryOptions["join"]>,
	probeTime: string | undefined,
	leftBounds?: WindowBounds,
): Table<Record<string, unknown>> {
	if (join.temporal) validateTemporalProbeTime(join, probeTime);
	const select = (
		l: Record<string, unknown> | null,
		r: Record<string, unknown> | null,
	) => {
		const row: Record<string, unknown> = {};
		if (l) {
			for (const [key, value] of Object.entries(l)) putColumn(row, key, value);
		} else {
			for (const [alias, view] of previous)
				addJoinColumns(row, alias, null, view.columns);
		}
		addJoinColumns(row, join.rightAlias, r, right.columns);
		return row;
	};
	const joinOptions = {
		leftKey: (row: Record<string, unknown>) =>
			join.leftKeys.map((key) => readSqlColumn(row, key)) as TableJoinKey,
		rightKey: (row: Record<string, unknown>) =>
			join.rightKeys.map((key) => readSqlColumn(row, key)) as TableJoinKey,
		...(join.nullSafeKeys && { nullSafeKeys: join.nullSafeKeys }),
		select,
		...(join.condition && {
			matches: (l: Record<string, unknown>, r: Record<string, unknown>) =>
				join.condition!(select(l, r)),
		}),
		...options,
	};
	const r = right.table as Table<Record<string, unknown>>;
	if (join.temporal)
		return applySqlTemporalJoin(left, r, probeTime!, right, join, joinOptions);
	return applySqlJoin(left, r, join, joinOptions, true, leftBounds);
}

function qualifySqlSourceTable(
	table: Table<Record<string, unknown>>,
	alias: string,
	view: TemporaryView,
): Table<Record<string, unknown>> {
	const qualified = table.select((row) => {
		const result: Record<string, unknown> = {};
		addJoinColumns(result, alias, row, view.columns);
		return result;
	});
	const qualify = (column: string) => `${alias}.${column}`;
	const bounds = windowBounds.get(table);
	const time = view.eventTimeColumn ?? eventTimeColumns.get(table);
	const order = view.orderedColumn ?? orderedColumns.get(table);
	return withOrderedColumn(
		withEventTimeColumn(
			withWindowBounds(
				qualified,
				bounds && {
					...bounds,
					start: qualify(bounds.start),
					end: qualify(bounds.end),
					...(bounds.nullable && {
						nullable: {
							start: qualify(bounds.nullable.start),
							end: qualify(bounds.nullable.end),
						},
					}),
				},
			),
			time && qualify(time),
		),
		order && qualify(order),
	);
}

function planSqlUnnest(
	table: Table<Record<string, unknown>>,
	previous: ReadonlyMap<string, TemporaryView>,
	join: ParsedSqlUnnestJoin,
): Table<Record<string, unknown>> {
	const references = join.unnest.collectionReferences.map((reference) => ({
		...reference,
		resolved: resolveChainedColumn(
			reference.column,
			reference.position,
			previous,
		),
	}));
	const multiset =
		isSqlMultisetColumn(join.unnest.collectionColumn, previous) ||
		(join.unnest.collectionKind !== "map" &&
			Boolean(join.unnest.columnAliases) &&
			join.unnest.columnAliases!.length -
				(join.unnest.withOrdinality ? 1 : 0) ===
				1);
	const options = {
		...(join.unnest.columnAliases && {
			columnAliases: join.unnest.columnAliases,
		}),
		...(join.unnest.withOrdinality && { withOrdinality: true }),
		...(join.unnest.collectionKind === "map"
			? { multiset: false }
			: multiset
				? { multiset: true }
				: {}),
	};
	const expand = function* (input: Record<string, unknown>) {
		const expressionRow = { ...input };
		for (const { column, resolved } of references) {
			const value = readChainedColumn(input, column, resolved, previous);
			if (!Object.hasOwn(expressionRow, column))
				putColumn(expressionRow, column, value);
			if (!Object.hasOwn(expressionRow, resolved))
				putColumn(expressionRow, resolved, value);
		}
		const collection = join.unnest.collection(expressionRow);
		const merge = (child: Readonly<Record<string, unknown>>) => {
			const row = { ...input };
			for (const [column, value] of Object.entries(child))
				putColumn(row, `${join.rightAlias}.${column}`, value);
			return row;
		};
		let emitted = false;
		for (const child of sqlUnnestRows(collection, options)) {
			emitted = true;
			yield merge(child);
		}
		if (!emitted && join.kind === "left")
			yield merge(
				sqlUnnestNullRow(collection, {
					...options,
					...(!join.unnest.columnAliases &&
						join.unnest.defaultColumns && {
							columnAliases: join.unnest.defaultColumns,
						}),
				}),
			);
	};
	const result = table.isUpdating
		? Table.fromChangelogStream(
				table.environment,
				table
					.toChangelogStream()
					.flatMap<TableChange<Record<string, unknown>>>(function* (change) {
						const kind =
							change.kind === "update-before"
								? "delete"
								: change.kind === "update-after"
									? "insert"
									: change.kind;
						for (const row of expand(change.row)) yield { kind, row };
					}, "SQL UNNEST"),
			)
		: new Table(
				table.environment,
				table.toDataStream().flatMap(expand, "SQL UNNEST"),
			);
	return withOrderedColumn(
		withEventTimeColumn(
			withWindowBounds(result, windowBounds.get(table)),
			eventTimeColumns.get(table),
		),
		orderedColumns.get(table),
	);
}

function isSqlMultisetColumn(
	column: string | undefined,
	views: ReadonlyMap<string, TemporaryView>,
): boolean {
	if (!column) return false;
	for (const [alias, view] of views) {
		const local = column.startsWith(`${alias}.`)
			? column.slice(alias.length + 1)
			: column;
		if (view.multisetColumns?.has(local)) return true;
	}
	return false;
}

function resolveJoinColumn(
	name: string,
	position: number,
	join: ParsedSqlTableJoin,
	left: TemporaryView,
	right: TemporaryView,
): JoinColumn {
	for (const [side, alias, view] of [
		["left", join.leftAlias, left],
		["right", join.rightAlias, right],
	] as const) {
		if (name.startsWith(`${alias}.`)) {
			const column = name.slice(alias.length + 1);
			if (view.columns && !view.columns.has(column))
				throw new TableQueryError(`Unknown column ${name}`, position);
			return { side, column };
		}
	}
	if (!left.columns || !right.columns)
		throw new TableQueryError(`Qualify join column ${name}`, position);
	const inLeft = left.columns.has(name);
	const inRight = right.columns.has(name);
	if (inLeft === inRight) {
		throw new TableQueryError(
			inLeft ? `Ambiguous column ${name}` : `Unknown column ${name}`,
			position,
		);
	}
	return { side: inLeft ? "left" : "right", column: name };
}

function addJoinColumns(
	output: Record<string, unknown>,
	alias: string,
	row: Record<string, unknown> | null,
	columns: ReadonlySet<string> | undefined,
): void {
	if (row) assertTableRow(row);
	const names = new Set([...(columns ?? []), ...Object.keys(row ?? {})]);
	for (const name of names)
		putColumn(
			output,
			`${alias}.${name}`,
			row ? readSqlColumn(row, name) : null,
		);
}

function singleTableColumn(column: string, alias: string): string {
	return column.startsWith(`${alias}.`)
		? column.slice(alias.length + 1)
		: column;
}

/**
 * Finds the output column for an ORDER BY name that is not one, or adds the
 * source column to the query's hidden columns with `hideColumn`.
 */
function resolveOrderColumnName(
	column: string,
	query: ParsedSelectQuery,
	columns: readonly string[] | undefined,
	normalize: (column: string) => string,
	hideColumn: (key: string) => string,
): string {
	const source = normalize(column);
	if (columns?.includes(source)) return source;
	if (query.projections === "*") {
		const matches = columns?.filter((name) => name.endsWith(`.${source}`));
		if (matches?.length === 1) return matches[0]!;
		if (columns)
			throw new TableQueryError(
				`Unknown or ambiguous ORDER BY column ${column}`,
			);
		return source;
	}
	if (query.sourceLess)
		throw new TableQueryError(`Unknown ORDER BY column ${column}`);
	const projection = query.projections.find(
		(item) =>
			!("aggregate" in item) &&
			!item.expression &&
			!item.coalesce &&
			!item.star &&
			normalize(item.column) === source,
	);
	if (projection) return projection.alias;
	const grouped = query.groupBy?.find((key) => normalize(key) === source);
	const aggregate = query.having || query.projections.some(sqlHasAggregate);
	if (query.distinct || ((query.groupBy || aggregate) && !grouped))
		throw new TableQueryError(
			`ORDER BY column ${column} must be projected or grouped`,
		);
	return hideColumn(grouped ?? source);
}

function orderExpressionGroups(
	query: ParsedSelectQuery | undefined,
	columns: readonly string[] | undefined,
	inputs: readonly string[],
	normalize: (column: string) => string,
): readonly (readonly [string, string])[] | undefined {
	if (!columns) return undefined;
	const missing = inputs.some((name) => !columns.includes(name));
	if (missing) {
		if (!query || query.distinct || query.projections === "*") return undefined;
		const projections = query.projections;
		const usesAlias = inputs.some((name) => {
			const projection = projections.find(({ alias }) => alias === name);
			return (
				projection &&
				("aggregate" in projection ||
					projection.expression ||
					projection.coalesce ||
					normalize(projection.column) !== name)
			);
		});
		if (!usesAlias) return undefined;
	}
	const groups: [string, string][] = [];
	for (const name of inputs) {
		if (columns.includes(name)) continue;
		let key = !query?.distinct
			? query?.groupBy?.find((column) => normalize(column) === normalize(name))
			: undefined;
		if (
			key === undefined &&
			query &&
			!query.distinct &&
			!query.sourceLess &&
			!query.groupBy &&
			!query.having &&
			query.projections !== "*" &&
			!query.projections.some(sqlHasAggregate)
		)
			key = normalize(name);
		if (key === undefined) return undefined;
		groups.push([name, key]);
	}
	return groups;
}

function preservesSqlSourceOrder(query: ParsedSelectQuery): boolean {
	return (
		!query.join ||
		(query.join.source === "unnest" &&
			!query.additionalJoins?.some((join) => join.source !== "unnest"))
	);
}

function hasTemporalProbeTime(query: ParsedSelectQuery): boolean {
	if (!query.join) return false;
	const joins = [query.join, ...(query.additionalJoins ?? [])];
	return (
		joins.some((join) => join.source === "table" && join.temporal) &&
		joins.every((join) => join.source === "unnest" || join.temporal)
	);
}

function standaloneUnnestAlias(query: ParsedSelectQuery): string | undefined {
	return query.unnestSource &&
		query.join?.source === "unnest" &&
		!query.additionalJoins?.length
		? query.join.rightAlias
		: undefined;
}

function unqualifyUnnestColumns(
	row: Record<string, unknown>,
	alias: string,
	projected: ReadonlySet<string> = new Set(),
): Record<string, unknown> {
	const result: Record<string, unknown> = {};
	const prefix = `${alias}.`;
	for (const [column, value] of Object.entries(row)) {
		if (column.startsWith(prefix))
			putColumn(result, column.slice(prefix.length), value);
		else if (projected.has(column)) putColumn(result, column, value);
	}
	return result;
}

function validateSingleTableColumns(
	view: TemporaryView,
	query: ParsedSelectQuery,
): void {
	if (!view.columns || query.join) return;
	for (const { column, position } of query.columnReferences) {
		const local = singleTableColumn(column, query.viewAlias);
		if (!view.columns.has(column) && !view.columns.has(local))
			throw new TableQueryError(`Unknown column ${column}`, position);
	}
}

function qualifySingleRow(
	row: Record<string, unknown>,
	columns: readonly string[],
	alias: string,
): Record<string, unknown> {
	assertTableRow(row);
	const result = { ...row };
	for (const column of columns) {
		putColumn(
			result,
			column,
			readSqlColumn(row, singleTableColumn(column, alias)),
		);
	}
	return result;
}

function putColumn(
	row: Record<string, unknown>,
	name: string,
	value: unknown,
): void {
	Object.defineProperty(row, name, {
		value,
		enumerable: true,
		configurable: true,
		writable: true,
	});
}

/**
 * Converts the streams of one execution environment to tables, keeps a
 * catalog of temporary views, and plans SQL queries over them. Create one
 * with {@link TableEnvironment.create}.
 */
export class TableEnvironment {
	private readonly views = new Map<string, TemporaryView>();
	private readonly sqlScopes: Map<string, TemporaryView>[] = [];
	private readonly inlineViews = new WeakMap<SqlValues, TemporaryView>();
	private readonly derivedViews = new WeakMap<SqlDerived, TemporaryView>();
	private derivedDepth = 0;
	private singletonView: TemporaryView | undefined;

	private singleRowView(): TemporaryView {
		this.singletonView ??= {
			table: this.fromDataStream(this.executionEnvironment.fromElements({})),
			columns: new Set<string>(),
		};
		return this.singletonView;
	}

	private constructor(
		/** The execution environment whose streams this environment converts. */
		readonly executionEnvironment: StreamExecutionEnvironment,
	) {}

	/** Create a table environment for the streams of `executionEnvironment`. */
	static create(
		executionEnvironment: StreamExecutionEnvironment,
	): TableEnvironment {
		return new TableEnvironment(executionEnvironment);
	}

	/**
	 * Wrap a stream of object rows as a table.
	 *
	 * @throws Error if `stream` belongs to another execution environment.
	 */
	fromDataStream<Row extends object>(stream: DataStream<Row>): Table<Row> {
		if (stream.environment !== this.executionEnvironment) {
			throw new Error(
				"Table and DataStream must belong to the same execution environment",
			);
		}
		return new Table(this.executionEnvironment, stream);
	}

	/** Wrap a stream of row changes as an updating table. */
	fromChangelogStream<Row extends object>(
		stream: DataStream<TableChange<Row>>,
	): Table<Row> {
		return Table.fromChangelogStream(this.executionEnvironment, stream);
	}

	/**
	 * Return the table of the temporary view `name`. View names ignore case
	 * and surrounding whitespace. `Row` is not checked against the view.
	 *
	 * @throws TableQueryError if no view has that name.
	 * @throws TypeError if `name` is empty.
	 */
	from<Row extends object = Record<string, unknown>>(name: string): Table<Row> {
		const view = this.view(name);
		const table = view.table as Table<Row>;
		if ((view.eventTimeColumn || view.orderedColumn) && !table.isUpdating)
			return withOrderedColumn(
				withEventTimeColumn(
					table.select((row) => row),
					view.eventTimeColumn,
				),
				view.orderedColumn,
			);
		return table;
	}

	/**
	 * Register `source` as a temporary view that {@link TableEnvironment.from}
	 * and {@link TableEnvironment.sqlQuery} can name. View names ignore case
	 * and surrounding whitespace. With `options.columns`, a query that names
	 * any other column fails when it is planned.
	 *
	 * @throws Error if a view with that name exists, or `source` belongs to
	 * another execution environment.
	 * @throws TypeError if `name` is empty, or `options` or its columns are
	 * invalid.
	 */
	createTemporaryView<Row extends object>(
		name: string,
		source: DataStream<Row> | Table<Row>,
		options?: TemporaryViewOptions,
	): void {
		const normalizedName = normalizeViewName(name);
		if (this.views.has(normalizedName)) {
			throw new Error(`Temporary view ${name} is already registered`);
		}
		let columns = viewColumns(options);
		const declaredTypes = viewColumnTypes(options?.columnTypes, columns);
		const processingTimeColumn = options?.processingTimeColumn;
		const eventTimeColumn = options?.eventTimeColumn;
		const orderedColumn = options?.orderedColumn;
		const primaryKey = options?.primaryKey;
		if (
			primaryKey !== undefined &&
			(!Array.isArray(primaryKey) ||
				!primaryKey.length ||
				primaryKey.some(
					(key) =>
						typeof key !== "string" || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(key),
				) ||
				new Set(primaryKey).size !== primaryKey.length ||
				(columns !== undefined && primaryKey.some((key) => !columns!.has(key))))
		)
			throw new TypeError(
				"Primary key must contain distinct declared SQL columns",
			);
		if (
			orderedColumn !== undefined &&
			(typeof orderedColumn !== "string" ||
				!/^[A-Za-z_][A-Za-z0-9_]*$/.test(orderedColumn) ||
				(columns !== undefined &&
					!columns.has(orderedColumn) &&
					orderedColumn !== processingTimeColumn))
		)
			throw new TypeError("Ordered column must be a declared SQL identifier");
		if (eventTimeColumn !== undefined) {
			if (
				typeof eventTimeColumn !== "string" ||
				!/^[A-Za-z_][A-Za-z0-9_]*$/.test(eventTimeColumn)
			)
				throw new TypeError("Event time column must be an SQL identifier");
			if (columns && !columns.has(eventTimeColumn))
				throw new TypeError(
					"Event time column must be declared in the view columns",
				);
			if (eventTimeColumn === processingTimeColumn)
				throw new TypeError("Event and processing time columns must differ");
		}
		if (
			processingTimeColumn !== undefined &&
			(typeof processingTimeColumn !== "string" ||
				!/^[A-Za-z_][A-Za-z0-9_]*$/.test(processingTimeColumn))
		)
			throw new TypeError("Processing time column must be an SQL identifier");
		if (columns && processingTimeColumn !== undefined)
			columns = new Set([...columns, processingTimeColumn]);
		const table =
			source instanceof Table ? source : this.fromDataStream(source);
		if (table.environment !== this.executionEnvironment) {
			throw new Error(
				"Temporary views must belong to the same execution environment",
			);
		}
		const columnTypes = new Map([
			...[...(sqlColumnTypes.get(table) ?? [])].filter(
				([column]) => !columns || columns.has(column),
			),
			...declaredTypes,
		]);
		const inheritedTime = eventTimeColumns.get(table);
		const timeColumn =
			eventTimeColumn ??
			(inheritedTime && (!columns || columns.has(inheritedTime))
				? inheritedTime
				: undefined);
		const inheritedOrder = orderedColumns.get(table);
		const inheritedMultisets = sqlMultisetColumns.get(table);
		const orderColumn =
			orderedColumn ??
			(inheritedOrder && (!columns || columns.has(inheritedOrder))
				? inheritedOrder
				: undefined);
		if (processingTimeColumn === undefined) {
			this.views.set(normalizedName, {
				table,
				columns,
				...(columnTypes.size && { columnTypes }),
				...(primaryKey && { primaryKey: [...primaryKey] }),
				...(inheritedMultisets && { multisetColumns: inheritedMultisets }),
				...(timeColumn && { eventTimeColumn: timeColumn }),
				...(orderColumn && { orderedColumn: orderColumn }),
			});
			return;
		}
		const exposed = table.isUpdating
			? Table.fromChangelogStream(
					this.executionEnvironment,
					materializeProcessingTime(
						normalizeProcessingChanges(
							(
								table.toChangelogStream() as DataStream<
									TableChange<Record<string, unknown>>
								>
							).mapSync((change) => ({ change, timestamp: Date.now() })),
						),
						processingTimeColumn,
					).mapSync((event) => event.change),
				)
			: table.select((row) =>
					processingTimeRow(
						row as Record<string, unknown>,
						processingTimeColumn,
						Date.now(),
					),
				);
		withSqlMultisetColumns(exposed, inheritedMultisets);
		inheritUnsafeTemporalFilter(exposed, table);
		this.views.set(normalizedName, {
			table: exposed,
			columns,
			...(columnTypes.size && { columnTypes }),
			...(primaryKey && { primaryKey: [...primaryKey] }),
			...(inheritedMultisets && { multisetColumns: inheritedMultisets }),
			processingTimeColumn,
			processingTimeSource: table,
			...(timeColumn && { eventTimeColumn: timeColumn }),
			...(orderColumn && { orderedColumn: orderColumn }),
		});
	}

	/**
	 * Remove the temporary view `name`, and return whether one was removed.
	 *
	 * @throws TypeError if `name` is empty.
	 */
	dropTemporaryView(name: string): boolean {
		return this.views.delete(normalizeViewName(name));
	}

	/**
	 * Plan a SQL query over views, derived tables, or inline values.
	 * The query selects `*` or named columns with optional aliases,
	 * and may use `WHERE`, `GROUP BY`, `HAVING`, and aggregate functions. A column that
	 * a row lacks reads as SQL NULL. Aggregated tables expose a changelog.
	 *
	 * @throws TableQueryError if the query is empty or invalid, names an
	 * unknown view, or names a column outside the view's declared columns.
	 */
	sqlQuery(
		statement: string,
		options: SqlQueryOptions = {},
	): Table<Record<string, unknown>> {
		const { table, columnTypes } = this.planSqlExpression(
			parseSetExpression(statement, this.sqlGroupingResolver),
			options,
		);
		if (columnTypes?.size) sqlColumnTypes.set(table, columnTypes);
		return table;
	}

	private readonly sqlGroupingResolver: SqlGroupingSourceResolver = (
		source,
		scopes,
	) => {
		const resolve = (index: number): ReturnType<SqlGroupingSourceResolver> => {
			if (index < scopes.length)
				return this.withSqlCtes(scopes[index], () => resolve(index + 1));
			const views = new Map<string, TemporaryView>();
			if (!source.unnestSource)
				views.set(
					source.viewAlias,
					this.view(source.viewName, undefined, source.derived),
				);
			for (const join of source.join
				? [source.join, ...(source.additionalJoins ?? [])]
				: []) {
				if (join.source === "table")
					views.set(
						join.rightAlias,
						this.view(join.viewName, undefined, join.derived),
					);
				else {
					const columns =
						join.unnest.columnAliases ?? join.unnest.defaultColumns;
					views.set(join.rightAlias, {
						table: undefined,
						columns: columns && new Set(columns),
					});
				}
			}
			const cache = new Map<string, string>();
			return (column, position) => {
				let resolved = cache.get(column);
				if (resolved === undefined) {
					resolved = resolveChainedColumn(column, position, views);
					cache.set(column, resolved);
				}
				return resolved;
			};
		};
		return resolve(0);
	};

	private planSqlExpression(
		expression: SqlSetExpression,
		options: SqlQueryOptions,
	): PlannedSqlTable {
		if (expression.kind === "with")
			return this.withSqlCtes(expression.definitions, () =>
				this.planSqlExpression(expression.input, options),
			);
		if (expression.kind === "order") {
			const { order, ...inputOptions } = options;
			return this.planOrderedSqlExpression(
				expression.input,
				expression.spec,
				{ ...inputOptions, ...order?.input },
				order,
			);
		}
		if (expression.kind !== "select") {
			if (Object.keys(options).some((key) => key !== "set"))
				throw new TableQueryError(
					"Configure set operands through set.left and set.right",
				);
			const { left, right, ...settings } = options.set ?? {};
			const l = this.planSqlExpression(expression.left, left ?? {});
			const r = this.planSqlExpression(expression.right, right ?? {});
			if (!l.columns || !r.columns)
				throw new TableQueryError(
					"Set operations with SELECT * require declared view columns",
				);
			if (l.columns.length !== r.columns.length)
				throw new TableQueryError(
					"Set operation operands must have the same number of columns",
				);
			const align = (
				table: Table<Record<string, unknown>>,
				columns: readonly string[],
			) =>
				table.select((row) => {
					const result: Record<string, unknown> = {};
					for (const [index, column] of columns.entries())
						putColumn(result, l.columns![index]!, readSqlColumn(row, column));
					return result;
				});
			const a = align(l.table, l.columns);
			const b = align(r.table, r.columns);
			const table =
				expression.kind === "union"
					? expression.all
						? a.unionAll(b, settings)
						: a.union(b, settings)
					: expression.kind === "intersect"
						? expression.all
							? a.intersectAll(b, settings)
							: a.intersect(b, settings)
						: expression.all
							? a.minusAll(b, settings)
							: a.minus(b, settings);
			const columnTypes = new Map<string, SqlNumericType>();
			for (const [index, column] of l.columns.entries()) {
				const type = widerSqlNumericType(
					l.columnTypes?.get(column),
					r.columnTypes?.get(r.columns[index]!),
				);
				if (type) columnTypes.set(column, type);
			}
			return { table, columns: l.columns, columnTypes };
		}
		if (options.set)
			throw new TableQueryError("Set options require a set operation");
		if (options.order)
			throw new TableQueryError(
				"Order options require ORDER BY or a row limit",
			);
		const query = expression.query;
		if (options.distinct && !query.distinct)
			throw new TableQueryError("Distinct options require SELECT DISTINCT");
		if (options.rank && !query.rank && !query.rankings)
			throw new TableQueryError("Rank options require a ranking query");
		if (options.over && !query.over)
			throw new TableQueryError("OVER options require an OVER expression");
		if (
			options.subquery &&
			!query.subqueries &&
			!query.having?.subqueries &&
			!query.projectionSubqueries
		)
			throw new TableQueryError(
				"Subquery options require a subquery predicate",
			);
		const table = this.planSqlQuery(query, options);
		const primaryKey = this.sqlPrimaryKey(query);
		const result = this.carrySqlOrder(
			query,
			this.carrySqlEventTime(
				query,
				query.distinct ? table.distinct(options.distinct) : table,
			),
		);
		if (hasUnsafeSqlTemporalFilter(query, this.queryView(query)))
			withUnsafeTemporalFilter(result);
		else if (query.predicate && primaryKey)
			unsafeTemporalFilters.delete(result);
		return {
			table: result,
			columns: this.queryOutputColumns(query),
			columnTypes: this.sqlOutputColumnTypes(query),
			...(primaryKey && { primaryKey }),
		};
	}

	private sqlPrimaryKey(
		query: ParsedSelectQuery,
	): readonly string[] | undefined {
		if (
			query.sourceLess ||
			query.unnestSource ||
			query.join ||
			query.window ||
			query.groupBy ||
			query.having ||
			query.distinct ||
			query.rank ||
			query.rankings ||
			query.qualify ||
			query.over ||
			query.subqueries ||
			query.projectionSubqueries ||
			(query.projections !== "*" && query.projections.some(sqlHasAggregate))
		)
			return undefined;
		const key = this.queryView(query).primaryKey;
		if (!key || query.projections === "*") return key;
		const projections = query.projections;
		const aliases = key.map(
			(column) =>
				projections.find(
					(item) =>
						!("aggregate" in item) &&
						!item.star &&
						!item.expression &&
						!item.coalesce &&
						singleTableColumn(item.column, query.viewAlias) === column,
				)?.alias,
		);
		return aliases.every((alias): alias is string => alias !== undefined)
			? aliases
			: undefined;
	}

	private withSqlCtes<T>(
		definitions: readonly SqlCommonTableExpression[] | undefined,
		plan: () => T,
	): T {
		if (!definitions?.length) return plan();
		const scope = new Map<string, TemporaryView>();
		this.sqlScopes.push(scope);
		try {
			for (const { name, derived } of definitions)
				scope.set(normalizeViewName(name), this.derivedView(derived));
			return plan();
		} finally {
			this.sqlScopes.pop();
		}
	}

	private carrySqlEventTime(
		query: ParsedSelectQuery,
		table: Table<Record<string, unknown>>,
	): Table<Record<string, unknown>> {
		if (
			(table.isUpdating && (query.subqueries || query.projectionSubqueries)) ||
			query.sourceLess ||
			(!preservesSqlSourceOrder(query) && !hasTemporalProbeTime(query)) ||
			query.window ||
			query.groupBy ||
			query.having ||
			query.distinct ||
			query.rank ||
			query.rankings ||
			query.qualify ||
			(query.projections !== "*" && query.projections.some(sqlHasAggregate))
		)
			return table;
		const view = this.queryView(query);
		const time = view.eventTimeColumn;
		if (!time) return table;
		if (
			query.over?.some(
				(projection) =>
					("navigation" in projection && projection.navigation.distance > 0) ||
					projection.window.orderBy.descending ||
					singleTableColumn(
						projection.window.orderBy.column,
						query.viewAlias,
					) !== time,
			)
		)
			return table;
		const projection =
			query.projections === "*"
				? undefined
				: query.projections.find(
						(item) =>
							!("aggregate" in item) &&
							(item.star ||
								(!item.expression &&
									!item.coalesce &&
									singleTableColumn(item.column, query.viewAlias) === time)),
					);
		const column =
			query.projections === "*" ||
			(projection && "star" in projection && projection.star)
				? query.join
					? `${query.viewAlias}.${time}`
					: time
				: projection?.alias;
		if (!column) return table;
		// A view can share its underlying table with another declaration.
		const result = table === view.table ? table.select((row) => row) : table;
		eventTimeColumns.set(result, column);
		return result;
	}

	private carrySqlOrder(
		query: ParsedSelectQuery,
		table: Table<Record<string, unknown>>,
	): Table<Record<string, unknown>> {
		if (
			table.isUpdating ||
			query.sourceLess ||
			!preservesSqlSourceOrder(query) ||
			query.window ||
			query.groupBy ||
			query.having ||
			query.distinct ||
			query.rank ||
			query.rankings ||
			query.qualify ||
			query.over ||
			(query.projections !== "*" && query.projections.some(sqlHasAggregate))
		)
			return table;
		const view = this.queryView(query);
		const source = view.orderedColumn;
		if (!source) return table;
		const projection =
			query.projections === "*"
				? undefined
				: query.projections.find(
						(item) =>
							!("aggregate" in item) &&
							(item.star ||
								(!item.expression &&
									!item.coalesce &&
									singleTableColumn(item.column, query.viewAlias) === source)),
					);
		const column =
			query.projections === "*" ||
			(projection && "star" in projection && projection.star)
				? query.join
					? `${query.viewAlias}.${source}`
					: source
				: projection?.alias;
		if (!column) return table;
		return withOrderedColumn(
			table === view.table ? table.select((row) => row) : table,
			column,
		);
	}

	private resolveSqlOrder(
		input: SqlSetExpression,
		columns: readonly string[] | undefined,
		spec: SqlOrderSpec,
	) {
		let expression = input;
		const query = input.kind === "select" ? input.query : undefined;
		const hidden: (SqlColumnProjection | SqlAggregateProjection)[] = [];
		const references: string[] = [];
		const computed: {
			alias: string;
			projection: SqlColumnProjection;
			columns: readonly string[];
			bindings: Map<string, string>;
			numericTypes: SqlColumnTypes | undefined;
		}[] = [];
		const hiddenGroups = new Map<string, string>();
		let joinedColumn: ReturnType<SqlGroupingSourceResolver> | undefined;
		const normalize = (column: string) => {
			if (!query) return column;
			if (!query.join) return singleTableColumn(column, query.viewAlias);
			joinedColumn ??= this.sqlGroupingResolver(query, []);
			try {
				return joinedColumn(column);
			} catch (error) {
				if (error instanceof TableQueryError) return column;
				throw error;
			}
		};
		const hiddenAlias = (definition: string) => {
			let alias = `__order_by_${createHash("sha256").update(definition).digest("hex").slice(0, 16)}`;
			while (
				columns?.includes(alias) ||
				hidden.some((item) => item.alias === alias) ||
				computed.some((item) => item.alias === alias)
			)
				alias += "_";
			return alias;
		};
		const orderBy = spec.orderBy.map((order) => {
			let column = order.column;
			if (typeof column === "object") {
				const {
					projection,
					references: inputs,
					definition,
					numericTypes,
				} = column;
				const alias = hiddenAlias(definition);
				const groupInputs = orderExpressionGroups(
					query,
					columns,
					inputs,
					normalize,
				);
				const canCompute =
					!sqlHasAggregate(projection) &&
					(query?.projections === "*" || groupInputs !== undefined);
				if (canCompute && !("aggregate" in projection)) {
					const bindings = new Map<string, string>();
					computed.push({
						alias,
						projection,
						columns: inputs,
						bindings,
						numericTypes,
					});
					for (const [name, key] of groupInputs ?? []) {
						let hiddenName = hiddenGroups.get(key);
						if (!hiddenName) {
							hiddenName = hiddenAlias(JSON.stringify(["group", key]));
							hiddenGroups.set(key, hiddenName);
							hidden.push({ column: key, alias: hiddenName });
							references.push(key);
						}
						bindings.set(name, hiddenName);
					}
				} else {
					if (
						!query ||
						query.projections === "*" ||
						query.distinct ||
						query.sourceLess
					)
						throw new TableQueryError(
							"ORDER BY expression must use projected columns",
						);
					hidden.push({ ...projection, alias });
					references.push(...inputs);
				}
				column = alias;
			} else if (typeof column === "number") {
				if (!columns || column > columns.length)
					throw new TableQueryError(
						`ORDER BY position ${column} is out of range`,
					);
				column = columns[column - 1]!;
			} else if (!columns?.includes(column) && query) {
				column = resolveOrderColumnName(
					column,
					query,
					columns,
					normalize,
					(key) => {
						const alias = hiddenAlias(key);
						hidden.push({ column: key, alias });
						references.push(key);
						return alias;
					},
				);
			} else if (!columns && query?.projections === "*")
				column = normalize(column);
			if (typeof column !== "string")
				throw new TableQueryError("Expected an ORDER BY column");
			return { ...order, column };
		});
		if (hidden.length && query && query.projections !== "*") {
			const orderedQuery: ParsedSelectQuery = {
				...query,
				projections: [...query.projections, ...hidden],
				columnReferences: [
					...query.columnReferences,
					...references.map((column) => ({ column, position: 0 })),
				],
			};
			validateSqlGrouping(orderedQuery);
			expression = { kind: "select", query: orderedQuery };
		}
		return { expression, orderBy, computed, hidden };
	}

	private planOrderedSqlExpression(
		input: SqlSetExpression,
		spec: SqlOrderSpec,
		options: SqlQueryOptions,
		orderOptions: SqlQueryOptions["order"],
	): PlannedSqlTable {
		const preplanned =
			input.kind === "select"
				? undefined
				: this.planSqlExpression(input, options);
		const columns =
			input.kind === "select"
				? this.queryOutputColumns(input.query)
				: preplanned?.columns;
		const { expression, orderBy, computed, hidden } = this.resolveSqlOrder(
			input,
			columns,
			spec,
		);
		const planned = preplanned ?? this.planSqlExpression(expression, options);
		if (input.kind !== "select" && spec.orderBy.length) {
			for (const { column } of orderBy)
				if (
					!planned.columns?.includes(column) &&
					!computed.some(({ alias }) => alias === column)
				)
					throw new TableQueryError(`Unknown ORDER BY column ${column}`);
		}
		if (
			orderOptions?.parallelism !== undefined &&
			orderOptions.parallelism !== 1
		)
			throw new RangeError("Global ordering requires parallelism 1");
		const settings = {
			...(orderOptions?.uid === undefined ? {} : { uid: orderOptions.uid }),
			...(orderOptions?.parallelism === undefined
				? {}
				: { parallelism: orderOptions.parallelism }),
		};
		let inputTable = planned.table;
		if (computed.length) {
			const local = (name: string) =>
				input.kind === "select" && !input.query.join
					? singleTableColumn(name, input.query.viewAlias)
					: name;
			// These expressions read output columns, which can hide source columns.
			const { columnTypes } = planned;
			for (const { columns: inputs, bindings, numericTypes } of computed)
				for (const name of inputs)
					numericTypes?.set(
						name,
						columnTypes?.get(bindings.get(name) ?? name) ??
							columnTypes?.get(local(name)),
					);
			inputTable = inputTable.select((row) => {
				const result = { ...row };
				for (const {
					alias,
					projection,
					columns: inputs,
					bindings,
				} of computed) {
					if (Object.hasOwn(row, alias))
						throw new TableQueryError(`Duplicate ORDER BY column ${alias}`);
					const values = { ...row };
					for (const name of inputs) {
						const localName = local(name);
						const binding = bindings.get(name);
						const value = binding
							? readSqlColumn(row, binding)
							: Object.hasOwn(row, name)
								? readSqlColumn(row, name)
								: readSqlColumn(row, localName);
						if (!Object.hasOwn(values, name)) values[name] = value;
						if (input.kind === "select" && !input.query.join) {
							const grouped = input.query.groupBy?.find(
								(key) =>
									singleTableColumn(key, input.query.viewAlias) === localName,
							);
							if (grouped && !Object.hasOwn(values, grouped))
								values[grouped] = value;
						}
					}
					putColumn(result, alias, readSqlProjection(values, projection));
				}
				return result;
			});
		}
		const eventTimeOrder =
			!inputTable.isUpdating &&
			orderBy[0] !== undefined &&
			!orderBy[0].descending &&
			(this.isEventTimeOrder(expression, orderBy[0].column) ||
				(input.kind === "with" &&
					eventTimeColumns.get(planned.table) === orderBy[0].column));
		const ordered = orderTable(
			inputTable.toChangelogStream(),
			orderBy,
			spec.offset,
			spec.fetch,
			inputTable.isUpdating,
			eventTimeOrder,
			settings,
		);
		let table =
			ordered.kind === "rows"
				? new Table(this.executionEnvironment, ordered.stream)
				: Table.fromChangelogStream(this.executionEnvironment, ordered.stream);
		if ((hidden.length || computed.length) && columns) {
			table = table.select((row) => {
				const result: Record<string, unknown> = {};
				for (const column of columns)
					putColumn(result, column, readSqlColumn(row, column));
				return result;
			});
		} else if (computed.length) {
			table = table.select((row) => {
				const result = { ...row };
				for (const { alias } of computed) delete result[alias];
				return result;
			});
		}
		const timeColumn = eventTimeColumns.get(planned.table);
		if (timeColumn && (!columns || columns.includes(timeColumn)))
			eventTimeColumns.set(table, timeColumn);
		inheritUnsafeTemporalFilter(table, planned.table);
		const primaryKey =
			spec.fetch === undefined && spec.offset === 0
				? input.kind === "select"
					? this.sqlPrimaryKey(input.query)
					: planned.primaryKey
				: undefined;
		return {
			table,
			columns: columns ?? planned.columns,
			...(planned.columnTypes && { columnTypes: planned.columnTypes }),
			...(primaryKey && { primaryKey }),
		};
	}

	private isEventTimeOrder(
		expression: SqlSetExpression,
		column: string,
	): boolean {
		if (expression.kind !== "select") return false;
		const query = expression.query;
		if (
			query.sourceLess ||
			(query.join && !hasTemporalProbeTime(query)) ||
			query.window ||
			query.groupBy ||
			query.having ||
			query.distinct ||
			query.rank ||
			query.rankings ||
			query.qualify ||
			(query.projections !== "*" && query.projections.some(sqlHasAggregate))
		)
			return false;
		const time = this.queryView(query).eventTimeColumn;
		if (!time) return false;
		const projection =
			query.projections === "*"
				? undefined
				: query.projections.find((item) => item.alias === column);
		if (
			projection &&
			("aggregate" in projection ||
				projection.expression ||
				projection.coalesce ||
				projection.star)
		)
			return false;
		const source =
			projection && "column" in projection ? projection.column : column;
		return singleTableColumn(source, query.viewAlias) === time;
	}

	private queryOutputColumns(
		query: ParsedSelectQuery,
	): readonly string[] | undefined {
		if (query.sourceLess) {
			return query.projections === "*"
				? []
				: query.projections.map(({ alias }) => alias);
		}
		if (
			query.projections !== "*" &&
			!query.projections.some((item) => "star" in item)
		)
			return query.projections.map(({ alias }) => alias);
		const columns: string[] = [];
		const unnestAlias = standaloneUnnestAlias(query);
		const root = this.queryView(query);
		if (!root.columns) return undefined;
		for (const column of root.columns)
			columns.push(query.join ? `${query.viewAlias}.${column}` : column);
		if (query.join) {
			for (const join of [query.join, ...(query.additionalJoins ?? [])]) {
				if (join.source === "unnest") {
					const declared =
						join.unnest.columnAliases ?? join.unnest.defaultColumns;
					if (!declared) return undefined;
					for (const column of declared)
						columns.push(unnestAlias ? column : `${join.rightAlias}.${column}`);
					continue;
				}
				const view = this.view(join.viewName, undefined, join.derived);
				if (!view.columns) return undefined;
				for (const column of view.columns)
					columns.push(`${join.rightAlias}.${column}`);
			}
		}
		if (query.window)
			for (const column of ["window_start", "window_end", "window_time"])
				if (!columns.includes(column)) columns.push(column);
		return query.projections === "*"
			? columns
			: query.projections.flatMap((item) =>
					"star" in item ? columns : [item.alias],
				);
	}

	private planSqlQuery(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		viewOverride?: TemporaryView,
		drainWindowOnEnd = false,
	): Table<Record<string, unknown>> {
		const view = viewOverride ?? this.queryView(query);
		this.bindSqlColumnTypes(query, view);
		if (query.rank) return this.planRankQuery(query, options, view);
		if (query.rankings || query.qualify)
			return this.planWindows(query, options, view);
		validateSqlOperatorOptions(query, options);
		if (query.window)
			return this.planWindowInputQuery(query, options, view, drainWindowOnEnd);
		validateSingleTableColumns(view, query);
		const isAggregate = Boolean(
			query.groupBy ||
				query.having ||
				(query.projections !== "*" && query.projections.some(sqlHasAggregate)),
		);
		if (options.aggregate && !isAggregate) {
			throw new TableQueryError(
				"Aggregate options require a grouped or aggregate query",
			);
		}
		let table = this.planSqlInput(query, options, view);
		const inputMultisets =
			sqlMultisetColumns.get(table) ?? view.multisetColumns;
		let predicate = query.predicate;
		const qualifiedColumns: string[] = [];
		if (!query.join) {
			const columns = query.columnReferences
				.map(({ column }) => column)
				.filter(
					(column) =>
						singleTableColumn(column, query.viewAlias) !== column &&
						!view.columns?.has(column),
				);
			if (columns.length) {
				qualifiedColumns.push(...columns);
				const qualify = (row: Record<string, unknown>) =>
					qualifySingleRow(row, columns, query.viewAlias);
				if (query.projections === "*" && !isAggregate) {
					const original = predicate;
					if (original) predicate = (row) => original(qualify(row));
				} else
					table = withWindowBounds(
						table.select(qualify),
						windowBounds.get(table),
					);
			}
		}
		table = this.applySqlPredicate(table, query, options, predicate);
		table = this.planProjectionSubqueries(
			table,
			query,
			options.subquery,
			"input",
		);
		if (query.over)
			table = this.planOver(table, query, options, view, query.over);
		if (isAggregate) return this.planSqlAggregation(table, query, options);
		table = this.planProjectionSubqueries(
			table,
			query,
			options.subquery,
			"result",
		);
		if (query.projections === "*") {
			const unnestAlias = standaloneUnnestAlias(query);
			if (unnestAlias)
				return table.select((row) => unqualifyUnnestColumns(row, unnestAlias));
			if (query.join) {
				const aliases = [
					query.viewAlias,
					query.join.rightAlias,
					...(query.additionalJoins ?? []).map((join) => join.rightAlias),
				];
				if (
					query.columnReferences.some(
						({ column }) =>
							!aliases.some((alias) => column.startsWith(`${alias}.`)),
					)
				) {
					return withSqlMultisetColumns(
						table.select((row) => {
							const result: Record<string, unknown> = {};
							for (const [key, value] of Object.entries(row))
								if (aliases.some((alias) => key.startsWith(`${alias}.`)))
									putColumn(result, key, value);
							return result;
						}),
						inputMultisets,
					);
				}
			}
			return withSqlMultisetColumns(table, inputMultisets);
		}
		const projections = query.projections;
		const unnestAlias = standaloneUnnestAlias(query);
		const hasStar = projections.some((projection) => "star" in projection);
		const projectedAliases = new Set(
			projections
				.filter((projection) => !("star" in projection))
				.map(({ alias }) => alias),
		);
		const result = table.select((row) => {
			const projected = projectColumns(
				row,
				projections as readonly SqlColumnProjection[],
				[
					...(query.over?.map(({ column }) => column) ?? []),
					...qualifiedColumns,
					...(query.projectionSubqueries?.flatMap(({ resultColumn }) =>
						resultColumn ? [resultColumn] : [],
					) ?? []),
				],
			);
			return unnestAlias && hasStar
				? unqualifyUnnestColumns(projected, unnestAlias, projectedAliases)
				: projected;
		});
		return withSqlMultisetColumns(
			withWindowBounds(
				result,
				projectedWindowBounds(
					windowBounds.get(table),
					projections,
					query.viewAlias,
				),
			),
			projectedSqlMultisets(inputMultisets, projections, query.viewAlias),
		);
	}

	/** Gives a query's expressions the declared types of its source columns. */
	private bindSqlColumnTypes(
		query: ParsedSelectQuery,
		root: TemporaryView,
	): void {
		const types = query.numericTypes;
		if (!types) return;
		const views = this.sqlJoinViews(query, root);
		for (const [alias, view] of views)
			for (const [column, type] of view.columnTypes ?? []) {
				types.set(`${alias}.${column}`, type);
				if (view === root) types.set(`${query.viewName}.${column}`, type);
				const ambiguous = [...views.values()].some(
					(other) =>
						other !== view &&
						(other.columns?.has(column) || other.columnTypes?.has(column)),
				);
				if (!ambiguous) types.set(column, type);
			}
	}

	private sqlOutputColumnTypes(
		query: ParsedSelectQuery,
	): ReadonlyMap<string, SqlNumericType> {
		const result = new Map<string, SqlNumericType>();
		for (const projection of query.projections === "*"
			? [undefined]
			: query.projections) {
			if (!projection || "star" in projection) {
				for (const [alias, view] of this.sqlJoinViews(
					query,
					this.queryView(query),
				))
					for (const [column, type] of view.columnTypes ?? [])
						result.set(query.join ? `${alias}.${column}` : column, type);
				continue;
			}
			const type = sqlProjectionNumericType(projection, query.numericTypes);
			if (type) result.set(projection.alias, type);
		}
		return result;
	}

	private planSqlAggregation(
		table: Table<Record<string, unknown>>,
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
	): Table<Record<string, unknown>> {
		validateSqlGroupingDeterminism(query.groupingSets, table.isUpdating);
		const groupBy = query.groupBy ?? [];
		const projections = query.projections;
		if (projections === "*")
			throw new TableQueryError("SELECT * cannot be used with GROUP BY");
		const { aggregates: parsed, columns } = sqlAggregationColumns(
			projections,
			groupBy,
			query.having?.aggregates ?? [],
		);
		const aggregates = tableAggregateProjections(parsed, query.numericTypes);
		const { uid, parallelism } = options.aggregate ?? {};
		const aggregation = {
			groupBy,
			aggregates,
			...(uid !== undefined && { uid }),
			...(parallelism !== undefined && { parallelism }),
		};
		let result: Table<Record<string, unknown>> = query.groupingSets
			? Table.fromChangelogStream(
					this.executionEnvironment,
					aggregateTable(
						table.toChangelogStream(),
						aggregation,
						query.groupingSets,
						table.isUpdating,
					),
				)
			: table.aggregate(aggregation);
		withWindowBounds(
			result,
			groupedWindowBounds(windowBounds.get(table), groupBy, query.viewAlias),
		);
		result = this.applyHaving(result, query, options);
		result = this.planProjectionSubqueries(
			result,
			query,
			options.subquery,
			"result",
		);
		const output = withWindowBounds(
			result.select((row) => projectColumns(row, columns)),
			projectedWindowBounds(windowBounds.get(result), columns),
		);
		const multisets = new Set(
			projections.flatMap((projection) =>
				"aggregate" in projection && projection.aggregate === "collect"
					? [projection.alias]
					: [],
			),
		);
		return withSqlMultisetColumns(output, multisets);
	}

	private planSqlInput(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		view: TemporaryView,
	): Table<Record<string, unknown>> {
		if (
			query.join &&
			(query.additionalJoins || query.join.source === "unnest")
		) {
			return planSqlJoins(query, this.sqlJoinViews(query, view), options.join);
		}
		if (query.join?.source === "table") {
			return planSqlJoin(
				query,
				view,
				this.view(query.join.viewName, undefined, query.join.derived),
				options.join,
			);
		}
		return view.table as Table<Record<string, unknown>>;
	}

	private sqlJoinViews(
		query: ParsedSelectQuery,
		view: TemporaryView,
	): Map<string, TemporaryView> {
		const views = new Map<string, TemporaryView>([[query.viewAlias, view]]);
		for (const join of query.join
			? [query.join, ...(query.additionalJoins ?? [])]
			: []) {
			if (join.source === "table") {
				views.set(
					join.rightAlias,
					this.view(join.viewName, undefined, join.derived),
				);
				continue;
			}
			const columns = join.unnest.columnAliases ?? join.unnest.defaultColumns;
			views.set(join.rightAlias, {
				table: undefined,
				columns: columns && new Set(columns),
			});
		}
		return views;
	}

	private applySqlPredicate(
		table: Table<Record<string, unknown>>,
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		predicate: ParsedSelectQuery["predicate"],
	): Table<Record<string, unknown>> {
		if (query.subqueries)
			return this.planSubqueries(table, query, options.subquery, predicate!);
		return predicate ? table.where(predicate) : table;
	}

	private planOver(
		table: Table<Record<string, unknown>>,
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		view: TemporaryView,
		over: NonNullable<ParsedSelectQuery["over"]>,
	): Table<Record<string, unknown>> {
		if (table.isUpdating)
			throw new TableQueryError("OVER requires append-only input");
		const windows = new Map<string, typeof over>();
		for (const projection of over) {
			const key = JSON.stringify(projection.window);
			windows.set(key, [...(windows.get(key) ?? []), projection]);
		}
		const needsFuture = over.some(
			(projection) =>
				"navigation" in projection && projection.navigation.distance > 0,
		);
		for (const [index, projections] of [...windows.values()].entries()) {
			const order = projections[0]!.window.orderBy.column;
			const column = singleTableColumn(order, query.viewAlias);
			const mode =
				!preservesSqlSourceOrder(query) || needsFuture
					? "bounded"
					: column === view.eventTimeColumn
						? "event"
						: column === view.processingTimeColumn
							? "processing"
							: column === view.orderedColumn &&
									!projections[0]!.window.orderBy.descending &&
									!projections[0]!.window.thenBy &&
									over.every(
										({ window }) =>
											window.orderBy.column === order &&
											JSON.stringify(window.partitionBy) ===
												JSON.stringify(projections[0]!.window.partitionBy),
									)
								? "ordered"
								: "bounded";
			const aggregates = projections.filter(
				(p): p is SqlOverAggregate => "aggregate" in p,
			);
			const navigation = projections.filter(
				(p): p is SqlOverNavigation => "navigation" in p,
			);
			for (const { column, navigation: item } of navigation)
				query.numericTypes?.set(column, item.numericType());
			const uid = options.over?.uid;
			const base =
				uid === undefined
					? undefined
					: over.length === 1
						? uid
						: `${uid}/${index}`;
			const parallelism = options.over?.parallelism;
			for (const kind of ["navigation", "aggregate"] as const) {
				if (kind === "navigation" ? !navigation.length : !aggregates.length)
					continue;
				const operatorUid =
					base === undefined
						? undefined
						: navigation.length && aggregates.length
							? `${base}/${kind}`
							: base;
				const settings = {
					...(parallelism !== undefined && { parallelism }),
					...(operatorUid !== undefined && { uid: operatorUid }),
				};
				const input = table.toChangelogStream();
				const changes =
					kind === "navigation"
						? navigationTable(input, navigation, mode, settings)
						: overTable(input, aggregates, mode, settings, query.numericTypes);
				table = new Table(
					this.executionEnvironment,
					changes.mapSync((change) => change.row),
				);
			}
		}
		return table;
	}

	private applyHaving(
		table: Table<Record<string, unknown>>,
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
	): Table<Record<string, unknown>> {
		const having = query.having;
		if (!having) return table;
		if (!having.subqueries) return table.where(having.predicate);
		const havingOptions =
			options.subquery?.uid === undefined
				? options.subquery
				: { ...options.subquery, uid: `${options.subquery.uid}/having` };
		return this.planSubqueries(
			table,
			{ ...query, subqueries: having.subqueries },
			havingOptions,
			having.predicate,
		);
	}

	private planWindowInputQuery(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		view: TemporaryView,
		drainOnEnd: boolean,
	): Table<Record<string, unknown>> {
		if (
			query.having?.subqueries &&
			!query.subqueries &&
			!query.projectionSubqueries &&
			hasWindowBounds(query)
		)
			return this.planWindowHaving(query, options, view, drainOnEnd);
		if (
			query.subqueries ||
			query.having?.subqueries ||
			query.projectionSubqueries
		)
			return this.planWindowSubqueries(query, options, view, drainOnEnd);
		return this.planWindowQuery(query, options, view, drainOnEnd);
	}

	private planWindowHaving(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		view: TemporaryView,
		drainOnEnd: boolean,
	): Table<Record<string, unknown>> {
		if (query.projections === "*")
			throw new TableQueryError(
				"Window aggregation requires named projections",
			);
		const groupBy = query.groupBy ?? [];
		const { aggregates, columns } = sqlAggregationColumns(
			query.projections,
			groupBy,
			query.having?.aggregates ?? [],
		);
		const base = {
			...query,
			projections: [
				...groupBy.map((column) => ({ column, alias: column })),
				...aggregates,
			],
		};
		delete base.having;
		const relation = this.planWindowQuery(base, options, view, drainOnEnd);
		const filtered = this.applyHaving(relation, query, options);
		return withWindowBounds(
			filtered.select((row) => projectColumns(row, columns)),
			projectedWindowBounds(
				windowBounds.get(filtered),
				columns,
				query.viewAlias,
			),
		);
	}

	private planWindowSubqueries(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		view: TemporaryView,
		drainOnEnd: boolean,
	): Table<Record<string, unknown>> {
		const base = { ...query, projections: "*" as const, columnReferences: [] };
		delete base.predicate;
		delete base.subqueries;
		delete base.projectionSubqueries;
		delete base.rank;
		delete base.distinct;
		delete base.groupBy;
		delete base.having;
		const windowOptions = { ...options };
		delete windowOptions.aggregate;
		const relation = this.planWindowQuery(
			base,
			windowOptions,
			view,
			drainOnEnd,
		);
		const ordinary = { ...query };
		delete ordinary.window;
		const ordinaryOptions = { ...options };
		delete ordinaryOptions.window;
		const columns = view.columns
			? new Set([...view.columns, "window_start", "window_end", "window_time"])
			: undefined;
		return this.planSqlQuery(ordinary, ordinaryOptions, {
			table: relation,
			columns,
		});
	}

	private planSubqueries(
		table: Table<Record<string, unknown>>,
		query: ParsedSelectQuery,
		options: SqlQueryOptions["subquery"],
		predicate: NonNullable<ParsedSelectQuery["predicate"]>,
	): Table<Record<string, unknown>> {
		let bounds = windowBounds.get(table);
		let changes = table
			.toChangelogStream()
			.mapSync<TableChange<SubqueryRow>>((change) => ({
				kind: change.kind,
				row: { row: change.row, marks: [] },
			}));
		let windowed = false;
		for (const [index, subquery] of query.subqueries!.entries()) {
			const markOptions = {
				...(options?.parallelism !== undefined && {
					parallelism: options.parallelism,
				}),
				...(options?.uid !== undefined && { uid: `${options.uid}/${index}` }),
			};
			if (
				subquery.kind === "scalar" ||
				subquery.subqueries ||
				subquery.projectionSubqueries ||
				subquery.aggregation?.havingSubqueries ||
				subquery.setOperations ||
				(subquery.order && subquery.resultProjections === "*")
			) {
				const sources: SubquerySource[] = [];
				this.collectSubquerySources(subquery, sources);
				changes = planNestedSubqueryMark(
					changes,
					sources,
					query,
					subquery,
					markOptions,
				);
				bounds = undefined;
				windowed = false;
				continue;
			}
			const right = this.planSubqueryRight(subquery);
			const next = planSubqueryMark(
				changes,
				right.toChangelogStream(),
				query,
				subquery,
				bounds,
				windowBounds.get(right),
				markOptions,
			);
			changes = next.changes;
			windowed = next.windowed;
			if (!windowed) bounds = undefined;
		}
		const resultColumns = query.subqueries!.map(
			({ resultColumn }) => resultColumn,
		);
		const selected = changes
			.filterSync((change) =>
				evaluateSubqueryPredicate(predicate, change.row.row, change.row.marks),
			)
			.mapSync((change) => {
				if (!resultColumns.some(Boolean))
					return { kind: change.kind, row: change.row.row };
				const row = { ...change.row.row };
				for (const [index, column] of resultColumns.entries()) {
					if (!column) continue;
					if (Object.hasOwn(row, column))
						throw new TableQueryError(`Reserved scalar column ${column}`);
					row[column] = change.row.marks[index];
				}
				return { kind: change.kind, row };
			});
		const result = windowed
			? new Table(
					this.executionEnvironment,
					selected.mapSync((change) => change.row),
				)
			: Table.fromChangelogStream(this.executionEnvironment, selected);
		return withWindowBounds(result, bounds);
	}

	private planProjectionSubqueries(
		table: Table<Record<string, unknown>>,
		query: ParsedSelectQuery,
		options: SqlQueryOptions["subquery"],
		stage: "input" | "result",
	): Table<Record<string, unknown>> {
		const subqueries = query.projectionSubqueries?.filter(
			(item) =>
				item.resultColumn !== undefined &&
				Boolean(item.beforeAggregation) === (stage === "input"),
		);
		if (!subqueries?.length) return table;
		const scopedOptions =
			options?.uid === undefined
				? options
				: { ...options, uid: `${options.uid}/projection-${stage}` };
		return this.planSubqueries(
			table,
			{ ...query, subqueries },
			scopedOptions,
			() => true,
		);
	}

	private collectSubquerySources(
		subquery: ParsedSqlSubquery,
		sources: SubquerySource[],
		setOperand = false,
	): number | undefined {
		return this.withSqlCtes(subquery.with, () =>
			this.collectScopedSubquerySources(subquery, sources, setOperand),
		);
	}

	private collectScopedSubquerySources(
		subquery: ParsedSqlSubquery,
		sources: SubquerySource[],
		setOperand: boolean,
	): number | undefined {
		const columns =
			subquery.resultProjections === "*"
				? this.subqueryStarColumns(subquery)
				: undefined;
		const count =
			subquery.resultProjections === "*"
				? columns?.length
				: subquery.resultProjections.length;
		if (subquery.kind === "scalar" && count !== 1)
			throw new TableQueryError(
				"Scalar subquery requires one projected column",
			);
		if ((setOperand || subquery.setOperations) && count === undefined)
			throw new TableQueryError(
				"Set subqueries with SELECT * require declared view columns",
			);
		sources.push({
			subquery,
			changes: this.planSubqueryRightInScope(subquery).toChangelogStream(),
			columns,
		});
		if (subquery.setBase)
			this.collectSubquerySources(subquery.setBase, sources, true);
		else {
			for (const child of subquery.subqueries ?? [])
				this.collectSubquerySources(child, sources);
			for (const child of subquery.projectionSubqueries ?? [])
				this.collectSubquerySources(child, sources);
			for (const child of subquery.aggregation?.havingSubqueries ?? [])
				this.collectSubquerySources(child, sources);
		}
		for (const operation of subquery.setOperations ?? []) {
			const rightCount = this.collectSubquerySources(
				operation.right,
				sources,
				true,
			);
			if (count !== rightCount)
				throw new TableQueryError(
					"Set operation operands must have the same number of columns",
				);
		}
		return count;
	}

	private subqueryStarColumns(
		subquery: ParsedSqlSubquery,
	): readonly string[] | undefined {
		const base = subquery.setBase;
		return base
			? this.withSqlCtes(base.with, () => this.subqueryStarColumns(base))
			: this.queryOutputColumns(subquery.query);
	}

	private planSubqueryRight(
		subquery: ParsedSqlSubquery,
	): Table<Record<string, unknown>> {
		return this.withSqlCtes(subquery.with, () =>
			this.planSubqueryRightInScope(subquery),
		);
	}

	private planSubqueryRightInScope(
		subquery: ParsedSqlSubquery,
	): Table<Record<string, unknown>> {
		if (subquery.setBase) return this.planSubqueryRight(subquery.setBase);
		validateSqlGroupingDeterminism(subquery.aggregation?.groupingSets, true);
		const query = subquery.query;
		const view = this.queryView(query);
		this.bindSqlColumnTypes(query, view);
		tableAggregateProjections(
			subquery.aggregation?.aggregates ?? [],
			query.numericTypes,
		);
		if (query.join) {
			const views = this.sqlJoinViews(query, view);
			const table = this.planSqlQuery(query, {}, view);
			return prepareJoinedSubquery(subquery, views, table);
		}
		const columns =
			view.columns &&
			new Set([
				...view.columns,
				...(query.window ? ["window_start", "window_end", "window_time"] : []),
			]);
		for (const column of subquery.innerColumns)
			if (columns && !columns.has(column))
				throw new TableQueryError(
					`Unknown column ${query.sourceLess ? column : `${subquery.innerAlias}.${column}`}`,
				);
		return this.planSqlQuery(query, {}, view);
	}

	private planWindowQuery(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		view: TemporaryView,
		drainOnEnd = false,
	): Table<Record<string, unknown>> {
		validateWindowColumns(query, view.columns);
		const processingTimeColumn =
			query.window!.timeColumn === view.processingTimeColumn
				? view.processingTimeColumn
				: undefined;
		const table = (
			processingTimeColumn === undefined
				? view.table
				: view.processingTimeSource
		) as Table<Record<string, unknown>>;
		validateSqlGroupingDeterminism(query.groupingSets, table.isUpdating);
		if (isWindowProjection(query)) {
			if (options.aggregate)
				throw new TableQueryError(
					"Aggregate options require a grouped or aggregate query",
				);
			const drain = { required: drainOnEnd };
			let changes = planSqlWindowRows(
				table.toChangelogStream(),
				query,
				options.window,
				table.isUpdating,
				processingTimeColumn,
				() => drain.required,
			);
			if (options.window?.uid !== undefined)
				changes = changes.uid(options.window.uid);
			if (options.window?.parallelism !== undefined)
				changes = changes.setParallelism(options.window.parallelism);
			const result =
				table.isUpdating && query.window!.kind !== "session"
					? Table.fromChangelogStream(this.executionEnvironment, changes)
					: new Table(
							this.executionEnvironment,
							changes.mapSync((change) => change.row),
						);
			return withWindowBounds(
				result,
				projectedWindowBounds(
					{ start: "window_start", end: "window_end", drain },
					query.projections,
				),
			);
		}
		if (!hasWindowBounds(query)) {
			const changes = planSqlWindowRelation(
				table.toChangelogStream(),
				query.window!,
				options.aggregate,
				table.isUpdating,
				processingTimeColumn,
			);
			const relation =
				table.isUpdating && query.window!.kind !== "session"
					? Table.fromChangelogStream(this.executionEnvironment, changes)
					: new Table(
							this.executionEnvironment,
							changes.mapSync((change) => change.row),
						);
			const ordinary = { ...query };
			delete ordinary.window;
			const columns = view.columns
				? new Set([
						...view.columns,
						"window_start",
						"window_end",
						"window_time",
					])
				: undefined;
			return this.planSqlQuery(ordinary, options, { table: relation, columns });
		}
		const result = new Table(
			this.executionEnvironment,
			planSqlWindow(
				table.toChangelogStream(),
				query,
				options.aggregate,
				table.isUpdating,
				processingTimeColumn,
			),
		);
		return withWindowBounds(
			result,
			projectedWindowBounds(
				{ start: "window_start", end: "window_end" },
				query.projections,
			),
		);
	}

	private planWindows(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		view: TemporaryView,
	): Table<Record<string, unknown>> {
		if (
			query.groupBy ||
			query.having ||
			options.aggregate ||
			(query.projections !== "*" && query.projections.some(sqlHasAggregate))
		)
			throw new TableQueryError(
				"Window expressions require an ungrouped input",
			);
		const star =
			query.projections === "*" ||
			query.projections.some((item) => "star" in item);
		if (star && query.join)
			throw new TableQueryError("Ranked joins require named projections");
		const rankings = query.rankings ?? [];
		for (const { column } of rankings)
			if (view.columns?.has(column))
				throw new TableQueryError(`Reserved window column ${column}`);
		if (star && query.projections !== "*")
			for (const item of query.projections)
				if (
					!("star" in item) &&
					(view.columns?.has(item.alias) ||
						(query.window &&
							["window_start", "window_end", "window_time"].includes(
								item.alias,
							)))
				)
					throw new TableQueryError(`Duplicate output column ${item.alias}`);
		const references = [
			...new Set(query.columnReferences.map(({ column }) => column)),
		];
		const base = {
			...query,
			projections: query.join
				? references.map((column) => ({ column, alias: column }))
				: ("*" as const),
		};
		delete base.rankings;
		delete base.qualify;
		delete base.over;
		delete base.projectionSubqueries;
		delete base.distinct;
		const baseOptions = { ...options };
		delete baseOptions.rank;
		delete baseOptions.over;
		delete baseOptions.distinct;
		const drain = rankings
			.slice(0, 1)
			.some(({ spec }) =>
				["window_start", "window_end"].every((column) =>
					spec.partitionBy.includes(column),
				),
			);
		if (
			drain &&
			query.window &&
			options.rank?.uid !== undefined &&
			!baseOptions.window
		)
			baseOptions.window = { uid: `${options.rank.uid}/window` };
		let table = this.planSqlQuery(base, baseOptions, view, drain);
		const qualified = query.join
			? []
			: references.filter(
					(column) =>
						singleTableColumn(column, query.viewAlias) !== column &&
						!view.columns?.has(column),
				);
		if (qualified.length)
			table = withWindowBounds(
				table.select((row) =>
					qualifySingleRow(row, qualified, query.viewAlias),
				),
				windowBounds.get(table),
			);
		table = this.planProjectionSubqueries(
			table,
			query,
			options.subquery,
			"input",
		);
		if (query.over)
			table = this.planOver(table, query, options, view, query.over);
		let canFinalize = true;
		for (const [index, ranking] of rankings.entries()) {
			const settings = { ...options.rank };
			if (settings.uid !== undefined && rankings.length > 1)
				settings.uid = `${settings.uid}/${index}`;
			const end = canFinalize
				? rankingWindowEnd(
						table,
						ranking.spec,
						query.join ? undefined : query.viewAlias,
					)
				: undefined;
			if (end === undefined) canFinalize = false;
			table = applySqlRanking(
				this.executionEnvironment,
				table,
				ranking,
				settings,
				end,
			);
		}
		table = this.planProjectionSubqueries(
			table,
			query,
			options.subquery,
			"result",
		);
		if (query.qualify) table = table.where(query.qualify, "SQL Qualify");
		const projections =
			query.projections === "*"
				? [{ column: "*", alias: "*", star: true as const }]
				: (query.projections as readonly SqlColumnProjection[]);
		const hidden = [
			...rankings.map(({ column }) => column),
			...(query.over?.map(({ column }) => column) ?? []),
			...(query.projectionSubqueries?.flatMap(({ resultColumn }) =>
				resultColumn ? [resultColumn] : [],
			) ?? []),
			...qualified,
		];
		return withWindowBounds(
			table.select((row) => projectWindowColumns(row, projections, hidden)),
			projectedWindowBounds(
				windowBounds.get(table),
				query.projections,
				query.viewAlias,
			),
		);
	}

	private planRankQuery(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		view: TemporaryView,
	): Table<Record<string, unknown>> {
		if (
			query.groupBy ||
			query.having ||
			options.aggregate ||
			(query.projections !== "*" && query.projections.some(sqlHasAggregate))
		)
			throw new TableQueryError("Rank queries require an ungrouped input");
		const rank = query.rank!;
		const projections = query.projections;
		const star =
			projections === "*" || projections.some((item) => "star" in item);
		if (star && projections !== "*" && rank.projectionIndex !== undefined) {
			const alias = projections[rank.projectionIndex]!.alias;
			if (
				view.columns?.has(alias) ||
				(query.window &&
					["window_start", "window_end", "window_time"].includes(alias))
			)
				throw new TableQueryError(`Duplicate output column ${alias}`);
		}
		const columns = rankInputColumns(rank, projections, star);
		if (star && query.join)
			throw new TableQueryError("Ranked joins require named projections");
		let bounds = query.join
			? undefined
			: query.window
				? { start: "window_start", end: "window_end" }
				: windowBounds.get(view.table as object);
		const sourceColumn = (column: string) =>
			view.columns?.has(column)
				? column
				: singleTableColumn(column, query.viewAlias);
		let start =
			bounds &&
			rank.partitionBy.find((column) => sourceColumn(column) === bounds?.start);
		let end =
			bounds &&
			rank.partitionBy.find((column) => sourceColumn(column) === bounds?.end);
		let windowed = start !== undefined && end !== undefined;
		if (bounds?.nullable) {
			start = undefined;
			end = undefined;
			windowed = false;
		}
		if (windowed && bounds?.drain) bounds.drain.required = true;
		const base = {
			...query,
			projections: star
				? ("*" as const)
				: [...columns].map((column) => ({ column, alias: column })),
		};
		delete base.rank;
		delete base.distinct;
		const baseOptions = { ...options };
		delete baseOptions.rank;
		delete baseOptions.distinct;
		if (
			windowed &&
			query.window &&
			options.rank?.uid !== undefined &&
			!baseOptions.window
		)
			baseOptions.window = { uid: `${options.rank.uid}/window` };
		const table = this.planSqlQuery(base, baseOptions, view, windowed);
		if (query.join) {
			bounds = windowBounds.get(table);
			const joinedBounds = bounds;
			start =
				joinedBounds && !joinedBounds.nullable
					? rank.partitionBy.find((column) => column === joinedBounds.start)
					: undefined;
			end =
				joinedBounds && !joinedBounds.nullable
					? rank.partitionBy.find((column) => column === joinedBounds.end)
					: undefined;
			windowed = start !== undefined && end !== undefined;
		}
		const rankColumn = (column: string) =>
			star && !view.columns?.has(column)
				? singleTableColumn(column, query.viewAlias)
				: column;
		const rankSpec = star
			? {
					...rank,
					partitionBy: rank.partitionBy.map(rankColumn),
					orderBy: rank.orderBy.map((order) => ({
						...order,
						column: rankColumn(order.column),
					})),
				}
			: rank;
		const project = ({
			row,
			rank: position,
		}: {
			row: Record<string, unknown>;
			rank: number;
		}) =>
			projectRankedColumns(row, position, projections, rank.projectionIndex);
		const inputColumns = star ? undefined : [...columns].sort();
		if (bounds && start !== undefined && end !== undefined) {
			const ranked = windowRankTable(
				table.toChangelogStream(),
				rankSpec,
				table.isUpdating,
				star ? rankColumn(end) : end,
				options.rank,
				inputColumns,
			);
			const result = new Table(
				this.executionEnvironment,
				ranked.mapSync(project, "SQL Rank Projection"),
			);
			const windowProjections =
				projections === "*"
					? "*"
					: projections.filter((_, index) => index !== rank.projectionIndex);
			return withWindowBounds(
				result,
				bounds &&
					projectedWindowBounds(
						{
							...bounds,
							start: star ? bounds.start : start,
							end: star ? bounds.end : end,
						},
						windowProjections,
					),
			);
		}
		const ranked = rankTable(
			table.toChangelogStream(),
			rankSpec,
			table.isUpdating,
			options.rank,
			inputColumns,
		);
		return Table.fromChangelogStream(this.executionEnvironment, ranked).select(
			project,
			"SQL Rank Projection",
		);
	}

	private queryView(query: ParsedSelectQuery): TemporaryView {
		return query.sourceLess || query.unnestSource
			? this.singleRowView()
			: this.view(query.viewName, query.values, query.derived);
	}

	private derivedView(derived: SqlDerived): TemporaryView {
		const cached = this.derivedViews.get(derived);
		if (cached) return cached;
		if (this.derivedDepth >= 100)
			throw new TableQueryError("Derived tables exceed 100 levels");
		this.derivedDepth++;
		try {
			const result = this.planSqlExpression(
				parseSetExpression(derived.statement, this.sqlGroupingResolver),
				{},
			);
			let columns = result.columns;
			let projections: readonly SqlColumnProjection[] | undefined;
			if (derived.columns) {
				if (!columns || columns.length !== derived.columns.length)
					throw new TableQueryError(
						"Derived table aliases must match the declared column count",
					);
				projections = columns.map((column, index) => ({
					column,
					alias: derived.columns![index]!,
				}));
				columns = derived.columns;
			}
			const projected = result.table.select((row) =>
				projections ? projectColumns(row, projections) : row,
			);
			const sourceMultisets = sqlMultisetColumns.get(result.table);
			const multisets = projections
				? new Set(
						projections
							.filter(({ column }) => sourceMultisets?.has(column))
							.map(({ alias }) => alias),
					)
				: sourceMultisets;
			const table = withSqlMultisetColumns(
				withWindowBounds(
					guardDerivedTable(
						projected,
						sqlDefinitionName("SQL Derived", derived),
					),
					projectedWindowBounds(
						windowBounds.get(result.table),
						projections ?? "*",
					),
				),
				multisets,
			);
			inheritUnsafeTemporalFilter(table, result.table);
			const sourceTime = eventTimeColumns.get(result.table);
			const timeColumn =
				sourceTime &&
				(projections
					? projections.find(({ column }) => column === sourceTime)?.alias
					: sourceTime);
			if (timeColumn) eventTimeColumns.set(table, timeColumn);
			const sourceOrder = orderedColumns.get(result.table);
			const orderColumn =
				sourceOrder &&
				(projections
					? projections.find(({ column }) => column === sourceOrder)?.alias
					: sourceOrder);
			if (orderColumn) orderedColumns.set(table, orderColumn);
			const primaryKey =
				result.primaryKey &&
				(projections
					? result.primaryKey.map(
							(key) => projections!.find(({ column }) => column === key)!.alias,
						)
					: result.primaryKey);
			const view = {
				table,
				columns: columns && new Set(columns),
				...(result.columnTypes && {
					columnTypes: projections
						? new Map(
								projections.flatMap(({ column, alias }) => {
									const type = result.columnTypes?.get(column);
									return type ? [[alias, type] as const] : [];
								}),
							)
						: result.columnTypes,
				}),
				...(primaryKey && { primaryKey }),
				...(multisets?.size && { multisetColumns: multisets }),
				...(timeColumn && { eventTimeColumn: timeColumn }),
				...(orderColumn && { orderedColumn: orderColumn }),
			};
			this.derivedViews.set(derived, view);
			return view;
		} finally {
			this.derivedDepth--;
		}
	}

	private view(
		name: string,
		values?: SqlValues,
		derived?: SqlDerived,
	): TemporaryView {
		if (derived) return this.derivedView(derived);
		if (values) {
			let view = this.inlineViews.get(values);
			if (!view) {
				view = {
					table: this.fromDataStream(
						this.executionEnvironment.fromCollection(
							values.rows,
							sqlDefinitionName("SQL VALUES", values),
						),
					),
					columns: new Set(values.columns),
				};
				this.inlineViews.set(values, view);
			}
			return view;
		}
		const normalized = normalizeViewName(name);
		for (let index = this.sqlScopes.length - 1; index >= 0; index--) {
			const view = this.sqlScopes[index]!.get(normalized);
			if (view) return view;
		}
		const view = this.views.get(normalized);
		if (!view) {
			throw new TableQueryError(`Unknown temporary view ${name}`);
		}
		return view;
	}
}

function guardDerivedTable<Row extends object>(
	table: Table<Row>,
	definition: string,
): Table<Row> {
	const descriptor = new ListStateDescriptor<string>("sql-derived-definition");
	const guard = <T>(stream: DataStream<T>): DataStream<T> =>
		stream.mapRich(
			() => ({
				open(context) {
					const state = context.getUnionListState(descriptor);
					if (state.get().some((previous) => previous !== definition))
						throw new TableQueryError(
							"Derived table definition changed for restored state",
						);
					state.update([definition]);
				},
				map: (value) => value,
			}),
			definition,
		);
	return table.isUpdating
		? Table.fromChangelogStream(
				table.environment,
				guard(table.toChangelogStream()),
			)
		: new Table(table.environment, guard(table.toDataStream()));
}

function sqlDefinitionName(
	name: string,
	value: SqlValues | SqlDerived,
): string {
	const definition = JSON.stringify(value, (_key, value: unknown) =>
		typeof value === "bigint" ? { bigint: value.toString() } : value,
	);
	return `${name} ${createHash("sha256").update(definition).digest("hex")}`;
}

function viewColumns(
	options: TemporaryViewOptions | undefined,
): ReadonlySet<string> | undefined {
	if (options === undefined) return undefined;
	if (!options || typeof options !== "object") {
		throw new TypeError("Temporary view options must be an object");
	}
	const { columns } = options;
	if (columns === undefined) return undefined;
	if (
		!Array.isArray(columns) ||
		columns.some((column) => typeof column !== "string" || column.length === 0)
	) {
		throw new TypeError("Temporary view columns must be non-empty strings");
	}
	return new Set(columns);
}

function viewColumnTypes(
	types: TemporaryViewOptions["columnTypes"],
	columns: ReadonlySet<string> | undefined,
): ReadonlyMap<string, SqlNumericType> {
	const result = new Map<string, SqlNumericType>();
	if (types === undefined) return result;
	if (!types || typeof types !== "object" || Array.isArray(types))
		throw new TypeError("Temporary view column types must be an object");
	for (const [column, type] of Object.entries(types)) {
		if (
			!/^[A-Za-z_][A-Za-z0-9_]*$/u.test(column) ||
			(columns && !columns.has(column))
		)
			throw new TypeError("Numeric type must name a declared SQL column");
		if (
			!["TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE"].includes(
				type,
			)
		)
			throw new TypeError(`Unsupported numeric type for ${column}`);
		result.set(column, type);
	}
	return result;
}

function normalizeViewName(name: string): string {
	const trimmed = name.trim();
	if (!trimmed) {
		throw new TypeError("Temporary view name must not be empty");
	}
	return trimmed.toLocaleLowerCase("en-US");
}

function assertTableRow(
	value: object,
): asserts value is Record<string, unknown> {
	if (value === null || Array.isArray(value) || typeof value !== "object") {
		throw new TypeError("Table rows must be object records");
	}
}

function projectColumns(
	row: Readonly<Record<string, unknown>>,
	projections: readonly SqlColumnProjection[],
	hidden: readonly string[] = [],
): Record<string, unknown> {
	assertTableRow(row);
	const projected: Record<string, unknown> = {};
	for (const projection of projections) {
		if (projection.star) {
			for (const [column, value] of Object.entries(row))
				if (!hidden.includes(column)) putColumn(projected, column, value);
			continue;
		}
		const { alias } = projection;
		Object.defineProperty(projected, alias, {
			configurable: true,
			enumerable: true,
			value: readSqlProjection(row, projection),
			writable: true,
		});
	}
	return projected;
}

function projectWindowColumns(
	row: Record<string, unknown>,
	projections: readonly SqlColumnProjection[],
	hidden: readonly string[],
): Record<string, unknown> {
	if (projections.some((item) => item.star))
		for (const item of projections)
			if (
				!item.star &&
				!hidden.includes(item.alias) &&
				Object.hasOwn(row, item.alias)
			)
				throw new TableQueryError(`Duplicate output column ${item.alias}`);
	return projectColumns(row, projections, hidden);
}

function rankingWindowEnd(
	table: Table<Record<string, unknown>>,
	spec: NonNullable<ParsedSelectQuery["rankings"]>[number]["spec"],
	alias: string | undefined,
): string | undefined {
	const bounds = windowBounds.get(table);
	if (!bounds || bounds.nullable) return undefined;
	const matches = (name: string, expected: string) =>
		name === expected ||
		(alias !== undefined && singleTableColumn(name, alias) === expected);
	return spec.partitionBy.some((name) => matches(name, bounds.start))
		? spec.partitionBy.find((name) => matches(name, bounds.end))
		: undefined;
}

function applySqlRanking(
	environment: StreamExecutionEnvironment,
	table: Table<Record<string, unknown>>,
	{ column, spec }: NonNullable<ParsedSelectQuery["rankings"]>[number],
	options: SqlQueryOptions["rank"],
	end: string | undefined,
): Table<Record<string, unknown>> {
	const bounds = windowBounds.get(table);
	const rank = { ...spec, limit: Number.MAX_SAFE_INTEGER, projectionIndex: 0 };
	const attach = ({
		row,
		rank: position,
	}: {
		row: Record<string, unknown>;
		rank: number;
	}) => {
		if (Object.hasOwn(row, column))
			throw new TableQueryError(`Reserved window column ${column}`);
		const result = { ...row };
		putColumn(result, column, position);
		return result;
	};
	if (bounds && end !== undefined) {
		if (bounds.drain) bounds.drain.required = true;
		const ranked = windowRankTable(
			table.toChangelogStream(),
			rank,
			table.isUpdating,
			end,
			options,
		);
		return withWindowBounds(
			new Table(environment, ranked.mapSync(attach)),
			bounds,
		);
	}
	const ranked = rankTable(
		table.toChangelogStream(),
		rank,
		table.isUpdating,
		options,
	);
	return withWindowBounds(
		Table.fromChangelogStream(
			environment,
			ranked.mapSync((change) => ({
				kind: change.kind,
				row: attach(change.row),
			})),
		),
		bounds,
	);
}

function rankInputColumns(
	rank: NonNullable<ParsedSelectQuery["rank"]>,
	projections: ParsedSelectQuery["projections"],
	star: boolean,
): Set<string> {
	const columns = new Set([
		...rank.partitionBy,
		...rank.orderBy.map(({ column }) => column),
	]);
	if (projections !== "*" && !star) {
		projections.forEach((item, index) => {
			if (index !== rank.projectionIndex && !("aggregate" in item))
				for (const column of sqlProjectionColumns(item)) columns.add(column);
		});
	}
	return columns;
}

function projectRankedColumns(
	row: Record<string, unknown>,
	position: number,
	projections: ParsedSelectQuery["projections"],
	rankIndex: number | undefined,
): Record<string, unknown> {
	if (projections === "*") return row;
	const result: Record<string, unknown> = {};
	projections.forEach((item, index) => {
		if ("star" in item) {
			for (const [column, value] of Object.entries(row))
				putColumn(result, column, value);
		} else if (index === rankIndex) {
			if (Object.hasOwn(result, item.alias))
				throw new TableQueryError(`Duplicate output column ${item.alias}`);
			putColumn(result, item.alias, position);
		} else if (!("aggregate" in item))
			putColumn(result, item.alias, readSqlProjection(row, item));
	});
	return result;
}
