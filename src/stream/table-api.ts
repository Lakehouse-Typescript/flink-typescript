import type { DataStream } from "./data-stream.js";
import type { StreamExecutionEnvironment } from "./execution-environment.js";
import type { MaybePromise } from "./types.js";
import {
	TableQueryError,
	parseSelectQuery,
	readSqlColumn,
} from "./table-sql.js";
import type {
	ParsedSelectQuery,
	ParsedSqlJoin,
	SqlColumnProjection,
} from "./table-sql.js";
import {
	aggregateTable,
	tableAggregateProjection,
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
import { rankTable, windowRankTable } from "./table-rank.js";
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

interface WindowBounds {
	readonly start: string;
	readonly end: string;
	readonly drain?: { required: boolean };
}

const windowBounds = new WeakMap<object, WindowBounds>();

function withWindowBounds<Row extends object>(
	table: Table<Row>,
	bounds: WindowBounds | undefined,
): Table<Row> {
	if (bounds) windowBounds.set(table, bounds);
	return table;
}

function projectedWindowBounds(
	bounds: WindowBounds | undefined,
	projections: ParsedSelectQuery["projections"],
	alias?: string,
): WindowBounds | undefined {
	if (!bounds || projections === "*") return bounds;
	if (projections.some((item) => "star" in item)) return bounds;
	const name = (column: string) =>
		projections.find(
			(item) =>
				"column" in item &&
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

function groupedWindowBounds(
	bounds: WindowBounds | undefined,
	groupBy: readonly string[],
	alias: string,
): WindowBounds | undefined {
	if (!bounds) return undefined;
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
			return withWindowBounds(
				Table.fromChangelogStream(this.environment, changes),
				windowBounds.get(this),
			);
		}
		return withWindowBounds(
			new Table(this.environment, this.stream.filter(predicate, name)),
			windowBounds.get(this),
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
			return Table.fromChangelogStream(this.environment, changes);
		}
		return new Table(this.environment, this.stream.map(project, name));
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
		if (this.changes) {
			return withWindowBounds(
				Table.fromChangelogStream(
					this.environment,
					this.changes.mapSync(
						(change) => ({ kind: change.kind, row: select(change.row) }),
						"Table Select",
					),
				),
				bounds,
			);
		}
		return withWindowBounds(
			new Table(this.environment, this.stream.mapSync(select, "Table Select")),
			bounds,
		);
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
		return withWindowBounds(result, windowBounds.get(this));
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
		);
		const result = Table.fromChangelogStream(
			this.environment,
			changes,
		) as unknown as Table<TableAggregationResult<Row, Options>>;
		const bounds = windowBounds.get(this);
		const groups = new Set<string>(options.groupBy);
		return withWindowBounds(
			result,
			bounds && groups.has(bounds.start) && groups.has(bounds.end)
				? bounds
				: undefined,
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
		return Table.fromChangelogStream(this.environment, changes);
	}

	/** The stream of this table's rows, to attach sinks or operators to. */
	toDataStream(): DataStream<Row> {
		if (this.changes)
			throw new TableQueryError("Updating tables require toChangelogStream()");
		return this.stream;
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
	/** A virtual column containing the processing time in epoch milliseconds. */
	readonly processingTimeColumn?: string;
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
}

interface TemporaryView {
	readonly table: unknown;
	readonly columns: ReadonlySet<string> | undefined;
	readonly processingTimeColumn?: string;
	readonly processingTimeSource?: unknown;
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
	return applySqlJoin(l, r, join, joinOptions);
}

function applySqlJoin(
	left: Table<Record<string, unknown>>,
	right: Table<Record<string, unknown>>,
	join: ParsedSqlJoin,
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
	if (l && r && equal(l.start, r.start) && equal(l.end, r.end)) {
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
		if (join.kind === "full") return result;
		const bounds = join.kind === "right" ? r : l;
		const prefix =
			join.kind === "right"
				? join.rightAlias
				: leftQualified
					? undefined
					: join.leftAlias;
		return withWindowBounds(result, {
			start: prefix === undefined ? bounds.start : `${prefix}.${bounds.start}`,
			end: prefix === undefined ? bounds.end : `${prefix}.${bounds.end}`,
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

function planSqlJoins(
	query: ParsedSelectQuery,
	views: ReadonlyMap<string, TemporaryView>,
	options: SqlQueryOptions["join"],
): Table<Record<string, unknown>> {
	const first = query.join!;
	const joins = [first, ...(query.additionalJoins ?? [])];
	validateChainedViews(query, views, joins);
	const left = views.get(first.leftAlias)!;
	const right = views.get(first.rightAlias)!;
	let table = planSqlJoin(
		{ ...query, projections: [], columnReferences: [] },
		left,
		right,
		options,
	);
	const previous = new Map([
		[first.leftAlias, left],
		[first.rightAlias, right],
	]);
	let bounds = joinedAliasBounds(
		new Map(),
		first.leftAlias,
		windowBounds.get(left.table as object),
		"inner",
	);
	bounds = joinedAliasBounds(
		bounds,
		first.rightAlias,
		windowBounds.get(right.table as object),
		first.kind,
	);
	if (!windowBounds.has(table)) bounds.clear();
	for (let index = 1; index < joins.length; index += 1) {
		const join = joins[index]!;
		const next = views.get(join.rightAlias)!;
		const leftBounds = [...bounds.values()].find(
			(candidate) =>
				join.leftKeys.includes(candidate.start) &&
				join.leftKeys.includes(candidate.end),
		);
		const stepOptions = {
			...(options?.parallelism !== undefined && {
				parallelism: options.parallelism,
			}),
			...(options?.uid !== undefined && { uid: `${options.uid}/${index + 1}` }),
		};
		table = planChainedJoin(
			table,
			previous,
			next,
			join,
			stepOptions,
			leftBounds,
		);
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
	if (!aliases.size) return table;
	return withWindowBounds(
		table.select((row) => {
			const result = { ...row };
			for (const [name, qualified] of aliases)
				putColumn(result, name, readSqlColumn(row, qualified));
			return result;
		}),
		windowBounds.get(table),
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
		if (!views.get(alias)?.columns)
			throw new TableQueryError(
				"SELECT * requires columns for each nullable view",
			);
	}
}

function resolveChainedColumn(
	name: string,
	position: number,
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
	for (const [alias, view] of views) {
		if (!view.columns)
			throw new TableQueryError(`Qualify join column ${name}`, position);
		if (view.columns.has(name)) candidates.push(`${alias}.${name}`);
	}
	if (candidates.length !== 1)
		throw new TableQueryError(
			`${candidates.length ? "Ambiguous" : "Unknown"} column ${name}`,
			position,
		);
	return candidates[0]!;
}

function planChainedJoin(
	left: Table<Record<string, unknown>>,
	previous: ReadonlyMap<string, TemporaryView>,
	right: TemporaryView,
	join: ParsedSqlJoin,
	options: NonNullable<SqlQueryOptions["join"]>,
	leftBounds?: WindowBounds,
): Table<Record<string, unknown>> {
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
		select,
		...(join.condition && {
			matches: (l: Record<string, unknown>, r: Record<string, unknown>) =>
				join.condition!(select(l, r)),
		}),
		...options,
	};
	const r = right.table as Table<Record<string, unknown>>;
	return applySqlJoin(left, r, join, joinOptions, true, leftBounds);
}

function resolveJoinColumn(
	name: string,
	position: number,
	join: NonNullable<ParsedSelectQuery["join"]>,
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
		return this.view(name).table as Table<Row>;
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
		const processingTimeColumn = options?.processingTimeColumn;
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
		if (processingTimeColumn === undefined) {
			this.views.set(normalizedName, { table, columns });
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
		this.views.set(normalizedName, {
			table: exposed,
			columns,
			processingTimeColumn,
			processingTimeSource: table,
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
	 * Plan a single `SELECT` over a temporary view and return its rows as a
	 * table. The query selects `*` or named columns with optional aliases,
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
		const query = parseSelectQuery(statement);
		if (options.distinct && !query.distinct)
			throw new TableQueryError("Distinct options require SELECT DISTINCT");
		if (options.rank && !query.rank)
			throw new TableQueryError("Rank options require a ROW_NUMBER query");
		const table = this.planSqlQuery(query, options);
		return query.distinct ? table.distinct(options.distinct) : table;
	}

	private planSqlQuery(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		viewOverride?: TemporaryView,
		drainWindowOnEnd = false,
	): Table<Record<string, unknown>> {
		const view = viewOverride ?? this.view(query.viewName);
		if (query.rank) return this.planRankQuery(query, options, view);
		if (options.join && !query.join) {
			throw new TableQueryError("Join options require a JOIN query");
		}
		if (options.window && !isWindowProjection(query))
			throw new TableQueryError(
				"Window options require an ungrouped window projection",
			);
		if (query.window)
			return this.planWindowQuery(query, options, view, drainWindowOnEnd);
		if (view.columns && !query.join) {
			for (const { column, position } of query.columnReferences) {
				const local = singleTableColumn(column, query.viewAlias);
				if (!view.columns.has(column) && !view.columns.has(local)) {
					throw new TableQueryError(`Unknown column ${column}`, position);
				}
			}
		}
		const isAggregate = Boolean(
			query.groupBy ||
				query.having ||
				(query.projections !== "*" &&
					query.projections.some((projection) => "aggregate" in projection)),
		);
		if (options.aggregate && !isAggregate) {
			throw new TableQueryError(
				"Aggregate options require a grouped or aggregate query",
			);
		}
		let table: Table<Record<string, unknown>>;
		if (query.join && query.additionalJoins) {
			const views = new Map<string, TemporaryView>([[query.viewAlias, view]]);
			for (const join of [query.join, ...query.additionalJoins])
				views.set(join.rightAlias, this.view(join.viewName));
			table = planSqlJoins(query, views, options.join);
		} else if (query.join) {
			table = planSqlJoin(
				query,
				view,
				this.view(query.join.viewName),
				options.join,
			);
		} else table = view.table as Table<Record<string, unknown>>;
		let predicate = query.predicate;
		if (!query.join) {
			const columns = query.columnReferences
				.map(({ column }) => column)
				.filter(
					(column) =>
						singleTableColumn(column, query.viewAlias) !== column &&
						!view.columns?.has(column),
				);
			if (columns.length) {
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
		if (predicate) {
			table = table.where(predicate);
		}
		if (isAggregate) {
			const groupBy = query.groupBy ?? [];
			const projections = query.projections;
			if (projections === "*")
				throw new TableQueryError("SELECT * cannot be used with GROUP BY");
			const aggregates: TableAggregation["aggregates"][number][] =
				query.having?.aggregates.map((projection) =>
					tableAggregateProjection(projection, projection.alias),
				) ?? [];
			const used = new Set([...groupBy, ...aggregates.map(({ as }) => as)]);
			const columns: SqlColumnProjection[] = projections.map(
				(projection, index) => {
					if (!("aggregate" in projection)) return projection;
					let name = `__aggregate_${index}`;
					while (used.has(name)) name += "_";
					used.add(name);
					aggregates.push(tableAggregateProjection(projection, name));
					return { column: name, alias: projection.alias };
				},
			);
			const { uid, parallelism } = options.aggregate ?? {};
			let result = table.aggregate({
				groupBy,
				aggregates,
				...(uid !== undefined && { uid }),
				...(parallelism !== undefined && { parallelism }),
			});
			withWindowBounds(
				result,
				groupedWindowBounds(windowBounds.get(table), groupBy, query.viewAlias),
			);
			if (query.having) result = result.where(query.having.predicate);
			return withWindowBounds(
				result.select((row) => projectColumns(row, columns)),
				projectedWindowBounds(windowBounds.get(result), columns),
			);
		}
		if (query.projections === "*") {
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
					return table.select((row) => {
						const result: Record<string, unknown> = {};
						for (const [key, value] of Object.entries(row))
							if (aliases.some((alias) => key.startsWith(`${alias}.`)))
								putColumn(result, key, value);
						return result;
					});
				}
			}
			return table;
		}
		const projections = query.projections;
		const result = table.select((row) =>
			projectColumns(row, projections as readonly SqlColumnProjection[]),
		);
		return withWindowBounds(
			result,
			projectedWindowBounds(
				windowBounds.get(table),
				projections,
				query.viewAlias,
			),
		);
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

	private planRankQuery(
		query: ParsedSelectQuery,
		options: SqlQueryOptions,
		view: TemporaryView,
	): Table<Record<string, unknown>> {
		if (
			query.groupBy ||
			query.having ||
			options.aggregate ||
			(query.projections !== "*" &&
				query.projections.some((item) => "aggregate" in item))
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
		const columns = new Set([
			...rank.partitionBy,
			...rank.orderBy.map(({ column }) => column),
		]);
		if (projections !== "*" && !star) {
			projections.forEach((item, index) => {
				if (index !== rank.projectionIndex && "column" in item)
					columns.add(item.column);
			});
		}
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
				joinedBounds &&
				rank.partitionBy.find((column) => column === joinedBounds.start);
			end =
				joinedBounds &&
				rank.partitionBy.find((column) => column === joinedBounds.end);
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

	private view(name: string): TemporaryView {
		const view = this.views.get(normalizeViewName(name));
		if (!view) {
			throw new TableQueryError(`Unknown temporary view ${name}`);
		}
		return view;
	}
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
): Record<string, unknown> {
	assertTableRow(row);
	const projected: Record<string, unknown> = {};
	for (const { column, alias } of projections) {
		Object.defineProperty(projected, alias, {
			configurable: true,
			enumerable: true,
			value: readSqlColumn(row, column),
			writable: true,
		});
	}
	return projected;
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
		} else if ("column" in item)
			putColumn(result, item.alias, readSqlColumn(row, item.column));
	});
	return result;
}
