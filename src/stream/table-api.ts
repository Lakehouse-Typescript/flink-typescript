import type { DataStream } from "./data-stream.js";
import type { StreamExecutionEnvironment } from "./execution-environment.js";
import type { MaybePromise } from "./types.js";
import {
	TableQueryError,
	parseSelectQuery,
	readSqlColumn,
} from "./table-sql.js";
import type { SqlColumnProjection } from "./table-sql.js";

/**
 * An append-only table of object rows backed by a {@link DataStream}. Each
 * operation adds an operator to the stream and returns a new `Table`; call
 * {@link Table.toDataStream} to attach a sink or other stream operators.
 * Create one with {@link TableEnvironment.fromDataStream},
 * {@link TableEnvironment.from}, or {@link TableEnvironment.sqlQuery}.
 */
export class Table<Row extends object> {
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

	/**
	 * Keep the rows for which `predicate` returns or resolves to `true`. Adds
	 * a filter operator named `name`.
	 */
	where(
		predicate: (row: Row) => MaybePromise<boolean>,
		name = "Table Filter",
	): Table<Row> {
		return new Table(this.environment, this.stream.filter(predicate, name));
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
		return new Table(
			this.environment,
			this.stream.mapSync((row) => {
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
			}, "Table Select"),
		);
	}

	/** The stream of this table's rows, to attach sinks or operators to. */
	toDataStream(): DataStream<Row> {
		return this.stream;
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
}

interface TemporaryView {
	readonly table: unknown;
	readonly columns: ReadonlySet<string> | undefined;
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
		const columns = viewColumns(options);
		const table =
			source instanceof Table ? source : this.fromDataStream(source);
		if (table.environment !== this.executionEnvironment) {
			throw new Error(
				"Temporary views must belong to the same execution environment",
			);
		}
		this.views.set(normalizedName, { table, columns });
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
	 * and may filter with a `WHERE` clause. A column that a row lacks reads
	 * as SQL NULL.
	 *
	 * @throws TableQueryError if the query is empty or invalid, names an
	 * unknown view, or names a column outside the view's declared columns.
	 */
	sqlQuery(statement: string): Table<Record<string, unknown>> {
		const query = parseSelectQuery(statement);
		const view = this.view(query.viewName);
		if (view.columns) {
			for (const { column, position } of query.columnReferences) {
				if (!view.columns.has(column)) {
					throw new TableQueryError(`Unknown column ${column}`, position);
				}
			}
		}
		let table = view.table as Table<Record<string, unknown>>;
		if (query.predicate) {
			table = table.where(query.predicate);
		}
		if (query.projections === "*") {
			return table;
		}
		const projections = query.projections;
		return table.select((row) => projectColumns(row, projections));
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
