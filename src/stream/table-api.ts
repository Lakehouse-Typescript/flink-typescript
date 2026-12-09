import type { DataStream } from "./data-stream.js";
import type { StreamExecutionEnvironment } from "./execution-environment.js";
import type { MaybePromise } from "./types.js";
import { TableQueryError, parseSelectQuery } from "./table-sql.js";
import type { SqlColumnProjection } from "./table-sql.js";

export class Table<Row extends object> {
	constructor(
		readonly environment: StreamExecutionEnvironment,
		private readonly stream: DataStream<Row>,
	) {}

	where(
		predicate: (row: Row) => MaybePromise<boolean>,
		name = "Table Filter",
	): Table<Row> {
		return new Table(this.environment, this.stream.filter(predicate, name));
	}

	filter(
		predicate: (row: Row) => MaybePromise<boolean>,
		name = "Table Filter",
	): Table<Row> {
		return this.where(predicate, name);
	}

	select<Selected extends object>(
		project: (row: Row) => MaybePromise<Selected>,
		name = "Table Select",
	): Table<Selected> {
		return new Table(this.environment, this.stream.map(project, name));
	}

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
				const selected: Partial<Pick<Row, Column>> = {};
				for (const column of columns) {
					selected[column] = row[column];
				}
				return selected as Pick<Row, Column>;
			}, "Table Select"),
		);
	}

	toDataStream(): DataStream<Row> {
		return this.stream;
	}
}

export class TableEnvironment {
	private readonly views = new Map<string, unknown>();

	private constructor(
		readonly executionEnvironment: StreamExecutionEnvironment,
	) {}

	static create(
		executionEnvironment: StreamExecutionEnvironment,
	): TableEnvironment {
		return new TableEnvironment(executionEnvironment);
	}

	fromDataStream<Row extends object>(stream: DataStream<Row>): Table<Row> {
		if (stream.environment !== this.executionEnvironment) {
			throw new Error(
				"Table and DataStream must belong to the same execution environment",
			);
		}
		return new Table(this.executionEnvironment, stream);
	}

	from<Row extends object = Record<string, unknown>>(name: string): Table<Row> {
		const normalizedName = normalizeViewName(name);
		const table = this.views.get(normalizedName);
		if (!(table instanceof Table)) {
			throw new TableQueryError(`Unknown temporary view ${name}`);
		}
		return table as Table<Row>;
	}

	createTemporaryView<Row extends object>(
		name: string,
		source: DataStream<Row> | Table<Row>,
	): void {
		const normalizedName = normalizeViewName(name);
		if (this.views.has(normalizedName)) {
			throw new Error(`Temporary view ${name} is already registered`);
		}
		const table =
			source instanceof Table ? source : this.fromDataStream(source);
		if (table.environment !== this.executionEnvironment) {
			throw new Error(
				"Temporary views must belong to the same execution environment",
			);
		}
		this.views.set(normalizedName, table);
	}

	dropTemporaryView(name: string): boolean {
		return this.views.delete(normalizeViewName(name));
	}

	sqlQuery(statement: string): Table<Record<string, unknown>> {
		const query = parseSelectQuery(statement);
		let table = this.from(query.viewName);
		if (query.predicate) {
			table = table.where(query.predicate);
		}
		if (query.projections === "*") {
			return table;
		}
		const projections = query.projections;
		return table.select((row) => projectColumns(row, projections));
	}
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
		if (!Object.prototype.hasOwnProperty.call(row, column)) {
			throw new TableQueryError(`Unknown column ${column}`);
		}
		Object.defineProperty(projected, alias, {
			configurable: true,
			enumerable: true,
			value: row[column],
			writable: true,
		});
	}
	return projected;
}
