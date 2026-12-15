import type { DataStream } from "./data-stream.js";
import {
	keyedValueToken,
	MapStateDescriptor,
	ValueStateDescriptor,
	type MapState,
	type ValueState,
} from "./managed-state.js";
import { readSqlColumn, TableQueryError } from "./table-sql.js";
import type {
	SqlAggregateFunction,
	SqlAggregateProjection,
} from "./table-sql.js";

/** The kind of a row in a table changelog. */
export type TableChangeKind =
	| "insert"
	| "update-before"
	| "update-after"
	| "delete";

/** A row change. Updates carry the previous and new rows in order. */
export interface TableChange<Row extends object> {
	readonly kind: TableChangeKind;
	readonly row: Row;
}

/** An aggregate column in a grouped table. COUNT without a column counts rows. */
export interface TableAggregate<Column extends string = string> {
	readonly function: SqlAggregateFunction;
	readonly column?: Column;
	/** Multiple columns for COUNT DISTINCT. */
	readonly columns?: readonly Column[];
	/** Aggregate each distinct non-null value once. */
	readonly distinct?: boolean;
	readonly as: string;
}

/** Grouping and aggregate columns for a table. */
export interface TableAggregation<Column extends string = string> {
	readonly groupBy: readonly Column[];
	readonly aggregates: readonly TableAggregate<Column>[];
	readonly parallelism?: number;
	/** Stable operator ID for checkpoint and savepoint restoration. */
	readonly uid?: string;
}

type ColumnValue<Row, Aggregate> = Aggregate extends {
	readonly column: infer Column;
}
	? Column extends keyof Row
		? NonNullable<Row[Column]>
		: unknown
	: unknown;

type NumericSum<Value> =
	| (Extract<Value, number> extends never ? never : number)
	| (Extract<Value, bigint> extends never ? never : bigint);

type AggregateResultValue<Row, Aggregate> = Aggregate extends {
	readonly function: "count";
}
	? number
	: Aggregate extends { readonly function: "avg" }
		? number | null
		: Aggregate extends { readonly function: "sum" }
			?
					| (unknown extends ColumnValue<Row, Aggregate>
							? number | bigint
							: NumericSum<ColumnValue<Row, Aggregate>>)
					| null
			: Aggregate extends { readonly function: "min" | "max" }
				? ColumnValue<Row, Aggregate> | null
				: unknown;

/** The row produced by a typed table aggregation. */
export type TableAggregationResult<
	Row extends object,
	Options extends TableAggregation<keyof Row & string>,
> = {
	[Column in Extract<
		Options["groupBy"][number],
		keyof Row
	>]-?: undefined extends Row[Column]
		? Exclude<Row[Column], undefined> | null
		: Row[Column];
} & {
	[Aggregate in Options["aggregates"][number] as Aggregate["as"]]: AggregateResultValue<
		Row,
		Aggregate
	>;
};

type SqlScalar = string | number | bigint | boolean;

interface ExtremumEntry {
	readonly index: number;
	readonly value: SqlScalar;
	readonly count: number;
}

type ExtremumStore = Pick<
	MapState<string, ExtremumEntry>,
	"get" | "put" | "remove" | "entriesWhere"
>;

interface AggregateValue {
	count: number;
	sum?: number | bigint;
	extreme?: SqlScalar;
}

interface GroupState {
	readonly signature: string;
	readonly key: readonly (SqlScalar | null)[];
	rows: number;
	values: AggregateValue[];
}

type AggregateInput =
	| TableChange<Record<string, unknown>>
	| { readonly kind: "initialize" };

export type AppendWindowState = GroupState | undefined;

/** Converts a parsed SQL aggregate to a table aggregate. */
export function tableAggregateProjection(
	{ aggregate, column, columns, distinct }: SqlAggregateProjection,
	as: string,
): TableAggregate {
	return {
		function: aggregate,
		...(column !== undefined && { column }),
		...(columns && { columns }),
		...(distinct && { distinct }),
		as,
	};
}

/** Adds an insert to a fixed window without retaining its input rows. */
export function appendWindowRow(
	state: AppendWindowState,
	row: Record<string, unknown>,
	groupBy: readonly string[],
	aggregates: readonly TableAggregate[],
): GroupState {
	const current = state ?? {
		signature: "window",
		key: groupBy.map((column) => groupValue(row, column)),
		rows: 0,
		values: aggregates.map(() => ({ count: 0 })),
	};
	current.rows += 1;
	// Inserts only need the current extreme. The temporary store can be discarded.
	const store = memoryExtrema(new Map());
	for (let index = 0; index < aggregates.length; index++) {
		const aggregate = aggregates[index]!;
		const value =
			aggregate.column === undefined ? 1 : readSqlColumn(row, aggregate.column);
		updateAggregate(
			current.values[index]!,
			aggregate.function,
			value,
			true,
			store,
			index,
		);
	}
	return current;
}

/** Formats the result of a nonempty fixed window. */
export function appendWindowResult(
	state: AppendWindowState,
	groupBy: readonly string[],
	aggregates: readonly TableAggregate[],
): Record<string, unknown> {
	if (!state) throw new Error("Cannot emit an empty window");
	return resultRow(groupBy, aggregates, state);
}

function memoryExtrema(extrema: Map<string, ExtremumEntry>): ExtremumStore {
	return {
		get: (key) => extrema.get(key),
		put: (key, value) => {
			extrema.set(key, value);
		},
		remove: (key) => {
			extrema.delete(key);
		},
		*entriesWhere(predicate) {
			for (const [key, value] of extrema)
				if (predicate(key, value)) yield [key, value] as const;
		},
	};
}

/** Computes final groups when a window closes. */
export function aggregateWindowChanges(
	changes: Iterable<TableChange<Record<string, unknown>>>,
	groupBy: readonly string[],
	aggregates: readonly TableAggregate[],
): Record<string, unknown>[] {
	const groups = new Map<
		string,
		{ state: GroupState; extrema: Map<string, ExtremumEntry> }
	>();
	for (const change of changes) {
		assertTableChange(change);
		const key = groupBy.map((column) => groupValue(change.row, column));
		const token = keyedValueToken(key.map(normalizeNumeric));
		let group = groups.get(token);
		const positive = change.kind === "insert" || change.kind === "update-after";
		if (!group) {
			if (!positive)
				throw new TableQueryError("Cannot retract a missing window group");
			group = {
				state: {
					signature: "window",
					key,
					rows: 0,
					values: aggregates.map(() => ({ count: 0 })),
				},
				extrema: new Map(),
			};
			groups.set(token, group);
		}
		const { state, extrema } = group;
		const store = memoryExtrema(extrema);
		state.rows += positive ? 1 : -1;
		for (let index = 0; index < aggregates.length; index += 1) {
			const aggregate = aggregates[index]!;
			updateTableAggregate(
				state.values[index]!,
				aggregate,
				change.row,
				positive,
				store,
				index,
			);
		}
		if (state.rows === 0) groups.delete(token);
	}
	return [...groups.values()].map(({ state }) =>
		resultRow(groupBy, aggregates, state),
	);
}

/** Builds a checkpointed, retractable aggregation over row changes. */
export function aggregateTable(
	input: DataStream<TableChange<Record<string, unknown>>>,
	options: TableAggregation,
): DataStream<TableChange<Record<string, unknown>>> {
	validateAggregation(options);
	const groupBy = [...options.groupBy];
	const aggregates = options.aggregates.map((aggregate) => ({ ...aggregate }));
	const signature = JSON.stringify([
		groupBy,
		aggregates.map(({ function: fn, column, columns, distinct, as }) => [
			fn,
			column ?? null,
			as,
			...(distinct ? [true, columns ?? null] : []),
		]),
	]);
	const global = groupBy.length === 0;
	if (
		global &&
		options.parallelism !== undefined &&
		options.parallelism !== 1
	) {
		throw new RangeError("Global table aggregation requires parallelism 1");
	}
	const descriptor = new ValueStateDescriptor<GroupState>("table-aggregate");
	const extremaDescriptor = new MapStateDescriptor<string, ExtremumEntry>(
		"table-aggregate-extrema",
	);
	let source: DataStream<AggregateInput> = input as DataStream<AggregateInput>;
	if (global) {
		const environment = input.environment;
		const node = environment.addTransform<
			TableChange<Record<string, unknown>>,
			AggregateInput
		>(input.nodeId, "Initialize Global Aggregate", async function* (records) {
			// The global group exists even when the input is empty. On restore,
			// the keyed state already contains it and initialization is a no-op.
			yield { value: { kind: "initialize" }, timestamp: undefined };
			for await (const record of records) yield record;
		});
		source = environment.stream<AggregateInput>(node);
	}
	const keyed = source.keyBySync((change) => {
		if (change.kind === "initialize") return [];
		assertTableChange(change);
		return groupBy.map((column) =>
			normalizeNumeric(groupValue(change.row, column)),
		);
	});
	// KeyedStream.setParallelism returns a new stream.
	const partitioned =
		options.parallelism === undefined
			? keyed
			: keyed.setParallelism(options.parallelism);
	const result = partitioned.process<TableChange<Record<string, unknown>>>(
		() => {
			let state: ValueState<GroupState>;
			let extrema: MapState<string, ExtremumEntry>;
			return {
				open(context) {
					state = context.getState(descriptor);
					extrema = context.getMapState(extremaDescriptor);
				},
				processElement(change, _context, output) {
					const previous = state.value();
					if (previous && previous.signature !== signature) {
						throw new TableQueryError(
							"Restored table aggregate has a different definition",
						);
					}
					if (change.kind === "initialize") {
						if (!previous) {
							const initial = {
								signature,
								key: [],
								rows: 0,
								values: aggregates.map(() => ({ count: 0 })),
							};
							state.update(initial);
							output.collect({
								kind: "insert",
								row: resultRow(groupBy, aggregates, initial),
							});
						}
						return;
					}
					assertTableChange(change);
					const positive =
						change.kind === "insert" || change.kind === "update-after";
					if (!positive && !previous)
						throw new TableQueryError("Cannot retract a missing group");
					const current: GroupState = previous ?? {
						signature,
						key: groupBy.map((column) => groupValue(change.row, column)),
						rows: 0,
						values: aggregates.map(() => ({ count: 0 })),
					};
					const before = previous
						? resultRow(groupBy, aggregates, previous)
						: undefined;
					current.rows += positive ? 1 : -1;
					if (current.rows < 0)
						throw new TableQueryError("Cannot retract a missing row");
					for (let index = 0; index < aggregates.length; index += 1) {
						const aggregate = aggregates[index]!;
						updateTableAggregate(
							current.values[index]!,
							aggregate,
							change.row,
							positive,
							extrema,
							index,
						);
					}
					if (current.rows === 0 && !global) {
						state.clear();
						extrema.clear();
						if (before) output.collect({ kind: "delete", row: before });
						return;
					}
					state.update(current);
					if (before && aggregates.length === 0) return;
					const after = resultRow(groupBy, aggregates, current);
					if (before) output.collect({ kind: "update-before", row: before });
					output.collect({
						kind: before ? "update-after" : "insert",
						row: after,
					});
				},
			};
		},
		"Table Aggregate",
	);
	return options.uid === undefined ? result : result.uid(options.uid);
}

function validateAggregation(options: TableAggregation): void {
	if (
		!options ||
		!Array.isArray(options.groupBy) ||
		!Array.isArray(options.aggregates)
	) {
		throw new TypeError(
			"Table aggregation requires grouping and aggregate columns",
		);
	}
	if (options.groupBy.length === 0 && options.aggregates.length === 0) {
		throw new TypeError("Table aggregation requires at least one column");
	}
	const names = new Set<string>();
	for (const column of options.groupBy) {
		if (typeof column !== "string" || !column || names.has(column)) {
			throw new TypeError(
				"Grouping columns must be distinct non-empty strings",
			);
		}
		names.add(column);
	}
	for (const aggregate of options.aggregates) {
		if (
			!aggregate ||
			!["count", "sum", "avg", "min", "max"].includes(aggregate.function) ||
			typeof aggregate.as !== "string" ||
			!aggregate.as ||
			names.has(aggregate.as) ||
			(aggregate.distinct !== undefined &&
				typeof aggregate.distinct !== "boolean") ||
			(aggregate.distinct &&
				aggregate.column === undefined &&
				aggregate.columns === undefined) ||
			(aggregate.columns !== undefined &&
				(!aggregate.distinct ||
					aggregate.function !== "count" ||
					aggregate.column !== undefined ||
					!Array.isArray(aggregate.columns) ||
					aggregate.columns.length < 2 ||
					aggregate.columns.some(
						(column: unknown) => typeof column !== "string" || !column,
					))) ||
			(aggregate.column === undefined &&
				aggregate.columns === undefined &&
				aggregate.function !== "count") ||
			(aggregate.column !== undefined &&
				(typeof aggregate.column !== "string" || !aggregate.column))
		) {
			throw new TypeError("Invalid or duplicate table aggregate");
		}
		names.add(aggregate.as);
	}
}

export function assertTableChange<Row extends object>(
	change: TableChange<Row>,
): void {
	if (
		!change?.row ||
		typeof change.row !== "object" ||
		Array.isArray(change.row) ||
		!["insert", "update-before", "update-after", "delete"].includes(change.kind)
	) {
		throw new TableQueryError("Invalid table change");
	}
}

function groupValue(
	row: Record<string, unknown>,
	column: string,
): SqlScalar | null {
	const value = readSqlColumn(row, column);
	if (value == null) return null;
	if (!["string", "number", "bigint", "boolean"].includes(typeof value)) {
		throw new TableQueryError("Grouping columns must contain scalar values");
	}
	return value as SqlScalar;
}

/** SQL compares integral numbers and bigints by value. */
export function normalizeNumeric(value: unknown): unknown {
	return typeof value === "number" && Number.isInteger(value)
		? BigInt(value)
		: value;
}

function updateTableAggregate(
	state: AggregateValue,
	aggregate: TableAggregate,
	row: Record<string, unknown>,
	positive: boolean,
	extrema: ExtremumStore,
	index: number,
): void {
	const value =
		aggregate.column === undefined ? 1 : readSqlColumn(row, aggregate.column);
	if (aggregate.distinct) {
		const values = aggregate.columns?.map((column) =>
			readSqlColumn(row, column),
		) ?? [value];
		if (values.some((item) => item == null)) return;
		const token = `distinct:${index}:${keyedValueToken(values.map(normalizeNumeric))}`;
		const entry = extrema.get(token);
		if (positive && entry) {
			extrema.put(token, { ...entry, count: entry.count + 1 });
			return;
		}
		if (!positive) {
			if (!entry)
				throw new TableQueryError("Cannot retract a missing distinct value");
			if (entry.count > 1) {
				extrema.put(token, { ...entry, count: entry.count - 1 });
				return;
			}
			extrema.remove(token);
		} else extrema.put(token, { index, value: token, count: 1 });
	}
	updateAggregate(state, aggregate.function, value, positive, extrema, index);
}

function updateAggregate(
	state: AggregateValue,
	fn: SqlAggregateFunction,
	value: unknown,
	positive: boolean,
	extrema: ExtremumStore,
	index: number,
): void {
	if (value == null) return;
	const delta = positive ? 1 : -1;
	if (fn === "count") {
		state.count += delta;
	} else if (fn === "sum" || fn === "avg") {
		if (
			(typeof value !== "number" && typeof value !== "bigint") ||
			(typeof value === "number" && !Number.isFinite(value))
		) {
			throw new TableQueryError("SUM and AVG require finite numeric values");
		}
		if (state.sum !== undefined && typeof state.sum !== typeof value) {
			throw new TableQueryError(
				"SUM and AVG require one numeric type per group",
			);
		}
		if (typeof value === "bigint")
			state.sum =
				((state.sum as bigint | undefined) ?? 0n) + BigInt(delta) * value;
		else state.sum = ((state.sum as number | undefined) ?? 0) + delta * value;
		state.count += delta;
		if (state.count === 0) delete state.sum;
	} else {
		updateExtremum(state, fn, value, positive, extrema, index);
		state.count += delta;
	}
	if (state.count < 0)
		throw new TableQueryError("Cannot retract a missing aggregate value");
}

function updateExtremum(
	state: AggregateValue,
	fn: "min" | "max",
	value: unknown,
	positive: boolean,
	extrema: ExtremumStore,
	index: number,
): void {
	if (
		!["string", "number", "bigint", "boolean"].includes(typeof value) ||
		(typeof value === "number" && Number.isNaN(value))
	) {
		throw new TableQueryError("MIN and MAX require ordered scalar values");
	}
	const scalar = value as SqlScalar;
	const scalarType = (item: unknown) =>
		typeof item === "bigint" ? "number" : typeof item;
	if (
		state.extreme !== undefined &&
		scalarType(state.extreme) !== scalarType(scalar)
	) {
		throw new TableQueryError("MIN and MAX require one scalar type per group");
	}
	const valueToken = keyedValueToken(normalizeNumeric(scalar));
	const token = `${index}:${valueToken}`;
	const entry = extrema.get(token);
	if (positive) {
		extrema.put(token, {
			index,
			value: entry?.value ?? scalar,
			count: (entry?.count ?? 0) + 1,
		});
		if (
			state.extreme === undefined ||
			isMoreExtreme(fn, scalar, state.extreme)
		) {
			state.extreme = scalar;
		}
		return;
	}
	if (!entry) {
		throw new TableQueryError("Cannot retract a missing aggregate value");
	}
	if (entry.count > 1) {
		extrema.put(token, { ...entry, count: entry.count - 1 });
		return;
	}
	extrema.remove(token);
	if (
		state.extreme !== undefined &&
		keyedValueToken(normalizeNumeric(state.extreme)) === valueToken
	) {
		delete state.extreme;
		for (const [, remaining] of extrema.entriesWhere(
			(key, item) => item.index === index && !key.startsWith("distinct:"),
		)) {
			if (
				state.extreme === undefined ||
				isMoreExtreme(fn, remaining.value, state.extreme)
			) {
				state.extreme = remaining.value;
			}
		}
	}
}

/** Values have already been checked to share a SQL scalar type. */
function isMoreExtreme(
	fn: "min" | "max",
	value: SqlScalar,
	current: SqlScalar,
): boolean {
	return fn === "min"
		? (value as number) < (current as number)
		: (value as number) > (current as number);
}

function resultRow(
	groupBy: readonly string[],
	aggregates: readonly TableAggregate[],
	state: GroupState,
): Record<string, unknown> {
	const row: Record<string, unknown> = {};
	const put = (name: string, value: unknown) =>
		Object.defineProperty(row, name, {
			value,
			enumerable: true,
			writable: true,
			configurable: true,
		});
	groupBy.forEach((column, index) => {
		put(column, state.key[index]);
	});
	aggregates.forEach((aggregate, index) => {
		const value = state.values[index]!;
		let result: unknown = null;
		switch (aggregate.function) {
			case "count":
				result = value.count;
				break;
			case "sum":
				result = value.sum ?? null;
				break;
			case "avg":
				result = value.count ? Number(value.sum) / value.count : null;
				break;
			case "min":
			case "max":
				result = value.extreme ?? null;
				break;
		}
		put(aggregate.as, result);
	});
	return row;
}
