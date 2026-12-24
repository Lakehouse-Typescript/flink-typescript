import type { DataStream } from "./data-stream.js";
import {
	keyedValueToken,
	ownedValueState,
	MapStateDescriptor,
	ValueStateDescriptor,
	type MapState,
	type ValueState,
} from "./managed-state.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import {
	compareDecimalNumbers,
	decimalArithmetic,
	decimalDifference,
	decimalSum,
	formatSqlDecimal,
	isSqlDecimal,
	sqlDecimal,
	type SqlDecimal,
} from "./sql-decimal.js";
import { serializeSqlJson } from "./table-json.js";
import {
	sqlIntegerBits,
	type SqlColumnTypes,
	type SqlNumericType,
} from "./table-sql-number.js";
import {
	readSqlColumn,
	sqlAggregateInputType,
	sqlAggregateNumericType,
	TableQueryError,
} from "./table-sql.js";
import type {
	SqlAggregateFilter,
	SqlAggregateFunction,
	SqlAggregateInput,
	SqlAggregateProjection,
	SqlGroupingSets,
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

/** Functions available to typed table aggregations. */
export type TableAggregateKind = SqlAggregateFunction | "sum0";

/** An aggregate column in a grouped table. COUNT without a column counts rows. */
export interface TableAggregate<Column extends string = string> {
	/** @internal Numeric type of the input to a SQL aggregate. */
	readonly numericType?: SqlNumericType;
	/** @internal Preserve the result type for an enclosing SQL expression. */
	readonly arithmetic?: true;
	/**
	 * @internal Sum with SQL types: integers exactly, as bigints past the safe
	 * range, and mixed inputs in their common type.
	 */
	readonly sqlSum?: true;
	readonly function: TableAggregateKind;
	readonly column?: Column;
	/** Separator for `listagg`; defaults to `,`. */
	readonly separator?: string;
	/** Column used as the `listagg` separator for each input row. */
	readonly separatorColumn?: Column;
	/** The key column for `json_objectagg`. */
	readonly keyColumn?: Column;
	/** Percentage, or array of percentages, for `percentile`. */
	readonly percentage?: number | readonly number[];
	/** Column containing percentile values. */
	readonly percentageColumn?: Column;
	/** Constant integer frequency for `percentile`; defaults to one. */
	readonly frequency?: number | bigint | null;
	/** Frequency column for `percentile`. */
	readonly frequencyColumn?: Column;
	/** Multiple columns for COUNT DISTINCT. */
	readonly columns?: readonly Column[];
	/** Aggregate each distinct value once; NULL handling follows the function. */
	readonly distinct?: boolean;
	/** Skip SQL NULL values for `array_agg`. */
	readonly ignoreNulls?: boolean;
	/** @internal */
	readonly expression?: SqlAggregateInput;
	/** @internal */
	readonly percentageExpression?: SqlAggregateInput;
	/** @internal */
	readonly frequencyExpression?: SqlAggregateInput;
	/** @internal */
	readonly separatorExpression?: SqlAggregateInput;
	/** @internal */
	readonly keyExpression?: SqlAggregateInput;
	/** JSON aggregate behavior for SQL NULL values. */
	readonly onNull?: "NULL" | "ABSENT";
	/** @internal */
	readonly filter?: SqlAggregateFilter;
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
	| (Extract<Value, bigint> extends never ? never : bigint)
	| (Extract<Value, SqlDecimal> extends never ? never : SqlDecimal);

type Sum0Result<Row, Aggregate> =
	unknown extends ColumnValue<Row, Aggregate>
		? number | bigint | SqlDecimal
		: Extract<ColumnValue<Row, Aggregate>, SqlDecimal> extends never
			? Extract<ColumnValue<Row, Aggregate>, bigint> extends never
				? number
				: number | bigint
			: number | bigint | SqlDecimal;

type PercentileResult<Row, Aggregate> = Aggregate extends {
	readonly percentage: readonly number[];
}
	? number[] | null
	: Aggregate extends { readonly percentage: number }
		?
				| (Extract<ColumnValue<Row, Aggregate>, SqlDecimal> extends never
						? number
						: SqlDecimal)
				| null
		: Aggregate extends { readonly percentageColumn: infer Column }
			? Column extends keyof Row
				? NonNullable<Row[Column]> extends readonly unknown[]
					? number[] | null
					: NonNullable<Row[Column]> extends number | bigint
						? number | null
						: number | number[] | null
				: number | number[] | null
			: number | number[] | null;

type AggregateResultValue<Row, Aggregate> = Aggregate extends {
	readonly function: "count";
}
	? number
	: Aggregate extends { readonly function: "collect" }
		? Map<ColumnValue<Row, Aggregate>, number>
		: Aggregate extends { readonly function: "first_value" | "last_value" }
			? ColumnValue<Row, Aggregate> | null
			: Aggregate extends { readonly function: "percentile" }
				? PercentileResult<Row, Aggregate>
				: Aggregate extends { readonly function: "sum0" }
					? Sum0Result<Row, Aggregate>
					: Aggregate extends { readonly function: "listagg" }
						? string | null
						: Aggregate extends { readonly function: "array_agg" }
							? Aggregate extends { readonly ignoreNulls: true }
								? Array<ColumnValue<Row, Aggregate>> | null
								: Array<ColumnValue<Row, Aggregate> | null> | null
							: Aggregate extends {
										readonly function:
											| "stddev_pop"
											| "stddev_samp"
											| "var_pop"
											| "var_samp";
									}
								? number | null
								: Aggregate extends {
											readonly function: "json_arrayagg" | "json_objectagg";
										}
									? string
									: Aggregate extends { readonly function: "avg" }
										? number | null
										: Aggregate extends { readonly function: "sum" }
											?
													| (unknown extends ColumnValue<Row, Aggregate>
															? number | bigint | SqlDecimal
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

type SqlScalar = string | number | bigint | boolean | Date | SqlDecimal;

interface ExtremumEntry {
	readonly index: number;
	readonly value: SqlScalar;
	readonly count: number;
}

interface ArrayAggregateItem {
	readonly token: string;
	readonly distinctToken?: string;
	readonly value: unknown;
	ordinal?: bigint;
	count?: number;
}

interface DistinctArrayFirst {
	readonly ordinal: bigint;
	readonly value: unknown;
}

interface ListAggregateItem {
	readonly value: string;
	readonly separator: string | null;
}

interface CollectAggregateItem {
	readonly value: unknown;
	count: number;
}

interface FirstLastAggregateItem {
	readonly token: string;
	readonly value: unknown;
}

interface PercentileAggregateItem {
	readonly value: number;
	count: bigint;
}

type ExtremumStore = Pick<
	MapState<string, ExtremumEntry>,
	"get" | "put" | "remove" | "entriesWhere"
>;

interface AggregateValue {
	count: number;
	floatingCount?: number;
	integerBits?: 8 | 16 | 32 | 64;
	sum?: number | bigint | SqlDecimal;
	extreme?: SqlScalar;
	arrayAggItems?: ArrayAggregateItem[];
	arrayAggDistinctCounts?: Map<string, number>;
	arrayAggDistinctFirst?: Map<string, DistinctArrayFirst>;
	arrayAggNextOrdinal?: bigint;
	arrayAggAppendOnly?: boolean;
	listAggItems?: ListAggregateItem[];
	collectItems?: Map<string, CollectAggregateItem>;
	firstLastItems?: FirstLastAggregateItem[];
	firstValue?: unknown;
	lastValue?: unknown;
	percentilePercentages?: number[];
	percentileKind?: "scalar" | "array";
	percentileItems?: Map<string, PercentileAggregateItem>;
	varianceOrigin?: number | bigint | SqlDecimal;
	varianceNonFiniteCount?: number;
	mean?: number;
	m2?: number;
	jsonArrayItems?: { readonly ordinal: number; readonly value: string }[];
	jsonArrayNextOrdinal?: number;
	jsonObjectEntries?: { readonly key: string; readonly value: string }[];
}

interface GroupState {
	readonly signature: string;
	readonly key: readonly (SqlScalar | null)[];
	rows: number;
	values: AggregateValue[];
}

type AggregateInput =
	| (TableChange<Record<string, unknown>> & { readonly groupingIndex?: number })
	| { readonly kind: "initialize"; readonly groupingIndex?: number }
	| { readonly kind: "initialize-definition" };

export type AppendWindowState = GroupState | undefined;

/** State for an ordered frame, including values needed for retractions. */
export interface OverAccumulator {
	readonly values: AggregateValue[];
	readonly extrema: Map<string, ExtremumEntry>;
}

export function createOverAccumulator(
	aggregates: readonly TableAggregate[],
): OverAccumulator {
	return { values: aggregates.map(() => ({ count: 0 })), extrema: new Map() };
}

export function updateOverAccumulator(
	state: OverAccumulator,
	aggregates: readonly TableAggregate[],
	row: Record<string, unknown>,
	positive: boolean,
	retractable: boolean,
): void {
	const retained = memoryExtrema(state.extrema);
	const appendOnly = memoryExtrema(new Map());
	for (const [index, aggregate] of aggregates.entries()) {
		if (
			aggregate.function === "json_arrayagg" ||
			aggregate.function === "json_objectagg"
		)
			throw new TableQueryError(
				"JSON_ARRAYAGG and JSON_OBJECTAGG do not support OVER windows",
			);
		const value = state.values[index]!;
		if (
			!retractable &&
			positive &&
			!aggregate.distinct &&
			(aggregate.function === "first_value" ||
				aggregate.function === "last_value")
		) {
			if (!aggregate.filter || aggregate.filter.evaluate(row))
				updateFirstLastAppendOnly(
					value,
					aggregate.function,
					aggregateInputValue(aggregate, row),
				);
			continue;
		}
		if (
			!retractable &&
			!aggregate.distinct &&
			!aggregate.filter &&
			aggregate.function !== "array_agg" &&
			aggregate.function !== "listagg" &&
			aggregate.function !== "collect" &&
			aggregate.function !== "percentile" &&
			aggregate.function !== "first_value" &&
			aggregate.function !== "last_value"
		) {
			const input = aggregateInputWithMetadata(aggregate, row);
			if (aggregate.arithmetic) trackInputType(value, input);
			updateAggregate(
				value,
				aggregate.function,
				input.value,
				positive,
				appendOnly,
				index,
				aggregate.sqlSum === true,
				input.integer === false,
			);
		} else
			updateTableAggregate(
				value,
				aggregate,
				row,
				positive,
				retained,
				index,
				retractable,
			);
	}
}

export function overAccumulatorResult(
	state: OverAccumulator,
	aggregates: readonly TableAggregate[],
): Record<string, unknown> {
	return resultRow([], aggregates, {
		signature: "over",
		key: [],
		rows: 0,
		values: state.values,
	});
}

/**
 * Converts parsed SQL aggregates to table aggregates. Records the type of each
 * result under its alias, for the expressions that read it.
 */
export function tableAggregateProjections(
	projections: readonly SqlAggregateProjection[],
	types: SqlColumnTypes | undefined,
): TableAggregate[] {
	return projections.map((projection) => {
		const numericType = sqlAggregateInputType(projection, types);
		types?.set(projection.alias, sqlAggregateNumericType(projection, types));
		return {
			...tableAggregateProjection(projection, projection.alias),
			...(numericType && { numericType }),
		};
	});
}

function tableAggregateProjection(
	{
		aggregate,
		column,
		columns,
		distinct,
		expression,
		percentageExpression,
		frequencyExpression,
		keyExpression,
		separatorExpression,
		ignoreNulls,
		onNull,
		filter,
		arithmetic,
	}: SqlAggregateProjection,
	as: string,
): TableAggregate {
	return {
		function: aggregate,
		sqlSum: true,
		...(arithmetic && { arithmetic }),
		...(column !== undefined && { column }),
		...(columns && { columns }),
		...(distinct && { distinct }),
		...(expression && { expression }),
		...(percentageExpression && { percentageExpression }),
		...(frequencyExpression && { frequencyExpression }),
		...(separatorExpression && { separatorExpression }),
		...(keyExpression && { keyExpression }),
		...(ignoreNulls && { ignoreNulls }),
		...(onNull && { onNull }),
		...(filter && { filter }),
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
		updateTableAggregate(
			current.values[index]!,
			aggregate,
			row,
			true,
			store,
			index,
			false,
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
	emitEmptyGlobal = false,
	grouping?: SqlGroupingSets,
): Record<string, unknown>[] {
	const groups = new Map<
		string,
		{ state: GroupState; extrema: Map<string, ExtremumEntry>; index: number }
	>();
	const sets = grouping?.sets ?? [groupBy];
	function newGroup(key: GroupState["key"], index: number) {
		return {
			state: {
				signature: "window",
				key,
				rows: 0,
				values: aggregates.map(() => ({ count: 0 })),
			},
			extrema: new Map<string, ExtremumEntry>(),
			index,
		};
	}
	if (emitEmptyGlobal)
		for (const [index, set] of sets.entries())
			if (!set.length) {
				const key = groupBy.map(() => null);
				groups.set(
					keyedValueToken([...(grouping ? [index] : []), ...key]),
					newGroup(key, index),
				);
			}
	for (const change of changes) {
		assertTableChange(change);
		const row = groupingInputRow(change.row, grouping);
		for (const [index, set] of sets.entries()) {
			const key = groupBy.map((column) =>
				!grouping || set.includes(column) ? groupValue(row, column) : null,
			);
			const token = keyedValueToken([
				...(grouping ? [index] : []),
				...key.map(normalizeNumeric),
			]);
			let group = groups.get(token);
			const positive =
				change.kind === "insert" || change.kind === "update-after";
			if (!group) {
				if (!positive)
					throw new TableQueryError("Cannot retract a missing window group");
				group = newGroup(key, index);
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
			if (state.rows === 0 && !(emitEmptyGlobal && !set.length))
				groups.delete(token);
		}
	}
	return [...groups.values()].map(({ state, index }) => {
		const row = resultRow(groupBy, aggregates, state);
		if (grouping) putGroupingIndex(row, grouping.marker, index);
		return row;
	});
}

/** Builds a checkpointed, retractable aggregation over row changes. */
export function aggregateTable(
	input: DataStream<TableChange<Record<string, unknown>>>,
	options: TableAggregation,
	grouping?: SqlGroupingSets,
	retractable = true,
): DataStream<TableChange<Record<string, unknown>>> {
	validateAggregation(options, grouping);
	const groupBy = [...options.groupBy];
	const aggregates = options.aggregates.map((aggregate) => ({
		...aggregate,
		...(Array.isArray(aggregate.percentage) && {
			percentage: [...aggregate.percentage],
		}),
	}));
	const definition = tableAggregateSignature(groupBy, aggregates);
	const signature = grouping
		? JSON.stringify([definition, grouping])
		: definition;
	const global = !grouping && groupBy.length === 0;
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
	const source = grouping
		? expandGroupingSets(input, grouping)
		: initializeGlobalAggregate(input, global);
	const key = (row: Record<string, unknown>, index?: number) =>
		groupBy.map((column) =>
			grouping && !grouping.sets[index!]!.includes(column)
				? null
				: groupValue(row, column),
		);
	const resultRowFor = (state: GroupState, index?: number) => {
		const row = resultRow(groupBy, aggregates, state);
		if (grouping) putGroupingIndex(row, grouping.marker, index!);
		return row;
	};
	const keyed = source.keyBySync((change) => {
		if (change.kind === "initialize-definition") return ["grouping-definition"];
		if (change.kind === "initialize")
			return grouping ? [change.groupingIndex, ...groupBy.map(() => null)] : [];
		assertTableChange(change);
		return [
			...(grouping ? [change.groupingIndex] : []),
			...key(change.row, change.groupingIndex).map(normalizeNumeric),
		];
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
					state = ownedValueState(context, descriptor);
					extrema = context.getMapState(extremaDescriptor);
				},
				processElement(change, _context, output) {
					const previous = state.value();
					if (previous && previous.signature !== signature) {
						throw new TableQueryError(
							"Restored table aggregate has a different definition",
						);
					}
					if (change.kind === "initialize-definition") {
						if (!previous)
							state.update({ signature, key: [], rows: 0, values: [] });
						return;
					}
					if (change.kind === "initialize") {
						if (!previous) {
							const initial = {
								signature,
								key: grouping ? groupBy.map(() => null) : [],
								rows: 0,
								values: aggregates.map(() => ({ count: 0 })),
							};
							state.update(initial);
							output.collect({
								kind: "insert",
								row: resultRowFor(initial, change.groupingIndex),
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
						key: cloneCheckpointState(key(change.row, change.groupingIndex)),
						rows: 0,
						values: aggregates.map(() => ({ count: 0 })),
					};
					const before = previous
						? resultRowFor(previous, change.groupingIndex)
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
							retractable,
						);
					}
					const keepEmpty =
						global ||
						(grouping && grouping.sets[change.groupingIndex!]!.length === 0);
					if (current.rows === 0 && !keepEmpty) {
						state.clear();
						extrema.clear();
						if (before) output.collect({ kind: "delete", row: before });
						return;
					}
					state.update(current);
					if (before && aggregates.length === 0) return;
					const after = resultRowFor(current, change.groupingIndex);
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

function tableAggregateSignature(
	groupBy: readonly string[],
	aggregates: readonly TableAggregate[],
): string {
	return JSON.stringify([
		groupBy,
		aggregates.map(
			({
				function: fn,
				column,
				separator,
				separatorColumn,
				keyColumn,
				percentage,
				percentageColumn,
				frequency,
				frequencyColumn,
				columns,
				distinct,
				expression,
				percentageExpression,
				frequencyExpression,
				separatorExpression,
				keyExpression,
				ignoreNulls,
				onNull,
				filter,
				as,
			}) => [
				fn,
				column ?? null,
				separator ?? null,
				separatorColumn ?? null,
				keyColumn ?? null,
				as,
				...(distinct ? [true, columns ?? null] : []),
				...(expression ? [expression.definition] : []),
				...(separatorExpression
					? [{ separator: separatorExpression.definition }]
					: []),
				...(keyExpression ? [{ key: keyExpression.definition }] : []),
				...(ignoreNulls ? [{ ignoreNulls: true }] : []),
				...(onNull ? [{ onNull }] : []),
				...(filter ? [{ filter: filter.definition }] : []),
				...(fn === "percentile"
					? [
							{
								percentage: percentage ?? null,
								percentageColumn: percentageColumn ?? null,
								frequency: percentileFrequencySignature(frequency),
								frequencyColumn: frequencyColumn ?? null,
								percentageExpression: percentageExpression?.definition ?? null,
								frequencyExpression: frequencyExpression?.definition ?? null,
							},
						]
					: []),
			],
		),
	]);
}

function putGroupingIndex(
	row: Record<string, unknown>,
	marker: string,
	index: number,
): void {
	Object.defineProperty(row, marker, {
		value: index,
		enumerable: true,
		writable: true,
		configurable: true,
	});
}

function groupingInputRow(
	row: Record<string, unknown>,
	grouping: SqlGroupingSets | undefined,
): Record<string, unknown> {
	if (!grouping?.expressions?.length) return row;
	const result = { ...row };
	for (const expression of grouping.expressions)
		result[expression.column] = expression.evaluate(row);
	return result;
}

function expandGroupingSets(
	input: DataStream<TableChange<Record<string, unknown>>>,
	grouping: SqlGroupingSets,
): DataStream<AggregateInput> {
	const environment = input.environment;
	const node = environment.addTransform<
		TableChange<Record<string, unknown>>,
		AggregateInput
	>(input.nodeId, "Expand Grouping Sets", async function* (records) {
		yield { value: { kind: "initialize-definition" }, timestamp: undefined };
		for (const [groupingIndex, set] of grouping.sets.entries())
			if (!set.length)
				yield {
					value: { kind: "initialize", groupingIndex },
					timestamp: undefined,
				};
		for await (const record of records) {
			if ("kind" in record) {
				yield record;
				continue;
			}
			assertTableChange(record.value);
			const row = groupingInputRow(record.value.row, grouping);
			for (
				let groupingIndex = 0;
				groupingIndex < grouping.sets.length;
				groupingIndex++
			)
				yield { ...record, value: { ...record.value, row, groupingIndex } };
		}
	});
	return environment.stream<AggregateInput>(node);
}

function initializeGlobalAggregate(
	input: DataStream<TableChange<Record<string, unknown>>>,
	global: boolean,
): DataStream<AggregateInput> {
	if (!global) return input as DataStream<AggregateInput>;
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
	return environment.stream<AggregateInput>(node);
}

function validateAggregation(
	options: TableAggregation,
	grouping?: SqlGroupingSets,
): void {
	if (
		!options ||
		!Array.isArray(options.groupBy) ||
		!Array.isArray(options.aggregates)
	) {
		throw new TypeError(
			"Table aggregation requires grouping and aggregate columns",
		);
	}
	if (
		!grouping &&
		options.groupBy.length === 0 &&
		options.aggregates.length === 0
	) {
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
	for (const aggregate of options.aggregates)
		validateTableAggregate(aggregate, names);
}

function validateTableAggregate(
	aggregate: TableAggregate,
	names: Set<string>,
): void {
	const isListAgg = aggregate?.function === "listagg";
	const isArray = aggregate?.function === "array_agg";
	const isJsonArray = aggregate?.function === "json_arrayagg";
	const isJsonObject = aggregate?.function === "json_objectagg";
	const isPercentile = aggregate?.function === "percentile";
	const isFirstLast =
		aggregate?.function === "first_value" ||
		aggregate?.function === "last_value";
	const percentileSourceCount = [
		aggregate?.percentage !== undefined,
		aggregate?.percentageColumn !== undefined,
		aggregate?.percentageExpression !== undefined,
	].filter(Boolean).length;
	const percentileFrequencySourceCount = [
		aggregate?.frequency !== undefined,
		aggregate?.frequencyColumn !== undefined,
		aggregate?.frequencyExpression !== undefined,
	].filter(Boolean).length;
	const isJson = isJsonArray || isJsonObject;
	if (
		!aggregate ||
		![
			"count",
			"sum",
			"avg",
			"sum0",
			"stddev_pop",
			"stddev_samp",
			"var_pop",
			"var_samp",
			"first_value",
			"last_value",
			"percentile",
			"min",
			"max",
			"collect",
			"listagg",
			"array_agg",
			"json_arrayagg",
			"json_objectagg",
		].includes(aggregate.function) ||
		typeof aggregate.as !== "string" ||
		!aggregate.as ||
		names.has(aggregate.as) ||
		(aggregate.distinct !== undefined &&
			typeof aggregate.distinct !== "boolean") ||
		(isListAgg && aggregate.distinct) ||
		(isFirstLast && aggregate.distinct) ||
		(isPercentile && aggregate.distinct) ||
		(isJson && aggregate.distinct) ||
		(isPercentile && percentileSourceCount !== 1) ||
		(isPercentile && percentileFrequencySourceCount > 1) ||
		(isPercentile &&
			aggregate.percentage !== undefined &&
			!validPercentilePercentage(aggregate.percentage)) ||
		(aggregate.frequency !== undefined &&
			!validPercentileFrequency(aggregate.frequency)) ||
		(!isPercentile &&
			(percentileSourceCount > 0 ||
				aggregate.frequency !== undefined ||
				aggregate.frequencyColumn !== undefined ||
				aggregate.frequencyExpression !== undefined)) ||
		(aggregate.percentageColumn !== undefined &&
			(typeof aggregate.percentageColumn !== "string" ||
				!aggregate.percentageColumn)) ||
		(aggregate.frequencyColumn !== undefined &&
			(typeof aggregate.frequencyColumn !== "string" ||
				!aggregate.frequencyColumn)) ||
		(aggregate.percentageExpression !== undefined &&
			typeof aggregate.percentageExpression.evaluate !== "function") ||
		(aggregate.frequencyExpression !== undefined &&
			typeof aggregate.frequencyExpression.evaluate !== "function") ||
		(aggregate.percentageColumn !== undefined &&
			aggregate.percentageExpression !== undefined) ||
		(aggregate.frequency !== undefined &&
			(aggregate.frequencyColumn !== undefined ||
				aggregate.frequencyExpression !== undefined)) ||
		(aggregate.frequencyColumn !== undefined &&
			aggregate.frequencyExpression !== undefined) ||
		(aggregate.onNull !== undefined &&
			(!isJson || !["NULL", "ABSENT"].includes(aggregate.onNull))) ||
		(aggregate.ignoreNulls !== undefined &&
			(!isArray || typeof aggregate.ignoreNulls !== "boolean")) ||
		(aggregate.separator !== undefined &&
			(!isListAgg || typeof aggregate.separator !== "string")) ||
		(aggregate.separatorColumn !== undefined &&
			(!isListAgg ||
				typeof aggregate.separatorColumn !== "string" ||
				!aggregate.separatorColumn)) ||
		(aggregate.separatorExpression !== undefined &&
			(!isListAgg ||
				typeof aggregate.separatorExpression.evaluate !== "function")) ||
		(aggregate.separator !== undefined &&
			(aggregate.separatorColumn !== undefined ||
				aggregate.separatorExpression !== undefined)) ||
		(aggregate.separatorColumn !== undefined &&
			aggregate.separatorExpression !== undefined) ||
		(aggregate.keyColumn !== undefined &&
			(typeof aggregate.keyColumn !== "string" || !aggregate.keyColumn)) ||
		(aggregate.keyExpression !== undefined &&
			typeof aggregate.keyExpression.evaluate !== "function") ||
		(aggregate.keyColumn !== undefined &&
			aggregate.keyExpression !== undefined) ||
		(isJsonObject &&
			aggregate.keyColumn === undefined &&
			aggregate.keyExpression === undefined) ||
		(!isJsonObject &&
			(aggregate.keyColumn !== undefined ||
				aggregate.keyExpression !== undefined)) ||
		(aggregate.distinct &&
			aggregate.column === undefined &&
			aggregate.columns === undefined &&
			aggregate.expression === undefined) ||
		(aggregate.expression !== undefined &&
			(typeof aggregate.expression.evaluate !== "function" ||
				aggregate.column !== undefined ||
				aggregate.columns !== undefined)) ||
		(aggregate.filter !== undefined &&
			typeof aggregate.filter.evaluate !== "function") ||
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
			aggregate.expression === undefined &&
			aggregate.function !== "count") ||
		(aggregate.column !== undefined &&
			(typeof aggregate.column !== "string" || !aggregate.column))
	) {
		throw new TypeError("Invalid or duplicate table aggregate");
	}
	names.add(aggregate.as);
}

function validPercentilePercentage(value: unknown): boolean {
	const valid = (item: unknown) =>
		typeof item === "number" && Number.isFinite(item) && item >= 0 && item <= 1;
	return Array.isArray(value) ? value.every(valid) : valid(value);
}

function validPercentileFrequency(value: unknown): boolean {
	if (value === null) return true;
	if (typeof value === "number") return Number.isSafeInteger(value);
	return (
		typeof value === "bigint" &&
		value >= -(1n << 63n) &&
		value <= (1n << 63n) - 1n
	);
}

export function percentileFrequencySignature(
	frequency: number | bigint | null | undefined,
): string | null {
	if (frequency === undefined) return "1";
	if (frequency === null) return null;
	return typeof frequency === "bigint"
		? frequency.toString()
		: BigInt(frequency).toString();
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
	if (
		!["string", "number", "bigint", "boolean"].includes(typeof value) &&
		!isSqlDecimal(value) &&
		!(value instanceof Date && Number.isFinite(value.getTime()))
	) {
		throw new TableQueryError("Grouping columns must contain scalar values");
	}
	return value as SqlScalar;
}

/** SQL compares integral numbers and bigints by value. */
export function normalizeNumeric(value: unknown): unknown {
	if (isSqlDecimal(value)) {
		const divisor = 10n ** BigInt(value.scale);
		if (value.unscaled % divisor === 0n) return value.unscaled / divisor;
		const number = Number(formatSqlDecimal(value));
		return compareDecimalNumbers(value, number) === 0 ? number : value;
	}
	return typeof value === "number" && Number.isInteger(value)
		? BigInt(value)
		: value;
}

function aggregateInputValue(
	aggregate: TableAggregate,
	row: Record<string, unknown>,
): unknown {
	if (aggregate.expression) return aggregate.expression.evaluate(row);
	return aggregate.column === undefined
		? 1
		: readSqlColumn(row, aggregate.column);
}

function aggregateInputWithMetadata(
	aggregate: TableAggregate,
	row: Record<string, unknown>,
): {
	readonly value: unknown;
	readonly jsonVariant: boolean;
	readonly integer?: boolean;
	readonly integerBits?: 8 | 16 | 32 | 64;
} {
	const evaluated = aggregate.expression?.evaluateValue?.(row);
	const value = evaluated
		? evaluated.value
		: aggregateInputValue(aggregate, row);
	const bits =
		aggregate.numericType === undefined
			? undefined
			: sqlIntegerBits(aggregate.numericType);
	const integer =
		evaluated?.integer ??
		(aggregate.numericType === undefined
			? typeof value === "bigint" ||
				(typeof value === "number" && Number.isSafeInteger(value))
			: bits !== undefined);
	return {
		value,
		jsonVariant: evaluated?.jsonVariant === true,
		integer,
		...(evaluated?.integerBits !== undefined
			? { integerBits: evaluated.integerBits }
			: bits !== undefined
				? { integerBits: bits }
				: {}),
	};
}

function serializeAggregateJsonValue(
	value: unknown,
	jsonVariant: boolean,
): string {
	return jsonVariant && typeof value === "string"
		? value
		: serializeSqlJson(value);
}

function updateTableAggregate(
	state: AggregateValue,
	aggregate: TableAggregate,
	row: Record<string, unknown>,
	positive: boolean,
	extrema: ExtremumStore,
	index: number,
	retractable = true,
): void {
	if (aggregate.filter && !aggregate.filter.evaluate(row)) return;
	const input = aggregateInputWithMetadata(aggregate, row);
	const { value } = input;
	if (aggregate.function === "listagg") {
		updateListAggregate(state, aggregate, row, value, positive);
		return;
	}
	if (aggregate.function === "array_agg") {
		updateArrayAggregate(state, aggregate, value, positive, retractable);
		return;
	}
	if (aggregate.function === "json_arrayagg") {
		updateJsonArrayAggregate(
			state,
			aggregate,
			value,
			input.jsonVariant,
			positive,
		);
		return;
	}
	if (aggregate.function === "json_objectagg") {
		updateJsonObjectAggregate(
			state,
			aggregate,
			row,
			value,
			input.jsonVariant,
			positive,
		);
		return;
	}
	if (aggregate.function === "collect") {
		updateCollectAggregate(state, aggregate, value, positive);
		return;
	}
	if (aggregate.function === "percentile") {
		updatePercentileAggregate(state, aggregate, row, value, positive);
		return;
	}
	if (
		aggregate.function === "first_value" ||
		aggregate.function === "last_value"
	) {
		updateFirstLastAggregate(state, aggregate.function, value, positive);
		return;
	}
	if (value == null) return;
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
	if (aggregate.arithmetic) trackInputType(state, input);
	updateAggregate(
		state,
		aggregate.function,
		value,
		positive,
		extrema,
		index,
		aggregate.sqlSum === true,
		input.integer === false,
	);
}

/** Remembers the widest input type, which arithmetic on the result needs. */
function trackInputType(
	state: AggregateValue,
	{
		value,
		integer,
		integerBits,
	}: ReturnType<typeof aggregateInputWithMetadata>,
): void {
	if (typeof value !== "number" && typeof value !== "bigint") return;
	if (integer === false) state.floatingCount = 1;
	if (integerBits !== undefined)
		state.integerBits = Math.max(state.integerBits ?? 0, integerBits) as
			| 8
			| 16
			| 32
			| 64;
}

function updateListAggregate(
	state: AggregateValue,
	aggregate: TableAggregate,
	row: Record<string, unknown>,
	value: unknown,
	positive: boolean,
): void {
	if (value == null) return;
	if (typeof value !== "string")
		throw new TableQueryError("LISTAGG values must be strings");
	const evaluatedSeparator = aggregate.separatorExpression
		? aggregate.separatorExpression.evaluate(row)
		: aggregate.separatorColumn !== undefined
			? readSqlColumn(row, aggregate.separatorColumn)
			: (aggregate.separator ?? ",");
	if (evaluatedSeparator != null && typeof evaluatedSeparator !== "string")
		throw new TableQueryError("LISTAGG separators must be strings or NULL");
	const separator = evaluatedSeparator == null ? null : evaluatedSeparator;
	let items = state.listAggItems;
	if (items === undefined) {
		items = [];
		state.listAggItems = items;
	}
	if (positive) {
		items.push({ value, separator });
		return;
	}
	const itemIndex = items.findIndex(
		(item) => item.value === value && item.separator === separator,
	);
	if (itemIndex < 0)
		throw new TableQueryError("Cannot retract a missing LISTAGG value");
	items.splice(itemIndex, 1);
}

function updateCollectAggregate(
	state: AggregateValue,
	aggregate: TableAggregate,
	value: unknown,
	positive: boolean,
): void {
	if (value == null) return;
	const distinct = aggregate.distinct === true;
	const token = arrayAggregateValueToken(
		value,
		distinct,
		new Set<object>(),
		"COLLECT",
	);
	let items = state.collectItems;
	if (items === undefined) {
		items = new Map();
		state.collectItems = items;
	}
	const existing = items.get(token);
	if (positive) {
		if (existing) existing.count += 1;
		else items.set(token, { value: cloneCheckpointState(value), count: 1 });
		return;
	}
	if (!existing)
		throw new TableQueryError("Cannot retract a missing COLLECT value");
	if (existing.count > 1) existing.count -= 1;
	else items.delete(token);
}

function updateFirstLastAggregate(
	state: AggregateValue,
	fn: "first_value" | "last_value",
	value: unknown,
	positive: boolean,
): void {
	if (value == null) return;
	const token = arrayAggregateValueToken(
		value,
		false,
		new Set<object>(),
		fn.toUpperCase(),
	);
	let items = state.firstLastItems;
	if (items === undefined) {
		items = [];
		state.firstLastItems = items;
	}
	if (positive) {
		items.push({ token, value: cloneCheckpointState(value) });
		return;
	}
	const index = items.findIndex((item) => item.token === token);
	if (index < 0)
		throw new TableQueryError(
			`Cannot retract a missing ${fn.toUpperCase()} value`,
		);
	items.splice(index, 1);
}

function updateFirstLastAppendOnly(
	state: AggregateValue,
	fn: "first_value" | "last_value",
	value: unknown,
): void {
	if (value == null) return;
	if (fn === "first_value") {
		if (state.firstValue === undefined)
			state.firstValue = cloneCheckpointState(value);
		return;
	}
	state.lastValue = cloneCheckpointState(value);
}

function updatePercentileAggregate(
	state: AggregateValue,
	aggregate: TableAggregate,
	row: Record<string, unknown>,
	value: unknown,
	positive: boolean,
): void {
	const percentageInput = aggregate.percentageExpression
		? aggregate.percentageExpression.evaluate(row)
		: aggregate.percentageColumn !== undefined
			? readSqlColumn(row, aggregate.percentageColumn)
			: aggregate.percentage;
	if (state.percentilePercentages === undefined && positive) {
		const percentage = normalizePercentilePercentage(percentageInput);
		state.percentilePercentages = percentage.values;
		state.percentileKind = percentage.kind;
	}
	const hasFrequency =
		aggregate.frequency !== undefined ||
		aggregate.frequencyExpression !== undefined ||
		aggregate.frequencyColumn !== undefined;
	const frequencyInput = aggregate.frequencyExpression
		? aggregate.frequencyExpression.evaluate(row)
		: aggregate.frequencyColumn !== undefined
			? readSqlColumn(row, aggregate.frequencyColumn)
			: aggregate.frequency;
	const frequency = hasFrequency ? percentileFrequency(frequencyInput) : 1n;
	if (frequency === null || value == null) return;
	const numeric = percentileNumericValue(value);
	const token = percentileValueToken(numeric);
	let items = state.percentileItems;
	if (items === undefined) {
		items = new Map();
		state.percentileItems = items;
	}
	const previous = items.get(token);
	const nextCount =
		(previous?.count ?? 0n) + (positive ? frequency : -frequency);
	if (nextCount < 0n)
		throw new TableQueryError("Cannot retract a missing PERCENTILE value");
	if (nextCount === 0n) items.delete(token);
	else items.set(token, { value: numeric, count: nextCount });
}

function normalizePercentilePercentage(value: unknown): {
	readonly kind: "scalar" | "array";
	readonly values: number[];
} {
	const isArray = Array.isArray(value);
	const inputs = isArray ? value : [value];
	const values = inputs.map((item) => {
		if (
			typeof item !== "number" &&
			typeof item !== "bigint" &&
			!isSqlDecimal(item)
		)
			throw new TableQueryError("PERCENTILE percentages must be numeric");
		const percentage = isSqlDecimal(item)
			? Number(formatSqlDecimal(item))
			: Number(item);
		if (!Number.isFinite(percentage) || percentage < 0 || percentage > 1)
			throw new TableQueryError(
				"PERCENTILE percentages must be between 0 and 1",
			);
		return percentage;
	});
	return { kind: isArray ? "array" : "scalar", values };
}

function percentileFrequency(value: unknown): bigint | null {
	if (value == null) return null;
	if (typeof value === "bigint") {
		if (value < -(1n << 63n) || value > (1n << 63n) - 1n)
			throw new TableQueryError("PERCENTILE frequency is out of range");
		if (value <= 0n) return null;
		return value;
	}
	if (typeof value !== "number" || !Number.isSafeInteger(value))
		throw new TableQueryError("PERCENTILE frequency must be an integer");
	if (value <= 0) return null;
	return BigInt(value);
}

function percentileNumericValue(value: unknown): number {
	if (isSqlDecimal(value)) return Number(formatSqlDecimal(value));
	if (typeof value === "number") return value;
	if (typeof value === "bigint") return Number(value);
	throw new TableQueryError("PERCENTILE values must be numeric");
}

function percentileValueToken(value: number): string {
	if (Number.isNaN(value)) return "number:NaN";
	if (Object.is(value, -0)) return "number:-0";
	return `number:${value}`;
}

function comparePercentileValues(first: number, second: number): number {
	if (first < second) return -1;
	if (first > second) return 1;
	if (Number.isNaN(first)) return Number.isNaN(second) ? 0 : 1;
	if (Number.isNaN(second)) return -1;
	if (Object.is(first, -0)) return Object.is(second, -0) ? 0 : -1;
	if (Object.is(second, -0)) return 1;
	return 0;
}

function percentilePosition(
	percentage: number,
	total: bigint,
): {
	readonly lower: bigint;
	readonly higher: bigint;
	readonly fraction: number;
} {
	if (total <= 1n << 32n) {
		const position = Math.min(
			Number(total),
			percentage * Number(total - 1n) + 1,
		);
		return {
			lower: BigInt(Math.floor(position)),
			higher: BigInt(Math.ceil(position)),
			fraction: position - Math.floor(position),
		};
	}
	// Compute large weighted ranks from the exact binary fraction of the percentage.
	const view = new DataView(new ArrayBuffer(8));
	view.setFloat64(0, percentage);
	const bits = view.getBigUint64(0);
	const exponent = Number((bits >> 52n) & 0x7ffn);
	const significand = (bits & ((1n << 52n) - 1n)) | (exponent ? 1n << 52n : 0n);
	const shift = exponent ? 1075 - exponent : 1074;
	const numerator = significand * (total - 1n);
	const lowerOffset = numerator >> BigInt(shift);
	const remainder = numerator - (lowerOffset << BigInt(shift));
	return {
		lower: lowerOffset + 1n,
		higher: lowerOffset + (remainder ? 2n : 1n),
		fraction: Number(remainder) * 2 ** -shift,
	};
}

function percentileResult(state: AggregateValue): number | number[] | null {
	const percentages = state.percentilePercentages;
	const values = state.percentileItems;
	if (percentages === undefined || percentages.length === 0 || !values?.size)
		return null;
	const ordered = [...values.values()].sort((first, second) =>
		comparePercentileValues(first.value, second.value),
	);
	const total = ordered.reduce((count, item) => count + item.count, 0n);
	if (total <= 0n) return null;
	const positions = percentages
		.map((percentage, index) => ({
			...percentilePosition(percentage, total),
			index,
		}))
		.sort((first, second) =>
			first.lower < second.lower ? -1 : first.lower > second.lower ? 1 : 0,
		);
	const result = new Array<number>(percentages.length);
	let valueIndex = 0;
	let through = ordered[0]!.count;
	for (const { lower, higher, fraction, index } of positions) {
		while (through < lower && valueIndex + 1 < ordered.length) {
			valueIndex += 1;
			through += ordered[valueIndex]!.count;
		}
		const lowValue = ordered[valueIndex]!.value;
		if (through >= higher || valueIndex + 1 === ordered.length) {
			result[index] = lowValue;
			continue;
		}
		const highValue = ordered[valueIndex + 1]!.value;
		result[index] = (1 - fraction) * lowValue + fraction * highValue;
	}
	return state.percentileKind === "array" ? result : result[0]!;
}

function updateArrayAggregate(
	state: AggregateValue,
	aggregate: TableAggregate,
	value: unknown,
	positive: boolean,
	retractable: boolean,
): void {
	if (value == null && aggregate.ignoreNulls) return;
	const normalized = value == null ? null : value;
	const token = arrayAggregateValueToken(normalized);
	let items = state.arrayAggItems;
	if (items === undefined) {
		items = [];
		state.arrayAggItems = items;
	}
	if (aggregate.distinct) {
		const distinctToken = arrayAggregateValueToken(normalized, true);
		const first = distinctArrayFirst(state);
		if (!retractable && !positive)
			throw new TableQueryError(
				"Cannot retract an append-only ARRAY_AGG value",
			);
		if (retractable && state.arrayAggAppendOnly)
			throw new TableQueryError(
				"Cannot restore append-only ARRAY_AGG as a retractable aggregate",
			);
		if (!retractable) {
			state.arrayAggAppendOnly = true;
			if (positive && first.has(distinctToken)) return;
		}
		if (positive) {
			const ordinal = state.arrayAggNextOrdinal ?? 0n;
			state.arrayAggNextOrdinal = ordinal + 1n;
			const last = items.at(-1);
			if (
				last?.token === token &&
				last.distinctToken === distinctToken &&
				last.ordinal !== undefined &&
				last.ordinal + BigInt(last.count ?? 1) === ordinal
			) {
				last.count = (last.count ?? 1) + 1;
				return;
			}
			const stored = cloneCheckpointState(normalized);
			items.push({ token, distinctToken, value: stored, ordinal });
			if (!first.has(distinctToken))
				first.set(distinctToken, { ordinal, value: stored });
			return;
		}
		const itemIndex = items.findIndex(
			(item) => item.distinctToken === distinctToken,
		);
		if (itemIndex < 0)
			throw new TableQueryError(
				"Cannot retract a missing distinct ARRAY_AGG value",
			);
		const item = items[itemIndex]!;
		if (item.count !== undefined && item.count > 1) {
			item.count -= 1;
			item.ordinal = item.ordinal! + 1n;
			first.set(distinctToken, { ordinal: item.ordinal, value: item.value });
		} else {
			items.splice(itemIndex, 1);
			const next = items.find(
				(candidate) => candidate.distinctToken === distinctToken,
			);
			if (next)
				first.set(distinctToken, { ordinal: next.ordinal!, value: next.value });
			else first.delete(distinctToken);
		}
		return;
	}
	if (positive) {
		items.push({ token, value: cloneCheckpointState(normalized) });
		return;
	}
	const itemIndex = items.findIndex((item) => item.token === token);
	if (itemIndex < 0)
		throw new TableQueryError("Cannot retract a missing ARRAY_AGG value");
	items.splice(itemIndex, 1);
}

function distinctArrayFirst(
	state: AggregateValue,
): Map<string, DistinctArrayFirst> {
	if (state.arrayAggDistinctFirst) return state.arrayAggDistinctFirst;
	const first = new Map<string, DistinctArrayFirst>();
	let ordinal = 0n;
	// Older checkpoints stored one item and a count for each distinct value.
	for (const item of state.arrayAggItems ?? []) {
		const token = item.distinctToken ?? item.token;
		item.count ??= state.arrayAggDistinctCounts?.get(token) ?? 1;
		item.ordinal = ordinal;
		if (!first.has(token)) first.set(token, { ordinal, value: item.value });
		ordinal += BigInt(item.count);
	}
	delete state.arrayAggDistinctCounts;
	state.arrayAggNextOrdinal = ordinal;
	state.arrayAggDistinctFirst = first;
	return first;
}

function arrayAggregateValueToken(
	value: unknown,
	distinct = false,
	ancestors = new Set<object>(),
	aggregateName = "ARRAY_AGG",
): string {
	if (isSqlDecimal(value))
		return keyedValueToken(distinct ? normalizeNumeric(value) : value);
	if (value === null || typeof value !== "object") {
		if (typeof value === "number") {
			if (distinct) return keyedValueToken(normalizeNumeric(value));
			if (Number.isNaN(value)) return "number:NaN";
			if (Object.is(value, -0)) return "number:-0";
			return `number:${value}`;
		}
		return keyedValueToken(value);
	}
	if (value instanceof Date) return keyedValueToken(value);
	if (value instanceof ArrayBuffer) {
		return `binary:[${[...new Uint8Array(value)].join(",")}]`;
	}
	if (ArrayBuffer.isView(value)) {
		if (value instanceof DataView || value instanceof Uint8Array) {
			const bytes = new Uint8Array(
				value.buffer,
				value.byteOffset,
				value.byteLength,
			);
			return `binary:[${[...bytes].join(",")}]`;
		}
		const name =
			Object.getPrototypeOf(value)?.constructor?.name ?? "TypedArray";
		return `typed:${name}:[${Array.from(
			value as unknown as ArrayLike<unknown>,
			(item) =>
				arrayAggregateValueToken(item, distinct, ancestors, aggregateName),
		).join(",")}]`;
	}
	if (ancestors.has(value))
		throw new TableQueryError(
			`${aggregateName} values must not contain cycles`,
		);
	ancestors.add(value);
	try {
		if (Array.isArray(value))
			return `array:[${value
				.map((item) =>
					arrayAggregateValueToken(item, distinct, ancestors, aggregateName),
				)
				.join(",")}]`;
		if (value instanceof Map) {
			const entries = [...value]
				.map(
					([key, item]) =>
						`${arrayAggregateValueToken(key, distinct, ancestors, aggregateName)}=>${arrayAggregateValueToken(item, distinct, ancestors, aggregateName)}`,
				)
				.sort();
			return `map:{${entries.join(",")}}`;
		}
		if (value instanceof Set) {
			return `set:{${[...value]
				.map((item) =>
					arrayAggregateValueToken(item, distinct, ancestors, aggregateName),
				)
				.sort()
				.join(",")}}`;
		}
		const prototype = Object.getPrototypeOf(value);
		if (prototype !== Object.prototype && prototype !== null)
			return keyedValueToken(value);
		const record = value as Record<string, unknown>;
		const keys = Object.keys(record).sort();
		return `object:{${keys
			.map(
				(key) =>
					`${JSON.stringify(key)}:${arrayAggregateValueToken(record[key], distinct, ancestors, aggregateName)}`,
			)
			.join(",")}}`;
	} finally {
		ancestors.delete(value);
	}
}

function updateJsonArrayAggregate(
	state: AggregateValue,
	aggregate: TableAggregate,
	value: unknown,
	jsonVariant: boolean,
	positive: boolean,
): void {
	if (value == null && aggregate.onNull !== "NULL") return;
	const serialized =
		value == null ? "null" : serializeAggregateJsonValue(value, jsonVariant);
	let items = state.jsonArrayItems;
	if (items === undefined) {
		items = [];
		state.jsonArrayItems = items;
	}
	if (positive) {
		const ordinal = state.jsonArrayNextOrdinal ?? 0;
		if (!Number.isSafeInteger(ordinal + 1))
			throw new TableQueryError("JSON_ARRAYAGG sequence exhausted");
		items.push({ ordinal, value: serialized });
		state.jsonArrayNextOrdinal = ordinal + 1;
		state.count += 1;
		return;
	}
	const index = items.findIndex((item) => item.value === serialized);
	if (index < 0)
		throw new TableQueryError("Cannot retract a missing JSON_ARRAYAGG value");
	items.splice(index, 1);
	state.count -= 1;
	if (state.count < 0)
		throw new TableQueryError("Cannot retract a missing JSON_ARRAYAGG value");
}

function updateJsonObjectAggregate(
	state: AggregateValue,
	aggregate: TableAggregate,
	row: Record<string, unknown>,
	value: unknown,
	jsonVariant: boolean,
	positive: boolean,
): void {
	const key = aggregate.keyExpression
		? aggregate.keyExpression.evaluate(row)
		: aggregate.keyColumn === undefined
			? undefined
			: readSqlColumn(row, aggregate.keyColumn);
	if (typeof key !== "string")
		throw new TableQueryError("JSON_OBJECTAGG keys must be non-null strings");
	let entries = state.jsonObjectEntries;
	if (entries === undefined) {
		entries = [];
		state.jsonObjectEntries = entries;
	}
	const entry = entries.findIndex((candidate) => candidate.key === key);
	if (!positive) {
		if (entry >= 0) {
			entries.splice(entry, 1);
			state.count -= 1;
		}
		return;
	}
	if (entry >= 0)
		throw new TableQueryError(
			`Key '${key}' is already present. Duplicate keys are not allowed in JSON_OBJECTAGG.`,
		);
	if (value == null && aggregate.onNull === "ABSENT") return;
	entries.push({
		key,
		value:
			value == null ? "null" : serializeAggregateJsonValue(value, jsonVariant),
	});
	state.count += 1;
}

function updateAggregate(
	state: AggregateValue,
	fn: Exclude<
		TableAggregateKind,
		| "listagg"
		| "collect"
		| "first_value"
		| "last_value"
		| "percentile"
		| "array_agg"
		| "json_arrayagg"
		| "json_objectagg"
	>,
	value: unknown,
	positive: boolean,
	extrema: ExtremumStore,
	index: number,
	sqlSum = false,
	floating = false,
): void {
	if (value == null) return;
	const delta = positive ? 1 : -1;
	if (fn === "count") {
		state.count += delta;
	} else if (fn === "sum" || fn === "sum0" || fn === "avg") {
		updateSum(state, fn === "sum0" ? "SUM0" : "SUM and AVG", value, delta, {
			sqlSum,
			floating,
		});
		state.count += delta;
		if (state.count === 0) delete state.sum;
	} else if (isVarianceAggregate(fn)) {
		updateVariance(state, value, positive);
	} else {
		updateExtremum(state, fn, value, positive, extrema, index);
		state.count += delta;
	}
	if (state.count < 0)
		throw new TableQueryError("Cannot retract a missing aggregate value");
}

function updateSum(
	state: AggregateValue,
	name: string,
	value: unknown,
	delta: 1 | -1,
	{ sqlSum, floating }: { sqlSum: boolean; floating: boolean },
): void {
	const plural = name !== "SUM0";
	if (
		!isSqlDecimal(value) &&
		typeof value !== "bigint" &&
		!(typeof value === "number" && Number.isFinite(value))
	)
		throw new TableQueryError(
			`${name} ${plural ? "require" : "requires"} finite numeric values`,
		);
	const { sum } = state;
	if (sqlSum) {
		state.sum = addSqlNumbers(state, value, delta, floating);
	} else if (isSqlDecimal(value) && (sum === undefined || isSqlDecimal(sum))) {
		state.sum = addDecimals(sum, value, delta);
	} else if (
		typeof value === "bigint" &&
		(sum === undefined || typeof sum === "bigint")
	) {
		state.sum = (sum ?? 0n) + BigInt(delta) * value;
	} else if (
		typeof value === "number" &&
		(sum === undefined || typeof sum === "number")
	) {
		state.sum = (sum ?? 0) + delta * value;
	} else
		throw new TableQueryError(
			`${name} ${plural ? "require" : "requires"} one numeric type per group`,
		);
}

/**
 * Adds a SQL value in the common type of the group's inputs, as Flink does:
 * floating-point if any input is, else decimal if any input is, else an exact
 * integer.
 */
function addSqlNumbers(
	state: AggregateValue,
	value: number | bigint | SqlDecimal,
	delta: 1 | -1,
	floating: boolean,
): number | bigint | SqlDecimal {
	const { sum } = state;
	if (typeof value === "number" && (floating || !isExactInteger(value))) {
		// A column has one type, so retracting its last fraction leaves it floating.
		state.floatingCount = 1;
		return toNumber(sum) + delta * value;
	}
	if (state.floatingCount || (typeof sum === "number" && !isExactInteger(sum)))
		return toNumber(sum) + delta * toNumber(value);
	if (isSqlDecimal(value) || isSqlDecimal(sum))
		return addDecimals(
			sum === undefined ? undefined : toDecimal(sum),
			toDecimal(value),
			delta,
		);
	return addExactIntegers(sum, value, delta);
}

function toNumber(value: number | bigint | SqlDecimal | undefined): number {
	return Number(isSqlDecimal(value) ? formatSqlDecimal(value) : (value ?? 0));
}

function toDecimal(value: number | bigint | SqlDecimal): SqlDecimal {
	return isSqlDecimal(value) ? value : sqlDecimal(value, 38);
}

function addDecimals(
	sum: SqlDecimal | undefined,
	value: SqlDecimal,
	delta: 1 | -1,
): SqlDecimal {
	try {
		return decimalSum(sum, value, delta);
	} catch (error) {
		if (!(error instanceof TypeError)) throw error;
		throw new TableQueryError("Decimal aggregate overflow");
	}
}

/** A bigint, or a number that is a safe integer. */
function isExactInteger(value: unknown): value is number | bigint {
	return typeof value === "bigint" || Number.isSafeInteger(value);
}

/**
 * Adds `delta * value` to an integer sum without rounding. The sum stays a
 * number while it is a safe integer and every input was a number, and is a
 * bigint otherwise.
 */
function addExactIntegers(
	sum: number | bigint | undefined,
	value: number | bigint,
	delta: 1 | -1,
): number | bigint {
	if (typeof sum !== "bigint" && typeof value !== "bigint") {
		const result = (sum ?? 0) + delta * value;
		if (Number.isSafeInteger(result)) return result;
	}
	return BigInt(sum ?? 0) + BigInt(delta) * BigInt(value);
}

type VarianceAggregateFunction =
	| "stddev_pop"
	| "stddev_samp"
	| "var_pop"
	| "var_samp";

function isVarianceAggregate(
	fn: TableAggregateKind,
): fn is VarianceAggregateFunction {
	return ["stddev_pop", "stddev_samp", "var_pop", "var_samp"].includes(fn);
}

function varianceOffset(
	value: number | bigint | SqlDecimal,
	origin: number | bigint | SqlDecimal,
): number {
	if (isSqlDecimal(value) || isSqlDecimal(origin))
		return decimalDifference(value, origin);
	if (typeof origin === "bigint") {
		if (typeof value === "bigint") return Number(value - origin);
		if (Number.isInteger(value)) return Number(BigInt(value) - origin);
		return value - Number(origin);
	}
	if (typeof value === "bigint" && Number.isInteger(origin))
		return Number(value - BigInt(origin));
	return Number(value) - origin;
}

function updateVariance(
	state: AggregateValue,
	value: unknown,
	positive: boolean,
): void {
	if (value == null) return;
	if (
		typeof value !== "number" &&
		typeof value !== "bigint" &&
		!isSqlDecimal(value)
	)
		throw new TableQueryError("Variance aggregates require numeric values");
	if (typeof value === "number" && !Number.isFinite(value)) {
		const count = (state.varianceNonFiniteCount ?? 0) + (positive ? 1 : -1);
		if (count < 0)
			throw new TableQueryError("Cannot retract a missing variance value");
		state.varianceNonFiniteCount = count;
		return;
	}
	if (positive && state.count === 0) {
		state.count = 1;
		state.varianceOrigin = value;
		state.mean = 0;
		state.m2 = 0;
		return;
	}
	// Center values around the first input to retain small differences at large offsets.
	const shifted = varianceOffset(value, state.varianceOrigin ?? 0);
	if (positive) {
		const nextCount = state.count + 1;
		const mean = state.mean ?? 0;
		const delta = shifted - mean;
		const nextMean = mean + delta / nextCount;
		state.count = nextCount;
		state.mean = nextMean;
		state.m2 = (state.m2 ?? 0) + delta * (shifted - nextMean);
		return;
	}
	if (state.count <= 0)
		throw new TableQueryError("Cannot retract a missing variance value");
	const nextCount = state.count - 1;
	if (nextCount === 0) {
		state.count = 0;
		delete state.varianceOrigin;
		state.mean = 0;
		state.m2 = 0;
		return;
	}
	const mean = state.mean ?? 0;
	const delta2 = shifted - mean;
	const nextMean = mean - delta2 / nextCount;
	const delta = shifted - nextMean;
	state.count = nextCount;
	state.mean = nextMean;
	state.m2 =
		nextCount === 1 ? 0 : Math.max(0, (state.m2 ?? 0) - delta * delta2);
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
		(!["string", "number", "bigint", "boolean"].includes(typeof value) &&
			!isSqlDecimal(value) &&
			!(value instanceof Date && Number.isFinite(value.getTime()))) ||
		(typeof value === "number" && Number.isNaN(value))
	) {
		throw new TableQueryError("MIN and MAX require ordered scalar values");
	}
	const scalar = value as SqlScalar;
	const scalarType = (item: unknown) =>
		isSqlDecimal(item)
			? "number"
			: item instanceof Date
				? "date"
				: typeof item === "bigint"
					? "number"
					: typeof item;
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
	if (isSqlDecimal(value) || isSqlDecimal(current)) {
		const comparison = compareDecimalNumbers(
			value as number | bigint | SqlDecimal,
			current as number | bigint | SqlDecimal,
		);
		return fn === "min" ? comparison < 0 : comparison > 0;
	}
	const first = value instanceof Date ? value.getTime() : (value as number);
	const second =
		current instanceof Date ? current.getTime() : (current as number);
	return fn === "min" ? first < second : first > second;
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
		put(column, cloneCheckpointState(state.key[index]));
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
			case "sum0":
				result = value.sum ?? 0;
				break;
			case "avg":
				result = value.count
					? isSqlDecimal(value.sum)
						? decimalArithmetic("/", value.sum, sqlDecimal(value.count, 19))
						: Number(value.sum) / value.count
					: null;
				break;
			case "collect": {
				const values = new Map<unknown, number>();
				for (const item of value.collectItems?.values() ?? [])
					values.set(
						cloneCheckpointState(item.value),
						aggregate.distinct ? 1 : item.count,
					);
				result = values;
				break;
			}
			case "first_value":
				result = cloneCheckpointState(
					value.firstLastItems?.[0]?.value ?? value.firstValue ?? null,
				);
				break;
			case "last_value": {
				const last = value.firstLastItems?.at(-1)?.value ?? value.lastValue;
				result = cloneCheckpointState(last ?? null);
				break;
			}
			case "percentile":
				result = percentileResult(value);
				break;
			case "stddev_pop":
			case "stddev_samp":
			case "var_pop":
			case "var_samp":
				result = varianceResult(aggregate.function, value);
				break;
			case "min":
			case "max":
				result = cloneCheckpointState(value.extreme ?? null);
				break;
			case "listagg":
				if (value.listAggItems?.length) {
					let list: string | null = value.listAggItems[0]!.value;
					for (let index = 1; index < value.listAggItems.length; index++) {
						const item = value.listAggItems[index]!;
						if (list === null) list = item.value;
						else if (item.separator === null) list = null;
						else list += item.separator + item.value;
					}
					result = list;
				}
				break;
			case "array_agg":
				if (value.arrayAggItems?.length)
					result = aggregate.distinct
						? [...distinctArrayFirst(value).values()]
								.sort((left, right) =>
									left.ordinal < right.ordinal
										? -1
										: left.ordinal > right.ordinal
											? 1
											: 0,
								)
								.map(({ value: item }) => cloneCheckpointState(item))
						: value.arrayAggItems.map(({ value: item }) =>
								cloneCheckpointState(item),
							);
				break;
			case "json_arrayagg":
				result = `[${(value.jsonArrayItems ?? [])
					.slice()
					.sort((left, right) => left.ordinal - right.ordinal)
					.map((item) => item.value)
					.join(",")}]`;
				break;
			case "json_objectagg":
				result = `{${(value.jsonObjectEntries ?? [])
					.slice()
					.sort((left, right) =>
						left.key < right.key ? -1 : left.key > right.key ? 1 : 0,
					)
					.map(({ key, value: field }) => `${JSON.stringify(key)}:${field}`)
					.join(",")}}`;
				break;
		}
		if (
			aggregate.arithmetic &&
			(typeof result === "number" || typeof result === "bigint") &&
			["sum", "sum0", "avg", "min", "max"].includes(aggregate.function)
		) {
			const integer =
				!(value.floatingCount ?? 0) &&
				(typeof result === "bigint" || Number.isSafeInteger(result));
			put(aggregate.as, {
				kind: "sql-typed-number",
				value: result,
				integer,
				...(integer &&
					value.integerBits !== undefined && {
						integerBits: value.integerBits,
					}),
			});
		} else put(aggregate.as, result);
	});
	return row;
}

function varianceResult(
	fn: VarianceAggregateFunction,
	value: AggregateValue,
): number | null {
	const sample = fn === "stddev_samp" || fn === "var_samp";
	const nonFinite = value.varianceNonFiniteCount ?? 0;
	if (nonFinite)
		return sample && value.count + nonFinite < 2 ? null : Number.NaN;
	if (
		value.count <= 0 ||
		value.m2 === undefined ||
		value.m2 < 0 ||
		(sample && value.count < 2)
	)
		return null;
	const variance = value.m2 / (sample ? value.count - 1 : value.count);
	return fn === "stddev_pop" || fn === "stddev_samp"
		? Math.sqrt(variance)
		: variance;
}
