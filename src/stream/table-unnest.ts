import { isSqlDecimal } from "./sql-decimal.js";
import { TableQueryError } from "./table-query-error.js";

export interface SqlUnnestOptions {
	readonly columnAliases?: readonly string[];
	readonly withOrdinality?: boolean;
	readonly multiset?: boolean;
}

export function* sqlUnnestRows(
	collection: unknown,
	options: SqlUnnestOptions,
): Iterable<Readonly<Record<string, unknown>>> {
	if (collection == null) return;
	if (Array.isArray(collection)) {
		const fields = rowFieldNames(collection);
		for (const [index, value] of collection.entries())
			yield arrayValueRow(value, index, options, fields);
		return;
	}
	if (collection instanceof Map) {
		yield* mapRows(collection, options);
		return;
	}
	throw new TableQueryError("UNNEST requires an ARRAY, MULTISET, or MAP");
}

export function sqlUnnestNullRow(
	collection: unknown,
	options: SqlUnnestOptions,
): Readonly<Record<string, unknown>> {
	const columns = outputColumns(collection, options);
	const row: Record<string, unknown> = {};
	for (const column of columns) defineColumn(row, column, null);
	return row;
}

function arrayValueRow(
	value: unknown,
	index: number,
	options: SqlUnnestOptions,
	fields?: readonly string[],
): Readonly<Record<string, unknown>> {
	if (fields && value != null && !isRowValue(value))
		throw new TableQueryError("UNNEST row elements must have a common shape");
	if (
		fields &&
		isRowValue(value) &&
		Object.keys(value).some((field) => !fields.includes(field))
	)
		throw new TableQueryError("UNNEST row elements must have a common shape");
	const aliases = valueAliases(fields, options);
	if (options.withOrdinality && aliases.includes(ordinalityAlias(options)))
		throw new TableQueryError("UNNEST column names must be unique");
	if (fields && aliases.length !== fields.length)
		throw new TableQueryError(
			"UNNEST row aliases must match the row field count",
		);
	if (!fields && value != null && aliases.length !== 1)
		throw new TableQueryError(
			"UNNEST array aliases must name one element column",
		);
	const result: Record<string, unknown> = {};
	if (fields) {
		for (const [position, field] of fields.entries())
			defineColumn(
				result,
				aliases[position]!,
				isRowValue(value) && Object.hasOwn(value, field)
					? (value[field] ?? null)
					: null,
			);
	} else if (value == null) {
		for (const alias of aliases) defineColumn(result, alias, null);
	} else {
		defineColumn(result, aliases[0]!, value);
	}
	if (options.withOrdinality)
		defineColumn(result, ordinalityAlias(options), index + 1);
	return result;
}

function* mapRows(
	collection: ReadonlyMap<unknown, unknown>,
	options: SqlUnnestOptions,
): Iterable<Readonly<Record<string, unknown>>> {
	const explicitAliases = options.columnAliases
		? valueAliases(undefined, options)
		: undefined;
	const multiset = options.multiset ?? explicitAliases?.length === 1;
	const aliases = explicitAliases ?? ["KEY", "VALUE"];
	if (!multiset && aliases.length !== 2)
		throw new TableQueryError(
			"UNNEST map aliases must name key and value columns",
		);
	const fields = multiset ? rowFieldNames(collection.keys()) : undefined;
	let ordinal = 0;
	for (const [key, value] of collection) {
		if (multiset) {
			const count = multiplicity(value);
			for (let index = 0; index < count; index += 1)
				yield arrayValueRow(key, ordinal++, options, fields);
		} else {
			ordinal += 1;
			const row: Record<string, unknown> = {};
			defineColumn(row, aliases[0]!, key ?? null);
			defineColumn(row, aliases[1]!, value ?? null);
			if (options.withOrdinality)
				defineColumn(row, ordinalityAlias(options), ordinal);
			yield row;
		}
	}
}

function outputColumns(
	collection: unknown,
	options: SqlUnnestOptions,
): readonly string[] {
	if (options.columnAliases) return options.columnAliases;
	if (collection instanceof Map) {
		const multiset = options.multiset ?? false;
		const fields = multiset ? rowFieldNames(collection.keys()) : undefined;
		return [
			...(multiset ? (fields ?? ["EXPR$0"]) : ["KEY", "VALUE"]),
			...(options.withOrdinality ? ["ORDINALITY"] : []),
		];
	}
	return ["EXPR$0", ...(options.withOrdinality ? ["ORDINALITY"] : [])];
}

function valueAliases(
	rowFields: readonly string[] | undefined,
	options: SqlUnnestOptions,
): readonly string[] {
	if (options.columnAliases) {
		const aliases = options.withOrdinality
			? options.columnAliases.slice(0, -1)
			: options.columnAliases;
		if (!aliases.length)
			throw new TableQueryError("UNNEST requires at least one value column");
		return aliases;
	}
	if (rowFields) return rowFields;
	return ["EXPR$0"];
}

function ordinalityAlias(options: SqlUnnestOptions): string {
	return options.columnAliases?.at(-1) ?? "ORDINALITY";
}

function multiplicity(value: unknown): number {
	if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0)
		return value;
	if (
		typeof value === "bigint" &&
		value >= 0n &&
		value <= BigInt(Number.MAX_SAFE_INTEGER)
	)
		return Number(value);
	throw new TableQueryError(
		"UNNEST multiset counts must be nonnegative integers",
	);
}

function isRowValue(value: unknown): value is Record<string, unknown> {
	if (typeof value !== "object" || value === null || isSqlDecimal(value))
		return false;
	const prototype = Object.getPrototypeOf(value);
	return prototype === Object.prototype || prototype === null;
}

function rowFieldNames(
	values: Iterable<unknown>,
): readonly string[] | undefined {
	for (const value of values) if (isRowValue(value)) return Object.keys(value);
	return undefined;
}

function defineColumn(
	row: Record<string, unknown>,
	column: string,
	value: unknown,
): void {
	Object.defineProperty(row, column, {
		configurable: true,
		enumerable: true,
		value,
		writable: true,
	});
}
