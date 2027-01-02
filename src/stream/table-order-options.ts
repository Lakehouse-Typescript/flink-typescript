import type { ParsedSqlRank } from "./table-sql.js";
import type { SqlDecimal } from "./sql-decimal.js";

type OrderScalar = string | number | bigint | boolean | Date | SqlDecimal;

/** Columns with scalar values that can be used as ordering keys. */
export type TableOrderColumn<Row extends object> = {
	[Column in keyof Row]-?: NonNullable<Row[Column]> extends OrderScalar
		? Column
		: unknown extends Row[Column]
			? Column
			: never;
}[keyof Row] &
	string;

/** One column in a table's ordering. */
export interface TableOrderKey<Column extends string = string> {
	readonly column: Column;
	readonly direction?: "asc" | "desc";
	readonly nulls?: "first" | "last";
}

/** Global ordering and optional row limits. */
export interface TableOrderOptions<Column extends string = string> {
	readonly by: readonly TableOrderKey<Column>[];
	readonly offset?: number;
	readonly fetch?: number;
	readonly uid?: string;
	readonly parallelism?: number;
}

export function tableOrderSpec(options: TableOrderOptions): {
	readonly orderBy: ParsedSqlRank["orderBy"];
	readonly offset: number;
	readonly fetch: number | undefined;
} {
	if (!options || !Array.isArray(options.by) || options.by.length === 0)
		throw new TypeError("Table ordering requires at least one key");
	const orderBy = options.by.map((key) => {
		if (!key || typeof key.column !== "string" || !key.column.length)
			throw new TypeError("Ordering columns must be nonempty strings");
		if (
			key.direction !== undefined &&
			key.direction !== "asc" &&
			key.direction !== "desc"
		)
			throw new TypeError("Ordering direction must be asc or desc");
		if (
			key.nulls !== undefined &&
			key.nulls !== "first" &&
			key.nulls !== "last"
		)
			throw new TypeError("Ordering null placement must be first or last");
		const descending = key.direction === "desc";
		return {
			column: key.column,
			descending,
			nullsFirst: key.nulls === undefined ? !descending : key.nulls === "first",
		};
	});
	const offset = options.offset ?? 0;
	const fetch = options.fetch;
	if (
		!Number.isSafeInteger(offset) ||
		offset < 0 ||
		(fetch !== undefined &&
			(!Number.isSafeInteger(fetch) ||
				fetch < 0 ||
				!Number.isSafeInteger(offset + fetch)))
	)
		throw new RangeError(
			"Ordering offset and fetch must be nonnegative safe integers",
		);
	return { orderBy, offset, fetch };
}
