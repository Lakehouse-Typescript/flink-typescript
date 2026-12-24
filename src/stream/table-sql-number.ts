/** Numeric SQL types supported by temporary view column declarations. */
export type SqlNumericType =
	| "TINYINT"
	| "SMALLINT"
	| "INT"
	| "BIGINT"
	| "FLOAT"
	| "DOUBLE";

export function sqlIntegerBits(
	type: SqlNumericType,
): 8 | 16 | 32 | 64 | undefined {
	switch (type) {
		case "TINYINT":
			return 8;
		case "SMALLINT":
			return 16;
		case "INT":
			return 32;
		case "BIGINT":
			return 64;
		default:
			return undefined;
	}
}

/**
 * The common type of two numeric operands. A floating-point operand makes the
 * result floating-point, whatever the type of the other one.
 */
export function widerSqlNumericType(
	left: SqlNumericType | undefined,
	right: SqlNumericType | undefined,
): SqlNumericType | undefined {
	if (!left || !right)
		return isFloating(left) || isFloating(right) ? "DOUBLE" : undefined;
	const order: readonly SqlNumericType[] = [
		"TINYINT",
		"SMALLINT",
		"INT",
		"BIGINT",
		"FLOAT",
		"DOUBLE",
	];
	return order[Math.max(order.indexOf(left), order.indexOf(right))];
}

function isFloating(type: SqlNumericType | undefined): boolean {
	return type === "FLOAT" || type === "DOUBLE";
}

/**
 * The declared numeric types of the columns an SQL query can name. The parser
 * creates it, and the planner fills it before any expression runs.
 */
export class SqlColumnTypes {
	private readonly types = new Map<string, SqlNumericType | undefined>();
	/** The query's own source aliases. The query around it never types those. */
	private aliases: readonly string[] | undefined;

	constructor(private readonly outer?: SqlColumnTypes) {}

	/** Keeps the columns of these sources from reading an outer type. */
	ownAliases(aliases: readonly string[]): void {
		this.aliases = aliases;
	}

	get(column: string): SqlNumericType | undefined {
		if (this.types.has(column)) return this.types.get(column);
		return this.isOwn(column) ? undefined : this.outer?.get(column);
	}

	/** Sets a column's type. `undefined` marks a column without one. */
	set(column: string, type: SqlNumericType | undefined): void {
		this.types.set(column, type);
	}

	private isOwn(column: string): boolean {
		if (!this.aliases) return false;
		return column.includes(".")
			? this.aliases.some((alias) => column.startsWith(`${alias}.`))
			: this.aliases.length > 0;
	}
}

/** Carries numeric type information through an internal aggregate column. */
export interface SqlTypedNumber {
	readonly kind: "sql-typed-number";
	readonly value: number | bigint;
	readonly integer: boolean;
	readonly integerBits?: 8 | 16 | 32 | 64;
}

export function isSqlTypedNumber(value: unknown): value is SqlTypedNumber {
	return (
		typeof value === "object" &&
		value !== null &&
		(value as SqlTypedNumber).kind === "sql-typed-number" &&
		["number", "bigint"].includes(typeof (value as SqlTypedNumber).value) &&
		typeof (value as SqlTypedNumber).integer === "boolean"
	);
}
