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

export function widerSqlNumericType(
	left: SqlNumericType | undefined,
	right: SqlNumericType | undefined,
): SqlNumericType | undefined {
	if (!left || !right) return undefined;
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
