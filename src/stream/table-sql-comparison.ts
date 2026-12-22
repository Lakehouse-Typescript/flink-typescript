import { TableQueryError } from "./table-query-error.js";
import { compareDecimalNumbers, isSqlDecimal } from "./sql-decimal.js";

type SqlBoolean = boolean | null;

/** Compare values with SQL scalar and composite comparison semantics. */
export function compareValues(
	operator: string,
	left: unknown,
	right: unknown,
): SqlBoolean {
	if (left == null || right == null) return null;
	if (operator === "=" || operator === "<>" || operator === "!=") {
		const equal = compareSqlEquality(left, right, false);
		return operator === "=" || equal === null ? equal : !equal;
	}
	const leftType = sqlScalarType(left);
	const rightType = sqlScalarType(right);
	if (leftType === undefined || leftType !== rightType) {
		throw new TableQueryError(
			"Comparisons require values of the same scalar type (number, " +
				`string, boolean, or date), not ${sqlComparisonTypeName(left)} and ` +
				sqlComparisonTypeName(right),
		);
	}
	return compareScalarValues(operator, left, right);
}

/** Compares SQL `=` values, with NULL behavior selected for nested values. */
export function compareSqlEquality(
	left: unknown,
	right: unknown,
	nullSafe: boolean,
	activePairs = new WeakMap<object, WeakSet<object>>(),
): SqlBoolean {
	if (left == null || right == null)
		return nullSafe ? left == null && right == null : null;

	const leftType = sqlComparisonType(left);
	const rightType = sqlComparisonType(right);
	if (leftType === undefined || leftType !== rightType) {
		throw new TableQueryError(
			"Comparisons require values of the same SQL type, not " +
				`${sqlComparisonTypeName(left)} and ${sqlComparisonTypeName(right)}`,
		);
	}
	if (
		leftType === "number" ||
		leftType === "string" ||
		leftType === "boolean" ||
		leftType === "date"
	) {
		return compareScalarValues("=", left, right) === true;
	}
	if (leftType === "binary") {
		const first = left as Uint8Array;
		const second = right as Uint8Array;
		if (first.length !== second.length) return false;
		for (let index = 0; index < first.length; index++)
			if (first[index] !== second[index]) return false;
		return true;
	}

	const leftObject = left as object;
	const rightObject = right as object;
	let pairedValues = activePairs.get(leftObject);
	if (pairedValues?.has(rightObject))
		throw new TableQueryError("SQL comparison values must not contain cycles");
	if (!pairedValues) {
		pairedValues = new WeakSet<object>();
		activePairs.set(leftObject, pairedValues);
	}
	pairedValues.add(rightObject);
	try {
		if (leftType === "array") {
			const first = left as readonly unknown[];
			const second = right as readonly unknown[];
			if (first.length !== second.length) return false;
			for (let index = 0; index < first.length; index++) {
				if (
					compareSqlEquality(first[index], second[index], true, activePairs) !==
					true
				)
					return false;
			}
			return true;
		}
		if (leftType === "map")
			return compareSqlMaps(
				left as ReadonlyMap<unknown, unknown>,
				right as ReadonlyMap<unknown, unknown>,
				activePairs,
			);

		const first = left as Record<string, unknown>;
		const second = right as Record<string, unknown>;
		const firstFields = Object.keys(first).sort();
		const secondFields = Object.keys(second).sort();
		if (
			firstFields.length !== secondFields.length ||
			firstFields.some((field, index) => field !== secondFields[index])
		)
			return false;

		let unknown = false;
		for (const field of firstFields) {
			const equal = compareSqlEquality(
				first[field],
				second[field],
				nullSafe,
				activePairs,
			);
			if (equal === false) return false;
			if (equal === null) unknown = true;
		}
		return unknown ? null : true;
	} finally {
		pairedValues.delete(rightObject);
	}
}

/** Compares map keys and values without depending on insertion order. */
function compareSqlMaps(
	left: ReadonlyMap<unknown, unknown>,
	right: ReadonlyMap<unknown, unknown>,
	activePairs: WeakMap<object, WeakSet<object>>,
): boolean {
	if (left.size !== right.size) return false;
	const unmatched = [...right.entries()];
	for (const [key, value] of left) {
		const index = unmatched.findIndex(
			([otherKey]) =>
				compareSqlEquality(key, otherKey, true, activePairs) === true,
		);
		if (index === -1) return false;
		const [, otherValue] = unmatched.splice(index, 1)[0]!;
		if (compareSqlEquality(value, otherValue, true, activePairs) !== true)
			return false;
	}
	return true;
}

/** SQL null-safe equality for IS [NOT] DISTINCT FROM and collection functions. */
export function isSqlNotDistinctFrom(left: unknown, right: unknown): boolean {
	return compareSqlEquality(left, right, true) === true;
}

type SqlOrderType = "number" | "string" | "date" | "binary";

function sqlOrderType(value: unknown): SqlOrderType | undefined {
	if (value instanceof Uint8Array) return "binary";
	if (value instanceof Date && Number.isFinite(value.getTime())) return "date";
	if (
		typeof value === "number" ||
		typeof value === "bigint" ||
		isSqlDecimal(value)
	)
		return "number";
	if (typeof value === "string") return "string";
	return undefined;
}

/** Checks that array elements belong to a Flink SQL comparable type family. */
export function validateSqlOrderValues(values: readonly unknown[]): void {
	let commonType: SqlOrderType | undefined;
	for (const value of values) {
		if (value == null) continue;
		const type = sqlOrderType(value);
		if (type === undefined)
			throw new TableQueryError(
				"Array ordering requires numeric, datetime, character, or binary values",
			);
		if (commonType !== undefined && commonType !== type)
			throw new TableQueryError(
				"Array ordering values must share a comparable SQL type",
			);
		commonType = type;
	}
}

/** Compares two non-null values from a validated comparable SQL type family. */
export function compareSqlOrder(left: unknown, right: unknown): number {
	const leftType = sqlOrderType(left);
	const rightType = sqlOrderType(right);
	if (leftType === undefined || leftType !== rightType)
		throw new TableQueryError(
			"Array ordering values must share a comparable SQL type",
		);
	if (leftType === "binary") {
		const first = left as Uint8Array;
		const second = right as Uint8Array;
		const sharedLength = Math.min(first.length, second.length);
		for (let index = 0; index < sharedLength; index++) {
			if (first[index] !== second[index])
				return first[index]! < second[index]! ? -1 : 1;
		}
		return first.length - second.length;
	}
	if (compareScalarValues("<", left, right)) return -1;
	if (compareScalarValues(">", left, right)) return 1;
	return 0;
}

/** Values that support SQL equality or ordering in this evaluator. */
function sqlComparisonType(
	value: unknown,
):
	| "number"
	| "string"
	| "boolean"
	| "date"
	| "binary"
	| "array"
	| "map"
	| "row"
	| undefined {
	const scalar = sqlScalarType(value);
	if (scalar !== undefined) return scalar;
	if (value instanceof Uint8Array) return "binary";
	if (Array.isArray(value)) return "array";
	if (value instanceof Map) return "map";
	if (isSqlRowValue(value)) return "row";
	return undefined;
}

/** Plain records represent SQL row values in the Table API. */
function isSqlRowValue(value: unknown): value is Record<string, unknown> {
	if (value === null || typeof value !== "object") return false;
	const prototype = Object.getPrototypeOf(value);
	return prototype === Object.prototype || prototype === null;
}

function sqlComparisonTypeName(value: unknown): string {
	const type = sqlComparisonType(value);
	if (type !== undefined) return type;
	if (value instanceof Date) return "date";
	return typeof value;
}

/** Scalar comparison after callers have verified matching scalar types. */
function compareScalarValues(
	operator: string,
	left: unknown,
	right: unknown,
): boolean {
	if (isSqlDecimal(left) || isSqlDecimal(right)) {
		const comparison = compareDecimalNumbers(
			left as Parameters<typeof compareDecimalNumbers>[0],
			right as Parameters<typeof compareDecimalNumbers>[1],
		);
		switch (operator) {
			case "=":
				return comparison === 0;
			case "<>":
			case "!=":
				return comparison !== 0;
			case "<":
				return comparison < 0;
			case "<=":
				return comparison <= 0;
			case ">":
				return comparison > 0;
			case ">=":
				return comparison >= 0;
			default:
				throw new TableQueryError(
					`Unsupported comparison operator ${operator}`,
				);
		}
	}
	// JavaScript's relational operators compare mixed numbers and bigints
	// exactly. NaN fails every comparison, and -0 compares equal to 0.
	const first = (left instanceof Date ? left.getTime() : left) as number;
	const second = (right instanceof Date ? right.getTime() : right) as number;
	switch (operator) {
		case "=":
			return first <= second && first >= second;
		case "<>":
		case "!=":
			return !(first <= second && first >= second);
		case "<":
			return first < second;
		case "<=":
			return first <= second;
		case ">":
			return first > second;
		case ">=":
			return first >= second;
		default:
			throw new TableQueryError(`Unsupported comparison operator ${operator}`);
	}
}

/** The scalar type of a comparison operand, or undefined for other values. */
function sqlScalarType(
	value: unknown,
): "number" | "string" | "boolean" | "date" | undefined {
	if (isSqlDecimal(value)) return "number";
	if (value instanceof Date && Number.isFinite(value.getTime())) return "date";
	switch (typeof value) {
		case "number":
		case "bigint":
			return "number";
		case "string":
			return "string";
		case "boolean":
			return "boolean";
		default:
			return undefined;
	}
}
