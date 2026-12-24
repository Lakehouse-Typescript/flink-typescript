import { formatSqlDecimal, isSqlDecimal, sqlDecimal } from "./sql-decimal.js";

export type SqlCastType =
	| { readonly kind: "integer"; readonly bits: 8 | 16 | 32 | 64 }
	| { readonly kind: "float"; readonly single: boolean }
	| {
			readonly kind: "decimal";
			readonly precision: number;
			readonly scale: number;
	  }
	| {
			readonly kind: "string";
			readonly length?: number;
			readonly fixed?: boolean;
	  }
	| { readonly kind: "boolean" | "date" }
	| { readonly kind: "timestamp"; readonly precision: number };

export function sqlCastType(
	name: string,
	parameters: readonly number[],
): SqlCastType | undefined {
	const [precision, scale] = parameters;
	if (["DECIMAL", "DEC", "NUMERIC"].includes(name)) {
		const p = precision ?? 10;
		const s = scale ?? 0;
		if (parameters.length > 2 || p < 1 || p > 38 || s < 0 || s > p)
			return undefined;
		return { kind: "decimal", precision: p, scale: s };
	}
	if (["CHAR", "CHARACTER", "VARCHAR"].includes(name)) {
		if (
			parameters.length > 1 ||
			(precision !== undefined && (precision < 1 || precision > 65535))
		)
			return undefined;
		return {
			kind: "string",
			...(precision === undefined
				? name === "VARCHAR"
					? {}
					: { length: 1 }
				: { length: precision }),
			fixed: name !== "VARCHAR",
		};
	}
	if (name === "TIMESTAMP") {
		const p = precision ?? 3;
		return parameters.length <= 1 && p >= 0 && p <= 3
			? { kind: "timestamp", precision: p }
			: undefined;
	}
	if (parameters.length) return undefined;
	switch (name) {
		case "TINYINT":
			return { kind: "integer", bits: 8 };
		case "SMALLINT":
			return { kind: "integer", bits: 16 };
		case "INT":
		case "INTEGER":
			return { kind: "integer", bits: 32 };
		case "BIGINT":
			return { kind: "integer", bits: 64 };
		case "FLOAT":
		case "REAL":
			return { kind: "float", single: true };
		case "DOUBLE":
			return { kind: "float", single: false };
		case "STRING":
		case "TEXT":
			return { kind: "string" };
		case "BOOLEAN":
			return { kind: "boolean" };
		case "DATE":
			return { kind: "date" };
		default:
			return undefined;
	}
}

function conversionError(): never {
	throw new TypeError("Value cannot be converted to the requested type");
}

function integerValue(value: unknown, bits: 8 | 16 | 32 | 64): number | bigint {
	let integer: bigint;
	if (typeof value === "boolean") integer = value ? 1n : 0n;
	else if (typeof value === "string") {
		// As in Flink, a fractional part is allowed and truncated.
		const match = /^([+-]?)(\d*)(?:\.(\d*))?$/u.exec(value.trim());
		if (
			!match ||
			value.length > 4096 ||
			(match[2] === "" && (match[3] ?? "") === "")
		)
			return conversionError();
		integer = BigInt(`${match[1]}${match[2] || "0"}`);
		if (BigInt.asIntN(bits, integer) !== integer) return conversionError();
	} else if (isSqlDecimal(value))
		integer = BigInt.asIntN(bits, value.unscaled / 10n ** BigInt(value.scale));
	else if (typeof value === "bigint") integer = BigInt.asIntN(bits, value);
	else if (typeof value === "number" && Number.isFinite(value)) {
		// Java narrows a double to int or long by saturating at the range,
		// then wraps to TINYINT or SMALLINT.
		const range = bits === 64 ? 64 : 32;
		const max = (1n << BigInt(range - 1)) - 1n;
		const truncated = BigInt(Math.trunc(value));
		integer = BigInt.asIntN(
			bits,
			truncated > max ? max : truncated < -max - 1n ? -max - 1n : truncated,
		);
	} else return conversionError();
	return bits === 64 ? integer : Number(integer);
}

const trueStrings = new Set(["true", "t", "yes", "y", "1"]);
const falseStrings = new Set(["false", "f", "no", "n", "0"]);

function numericText(value: unknown): string {
	if (typeof value === "boolean") return value ? "1" : "0";
	if (isSqlDecimal(value)) return formatSqlDecimal(value);
	if (typeof value === "bigint") return value.toString();
	if (typeof value === "number" && Number.isFinite(value))
		return value.toString();
	if (typeof value === "string") return value.trim();
	return conversionError();
}

function dateValue(value: unknown, dateOnly: boolean): Date {
	let date: Date;
	if (value instanceof Date) date = new Date(value.getTime());
	else if (typeof value === "string") {
		const text = value.trim();
		if (
			!/^\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?)?$/u.test(text)
		)
			return conversionError();
		const iso =
			text.length === 10 ? `${text}T00:00:00Z` : `${text.replace(" ", "T")}Z`;
		date = new Date(iso);
		if (
			!Number.isFinite(date.getTime()) ||
			date.toISOString().slice(0, 10) !== text.slice(0, 10)
		)
			return conversionError();
	} else return conversionError();
	if (!Number.isFinite(date.getTime())) return conversionError();
	if (dateOnly) date.setUTCHours(0, 0, 0, 0);
	return date;
}

/** Formats a timestamp as Flink does, with `precision` fractional digits. */
export function sqlTimestampText(value: Date, precision = 3): string {
	const text = value.toISOString().replace("T", " ").slice(0, -1);
	return text.slice(0, text.length - (precision === 0 ? 4 : 3 - precision));
}

/** Converts a scalar value using the requested SQL type. */
export function castSqlValue(value: unknown, type: SqlCastType): unknown {
	if (value == null) return null;
	switch (type.kind) {
		case "integer":
			return integerValue(value, type.bits);
		case "decimal":
			return sqlDecimal(
				isSqlDecimal(value) ? value : numericText(value),
				type.precision,
				type.scale,
			);
		case "float": {
			const text = numericText(value);
			if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/u.test(text))
				return conversionError();
			const number = type.single ? Math.fround(Number(text)) : Number(text);
			return Number.isFinite(number) ? number : conversionError();
		}
		case "boolean":
			if (typeof value === "boolean") return value;
			if (isSqlDecimal(value)) return value.unscaled !== 0n;
			if (
				(typeof value === "number" && Number.isFinite(value)) ||
				typeof value === "bigint"
			)
				return value !== 0 && value !== 0n;
			if (typeof value === "string") {
				const text = value.trim().toLowerCase();
				if (trueStrings.has(text)) return true;
				if (falseStrings.has(text)) return false;
			}
			return conversionError();
		case "string": {
			if (
				!(
					typeof value === "string" ||
					typeof value === "boolean" ||
					typeof value === "bigint" ||
					isSqlDecimal(value) ||
					(typeof value === "number" && Number.isFinite(value)) ||
					(value instanceof Date && Number.isFinite(value.getTime()))
				)
			)
				return conversionError();
			let text = isSqlDecimal(value)
				? formatSqlDecimal(value)
				: value instanceof Date
					? sqlTimestampText(value)
					: String(value);
			if (type.length !== undefined) {
				const chars = Array.from(text).slice(0, type.length);
				if (type.fixed) while (chars.length < type.length) chars.push(" ");
				text = chars.join("");
			}
			return text;
		}
		case "date":
			return dateValue(value, true);
		case "timestamp": {
			const date = dateValue(value, false);
			const unit = 10 ** (3 - type.precision);
			date.setTime(Math.floor(date.getTime() / unit) * unit);
			return date;
		}
	}
}
