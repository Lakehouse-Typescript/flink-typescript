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
		if (parameters.length > 2 || p < 1 || p > 15 || s < 0 || s > p)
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
	if (typeof value === "string") {
		const text = value.trim();
		if (text.length > 4096 || !/^[+-]?\d+$/u.test(text))
			return conversionError();
		integer = BigInt(text);
		if (BigInt.asIntN(bits, integer) !== integer) return conversionError();
	} else if (typeof value === "bigint") integer = BigInt.asIntN(bits, value);
	else if (typeof value === "number" && Number.isFinite(value))
		integer = BigInt.asIntN(bits, BigInt(Math.trunc(value)));
	else return conversionError();
	return bits === 64 ? integer : Number(integer);
}

function numericText(value: unknown): string {
	if (typeof value === "bigint") return value.toString();
	if (typeof value === "number" && Number.isFinite(value))
		return value.toString();
	if (typeof value === "string") return value.trim();
	return conversionError();
}

function decimalValue(
	value: unknown,
	precision: number,
	scale: number,
): number {
	const text = numericText(value).replace(
		/^([+-]?)\./u,
		(_, sign: string) => `${sign}0.`,
	);
	if (text.length > 4096) return conversionError();
	const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u.exec(text);
	if (!match) return conversionError();
	const exponent = Number(match[4] ?? 0);
	if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 1000)
		return conversionError();
	const fraction = match[3] ?? "";
	const digits = BigInt(match[2]! + fraction);
	const shift = scale + exponent - fraction.length;
	let scaled: bigint;
	if (shift >= 0) scaled = digits * 10n ** BigInt(shift);
	else {
		const divisor = 10n ** BigInt(-shift);
		scaled = (digits + divisor / 2n) / divisor;
	}
	if (scaled >= 10n ** BigInt(precision)) return conversionError();
	return Number(match[1] === "-" ? -scaled : scaled) / 10 ** scale;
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

/** Converts a scalar value using the requested SQL type. */
export function castSqlValue(value: unknown, type: SqlCastType): unknown {
	if (value == null) return null;
	switch (type.kind) {
		case "integer":
			return integerValue(value, type.bits);
		case "decimal":
			return decimalValue(value, type.precision, type.scale);
		case "float": {
			const text = numericText(value);
			if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/u.test(text))
				return conversionError();
			const number = type.single ? Math.fround(Number(text)) : Number(text);
			return Number.isFinite(number) ? number : conversionError();
		}
		case "boolean":
			if (typeof value === "boolean") return value;
			if (
				(typeof value === "number" && Number.isFinite(value)) ||
				typeof value === "bigint"
			)
				return value !== 0 && value !== 0n;
			if (typeof value === "string" && /^(true|false)$/iu.test(value.trim()))
				return value.trim().toLowerCase() === "true";
			return conversionError();
		case "string": {
			if (
				!(
					typeof value === "string" ||
					typeof value === "boolean" ||
					typeof value === "bigint" ||
					(typeof value === "number" && Number.isFinite(value)) ||
					(value instanceof Date && Number.isFinite(value.getTime()))
				)
			)
				return conversionError();
			let text = value instanceof Date ? value.toISOString() : String(value);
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
