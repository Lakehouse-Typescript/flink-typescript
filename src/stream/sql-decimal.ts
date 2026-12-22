/** An exact, checkpointable SQL DECIMAL value. */
export interface SqlDecimal {
	readonly kind: "sql-decimal";
	readonly unscaled: bigint;
	readonly precision: number;
	readonly scale: number;
}

type DecimalInput = string | number | bigint | SqlDecimal;
type DecimalOperator = "+" | "-" | "*" | "/" | "%";

function validType(precision: number, scale: number): boolean {
	return (
		Number.isInteger(precision) &&
		precision >= 1 &&
		precision <= 38 &&
		Number.isInteger(scale) &&
		scale >= 0 &&
		scale <= precision
	);
}

/** Checks the representation, including its precision and scale. */
export function isSqlDecimal(value: unknown): value is SqlDecimal {
	if (value === null || typeof value !== "object") return false;
	const decimal = value as Partial<SqlDecimal>;
	return (
		decimal.kind === "sql-decimal" &&
		typeof decimal.unscaled === "bigint" &&
		typeof decimal.precision === "number" &&
		typeof decimal.scale === "number" &&
		validType(decimal.precision, decimal.scale) &&
		absolute(decimal.unscaled) < 10n ** BigInt(decimal.precision)
	);
}

function absolute(value: bigint): bigint {
	return value < 0n ? -value : value;
}

function powerOfTen(exponent: number): bigint {
	return 10n ** BigInt(exponent);
}

function roundDivide(numerator: bigint, denominator: bigint): bigint {
	if (denominator === 0n) throw new RangeError("Decimal division by zero");
	const negative = numerator < 0n !== denominator < 0n;
	const divisor = absolute(denominator);
	const rounded = (absolute(numerator) + divisor / 2n) / divisor;
	return negative ? -rounded : rounded;
}

function rescale(unscaled: bigint, from: number, to: number): bigint {
	return to >= from
		? unscaled * powerOfTen(to - from)
		: roundDivide(unscaled, powerOfTen(from - to));
}

function decimalParts(value: DecimalInput): readonly [bigint, number] {
	if (isSqlDecimal(value)) return [value.unscaled, value.scale];
	if (typeof value === "number" && !Number.isFinite(value))
		throw new TypeError("Expected a finite decimal");
	const text = String(value)
		.trim()
		.replace(/^([+-]?)\./u, (_, sign: string) => `${sign}0.`);
	if (text.length > 4096) throw new TypeError("Decimal value is too large");
	const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u.exec(text);
	if (!match) throw new TypeError("Expected a decimal value");
	const exponent = Number(match[4] ?? 0);
	if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 1000)
		throw new TypeError("Decimal exponent is out of range");
	const fraction = match[3] ?? "";
	const magnitude = BigInt(match[2]! + fraction);
	return [
		match[1] === "-" ? -magnitude : magnitude,
		fraction.length - exponent,
	];
}

function makeDecimal(
	unscaled: bigint,
	precision: number,
	scale: number,
): SqlDecimal | null {
	if (absolute(unscaled) >= powerOfTen(precision)) return null;
	return Object.freeze({ kind: "sql-decimal", unscaled, precision, scale });
}

/** Returns the sign in the input's decimal type. */
export function signSqlDecimal(value: SqlDecimal): SqlDecimal | null {
	const sign = value.unscaled < 0n ? -1n : value.unscaled > 0n ? 1n : 0n;
	return makeDecimal(
		sign * powerOfTen(value.scale),
		value.precision,
		value.scale,
	);
}

/** Creates a fixed-precision decimal, rounding half away from zero. */
export function sqlDecimal(
	value: DecimalInput,
	precision: number,
	scale = 0,
): SqlDecimal {
	if (!validType(precision, scale))
		throw new RangeError(
			"Decimal precision must be 1–38 and scale 0–precision",
		);
	const [unscaled, sourceScale] = decimalParts(value);
	const result = makeDecimal(
		rescale(unscaled, sourceScale, scale),
		precision,
		scale,
	);
	if (!result) throw new TypeError("Decimal value exceeds its precision");
	return result;
}

/** Formats a decimal with its declared scale. */
export function formatSqlDecimal(value: SqlDecimal): string {
	const digits = absolute(value.unscaled)
		.toString()
		.padStart(value.scale + 1, "0");
	const sign = value.unscaled < 0n ? "-" : "";
	return value.scale
		? `${sign}${digits.slice(0, -value.scale)}.${digits.slice(-value.scale)}`
		: `${sign}${digits}`;
}

/** Compares values independently of their declared scale. */
export function compareSqlDecimals(
	left: SqlDecimal,
	right: SqlDecimal,
): number {
	const scale = Math.max(left.scale, right.scale);
	const first = rescale(left.unscaled, left.scale, scale);
	const second = rescale(right.unscaled, right.scale, scale);
	return first < second ? -1 : first > second ? 1 : 0;
}

/** Compares SQL numbers without converting decimals to floating point. */
export function compareDecimalNumbers(
	left: SqlDecimal | number | bigint,
	right: SqlDecimal | number | bigint,
): number {
	if (typeof left === "number" && !Number.isFinite(left)) {
		if (Number.isNaN(left)) return Number.NaN;
		return typeof right === "number" && !Number.isFinite(right)
			? left === right
				? 0
				: left < right
					? -1
					: 1
			: left < 0
				? -1
				: 1;
	}
	if (typeof right === "number" && !Number.isFinite(right))
		return Number.isNaN(right) ? Number.NaN : right < 0 ? 1 : -1;
	const [a, s1] = decimalParts(left);
	const [b, s2] = decimalParts(right);
	const scale = Math.max(s1, s2);
	const first = rescale(a, s1, scale);
	const second = rescale(b, s2, scale);
	return first < second ? -1 : first > second ? 1 : 0;
}

/** Converts a difference to floating point after subtracting exactly. */
export function decimalDifference(
	left: SqlDecimal | number | bigint,
	right: SqlDecimal | number | bigint,
): number {
	const [a, s1] = decimalParts(left);
	const [b, s2] = decimalParts(right);
	const scale = Math.max(s1, s2);
	return Number(`${rescale(a, s1, scale) - rescale(b, s2, scale)}e${-scale}`);
}

/** Compares a numeric difference with a limit without rounding it. */
export function compareDecimalDifference(
	left: SqlDecimal | number | bigint,
	right: SqlDecimal | number | bigint,
	limit: number,
): number {
	const [a, s1] = decimalParts(left);
	const [b, s2] = decimalParts(right);
	const [c, s3] = decimalParts(limit);
	const scale = Math.max(s1, s2, s3);
	const difference =
		rescale(a, s1, scale) - rescale(b, s2, scale) - rescale(c, s3, scale);
	return difference < 0n ? -1 : difference > 0n ? 1 : 0;
}

/** Adds or retracts a decimal in a SUM accumulator of precision 38. */
export function decimalSum(
	previous: SqlDecimal | undefined,
	value: SqlDecimal,
	delta: 1 | -1,
): SqlDecimal {
	const scale = Math.max(previous?.scale ?? 0, value.scale);
	const total =
		(previous ? rescale(previous.unscaled, previous.scale, scale) : 0n) +
		BigInt(delta) * rescale(value.unscaled, value.scale, scale);
	return sqlDecimal(`${total}e-${scale}`, 38, scale);
}

/** Rounds a decimal while retaining an exact result. */
export function roundSqlDecimal(
	value: SqlDecimal,
	places: number,
	mode: "round" | "truncate" | "ceil" | "floor",
): SqlDecimal | null {
	if (!Number.isSafeInteger(places))
		throw new RangeError("Invalid decimal places");
	if (mode === "ceil" || mode === "floor") places = 0;
	if (places >= value.scale) return value;
	const scale = Math.max(0, Math.min(value.scale, places));
	const precision =
		mode === "ceil" || mode === "floor"
			? value.precision
			: Math.min(38, value.precision - value.scale + 1 + scale);
	const shift = value.scale - places;
	if (shift > value.precision + 1) return sqlDecimal(0, precision, scale);
	const divisor = powerOfTen(shift);
	let quotient = value.unscaled / divisor;
	const remainder = value.unscaled % divisor;
	if (mode === "round") quotient = roundDivide(value.unscaled, divisor);
	if (mode === "ceil" && remainder > 0n) quotient += 1n;
	if (mode === "floor" && remainder < 0n) quotient -= 1n;
	if (places < 0) quotient *= powerOfTen(-places);
	return makeDecimal(quotient, precision, scale);
}

/** Converts a finite SQL numeric value into a decimal for exact operations. */
export function decimalFromNumeric(value: number | bigint): SqlDecimal {
	const [unscaled, scale] = decimalParts(value);
	const digits = absolute(unscaled).toString().length;
	const targetScale = Math.max(0, scale);
	const precision = Math.max(1, targetScale, digits + Math.max(0, -scale));
	return sqlDecimal(value, precision, targetScale);
}

/** A canonical token for equal decimal values. */
export function decimalKey(value: SqlDecimal): string {
	let { unscaled, scale } = value;
	while (scale > 0 && unscaled % 10n === 0n) {
		unscaled /= 10n;
		scale--;
	}
	return `${unscaled}:${scale}`;
}

function resultType(
	operator: DecimalOperator,
	left: SqlDecimal,
	right: SqlDecimal,
): readonly [number, number] {
	const p1 = left.precision;
	const p2 = right.precision;
	const s1 = left.scale;
	const s2 = right.scale;
	let scale: number;
	let precision: number;
	if (operator === "*") {
		scale = s1 + s2;
		precision = p1 + p2 + 1;
	} else if (operator === "/") {
		scale = Math.max(6, s1 + p2 + 1);
		precision = p1 - s1 + s2 + scale;
	} else {
		scale = Math.max(s1, s2);
		precision =
			operator === "%"
				? Math.min(p1 - s1, p2 - s2) + scale
				: Math.max(p1 - s1, p2 - s2) + scale + 1;
	}
	if (precision <= 38) return [precision, scale];
	// Flink preserves up to six fractional digits when reducing precision.
	return [38, Math.max(38 - (precision - scale), Math.min(scale, 6))];
}

/** Applies Flink's decimal result types and returns null on overflow. */
export function decimalArithmetic(
	operator: DecimalOperator,
	left: SqlDecimal,
	right: SqlDecimal,
): SqlDecimal | null {
	const [precision, scale] = resultType(operator, left, right);
	if (operator === "*")
		return makeDecimal(
			rescale(left.unscaled * right.unscaled, left.scale + right.scale, scale),
			precision,
			scale,
		);
	if (operator === "/") {
		const shift = scale + right.scale - left.scale;
		const numerator = left.unscaled * powerOfTen(Math.max(0, shift));
		const denominator = right.unscaled * powerOfTen(Math.max(0, -shift));
		return makeDecimal(roundDivide(numerator, denominator), precision, scale);
	}
	const commonScale = Math.max(left.scale, right.scale);
	const a = rescale(left.unscaled, left.scale, commonScale);
	const b = rescale(right.unscaled, right.scale, commonScale);
	const result = operator === "+" ? a + b : operator === "-" ? a - b : a % b;
	return makeDecimal(rescale(result, commonScale, scale), precision, scale);
}
