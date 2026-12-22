import { createHash, randomUUID } from "node:crypto";
import {
	decimalArithmetic,
	decimalFromNumeric,
	formatSqlDecimal,
	isSqlDecimal,
	roundSqlDecimal,
	signSqlDecimal,
} from "./sql-decimal.js";
import {
	formatSqlDateTime,
	formatSqlDateString,
	parseSqlDate,
	parseSqlTimestamp,
	parseSqlUnixTimestamp,
} from "./table-date-format.js";
import { extractSqlDatePart } from "./table-date-time.js";
import { serializeSqlJson } from "./table-json.js";
import { sqlJsonLength, sqlJsonType } from "./table-json-path.js";
import { evaluateSqlRegex, isSqlRegexFunction } from "./table-regexp.js";
import { JavaRandom, randomSeed } from "./table-random.js";
import { TableQueryError } from "./table-query-error.js";
import {
	compareSqlOrder,
	isSqlNotDistinctFrom,
	validateSqlOrderValues,
} from "./table-sql-comparison.js";

type Arity = readonly [minimum: number, maximum: number];

const arities: Readonly<Record<string, Arity>> = {
	CARDINALITY: [1, 1],
	ELEMENT: [1, 1],
	ARRAY_APPEND: [2, 2],
	ARRAY_PREPEND: [2, 2],
	ARRAY_CONCAT: [1, Infinity],
	ARRAY_REVERSE: [1, 1],
	ARRAY_SLICE: [2, 3],
	ARRAY_CONTAINS: [2, 2],
	ARRAY_DISTINCT: [1, 1],
	ARRAY_POSITION: [2, 2],
	ARRAY_REMOVE: [2, 2],
	ARRAY_UNION: [2, 2],
	ARRAY_EXCEPT: [2, 2],
	ARRAY_INTERSECT: [2, 2],
	ARRAY_SORT: [1, 3],
	ARRAY_MAX: [1, 1],
	ARRAY_MIN: [1, 1],
	ARRAY_JOIN: [2, 3],
	MAP_KEYS: [1, 1],
	MAP_VALUES: [1, 1],
	MAP_CONTAINS_KEY: [2, 2],
	MAP_UNION: [1, Infinity],
	MAP_FROM_ARRAYS: [2, 2],
	MAP_ENTRIES: [1, 1],
	MAP_FROM_ENTRIES: [1, 1],
	YEAR: [1, 1],
	QUARTER: [1, 1],
	MONTH: [1, 1],
	WEEK: [1, 1],
	DAYOFYEAR: [1, 1],
	DAYOFMONTH: [1, 1],
	DAYOFWEEK: [1, 1],
	HOUR: [1, 1],
	MINUTE: [1, 1],
	SECOND: [1, 1],
	ASCII: [1, 1],
	CHR: [1, 1],
	MD5: [1, 1],
	SHA1: [1, 1],
	SHA224: [1, 1],
	SHA256: [1, 1],
	SHA384: [1, 1],
	SHA512: [1, 1],
	SHA2: [2, 2],
	DATE_FORMAT: [2, 2],
	FROM_UNIXTIME: [1, 2],
	TO_DATE: [1, 2],
	TO_TIMESTAMP: [1, 2],
	UNIX_TIMESTAMP: [0, 2],
	CURRENT_DATE: [0, 0],
	CURRENT_TIME: [0, 0],
	CURRENT_TIMESTAMP: [0, 0],
	CURRENT_ROW_TIMESTAMP: [0, 0],
	LOCALTIME: [0, 0],
	LOCALTIMESTAMP: [0, 0],
	NOW: [0, 0],
	UUID: [0, 0],
	UPPER: [1, 1],
	LOWER: [1, 1],
	CHAR_LENGTH: [1, 1],
	CHARACTER_LENGTH: [1, 1],
	LENGTH: [1, 1],
	CONCAT: [1, Infinity],
	CONCAT_WS: [2, Infinity],
	ELT: [2, Infinity],
	JSON_QUOTE: [1, 1],
	JSON_ARRAY: [0, Infinity],
	JSON_EXISTS: [2, 2],
	JSON_LENGTH: [1, 2],
	JSON_OBJECT: [0, Infinity],
	JSON_QUERY: [2, 2],
	JSON_STRING: [1, 1],
	JSON_VALUE: [2, 2],
	JSON_TYPE: [1, 2],
	JSON_UNQUOTE: [1, 1],
	SUBSTRING: [2, 3],
	SUBSTR: [2, 3],
	REPLACE: [3, 3],
	REGEXP: [2, 2],
	REGEXP_COUNT: [2, 2],
	REGEXP_EXTRACT: [2, 3],
	REGEXP_EXTRACT_ALL: [2, 3],
	REGEXP_INSTR: [2, 2],
	REGEXP_REPLACE: [3, 3],
	REGEXP_SUBSTR: [2, 2],
	TRIM: [1, 2],
	LTRIM: [1, 2],
	RTRIM: [1, 2],
	BTRIM: [1, 2],
	LEFT: [2, 2],
	RIGHT: [2, 2],
	LPAD: [3, 3],
	RPAD: [3, 3],
	OVERLAY: [3, 4],
	REPEAT: [2, 2],
	SPLIT: [2, 2],
	SPLIT_INDEX: [3, 3],
	FROM_BASE64: [1, 1],
	TO_BASE64: [1, 1],
	URL_ENCODE: [1, 1],
	URL_DECODE: [1, 1],
	STARTSWITH: [2, 2],
	ENDSWITH: [2, 2],
	REVERSE: [1, 1],
	INSTR: [2, 4],
	LOCATE: [2, 3],
	POSITION: [2, 3],
	TRANSLATE: [3, 3],
	INITCAP: [1, 1],
	IS_ALPHA: [1, 1],
	IS_DECIMAL: [1, 1],
	IS_DIGIT: [1, 1],
	IS_VALID_UTF8: [1, 1],
	MAKE_VALID_UTF8: [1, 1],
	BIN: [1, 1],
	HEX: [1, 1],
	UNHEX: [1, 1],
	NULLIF: [2, 2],
	IF: [3, 3],
	IFNULL: [2, 2],
	GREATEST: [1, Infinity],
	LEAST: [1, Infinity],
	ABS: [1, 1],
	CEIL: [1, 1],
	CEILING: [1, 1],
	FLOOR: [1, 1],
	ROUND: [1, 2],
	TRUNCATE: [1, 2],
	MOD: [2, 2],
	SIGN: [1, 1],
	IS_NAN: [1, 1],
	RAND: [0, 1],
	RAND_INTEGER: [1, 2],
	POWER: [2, 2],
	SQRT: [1, 1],
	EXP: [1, 1],
	LN: [1, 1],
	LOG: [1, 2],
	LOG10: [1, 1],
	LOG2: [1, 1],
	SIN: [1, 1],
	COS: [1, 1],
	TAN: [1, 1],
	ASIN: [1, 1],
	ACOS: [1, 1],
	ATAN: [1, 1],
	ATAN2: [2, 2],
	SINH: [1, 1],
	COSH: [1, 1],
	TANH: [1, 1],
	COT: [1, 1],
	DEGREES: [1, 1],
	RADIANS: [1, 1],
	PI: [0, 0],
	E: [0, 0],
};

const currentDateTimeFunctions: ReadonlySet<string> = new Set([
	"CURRENT_DATE",
	"CURRENT_TIME",
	"CURRENT_TIMESTAMP",
	"CURRENT_ROW_TIMESTAMP",
	"LOCALTIME",
	"LOCALTIMESTAMP",
	"NOW",
]);

const datePartFunctions: ReadonlySet<string> = new Set([
	"YEAR",
	"QUARTER",
	"MONTH",
	"WEEK",
	"DAYOFYEAR",
	"DAYOFMONTH",
	"DAYOFWEEK",
	"HOUR",
	"MINUTE",
	"SECOND",
]);

const dateTimeScalarFunctions: ReadonlySet<string> = new Set([
	...datePartFunctions,
	...currentDateTimeFunctions,
	"DATE_FORMAT",
	"TO_DATE",
	"TO_TIMESTAMP",
	"FROM_UNIXTIME",
	"UNIX_TIMESTAMP",
]);

export function isSqlScalarFunction(name: string): boolean {
	return Object.hasOwn(arities, name.toUpperCase());
}

export function sqlScalarArity(name: string): Arity {
	return arities[name.toUpperCase()]!;
}

function string(value: unknown): string {
	if (typeof value !== "string") throw new TableQueryError("Expected a string");
	return value;
}

function ascii(value: string): number {
	const first = Array.from(value)[0];
	if (first === undefined) return 0;
	const rawCodePoint = first.codePointAt(0)!;
	const codePoint =
		rawCodePoint >= 0xd800 && rawCodePoint <= 0xdfff ? 0xfffd : rawCodePoint;
	const firstByte =
		codePoint <= 0x7f
			? codePoint
			: codePoint <= 0x7ff
				? 0xc0 | (codePoint >> 6)
				: codePoint <= 0xffff
					? 0xe0 | (codePoint >> 12)
					: 0xf0 | (codePoint >> 18);
	return firstByte < 0x80 ? firstByte : firstByte - 0x100;
}

function numeric(value: unknown): number | bigint {
	if (isSqlDecimal(value)) return Number(formatSqlDecimal(value));
	if (typeof value !== "number" && typeof value !== "bigint")
		throw new TableQueryError("Expected a number");
	return value;
}

function integer(value: unknown): number {
	const n = numeric(value);
	if (
		typeof n !== "number" ||
		!Number.isInteger(n) ||
		n < -2147483648 ||
		n > 2147483647
	)
		throw new TableQueryError("Expected a 32-bit integer");
	return n;
}

function sqlArray(value: unknown, functionName: string): readonly unknown[] {
	if (!Array.isArray(value))
		throw new TableQueryError(`${functionName} requires an ARRAY`);
	return value;
}

function sqlMap(
	value: unknown,
	functionName: string,
): ReadonlyMap<unknown, unknown> {
	if (!(value instanceof Map))
		throw new TableQueryError(`${functionName} requires a MAP`);
	return value;
}

const noSqlMapKey = Symbol("no SQL map key");

function canUseNativeSqlMapLookup(key: unknown): boolean {
	return (
		key === null ||
		typeof key === "string" ||
		typeof key === "boolean" ||
		typeof key === "bigint" ||
		(typeof key === "number" && !Number.isNaN(key))
	);
}

function existingSqlMapKey(
	map: ReadonlyMap<unknown, unknown>,
	key: unknown,
): unknown | typeof noSqlMapKey {
	const normalizedKey = key == null ? null : key;
	if (canUseNativeSqlMapLookup(normalizedKey) && map.has(normalizedKey))
		return normalizedKey;
	for (const existingKey of map.keys())
		if (isSqlNotDistinctFrom(existingKey, normalizedKey)) return existingKey;
	return noSqlMapKey;
}

function hasSqlMapKey(
	map: ReadonlyMap<unknown, unknown>,
	key: unknown,
): boolean {
	return existingSqlMapKey(map, key) !== noSqlMapKey;
}

function setSqlMapEntry(
	map: Map<unknown, unknown>,
	key: unknown,
	value: unknown,
): void {
	const normalizedKey = key == null ? null : key;
	const existingKey = existingSqlMapKey(map, normalizedKey);
	map.set(existingKey === noSqlMapKey ? normalizedKey : existingKey, value);
}

function mapEntryFields(value: unknown): readonly [unknown, unknown] {
	if (value === null || typeof value !== "object")
		throw new TableQueryError(
			"MAP_FROM_ENTRIES requires ROW entries with exactly two fields",
		);
	const prototype = Object.getPrototypeOf(value);
	if (prototype !== Object.prototype && prototype !== null)
		throw new TableQueryError(
			"MAP_FROM_ENTRIES requires ROW entries with exactly two fields",
		);
	const row = value as Record<string, unknown>;
	const fields = Object.keys(row);
	if (fields.length !== 2)
		throw new TableQueryError(
			"MAP_FROM_ENTRIES requires ROW entries with exactly two fields",
		);
	return [row[fields[0]!] ?? null, row[fields[1]!] ?? null];
}

function arraySliceOffset(offset: number, length: number): number {
	return offset > 0 ? offset - 1 : offset < 0 ? length + offset : 0;
}

function distinctSqlArray(values: readonly unknown[]): unknown[] {
	const result: unknown[] = [];
	for (const value of values)
		if (!result.some((existing) => isSqlNotDistinctFrom(existing, value)))
			result.push(value);
	return result;
}

function arrayExtremum(values: readonly unknown[], greatest: boolean): unknown {
	let result: unknown = null;
	for (const value of values) {
		if (value == null) continue;
		if (
			result == null ||
			(greatest
				? compareSqlOrder(value, result) > 0
				: compareSqlOrder(value, result) < 0)
		)
			result = value;
	}
	return result;
}

function sortSqlArray(
	values: readonly unknown[],
	ascending: boolean,
	nullFirst: boolean,
): unknown[] {
	return values.slice().sort((left, right) => {
		if (left == null) return right == null ? 0 : nullFirst ? -1 : 1;
		if (right == null) return nullFirst ? 1 : -1;
		const order = compareSqlOrder(left, right);
		return ascending ? order : -order;
	});
}

function joinSqlArray(
	values: readonly unknown[],
	delimiter: string,
	nullReplacement: string | undefined,
): string {
	const parts: string[] = [];
	for (const value of values) {
		if (value == null) {
			if (nullReplacement !== undefined) parts.push(nullReplacement);
		} else parts.push(string(value));
	}
	return parts.join(delimiter);
}

function evaluateSqlArrayFunction(
	name: string,
	args: readonly unknown[],
): ScalarEvaluation {
	if (name === "ARRAY_APPEND" || name === "ARRAY_PREPEND") {
		if (args[0] == null) return { handled: true, value: null };
		const result = [...sqlArray(args[0], name)];
		if (name === "ARRAY_APPEND") result.push(args[1]);
		else result.unshift(args[1]);
		return { handled: true, value: result };
	}
	if (name === "ARRAY_CONTAINS") {
		if (args[0] == null) return { handled: true, value: null };
		const array = sqlArray(args[0], name);
		return {
			handled: true,
			value: array.some((value) => isSqlNotDistinctFrom(value, args[1])),
		};
	}
	if (name === "ARRAY_REMOVE") {
		if (args[0] == null) return { handled: true, value: null };
		const array = sqlArray(args[0], name);
		return {
			handled: true,
			value: array.filter((value) => !isSqlNotDistinctFrom(value, args[1])),
		};
	}
	if (
		name !== "ARRAY_CONCAT" &&
		name !== "ARRAY_REVERSE" &&
		name !== "ARRAY_SLICE" &&
		name !== "ARRAY_DISTINCT" &&
		name !== "ARRAY_POSITION" &&
		name !== "ARRAY_UNION" &&
		name !== "ARRAY_EXCEPT" &&
		name !== "ARRAY_INTERSECT" &&
		name !== "ARRAY_SORT" &&
		name !== "ARRAY_MAX" &&
		name !== "ARRAY_MIN" &&
		name !== "ARRAY_JOIN"
	)
		return { handled: false };
	if (args.some((value) => value == null))
		return { handled: true, value: null };
	const array = sqlArray(args[0], name);
	if (name === "ARRAY_JOIN")
		return {
			handled: true,
			value: joinSqlArray(
				array,
				string(args[1]),
				args.length === 3 ? string(args[2]) : undefined,
			),
		};
	if (name === "ARRAY_MAX" || name === "ARRAY_MIN") {
		validateSqlOrderValues(array);
		return {
			handled: true,
			value: arrayExtremum(array, name === "ARRAY_MAX"),
		};
	}
	if (name === "ARRAY_SORT") {
		const ascending = args.length > 1 ? args[1] : true;
		if (typeof ascending !== "boolean")
			throw new TableQueryError("ARRAY_SORT ascending_order must be BOOLEAN");
		const nullFirst = args.length > 2 ? args[2] : ascending;
		if (typeof nullFirst !== "boolean")
			throw new TableQueryError("ARRAY_SORT null_first must be BOOLEAN");
		validateSqlOrderValues(array);
		return {
			handled: true,
			value: sortSqlArray(array, ascending, nullFirst),
		};
	}
	if (name === "ARRAY_DISTINCT")
		return { handled: true, value: distinctSqlArray(array) };
	if (name === "ARRAY_POSITION") {
		const index = array.findIndex((value) =>
			isSqlNotDistinctFrom(value, args[1]),
		);
		return { handled: true, value: index + 1 };
	}
	if (name === "ARRAY_UNION")
		return {
			handled: true,
			value: distinctSqlArray([...array, ...sqlArray(args[1], name)]),
		};
	if (name === "ARRAY_EXCEPT" || name === "ARRAY_INTERSECT") {
		const second = sqlArray(args[1], name);
		const value = distinctSqlArray(array).filter((element) => {
			const included = second.some((candidate) =>
				isSqlNotDistinctFrom(element, candidate),
			);
			return name === "ARRAY_INTERSECT" ? included : !included;
		});
		return { handled: true, value };
	}
	if (name === "ARRAY_CONCAT") {
		const result: unknown[] = [];
		for (const value of args)
			for (const element of sqlArray(value, name)) result.push(element);
		return { handled: true, value: result };
	}
	if (name === "ARRAY_REVERSE")
		return { handled: true, value: array.slice().reverse() };
	const start = arraySliceOffset(integer(args[1]), array.length);
	const end =
		args.length > 2
			? arraySliceOffset(integer(args[2]), array.length)
			: array.length - 1;
	const value =
		start > end || start >= array.length || end < 0
			? []
			: array.slice(Math.max(0, start), Math.min(array.length, end + 1));
	return { handled: true, value };
}

function currentSqlDateTime(name: string): Date {
	const now = new Date();
	switch (name) {
		case "CURRENT_DATE":
			return new Date(
				Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()),
			);
		case "CURRENT_TIME":
		case "LOCALTIME":
			return new Date(
				Date.UTC(
					1970,
					0,
					1,
					now.getUTCHours(),
					now.getUTCMinutes(),
					now.getUTCSeconds(),
				),
			);
		default:
			return now;
	}
}

function evaluateSqlDateTimeScalar(
	name: string,
	args: readonly unknown[],
): unknown {
	if (datePartFunctions.has(name)) return extractSqlDatePart(name, args[0]);
	if (name === "DATE_FORMAT") {
		const pattern = string(args[1]);
		return typeof args[0] === "string"
			? formatSqlDateString(args[0], pattern)
			: formatSqlDateTime(args[0], pattern);
	}
	if (name === "TO_DATE")
		return parseSqlDate(
			string(args[0]),
			args.length > 1 ? string(args[1]) : undefined,
		);
	if (name === "TO_TIMESTAMP")
		return parseSqlTimestamp(
			string(args[0]),
			args.length > 1 ? string(args[1]) : undefined,
		);
	if (name === "FROM_UNIXTIME") {
		const milliseconds = Number(numeric(args[0])) * 1000;
		if (!Number.isFinite(milliseconds) || Math.abs(milliseconds) > 8.64e15)
			throw new TableQueryError(
				"FROM_UNIXTIME value is outside the supported timestamp range",
			);
		return formatSqlDateTime(
			new Date(milliseconds),
			args.length > 1 ? string(args[1]) : "yyyy-MM-dd HH:mm:ss",
			"simple-date-format",
		);
	}
	if (name === "UNIX_TIMESTAMP") {
		if (!args.length) return Math.floor(Date.now() / 1000);
		return parseSqlUnixTimestamp(
			string(args[0]),
			args.length > 1 ? string(args[1]) : undefined,
		);
	}
	if (currentDateTimeFunctions.has(name)) return currentSqlDateTime(name);
	return undefined;
}

function signedLong(value: unknown): bigint {
	const valueNumber = numeric(value);
	const result =
		typeof valueNumber === "bigint"
			? valueNumber
			: Number.isSafeInteger(valueNumber)
				? BigInt(valueNumber)
				: undefined;
	if (
		result === undefined ||
		result < -(1n << 63n) ||
		result > (1n << 63n) - 1n
	)
		throw new TableQueryError("Expected a 64-bit integer");
	return result;
}

function integerDigits(value: bigint, radix: 2 | 16): string {
	const digits = BigInt.asUintN(64, value).toString(radix);
	const width = radix === 2 ? 64 : 16;
	return (value < 0n ? digits.padStart(width, "0") : digits).toUpperCase();
}

function hexString(value: string): string {
	return Array.from(javaUtf8Bytes(value), (byte) =>
		byte.toString(16).padStart(2, "0"),
	)
		.join("")
		.toUpperCase();
}

function hexDigit(code: number): number {
	if (code >= 0x30 && code <= 0x39) return code - 0x30;
	if (code >= 0x41 && code <= 0x46) return code - 0x41 + 10;
	if (code >= 0x61 && code <= 0x66) return code - 0x61 + 10;
	return -1;
}

function unhex(value: string): Uint8Array | null {
	const bytes = new TextEncoder().encode(value);
	const output = new Uint8Array((bytes.length + 1) >> 1);
	let inputIndex = bytes.length - 2;
	let outputIndex = output.length - 1;
	while (inputIndex >= 0) {
		const high = hexDigit(bytes[inputIndex]!);
		const low = hexDigit(bytes[inputIndex + 1]!);
		if (high < 0 || low < 0) return null;
		output[outputIndex--] = (high << 4) | low;
		inputIndex -= 2;
	}
	if (inputIndex === -1 && hexDigit(bytes[0]!) < 0) return null;
	return output;
}

function utf8Continuation(byte: number): boolean {
	return byte >= 0x80 && byte <= 0xbf;
}

function isValidUtf8(value: unknown): boolean {
	if (!(value instanceof Uint8Array))
		throw new TableQueryError("IS_VALID_UTF8 requires a binary value");
	for (let index = 0; index < value.length; ) {
		const first = value[index]!;
		if (first <= 0x7f) {
			index += 1;
			continue;
		}
		if (first >= 0xc2 && first <= 0xdf) {
			if (index + 1 >= value.length || !utf8Continuation(value[index + 1]!))
				return false;
			index += 2;
			continue;
		}
		if (first >= 0xe0 && first <= 0xef) {
			if (index + 2 >= value.length) return false;
			const second = value[index + 1]!;
			if (
				!utf8Continuation(value[index + 2]!) ||
				(first === 0xe0
					? second < 0xa0 || second > 0xbf
					: first === 0xed
						? second < 0x80 || second > 0x9f
						: !utf8Continuation(second))
			)
				return false;
			index += 3;
			continue;
		}
		if (first >= 0xf0 && first <= 0xf4) {
			if (index + 3 >= value.length) return false;
			const second = value[index + 1]!;
			if (
				!utf8Continuation(value[index + 2]!) ||
				!utf8Continuation(value[index + 3]!) ||
				(first === 0xf0
					? second < 0x90 || second > 0xbf
					: first === 0xf4
						? second < 0x80 || second > 0x8f
						: !utf8Continuation(second))
			)
				return false;
			index += 4;
			continue;
		}
		return false;
	}
	return true;
}

const lenientUtf8Decoder = new TextDecoder("utf-8", { ignoreBOM: true });

function makeValidUtf8(value: unknown): string {
	if (!(value instanceof Uint8Array))
		throw new TableQueryError("MAKE_VALID_UTF8 requires a binary value");
	return lenientUtf8Decoder.decode(value);
}

function jsonQuote(value: string): string {
	const output = ['"'];
	for (let index = 0; index < value.length; index += 1) {
		const codePoint = value.codePointAt(index)!;
		if (codePoint >= 0x80) {
			output.push(`\\u${codePoint.toString(16).padStart(4, "0")}`);
			continue;
		}
		switch (codePoint) {
			case 0x22:
				output.push('\\"');
				break;
			case 0x5c:
				output.push("\\\\");
				break;
			case 0x2f:
				output.push("\\/");
				break;
			case 0x08:
				output.push("\\b");
				break;
			case 0x0c:
				output.push("\\f");
				break;
			case 0x0a:
				output.push("\\n");
				break;
			case 0x0d:
				output.push("\\r");
				break;
			case 0x09:
				output.push("\\t");
				break;
			default:
				output.push(String.fromCharCode(codePoint));
		}
	}
	output.push('"');
	return output.join("");
}

function jsonUnquote(value: string): string {
	if (value.length < 2 || value[0] !== '"' || value.at(-1) !== '"')
		return value;
	const output: string[] = [];
	for (let index = 1; index < value.length - 1; index += 1) {
		const character = value[index]!;
		if (character !== "\\") {
			if (character.charCodeAt(0) < 0x20) return value;
			output.push(character);
			continue;
		}
		const escaped = value[++index];
		if (escaped === undefined) return value;
		switch (escaped) {
			case '"':
			case "\\":
			case "/":
				output.push(escaped);
				break;
			case "b":
				output.push("\b");
				break;
			case "f":
				output.push("\f");
				break;
			case "n":
				output.push("\n");
				break;
			case "r":
				output.push("\r");
				break;
			case "t":
				output.push("\t");
				break;
			case "u": {
				const hex = value.slice(index + 1, index + 5);
				if (!/^[\da-f]{4}$/iu.test(hex)) return value;
				output.push(String.fromCharCode(Number.parseInt(hex, 16)));
				index += 4;
				break;
			}
			default:
				return value;
		}
	}
	return output.join("");
}

function trim(
	value: string,
	characters: string,
	leading: boolean,
	trailing: boolean,
): string {
	const chars = Array.from(value);
	const set = new Set(Array.from(characters));
	let start = 0;
	let end = chars.length;
	while (leading && start < end && set.has(chars[start]!)) start++;
	while (trailing && end > start && set.has(chars[end - 1]!)) end--;
	return chars.slice(start, end).join("");
}

function substring(
	value: string,
	start: number,
	length?: number,
): string | null {
	if (length !== undefined && length < 0) return null;
	const chars = Array.from(value);
	const startIndex = start < 0 ? chars.length + start : Math.max(0, start - 1);
	if (startIndex < 0 || startIndex >= chars.length) return "";
	const end =
		length === undefined
			? chars.length
			: Math.min(chars.length, startIndex + length);
	return chars.slice(startIndex, end).join("");
}

function javaWhitespace(codePoint: number): boolean {
	return (
		(codePoint >= 0x09 && codePoint <= 0x0d) ||
		(codePoint >= 0x1c && codePoint <= 0x1f) ||
		codePoint === 0x20 ||
		codePoint === 0x1680 ||
		(codePoint >= 0x2000 && codePoint <= 0x2006) ||
		(codePoint >= 0x2008 && codePoint <= 0x200a) ||
		codePoint === 0x2028 ||
		codePoint === 0x2029 ||
		codePoint === 0x205f ||
		codePoint === 0x3000
	);
}

function splitWhitespacePreservingEmptyTokens(value: string): string[] {
	const parts: string[] = [];
	let start = 0;
	for (let offset = 0; offset < value.length; ) {
		const codePoint = value.codePointAt(offset)!;
		const width = codePoint > 0xffff ? 2 : 1;
		if (javaWhitespace(codePoint)) {
			parts.push(value.slice(start, offset));
			offset += width;
			start = offset;
		} else {
			offset += width;
		}
	}
	parts.push(value.slice(start));
	return parts;
}

function splitIndex(
	value: string,
	separator: string,
	index: number,
): string | null {
	if (value.length === 0 || index < 0) return null;
	const parts =
		separator.length === 0
			? splitWhitespacePreservingEmptyTokens(value)
			: value.split(separator);
	return parts[index] ?? null;
}

function split(value: string, delimiter: string): string[] {
	if (!value) return [];
	if (delimiter) return value.split(delimiter);
	return value.split("").map((character) => {
		const code = character.charCodeAt(0);
		return code >= 0xd800 && code <= 0xdfff ? "?" : character;
	});
}

function urlEncode(value: string): string {
	const bytes = javaUtf8Bytes(value);
	return Array.from(bytes, (byte) => {
		if (
			(byte >= 0x41 && byte <= 0x5a) ||
			(byte >= 0x61 && byte <= 0x7a) ||
			(byte >= 0x30 && byte <= 0x39) ||
			[0x2e, 0x2d, 0x2a, 0x5f].includes(byte)
		)
			return String.fromCharCode(byte);
		if (byte === 0x20) return "+";
		return `%${byte.toString(16).padStart(2, "0").toUpperCase()}`;
	}).join("");
}

function javaUtf8Bytes(value: string): Uint8Array {
	const wellFormed = Array.from(value, (character) => {
		const codePoint = character.codePointAt(0)!;
		return codePoint >= 0xd800 && codePoint <= 0xdfff ? "?" : character;
	}).join("");
	return new TextEncoder().encode(wellFormed);
}

function base64Digit(code: number): number {
	if (code >= 0x41 && code <= 0x5a) return code - 0x41;
	if (code >= 0x61 && code <= 0x7a) return code - 0x61 + 26;
	if (code >= 0x30 && code <= 0x39) return code - 0x30 + 52;
	if (code === 0x2b) return 62;
	if (code === 0x2f) return 63;
	return -1;
}

function decodeBase64Bytes(value: string): Uint8Array {
	const padding = value.endsWith("=") ? (value.endsWith("==") ? 2 : 1) : 0;
	const dataLength = value.length - padding;
	const remainder = dataLength % 4;
	if (
		(padding > 0 && value.length % 4 !== 0) ||
		remainder === 1 ||
		(padding === 1 && remainder !== 3) ||
		(padding === 2 && remainder !== 2)
	)
		throw new TableQueryError("Invalid Base64 input");

	const bytes = new Uint8Array(Math.floor((dataLength * 6) / 8));
	let accumulator = 0;
	let bits = 0;
	let output = 0;
	for (let index = 0; index < dataLength; index++) {
		const digit = base64Digit(value.charCodeAt(index));
		if (digit < 0) throw new TableQueryError("Invalid Base64 input");
		accumulator = (accumulator << 6) | digit;
		bits += 6;
		if (bits >= 8) {
			bits -= 8;
			bytes[output++] = (accumulator >> bits) & 0xff;
			accumulator &= (1 << bits) - 1;
		}
	}
	return bytes;
}

function encodeBase64(value: unknown): string {
	const bytes =
		typeof value === "string"
			? javaUtf8Bytes(value)
			: value instanceof Uint8Array
				? value
				: undefined;
	if (!bytes)
		throw new TableQueryError("TO_BASE64 expects a string or binary value");
	const alphabet =
		"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
	const encoded: string[] = [];
	for (let index = 0; index < bytes.length; index += 3) {
		const first = bytes[index]!;
		const hasSecond = index + 1 < bytes.length;
		const hasThird = index + 2 < bytes.length;
		const second = hasSecond ? bytes[index + 1]! : 0;
		const third = hasThird ? bytes[index + 2]! : 0;
		encoded.push(
			alphabet[first >> 2]!,
			alphabet[((first & 0x03) << 4) | (second >> 4)]!,
			hasSecond ? alphabet[((second & 0x0f) << 2) | (third >> 6)]! : "=",
			hasThird ? alphabet[third & 0x3f]! : "=",
		);
	}
	return encoded.join("");
}

function urlDecode(value: string): string | null {
	const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
	let decoded = "";
	for (let offset = 0; offset < value.length; ) {
		if (value[offset] === "+") {
			decoded += " ";
			offset++;
			continue;
		}
		if (value[offset] !== "%") {
			decoded += value[offset];
			offset++;
			continue;
		}
		const bytes: number[] = [];
		while (value[offset] === "%") {
			const hex = value.slice(offset + 1, offset + 3);
			if (!/^[\da-f]{2}$/iu.test(hex)) return null;
			bytes.push(Number.parseInt(hex, 16));
			offset += 3;
		}
		decoded += decoder.decode(Uint8Array.from(bytes));
	}
	return decoded;
}

function pad(
	value: string,
	length: number,
	padString: string,
	left: boolean,
): string | null {
	if (length < 0 || padString.length === 0) return null;
	const chars = Array.from(value);
	if (chars.length >= length) return chars.slice(0, length).join("");
	const padChars = Array.from(padString);
	const count = length - chars.length;
	try {
		const pattern = padChars.join("");
		const padding =
			pattern.repeat(Math.floor(count / padChars.length)) +
			padChars.slice(0, count % padChars.length).join("");
		return left ? padding + value : value + padding;
	} catch (error) {
		if (!(error instanceof RangeError)) throw error;
		throw new TableQueryError("PADDING result is too large");
	}
}

function overlay(
	value: string,
	replacement: string,
	startValue: unknown,
	lengthValue?: unknown,
): string {
	const start = signedLong(startValue);
	if (start < 1n || start > BigInt(value.length)) return value;
	const units = value.split("");
	const startIndex = Number(start - 1n);
	const prefix = units.slice(0, startIndex).join("");
	const length =
		lengthValue === undefined
			? BigInt(replacement.length)
			: signedLong(lengthValue);
	if (length <= 0n) return prefix + replacement;
	const suffixIndex = BigInt(startIndex) + length;
	const suffix =
		suffixIndex >= BigInt(units.length)
			? ""
			: units.slice(Number(suffixIndex)).join("");
	return prefix + replacement + suffix;
}

function position(haystack: string, needle: string, start = 1): number {
	const chars = Array.from(haystack);
	const search = Array.from(needle);
	if (search.length === 0) return 1;
	const startIndex = Math.max(0, start - 1);
	for (
		let index = startIndex;
		index + search.length <= chars.length;
		index += 1
	) {
		if (
			search.every((character, offset) => chars[index + offset] === character)
		)
			return index + 1;
	}
	return 0;
}

function instr(
	haystack: string,
	needle: string,
	start = 1,
	occurrence = 1,
): number {
	if (occurrence < 1)
		throw new TableQueryError("INSTR occurrence must be positive");
	const chars = Array.from(haystack);
	const search = Array.from(needle);
	if (start === 0) return 0;
	if (search.length === 0) return start < 0 ? chars.length + 1 : 1;

	const direction = start < 0 ? -1 : 1;
	const firstIndex =
		start < 0
			? Math.min(
					chars.length - search.length,
					chars.length + start - search.length + 1,
				)
			: start - 1;
	let found = 0;
	for (
		let index = firstIndex;
		index >= 0 && index + search.length <= chars.length;
		index += direction
	) {
		if (
			!search.every((character, offset) => chars[index + offset] === character)
		)
			continue;
		if (++found === occurrence) return index + 1;
	}
	return 0;
}

function rounded(
	value: number | bigint,
	places: number,
	truncate: boolean,
): number | bigint {
	if (typeof value === "number") {
		if (!Number.isFinite(value))
			throw new TableQueryError(
				`${truncate ? "TRUNCATE" : "ROUND"} requires a finite number`,
			);
		if (truncate && Math.abs(value) >= 1e20)
			throw new TableQueryError("TRUNCATE floating value must be below 1E20");
	}
	const text = String(value);
	const match = /^(-?)(\d+)(?:\.(\d+))?(?:e([+-]?\d+))?$/iu.exec(text);
	if (!match) return value;
	const fraction = match[3] ?? "";
	const shift = places + Number(match[4] ?? 0) - fraction.length;
	if (shift >= 0) return value;
	if (-shift > match[2]!.length + fraction.length)
		return typeof value === "bigint" ? 0n : 0;
	const divisor = 10n ** BigInt(-shift);
	const digits = BigInt(match[2]! + fraction);
	const scaled = (digits + (truncate ? 0n : divisor / 2n)) / divisor;
	const signed = match[1] === "-" ? -scaled : scaled;
	if (typeof value === "bigint")
		return places < 0 ? signed * 10n ** BigInt(-places) : value;
	return Number(`${signed}e${-places}`);
}

function translate(value: string, from: string, to: string): string {
	const source = Array.from(from);
	const target = Array.from(to);
	const replacements = new Map<string, string>();
	for (const [index, char] of source.entries())
		if (!replacements.has(char)) replacements.set(char, target[index] ?? "");
	return Array.from(value, (char) => replacements.get(char) ?? char).join("");
}

const hashAlgorithms: Readonly<Record<string, string>> = {
	MD5: "md5",
	SHA1: "sha1",
	SHA224: "sha224",
	SHA256: "sha256",
	SHA384: "sha384",
	SHA512: "sha512",
};

function hash(value: unknown, algorithm: string): string {
	if (typeof value !== "string" && !(value instanceof Uint8Array))
		throw new TableQueryError("Hash functions expect a string or binary value");
	return createHash(algorithm).update(value).digest("hex");
}

const unicodeLetter = /^\p{L}$/u;
const unicodeDigit = /^\p{Nd}$/u;
const javaDecimalNumber =
	/^[+-]?(?:(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?[fFdD]?|NaN|Infinity)$/;
const javaHexadecimalNumber =
	/^[+-]?0[xX](?:[0-9a-fA-F]+(?:\.[0-9a-fA-F]*)?|\.[0-9a-fA-F]+)[pP][+-]?[0-9]+[fFdD]?$/;
const javaDecimalDigitZeroes = [
	0x0030, 0x0660, 0x06f0, 0x07c0, 0x0966, 0x09e6, 0x0a66, 0x0ae6, 0x0b66,
	0x0be6, 0x0c66, 0x0ce6, 0x0d66, 0x0de6, 0x0e50, 0x0ed0, 0x0f20, 0x1040,
	0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0, 0x1a80, 0x1a90, 0x1b50, 0x1bb0,
	0x1c40, 0x1c50, 0xa620, 0xa8d0, 0xa900, 0xa9d0, 0xa9f0, 0xaa50, 0xabf0,
	0xff10,
];

function javaDigit(character: string): number {
	if (!unicodeDigit.test(character)) return -1;
	const code = character.charCodeAt(0);
	for (const zero of javaDecimalDigitZeroes)
		if (code >= zero && code <= zero + 9) return code - zero;
	return -1;
}

function javaIntegerInRange(
	value: string,
	minimum: bigint,
	maximum: bigint,
): boolean {
	if (!value) return false;
	let index = 0;
	let negative = false;
	if (value[0] === "+" || value[0] === "-") {
		negative = value[0] === "-";
		index++;
	}
	if (index === value.length) return false;
	const limit = negative ? -minimum : maximum;
	let magnitude = 0n;
	for (; index < value.length; index++) {
		const digit = javaDigit(value[index]!);
		if (digit < 0) return false;
		magnitude = magnitude * 10n + BigInt(digit);
		if (magnitude > limit) return false;
	}
	return true;
}

function javaDoubleSyntax(value: string): boolean {
	let start = 0;
	let end = value.length;
	while (start < end && value.charCodeAt(start) <= 0x20) start++;
	while (end > start && value.charCodeAt(end - 1) <= 0x20) end--;
	const trimmed = value.slice(start, end);
	return javaDecimalNumber.test(trimmed) || javaHexadecimalNumber.test(trimmed);
}

function isDecimal(value: string): boolean {
	return (
		javaIntegerInRange(value, -2147483648n, 2147483647n) ||
		javaIntegerInRange(value, -9223372036854775808n, 9223372036854775807n) ||
		javaDoubleSyntax(value)
	);
}

function isAlpha(value: string): boolean {
	if (!value) return false;
	for (let index = 0; index < value.length; index++)
		if (!unicodeLetter.test(value[index]!)) return false;
	return true;
}

function isDigit(value: string): boolean {
	if (!value) return false;
	for (let index = 0; index < value.length; index++)
		if (!unicodeDigit.test(value[index]!)) return false;
	return true;
}

function sha2Algorithm(value: unknown): string {
	const bits = signedLong(value);
	const algorithm =
		bits === 224n
			? "sha224"
			: bits === 256n
				? "sha256"
				: bits === 384n
					? "sha384"
					: bits === 512n
						? "sha512"
						: undefined;
	if (!algorithm)
		throw new TableQueryError("SHA2 hash length must be 224, 256, 384 or 512");
	return algorithm;
}

function stringFunction(name: string, args: readonly unknown[]): unknown {
	const first = string(args[0]);
	switch (name) {
		case "UPPER":
			return first.toUpperCase();
		case "LOWER":
			return first.toLowerCase();
		case "ASCII":
			return ascii(first);
		case "IS_ALPHA":
			return isAlpha(first);
		case "IS_DECIMAL":
			return isDecimal(first);
		case "IS_DIGIT":
			return isDigit(first);
		case "JSON_QUOTE":
			return jsonQuote(first);
		case "JSON_UNQUOTE":
			return jsonUnquote(first);
		case "CHAR_LENGTH":
		case "CHARACTER_LENGTH":
		case "LENGTH":
			return Array.from(first).length;
		case "CONCAT":
			return args.map(string).join("");
		case "CONCAT_WS":
			return args
				.slice(1)
				.filter((v) => v != null)
				.map(string)
				.join(first);
		case "SUBSTR":
		case "SUBSTRING":
			return substring(
				first,
				integer(args[1]),
				args.length > 2 ? integer(args[2]) : undefined,
			);
		case "LEFT":
			return Array.from(first)
				.slice(0, Math.max(0, integer(args[1])))
				.join("");
		case "RIGHT": {
			const count = Math.max(0, integer(args[1]));
			return count ? Array.from(first).slice(-count).join("") : "";
		}
		case "REVERSE":
			return Array.from(first).reverse().join("");
		case "SPLIT":
			return split(first, string(args[1]));
		case "SPLIT_INDEX":
			return splitIndex(first, string(args[1]), integer(args[2]));
		case "URL_ENCODE":
			return urlEncode(first);
		case "URL_DECODE":
			return urlDecode(first);
		case "LPAD":
		case "RPAD":
			return pad(first, integer(args[1]), string(args[2]), name === "LPAD");
		case "OVERLAY":
			return overlay(first, string(args[1]), args[2], args[3]);
		case "TRIM": {
			const chars = args.length > 1 ? string(args[1]) : " ";
			return trim(first, chars, true, true);
		}
		case "LTRIM":
		case "RTRIM":
		case "BTRIM":
			return trim(
				first,
				args.length > 1 ? string(args[1]) : " ",
				name !== "RTRIM",
				name !== "LTRIM",
			);
		case "REPLACE": {
			const search = string(args[1]);
			const replacement = string(args[2]);
			if (search) return first.split(search).join(replacement);
			if (!first) return replacement;
			return `${replacement}${first.split("").join(replacement)}${replacement}`;
		}
		case "STARTSWITH":
			return first.startsWith(string(args[1]));
		case "ENDSWITH":
			return first.endsWith(string(args[1]));
		case "INSTR":
			return instr(
				first,
				string(args[1]),
				args.length > 2 ? integer(args[2]) : 1,
				args.length > 3 ? integer(args[3]) : 1,
			);
		case "POSITION":
		case "LOCATE":
			return position(
				string(args[1]),
				first,
				args.length > 2 ? integer(args[2]) : 1,
			);
		case "TRANSLATE":
			return translate(first, string(args[1]), string(args[2]));
		case "REPEAT": {
			const count = Math.max(0, integer(args[1]));
			if (!first || !count) return "";
			try {
				return first.repeat(count);
			} catch (error) {
				if (!(error instanceof RangeError)) throw error;
				throw new TableQueryError("REPEAT result is too large");
			}
		}
		case "INITCAP": {
			let start = true;
			return Array.from(first, (char) => {
				const code = char.charCodeAt(0);
				const letter =
					(code >= 0x41 && code <= 0x5a) || (code >= 0x61 && code <= 0x7a);
				const digit = code >= 0x30 && code <= 0x39;
				if (!letter && !digit) {
					start = true;
					return char;
				}
				const result = letter
					? start
						? char.toUpperCase()
						: char.toLowerCase()
					: char;
				start = false;
				return result;
			}).join("");
		}
		default:
			throw new TableQueryError(`Unknown scalar function ${name}`);
	}
}

const math: Readonly<Record<string, (a: number, b: number) => number>> = {
	SQRT: Math.sqrt,
	EXP: Math.exp,
	LN: Math.log,
	LOG10: Math.log10,
	LOG2: Math.log2,
	SIN: Math.sin,
	COS: Math.cos,
	TAN: Math.tan,
	ASIN: Math.asin,
	ACOS: Math.acos,
	ATAN: Math.atan,
	ATAN2: Math.atan2,
	SINH: Math.sinh,
	COSH: Math.cosh,
	TANH: Math.tanh,
	COT: (a) => 1 / Math.tan(a),
	DEGREES: (a) => (a * 180) / Math.PI,
	RADIANS: (a) => (a * Math.PI) / 180,
	POWER: Math.pow,
	LOG: (a, b) => Math.log(b) / Math.log(a),
};

type ScalarEvaluation =
	| { readonly handled: false }
	| { readonly handled: true; readonly value: unknown };

function evaluateSqlCollectionFunction(
	name: string,
	args: readonly unknown[],
): ScalarEvaluation {
	const arrayFunction = evaluateSqlArrayFunction(name, args);
	if (arrayFunction.handled) return arrayFunction;
	if (name === "MAP_CONTAINS_KEY") {
		if (args[0] == null) return { handled: true, value: null };
		const map = sqlMap(args[0], name);
		return { handled: true, value: hasSqlMapKey(map, args[1]) };
	}
	if (
		name !== "CARDINALITY" &&
		name !== "ELEMENT" &&
		name !== "MAP_KEYS" &&
		name !== "MAP_VALUES" &&
		name !== "MAP_UNION" &&
		name !== "MAP_FROM_ARRAYS" &&
		name !== "MAP_ENTRIES" &&
		name !== "MAP_FROM_ENTRIES"
	)
		return { handled: false };
	if (args.some((value) => value == null))
		return { handled: true, value: null };
	if (name === "CARDINALITY") {
		const value = args[0];
		if (Array.isArray(value)) return { handled: true, value: value.length };
		if (value instanceof Map) return { handled: true, value: value.size };
		throw new TableQueryError("CARDINALITY requires an ARRAY or MAP");
	}
	if (name === "MAP_KEYS")
		return { handled: true, value: [...sqlMap(args[0], name).keys()] };
	if (name === "MAP_VALUES")
		return { handled: true, value: [...sqlMap(args[0], name).values()] };
	if (name === "MAP_ENTRIES")
		return {
			handled: true,
			value: [...sqlMap(args[0], name)].map(([key, value]) => ({
				key: key ?? null,
				value: value ?? null,
			})),
		};
	if (name === "MAP_UNION") {
		const result = new Map<unknown, unknown>();
		for (const value of args)
			for (const [key, entry] of sqlMap(value, name))
				setSqlMapEntry(result, key, entry);
		return { handled: true, value: result };
	}
	if (name === "MAP_FROM_ARRAYS") {
		const keys = sqlArray(args[0], name);
		const values = sqlArray(args[1], name);
		if (keys.length !== values.length)
			throw new TableQueryError(
				"MAP_FROM_ARRAYS requires arrays with equal lengths",
			);
		const result = new Map<unknown, unknown>();
		for (let index = 0; index < keys.length; index++)
			setSqlMapEntry(result, keys[index], values[index]);
		return { handled: true, value: result };
	}
	if (name === "MAP_FROM_ENTRIES") {
		const entries = sqlArray(args[0], name);
		if (entries.some((entry) => entry == null))
			return { handled: true, value: null };
		const result = new Map<unknown, unknown>();
		for (const entry of entries) {
			const [key, value] = mapEntryFields(entry);
			setSqlMapEntry(result, key, value);
		}
		return { handled: true, value: result };
	}
	if (name === "ELEMENT") {
		const array = sqlArray(args[0], name);
		if (array.length > 1)
			throw new TableQueryError(
				"ELEMENT requires an array with at most one element",
			);
		return { handled: true, value: array[0] ?? null };
	}
	return { handled: false };
}

/** Evaluates a scalar function after the parser checks its argument count. */
const noDecimalResult = Symbol("no decimal result");

function evaluateDecimalScalar(
	name: string,
	args: readonly unknown[],
): unknown {
	const decimal = args[0];
	if (isSqlDecimal(decimal)) {
		switch (name) {
			case "ABS":
				return decimal.unscaled < 0n
					? { ...decimal, unscaled: -decimal.unscaled }
					: decimal;
			case "SIGN":
				return signSqlDecimal(decimal);
			case "CEIL":
			case "CEILING":
				return roundSqlDecimal(decimal, 0, "ceil");
			case "FLOOR":
				return roundSqlDecimal(decimal, 0, "floor");
			case "ROUND":
			case "TRUNCATE":
				return roundSqlDecimal(
					decimal,
					args.length > 1 ? integer(args[1]) : 0,
					name === "ROUND" ? "round" : "truncate",
				);
			case "MOD": {
				const other = args[1];
				if (
					!isSqlDecimal(other) &&
					typeof other !== "number" &&
					typeof other !== "bigint"
				)
					throw new TableQueryError("Expected a number");
				const divisor = isSqlDecimal(other) ? other : decimalFromNumeric(other);
				if (divisor.unscaled === 0n)
					throw new TableQueryError("Division by zero");
				return decimalArithmetic("%", decimal, divisor);
			}
		}
	}
	if (name === "MOD" && isSqlDecimal(args[1])) {
		const first = numeric(args[0]);
		if (args[1].unscaled === 0n) throw new TableQueryError("Division by zero");
		return decimalArithmetic("%", decimalFromNumeric(first), args[1]);
	}
	return noDecimalResult;
}

export function evaluateSqlScalar(
	name: string,
	args: readonly unknown[],
): unknown {
	const collection = evaluateSqlCollectionFunction(name, args);
	if (collection.handled) return collection.value;
	if (name === "ELT") {
		if (args[0] == null) return null;
		const index = signedLong(args[0]);
		if (index < 1n || index >= BigInt(args.length)) return null;
		return args[Number(index)];
	}
	if (name === "CONCAT_WS") {
		if (args[0] == null) return null;
	} else if (args.some((value) => value == null)) return null;
	if (dateTimeScalarFunctions.has(name))
		return evaluateSqlDateTimeScalar(name, args);
	if (isSqlRegexFunction(name)) return evaluateSqlRegex(name, args);
	if (name === "UUID") return randomUUID();
	if (name === "FROM_BASE64")
		return new TextDecoder("utf-8", { ignoreBOM: true }).decode(
			decodeBase64Bytes(string(args[0])),
		);
	if (name === "TO_BASE64") return encodeBase64(args[0]);
	if (name === "PI") return Math.PI;
	if (name === "E") return Math.E;
	if (name === "RAND")
		return new JavaRandom(
			args.length ? signedLong(args[0]) : randomSeed(),
		).nextDouble();
	if (name === "RAND_INTEGER") {
		const bound = signedLong(args[args.length - 1]!);
		if (bound <= 0n || bound > 2147483647n)
			throw new TableQueryError("RAND_INTEGER bound must be a positive INT");
		const seed = args.length === 2 ? signedLong(args[0]) : randomSeed();
		return new JavaRandom(seed).nextInt(Number(bound));
	}
	if (name === "IS_NAN") {
		const value = numeric(args[0]);
		return typeof value === "number" && Number.isNaN(value);
	}
	if (name === "CHR") {
		const code = signedLong(args[0]);
		return code < 0n ? "" : String.fromCharCode(Number(code % 256n));
	}
	if (name === "BIN") return integerDigits(signedLong(args[0]), 2);
	if (name === "HEX") {
		const value = args[0];
		return typeof value === "string"
			? hexString(value)
			: integerDigits(signedLong(value), 16);
	}
	if (name === "UNHEX") return unhex(string(args[0]));
	if (name === "IS_VALID_UTF8") return isValidUtf8(args[0]);
	if (name === "MAKE_VALID_UTF8") return makeValidUtf8(args[0]);
	if (name === "JSON_STRING") return serializeSqlJson(args[0]);
	if (name === "JSON_TYPE")
		return sqlJsonType(
			string(args[0]),
			args.length > 1 ? string(args[1]) : undefined,
		);
	if (name === "JSON_LENGTH")
		return sqlJsonLength(
			string(args[0]),
			args.length > 1 ? string(args[1]) : undefined,
		);
	if (name === "SHA2") return hash(args[0], sha2Algorithm(args[1]));
	const hashAlgorithm = hashAlgorithms[name];
	if (hashAlgorithm) return hash(args[0], hashAlgorithm);
	if (name in math) {
		const approximate = (value: unknown) =>
			isSqlDecimal(value)
				? Number(formatSqlDecimal(value))
				: Number(numeric(value));
		const a = approximate(args[0]);
		const b = args.length > 1 ? approximate(args[1]) : 0;
		return name === "LOG" && args.length === 1
			? Math.log(a)
			: math[name]!(a, b);
	}
	const decimalResult = evaluateDecimalScalar(name, args);
	if (decimalResult !== noDecimalResult) return decimalResult;
	if (
		[
			"ABS",
			"CEIL",
			"CEILING",
			"FLOOR",
			"ROUND",
			"TRUNCATE",
			"MOD",
			"SIGN",
		].includes(name)
	) {
		const a = numeric(args[0]);
		switch (name) {
			case "ABS":
				if (a === -(1n << 63n)) return a;
				return a < 0 ? -a : a;
			case "SIGN":
				if (typeof a === "number" && Number.isNaN(a)) return a;
				return a < 0 ? -1 : a > 0 ? 1 : 0;
			case "CEIL":
			case "CEILING":
				return typeof a === "bigint" ? a : Math.ceil(a);
			case "FLOOR":
				return typeof a === "bigint" ? a : Math.floor(a);
			case "ROUND":
			case "TRUNCATE":
				return rounded(
					a,
					args.length > 1 ? integer(args[1]) : 0,
					name === "TRUNCATE",
				);
			case "MOD": {
				const b = numeric(args[1]);
				if (b === 0 || b === 0n) throw new TableQueryError("Division by zero");
				if (
					(typeof a === "bigint" || typeof b === "bigint") &&
					(typeof a === "bigint" || Number.isSafeInteger(a)) &&
					(typeof b === "bigint" || Number.isSafeInteger(b))
				)
					return BigInt(a) % BigInt(b);
				return Number(a) % Number(b);
			}
		}
	}
	return stringFunction(name, args);
}
