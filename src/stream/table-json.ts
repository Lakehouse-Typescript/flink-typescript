import { Buffer } from "node:buffer";
import { formatSqlDecimal, isSqlDecimal } from "./sql-decimal.js";
import { TableQueryError } from "./table-query-error.js";

export type SqlJsonKind = "VALUE" | "SCALAR" | "ARRAY" | "OBJECT";

type ParsedJson =
	| { readonly valid: true; readonly value: unknown }
	| { readonly valid: false };

function skipWhitespace(text: string, start: number): number {
	let index = start;
	while (index < text.length) {
		const code = text.charCodeAt(index);
		if (code !== 0x09 && code !== 0x0a && code !== 0x0d && code !== 0x20) break;
		index += 1;
	}
	return index;
}

function scanStringEnd(text: string, start: number): number | undefined {
	for (let index = start + 1; index < text.length; index += 1) {
		const character = text[index]!;
		if (character === '"') return index + 1;
		if (character === "\\") {
			index += 1;
			if (index >= text.length) return undefined;
			if (text[index] === "u") index += 4;
			continue;
		}
		if (text.charCodeAt(index) < 0x20) return undefined;
	}
	return undefined;
}

function scanContainerEnd(text: string, start: number): number | undefined {
	const closing = [text[start] === "{" ? "}" : "]"];
	let inString = false;
	let escaped = false;
	for (let index = start + 1; index < text.length; index += 1) {
		const character = text[index]!;
		if (inString) {
			if (escaped) escaped = false;
			else if (character === "\\") escaped = true;
			else if (character === '"') inString = false;
			continue;
		}
		if (character === '"') inString = true;
		else if (character === "{") closing.push("}");
		else if (character === "[") closing.push("]");
		else if (character === "}" || character === "]") {
			if (closing.pop() !== character) return undefined;
			if (closing.length === 0) return index + 1;
		}
	}
	return undefined;
}

/** Checks the boundary used after a top-level JSON scalar. */
export function isSqlJsonScalarBoundary(
	text: string,
	end: number,
	kind: "number" | "keyword",
): boolean {
	const next = text[end];
	if (next === undefined) return true;
	if (kind === "number") return " \t\r\n".includes(next);
	return (
		next.charCodeAt(0) < 0x30 ||
		!/[\p{L}\p{Nl}\p{Sc}\p{Pc}\p{Nd}\p{Mn}\p{Mc}\p{Cf}\u007f-\u009f]/u.test(
			next,
		)
	);
}

function jsonKeywordEnd(
	text: string,
	start: number,
	keyword: string,
): number | undefined {
	const end = start + keyword.length;
	return isSqlJsonScalarBoundary(text, end, "keyword") ? end : undefined;
}

function parseFirstJsonValue(text: string): ParsedJson {
	const start = skipWhitespace(text, 0);
	const first = text[start];
	if (first === undefined) return { valid: false };

	let end: number | undefined;
	if (first === '"') end = scanStringEnd(text, start);
	else if (first === "{" || first === "[") end = scanContainerEnd(text, start);
	else if (text.startsWith("true", start))
		end = jsonKeywordEnd(text, start, "true");
	else if (text.startsWith("false", start))
		end = jsonKeywordEnd(text, start, "false");
	else if (text.startsWith("null", start))
		end = jsonKeywordEnd(text, start, "null");
	else {
		const number =
			/^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/u.exec(
				text.slice(start),
			);
		if (!number) return { valid: false };
		if (!isSqlJsonScalarBoundary(text, start + number[0].length, "number"))
			return { valid: false };
		end = start + number[0].length;
	}
	if (end === undefined) return { valid: false };

	try {
		return { valid: true, value: JSON.parse(text.slice(start, end)) };
	} catch {
		return { valid: false };
	}
}

/** Checks the first JSON value in a string and optionally restricts its kind. */
export function isSqlJsonText(text: string, kind: SqlJsonKind): boolean {
	const parsed = parseFirstJsonValue(text);
	if (!parsed.valid) return false;
	if (kind === "VALUE") return true;
	if (kind === "ARRAY") return Array.isArray(parsed.value);
	if (kind === "OBJECT")
		return (
			parsed.value !== null &&
			typeof parsed.value === "object" &&
			!Array.isArray(parsed.value)
		);
	return parsed.value === null || typeof parsed.value !== "object";
}

function quoteDate(value: Date): string {
	let text: string;
	try {
		text = value.toISOString();
	} catch {
		throw new TableQueryError("JSON_STRING requires a valid Date value");
	}
	return text
		.replace(/\.000Z$/u, "")
		.replace(/(\.\d*?[1-9])0+Z$/u, "$1")
		.replace(/Z$/u, "");
}

function serializeSqlJsonValue(value: unknown, seen: WeakSet<object>): string {
	if (value == null) return "null";
	if (isSqlDecimal(value)) return formatSqlDecimal(value);
	if (typeof value === "string") return JSON.stringify(value);
	if (typeof value === "boolean") return value ? "true" : "false";
	if (typeof value === "bigint") return value.toString();
	if (typeof value === "number")
		return Number.isFinite(value)
			? JSON.stringify(value)
			: JSON.stringify(String(value));
	if (value instanceof Date) return JSON.stringify(quoteDate(value));
	if (value instanceof Uint8Array)
		return JSON.stringify(Buffer.from(value).toString("base64"));
	if (typeof value !== "object")
		throw new TableQueryError("JSON_STRING cannot serialize this value");
	if (seen.has(value))
		throw new TableQueryError("JSON_STRING cannot serialize circular values");
	seen.add(value);
	try {
		if (Array.isArray(value))
			return `[${value.map((item) => serializeSqlJsonValue(item, seen)).join(",")}]`;
		const entries =
			value instanceof Map
				? Array.from(value.entries(), ([key, item]) => {
						if (typeof key !== "string")
							throw new TableQueryError("JSON_STRING map keys must be strings");
						return [key, item] as const;
					})
				: Object.keys(value).map(
						(key) => [key, (value as Record<string, unknown>)[key]] as const,
					);
		entries.sort(([left], [right]) =>
			left < right ? -1 : left > right ? 1 : 0,
		);
		return `{${entries
			.map(
				([key, item]) =>
					`${JSON.stringify(key)}:${serializeSqlJsonValue(item, seen)}`,
			)
			.join(",")}}`;
	} finally {
		seen.delete(value);
	}
}

/** Serializes a supported SQL runtime value as compact JSON text. */
export function serializeSqlJson(value: unknown): string {
	return serializeSqlJsonValue(value, new WeakSet());
}
