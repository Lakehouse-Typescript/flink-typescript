import { Buffer } from "node:buffer";
import { formatSqlDecimal, isSqlDecimal } from "./sql-decimal.js";
import { castSqlValue, type SqlCastType } from "./table-cast.js";
import {
	appendJsonMatches,
	evaluateJsonPathFilter,
	jsonPathSliceIndexes,
	parseJsonPathFilter,
	type JsonPathFilterExpression,
	type JsonPathUnionSelector,
} from "./table-json-filter.js";
import { isSqlJsonScalarBoundary } from "./table-json.js";
import { TableQueryError } from "./table-query-error.js";

export type SqlJsonExistsOnError = "TRUE" | "FALSE" | "UNKNOWN" | "ERROR";
export type SqlJsonValueBehaviorMode = "NULL" | "ERROR" | "DEFAULT";

export interface SqlJsonValueBehavior {
	readonly mode: SqlJsonValueBehaviorMode;
	readonly defaultValue?: () => unknown;
}

export type SqlJsonQueryWrapper =
	| "WITHOUT_ARRAY"
	| "CONDITIONAL_ARRAY"
	| "UNCONDITIONAL_ARRAY";

export type SqlJsonQueryBehaviorMode =
	| "NULL"
	| "ERROR"
	| "EMPTY_ARRAY"
	| "EMPTY_OBJECT";

export interface SqlJsonQueryBehavior {
	readonly mode: SqlJsonQueryBehaviorMode;
}

export type SqlJsonQueryReturnType =
	| { readonly kind: "string"; readonly sqlType?: SqlCastType }
	| { readonly kind: "array"; readonly elementType: SqlCastType };

type PathMode = "LAX" | "STRICT";

type PathFunctionName =
	| "avg"
	| "stddev"
	| "sum"
	| "min"
	| "max"
	| "concat"
	| "length"
	| "size"
	| "append"
	| "keys"
	| "first"
	| "last"
	| "index";

type PathFunctionArgument =
	| { readonly kind: "json"; readonly value: unknown }
	| { readonly kind: "path"; readonly path: ParsedPath };

type PathSelector =
	| { readonly kind: "property"; readonly name: string }
	| { readonly kind: "index"; readonly index: number }
	| { readonly kind: "wildcard" }
	| { readonly kind: "recursiveProperty"; readonly name: string }
	| { readonly kind: "recursiveWildcard" }
	| { readonly kind: "filter"; readonly expression: JsonPathFilterExpression }
	| {
			readonly kind: "union";
			readonly selectors: readonly JsonPathUnionSelector[];
	  }
	| {
			readonly kind: "slice";
			readonly start?: number;
			readonly end?: number;
	  }
	| {
			readonly kind: "function";
			readonly name: PathFunctionName;
			readonly arguments: readonly PathFunctionArgument[];
	  };

interface ParsedPath {
	readonly mode: PathMode;
	readonly selectors: readonly PathSelector[];
}

interface PathResult {
	readonly mode: PathMode;
	readonly resolved: boolean;
	readonly multiValue: boolean;
	readonly value: unknown;
}

const sqlJsonNumberMarker = Symbol("sqlJsonNumber");

interface SqlJsonNumber {
	readonly [sqlJsonNumberMarker]: true;
	readonly source: string;
}

function isSqlJsonNumber(value: unknown): value is SqlJsonNumber {
	return (
		value !== null && typeof value === "object" && sqlJsonNumberMarker in value
	);
}

class SqlJsonDocumentParser {
	private index = 0;

	constructor(private readonly text: string) {}

	parse(): unknown {
		this.skipWhitespace();
		const value = this.parseValue(0);
		if (
			(isSqlJsonNumber(value) &&
				!isSqlJsonScalarBoundary(this.text, this.index, "number")) ||
			((value === null || typeof value === "boolean") &&
				!isSqlJsonScalarBoundary(this.text, this.index, "keyword"))
		)
			this.fail();
		this.skipWhitespace();
		return value;
	}

	parseComplete(): unknown {
		const value = this.parseValue(0);
		this.skipWhitespace();
		if (this.index !== this.text.length) this.fail();
		return value;
	}

	private parseValue(depth: number): unknown {
		if (depth > 512) this.fail();
		this.skipWhitespace();
		const character = this.text[this.index];
		if (character === '"') return this.parseString();
		if (character === "[") return this.parseArray(depth + 1);
		if (character === "{") return this.parseObject(depth + 1);
		if (this.text.startsWith("true", this.index)) {
			this.index += 4;
			return true;
		}
		if (this.text.startsWith("false", this.index)) {
			this.index += 5;
			return false;
		}
		if (this.text.startsWith("null", this.index)) {
			this.index += 4;
			return null;
		}
		const number = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/u.exec(
			this.text.slice(this.index),
		);
		if (!number) this.fail();
		this.index += number[0].length;
		return { [sqlJsonNumberMarker]: true, source: number[0] };
	}

	private parseArray(depth: number): unknown[] {
		this.index += 1;
		this.skipWhitespace();
		const values: unknown[] = [];
		if (this.text[this.index] === "]") {
			this.index += 1;
			return values;
		}
		while (true) {
			values.push(this.parseValue(depth));
			this.skipWhitespace();
			if (this.text[this.index] === "]") {
				this.index += 1;
				return values;
			}
			if (this.text[this.index] !== ",") this.fail();
			this.index += 1;
		}
	}

	private parseObject(depth: number): Record<string, unknown> {
		this.index += 1;
		this.skipWhitespace();
		const value = Object.create(null) as Record<string, unknown>;
		if (this.text[this.index] === "}") {
			this.index += 1;
			return value;
		}
		while (true) {
			this.skipWhitespace();
			if (this.text[this.index] !== '"') this.fail();
			const key = this.parseString();
			this.skipWhitespace();
			if (this.text[this.index] !== ":") this.fail();
			this.index += 1;
			Object.defineProperty(value, key, {
				value: this.parseValue(depth),
				writable: true,
				enumerable: true,
				configurable: true,
			});
			this.skipWhitespace();
			if (this.text[this.index] === "}") {
				this.index += 1;
				return value;
			}
			if (this.text[this.index] !== ",") this.fail();
			this.index += 1;
		}
	}

	private parseString(): string {
		const start = this.index;
		this.index += 1;
		while (this.index < this.text.length) {
			const code = this.text.charCodeAt(this.index);
			const character = this.text[this.index]!;
			if (character === '"') {
				this.index += 1;
				return JSON.parse(this.text.slice(start, this.index)) as string;
			}
			if (character === "\\") {
				this.index += 1;
				const escaped = this.text[this.index];
				if (escaped === "u") {
					const digits = this.text.slice(this.index + 1, this.index + 5);
					if (!/^[0-9a-f]{4}$/iu.test(digits)) this.fail();
					this.index += 5;
					continue;
				}
				if (!escaped || !'"\\/bfnrt'.includes(escaped)) this.fail();
				this.index += 1;
				continue;
			}
			if (code < 0x20) this.fail();
			this.index += 1;
		}
		this.fail();
	}

	private skipWhitespace(): void {
		while (this.index < this.text.length) {
			const code = this.text.charCodeAt(this.index);
			if (code !== 0x09 && code !== 0x0a && code !== 0x0d && code !== 0x20)
				return;
			this.index += 1;
		}
	}

	private fail(): never {
		throw new SyntaxError("Invalid JSON input");
	}
}

function parseSqlJsonDocument(text: string): unknown {
	return new SqlJsonDocumentParser(text).parse();
}

function serializeSqlJsonDocument(value: unknown): string {
	if (isSqlJsonNumber(value)) return value.source;
	if (value === null) return "null";
	if (typeof value === "string") return JSON.stringify(value);
	if (typeof value === "boolean") return value ? "true" : "false";
	if (typeof value === "number" && Number.isFinite(value)) return String(value);
	if (Array.isArray(value))
		return `[${value.map(serializeSqlJsonDocument).join(",")}]`;
	if (typeof value === "object") {
		const fields = Object.keys(value as Record<string, unknown>)
			.sort()
			.map(
				(key) =>
					`${JSON.stringify(key)}:${serializeSqlJsonDocument((value as Record<string, unknown>)[key])}`,
			);
		return `{${fields.join(",")}}`;
	}
	throw new TableQueryError("Invalid JSON value");
}

/** Reads the first JSON value and writes it as compact, key-sorted JSON text. */
export function normalizeSqlJsonText(text: string): string {
	try {
		return serializeSqlJsonDocument(parseSqlJsonDocument(text));
	} catch (error) {
		if (error instanceof SyntaxError)
			throw new TableQueryError("JSON requires valid JSON text");
		throw error;
	}
}

function invalidPath(path: string): TableQueryError {
	return new TableQueryError(`Illegal jsonpath spec '${path}'`);
}

function pathPrefix(selectors: readonly PathSelector[]): string {
	let prefix = "$";
	for (const selector of selectors) {
		if (selector.kind === "property") {
			const name = selector.name
				.replaceAll("\\", "\\\\")
				.replaceAll("'", "\\'");
			prefix += `['${name}']`;
		} else if (selector.kind === "index") prefix += `[${selector.index}]`;
		else if (selector.kind === "recursiveProperty")
			prefix += `..${selector.name}`;
		else if (selector.kind === "recursiveWildcard") prefix += "..*";
		else prefix += "[*]";
	}
	return `No results for path: ${prefix}`;
}

function readQuotedProperty(
	path: string,
	start: number,
	quote: string,
): { readonly name: string; readonly end: number } {
	let name = "";
	for (let index = start + 1; index < path.length; index += 1) {
		const character = path[index]!;
		if (character === quote) return { name, end: index + 1 };
		if (character !== "\\") {
			name += character;
			continue;
		}
		index += 1;
		const escaped = path[index];
		if (escaped === undefined) throw invalidPath(path);
		if (escaped === "u") {
			const code = path.slice(index + 1, index + 5);
			if (!/^[0-9a-f]{4}$/iu.test(code)) throw invalidPath(path);
			name += String.fromCharCode(Number.parseInt(code, 16));
			index += 4;
		} else {
			const escapes: Readonly<Record<string, string>> = {
				'"': '"',
				"'": "'",
				"\\": "\\",
				"/": "/",
				b: "\b",
				f: "\f",
				n: "\n",
				r: "\r",
				t: "\t",
			};
			const decoded = escapes[escaped];
			if (decoded === undefined) throw invalidPath(path);
			name += decoded;
		}
	}
	throw invalidPath(path);
}

function parsePathSlice(
	path: string,
	startIndex: number,
	start: number | undefined,
	pathSpec: string,
): { readonly selector: PathSelector; readonly end: number } {
	let index = skipPathWhitespace(path, startIndex);
	let end: number | undefined;
	const endMatch = /^-?\d+/u.exec(path.slice(index));
	if (endMatch) {
		end = Number(endMatch[0]);
		if (!Number.isSafeInteger(end)) throw invalidPath(pathSpec);
		index = skipPathWhitespace(path, index + endMatch[0].length);
	}
	if (path[index] !== "]") throw invalidPath(pathSpec);
	return {
		selector: {
			kind: "slice",
			...(start !== undefined && { start }),
			...(end !== undefined && { end }),
		},
		end: index + 1,
	};
}

function parsePathBracketSelector(
	path: string,
	start: number,
	pathSpec: string,
): { readonly selector: PathSelector; readonly end: number } {
	let index = skipPathWhitespace(path, start);
	if (path[index] === ":")
		return parsePathSlice(path, index + 1, undefined, pathSpec);
	const quote = path[index];
	if (quote === "'" || quote === '"') {
		const properties: JsonPathUnionSelector[] = [];
		while (true) {
			const property = readQuotedProperty(path, index, quote);
			properties.push({ kind: "property", name: property.name });
			index = skipPathWhitespace(path, property.end);
			if (path[index] !== ",") break;
			index = skipPathWhitespace(path, index + 1);
			if (path[index] !== quote) throw invalidPath(pathSpec);
		}
		if (path[index] !== "]") throw invalidPath(pathSpec);
		return {
			selector:
				properties.length === 1
					? properties[0]!
					: { kind: "union", selectors: properties },
			end: index + 1,
		};
	}
	const number = /^-?\d+/u.exec(path.slice(index));
	if (!number) throw invalidPath(pathSpec);
	const firstIndex = Number(number[0]);
	if (!Number.isSafeInteger(firstIndex)) throw invalidPath(pathSpec);
	index = skipPathWhitespace(path, index + number[0].length);
	if (path[index] === ":")
		return parsePathSlice(path, index + 1, firstIndex, pathSpec);
	const indexes: JsonPathUnionSelector[] = [
		{ kind: "index", index: firstIndex },
	];
	while (path[index] === ",") {
		index = skipPathWhitespace(path, index + 1);
		const item = /^-?\d+/u.exec(path.slice(index));
		if (!item) throw invalidPath(pathSpec);
		const itemIndex = Number(item[0]);
		if (!Number.isSafeInteger(itemIndex)) throw invalidPath(pathSpec);
		indexes.push({ kind: "index", index: itemIndex });
		index = skipPathWhitespace(path, index + item[0].length);
	}
	if (path[index] !== "]") throw invalidPath(pathSpec);
	return {
		selector:
			indexes.length === 1
				? indexes[0]!
				: { kind: "union", selectors: indexes },
		end: index + 1,
	};
}

function skipPathWhitespace(path: string, start: number): number {
	let index = start;
	while (index < path.length && /\s/u.test(path[index]!)) index += 1;
	return index;
}

function findFilterExpressionEnd(
	path: string,
	start: number,
	pathSpec: string,
): number {
	let depth = 0;
	let quote: string | undefined;
	let escaped = false;
	let regex = false;
	for (let index = start; index < path.length; index += 1) {
		const character = path[index]!;
		if (quote !== undefined) {
			if (escaped) escaped = false;
			else if (character === "\\") escaped = true;
			else if (character === quote) quote = undefined;
			continue;
		}
		if (regex) {
			if (escaped) escaped = false;
			else if (character === "\\") escaped = true;
			else if (character === "/") regex = false;
			continue;
		}
		if (character === "'" || character === '"') quote = character;
		else if (
			character === "/" &&
			path.slice(start, index).trimEnd().endsWith("~")
		)
			regex = true;
		else if (character === "(") depth += 1;
		else if (character === ")") {
			if (depth === 0) return index;
			depth -= 1;
		}
	}
	throw invalidPath(pathSpec);
}

function parsePathFilter(
	path: string,
	questionIndex: number,
	pathSpec: string,
): { readonly expression: JsonPathFilterExpression; readonly end: number } {
	const openParenthesis = skipPathWhitespace(path, questionIndex + 1);
	if (path[openParenthesis] !== "(") throw invalidPath(pathSpec);
	const expressionStart = openParenthesis + 1;
	const closeParenthesis = findFilterExpressionEnd(
		path,
		expressionStart,
		pathSpec,
	);
	const closeBracket = skipPathWhitespace(path, closeParenthesis + 1);
	if (path[closeBracket] !== "]") throw invalidPath(pathSpec);
	try {
		return {
			expression: parseJsonPathFilter(
				path.slice(expressionStart, closeParenthesis),
			),
			end: closeBracket + 1,
		};
	} catch (error) {
		if (error instanceof SyntaxError) throw invalidPath(pathSpec);
		throw error;
	}
}

const pathFunctionNames: ReadonlySet<string> = new Set([
	"avg",
	"stddev",
	"sum",
	"min",
	"max",
	"concat",
	"length",
	"size",
	"append",
	"keys",
	"first",
	"last",
	"index",
]);

function splitPathFunctionArguments(
	source: string,
	pathSpec: string,
): string[] {
	if (source.trim() === "") return [];
	const argumentsList: string[] = [];
	let start = 0;
	let parentheses = 0;
	let brackets = 0;
	let braces = 0;
	let quote: string | undefined;
	let escaped = false;
	let regex = false;
	for (let index = 0; index < source.length; index += 1) {
		const character = source[index]!;
		if (quote !== undefined) {
			if (escaped) escaped = false;
			else if (character === "\\") escaped = true;
			else if (character === quote) quote = undefined;
			continue;
		}
		if (regex) {
			if (escaped) escaped = false;
			else if (character === "\\") escaped = true;
			else if (character === "/") regex = false;
			continue;
		}
		if (character === "'" || character === '"') quote = character;
		else if (
			character === "/" &&
			source.slice(0, index).trimEnd().endsWith("~")
		)
			regex = true;
		else if (character === "(") parentheses += 1;
		else if (character === ")") parentheses -= 1;
		else if (character === "[") brackets += 1;
		else if (character === "]") brackets -= 1;
		else if (character === "{") braces += 1;
		else if (character === "}") braces -= 1;
		else if (
			character === "," &&
			parentheses === 0 &&
			brackets === 0 &&
			braces === 0
		) {
			const argument = source.slice(start, index).trim();
			if (!argument) throw invalidPath(pathSpec);
			argumentsList.push(argument);
			start = index + 1;
		}
		if (parentheses < 0 || brackets < 0 || braces < 0)
			throw invalidPath(pathSpec);
	}
	if (
		quote !== undefined ||
		regex ||
		escaped ||
		parentheses !== 0 ||
		brackets !== 0 ||
		braces !== 0
	)
		throw invalidPath(pathSpec);
	const lastArgument = source.slice(start).trim();
	if (!lastArgument) throw invalidPath(pathSpec);
	argumentsList.push(lastArgument);
	return argumentsList;
}

function parsePathFunction(
	path: string,
	name: string,
	openParenthesis: number,
	pathSpec: string,
): { readonly selector: PathSelector; readonly end: number } {
	if (!pathFunctionNames.has(name)) throw invalidPath(pathSpec);
	let quote: string | undefined;
	let escaped = false;
	let regex = false;
	let depth = 1;
	let closeParenthesis = -1;
	for (let index = openParenthesis + 1; index < path.length; index += 1) {
		const character = path[index]!;
		if (quote !== undefined) {
			if (escaped) escaped = false;
			else if (character === "\\") escaped = true;
			else if (character === quote) quote = undefined;
			continue;
		}
		if (regex) {
			if (escaped) escaped = false;
			else if (character === "\\") escaped = true;
			else if (character === "/") regex = false;
			continue;
		}
		if (character === "'" || character === '"') quote = character;
		else if (
			character === "/" &&
			path
				.slice(openParenthesis + 1, index)
				.trimEnd()
				.endsWith("~")
		)
			regex = true;
		else if (character === "(") depth += 1;
		else if (character === ")") {
			depth -= 1;
			if (depth === 0) {
				closeParenthesis = index;
				break;
			}
		}
	}
	if (closeParenthesis < 0 || quote !== undefined || regex || escaped)
		throw invalidPath(pathSpec);
	const argumentSources = splitPathFunctionArguments(
		path.slice(openParenthesis + 1, closeParenthesis),
		pathSpec,
	);
	const args: PathFunctionArgument[] = argumentSources.map((source) => {
		if (source.startsWith("$") || source.startsWith("@"))
			return { kind: "path", path: parsePath(source) };
		try {
			return {
				kind: "json",
				value: new SqlJsonDocumentParser(source).parseComplete(),
			};
		} catch {
			throw invalidPath(pathSpec);
		}
	});
	const arityIsValid = (() => {
		switch (name) {
			case "length":
			case "size":
				return (
					args.length <= 1 && (args.length === 0 || args[0]?.kind === "path")
				);
			case "index":
				return args.length === 1;
			case "keys":
			case "first":
			case "last":
				return args.length === 0;
			default:
				return true;
		}
	})();
	if (!arityIsValid) throw invalidPath(pathSpec);
	return {
		selector: {
			kind: "function",
			name: name as PathFunctionName,
			arguments: args,
		},
		end: closeParenthesis + 1,
	};
}

function parsePath(pathSpec: string): ParsedPath {
	const trimmed = pathSpec.trim();
	const modePrefix = /^(strict|lax)\s+([\s\S]+)$/iu.exec(trimmed);
	const mode = (modePrefix?.[1]?.toUpperCase() ?? "STRICT") as PathMode;
	const path = (modePrefix?.[2] ?? trimmed).trim();
	if (!path.startsWith("$") && !path.startsWith("@"))
		throw invalidPath(pathSpec);
	const selectors: PathSelector[] = [];
	let index = 1;
	while (index < path.length) {
		if (path[index] === ".") {
			const recursive = path[index + 1] === ".";
			index += recursive ? 2 : 1;
			if (path[index] === "*") {
				selectors.push({ kind: recursive ? "recursiveWildcard" : "wildcard" });
				index += 1;
				continue;
			}
			if (recursive && path[index] === "[") {
				index = skipPathWhitespace(path, index + 1);
				const quote = path[index];
				if (quote !== "'" && quote !== '"') throw invalidPath(pathSpec);
				const property = readQuotedProperty(path, index, quote);
				index = skipPathWhitespace(path, property.end);
				if (path[index] !== "]") throw invalidPath(pathSpec);
				selectors.push({ kind: "recursiveProperty", name: property.name });
				index += 1;
				continue;
			}
			if (path[index] === '"') {
				const property = readQuotedProperty(path, index, '"');
				selectors.push({
					kind: recursive ? "recursiveProperty" : "property",
					name: property.name,
				});
				index = property.end;
				continue;
			}
			const identifier = /^[\p{ID_Start}_$][\p{ID_Continue}$]*/u.exec(
				path.slice(index),
			);
			if (!identifier) throw invalidPath(pathSpec);
			const identifierEnd = index + identifier[0].length;
			if (path[identifierEnd] === "(") {
				if (recursive) throw invalidPath(pathSpec);
				const functionSelector = parsePathFunction(
					path,
					identifier[0],
					identifierEnd,
					pathSpec,
				);
				if (functionSelector.end !== path.length) throw invalidPath(pathSpec);
				selectors.push(functionSelector.selector);
				index = functionSelector.end;
				continue;
			}
			selectors.push({
				kind: recursive ? "recursiveProperty" : "property",
				name: identifier[0],
			});
			index = identifierEnd;
			continue;
		}
		if (path[index] !== "[") throw invalidPath(pathSpec);
		index = skipPathWhitespace(path, index + 1);
		if (path[index] === "?") {
			const filter = parsePathFilter(path, index, pathSpec);
			selectors.push({ kind: "filter", expression: filter.expression });
			index = filter.end;
			continue;
		}
		if (path[index] === "*") {
			index = skipPathWhitespace(path, index + 1);
			if (path[index] !== "]") throw invalidPath(pathSpec);
			selectors.push({ kind: "wildcard" });
			index += 1;
			continue;
		}
		const bracketSelector = parsePathBracketSelector(path, index, pathSpec);
		selectors.push(bracketSelector.selector);
		index = bracketSelector.end;
	}
	return { mode, selectors };
}

function collectRecursiveMatches(
	value: unknown,
	property: string | undefined,
	output: unknown[],
	depth: number,
): void {
	if (depth > 512) return;
	if (Array.isArray(value)) {
		if (property === undefined) appendJsonMatches(output, value);
		for (const child of value) {
			collectRecursiveMatches(child, property, output, depth + 1);
		}
	} else if (
		value !== null &&
		typeof value === "object" &&
		!isSqlJsonNumber(value)
	) {
		const children = Object.values(value);
		if (property === undefined) appendJsonMatches(output, children);
		else if (Object.hasOwn(value, property))
			output.push((value as Record<string, unknown>)[property]);
		for (const child of children) {
			collectRecursiveMatches(child, property, output, depth + 1);
		}
	}
}

function selectUnionValues(
	value: unknown,
	selectors: readonly JsonPathUnionSelector[],
): unknown[] | undefined {
	const first = selectors[0];
	if (!first) return [];
	if (first.kind === "property") {
		if (
			value === null ||
			typeof value !== "object" ||
			Array.isArray(value) ||
			isSqlJsonNumber(value)
		)
			return undefined;
		const object = value as Record<string, unknown>;
		return selectors.flatMap((selector) =>
			selector.kind === "property" && Object.hasOwn(object, selector.name)
				? [object[selector.name]]
				: [],
		);
	}
	if (!Array.isArray(value)) return undefined;
	return selectors.flatMap((selector) => {
		if (selector.kind !== "index") return [];
		const index =
			selector.index < 0 ? value.length + selector.index : selector.index;
		return index >= 0 && index < value.length ? [value[index]] : [];
	});
}

function pathFunctionArgumentValue(
	root: unknown,
	argument: PathFunctionArgument,
): { readonly resolved: boolean; readonly value: unknown } {
	if (argument.kind === "json")
		return { resolved: true, value: argument.value };
	const result = applyPath(root, argument.path);
	return { resolved: result.resolved, value: result.value };
}

function pathFunctionNumber(value: unknown): number | undefined {
	const number = isSqlJsonNumber(value)
		? Number(value.source)
		: typeof value === "number"
			? value
			: undefined;
	return number !== undefined && Number.isFinite(number) ? number : undefined;
}

function jsonPathDouble(value: number): SqlJsonNumber {
	const absolute = Math.abs(value);
	let source: string;
	if (absolute !== 0 && (absolute < 0.001 || absolute >= 10_000_000)) {
		const [mantissa, exponent] = value.toExponential().split("e");
		source = `${mantissa!.includes(".") ? mantissa : `${mantissa}.0`}E${Number(exponent)}`;
	} else {
		const text = Object.is(value, -0) ? "-0" : String(value);
		source = text.includes(".") ? text : `${text}.0`;
	}
	return { [sqlJsonNumberMarker]: true, source };
}

function evaluatePathFunction(
	model: unknown,
	selector: Extract<PathSelector, { readonly kind: "function" }>,
): unknown {
	const argumentResults = selector.arguments.map((argument) =>
		pathFunctionArgumentValue(model, argument),
	);
	const parameterValues = argumentResults.flatMap((result) =>
		result.resolved
			? Array.isArray(result.value)
				? result.value
				: [result.value]
			: [],
	);
	switch (selector.name) {
		case "length":
		case "size": {
			const parameterValue = argumentResults[0]?.value;
			const value = Array.isArray(parameterValue) ? parameterValue : model;
			return Array.isArray(value)
				? value.length
				: value !== null && typeof value === "object" && !isSqlJsonNumber(value)
					? Object.keys(value).length
					: null;
		}
		case "keys":
			return model !== null &&
				typeof model === "object" &&
				!Array.isArray(model) &&
				!isSqlJsonNumber(model)
				? Object.keys(model)
				: null;
		case "first":
		case "last":
		case "index": {
			if (!Array.isArray(model))
				throw new TableQueryError(
					`JSON path ${selector.name}() requires an array`,
				);
			let index =
				selector.name === "first"
					? 0
					: selector.name === "last"
						? model.length - 1
						: parameterValues
								.map(pathFunctionNumber)
								.find((value) => value !== undefined);
			if (index === undefined)
				throw new TableQueryError("JSON path index() requires an integer");
			index = Math.trunc(index);
			if (index < 0) index += model.length;
			if (index < 0 || index >= model.length)
				throw new TableQueryError("JSON path function index is out of range");
			return model[index];
		}
		case "append":
			return Array.isArray(model)
				? [...model, ...argumentResults.map((result) => result.value ?? null)]
				: model;
		case "concat": {
			const strings = [
				...(Array.isArray(model) ? model : []),
				...parameterValues,
			].filter((value): value is string => typeof value === "string");
			return strings.join("");
		}
		case "avg":
		case "stddev":
		case "sum":
		case "min":
		case "max": {
			const numbers = [
				...(Array.isArray(model) ? model : []),
				...parameterValues,
			]
				.map(pathFunctionNumber)
				.filter((value): value is number => value !== undefined);
			if (numbers.length === 0)
				throw new TableQueryError(
					`JSON path ${selector.name}() requires numeric values`,
				);
			let value: number;
			switch (selector.name) {
				case "avg":
					value =
						numbers.reduce((sum, number) => sum + number, 0) / numbers.length;
					break;
				case "stddev": {
					const average =
						numbers.reduce((sum, number) => sum + number, 0) / numbers.length;
					value = Math.sqrt(
						numbers.reduce((sum, number) => sum + (number - average) ** 2, 0) /
							numbers.length,
					);
					break;
				}
				case "sum":
					value = numbers.reduce((sum, number) => sum + number, 0);
					break;
				case "min":
					value = numbers.reduce((minimum, number) =>
						Math.min(minimum, number),
					);
					break;
				case "max":
					value = numbers.reduce((maximum, number) =>
						Math.max(maximum, number),
					);
					break;
			}
			if (!Number.isFinite(value))
				throw new TableQueryError("JSON path function result is out of range");
			return jsonPathDouble(value);
		}
	}
}

function selectWildcardValues(values: readonly unknown[]): unknown[] {
	const selected: unknown[] = [];
	for (const value of values) {
		if (Array.isArray(value)) appendJsonMatches(selected, value);
		else if (
			value !== null &&
			typeof value === "object" &&
			!isSqlJsonNumber(value)
		)
			appendJsonMatches(selected, Object.values(value));
	}
	return selected;
}

function selectPluralValues(
	value: unknown,
	selector: Extract<PathSelector, { readonly kind: "union" | "slice" }>,
	terminal: boolean,
): unknown[] | undefined {
	if (selector.kind === "slice")
		return Array.isArray(value)
			? jsonPathSliceIndexes(value.length, selector.start, selector.end).map(
					(index) => value[index],
				)
			: undefined;
	if (
		terminal &&
		selector.selectors[0]?.kind === "property" &&
		value !== null &&
		typeof value === "object" &&
		!Array.isArray(value) &&
		!isSqlJsonNumber(value)
	) {
		const selected: Record<string, unknown> = Object.create(null) as Record<
			string,
			unknown
		>;
		for (const property of selector.selectors)
			if (property.kind === "property" && Object.hasOwn(value, property.name))
				selected[property.name] = (value as Record<string, unknown>)[
					property.name
				];
		return [selected];
	}
	return selectUnionValues(value, selector.selectors);
}

function applyPath(root: unknown, parsedPath: ParsedPath): PathResult {
	let values: unknown[] = [root];
	let resolved = true;
	let multiValue = false;
	for (
		let position = 0;
		position < parsedPath.selectors.length;
		position += 1
	) {
		const selector = parsedPath.selectors[position]!;
		if (selector.kind === "function") {
			try {
				const model = multiValue ? values : values[0];
				values = [evaluatePathFunction(model, selector)];
				multiValue = false;
				resolved = true;
			} catch (error) {
				if (parsedPath.mode === "STRICT") throw error;
				values = [];
				multiValue = false;
				resolved = false;
			}
			break;
		}
		if (selector.kind === "wildcard") {
			multiValue = true;
			values = selectWildcardValues(values);
			resolved = true;
			if (values.length === 0) break;
			continue;
		}
		if (
			selector.kind === "recursiveProperty" ||
			selector.kind === "recursiveWildcard" ||
			selector.kind === "filter"
		) {
			const previousMultiValue = multiValue;
			multiValue = true;
			const next: unknown[] = [];
			for (const value of values) {
				if (selector.kind === "recursiveProperty")
					collectRecursiveMatches(value, selector.name, next, 0);
				else if (selector.kind === "recursiveWildcard")
					collectRecursiveMatches(value, undefined, next, 0);
				else if (
					Array.isArray(value) ||
					(value !== null &&
						typeof value === "object" &&
						!isSqlJsonNumber(value))
				) {
					for (const candidate of Array.isArray(value) ? value : [value]) {
						if (
							evaluateJsonPathFilter(
								selector.expression,
								candidate,
								root,
								(item) => (isSqlJsonNumber(item) ? item.source : undefined),
								parsedPath.mode,
							)
						)
							next.push(candidate);
					}
				} else if (parsedPath.mode === "STRICT" && !previousMultiValue) {
					throw new TableQueryError(
						pathPrefix(parsedPath.selectors.slice(0, position + 1)),
					);
				}
			}
			values = next;
			resolved = true;
			if (values.length === 0) break;
			continue;
		}
		if (selector.kind === "union" || selector.kind === "slice") {
			const previousMultiValue = multiValue;
			multiValue = true;
			const next: unknown[] = [];
			for (const value of values) {
				const selected = selectPluralValues(
					value,
					selector,
					position === parsedPath.selectors.length - 1,
				);
				if (selected) appendJsonMatches(next, selected);
				else if (parsedPath.mode === "STRICT" && !previousMultiValue)
					throw new TableQueryError(
						pathPrefix(parsedPath.selectors.slice(0, position + 1)),
					);
			}
			values = next;
			resolved = true;
			if (values.length === 0) break;
			continue;
		}
		if (values.length === 0) break;
		const next: unknown[] = [];
		for (const value of values) {
			let found = false;
			let selected: unknown;
			if (selector.kind === "property") {
				if (
					value !== null &&
					typeof value === "object" &&
					!isSqlJsonNumber(value) &&
					!Array.isArray(value) &&
					Object.hasOwn(value, selector.name)
				) {
					found = true;
					selected = (value as Record<string, unknown>)[selector.name];
				}
			} else if (Array.isArray(value)) {
				const resolvedIndex =
					selector.index < 0 ? value.length + selector.index : selector.index;
				if (resolvedIndex >= 0 && resolvedIndex < value.length) {
					found = true;
					selected = value[resolvedIndex];
				}
			}
			if (found) next.push(selected);
			else if (parsedPath.mode === "STRICT" && !multiValue)
				throw new TableQueryError(
					pathPrefix(parsedPath.selectors.slice(0, position + 1)),
				);
		}
		values = next;
		resolved = multiValue || values.length > 0;
		if (!resolved) break;
	}
	return {
		mode: parsedPath.mode,
		resolved,
		multiValue,
		value: multiValue ? values : values[0],
	};
}

function sqlJsonPathValues(
	jsonText: string,
	path: string,
): readonly unknown[] | undefined {
	if (/^(?:lax|strict)\s+/iu.test(path.trim()))
		throw new TableQueryError("JSON_TYPE and JSON_LENGTH paths omit the mode");
	let result: PathResult;
	try {
		const root = parseSqlJsonDocument(jsonText);
		result = applyPath(root, { ...parsePath(path), mode: "LAX" });
	} catch (error) {
		if (error instanceof TableQueryError || error instanceof SyntaxError)
			return undefined;
		throw error;
	}
	if (!result.resolved) return undefined;
	return result.multiValue
		? (result.value as readonly unknown[])
		: [result.value];
}

/** Returns the JSON kind at a path, or NULL when it does not select one value. */
export function sqlJsonType(jsonText: string, path = "$"): string | null {
	const values = sqlJsonPathValues(jsonText, path);
	if (values?.length !== 1) return null;
	const value = values[0];
	if (value === null) return "null";
	if (isSqlJsonNumber(value)) return "number";
	if (Array.isArray(value)) return "array";
	switch (typeof value) {
		case "string":
			return "string";
		case "number":
			return "number";
		case "boolean":
			return "boolean";
		case "object":
			return "object";
		default:
			return null;
	}
}

/** Returns the JSON element count at a path, using one for scalar values. */
export function sqlJsonLength(jsonText: string, path = "$"): number | null {
	const values = sqlJsonPathValues(jsonText, path);
	if (values?.length !== 1) return null;
	const value = values[0];
	return Array.isArray(value)
		? value.length
		: value !== null && typeof value === "object" && !isSqlJsonNumber(value)
			? Object.keys(value).length
			: 1;
}

function jsonText(value: unknown, functionName = "JSON_EXISTS"): string {
	if (typeof value === "string") return value;
	if (value instanceof Uint8Array) return Buffer.from(value).toString("utf8");
	throw new TableQueryError(
		`${functionName} requires a string or binary JSON value`,
	);
}

function onErrorResult(
	error: unknown,
	behavior: SqlJsonExistsOnError,
): boolean | null {
	switch (behavior) {
		case "TRUE":
			return true;
		case "FALSE":
			return false;
		case "UNKNOWN":
			return null;
		case "ERROR":
			if (error instanceof TableQueryError) throw error;
			if (error instanceof Error) throw new TableQueryError(error.message);
			throw new TableQueryError("JSON_EXISTS failed");
	}
	return false;
}

/** Evaluates Flink-style JSON_EXISTS path accessors and ON ERROR behavior. */
export function evaluateSqlJsonExists(
	jsonValue: unknown,
	pathValue: unknown,
	errorBehavior: SqlJsonExistsOnError = "FALSE",
): boolean | null {
	if (jsonValue == null || pathValue == null) return null;
	let pathMode: PathMode = "STRICT";
	try {
		if (typeof pathValue !== "string")
			throw new TableQueryError("JSON_EXISTS path must be a string");
		const modePrefix = /^(strict|lax)\s+/iu.exec(pathValue.trim());
		pathMode = (modePrefix?.[1]?.toUpperCase() ?? "STRICT") as PathMode;
		let root: unknown;
		try {
			root = parseSqlJsonDocument(jsonText(jsonValue));
		} catch (error) {
			if (pathMode === "LAX") return false;
			throw error;
		}
		const parsedPath = parsePath(pathValue);
		const result = applyPath(root, parsedPath);
		if (!result.resolved) return false;
		if (result.multiValue) return true;
		return result.value != null;
	} catch (error) {
		return onErrorResult(error, errorBehavior);
	}
}

function evaluateSqlJsonPath(
	jsonValue: unknown,
	pathValue: unknown,
	functionName: "JSON_VALUE" | "JSON_QUERY",
): PathResult {
	if (typeof pathValue !== "string")
		throw new TableQueryError(`${functionName} path must be a string`);
	const modePrefix = /^(strict|lax)\s+/iu.exec(pathValue.trim());
	const mode = (modePrefix?.[1]?.toUpperCase() ?? "STRICT") as PathMode;
	let root: unknown;
	try {
		root = parseSqlJsonDocument(jsonText(jsonValue, functionName));
	} catch (error) {
		if (mode === "LAX")
			return { mode, resolved: false, multiValue: false, value: undefined };
		throw error;
	}
	return applyPath(root, parsePath(pathValue));
}

function jsonNumericText(value: unknown): string {
	if (isSqlDecimal(value)) return formatSqlDecimal(value);
	if (isSqlJsonNumber(value)) return value.source;
	if (typeof value === "string") return value.trim();
	if (typeof value === "number" && Number.isFinite(value)) return String(value);
	if (typeof value === "bigint") return value.toString();
	throw new TypeError("Value cannot be converted to the requested type");
}

function jsonInteger(value: unknown, bits: 8 | 16 | 32 | 64): number | bigint {
	let text = jsonNumericText(value);
	if (text.length > 4096)
		throw new TypeError("Value cannot be converted to the requested type");
	text = text.replace(/^([+-]?)\./u, (_, sign: string) => `${sign}0.`);
	const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u.exec(text);
	if (!match)
		throw new TypeError("Value cannot be converted to the requested type");
	const exponent = Number(match[4] ?? 0);
	if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 1000)
		throw new TypeError("Value cannot be converted to the requested type");
	const integerDigits = match[2]!.length + exponent;
	if (integerDigits > 20)
		throw new TypeError("Value cannot be converted to the requested type");
	const digits = match[2]! + (match[3] ?? "");
	const whole =
		integerDigits <= 0
			? "0"
			: integerDigits < digits.length
				? digits.slice(0, integerDigits)
				: digits + "0".repeat(integerDigits - digits.length);
	const magnitude = BigInt(whole || "0");
	const integer = match[1] === "-" ? -magnitude : magnitude;
	const limit = 1n << BigInt(bits - 1);
	if (integer < -limit || integer >= limit)
		throw new TypeError("Value is out of range for the requested integer type");
	return bits === 64 ? integer : Number(integer);
}

function jsonNumericEquals(value: string, expected: 0 | 1): boolean {
	const text = value
		.trim()
		.replace(/^([+-]?)\./u, (_, sign: string) => `${sign}0.`);
	if (text.length > 4096) return false;
	const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u.exec(text);
	if (!match) return false;
	const significand = BigInt(match[2]! + (match[3] ?? ""));
	if (significand === 0n) return expected === 0;
	if (match[1] === "-") return false;
	const exponent = Number(match[4] ?? 0);
	if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 1000)
		return false;
	const shift = exponent - (match[3]?.length ?? 0);
	if (expected === 0) return false;
	if (shift >= 0) return significand === 1n && shift === 0;
	const decimalPlaces = -shift;
	if (decimalPlaces > 4096) return false;
	return significand === 10n ** BigInt(decimalPlaces);
}

function jsonBoolean(value: unknown): boolean {
	if (typeof value === "boolean") return value;
	if (typeof value === "string") {
		const text = value.trim().toLowerCase();
		if (["true", "t", "yes", "y", "1"].includes(text)) return true;
		if (["false", "f", "no", "n", "0"].includes(text)) return false;
		throw new TypeError("Value cannot be converted to BOOLEAN");
	}
	const text = jsonNumericText(value);
	if (jsonNumericEquals(text, 0)) return false;
	if (jsonNumericEquals(text, 1)) return true;
	throw new TypeError("Value cannot be converted to BOOLEAN");
}

function castSqlJsonScalar(value: unknown, type: SqlCastType): unknown {
	if (value == null) return null;
	const scalar = isSqlJsonNumber(value) ? value.source : value;
	switch (type.kind) {
		case "string":
			return castSqlValue(scalar, type);
		case "integer":
			return jsonInteger(value, type.bits);
		case "float":
		case "decimal":
			return castSqlValue(scalar, type);
		case "boolean":
			return jsonBoolean(value);
		default:
			throw new TypeError("Unsupported JSON_VALUE RETURNING type");
	}
}

function jsonValueBehaviorResult(
	behavior: SqlJsonValueBehavior,
	type: SqlCastType,
	error?: unknown,
	empty = false,
	onDefaultError?: SqlJsonValueBehavior,
): unknown {
	if (behavior.mode === "NULL") return null;
	if (behavior.mode === "ERROR") {
		if (empty)
			throw new TableQueryError(
				"Empty result of JSON_VALUE function is not allowed",
			);
		if (error instanceof TableQueryError) throw error;
		if (error instanceof Error) throw new TableQueryError(error.message);
		throw new TableQueryError("JSON_VALUE failed");
	}
	try {
		return castSqlJsonScalar(behavior.defaultValue?.(), type);
	} catch (defaultError) {
		if (onDefaultError)
			return jsonValueBehaviorResult(onDefaultError, type, defaultError);
		const message =
			defaultError instanceof Error
				? defaultError.message
				: "Value cannot be converted to the requested type";
		throw new TableQueryError(`JSON_VALUE DEFAULT value failed: ${message}`);
	}
}

/** Evaluates Flink-style JSON_VALUE path selection, conversion, and fallback behavior. */
export function evaluateSqlJsonValue(
	jsonValue: unknown,
	pathValue: unknown,
	returningType: SqlCastType,
	onEmpty: SqlJsonValueBehavior = { mode: "NULL" },
	onError: SqlJsonValueBehavior = { mode: "NULL" },
): unknown {
	if (jsonValue == null || pathValue == null) return null;
	let path: PathResult;
	try {
		path = evaluateSqlJsonPath(jsonValue, pathValue, "JSON_VALUE");
	} catch (error) {
		return jsonValueBehaviorResult(onError, returningType, error);
	}
	if (!path.resolved) {
		if (path.mode === "LAX")
			return jsonValueBehaviorResult(
				onEmpty,
				returningType,
				undefined,
				true,
				onError,
			);
		return jsonValueBehaviorResult(
			onError,
			returningType,
			new TableQueryError("JSON_VALUE path did not resolve to a value"),
		);
	}
	if (
		path.multiValue &&
		(!Array.isArray(path.value) || path.value.length !== 1)
	) {
		if (path.mode === "LAX")
			return jsonValueBehaviorResult(
				onEmpty,
				returningType,
				undefined,
				true,
				onError,
			);
		return jsonValueBehaviorResult(
			onError,
			returningType,
			new TableQueryError("JSON_VALUE requires exactly one scalar value"),
		);
	}
	const value = path.multiValue
		? (path.value as readonly unknown[])[0]
		: path.value;
	if (value === null) {
		if (path.mode === "LAX")
			return jsonValueBehaviorResult(
				onEmpty,
				returningType,
				undefined,
				true,
				onError,
			);
		return jsonValueBehaviorResult(
			onError,
			returningType,
			new TableQueryError("JSON_VALUE found JSON null in strict mode"),
		);
	}
	if (
		Array.isArray(value) ||
		(typeof value === "object" && !isSqlJsonNumber(value))
	) {
		if (path.mode === "LAX")
			return jsonValueBehaviorResult(
				onEmpty,
				returningType,
				undefined,
				true,
				onError,
			);
		return jsonValueBehaviorResult(
			onError,
			returningType,
			new TableQueryError("JSON_VALUE requires a scalar value in strict mode"),
		);
	}
	try {
		return castSqlJsonScalar(value, returningType);
	} catch (error) {
		return jsonValueBehaviorResult(onError, returningType, error);
	}
}

function jsonQueryString(
	value: string,
	returnType: SqlJsonQueryReturnType,
): string {
	return returnType.kind === "string" && returnType.sqlType
		? (castSqlValue(value, returnType.sqlType) as string)
		: value;
}

function jsonQueryBehaviorResult(
	behavior: SqlJsonQueryBehavior,
	returnType: SqlJsonQueryReturnType,
	error?: unknown,
	empty = false,
): unknown {
	switch (behavior.mode) {
		case "NULL":
			return null;
		case "ERROR":
			if (empty)
				throw new TableQueryError(
					"Empty result of JSON_QUERY function is not allowed",
				);
			if (error instanceof TableQueryError) throw error;
			if (error instanceof Error) throw new TableQueryError(error.message);
			throw new TableQueryError("JSON_QUERY failed");
		case "EMPTY_ARRAY":
			return returnType.kind === "string"
				? jsonQueryString("[]", returnType)
				: [];
		case "EMPTY_OBJECT":
			if (returnType.kind !== "string")
				throw new TableQueryError(
					"EMPTY OBJECT requires a string JSON_QUERY return type",
				);
			return jsonQueryString("{}", returnType);
	}
}

function jsonQueryArrayElement(
	value: unknown,
	elementType: SqlCastType,
): unknown {
	if (value == null) return null;
	if (elementType.kind === "string") {
		if (isSqlJsonNumber(value)) return value.source;
		if (typeof value === "string" || typeof value === "boolean")
			return String(value);
		if (Array.isArray(value) || typeof value === "object")
			return serializeSqlJsonDocument(value);
	}
	return castSqlJsonScalar(value, elementType);
}

/** Evaluates Flink-style JSON_QUERY path selection, wrappers, and return types. */
export function evaluateSqlJsonQuery(
	jsonValue: unknown,
	pathValue: unknown,
	returnType: SqlJsonQueryReturnType = { kind: "string" },
	wrapper: SqlJsonQueryWrapper = "WITHOUT_ARRAY",
	onEmpty: SqlJsonQueryBehavior = { mode: "NULL" },
	onError: SqlJsonQueryBehavior = { mode: "NULL" },
): unknown {
	if (jsonValue == null || pathValue == null) return null;
	let path: PathResult;
	try {
		path = evaluateSqlJsonPath(jsonValue, pathValue, "JSON_QUERY");
	} catch (error) {
		return jsonQueryBehaviorResult(onError, returnType, error);
	}
	if (!path.resolved) {
		if (path.mode === "LAX")
			return jsonQueryBehaviorResult(onEmpty, returnType, undefined, true);
		return jsonQueryBehaviorResult(
			onError,
			returnType,
			new TableQueryError("JSON_QUERY path did not resolve to a value"),
		);
	}
	if (path.value == null) {
		if (path.mode === "LAX")
			return jsonQueryBehaviorResult(onEmpty, returnType, undefined, true);
		return jsonQueryBehaviorResult(
			onError,
			returnType,
			new TableQueryError("JSON_QUERY found JSON null in strict mode"),
		);
	}
	let value = path.value;
	if (wrapper === "UNCONDITIONAL_ARRAY" && !path.multiValue) value = [value];
	else if (wrapper === "CONDITIONAL_ARRAY" && !Array.isArray(value))
		value = [value];
	const structured =
		Array.isArray(value) ||
		(typeof value === "object" && value !== null && !isSqlJsonNumber(value));
	if (path.mode === "LAX" && !structured)
		return jsonQueryBehaviorResult(onEmpty, returnType, undefined, true);
	if (path.mode === "STRICT" && !structured)
		return jsonQueryBehaviorResult(
			onError,
			returnType,
			new TableQueryError(
				"JSON_QUERY requires an array or object in strict mode",
			),
		);
	if (returnType.kind === "string") {
		try {
			return jsonQueryString(serializeSqlJsonDocument(value), returnType);
		} catch (error) {
			return jsonQueryBehaviorResult(onError, returnType, error);
		}
	}
	if (!Array.isArray(value))
		return jsonQueryBehaviorResult(
			onError,
			returnType,
			new TableQueryError(
				"JSON_QUERY ARRAY return type requires an array result",
			),
		);
	try {
		return value.map((element) =>
			jsonQueryArrayElement(element, returnType.elementType),
		);
	} catch (error) {
		return jsonQueryBehaviorResult(onError, returnType, error);
	}
}
