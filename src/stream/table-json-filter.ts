/** Append a selection in document order, including arrays larger than the call stack. */
export function appendJsonMatches(
	output: unknown[],
	values: readonly unknown[],
): void {
	for (const value of values) output.push(value);
}

export type JsonPathUnionSelector =
	| { readonly kind: "property"; readonly name: string }
	| { readonly kind: "index"; readonly index: number };

export type JsonPathFilterSelector =
	| JsonPathUnionSelector
	| { readonly kind: "wildcard" }
	| { readonly kind: "recursiveProperty"; readonly name: string }
	| { readonly kind: "recursiveWildcard" }
	| {
			readonly kind: "union";
			readonly selectors: readonly JsonPathUnionSelector[];
	  }
	| {
			readonly kind: "slice";
			readonly start?: number;
			readonly end?: number;
	  };

type FilterValue =
	| { readonly kind: "literal"; readonly value: unknown }
	| { readonly kind: "number"; readonly source: string }
	| {
			readonly kind: "path";
			readonly root: "CURRENT" | "DOCUMENT";
			readonly selectors: readonly JsonPathFilterSelector[];
	  }
	| { readonly kind: "array"; readonly values: readonly FilterValue[] }
	| { readonly kind: "regex"; readonly source: string; readonly flags: string };

export type JsonPathFilterExpression =
	| { readonly kind: "value"; readonly value: FilterValue }
	| { readonly kind: "not"; readonly expression: JsonPathFilterExpression }
	| {
			readonly kind: "and" | "or";
			readonly left: JsonPathFilterExpression;
			readonly right: JsonPathFilterExpression;
	  }
	| {
			readonly kind: "compare";
			readonly operator: string;
			readonly left: FilterValue;
			readonly right: FilterValue;
	  };

interface FilterToken {
	readonly kind:
		| "literal"
		| "number"
		| "identifier"
		| "operator"
		| "symbol"
		| "current"
		| "root"
		| "regex";
	readonly value: string;
	readonly literal?: unknown;
	readonly flags?: string;
}

function filterSyntaxError(): SyntaxError {
	return new SyntaxError("Invalid JSON path filter expression");
}

function readQuotedFilterString(
	source: string,
	start: number,
): { readonly value: string; readonly end: number } {
	const quote = source[start]!;
	let value = "";
	for (let index = start + 1; index < source.length; index += 1) {
		const character = source[index]!;
		if (character === quote) return { value, end: index + 1 };
		if (character !== "\\") {
			if (source.charCodeAt(index) < 0x20) throw filterSyntaxError();
			value += character;
			continue;
		}
		index += 1;
		const escaped = source[index];
		if (escaped === undefined) throw filterSyntaxError();
		if (escaped === "u") {
			const digits = source.slice(index + 1, index + 5);
			if (!/^[0-9a-f]{4}$/iu.test(digits)) throw filterSyntaxError();
			value += String.fromCharCode(Number.parseInt(digits, 16));
			index += 4;
			continue;
		}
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
		if (decoded === undefined) throw filterSyntaxError();
		value += decoded;
	}
	throw filterSyntaxError();
}

function readFilterRegex(
	source: string,
	start: number,
): { readonly source: string; readonly flags: string; readonly end: number } {
	let pattern = "";
	let escaped = false;
	let index = start + 1;
	for (; index < source.length; index += 1) {
		const character = source[index]!;
		if (escaped) {
			pattern += `\\${character}`;
			escaped = false;
		} else if (character === "\\") escaped = true;
		else if (character === "/") break;
		else pattern += character;
	}
	if (index >= source.length || escaped) throw filterSyntaxError();
	index += 1;
	const flagsStart = index;
	while (/[a-z]/iu.test(source[index] ?? "")) index += 1;
	const flags = source.slice(flagsStart, index);
	if (/[^imsu]/u.test(flags) || new Set(flags).size !== flags.length)
		throw filterSyntaxError();
	try {
		new RegExp(pattern, flags);
	} catch {
		throw filterSyntaxError();
	}
	return { source: pattern, flags, end: index };
}

function tokenizeFilter(source: string): FilterToken[] {
	const tokens: FilterToken[] = [];
	let index = 0;
	while (index < source.length) {
		const character = source[index]!;
		if (/\s/u.test(character)) {
			index += 1;
			continue;
		}
		if (character === "'" || character === '"') {
			const parsed = readQuotedFilterString(source, index);
			tokens.push({ kind: "literal", value: "", literal: parsed.value });
			index = parsed.end;
			continue;
		}
		if (character === "/") {
			const parsed = readFilterRegex(source, index);
			tokens.push({
				kind: "regex",
				value: parsed.source,
				flags: parsed.flags,
			});
			index = parsed.end;
			continue;
		}
		const operator = [
			"&&",
			"||",
			"===",
			"!==",
			"==",
			"!=",
			"<=",
			">=",
			"=~",
			"<>",
			"=",
		].find((candidate) => source.startsWith(candidate, index));
		if (operator) {
			tokens.push({ kind: "operator", value: operator });
			index += operator.length;
			continue;
		}
		if (character === "<" || character === ">" || character === "!") {
			tokens.push({ kind: "operator", value: character });
			index += 1;
			continue;
		}
		if (character === "@" || character === "$" || character === "*") {
			tokens.push({
				kind:
					character === "@" ? "current" : character === "$" ? "root" : "symbol",
				value: character,
			});
			index += 1;
			continue;
		}
		if (character === "-" || /[0-9]/u.test(character)) {
			const number = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/u.exec(
				source.slice(index),
			);
			if (!number) throw filterSyntaxError();
			tokens.push({ kind: "number", value: number[0] });
			index += number[0].length;
			continue;
		}
		const identifier = /^[\p{ID_Start}_$][\p{ID_Continue}$]*/u.exec(
			source.slice(index),
		);
		if (identifier) {
			const word = identifier[0];
			const normalized = word.toLowerCase();
			if (
				normalized === "true" ||
				normalized === "false" ||
				normalized === "null"
			)
				tokens.push({
					kind: "literal",
					value: "",
					literal: normalized === "null" ? null : normalized === "true",
				});
			else tokens.push({ kind: "identifier", value: word });
			index += word.length;
			continue;
		}
		if ("()[]{}.,:".includes(character)) {
			tokens.push({ kind: "symbol", value: character });
			index += 1;
			continue;
		}
		throw filterSyntaxError();
	}
	return tokens;
}

const filterNumberMarker = Symbol("jsonPathFilterNumber");

interface FilterNumber {
	readonly [filterNumberMarker]: true;
	readonly source: string;
}

function isFilterNumber(value: unknown): value is FilterNumber {
	return (
		value !== null && typeof value === "object" && filterNumberMarker in value
	);
}

function isWordOperator(value: string): boolean {
	return [
		"in",
		"nin",
		"subsetof",
		"anyof",
		"noneof",
		"size",
		"empty",
		"contains",
		"all",
	].includes(value.toLowerCase());
}

class FilterParser {
	private index = 0;

	constructor(private readonly tokens: readonly FilterToken[]) {}

	parse(): JsonPathFilterExpression {
		const expression = this.parseOr();
		if (this.current()) throw filterSyntaxError();
		return expression;
	}

	private parseOr(): JsonPathFilterExpression {
		let expression = this.parseAnd();
		while (this.consumeOperator("||"))
			expression = { kind: "or", left: expression, right: this.parseAnd() };
		return expression;
	}

	private parseAnd(): JsonPathFilterExpression {
		let expression = this.parseUnary();
		while (this.consumeOperator("&&"))
			expression = { kind: "and", left: expression, right: this.parseUnary() };
		return expression;
	}

	private parseUnary(): JsonPathFilterExpression {
		if (this.consumeOperator("!"))
			return { kind: "not", expression: this.parseUnary() };
		if (this.consumeSymbol("(")) {
			const expression = this.parseOr();
			if (!this.consumeSymbol(")")) throw filterSyntaxError();
			return expression;
		}
		return this.parseComparison();
	}

	private parseComparison(): JsonPathFilterExpression {
		const left = this.parseValue();
		const token = this.current();
		const operator =
			token?.kind === "operator" &&
			["==", "===", "!=", "!==", "<>", "<", "<=", ">", ">=", "=~"].includes(
				token.value,
			)
				? token.value
				: token?.kind === "identifier" && isWordOperator(token.value)
					? token.value.toLowerCase()
					: undefined;
		if (!operator) return { kind: "value", value: left };
		this.index += 1;
		return {
			kind: "compare",
			operator,
			left,
			right: this.parseValue(),
		};
	}

	private parseValue(): FilterValue {
		const token = this.take();
		if (!token) throw filterSyntaxError();
		if (token.kind === "literal")
			return { kind: "literal", value: token.literal };
		if (token.kind === "number")
			return {
				kind: "literal",
				value: { [filterNumberMarker]: true, source: token.value },
			};
		if (token.kind === "regex")
			return {
				kind: "regex",
				source: token.value,
				flags: token.flags ?? "",
			};
		if (token.kind === "current" || token.kind === "root")
			return {
				kind: "path",
				root: token.kind === "current" ? "CURRENT" : "DOCUMENT",
				selectors: this.parsePathSelectors(),
			};
		if (token.kind === "symbol" && token.value === "[")
			return { kind: "array", values: this.parseArrayLiteral() };
		if (token.kind === "symbol" && token.value === "{")
			return { kind: "literal", value: this.parseObjectLiteral() };
		throw filterSyntaxError();
	}

	private parsePathSelectors(): JsonPathFilterSelector[] {
		const selectors: JsonPathFilterSelector[] = [];
		while (true) {
			if (!this.consumeSymbol(".")) {
				if (!this.consumeSymbol("[")) break;
				selectors.push(this.parseBracketPathSelector());
				continue;
			}
			const recursive = this.consumeSymbol(".");
			if (this.consumeSymbol("*"))
				selectors.push(
					recursive ? { kind: "recursiveWildcard" } : { kind: "wildcard" },
				);
			else {
				const property = this.take();
				if (property?.kind !== "identifier") throw filterSyntaxError();
				selectors.push(
					recursive
						? { kind: "recursiveProperty", name: property.value }
						: { kind: "property", name: property.value },
				);
			}
		}
		return selectors;
	}

	private parseBracketPathSelector(): JsonPathFilterSelector {
		if (this.consumeSymbol(":")) return this.parsePathSlice(undefined);
		const token = this.take();
		if (token?.kind === "literal" && typeof token.literal === "string") {
			const selectors: JsonPathUnionSelector[] = [
				{ kind: "property", name: token.literal },
			];
			while (this.consumeSymbol(",")) {
				const property = this.take();
				if (
					property?.kind !== "literal" ||
					typeof property.literal !== "string"
				)
					throw filterSyntaxError();
				selectors.push({ kind: "property", name: property.literal });
			}
			if (!this.consumeSymbol("]")) throw filterSyntaxError();
			return selectors.length === 1
				? selectors[0]!
				: { kind: "union", selectors };
		} else if (token?.kind === "number") {
			if (!/^-?\d+$/u.test(token.value)) throw filterSyntaxError();
			const index = Number(token.value);
			if (!Number.isSafeInteger(index)) throw filterSyntaxError();
			if (this.consumeSymbol(":")) return this.parsePathSlice(index);
			const selectors: JsonPathUnionSelector[] = [{ kind: "index", index }];
			while (this.consumeSymbol(",")) {
				const item = this.take();
				if (item?.kind !== "number" || !/^-?\d+$/u.test(item.value))
					throw filterSyntaxError();
				const unionIndex = Number(item.value);
				if (!Number.isSafeInteger(unionIndex)) throw filterSyntaxError();
				selectors.push({ kind: "index", index: unionIndex });
			}
			if (!this.consumeSymbol("]")) throw filterSyntaxError();
			return selectors.length === 1
				? selectors[0]!
				: { kind: "union", selectors };
		} else if (token?.kind === "symbol" && token.value === "*") {
			if (!this.consumeSymbol("]")) throw filterSyntaxError();
			return { kind: "wildcard" };
		}
		throw filterSyntaxError();
	}

	private parsePathSlice(start: number | undefined): JsonPathFilterSelector {
		let end: number | undefined;
		if (this.current()?.kind === "number") {
			const token = this.take()!;
			if (!/^-?\d+$/u.test(token.value)) throw filterSyntaxError();
			end = Number(token.value);
			if (!Number.isSafeInteger(end)) throw filterSyntaxError();
		}
		if (!this.consumeSymbol("]")) throw filterSyntaxError();
		return {
			kind: "slice",
			...(start !== undefined && { start }),
			...(end !== undefined && { end }),
		};
	}

	private parseArrayLiteral(): FilterValue[] {
		const values: FilterValue[] = [];
		if (this.consumeSymbol("]")) return values;
		do {
			values.push(this.parseValue());
		} while (this.consumeSymbol(","));
		if (!this.consumeSymbol("]")) throw filterSyntaxError();
		return values;
	}

	private parseObjectLiteral(): Record<string, unknown> {
		const value: Record<string, unknown> = Object.create(null) as Record<
			string,
			unknown
		>;
		if (this.consumeSymbol("}")) return value;
		do {
			const key = this.take();
			if (key?.kind !== "literal" || typeof key.literal !== "string")
				throw filterSyntaxError();
			if (!this.consumeSymbol(":")) throw filterSyntaxError();
			const field = this.parseValue();
			if (field.kind === "literal") value[key.literal] = field.value;
			else throw filterSyntaxError();
		} while (this.consumeSymbol(","));
		if (!this.consumeSymbol("}")) throw filterSyntaxError();
		return value;
	}

	private current(): FilterToken | undefined {
		return this.tokens[this.index];
	}

	private take(): FilterToken | undefined {
		const token = this.current();
		this.index += Number(token !== undefined);
		return token;
	}

	private consumeOperator(value: string): boolean {
		const token = this.current();
		if (token?.kind !== "operator" || token.value !== value) return false;
		this.index += 1;
		return true;
	}

	private consumeSymbol(value: string): boolean {
		const token = this.current();
		if (token?.kind !== "symbol" || token.value !== value) return false;
		this.index += 1;
		return true;
	}
}

export function parseJsonPathFilter(source: string): JsonPathFilterExpression {
	return new FilterParser(tokenizeFilter(source)).parse();
}

type JsonNumberText = (value: unknown) => string | undefined;

function numberText(
	value: unknown,
	readJsonNumber: JsonNumberText,
): string | undefined {
	if (isFilterNumber(value)) return value.source;
	if (typeof value === "number" && Number.isFinite(value)) return String(value);
	return readJsonNumber(value);
}

function numericParts(source: string):
	| {
			readonly sign: -1 | 0 | 1;
			readonly digits: string;
			readonly scale: bigint;
	  }
	| undefined {
	const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u.exec(source);
	if (!match) return undefined;
	const digits = `${match[2]}${match[3] ?? ""}`.replace(/^0+/u, "");
	if (!digits) return { sign: 0, digits: "0", scale: 0n };
	let exponent: bigint;
	try {
		exponent = BigInt(match[4] ?? "0");
	} catch {
		return undefined;
	}
	return {
		sign: match[1] === "-" ? -1 : 1,
		digits,
		scale: exponent - BigInt((match[3] ?? "").length),
	};
}

function compareJsonNumbers(left: string, right: string): number | undefined {
	const a = numericParts(left);
	const b = numericParts(right);
	if (!a || !b) return undefined;
	if (a.sign !== b.sign) return a.sign < b.sign ? -1 : 1;
	if (a.sign === 0) return 0;
	const exponentA = BigInt(a.digits.length) + a.scale;
	const exponentB = BigInt(b.digits.length) + b.scale;
	if (exponentA !== exponentB) {
		const comparison = exponentA < exponentB ? -1 : 1;
		return a.sign < 0 ? -comparison : comparison;
	}
	for (
		let index = 0;
		index < Math.max(a.digits.length, b.digits.length);
		index += 1
	) {
		const digitA = a.digits.charCodeAt(index) || 48;
		const digitB = b.digits.charCodeAt(index) || 48;
		if (digitA !== digitB) {
			const comparison = digitA < digitB ? -1 : 1;
			return a.sign < 0 ? -comparison : comparison;
		}
	}
	return 0;
}

function equalJsonValues(
	left: unknown,
	right: unknown,
	readJsonNumber: JsonNumberText,
): boolean {
	const leftNumber = numberText(left, readJsonNumber);
	const rightNumber = numberText(right, readJsonNumber);
	if (leftNumber !== undefined || rightNumber !== undefined)
		return (
			leftNumber !== undefined &&
			rightNumber !== undefined &&
			compareJsonNumbers(leftNumber, rightNumber) === 0
		);
	if (left === right) return true;
	if (Array.isArray(left) && Array.isArray(right))
		return (
			left.length === right.length &&
			left.every((value, index) =>
				equalJsonValues(value, right[index], readJsonNumber),
			)
		);
	if (
		left !== null &&
		right !== null &&
		typeof left === "object" &&
		typeof right === "object"
	) {
		const leftKeys = Object.keys(left).sort();
		const rightKeys = Object.keys(right).sort();
		return (
			leftKeys.length === rightKeys.length &&
			leftKeys.every(
				(key, index) =>
					key === rightKeys[index] &&
					equalJsonValues(
						(left as Record<string, unknown>)[key],
						(right as Record<string, unknown>)[key],
						readJsonNumber,
					),
			)
		);
	}
	return false;
}

function compareJsonValues(
	left: unknown,
	right: unknown,
	readJsonNumber: JsonNumberText,
): number | undefined {
	const leftNumber = numberText(left, readJsonNumber);
	const rightNumber = numberText(right, readJsonNumber);
	if (leftNumber !== undefined && rightNumber !== undefined)
		return compareJsonNumbers(leftNumber, rightNumber);
	if (typeof left === "string" && typeof right === "string")
		return left < right ? -1 : left > right ? 1 : 0;
	return undefined;
}

export function jsonPathSliceIndexes(
	length: number,
	start: number | undefined,
	end: number | undefined,
): number[] {
	if (!Number.isSafeInteger(length) || length < 0) return [];
	let first = start ?? 0;
	let stop = end ?? length;
	if (first < 0) first += length;
	if (stop < 0) stop += length;
	first = Math.min(length, Math.max(0, first));
	stop = Math.min(length, Math.max(0, stop));
	const indexes: number[] = [];
	for (let index = first; index < stop; index += 1) indexes.push(index);
	return indexes;
}

function selectFilterPath(
	root: unknown,
	selectors: readonly JsonPathFilterSelector[],
	readJsonNumber: JsonNumberText,
): unknown {
	let values: unknown[] = [root];
	for (const selector of selectors) {
		const next: unknown[] = [];
		for (const value of values) {
			if (readJsonNumber(value) !== undefined) continue;
			if (selector.kind === "property") {
				if (
					value !== null &&
					typeof value === "object" &&
					!Array.isArray(value) &&
					Object.hasOwn(value, selector.name)
				)
					next.push((value as Record<string, unknown>)[selector.name]);
			} else if (selector.kind === "index") {
				if (!Array.isArray(value)) continue;
				const index =
					selector.index < 0 ? value.length + selector.index : selector.index;
				if (index >= 0 && index < value.length) next.push(value[index]);
			} else if (selector.kind === "wildcard") {
				if (Array.isArray(value)) appendJsonMatches(next, value);
				else if (value !== null && typeof value === "object")
					appendJsonMatches(next, Object.values(value));
			} else if (selector.kind === "union") {
				for (const item of selector.selectors) {
					if (item.kind === "property") {
						if (
							value !== null &&
							typeof value === "object" &&
							!Array.isArray(value) &&
							Object.hasOwn(value, item.name)
						)
							next.push((value as Record<string, unknown>)[item.name]);
					} else if (Array.isArray(value)) {
						const index =
							item.index < 0 ? value.length + item.index : item.index;
						if (index >= 0 && index < value.length) next.push(value[index]);
					}
				}
			} else if (selector.kind === "slice") {
				if (!Array.isArray(value)) continue;
				for (const index of jsonPathSliceIndexes(
					value.length,
					selector.start,
					selector.end,
				))
					next.push(value[index]);
			} else if (selector.kind === "recursiveWildcard") {
				collectFilterDescendants(value, undefined, next, 0, readJsonNumber);
			} else {
				collectFilterDescendants(value, selector.name, next, 0, readJsonNumber);
			}
		}
		values = next;
	}
	if (values.length === 0) return undefined;
	return values.length === 1 ? values[0] : values;
}

function collectFilterDescendants(
	value: unknown,
	property: string | undefined,
	output: unknown[],
	depth: number,
	readJsonNumber: JsonNumberText,
): void {
	if (depth > 512 || readJsonNumber(value) !== undefined) return;
	if (Array.isArray(value)) {
		if (property === undefined) appendJsonMatches(output, value);
		for (const child of value) {
			collectFilterDescendants(
				child,
				property,
				output,
				depth + 1,
				readJsonNumber,
			);
		}
	} else if (value !== null && typeof value === "object") {
		const children = Object.values(value);
		if (property === undefined) appendJsonMatches(output, children);
		else if (Object.hasOwn(value, property))
			output.push((value as Record<string, unknown>)[property]);
		for (const child of children) {
			collectFilterDescendants(
				child,
				property,
				output,
				depth + 1,
				readJsonNumber,
			);
		}
	}
}

function evaluateFilterValue(
	value: FilterValue,
	current: unknown,
	root: unknown,
	readJsonNumber: JsonNumberText,
): unknown {
	switch (value.kind) {
		case "literal":
			return value.value;
		case "number":
			return { [filterNumberMarker]: true, source: value.source };
		case "regex":
			return new RegExp(value.source, value.flags);
		case "array":
			return value.values.map((item) =>
				evaluateFilterValue(item, current, root, readJsonNumber),
			);
		case "path":
			return selectFilterPath(
				value.root === "CURRENT" ? current : root,
				value.selectors,
				readJsonNumber,
			);
	}
}

function compareFilterValues(
	operator: string,
	left: unknown,
	right: unknown,
	readJsonNumber: JsonNumberText,
	mode: "STRICT" | "LAX",
): boolean {
	if (mode === "LAX") {
		if (left === undefined) left = null;
		if (right === undefined) right = null;
	}
	if (operator === "==" || operator === "=" || operator === "===")
		return equalJsonValues(left, right, readJsonNumber);
	if (operator === "!=" || operator === "!==" || operator === "<>")
		return !equalJsonValues(left, right, readJsonNumber);
	if (operator === "=~") {
		if (typeof left !== "string" || !(right instanceof RegExp)) return false;
		// Bind the entire alternative, including lazy matches, to the input.
		return new RegExp(
			"(?:" + right.source + ")(?![\\s\\S])",
			right.flags.replace(/[gy]/g, "") + "y",
		).test(left);
	}
	if (operator === "size") {
		const size =
			typeof left === "string"
				? left.length
				: Array.isArray(left)
					? left.length
					: undefined;
		const expected = numberText(right, readJsonNumber);
		return (
			size !== undefined &&
			expected !== undefined &&
			compareJsonNumbers(String(size), expected) === 0
		);
	}
	if (operator === "empty") {
		if (
			left == null ||
			numberText(left, readJsonNumber) !== undefined ||
			(typeof left !== "string" && typeof left !== "object")
		)
			return false;
		const isEmpty =
			typeof left === "string"
				? left.length === 0
				: Array.isArray(left)
					? left.length === 0
					: left !== null && typeof left === "object"
						? Object.keys(left).length === 0
						: true;
		return typeof right === "boolean" && isEmpty === right;
	}
	if (operator === "contains") {
		if (typeof left === "string" && typeof right === "string")
			return left.includes(right);
		return (
			Array.isArray(left) &&
			left.some((value) => equalJsonValues(value, right, readJsonNumber))
		);
	}
	if (operator === "all")
		return (
			Array.isArray(left) &&
			Array.isArray(right) &&
			right.every((value) =>
				left.some((candidate) =>
					equalJsonValues(candidate, value, readJsonNumber),
				),
			)
		);
	if (operator === "in" || operator === "nin") {
		const found =
			Array.isArray(right) &&
			right.some((value) => equalJsonValues(left, value, readJsonNumber));
		return operator === "in" ? found : !found;
	}
	if (["subsetof", "anyof", "noneof"].includes(operator)) {
		if (!Array.isArray(left) || !Array.isArray(right)) return false;
		const membership = (value: unknown) =>
			right.some((candidate) =>
				equalJsonValues(value, candidate, readJsonNumber),
			);
		if (operator === "subsetof") return left.every(membership);
		const intersects = left.some(membership);
		return operator === "anyof" ? intersects : !intersects;
	}
	const comparison = compareJsonValues(left, right, readJsonNumber);
	if (comparison === undefined) return false;
	switch (operator) {
		case "<":
			return comparison < 0;
		case "<=":
			return comparison <= 0;
		case ">":
			return comparison > 0;
		case ">=":
			return comparison >= 0;
		default:
			return false;
	}
}

function evaluateFilterExpression(
	expression: JsonPathFilterExpression,
	current: unknown,
	root: unknown,
	readJsonNumber: JsonNumberText,
	mode: "STRICT" | "LAX",
): boolean {
	switch (expression.kind) {
		case "value": {
			const value = evaluateFilterValue(
				expression.value,
				current,
				root,
				readJsonNumber,
			);
			return expression.value.kind === "path"
				? value !== undefined
				: Boolean(value);
		}
		case "not":
			return !evaluateFilterExpression(
				expression.expression,
				current,
				root,
				readJsonNumber,
				mode,
			);
		case "and":
			return (
				evaluateFilterExpression(
					expression.left,
					current,
					root,
					readJsonNumber,
					mode,
				) &&
				evaluateFilterExpression(
					expression.right,
					current,
					root,
					readJsonNumber,
					mode,
				)
			);
		case "or":
			return (
				evaluateFilterExpression(
					expression.left,
					current,
					root,
					readJsonNumber,
					mode,
				) ||
				evaluateFilterExpression(
					expression.right,
					current,
					root,
					readJsonNumber,
					mode,
				)
			);
		case "compare":
			return compareFilterValues(
				expression.operator,
				evaluateFilterValue(expression.left, current, root, readJsonNumber),
				evaluateFilterValue(expression.right, current, root, readJsonNumber),
				readJsonNumber,
				mode,
			);
	}
}

export function evaluateJsonPathFilter(
	expression: JsonPathFilterExpression,
	current: unknown,
	root: unknown,
	readJsonNumber: JsonNumberText,
	mode: "STRICT" | "LAX",
): boolean {
	return evaluateFilterExpression(
		expression,
		current,
		root,
		readJsonNumber,
		mode,
	);
}
