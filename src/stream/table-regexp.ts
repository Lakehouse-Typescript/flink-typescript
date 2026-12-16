import { TableQueryError } from "./table-query-error.js";

type CompiledPattern = RegExp | null;

const patternCache = new Map<string, CompiledPattern>();
const patternCacheLimit = 512;
const javaWord = String.raw`[\p{L}\p{Nd}_]`;
const javaWordBoundary = `(?:(?<!${javaWord})(?=${javaWord})|(?<=${javaWord})(?!${javaWord}))`;
const horizontalWhitespace = String.raw`\t\x20\u00A0\u1680\u180E\u2000-\u200A\u202F\u205F\u3000`;
const verticalWhitespace = String.raw`\n\x0B\f\r\u0085\u2028\u2029`;

const javaPropertyAliases: Readonly<Record<string, string>> = {
	javaLowerCase: "Lowercase",
	javaUpperCase: "Uppercase",
	javaWhitespace: "White_Space",
	IsArabic: "Script=Arabic",
	IsCyrillic: "Script=Cyrillic",
	IsGreek: "Script=Greek",
	IsHan: "Script=Han",
	IsHangul: "Script=Hangul",
	IsHebrew: "Script=Hebrew",
	IsHiragana: "Script=Hiragana",
	IsKatakana: "Script=Katakana",
	IsLatin: "Script=Latin",
};

function escapeQuoted(value: string): string {
	return Array.from(
		value,
		(character) => `\\u{${character.codePointAt(0)!.toString(16)}}`,
	).join("");
}

function stripComments(pattern: string): string {
	let result = "";
	let classDepth = 0;
	for (let index = 0; index < pattern.length; index++) {
		const character = pattern[index]!;
		if (character === "\\") {
			const escaped = pattern[++index];
			if (escaped === undefined) return `${result}\\`;
			if (escaped === "Q") {
				const end = pattern.indexOf("\\E", index + 1);
				if (end < 0) return `${result}\\Q${pattern.slice(index + 1)}`;
				result += `\\Q${pattern.slice(index + 1, end + 2)}`;
				index = end + 1;
				continue;
			}
			if (/[\s#]/u.test(escaped))
				result += `\\u{${escaped.codePointAt(0)!.toString(16)}}`;
			else result += `\\${escaped}`;
			continue;
		}
		if (classDepth === 0 && character === "#") {
			while (
				index + 1 < pattern.length &&
				pattern[index + 1] !== "\n" &&
				pattern[index + 1] !== "\r"
			)
				index++;
			continue;
		}
		if (classDepth === 0 && /[\t\n\v\f\r ]/u.test(character)) continue;
		if (character === "[") classDepth++;
		else if (character === "]" && classDepth > 0) classDepth--;
		result += character;
	}
	return result;
}

function preparePattern(
	input: string,
	global: boolean,
): { pattern: string; flags: string } {
	let pattern = input;
	let extended = false;
	const flags = new Set(global ? ["g", "u"] : ["u"]);
	for (;;) {
		const inlineFlags = /^\(\?([dimsuxU]+)\)/u.exec(pattern);
		if (!inlineFlags) break;
		for (const flag of inlineFlags[1]!) {
			if (flag === "i" || flag === "m" || flag === "s") flags.add(flag);
			if (flag === "x") extended = true;
		}
		pattern = pattern.slice(inlineFlags[0].length);
	}
	if (extended) pattern = stripComments(pattern);

	let translated = "";
	let classDepth = 0;
	for (let index = 0; index < pattern.length; index++) {
		const character = pattern[index]!;
		if (character === "\\") {
			const escapeCode = pattern[index + 1];
			if (escapeCode === undefined) {
				translated += "\\";
				continue;
			}
			if (escapeCode === "Q") {
				const end = pattern.indexOf("\\E", index + 2);
				const stop = end < 0 ? pattern.length : end;
				translated += escapeQuoted(pattern.slice(index + 2, stop));
				index = end < 0 ? pattern.length : end + 1;
				continue;
			}
			if (escapeCode === "A") translated += "(?<![\\s\\S])";
			else if (escapeCode === "z") translated += "(?![\\s\\S])";
			else if (escapeCode === "Z")
				translated +=
					"(?=(?:\\r\\n|[\\n\\r\\u0085\\u2028\\u2029])?(?![\\s\\S]))";
			else if (escapeCode === "R")
				translated += classDepth
					? `[${verticalWhitespace}]`
					: `(?:\\r\\n|[${verticalWhitespace}])`;
			else if (escapeCode === "h")
				translated += classDepth
					? horizontalWhitespace
					: `[${horizontalWhitespace}]`;
			else if (escapeCode === "H" && !classDepth)
				translated += `[^${horizontalWhitespace}]`;
			else if (escapeCode === "v")
				translated += classDepth
					? verticalWhitespace
					: `[${verticalWhitespace}]`;
			else if (escapeCode === "V" && !classDepth)
				translated += `[^${verticalWhitespace}]`;
			else if (escapeCode === "a") translated += "\\x07";
			else if (escapeCode === "e") translated += "\\x1B";
			else if (
				(escapeCode === "p" || escapeCode === "P") &&
				pattern[index + 2] === "{"
			) {
				const end = pattern.indexOf("}", index + 3);
				if (end < 0) translated += `\\${escapeCode}`;
				else {
					const property = pattern.slice(index + 3, end);
					const alias = Object.hasOwn(javaPropertyAliases, property)
						? javaPropertyAliases[property]!
						: property;
					translated += `\\${escapeCode}{${alias}}`;
					index = end;
				}
			} else if (escapeCode === "x" && pattern[index + 2] === "{") {
				const end = pattern.indexOf("}", index + 3);
				if (end < 0) translated += "\\x";
				else {
					const codePoint = pattern.slice(index + 3, end);
					translated += `\\u{${codePoint}}`;
					index = end;
				}
			} else if (!classDepth && escapeCode === "b")
				translated += javaWordBoundary;
			else if (!classDepth && escapeCode === "B")
				translated += `(?!${javaWordBoundary})`;
			else if (classDepth && escapeCode === "b") translated += "\\x08";
			else translated += `\\${escapeCode}`;
			index++;
			continue;
		}
		if (character === "[") classDepth++;
		else if (character === "]" && classDepth > 0) classDepth--;
		translated += character;
	}
	return {
		pattern: translated,
		flags: ["g", "i", "m", "s", "u"].filter((flag) => flags.has(flag)).join(""),
	};
}

function compilePattern(pattern: string, global = false): CompiledPattern {
	const key = `${global ? "g" : ""}\0${pattern}`;
	if (patternCache.has(key)) return patternCache.get(key)!;
	let compiled: CompiledPattern = null;
	try {
		const prepared = preparePattern(pattern, global);
		compiled = new RegExp(prepared.pattern, prepared.flags);
	} catch {
		compiled = null;
	}
	patternCache.set(key, compiled);
	if (patternCache.size > patternCacheLimit)
		patternCache.delete(patternCache.keys().next().value!);
	return compiled;
}

function string(value: unknown): string {
	if (typeof value !== "string")
		throw new TableQueryError("Regular expression functions expect strings");
	return value;
}

function groupCount(pattern: string): number {
	let count = 0;
	let classDepth = 0;
	for (let index = 0; index < pattern.length; index++) {
		const character = pattern[index]!;
		if (character === "\\") {
			index++;
			continue;
		}
		if (character === "[") classDepth++;
		else if (character === "]" && classDepth > 0) classDepth--;
		else if (character === "(" && classDepth === 0) {
			if (pattern[index + 1] !== "?") count++;
			else if (
				pattern[index + 2] === "<" &&
				pattern[index + 3] !== "=" &&
				pattern[index + 3] !== "!"
			)
				count++;
		}
	}
	return count;
}

function groupIndex(value: unknown, fallback: bigint): bigint {
	if (value === undefined) return fallback;
	if (typeof value === "bigint") return value;
	if (typeof value === "number" && Number.isSafeInteger(value))
		return BigInt(value);
	throw new TableQueryError(
		"Regular expression group index must be an integer",
	);
}

export function isSqlRegexFunction(name: string): boolean {
	return name.startsWith("REGEXP");
}

export function isSqlRegexPatternValid(pattern: string): boolean {
	return compilePattern(pattern) !== null;
}

export function evaluateSqlRegex(
	name: string,
	args: readonly unknown[],
): unknown {
	const source = string(args[0]);
	const pattern = string(args[1]);
	if (name === "REGEXP" && !pattern) return false;
	const global = [
		"REGEXP_COUNT",
		"REGEXP_EXTRACT_ALL",
		"REGEXP_REPLACE",
	].includes(name);
	const regex = compilePattern(pattern, global);
	if (!regex) return name === "REGEXP" ? false : null;
	if (name === "REGEXP") return regex.test(source);
	if (name === "REGEXP_INSTR") {
		const match = regex.exec(source);
		return match ? match.index + 1 : 0;
	}
	if (name === "REGEXP_SUBSTR") return regex.exec(source)?.[0] ?? null;
	if (name === "REGEXP_EXTRACT") {
		const index = groupIndex(args[2], 0n);
		if (
			index < 0n ||
			index > BigInt(groupCount(preparePattern(pattern, false).pattern))
		)
			return null;
		return regex.exec(source)?.[Number(index)] ?? null;
	}
	if (name === "REGEXP_EXTRACT_ALL") {
		const index = groupIndex(args[2], 1n);
		if (
			index < 0n ||
			index > BigInt(groupCount(preparePattern(pattern, true).pattern))
		)
			return null;
		regex.lastIndex = 0;
		return Array.from(
			source.matchAll(regex),
			(match) => match[Number(index)] ?? null,
		);
	}
	if (name === "REGEXP_COUNT") {
		regex.lastIndex = 0;
		let count = 0;
		for (const _match of source.matchAll(regex)) count++;
		return count;
	}
	if (name === "REGEXP_REPLACE") {
		const replacement = string(args[2]);
		regex.lastIndex = 0;
		let result = "";
		let end = 0;
		for (const match of source.matchAll(regex)) {
			const start = match.index!;
			result += source.slice(end, start) + replacement;
			end = start + match[0].length;
		}
		return result + source.slice(end);
	}
	throw new TableQueryError(`Unknown scalar function ${name}`);
}
