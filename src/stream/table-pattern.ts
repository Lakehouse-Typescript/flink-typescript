import { TableQueryError } from "./table-query-error.js";

type CharacterTest = (character: string) => boolean;
type Pattern =
	| { readonly kind: "character"; readonly test: CharacterTest }
	| { readonly kind: "start" }
	| { readonly kind: "sequence"; readonly items: readonly Pattern[] }
	| { readonly kind: "alternative"; readonly items: readonly Pattern[] }
	| {
			readonly kind: "repeat";
			readonly item: Pattern;
			readonly min: number;
			readonly max: number;
	  };

interface Edge {
	readonly to: number;
	readonly test?: CharacterTest;
	readonly startOnly?: true;
}

const maxPatternStates = 16_384;
const maxPatternLength = 65_536;
const maxPatternNesting = 100;
const similarSpecials = "[]()|^-+*_%?{}";
const anyCharacter: CharacterTest = () => true;
const lineTerminators = new Set(["\n", "\r", "\u0085", "\u2028", "\u2029"]);
const characterWithinLine: CharacterTest = (character) =>
	!lineTerminators.has(character);

function invalidPattern(): never {
	throw new TableQueryError("Invalid SQL pattern");
}

function character(test: CharacterTest): Pattern {
	return { kind: "character", test };
}

function literal(value: string): Pattern {
	return character((candidate) => candidate === value);
}

function repeat(item: Pattern, min: number, max: number): Pattern {
	return { kind: "repeat", item, min, max };
}

function escapeCharacter(value: unknown): string | undefined {
	if (value === undefined) return undefined;
	if (typeof value !== "string" || Array.from(value).length !== 1)
		throw new TableQueryError("SQL pattern escape must be one character");
	return value;
}

function likePattern(
	chars: readonly string[],
	escapeChar: string | undefined,
): Pattern {
	const items: Pattern[] = [];
	for (let index = 0; index < chars.length; index++) {
		const char = chars[index]!;
		if (char === escapeChar) {
			const next = chars[++index];
			if (next === undefined || ![escapeChar, "%", "_"].includes(next))
				invalidPattern();
			items.push(literal(next));
		} else if (char === "%")
			items.push(repeat(character(anyCharacter), 0, Infinity));
		else if (char === "_") items.push(character(characterWithinLine));
		else items.push(literal(char));
	}
	return { kind: "sequence", items };
}

const classes: Readonly<Record<string, CharacterTest>> = {
	ALPHA: (c) => /^[A-Za-z]$/u.test(c),
	UPPER: (c) => /^[A-Z]$/u.test(c),
	LOWER: (c) => /^[a-z]$/u.test(c),
	DIGIT: (c) => /^[0-9]$/u.test(c),
	ALNUM: (c) => /^[A-Za-z0-9]$/u.test(c),
	SPACE: (c) => c === " ",
	WHITESPACE: (c) => /^[ \t\n\v\f\r]$/u.test(c),
};

function similarPattern(
	chars: readonly string[],
	escapeChar: string | undefined,
): Pattern {
	let index = 0;
	let depth = 0;
	const peek = () => chars[index];
	const take = () => chars[index++];
	function escaped(): string {
		const next = take();
		if (
			next === undefined ||
			(next !== escapeChar && !similarSpecials.includes(next))
		)
			return invalidPattern();
		return next;
	}
	function enumeration(): Pattern {
		const negate = peek() === "^";
		if (negate) take();
		const tests: CharacterTest[] = [];
		function classItem(): { test: CharacterTest; value?: string } {
			const char = take();
			if (char === undefined) return invalidPattern();
			if (char === escapeChar) {
				const value = escaped();
				return { test: (c) => c === value, value };
			}
			if (char === "[" && peek() === ":") {
				take();
				let name = "";
				while (peek() !== ":" && peek() !== undefined) name += take();
				if (take() !== ":" || take() !== "]") return invalidPattern();
				const test = classes[name.toUpperCase()];
				if (
					!test ||
					(name !== name.toUpperCase() && name !== name.toLowerCase())
				)
					return invalidPattern();
				return { test };
			}
			if (similarSpecials.includes(char) && char !== "-" && char !== "^")
				return invalidPattern();
			return { test: (c) => c === char, value: char };
		}
		while (peek() !== "]") {
			if (peek() === undefined) return invalidPattern();
			const first = classItem();
			if (peek() === "-" && chars[index + 1] !== "]") {
				take();
				const last = classItem();
				if (first.value === undefined || last.value === undefined)
					return invalidPattern();
				const low = first.value.codePointAt(0)!;
				const high = last.value.codePointAt(0)!;
				if (low > high) return invalidPattern();
				tests.push(
					(c) => c.codePointAt(0)! >= low && c.codePointAt(0)! <= high,
				);
			} else tests.push(first.test);
		}
		take();
		if (!tests.length) return invalidPattern();
		return character((c) => tests.some((test) => test(c)) !== negate);
	}
	function atom(): Pattern {
		const char = take();
		if (char === undefined) return invalidPattern();
		if (char === escapeChar) return literal(escaped());
		if (char === "%") return repeat(character(anyCharacter), 0, Infinity);
		if (char === "_") return character(characterWithinLine);
		if (char === ".") return character(characterWithinLine);
		if (char === "^") return { kind: "start" };
		if (char === "[") return enumeration();
		if (char === "(") {
			if (++depth > maxPatternNesting) return invalidPattern();
			const group = alternatives();
			if (take() !== ")") return invalidPattern();
			depth--;
			return group;
		}
		if (["*", "+", "?", "{", "}", "]", ")"].includes(char))
			return invalidPattern();
		return literal(char);
	}
	function count(): number {
		let text = "";
		while (peek() !== undefined && /^[0-9]$/u.test(peek()!)) text += take();
		if (!text) return invalidPattern();
		const value = Number(text);
		if (!Number.isSafeInteger(value)) return invalidPattern();
		return value;
	}
	function quantified(): Pattern {
		const item = atom();
		const quantifier = peek();
		if (quantifier === "*" || quantifier === "+" || quantifier === "?") {
			take();
			return repeat(
				item,
				quantifier === "+" ? 1 : 0,
				quantifier === "?" ? 1 : Infinity,
			);
		}
		if (quantifier !== "{") return item;
		take();
		const min = count();
		let max = min;
		if (peek() === ",") {
			take();
			max = peek() === "}" ? Infinity : count();
		}
		if (take() !== "}" || max < min) return invalidPattern();
		return repeat(item, min, max);
	}
	function alternatives(): Pattern {
		const choices: Pattern[] = [];
		let more = true;
		while (more) {
			const items: Pattern[] = [];
			while (peek() !== undefined && peek() !== ")" && peek() !== "|")
				items.push(quantified());
			choices.push({ kind: "sequence", items });
			more = peek() === "|";
			if (more) take();
		}
		return { kind: "alternative", items: choices };
	}
	const result = alternatives();
	if (index !== chars.length) return invalidPattern();
	return result;
}

/** Compile to a finite-state matcher so nested repetitions cannot backtrack. */
function compile(pattern: Pattern): (value: string) => boolean {
	const states: Edge[][] = [];
	function state(): number {
		if (states.length >= maxPatternStates)
			throw new TableQueryError("SQL pattern is too complex");
		states.push([]);
		return states.length - 1;
	}
	function edge(from: number, to: number, test?: CharacterTest): void {
		states[from]!.push(test ? { to, test } : { to });
	}
	function build(part: Pattern, from: number, to: number): void {
		if (part.kind === "character") {
			edge(from, to, part.test);
		} else if (part.kind === "start") {
			states[from]!.push({ to, startOnly: true });
		} else if (part.kind === "alternative") {
			for (const item of part.items) {
				const start = state();
				const end = state();
				edge(from, start);
				build(item, start, end);
				edge(end, to);
			}
		} else if (part.kind === "sequence") {
			let current = from;
			for (const [index, item] of part.items.entries()) {
				const next = index === part.items.length - 1 ? to : state();
				build(item, current, next);
				current = next;
			}
			if (!part.items.length) edge(from, to);
		} else {
			let current = from;
			for (let i = 0; i < part.min; i++) {
				const next = state();
				build(part.item, current, next);
				current = next;
			}
			if (part.max === Infinity) {
				edge(current, to);
				const loop = state();
				build(part.item, current, loop);
				edge(loop, current);
			} else {
				for (let i = part.min; i < part.max; i++) {
					edge(current, to);
					const next = state();
					build(part.item, current, next);
					current = next;
				}
				edge(current, to);
			}
		}
	}
	const start = state();
	const end = state();
	build(pattern, start, end);
	function closure(initial: Iterable<number>, atStart: boolean): Set<number> {
		const result = new Set(initial);
		for (const current of result)
			for (const transition of states[current]!)
				if (!transition.test && (!transition.startOnly || atStart))
					result.add(transition.to);
		return result;
	}
	return (value) => {
		let active = closure([start], true);
		for (const char of value) {
			const next = new Set<number>();
			for (const current of active)
				for (const transition of states[current]!)
					if (transition.test?.(char)) next.add(transition.to);
			if (!next.size) return false;
			active = closure(next, false);
		}
		return active.has(end);
	};
}

/** Cache the most recent pattern for repeated rows while allowing dynamic patterns. */
export function sqlPatternMatcher(
	kind: "like" | "similar",
): (value: unknown, pattern: unknown, escapeValue?: unknown) => boolean | null {
	let cached:
		| {
				pattern: string;
				escape: string | undefined;
				match: (value: string) => boolean;
		  }
		| undefined;
	return (value, pattern, escapeValue) => {
		if (value == null || pattern == null || escapeValue === null) return null;
		if (typeof value !== "string" || typeof pattern !== "string")
			throw new TableQueryError("SQL pattern comparisons require strings");
		const escapeChar = escapeCharacter(escapeValue);
		if (!cached || cached.pattern !== pattern || cached.escape !== escapeChar) {
			if (pattern.length > maxPatternLength)
				throw new TableQueryError("SQL pattern is too complex");
			const chars = Array.from(pattern);
			const parsed =
				kind === "like"
					? likePattern(chars, escapeChar)
					: similarPattern(chars, escapeChar);
			cached = { pattern, escape: escapeChar, match: compile(parsed) };
		}
		return cached.match(value);
	};
}
