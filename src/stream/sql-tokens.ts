import { TableQueryError } from "./table-query-error.js";

export interface SqlToken {
	readonly value: string;
	readonly kind:
		| "identifier"
		| "quoted-identifier"
		| "string"
		| "number"
		| "operator"
		| "symbol";
	readonly position: number;
}

export function isSqlIntegerLiteral(tokens: readonly SqlToken[]): boolean {
	while (
		tokens.length >= 3 &&
		tokens[0]!.kind === "symbol" &&
		tokens[0]!.value === "(" &&
		tokens[tokens.length - 1]!.kind === "symbol" &&
		tokens[tokens.length - 1]!.value === ")"
	) {
		let depth = 0;
		let wrapsExpression = true;
		for (let index = 0; index < tokens.length; index++) {
			if (tokens[index]!.kind === "symbol" && tokens[index]!.value === "(")
				depth++;
			else if (
				tokens[index]!.kind === "symbol" &&
				tokens[index]!.value === ")"
			) {
				depth--;
				if (depth === 0 && index < tokens.length - 1) {
					wrapsExpression = false;
					break;
				}
			}
		}
		if (!wrapsExpression) break;
		tokens = tokens.slice(1, -1);
	}
	if (
		tokens.length === 1 &&
		tokens[0]!.kind === "number" &&
		/^\d+$/u.test(tokens[0]!.value)
	)
		return true;
	return (
		tokens.length === 2 &&
		tokens[0]!.kind === "operator" &&
		["+", "-"].includes(tokens[0]!.value) &&
		tokens[1]!.kind === "number" &&
		/^\d+$/u.test(tokens[1]!.value)
	);
}

export function tokenize(statement: string): SqlToken[] {
	const pattern =
		/\s+|--[^\r\n]*(?:\r?\n|$)|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`|<=|>=|<>|!=|\|\||(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|[[\]()+\-/,.*=<>;%:]|[A-Za-z_][A-Za-z0-9_$]*/gy;
	const tokens: SqlToken[] = [];
	let position = 0;
	while (position < statement.length) {
		pattern.lastIndex = position;
		const matched = pattern.exec(statement);
		if (!matched) {
			throw new TableQueryError("Unsupported SQL token", position);
		}
		const value = matched[0];
		const tokenPosition = position;
		position = pattern.lastIndex;
		if (
			/^\s+$/u.test(value) ||
			value.startsWith("--") ||
			value.startsWith("/*")
		) {
			continue;
		}
		const first = value[0];
		const kind: SqlToken["kind"] =
			first === "'"
				? "string"
				: first === '"' || first === "`"
					? "quoted-identifier"
					: /^(?:\d|\.\d)/u.test(value)
						? "number"
						: [
									"<=",
									">=",
									"<>",
									"!=",
									"=",
									"<",
									">",
									"+",
									"-",
									"/",
									"%",
									"||",
								].includes(value)
							? "operator"
							: ["(", ")", "[", "]", ",", ".", "*", ";", ":"].includes(value)
								? "symbol"
								: "identifier";
		tokens.push({
			value:
				kind === "string"
					? value.slice(1, -1).replaceAll("''", "'")
					: kind === "quoted-identifier" && first === '"'
						? value.slice(1, -1).replaceAll('""', '"')
						: kind === "quoted-identifier"
							? value.slice(1, -1).replaceAll("``", "`")
							: value,
			kind,
			position: tokenPosition,
		});
	}
	return tokens;
}
