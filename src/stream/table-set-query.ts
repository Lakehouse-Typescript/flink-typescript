import {
	parseSelectQuery,
	parseSqlWithStatement,
	TableQueryError,
	tokenize,
	type ParsedSelectQuery,
	type SqlCommonTableExpression,
	type SqlGroupingSourceResolver,
	type SqlToken,
} from "./table-sql.js";
import type { TableSetOperation } from "./table-set.js";
import { parseOrderSuffix, type SqlOrderSpec } from "./table-order-query.js";

export type SqlSetExpression =
	| { readonly kind: "select"; readonly query: ParsedSelectQuery }
	| {
			readonly kind: "with";
			readonly definitions: readonly SqlCommonTableExpression[];
			readonly input: SqlSetExpression;
	  }
	| {
			readonly kind: "order";
			readonly input: SqlSetExpression;
			readonly spec: SqlOrderSpec;
	  }
	| {
			readonly kind: TableSetOperation;
			readonly all: boolean;
			readonly left: SqlSetExpression;
			readonly right: SqlSetExpression;
	  };

function keyword(token: SqlToken | undefined): string | undefined {
	return token?.kind === "identifier" ? token.value.toUpperCase() : undefined;
}

/** Parses set operators with INTERSECT binding more tightly than UNION and EXCEPT. */
export function parseSetExpression(
	statement: string,
	groupingResolver?: SqlGroupingSourceResolver,
): SqlSetExpression {
	const tokens = tokenize(statement);
	let end = tokens.length;
	if (tokens[end - 1]?.value === ";" && tokens[end - 1]?.kind === "symbol")
		end--;
	function parse(start: number, end: number, depth: number): SqlSetExpression {
		if (depth > 100)
			throw new TableQueryError("Set operations exceed 100 levels");
		if (start >= end)
			throw new TableQueryError("Expected a query in set operation");
		if (keyword(tokens[start]) === "WITH") {
			const offset = tokens[start]!.position;
			const finish = tokens[end]?.position ?? statement.length;
			const { definitions, bodyIndex } = parseSqlWithStatement(
				statement.slice(offset, finish),
			);
			return {
				kind: "with",
				definitions,
				get input() {
					return parse(start + bodyIndex, end, depth + 1);
				},
			};
		}
		let nesting = 0;
		let enclosing =
			tokens[start]?.value === "(" && tokens[start]?.kind === "symbol";
		let low = -1;
		let high = -1;
		let order = -1;
		for (let index = start; index < end; index++) {
			const token = tokens[index]!;
			if (token.kind === "symbol" && token.value === "(") nesting++;
			else if (token.kind === "symbol" && token.value === ")") {
				nesting--;
				if (nesting < 0)
					throw new TableQueryError("Unexpected )", token.position);
				if (nesting === 0 && index !== end - 1) enclosing = false;
			} else if (nesting === 0) {
				const word = keyword(token);
				if (word === "UNION" || word === "EXCEPT") low = index;
				else if (word === "INTERSECT") high = index;
				else if (
					order < 0 &&
					((word === "ORDER" && keyword(tokens[index + 1]) === "BY") ||
						((word === "OFFSET" || word === "LIMIT") &&
							tokens[index + 1]?.kind === "number") ||
						(word === "FETCH" &&
							["FIRST", "NEXT"].includes(keyword(tokens[index + 1]) ?? "")))
				)
					order = index;
			}
		}
		if (depth === 0 && !enclosing && low < 0 && high < 0 && order < 0)
			return {
				kind: "select",
				query: parseSelectQuery(statement, undefined, groupingResolver),
			};
		if (nesting !== 0) throw new TableQueryError("Unclosed query parentheses");
		if (enclosing) return parse(start + 1, end - 1, depth + 1);
		if (order >= 0) {
			if (order < Math.max(low, high))
				throw new TableQueryError(
					"ORDER BY and row limits must follow set operations",
					tokens[order]!.position,
				);
			const input = parse(start, order, depth + 1);
			return {
				kind: "order",
				input,
				spec: parseOrderSuffix(
					tokens.slice(order, end),
					input.kind === "select" ? input.query : undefined,
					groupingResolver,
				),
			};
		}
		const operator = low >= 0 ? low : high;
		if (operator < 0) {
			const finish = tokens[end]?.position ?? statement.length;
			return {
				kind: "select",
				query: parseSelectQuery(
					statement.slice(tokens[start]!.position, finish),
					undefined,
					groupingResolver,
				),
			};
		}
		const word = keyword(tokens[operator])!;
		const modifier = keyword(tokens[operator + 1]);
		const explicit = modifier === "ALL" || modifier === "DISTINCT";
		return {
			kind: word.toLowerCase() as TableSetOperation,
			all: modifier === "ALL",
			left: parse(start, operator, depth + 1),
			right: parse(operator + (explicit ? 2 : 1), end, depth + 1),
		};
	}
	if (end === 0) throw new TableQueryError("SQL query must not be empty");
	return parse(0, end, 0);
}
