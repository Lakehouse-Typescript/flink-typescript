import {
	parseSelectQuery,
	TableQueryError,
	type SqlAggregateProjection,
	type SqlColumnProjection,
	type SqlToken,
	type SqlGroupingSourceResolver,
	type ParsedSelectQuery,
} from "./table-sql.js";
import type { SqlColumnTypes } from "./table-sql-number.js";

export interface SqlOrderExpression {
	readonly projection: SqlColumnProjection | SqlAggregateProjection;
	readonly references: readonly string[];
	readonly definition: string;
	/** Types of the ordered query's columns, bound once it is planned. */
	readonly numericTypes: SqlColumnTypes | undefined;
}

export interface SqlOrderSpec {
	readonly orderBy: readonly {
		readonly column: string | number | SqlOrderExpression;
		readonly descending: boolean;
		readonly nullsFirst: boolean;
	}[];
	readonly offset: number;
	readonly fetch?: number;
}

function tokenSql(token: SqlToken): string {
	if (token.kind === "quoted-identifier")
		return `"${token.value.replaceAll('"', '""')}"`;
	if (token.kind === "string") return `'${token.value.replaceAll("'", "''")}'`;
	return token.value;
}

/** Parses the ordering and row limit suffix of a query. */
export function parseOrderSuffix(
	tokens: readonly SqlToken[],
	query?: ParsedSelectQuery,
	groupingResolver?: SqlGroupingSourceResolver,
): SqlOrderSpec {
	let index = 0;
	const current = () => tokens[index];
	const fail = (message: string): never => {
		throw new TableQueryError(message, current()?.position);
	};
	const consume = (word: string): boolean => {
		const token = current();
		if (token?.kind !== "identifier" || token.value.toUpperCase() !== word)
			return false;
		index++;
		return true;
	};
	const symbol = (value: string): boolean => {
		if (current()?.kind !== "symbol" || current()?.value !== value)
			return false;
		index++;
		return true;
	};
	const expect = (word: string) => {
		if (!consume(word)) fail(`Expected ${word}`);
	};
	const integer = (): number => {
		const token = current();
		if (token?.kind !== "number" || !/^\d+$/u.test(token.value))
			return fail("Expected a nonnegative integer");
		const value = Number(token.value);
		if (!Number.isSafeInteger(value)) return fail("Row count is too large");
		index++;
		return value;
	};
	const orderColumn = (): string | number | SqlOrderExpression => {
		const start = index;
		let depth = 0;
		while (index < tokens.length) {
			const token = current()!;
			if (depth === 0) {
				if (token.kind === "symbol" && token.value === ",") break;
				if (
					index > start &&
					token.kind === "identifier" &&
					["ASC", "DESC", "NULLS", "OFFSET", "FETCH", "LIMIT"].includes(
						token.value.toUpperCase(),
					)
				)
					break;
			}
			if (token.kind === "symbol" && token.value === "(") depth++;
			if (token.kind === "symbol" && token.value === ")") {
				if (--depth < 0) return fail("Unexpected ) in ORDER BY");
			}
			index++;
		}
		if (depth) return fail("Unclosed ORDER BY expression");
		const part = tokens.slice(start, index);
		const first = part[0];
		const identifier = (token: SqlToken | undefined) =>
			token?.kind === "identifier" || token?.kind === "quoted-identifier";
		if (part.length === 1 && first?.kind === "number") {
			index = start;
			const position = integer();
			index = start + 1;
			if (!position) fail("ORDER BY positions start at 1");
			return position;
		}
		if (part.length === 1 && identifier(first)) return first!.value;
		if (
			part.length === 3 &&
			identifier(first) &&
			part[1]?.kind === "symbol" &&
			part[1]?.value === "." &&
			identifier(part[2])
		)
			return `${first!.value}.${part[2]!.value}`;
		if (!part.length) return fail("Expected an ORDER BY expression");
		const definition = part.map(tokenSql).join(" ");
		const parsed = parseSelectQuery(
			`SELECT ${definition} AS __order_expression FROM __order_input`,
			query,
			groupingResolver,
		);
		if (parsed.over)
			return fail("Project OVER expressions before ordering by them");
		if (parsed.rank || parsed.rankings || parsed.qualify)
			return fail(
				"Project OVER or ranking expressions before ordering by them",
			);
		const projection =
			parsed.projections === "*" ? undefined : parsed.projections[0];
		if (
			!projection ||
			parsed.projections === "*" ||
			parsed.projections.length !== 1
		)
			return fail("Expected one ORDER BY expression");
		return {
			projection,
			references: parsed.columnReferences.map(({ column }) => column),
			definition,
			numericTypes: parsed.numericTypes,
		};
	};
	const orderBy: SqlOrderSpec["orderBy"][number][] = [];
	if (consume("ORDER")) {
		expect("BY");
		do {
			const column = orderColumn();
			const descending = consume("DESC");
			if (!descending) consume("ASC");
			let nullsFirst = !descending;
			if (consume("NULLS")) {
				if (consume("FIRST")) nullsFirst = true;
				else if (consume("LAST")) nullsFirst = false;
				else fail("Expected FIRST or LAST");
			}
			orderBy.push({ column, descending, nullsFirst });
		} while (symbol(","));
	}
	let offset = 0;
	let fetch: number | undefined;
	const offsetFirst = consume("OFFSET");
	if (offsetFirst) {
		offset = integer();
		if (!consume("ROW")) consume("ROWS");
	}
	if (consume("FETCH")) {
		if (!consume("FIRST")) expect("NEXT");
		fetch = current()?.kind === "number" ? integer() : 1;
		if (!consume("ROW")) expect("ROWS");
		expect("ONLY");
	} else if (consume("LIMIT")) {
		fetch = integer();
		if (!offsetFirst && consume("OFFSET")) offset = integer();
	}
	if (index !== tokens.length) fail("Unexpected token in ordering");
	if (fetch !== undefined && !Number.isSafeInteger(offset + fetch))
		fail("Combined offset and fetch is too large");
	return { orderBy, offset, ...(fetch === undefined ? {} : { fetch }) };
}
