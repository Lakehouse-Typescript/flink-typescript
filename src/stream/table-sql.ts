export interface SqlColumnProjection {
	readonly column: string;
	readonly alias: string;
	readonly star?: true;
}

export type SqlAggregateFunction = "count" | "sum" | "avg" | "min" | "max";

export interface SqlAggregateProjection {
	readonly aggregate: SqlAggregateFunction;
	readonly column?: string;
	readonly columns?: readonly string[];
	readonly distinct?: boolean;
	readonly alias: string;
}

export interface SqlColumnReference {
	readonly column: string;
	readonly position: number;
}

export interface ParsedSqlJoin {
	readonly kind: "inner" | "left" | "right" | "full";
	readonly viewName: string;
	readonly leftAlias: string;
	readonly rightAlias: string;
	readonly leftKeys: readonly string[];
	readonly rightKeys: readonly string[];
	readonly condition?: (row: Readonly<Record<string, unknown>>) => boolean;
}

export interface ParsedSqlWindow {
	readonly kind: "tumble" | "hop" | "cumulate" | "session";
	readonly timeColumn: string;
	readonly sizeMs: number;
	readonly stepMs: number;
	readonly offsetMs: number;
	readonly partitionBy: readonly string[];
}

export interface SqlRankExpression {
	readonly partitionBy: readonly string[];
	readonly orderBy: readonly {
		readonly column: string;
		readonly descending: boolean;
		readonly nullsFirst: boolean;
	}[];
}

export interface ParsedSqlRank extends SqlRankExpression {
	readonly limit: number;
	readonly projectionIndex?: number;
}

export interface ParsedSelectQuery {
	readonly distinct?: boolean;
	readonly viewName: string;
	readonly viewAlias: string;
	readonly join?: ParsedSqlJoin;
	/** Joins after the first one. Their left keys are qualified. */
	readonly additionalJoins?: readonly ParsedSqlJoin[];
	readonly window?: ParsedSqlWindow;
	readonly rank?: ParsedSqlRank;
	readonly projections:
		| readonly (SqlColumnProjection | SqlAggregateProjection)[]
		| "*";
	readonly groupBy?: readonly string[];
	readonly having?: {
		readonly predicate: (row: Readonly<Record<string, unknown>>) => boolean;
		readonly aggregates: readonly SqlAggregateProjection[];
	};
	readonly predicate?: (row: Readonly<Record<string, unknown>>) => boolean;
	/** Every column named in the projection or `WHERE` clause. */
	readonly columnReferences: readonly SqlColumnReference[];
}

/**
 * A SQL query that cannot run. `sqlQuery()` throws it for an empty or
 * invalid query, an unknown view, or an unknown column. The job fails with
 * it when a `WHERE` clause does not evaluate to a boolean for a row, or
 * compares two values that are not both numbers, both strings, or both
 * booleans. That holds for `=` and `<>` as well as for ordering.
 */
/** Records an output column name, failing when the query already has it. */
function claimOutputColumn(
	aliases: Set<string>,
	alias: string,
	position: number,
): void {
	if (aliases.has(alias)) {
		throw new TableQueryError(`Duplicate output column ${alias}`, position);
	}
	aliases.add(alias);
}

export class TableQueryError extends Error {
	/** Create the error; the message ends with ` at position <n>` when `position` is given. */
	constructor(
		message: string,
		/**
		 * Character offset in the query, from 0, where the problem was found,
		 * when known. The message ends with it.
		 */
		readonly position?: number,
	) {
		super(
			position === undefined ? message : `${message} at position ${position}`,
		);
		this.name = "TableQueryError";
	}
}

interface SqlToken {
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

type SqlValue = unknown;
type SqlBoolean = boolean | null;
type SqlExpression = (row: Readonly<Record<string, unknown>>) => SqlValue;
type SqlPredicateExpression = (
	row: Readonly<Record<string, unknown>>,
) => SqlBoolean;

/** How deeply a WHERE clause may nest parentheses and NOT. */
const MAX_SQL_NESTING = 100;
const SQL_NESTING_ERROR = `WHERE nests parentheses and NOT deeper than ${MAX_SQL_NESTING} levels`;

/** Folds the results of a chain of conditions joined by one operator. */
function combineConditions(
	operands: readonly SqlPredicateExpression[],
	combine: (left: boolean | null, right: boolean | null) => boolean | null,
): SqlPredicateExpression {
	if (operands.length === 1) return operands[0]!;
	return (row) => {
		let value = operands[0]!(row);
		for (let index = 1; index < operands.length; index += 1) {
			value = combine(value, operands[index]!(row));
		}
		return value;
	};
}

export function parseSelectQuery(statement: string): ParsedSelectQuery {
	if (!statement.trim()) {
		throw new TableQueryError("SQL query must not be empty");
	}
	const tokens = tokenize(statement);
	const columnReferences: SqlColumnReference[] = [];
	const ranks: {
		expression: SqlRankExpression;
		index: number;
		alias: string;
	}[] = [];
	let index = 0;
	const current = (): SqlToken | undefined => tokens[index];
	const fail = (message: string): never => {
		throw new TableQueryError(message, current()?.position ?? statement.length);
	};
	const consumeKeyword = (keyword: string): boolean => {
		const token = current();
		if (token?.kind !== "identifier" || token.value.toUpperCase() !== keyword) {
			return false;
		}
		index += 1;
		return true;
	};
	const consumeSymbol = (symbol: string): boolean => {
		if (current()?.kind !== "symbol" || current()?.value !== symbol)
			return false;
		index += 1;
		return true;
	};
	const expectKeyword = (keyword: string): void => {
		if (!consumeKeyword(keyword)) fail(`Expected ${keyword}`);
	};
	const parseIdentifier = (): string => {
		const token = current();
		if (token?.kind !== "identifier" && token?.kind !== "quoted-identifier") {
			return fail("Expected an identifier");
		}
		index += 1;
		return token.value;
	};

	expectKeyword("SELECT");
	const distinct = consumeKeyword("DISTINCT");
	if (!distinct) consumeKeyword("ALL");
	const cursor: SqlCursor = {
		current,
		peek: (offset) => tokens[index + offset],
		take: () => tokens[index++],
		consumeKeyword,
		consumeSymbol,
		parseIdentifier,
		fail,
		end: statement.length,
		columnReferences,
		ranks,
		mark: () => index,
		tokensSince: (start) => tokens.slice(start, index),
	};
	const projections = parseProjections(cursor);

	expectKeyword("FROM");
	const { viewName, viewAlias, join, additionalJoins, window } =
		parseFrom(cursor);
	let predicate: ParsedSelectQuery["predicate"];
	if (consumeKeyword("WHERE")) {
		const expression = parseCondition(cursor, (token) => {
			const column = finishColumnName(cursor, token.value);
			columnReferences.push({ column, position: token.position });
			return (row) => readSqlColumn(row, column);
		});
		predicate = (row) => expression(row) === true;
	}
	const groupBy = parseGrouping(cursor);
	const having = parseHaving(cursor, groupBy ?? []);
	const rank = parseQualify(cursor);
	if (ranks.length && !rank) fail("ROW_NUMBER requires QUALIFY");
	if (projections !== "*" && projections.some((item) => "star" in item)) {
		if (!rank || rank.projectionIndex === undefined || projections.length !== 2)
			fail("A mixed * projection requires ROW_NUMBER and QUALIFY");
	}
	validateGrouping(projections, groupBy, fail, Boolean(having));
	consumeSymbol(";");
	if (index !== tokens.length) fail("Unexpected token");

	return {
		...(distinct && { distinct }),
		viewName,
		viewAlias,
		...(join && { join }),
		...(additionalJoins && { additionalJoins }),
		...(window && { window }),
		...(rank && { rank }),
		projections,
		...(groupBy && { groupBy }),
		...(having && { having }),
		...(predicate && { predicate }),
		columnReferences,
	};
}

function parseCondition(
	cursor: SqlCursor,
	resolveColumn: (token: SqlToken) => SqlExpression,
): SqlPredicateExpression {
	const { current, consumeKeyword, consumeSymbol, fail } = cursor;
	let nesting = 0;
	const enterNesting = (): void => {
		if (++nesting > MAX_SQL_NESTING) fail(SQL_NESTING_ERROR);
	};
	// A chain of OR or AND conditions is evaluated in a loop rather than as
	// nested closures, so its length is not limited by the call stack.
	function parseOrExpression(): SqlPredicateExpression {
		const operands = [parseAndExpression()];
		while (consumeKeyword("OR")) operands.push(parseAndExpression());
		return combineConditions(operands, sqlOr);
	}

	function parseAndExpression(): SqlPredicateExpression {
		const operands = [parseNotExpression()];
		while (consumeKeyword("AND")) operands.push(parseNotExpression());
		return combineConditions(operands, sqlAnd);
	}

	function parseNotExpression(): SqlPredicateExpression {
		if (consumeKeyword("NOT")) {
			enterNesting();
			const expression = parseNotExpression();
			nesting -= 1;
			return (row) => {
				const value = expression(row);
				return value === null ? null : !value;
			};
		}
		if (consumeSymbol("(")) {
			enterNesting();
			const expression = parseOrExpression();
			if (!consumeSymbol(")")) fail("Expected )");
			nesting -= 1;
			return expression;
		}

		const left = parseValueExpression();
		if (consumeKeyword("IS")) {
			const negate = consumeKeyword("NOT");
			if (!consumeKeyword("NULL")) fail("Expected NULL after IS");
			return (row) => (left(row) == null) !== negate;
		}
		const operator = current();
		if (operator?.kind === "operator") {
			cursor.take();
			const right = parseValueExpression();
			return (row) => compareValues(operator.value, left(row), right(row));
		}
		return (row) => toSqlBoolean(left(row));
	}

	function parseValueExpression(): SqlExpression {
		const token = cursor.take();
		if (!token) return fail("Expected a value");
		if (token.kind === "string") {
			return () => token.value;
		}
		if (token.kind === "number") {
			return /^[-+]?\d+$/u.test(token.value)
				? () => BigInt(token.value)
				: () => Number(token.value);
		}
		if (token.kind === "identifier") {
			const keyword = token.value.toUpperCase();
			if (keyword === "NULL") return () => null;
			if (keyword === "TRUE") return () => true;
			if (keyword === "FALSE") return () => false;
		}
		if (token.kind === "identifier" || token.kind === "quoted-identifier") {
			return resolveColumn(token);
		}
		return fail("Expected a column or literal");
	}
	return parseOrExpression();
}

interface SqlCursor {
	readonly current: () => SqlToken | undefined;
	readonly peek: (offset: number) => SqlToken | undefined;
	readonly take: () => SqlToken | undefined;
	readonly consumeKeyword: (keyword: string) => boolean;
	readonly consumeSymbol: (symbol: string) => boolean;
	readonly parseIdentifier: () => string;
	readonly fail: (message: string) => never;
	readonly end: number;
	readonly columnReferences: SqlColumnReference[];
	readonly ranks: {
		expression: SqlRankExpression;
		index: number;
		alias: string;
	}[];
	readonly mark: () => number;
	readonly tokensSince: (start: number) => readonly SqlToken[];
}

/** Reads the optional qualifier following an identifier. */
function finishColumnName(cursor: SqlCursor, first: string): string {
	return cursor.consumeSymbol(".")
		? `${first}.${cursor.parseIdentifier()}`
		: first;
}

function parseWindowFrom(
	cursor: SqlCursor,
	kind: ParsedSqlWindow["kind"],
): Pick<ParsedSelectQuery, "viewName" | "viewAlias" | "window"> {
	cursor.take();
	if (!cursor.consumeSymbol("(")) cursor.fail("Expected (");
	if (isNamedWindowArgument(cursor)) return parseNamedWindow(cursor, kind);
	const { viewName, partitionBy } = parseWindowInput(cursor, kind);
	if (!cursor.consumeSymbol(",")) cursor.fail("Expected ,");
	const timeColumn = parseWindowDescriptor(cursor);
	if (!cursor.consumeSymbol(",")) cursor.fail("Expected ,");
	const first = parseWindowInterval(cursor);
	let sizeMs = first;
	if (kind === "hop" || kind === "cumulate") {
		if (!cursor.consumeSymbol(",")) cursor.fail("Expected window size");
		sizeMs = parseWindowInterval(cursor);
	}
	let offsetMs = 0;
	if (kind !== "session" && cursor.consumeSymbol(","))
		offsetMs = parseWindowInterval(cursor);
	if (!cursor.consumeSymbol(")")) cursor.fail("Expected )");
	return windowFromArguments(
		kind,
		viewName,
		partitionBy,
		timeColumn,
		first,
		sizeMs,
		offsetMs,
		cursor,
	);
}

function parseWindowInput(
	cursor: SqlCursor,
	kind: ParsedSqlWindow["kind"],
): { viewName: string; partitionBy: string[] } {
	if (!cursor.consumeKeyword("TABLE")) cursor.fail("Expected TABLE");
	const viewName = cursor.parseIdentifier();
	const partitionBy: string[] = [];
	if (kind === "session" && cursor.consumeKeyword("PARTITION")) {
		if (!cursor.consumeKeyword("BY")) cursor.fail("Expected BY");
		const parenthesized = cursor.consumeSymbol("(");
		while (true) {
			partitionBy.push(cursor.parseIdentifier());
			if (parenthesized) {
				if (!cursor.consumeSymbol(",")) break;
			} else {
				if (
					cursor.current()?.value !== "," ||
					cursor.peek(1)?.value.toUpperCase() === "DESCRIPTOR" ||
					isNamedWindowArgument(cursor, 1)
				)
					break;
				cursor.take();
			}
		}
		if (parenthesized && !cursor.consumeSymbol(")")) cursor.fail("Expected )");
	}
	return { viewName, partitionBy };
}

function parseWindowDescriptor(cursor: SqlCursor): string {
	if (!cursor.consumeKeyword("DESCRIPTOR") || !cursor.consumeSymbol("("))
		cursor.fail("Expected DESCRIPTOR(");
	const timeColumn = cursor.parseIdentifier();
	if (!cursor.consumeSymbol(")")) cursor.fail("Expected )");
	return timeColumn;
}

function windowFromArguments(
	kind: ParsedSqlWindow["kind"],
	viewName: string,
	partitionBy: string[],
	timeColumn: string,
	stepMs: number,
	sizeMs: number,
	offsetMs: number,
	cursor: SqlCursor,
): Pick<ParsedSelectQuery, "viewName" | "viewAlias" | "window"> {
	if (
		stepMs <= 0 ||
		sizeMs <= 0 ||
		(kind === "cumulate" && sizeMs % stepMs !== 0)
	)
		cursor.fail("Invalid window size or step");
	return {
		viewName,
		viewAlias: viewName,
		window: { kind, timeColumn, sizeMs, stepMs, offsetMs, partitionBy },
	};
}

function isNamedWindowArgument(cursor: SqlCursor, offset = 0): boolean {
	const kind = cursor.peek(offset)?.kind;
	return (
		(kind === "identifier" || kind === "quoted-identifier") &&
		cursor.peek(offset + 1)?.value === "=" &&
		cursor.peek(offset + 2)?.value === ">"
	);
}

function parseNamedWindow(
	cursor: SqlCursor,
	kind: ParsedSqlWindow["kind"],
): Pick<ParsedSelectQuery, "viewName" | "viewAlias" | "window"> {
	const allowed = new Set([
		"DATA",
		"TIMECOL",
		...(kind === "session"
			? ["GAP"]
			: kind === "tumble"
				? ["SIZE", "OFFSET"]
				: [kind === "hop" ? "SLIDE" : "STEP", "SIZE", "OFFSET"]),
	]);
	const seen = new Set<string>();
	let input: ReturnType<typeof parseWindowInput> | undefined;
	let timeColumn: string | undefined;
	const intervals = new Map<string, number>();
	do {
		if (!isNamedWindowArgument(cursor))
			cursor.fail("Expected named window argument");
		const name = cursor.take()!.value.toUpperCase();
		cursor.take();
		cursor.take();
		if (seen.size === 0 && name !== "DATA")
			cursor.fail("DATA must be the first window argument");
		if (!allowed.has(name) || seen.has(name))
			cursor.fail(`Invalid window argument ${name}`);
		seen.add(name);
		if (name === "DATA") input = parseWindowInput(cursor, kind);
		else if (name === "TIMECOL") timeColumn = parseWindowDescriptor(cursor);
		else intervals.set(name, parseWindowInterval(cursor));
	} while (cursor.consumeSymbol(","));
	if (!cursor.consumeSymbol(")")) cursor.fail("Expected )");
	const size = intervals.get(kind === "session" ? "GAP" : "SIZE");
	const step =
		kind === "hop"
			? intervals.get("SLIDE")
			: kind === "cumulate"
				? intervals.get("STEP")
				: size;
	if (
		!input ||
		timeColumn === undefined ||
		size === undefined ||
		step === undefined
	)
		return cursor.fail("Missing required window argument");
	return windowFromArguments(
		kind,
		input.viewName,
		input.partitionBy,
		timeColumn,
		step,
		size,
		intervals.get("OFFSET") ?? 0,
		cursor,
	);
}

function parseWindowInterval(cursor: SqlCursor): number {
	if (!cursor.consumeKeyword("INTERVAL"))
		return cursor.fail("Expected INTERVAL");
	const amount = cursor.take();
	if (amount?.kind !== "string" || !/^[+-]?\d+$/u.test(amount.value))
		return cursor.fail("Expected an integer interval");
	const unit = cursor.take();
	const units: Record<string, number> = {
		MILLISECOND: 1,
		SECOND: 1000,
		MINUTE: 60_000,
		HOUR: 3_600_000,
		DAY: 86_400_000,
	};
	const multiplier =
		unit?.kind === "identifier"
			? units[unit.value.toUpperCase().replace(/S$/u, "")]
			: undefined;
	const value = Number(amount.value) * (multiplier ?? Number.NaN);
	if (!Number.isSafeInteger(value))
		return cursor.fail("Invalid interval unit or size");
	return value;
}

function parseFrom(
	cursor: SqlCursor,
): Pick<
	ParsedSelectQuery,
	"viewName" | "viewAlias" | "join" | "additionalJoins" | "window"
> {
	const token = cursor.current();
	if (token?.kind === "identifier" && cursor.peek(1)?.value === "(") {
		const kind = token.value.toLowerCase();
		if (
			kind === "tumble" ||
			kind === "hop" ||
			kind === "cumulate" ||
			kind === "session"
		)
			return parseWindowFrom(cursor, kind);
	}
	const viewName = cursor.parseIdentifier();
	const viewAlias = parseTableAlias(cursor) ?? viewName;
	const aliases = [viewAlias];
	const joins: ParsedSqlJoin[] = [];
	while (true) {
		const kind = parseJoinKind(cursor);
		if (kind === undefined) break;
		const rightView = cursor.parseIdentifier();
		const rightAlias = parseTableAlias(cursor) ?? rightView;
		if ([...aliases, rightAlias].some((alias) => alias.includes(".")))
			cursor.fail("Join aliases cannot contain dots");
		if (aliases.includes(rightAlias))
			cursor.fail("Join aliases must be distinct");
		if (!cursor.consumeKeyword("ON")) cursor.fail("Expected ON");
		const keys = parseJoinConditions(
			cursor,
			aliases,
			rightAlias,
			joins.length > 0,
		);
		joins.push({
			kind,
			viewName: rightView,
			leftAlias: viewAlias,
			rightAlias,
			...keys,
		});
		aliases.push(rightAlias);
	}
	return {
		viewName,
		viewAlias,
		...(joins[0] && { join: joins[0] }),
		...(joins.length > 1 && { additionalJoins: joins.slice(1) }),
	};
}

function parseJoinKind(cursor: SqlCursor): ParsedSqlJoin["kind"] | undefined {
	let kind: ParsedSqlJoin["kind"];
	if (cursor.consumeKeyword("LEFT")) kind = "left";
	else if (cursor.consumeKeyword("RIGHT")) kind = "right";
	else if (cursor.consumeKeyword("FULL")) kind = "full";
	else if (cursor.consumeKeyword("INNER")) kind = "inner";
	else if (cursor.consumeKeyword("JOIN")) return "inner";
	else return undefined;
	if (kind !== "inner") cursor.consumeKeyword("OUTER");
	if (!cursor.consumeKeyword("JOIN")) cursor.fail("Expected JOIN");
	return kind;
}

function parseTableAlias(cursor: SqlCursor): string | undefined {
	if (cursor.consumeKeyword("AS")) return cursor.parseIdentifier();
	const token = cursor.current();
	if (
		token?.kind === "quoted-identifier" ||
		(token?.kind === "identifier" &&
			![
				"INNER",
				"LEFT",
				"RIGHT",
				"FULL",
				"JOIN",
				"ON",
				"WHERE",
				"GROUP",
				"HAVING",
				"QUALIFY",
			].includes(token.value.toUpperCase()))
	) {
		return cursor.parseIdentifier();
	}
	return undefined;
}

interface JoinKeys {
	readonly leftKeys: string[];
	readonly rightKeys: string[];
	readonly pure: boolean;
}

function parseJoinConditions(
	cursor: SqlCursor,
	leftAliases: readonly string[],
	rightAlias: string,
	qualifiedLeft: boolean,
): Pick<
	NonNullable<ParsedSelectQuery["join"]>,
	"leftKeys" | "rightKeys" | "condition"
> {
	const start = cursor.mark();
	const expression = parseCondition(cursor, (token) => {
		const column = finishColumnName(cursor, token.value);
		if (
			!leftAliases.some((alias) => column.startsWith(`${alias}.`)) &&
			!column.startsWith(`${rightAlias}.`)
		)
			cursor.fail("JOIN columns must be qualified with a joined table alias");
		cursor.columnReferences.push({ column, position: token.position });
		return (row) => readSqlColumn(row, column);
	});
	const keys = extractJoinKeys(
		cursor.tokensSince(start),
		leftAliases,
		rightAlias,
		qualifiedLeft,
	);
	if (!keys.leftKeys.length)
		cursor.fail("JOIN requires a conjunctive equality between tables");
	return {
		leftKeys: keys.leftKeys,
		rightKeys: keys.rightKeys,
		...(keys.pure ? {} : { condition: (row) => expression(row) === true }),
	};
}

/** Extract only equalities guaranteed by the condition's conjunctions. */
function extractJoinKeys(
	tokens: readonly SqlToken[],
	leftAliases: readonly string[],
	rightAlias: string,
	qualifiedLeft: boolean,
): JoinKeys {
	let depth = 0;
	let enclosing = tokens[0]?.kind === "symbol" && tokens[0].value === "(";
	const ands: number[] = [];
	for (let index = 0; index < tokens.length; index += 1) {
		const token = tokens[index]!;
		if (token.kind === "symbol" && token.value === "(") depth += 1;
		else if (token.kind === "symbol" && token.value === ")") {
			depth -= 1;
			if (depth === 0 && index !== tokens.length - 1) enclosing = false;
		} else if (depth === 0 && token.kind === "identifier") {
			if (token.value.toUpperCase() === "OR")
				return { leftKeys: [], rightKeys: [], pure: false };
			if (token.value.toUpperCase() === "AND") ands.push(index);
		}
	}
	if (enclosing && depth === 0)
		return extractJoinKeys(
			tokens.slice(1, -1),
			leftAliases,
			rightAlias,
			qualifiedLeft,
		);
	if (ands.length) {
		const parts: JoinKeys[] = [];
		let start = 0;
		for (const end of [...ands, tokens.length]) {
			parts.push(
				extractJoinKeys(
					tokens.slice(start, end),
					leftAliases,
					rightAlias,
					qualifiedLeft,
				),
			);
			start = end + 1;
		}
		return {
			leftKeys: parts.flatMap((part) => part.leftKeys),
			rightKeys: parts.flatMap((part) => part.rightKeys),
			pure: parts.every((part) => part.pure),
		};
	}
	const identifier = (token: SqlToken | undefined) =>
		token?.kind === "identifier" || token?.kind === "quoted-identifier";
	if (
		tokens.length === 7 &&
		identifier(tokens[0]) &&
		tokens[1]?.value === "." &&
		identifier(tokens[2]) &&
		tokens[3]?.kind === "operator" &&
		tokens[3].value === "=" &&
		identifier(tokens[4]) &&
		tokens[5]?.value === "." &&
		identifier(tokens[6])
	) {
		const first = tokens[0]!.value;
		const second = tokens[4]!.value;
		if (leftAliases.includes(first) && second === rightAlias)
			return {
				leftKeys: [
					qualifiedLeft ? `${first}.${tokens[2]!.value}` : tokens[2]!.value,
				],
				rightKeys: [tokens[6]!.value],
				pure: true,
			};
		if (first === rightAlias && leftAliases.includes(second))
			return {
				leftKeys: [
					qualifiedLeft ? `${second}.${tokens[6]!.value}` : tokens[6]!.value,
				],
				rightKeys: [tokens[2]!.value],
				pure: true,
			};
	}
	return { leftKeys: [], rightKeys: [], pure: false };
}

function parseHaving(
	cursor: SqlCursor,
	groupBy: readonly string[],
): ParsedSelectQuery["having"] {
	if (!cursor.consumeKeyword("HAVING")) return undefined;
	const aggregates: SqlAggregateProjection[] = [];
	const used = new Set(groupBy);
	const expression = parseCondition(cursor, (token) => {
		if (token.kind === "identifier" && cursor.consumeSymbol("(")) {
			const call = parseAggregateCall(cursor, token.value);
			let projection = aggregates.find(
				(item) =>
					item.aggregate === call.aggregate &&
					item.column === call.column &&
					item.distinct === call.distinct &&
					JSON.stringify(item.columns) === JSON.stringify(call.columns),
			);
			if (!projection) {
				let alias = `__having_${aggregates.length}`;
				while (used.has(alias)) alias += "_";
				used.add(alias);
				projection = { ...call, alias };
				aggregates.push(projection);
			}
			const { alias } = projection;
			return (row) => readSqlColumn(row, alias);
		}
		const column = finishColumnName(cursor, token.value);
		cursor.columnReferences.push({ column, position: token.position });
		if (!groupBy.includes(column)) {
			throw new TableQueryError(
				`Column ${column} must appear in GROUP BY`,
				token.position,
			);
		}
		return (row) => readSqlColumn(row, column);
	});
	return { predicate: (row) => expression(row) === true, aggregates };
}

function parseAggregateCall(
	cursor: SqlCursor,
	name: string,
): Omit<SqlAggregateProjection, "alias"> {
	const aggregate = name.toLowerCase();
	if (!isAggregateFunction(aggregate))
		return cursor.fail(`Unknown aggregate ${name}`);
	const distinct = cursor.consumeKeyword("DISTINCT");
	const all = !distinct && cursor.consumeKeyword("ALL");
	let column: string | undefined;
	let columns: string[] | undefined;
	if (cursor.consumeSymbol("*")) {
		if (aggregate !== "count" || distinct || all)
			cursor.fail("Only COUNT(*) accepts *");
	} else {
		const readColumn = () => {
			const position = cursor.current()?.position ?? cursor.end;
			const name = finishColumnName(cursor, cursor.parseIdentifier());
			cursor.columnReferences.push({ column: name, position });
			return name;
		};
		column = readColumn();
		if (distinct && aggregate === "count" && cursor.consumeSymbol(",")) {
			columns = [column];
			do columns.push(readColumn());
			while (cursor.consumeSymbol(","));
			column = undefined;
		}
	}
	if (!cursor.consumeSymbol(")")) cursor.fail("Expected )");
	return {
		aggregate,
		...(column !== undefined && { column }),
		...(columns && { columns }),
		...(distinct && { distinct }),
	};
}

function parseRankExpression(cursor: SqlCursor): SqlRankExpression {
	const expect = (keyword: string) => {
		if (!cursor.consumeKeyword(keyword)) cursor.fail(`Expected ${keyword}`);
	};
	const symbol = (value: string) => {
		if (!cursor.consumeSymbol(value)) cursor.fail(`Expected ${value}`);
	};
	const column = () => {
		const position = cursor.current()?.position ?? cursor.end;
		const name = finishColumnName(cursor, cursor.parseIdentifier());
		cursor.columnReferences.push({ column: name, position });
		return name;
	};
	symbol("(");
	symbol(")");
	expect("OVER");
	symbol("(");
	const partitionBy: string[] = [];
	if (cursor.consumeKeyword("PARTITION")) {
		expect("BY");
		do partitionBy.push(column());
		while (cursor.consumeSymbol(","));
	}
	expect("ORDER");
	expect("BY");
	const orderBy: SqlRankExpression["orderBy"][number][] = [];
	do {
		const name = column();
		const descending = cursor.consumeKeyword("DESC");
		if (!descending) cursor.consumeKeyword("ASC");
		let nullsFirst = descending;
		if (cursor.consumeKeyword("NULLS")) {
			if (cursor.consumeKeyword("FIRST")) nullsFirst = true;
			else if (cursor.consumeKeyword("LAST")) nullsFirst = false;
			else cursor.fail("Expected FIRST or LAST");
		}
		orderBy.push({ column: name, descending, nullsFirst });
	} while (cursor.consumeSymbol(","));
	symbol(")");
	return { partitionBy, orderBy };
}

function parseQualify(cursor: SqlCursor): ParsedSqlRank | undefined {
	if (cursor.ranks.length > 1) cursor.fail("Only one ROW_NUMBER is supported");
	if (!cursor.consumeKeyword("QUALIFY")) return undefined;
	const projected = cursor.ranks[0];
	let expression: SqlRankExpression;
	if (
		cursor.current()?.kind === "identifier" &&
		cursor.current()?.value.toUpperCase() === "ROW_NUMBER" &&
		cursor.peek(1)?.value === "("
	) {
		cursor.take();
		if (projected) return cursor.fail("Use the projected ROW_NUMBER alias");
		expression = parseRankExpression(cursor);
	} else {
		const alias = cursor.parseIdentifier();
		if (!projected || alias !== projected.alias)
			return cursor.fail("QUALIFY must reference ROW_NUMBER");
		expression = projected.expression;
	}
	const operator = cursor.take();
	const limit = cursor.take();
	if (
		operator?.kind !== "operator" ||
		!["<=", "="].includes(operator.value) ||
		limit?.kind !== "number" ||
		!/^\d+$/u.test(limit.value) ||
		!Number.isSafeInteger(Number(limit.value)) ||
		Number(limit.value) < 1 ||
		(operator.value === "=" && Number(limit.value) !== 1)
	)
		return cursor.fail(
			"QUALIFY requires ROW_NUMBER <= a positive integer or = 1",
		);
	return {
		...expression,
		limit: Number(limit.value),
		...(projected && { projectionIndex: projected.index }),
	};
}

function parseProjections(
	cursor: SqlCursor,
): readonly (SqlColumnProjection | SqlAggregateProjection)[] | "*" {
	const { current, consumeKeyword, consumeSymbol, parseIdentifier } = cursor;
	const star = consumeSymbol("*");
	if (star && !consumeSymbol(",")) return "*";
	const columns: (SqlColumnProjection | SqlAggregateProjection)[] = star
		? [{ column: "*", alias: "*", star: true }]
		: [];
	const aliases = new Set<string>(star ? ["*"] : []);
	do {
		const position = current()?.position ?? cursor.end;
		const unquoted = current()?.kind === "identifier";
		const first = parseIdentifier();
		if (
			unquoted &&
			first.toUpperCase() === "ROW_NUMBER" &&
			cursor.current()?.value === "("
		) {
			const expression = parseRankExpression(cursor);
			const alias = consumeKeyword("AS")
				? parseIdentifier()
				: `EXPR$${columns.length}`;
			claimOutputColumn(aliases, alias, position);
			cursor.ranks.push({ expression, alias, index: columns.length });
			columns.push({ column: alias, alias });
			continue;
		}
		const call =
			unquoted && consumeSymbol("(")
				? parseAggregateCall(cursor, first)
				: undefined;
		const qualified =
			!call &&
			cursor.current()?.value === "." &&
			cursor.current()?.kind === "symbol";
		const column = call ? first : finishColumnName(cursor, first);
		if (!call) cursor.columnReferences.push({ column, position });
		const alias = consumeKeyword("AS")
			? parseIdentifier()
			: call
				? `EXPR$${columns.length}`
				: qualified
					? column.slice(first.length + 1)
					: column;
		claimOutputColumn(aliases, alias, position);
		columns.push(call ? { ...call, alias } : { column, alias });
	} while (consumeSymbol(","));
	return columns;
}

function parseGrouping(cursor: SqlCursor): string[] | undefined {
	if (!cursor.consumeKeyword("GROUP")) return undefined;
	if (!cursor.consumeKeyword("BY")) cursor.fail("Expected BY");
	const groupBy: string[] = [];
	do {
		const position = cursor.current()?.position ?? cursor.end;
		const column = finishColumnName(cursor, cursor.parseIdentifier());
		if (groupBy.includes(column))
			cursor.fail(`Duplicate grouping column ${column}`);
		groupBy.push(column);
		cursor.columnReferences.push({ column, position });
	} while (cursor.consumeSymbol(","));
	return groupBy;
}

function validateGrouping(
	projections: readonly (SqlColumnProjection | SqlAggregateProjection)[] | "*",
	groupBy: readonly string[] | undefined,
	fail: SqlCursor["fail"],
	having: boolean,
): void {
	if (projections === "*") {
		if (groupBy || having) fail("SELECT * cannot be used with grouping");
		return;
	}
	if (!groupBy && !having && !projections.some((item) => "aggregate" in item))
		return;
	for (const projection of projections) {
		if (!("aggregate" in projection) && !groupBy?.includes(projection.column)) {
			fail(`Column ${projection.column} must appear in GROUP BY`);
		}
	}
}

function isAggregateFunction(value: string): value is SqlAggregateFunction {
	return ["count", "sum", "avg", "min", "max"].includes(value);
}

function tokenize(statement: string): SqlToken[] {
	const pattern =
		/\s+|--[^\r\n]*(?:\r?\n|$)|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`|<=|>=|<>|!=|[(),.*=<>;]|[+-]?(?:\d+(?:\.\d*)?|\.\d+)|[A-Za-z_][A-Za-z0-9_$]*/gy;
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
					: /^[+-]?(?:\d|\.\d)/u.test(value)
						? "number"
						: ["<=", ">=", "<>", "!=", "=", "<", ">"].includes(value)
							? "operator"
							: ["(", ")", ",", ".", "*", ";"].includes(value)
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

function toSqlBoolean(value: SqlValue): SqlBoolean {
	if (value == null) return null;
	if (typeof value !== "boolean") {
		throw new TableQueryError("WHERE expressions must evaluate to booleans");
	}
	return value;
}

function sqlAnd(left: SqlBoolean, right: SqlBoolean): SqlBoolean {
	if (left === false || right === false) return false;
	if (left === null || right === null) return null;
	return true;
}

function sqlOr(left: SqlBoolean, right: SqlBoolean): SqlBoolean {
	if (left === true || right === true) return true;
	if (left === null || right === null) return null;
	return false;
}

/**
 * Compares two values with a comparison operator. NULL on either side makes
 * the result UNKNOWN (`null`). Otherwise both values must be numbers (a
 * number or a bigint), both strings, or both booleans, and every operator
 * compares them the same way:
 *
 * - Numbers compare by numeric value, exactly even between a number and a
 *   bigint. `-0` equals `0`. As in IEEE 754, NaN is neither equal to nor
 *   ordered with any number, itself included: `<>` is true and every other
 *   operator false.
 * - Strings compare by UTF-16 code units, as JavaScript does.
 * - Booleans order FALSE before TRUE.
 *
 * Any other pair, such as a string and a number, or an object, throws a
 * {@link TableQueryError}.
 */
function compareValues(
	operator: string,
	left: SqlValue,
	right: SqlValue,
): SqlBoolean {
	if (left == null || right == null) return null;
	const leftType = sqlScalarType(left);
	const rightType = sqlScalarType(right);
	if (leftType === undefined || leftType !== rightType) {
		throw new TableQueryError(
			"Comparisons require values of the same scalar type (number, " +
				`string, or boolean), not ${leftType ?? typeof left} and ` +
				(rightType ?? typeof right),
		);
	}
	// Both values now have the same scalar type, for which JavaScript's
	// relational operators follow the rules above: mixed number and bigint
	// operands compare exactly, and NaN fails every comparison. Equality is
	// both <= and >=, which -0 and 0 satisfy and NaN does not. The casts only
	// let TypeScript accept operands it cannot see share a type.
	const first = left as number;
	const second = right as number;
	switch (operator) {
		case "=":
			return first <= second && first >= second;
		case "<>":
		case "!=":
			return !(first <= second && first >= second);
		case "<":
			return first < second;
		case "<=":
			return first <= second;
		case ">":
			return first > second;
		case ">=":
			return first >= second;
		default:
			throw new TableQueryError(`Unsupported comparison operator ${operator}`);
	}
}

/** The scalar type of a comparison operand, or undefined for other values. */
function sqlScalarType(
	value: SqlValue,
): "number" | "string" | "boolean" | undefined {
	switch (typeof value) {
		case "number":
		case "bigint":
			return "number";
		case "string":
			return "string";
		case "boolean":
			return "boolean";
		default:
			return undefined;
	}
}

/**
 * Read a column from a row. Rows of a stream need not carry every column, so
 * a missing own property is SQL NULL: `IS NULL` holds and comparisons are
 * UNKNOWN. Inherited properties are never columns.
 */
export function readSqlColumn(
	row: Readonly<Record<string, unknown>>,
	column: string,
): SqlValue {
	return Object.hasOwn(row, column) ? row[column] : null;
}
