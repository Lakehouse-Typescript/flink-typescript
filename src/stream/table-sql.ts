export interface SqlColumnProjection {
	readonly column: string;
	readonly alias: string;
}

export interface SqlColumnReference {
	readonly column: string;
	readonly position: number;
}

export interface ParsedSelectQuery {
	readonly viewName: string;
	readonly projections: readonly SqlColumnProjection[] | "*";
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
	let index = 0;
	const current = (): SqlToken | undefined => tokens[index];
	let nesting = 0;
	const enterNesting = (): void => {
		if (++nesting > MAX_SQL_NESTING) fail(SQL_NESTING_ERROR);
	};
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
		if (current()?.value !== symbol) return false;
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
	let projections: readonly SqlColumnProjection[] | "*" | undefined;
	if (consumeSymbol("*")) {
		projections = "*";
	} else {
		const columns: SqlColumnProjection[] = [];
		const aliases = new Set<string>();
		do {
			const position = current()?.position ?? statement.length;
			const column = parseIdentifier();
			columnReferences.push({ column, position });
			const alias = consumeKeyword("AS") ? parseIdentifier() : column;
			claimOutputColumn(aliases, alias, position);
			columns.push({ column, alias });
		} while (consumeSymbol(","));
		projections = columns;
	}

	expectKeyword("FROM");
	const viewName = parseIdentifier();
	let predicate: ParsedSelectQuery["predicate"];
	if (consumeKeyword("WHERE")) {
		const expression = parseOrExpression();
		predicate = (row) => expression(row) === true;
	}
	consumeSymbol(";");
	if (index !== tokens.length) fail("Unexpected token");

	return {
		viewName,
		projections: projections!,
		...(predicate && { predicate }),
		columnReferences,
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
			index += 1;
			const right = parseValueExpression();
			return (row) => compareValues(operator.value, left(row), right(row));
		}
		return (row) => toSqlBoolean(left(row));
	}

	function parseValueExpression(): SqlExpression {
		const token = current();
		if (!token) return fail("Expected a value");
		index += 1;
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
			const column = token.value;
			columnReferences.push({ column, position: token.position });
			return (row) => readSqlColumn(row, column);
		}
		return fail("Expected a column or literal");
	}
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
