import {
	castSqlValue,
	sqlCastType,
	sqlTimestampText,
	type SqlCastType,
} from "./table-cast.js";
import {
	decimalArithmetic,
	formatSqlDecimal,
	isSqlDecimal,
	sqlDecimal,
	type SqlDecimal,
} from "./sql-decimal.js";
import { compareValues, isSqlNotDistinctFrom } from "./table-sql-comparison.js";
import {
	addSqlTimestamp,
	diffSqlTimestamp,
	extractSqlDatePart,
	isSqlDatePart,
	sqlTimestampUnit,
} from "./table-date-time.js";
import { sqlPatternMatcher } from "./table-pattern.js";
import {
	isSqlJsonText,
	serializeSqlJson,
	type SqlJsonKind,
} from "./table-json.js";
import {
	evaluateSqlJsonExists,
	evaluateSqlJsonQuery,
	evaluateSqlJsonValue,
	normalizeSqlJsonText,
	type SqlJsonExistsOnError,
	type SqlJsonQueryBehavior,
	type SqlJsonQueryReturnType,
	type SqlJsonQueryWrapper,
	type SqlJsonValueBehavior,
} from "./table-json-path.js";
import { TableQueryError } from "./table-query-error.js";
import { JavaRandom, randomSeed } from "./table-random.js";
import {
	evaluateSqlScalar,
	isSqlScalarFunction,
	sqlScalarArity,
} from "./table-scalar.js";
import { isSqlRegexPatternValid } from "./table-regexp.js";
import {
	isSqlTypedNumber,
	SqlColumnTypes,
	sqlIntegerBits,
	widerSqlNumericType,
	type SqlNumericType,
} from "./table-sql-number.js";

export { TableQueryError } from "./table-query-error.js";

export interface SqlColumnProjection {
	readonly column: string;
	readonly alias: string;
	readonly star?: true;
	readonly coalesce?: readonly SqlCoalesceOperand[];
	readonly expression?: {
		readonly evaluate: SqlExpression;
		readonly numericType?: () => SqlNumericType | undefined;
		readonly columns: readonly string[];
		readonly aggregates?: readonly SqlExpressionAggregate[];
		readonly grouping?: true;
	};
}

/** The grouping sets and the private column used to identify each result. */
export interface SqlGroupingSets {
	readonly sets: readonly (readonly string[])[];
	readonly marker: string;
	readonly expressions?: readonly SqlGroupingExpression[];
}

export interface SqlGroupingExpression {
	readonly column: string;
	readonly definition: string;
	readonly evaluate: SqlExpression;
	readonly volatile?: string;
}

interface SqlGroupingContext {
	readonly calls: {
		readonly arguments: readonly GroupingArgument[];
		readonly columns: string[];
	}[];
	readonly expressions: Map<string, SqlGroupingExpression>;
	readonly columns: Map<string, string>;
	readonly definitions: Map<string, string>;
	readonly nodes: {
		readonly tokens: readonly SqlToken[];
		readonly start: number;
		readonly end: number;
		column?: string;
	}[];
	readonly prefixes: {
		readonly tokens: readonly SqlToken[];
		readonly ends: readonly number[];
		readonly matches: Map<number, string>;
	}[];
	readonly projections: {
		readonly columns: string[];
		readonly references: readonly SqlColumnReference[];
	}[];
	readonly coalesces: {
		readonly tokens: readonly SqlToken[];
		readonly bind: (column: string) => void;
	}[];
	readonly havingReferences: SqlColumnReference[];
	readonly references: Map<
		number,
		{ readonly column: string; readonly width: number }
	>;
	outputAliases?: ReadonlySet<string>;
	resolveColumn?: (column: string, position?: number) => string;
	sourceAlias?: string;
	prefixesBound: boolean;
	sets: readonly (readonly string[])[];
	ids: readonly number[];
	marker: string;
}

interface GroupingArgument {
	readonly definition: string;
	readonly tokens: readonly SqlToken[];
	readonly column?: string;
}

export type SqlCoalesceOperand =
	| string
	| { readonly literal: unknown }
	| { readonly coalesce: readonly SqlCoalesceOperand[] };

export type SqlAggregateFunction =
	| "count"
	| "sum"
	| "avg"
	| "stddev_pop"
	| "stddev_samp"
	| "var_pop"
	| "var_samp"
	| "first_value"
	| "last_value"
	| "percentile"
	| "min"
	| "max"
	| "collect"
	| "array_agg"
	| "listagg"
	| "json_arrayagg"
	| "json_objectagg";

export interface SqlAggregateInput {
	readonly numericType?: () => SqlNumericType | undefined;
	readonly evaluate: SqlExpression;
	readonly evaluateValue?: (row: Readonly<Record<string, unknown>>) => {
		readonly value: unknown;
		readonly jsonVariant?: true;
		readonly integer?: boolean;
		readonly integerBits?: 8 | 16 | 32 | 64;
	};
	readonly columns: readonly string[];
	readonly definition: string;
}

export interface SqlAggregateFilter {
	readonly evaluate: (row: Readonly<Record<string, unknown>>) => boolean;
	readonly columns: readonly string[];
	readonly definition: string;
}

export interface SqlAggregateProjection {
	/** An internal aggregate used inside an arithmetic expression. */
	readonly arithmetic?: true;
	readonly aggregate: SqlAggregateFunction;
	readonly column?: string;
	readonly columns?: readonly string[];
	readonly distinct?: boolean;
	readonly expression?: SqlAggregateInput;
	readonly percentageExpression?: SqlAggregateInput;
	readonly frequencyExpression?: SqlAggregateInput;
	readonly separatorExpression?: SqlAggregateInput;
	readonly keyExpression?: SqlAggregateInput;
	readonly ignoreNulls?: boolean;
	readonly onNull?: "NULL" | "ABSENT";
	readonly filter?: SqlAggregateFilter;
	readonly alias: string;
}

interface SqlExpressionAggregate {
	readonly projection: Omit<SqlAggregateProjection, "alias">;
	alias: string;
}

export interface SqlColumnReference {
	readonly column: string;
	readonly position: number;
}

export interface SqlValues {
	readonly columns: readonly string[];
	readonly rows: readonly Readonly<Record<string, unknown>>[];
}

export interface SqlDerived {
	readonly statement: string;
	readonly columns?: readonly string[];
}

export interface SqlCommonTableExpression {
	readonly name: string;
	readonly derived: SqlDerived;
}

export type SqlGroupingSource = Pick<
	ParsedSelectQuery,
	| "viewName"
	| "viewAlias"
	| "join"
	| "additionalJoins"
	| "derived"
	| "sourceLess"
	| "unnestSource"
>;

export type SqlGroupingSourceResolver = (
	source: SqlGroupingSource,
	scopes: readonly (readonly SqlCommonTableExpression[])[],
) => (column: string, position?: number) => string;

export interface ParsedSqlTableJoin {
	readonly source: "table";
	readonly kind: "inner" | "left" | "right" | "full";
	readonly viewName: string;
	readonly derived?: SqlDerived;
	readonly leftAlias: string;
	readonly rightAlias: string;
	/** Event-time attribute of the probe for a temporal join. */
	readonly temporal?: { readonly leftTime: string; readonly condition: string };
	readonly leftKeys: readonly string[];
	readonly rightKeys: readonly string[];
	readonly nullSafeKeys?: readonly boolean[];
	readonly condition?: (row: Readonly<Record<string, unknown>>) => boolean;
}

export interface ParsedSqlUnnest {
	readonly collection: (row: Readonly<Record<string, unknown>>) => unknown;
	readonly collectionColumn?: string;
	readonly collectionKind?: "array" | "map";
	readonly collectionReferences: readonly SqlColumnReference[];
	readonly columnAliases?: readonly string[];
	readonly defaultColumns?: readonly string[];
	readonly withOrdinality?: true;
}

export interface ParsedSqlUnnestJoin {
	readonly source: "unnest";
	readonly kind: "cross" | "left";
	readonly viewName: "";
	readonly leftAlias: string;
	readonly rightAlias: string;
	readonly unnest: ParsedSqlUnnest;
}

export type ParsedSqlJoin = ParsedSqlTableJoin | ParsedSqlUnnestJoin;

export interface ParsedSqlSubquery {
	readonly definition: string;
	readonly with?: readonly SqlCommonTableExpression[];
	readonly kind: "exists" | "in" | "scalar";
	/** Internal column carrying a scalar result into a projection. */
	readonly resultColumn?: string;
	readonly beforeAggregation?: true;
	readonly outerReferences?: readonly SqlColumnReference[];
	readonly projectionSubqueries?: readonly ParsedSqlSubquery[];
	readonly query: ParsedSelectQuery;
	readonly innerAlias: string;
	readonly innerColumns: readonly string[];
	readonly leftKeys: readonly string[];
	readonly rightKeys: readonly string[];
	readonly nullSafeKeys?: readonly boolean[];
	readonly matches: (
		row: Readonly<Record<string, unknown>>,
		marks?: readonly unknown[],
	) => boolean;
	readonly subqueries?: readonly ParsedSqlSubquery[];
	readonly leftValue?: SqlExpression;
	readonly resultProjections: readonly SqlColumnProjection[] | "*";
	readonly distinct?: boolean;
	readonly order?: {
		readonly keys: readonly {
			readonly evaluate: (
				row: Readonly<Record<string, unknown>>,
				values: readonly unknown[],
			) => unknown;
			readonly descending: boolean;
			readonly nullsFirst: boolean;
		}[];
		readonly offset: number;
		readonly fetch?: number;
	};
	/** An ordered left operand of a set operation. */
	readonly setBase?: ParsedSqlSubquery;
	readonly setOperations?: readonly {
		readonly kind: "union" | "intersect" | "except";
		readonly all: boolean;
		readonly right: ParsedSqlSubquery;
	}[];
	readonly aggregation?: {
		readonly groupBy: readonly string[];
		readonly groupingSets?: SqlGroupingSets;
		readonly aggregates: readonly SqlAggregateProjection[];
		readonly having?: (row: Readonly<Record<string, unknown>>) => boolean;
		readonly havingAggregates?: readonly SqlAggregateProjection[];
		readonly havingSubqueries?: readonly ParsedSqlSubquery[];
	};
}

interface SqlScope {
	readonly aliases: readonly string[];
	readonly references: SqlColumnReference[];
}

function sqlSourceAliases(
	source: Pick<
		ParsedSelectQuery,
		"viewAlias" | "join" | "additionalJoins" | "sourceLess" | "unnestSource"
	>,
): string[] {
	return [
		...(source.sourceLess || source.unnestSource ? [] : [source.viewAlias]),
		...(source.join ? [source.join.rightAlias] : []),
		...(source.additionalJoins ?? []).map((join) => join.rightAlias),
	];
}

function sqlColumnScope(
	column: string,
	scopes: readonly SqlScope[],
	localAliases: readonly string[],
): SqlScope | undefined {
	const belongsTo = (aliases: readonly string[]) =>
		aliases.some((alias) => column.startsWith(`${alias}.`));
	if (belongsTo(localAliases)) return undefined;
	return scopes.find((scope) => belongsTo(scope.aliases));
}

function validateHavingReferences(
	references: readonly SqlColumnReference[],
	groupBy: readonly string[],
	context: SqlGroupingContext,
): void {
	const normalize = (column: string) => groupingColumnKey(context, column);
	const grouped = new Set(groupBy.map(normalize));
	for (const { column, position } of references)
		if (!grouped.has(normalize(column)))
			throw new TableQueryError(
				`Column ${column} must appear in GROUP BY`,
				position,
			);
}

function subqueryMarkParser(
	cursor: SqlCursor,
	subqueries: ParsedSqlSubquery[],
	scopes: readonly SqlScope[],
	depth = 0,
): SqlSubqueryParser {
	return (kind, left, definition) => {
		const subquery = parseSqlSubquery(
			cursor,
			kind,
			scopes,
			left,
			definition,
			depth,
		);
		const index = subqueries.push(subquery) - 1;
		return typedSubquery(
			(row) => (row as MarkedSqlRow)[subqueryMarks]?.[index] ?? null,
			subquery,
		);
	};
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
	readonly kind?: "rank" | "dense_rank";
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
	readonly filter?: {
		readonly operator: "eq" | "ne" | "gt" | "ge";
		readonly value: number;
	};
}

export interface SqlOverWindow {
	readonly partitionBy: readonly string[];
	readonly orderBy: SqlRankExpression["orderBy"][number];
	readonly thenBy?: SqlRankExpression["orderBy"];
	readonly explicitFrame?: true;
	readonly frame: {
		readonly kind: "rows" | "range";
		/** Undefined means unbounded preceding. */
		readonly preceding?: number;
		readonly interval?: true;
	};
}

export interface SqlOverAggregate {
	readonly column: string;
	readonly aggregate: Omit<SqlAggregateProjection, "alias">;
	readonly window: SqlOverWindow;
}

export interface SqlOverNavigation {
	readonly column: string;
	readonly navigation: {
		readonly distance: number;
		readonly value: SqlExpression;
		readonly fallback: SqlExpression;
		readonly definition: string;
		readonly numericType: () => SqlNumericType | undefined;
	};
	readonly window: SqlOverWindow;
}

export type SqlOverProjection = SqlOverAggregate | SqlOverNavigation;

interface PendingSqlOverAggregate {
	readonly column: string;
	readonly aggregate?: Omit<SqlAggregateProjection, "alias">;
	readonly navigation?: SqlOverNavigation["navigation"];
	readonly window: SqlOverWindow | string;
}

interface PendingSqlRank {
	readonly kind: SqlRankingFunction;
	readonly window: SqlOverWindow | string;
}

export interface ParsedSelectQuery {
	/** Bound by the planner before evaluating expressions. */
	readonly numericTypes?: SqlColumnTypes;
	readonly projectionSubqueries?: readonly ParsedSqlSubquery[];
	readonly sourceLess?: true;
	/** UNNEST supplies the first relation, using a singleton input. */
	readonly unnestSource?: true;
	readonly values?: SqlValues;
	readonly derived?: SqlDerived;
	readonly distinct?: boolean;
	readonly viewName: string;
	readonly viewAlias: string;
	readonly join?: ParsedSqlJoin;
	/** Joins after the first one. Their left keys are qualified. */
	readonly additionalJoins?: readonly ParsedSqlJoin[];
	readonly window?: ParsedSqlWindow;
	readonly rank?: ParsedSqlRank;
	readonly rankings?: readonly {
		readonly column: string;
		readonly spec: SqlRankExpression;
	}[];
	readonly qualify?: (row: Readonly<Record<string, unknown>>) => boolean;
	readonly over?: readonly SqlOverProjection[];
	readonly projections:
		| readonly (SqlColumnProjection | SqlAggregateProjection)[]
		| "*";
	readonly groupBy?: readonly string[];
	readonly groupingSets?: SqlGroupingSets;
	readonly having?: {
		readonly predicate: (row: Readonly<Record<string, unknown>>) => boolean;
		readonly aggregates: readonly SqlAggregateProjection[];
		readonly subqueries?: readonly ParsedSqlSubquery[];
	};
	readonly predicate?: (row: Readonly<Record<string, unknown>>) => boolean;
	readonly predicateColumns?: readonly string[];
	readonly volatilePredicate?: string;
	readonly subqueries?: readonly ParsedSqlSubquery[];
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

type SqlValue = unknown;
type SqlBoolean = boolean | null;
type SqlExpression = ((row: Readonly<Record<string, unknown>>) => SqlValue) & {
	/** The row column a plain column reader reads. */
	readonly sqlColumn?: () => string;
	readonly numericType?: () => SqlNumericType | undefined;
};
type SqlPredicateExpression = (
	row: Readonly<Record<string, unknown>>,
) => SqlBoolean;
type SqlSubqueryParser = (
	kind: ParsedSqlSubquery["kind"],
	left?: SqlExpression,
	leftDefinition?: string,
) => SqlExpression;

/** How deeply a WHERE clause may nest parentheses and NOT. */
const MAX_SQL_NESTING = 100;
const SQL_NESTING_ERROR = `WHERE nests parentheses and NOT deeper than ${MAX_SQL_NESTING} levels`;

function startsSqlWith(cursor: SqlCursor): boolean {
	const token = cursor.current();
	return token?.kind === "identifier" && token.value.toUpperCase() === "WITH";
}

function parseSqlWithClause(
	cursor: SqlCursor,
): readonly SqlCommonTableExpression[] {
	if (!cursor.consumeKeyword("WITH")) return cursor.fail("Expected WITH");
	if (cursor.consumeKeyword("RECURSIVE"))
		return cursor.fail("Recursive WITH is not supported");
	const definitions: SqlCommonTableExpression[] = [];
	const names = new Set<string>();
	do {
		const name = cursor.parseIdentifier();
		const normalized = name.trim().toLocaleLowerCase("en-US");
		if (names.has(normalized))
			return cursor.fail(`Duplicate WITH name ${name}`);
		names.add(normalized);
		const columns = parseColumnAliases(cursor);
		if (columns && new Set(columns).size !== columns.length)
			return cursor.fail("WITH column names must be distinct");
		if (!cursor.consumeKeyword("AS") || !cursor.consumeSymbol("("))
			return cursor.fail("Expected AS ( after WITH name");
		const start = cursor.mark();
		let depth = 0;
		for (;;) {
			const token = cursor.current();
			if (!token) return cursor.fail("Expected ) after WITH query");
			if (token.kind === "symbol" && token.value === ")") {
				if (!depth) break;
				depth--;
			} else if (token.kind === "symbol" && token.value === "(") {
				if (++depth > MAX_SQL_NESTING)
					return cursor.fail("WITH query nesting is too deep");
			}
			cursor.take();
		}
		if (cursor.mark() === start) return cursor.fail("Expected a WITH query");
		const statement = cursor.textSince(start);
		cursor.take();
		definitions.push({
			name,
			derived: { statement, ...(columns && { columns }) },
		});
	} while (cursor.consumeSymbol(","));
	if (!cursor.current()) return cursor.fail("Expected a query after WITH");
	return definitions;
}

/** Parses a WITH clause and reports the first token of its query. */
export function parseSqlWithStatement(statement: string): {
	readonly definitions: readonly SqlCommonTableExpression[];
	readonly bodyIndex: number;
} {
	const cursor = createSqlCursor(statement, tokenize(statement), [], [], []);
	const definitions = parseSqlWithClause(cursor);
	return { definitions, bodyIndex: cursor.mark() };
}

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

type SqlOrderGrouping = Pick<
	ParsedSelectQuery,
	| "viewName"
	| "derived"
	| "groupBy"
	| "groupingSets"
	| "projections"
	| "viewAlias"
	| "join"
	| "additionalJoins"
	| "sourceLess"
	| "unnestSource"
	| "numericTypes"
>;

export function parseSelectQuery(
	statement: string,
	orderGrouping?: SqlOrderGrouping,
	groupingResolver?: SqlGroupingSourceResolver,
): ParsedSelectQuery {
	if (!statement.trim()) {
		throw new TableQueryError("SQL query must not be empty");
	}
	const tokens = tokenize(statement);
	const columnReferences: SqlColumnReference[] = [];
	const ranks: {
		expression: PendingSqlRank;
		index: number;
		alias: string;
		column: string;
	}[] = [];
	const over: PendingSqlOverAggregate[] = [];
	const cursor = createSqlCursor(
		statement,
		tokens,
		columnReferences,
		ranks,
		over,
		groupingResolver,
		new SqlColumnTypes(orderGrouping?.numericTypes),
	);
	if (orderGrouping) seedOrderGrouping(cursor, orderGrouping);
	const { consumeKeyword, consumeSymbol, fail } = cursor;
	if (consumeKeyword("VALUES")) return parseStandaloneValues(cursor);
	if (!consumeKeyword("SELECT")) fail("Expected SELECT");
	const distinct = consumeKeyword("DISTINCT");
	if (!distinct) consumeKeyword("ALL");
	const projectionSubqueries: ParsedSqlSubquery[] = [];
	setProjectionSubqueries(cursor, projectionSubqueries);
	const projections = parseProjections(cursor);
	delete cursor.scalarSubquery;

	const source = parseOptionalFrom(cursor, projections);
	if (!orderGrouping) setGroupingSource(cursor, source);
	const {
		viewName,
		viewAlias,
		join,
		additionalJoins,
		window,
		sourceLess,
		unnestSource,
		derived,
	} = source;
	const outerAliases = sqlSourceAliases(source);
	const where = consumeKeyword("WHERE")
		? parseSqlWhere(cursor, outerAliases, columnReferences)
		: {};
	const grouping = parseGrouping(cursor);
	const groupBy = grouping?.columns;
	const havingSubqueries: ParsedSqlSubquery[] = [];
	const havingReferences: SqlColumnReference[] = [];
	const having = parseHaving(
		cursor,
		groupBy ?? [],
		[],
		[],
		subqueryMarkParser(cursor, havingSubqueries, [
			{ aliases: outerAliases, references: havingReferences },
		]),
	);
	const groupingSets = finishGrouping(
		cursor,
		grouping ??
			(orderGrouping?.groupBy && {
				columns: orderGrouping.groupBy,
				sets: orderGrouping.groupingSets?.sets ?? [orderGrouping.groupBy],
				advanced: true,
			}),
		having?.aggregates,
		projections,
	);
	validateHavingReferences(havingReferences, groupBy ?? [], cursor.grouping);
	columnReferences.push(...havingReferences);
	const { rank, qualify, rankings, overAggregates } = parseSqlWindows(cursor, {
		projections,
		hasProjectionSubqueries: Boolean(projectionSubqueries.length),
		groupBy,
		having,
		window,
	});
	validateGrouping(
		projections,
		groupBy ?? orderGrouping?.groupBy,
		fail,
		Boolean(having),
		orderGrouping && orderGrouping.projections !== "*"
			? new Set(orderGrouping.projections.map(({ alias }) => alias))
			: undefined,
	);
	validateScalarGrouping(
		projectionSubqueries,
		projections,
		groupBy,
		Boolean(having),
		cursor.grouping,
	);
	consumeSymbol(";");
	if (cursor.current()) fail("Unexpected token");

	return {
		numericTypes: cursor.numericTypes,
		...(projectionSubqueries.length && { projectionSubqueries }),
		...(distinct && { distinct }),
		viewName,
		viewAlias,
		...(sourceLess && { sourceLess }),
		...(unnestSource && { unnestSource }),
		...(derived && { derived }),
		...(join && { join }),
		...(additionalJoins && { additionalJoins }),
		...(window && { window }),
		...(rank && { rank }),
		...(rankings.length && { rankings }),
		...(qualify && { qualify }),
		...(overAggregates.length && { over: overAggregates }),
		projections,
		...(groupBy && { groupBy }),
		...(groupingSets && { groupingSets }),
		...(having && {
			having: {
				...having,
				...(havingSubqueries.length && { subqueries: havingSubqueries }),
			},
		}),
		...where,
		columnReferences,
	};
}

function parseSqlWhere(
	cursor: SqlCursor,
	aliases: readonly string[],
	columnReferences: SqlColumnReference[],
): Pick<
	ParsedSelectQuery,
	"predicate" | "predicateColumns" | "volatilePredicate" | "subqueries"
> {
	const start = cursor.mark();
	const predicateColumns: string[] = [];
	const subqueries: ParsedSqlSubquery[] = [];
	const expression = parseCondition(
		cursor,
		(token) => {
			const column = finishColumnName(cursor, token.value);
			predicateColumns.push(column);
			columnReferences.push({ column, position: token.position });
			return sqlColumnReader(column);
		},
		subqueryMarkParser(cursor, subqueries, [
			{ aliases, references: columnReferences },
		]),
	);
	const volatilePredicate = volatileSqlFunction(cursor.tokensSince(start));
	return {
		predicate: (row) => expression(row) === true,
		predicateColumns,
		...(volatilePredicate && { volatilePredicate }),
		...(subqueries.length && { subqueries }),
	};
}

function parseSqlWindows(
	cursor: SqlCursor,
	{
		projections,
		hasProjectionSubqueries,
		groupBy,
		having,
		window,
	}: {
		projections: ParsedSelectQuery["projections"];
		hasProjectionSubqueries: boolean;
		groupBy: ParsedSelectQuery["groupBy"];
		having: ParsedSelectQuery["having"];
		window: ParsedSelectQuery["window"];
	},
) {
	const windows = parseNamedOverWindows(cursor);
	const legacyRank = !hasProjectionSubqueries && useLegacyRank(cursor);
	const rank = legacyRank ? parseQualify(cursor, windows) : undefined;
	const qualify = legacyRank
		? undefined
		: parseGeneralQualify(cursor, projections);
	const rankings = legacyRank
		? []
		: cursor.ranks.map(({ column, expression }) => ({
				column,
				spec: resolveRankExpression(expression, windows, cursor),
			}));
	const overAggregates = resolveOverAggregates(cursor, windows);
	if (projections !== "*" && projections.some((item) => "star" in item)) {
		if (
			!overAggregates.length &&
			!rankings.length &&
			!qualify &&
			!hasProjectionSubqueries &&
			(!rank || rank.projectionIndex === undefined || projections.length !== 2)
		)
			cursor.fail(
				"A mixed * projection requires a ranking function and QUALIFY",
			);
	}
	if (
		overAggregates.length &&
		(groupBy ||
			having ||
			window ||
			(rank && legacyRank) ||
			(projections !== "*" && projections.some(sqlHasAggregate)))
	)
		cursor.fail("OVER aggregates require an ungrouped query");
	return { rank, qualify, rankings, overAggregates };
}

/** Finds the outer source aliases before parsing correlated projections. */
function projectionSourceAliases(cursor: SqlCursor, start: number): string[] {
	const source = cursor.fork(start);
	let depth = 0;
	let previous: string | undefined;
	for (;;) {
		const token = source.take();
		if (!token) return [];
		// The FROM in `a IS DISTINCT FROM b` does not start the source.
		const afterDistinct = previous === "DISTINCT";
		previous =
			token.kind === "identifier" ? token.value.toUpperCase() : undefined;
		if (token.kind === "symbol" && token.value === "(") depth++;
		else if (token.kind === "symbol" && token.value === ")") {
			if (depth === 0) return [];
			depth--;
		} else if (depth === 0 && token.kind === "identifier") {
			const word = token.value.toUpperCase();
			if (word === "FROM" && !afterDistinct)
				return sqlSourceAliases(parseFrom(source));
			if (
				[
					"WHERE",
					"GROUP",
					"HAVING",
					"WINDOW",
					"QUALIFY",
					"UNION",
					"INTERSECT",
					"EXCEPT",
				].includes(word)
			)
				break;
		}
	}
	return [];
}

function setProjectionSubqueries(
	cursor: SqlCursor,
	subqueries: ParsedSqlSubquery[],
): void {
	const read = projectionSubqueryReader(cursor, subqueries, [], 0);
	const scalar = () => read("scalar");
	cursor.scalarSubquery = scalar;
	cursor.aggregateScalarSubquery = scalar;
	cursor.aggregateSubquery = read;
}

/** Registers subqueries in the scope of the query that uses them. */
function projectionSubqueryReader(
	cursor: SqlCursor,
	subqueries: ParsedSqlSubquery[],
	outer: readonly SqlScope[],
	depth: number,
): SqlSubqueryParser {
	const start = cursor.mark();
	let aliases: readonly string[] | undefined;
	return (kind, left, definition) => {
		aliases ??= projectionSourceAliases(cursor, start);
		const referenceStart = cursor.columnReferences.length;
		const subquery = parseSqlSubquery(
			cursor,
			kind,
			[{ aliases, references: cursor.columnReferences }, ...outer],
			left,
			definition,
			depth,
		);
		const resultColumn = `__sql_scalar_${subqueries.length}`;
		const inline =
			kind === "scalar" && depth === 0
				? inlineScalarProjection(subquery, aliases)
				: undefined;
		subqueries.push({
			...subquery,
			...(!inline && { resultColumn }),
			...(cursor.columnReferences.length > referenceStart && {
				outerReferences: cursor.columnReferences.slice(referenceStart),
			}),
			...(cursor.inAggregate && { beforeAggregation: true }),
		});
		return typedSubquery(inline ?? sqlColumnReader(resultColumn), subquery);
	};
}

/** Evaluates a source-less scalar directly in its outer row. */
function inlineScalarProjection(
	subquery: ParsedSqlSubquery,
	aliases: readonly string[],
): SqlExpression | undefined {
	const projections = subquery.resultProjections;
	if (
		!subquery.query.sourceLess ||
		subquery.with ||
		projections === "*" ||
		projections.length !== 1 ||
		subquery.aggregation ||
		subquery.subqueries ||
		subquery.projectionSubqueries ||
		subquery.order ||
		subquery.setBase ||
		subquery.setOperations
	)
		return undefined;
	return (row) => {
		const scope = { ...row };
		if (aliases.length === 1) {
			const prefix = `${aliases[0]}.`;
			for (const [column, value] of Object.entries(row))
				if (!column.includes(".") && !Object.hasOwn(scope, prefix + column))
					scope[prefix + column] = value;
		}
		return subquery.matches(scope)
			? readSqlProjection(scope, projections[0]!)
			: null;
	};
}

function createSqlCursor(
	statement: string,
	tokens: readonly SqlToken[],
	columnReferences: SqlColumnReference[],
	ranks: SqlCursor["ranks"],
	over: PendingSqlOverAggregate[],
	groupingResolver?: SqlGroupingSourceResolver,
	numericTypes = new SqlColumnTypes(),
): SqlCursor {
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
	const parseIdentifier = (): string => {
		const token = current();
		if (token?.kind !== "identifier" && token?.kind !== "quoted-identifier") {
			return fail("Expected an identifier");
		}
		index += 1;
		return token.value;
	};

	return {
		current,
		numericTypes,
		grouping: createGroupingContext(),
		...(groupingResolver && { groupingResolver }),
		fork: (start = index) =>
			createSqlCursor(
				statement,
				tokens.slice(start),
				[],
				[],
				[],
				groupingResolver,
				numericTypes,
			),
		peek: (offset) => tokens[index + offset],
		take: () => tokens[index++],
		consumeKeyword,
		consumeSymbol,
		parseIdentifier,
		fail,
		end: statement.length,
		columnReferences,
		ranks,
		over,
		mark: () => index,
		tokensSince: (start) => tokens.slice(start, index),
		textSince: (start) =>
			statement
				.slice(
					tokens[start]?.position ?? statement.length,
					tokens[index]?.position ?? statement.length,
				)
				.trim(),
	};
}

function parseStandaloneValues(cursor: SqlCursor): ParsedSelectQuery {
	const values = parseValues(cursor);
	cursor.consumeSymbol(";");
	if (cursor.current()) return cursor.fail("Unexpected token");
	return {
		viewName: "",
		viewAlias: "VALUES",
		values,
		projections: "*",
		columnReferences: [],
	};
}

interface ArithmeticValue {
	readonly value: unknown;
	readonly integer: boolean;
	readonly integerBits?: 8 | 16 | 32 | 64;
	readonly dateOnly?: true;
	/** Fractional second digits of a value cast to `TIMESTAMP(p)`. */
	readonly timestampPrecision?: number;
	readonly json?: true;
	readonly jsonVariant?: true;
}

type ArithmeticReader = ((
	row: Readonly<Record<string, unknown>>,
) => ArithmeticValue) & {
	readonly numericType?: () => SqlNumericType | undefined;
};

function withNumericType(
	reader: ArithmeticReader,
	numericType: () => SqlNumericType | undefined,
): ArithmeticReader {
	return Object.assign(reader, { numericType });
}

/** Reads a value whose declared type is known once the query is planned. */
function typedReader(
	read: SqlExpression,
	numericType: () => SqlNumericType | undefined,
): ArithmeticReader {
	const type = onceRunning(numericType);
	return withNumericType(
		(row) => declaredValue(read(row), type()),
		numericType,
	);
}

/** Gives a value that one of several operands supplies their common type. */
function commonTypeReader(
	operands: readonly ArithmeticReader[],
	read: ArithmeticReader,
): ArithmeticReader {
	const numericType = () =>
		operands
			.map((operand) => operand.numericType?.())
			.reduce(widerSqlNumericType);
	const type = onceRunning(numericType);
	return withNumericType((row) => {
		const value = read(row);
		return typeof value.value === "number" && type() !== undefined
			? declaredValue(value.value, type())
			: value;
	}, numericType);
}

/** Caches a type. Rows only arrive after the planner has set every type. */
function onceRunning(
	numericType: () => SqlNumericType | undefined,
): () => SqlNumericType | undefined {
	let cached: { readonly type: SqlNumericType | undefined } | undefined;
	return () => {
		cached ??= { type: numericType() };
		return cached.type;
	};
}

function declaredValue(
	value: unknown,
	type: SqlNumericType | undefined,
): ArithmeticValue {
	if (type === undefined) return arithmeticValue(value);
	const bits = sqlIntegerBits(type);
	return arithmeticValue(value, bits !== undefined, bits);
}

function sqlColumnReader(column: string): SqlExpression {
	return Object.assign(
		(row: Readonly<Record<string, unknown>>) => readSqlColumn(row, column),
		{ sqlColumn: () => column },
	);
}

/** Gives a scalar subquery's reader the declared type of its result. */
function typedSubquery(
	read: SqlExpression,
	subquery: ParsedSqlSubquery,
): SqlExpression {
	return subquery.kind === "scalar"
		? Object.assign((row: Readonly<Record<string, unknown>>) => read(row), {
				numericType: () => subqueryNumericType(subquery),
			})
		: read;
}

function subqueryNumericType(
	subquery: ParsedSqlSubquery,
): SqlNumericType | undefined {
	const projection = subquery.resultProjections[0];
	const type = subquery.setBase
		? subqueryNumericType(subquery.setBase)
		: typeof projection === "object"
			? sqlProjectionNumericType(projection, subquery.query.numericTypes)
			: undefined;
	return (subquery.setOperations ?? []).reduce(
		(result, { right }) =>
			widerSqlNumericType(result, subqueryNumericType(right)),
		type,
	);
}

/** The declared numeric type of a projected value, if it has one. */
export function sqlProjectionNumericType(
	projection: SqlColumnProjection | SqlAggregateProjection,
	types: SqlColumnTypes | undefined,
): SqlNumericType | undefined {
	if ("aggregate" in projection)
		return sqlAggregateNumericType(projection, types);
	if (projection.expression) return projection.expression.numericType?.();
	return projection.coalesce
		? coalesceNumericType(projection.coalesce, types)
		: types?.get(projection.column);
}

function coalesceNumericType(
	operands: readonly SqlCoalesceOperand[],
	types: SqlColumnTypes | undefined,
): SqlNumericType | undefined {
	return operands
		.map((operand) =>
			typeof operand === "string"
				? types?.get(operand)
				: "coalesce" in operand
					? coalesceNumericType(operand.coalesce, types)
					: Number.isInteger(operand.literal)
						? "INT"
						: undefined,
		)
		.reduce(widerSqlNumericType);
}

/** The declared numeric type of an aggregate's result, if it has one. */
export function sqlAggregateNumericType(
	projection: SqlAggregateProjection,
	types: SqlColumnTypes | undefined,
): SqlNumericType | undefined {
	switch (projection.aggregate) {
		case "count":
			return "BIGINT";
		case "stddev_pop":
		case "stddev_samp":
		case "var_pop":
		case "var_samp":
			return "DOUBLE";
		case "sum":
		case "avg":
		case "min":
		case "max":
		case "first_value":
		case "last_value":
			return sqlAggregateInputType(projection, types);
		default:
			return undefined;
	}
}

/** The declared numeric type of an aggregate's input, if it has one. */
export function sqlAggregateInputType(
	projection: SqlAggregateProjection,
	types: SqlColumnTypes | undefined,
): SqlNumericType | undefined {
	return (
		projection.expression?.numericType?.() ??
		(projection.column === undefined
			? undefined
			: types?.get(projection.column))
	);
}

type ArithmeticOperator = "+" | "-" | "*" | "/" | "%";
const expressionNesting = new WeakMap<SqlCursor, number>();

function arithmeticOperator(
	token: SqlToken | undefined,
): ArithmeticOperator | undefined {
	if (
		token?.kind !== "operator" &&
		!(token?.kind === "symbol" && token.value === "*")
	)
		return undefined;
	return ["+", "-", "*", "/", "%"].includes(token.value)
		? (token.value as ArithmeticOperator)
		: undefined;
}

function isConcatOperator(token: SqlToken | undefined): boolean {
	return token?.kind === "operator" && token.value === "||";
}

function arithmeticValue(
	value: unknown,
	integer?: boolean,
	integerBits?: 8 | 16 | 32 | 64,
): ArithmeticValue {
	if (isSqlTypedNumber(value))
		return arithmeticValue(value.value, value.integer, value.integerBits);
	const isInteger =
		typeof value === "bigint" ||
		(typeof value === "number" && (integer ?? Number.isSafeInteger(value)));
	const bits =
		integerBits ??
		(isInteger
			? typeof value === "bigint"
				? 64
				: value >= -2147483648 && value <= 2147483647
					? 32
					: 64
			: undefined);
	return {
		value,
		integer: isInteger,
		...(bits === undefined ? {} : { integerBits: bits }),
	};
}

function arithmeticJsonValue(value: string): ArithmeticValue {
	return { value, integer: false, json: true };
}

function arithmeticJsonVariantValue(value: string): ArithmeticValue {
	return { value, integer: false, json: true, jsonVariant: true };
}

function serializeJsonArgument(argument: ArithmeticValue): string {
	return argument.json
		? String(argument.value)
		: serializeSqlJson(argument.value);
}

function widerIntegerBits(
	...values: ArithmeticValue[]
): 8 | 16 | 32 | 64 | undefined {
	if (
		!values.length ||
		values.some(
			(value) =>
				!value.integer &&
				!(value.value == null && value.integerBits !== undefined),
		)
	)
		return undefined;
	const widths = values.flatMap((value) =>
		value.integerBits === undefined ? [] : [value.integerBits],
	);
	if (!widths.length) return undefined;
	return Math.max(...widths) as 8 | 16 | 32 | 64;
}

function isMinimumInteger(value: ArithmeticValue): boolean {
	const bits = value.integerBits;
	if (!value.integer || bits === undefined) return false;
	if (bits === 64)
		return typeof value.value === "bigint" && value.value === -(1n << 63n);
	const minimum = -(2 ** (bits - 1));
	return (
		value.value === minimum ||
		(typeof value.value === "bigint" && value.value === BigInt(minimum))
	);
}

function decimalOperand(value: ArithmeticValue): SqlDecimal | undefined {
	if (isSqlDecimal(value.value)) return value.value;
	if (
		value.integer &&
		(typeof value.value === "number" || typeof value.value === "bigint")
	) {
		const width = value.integerBits ?? 64;
		const precision =
			width === 8 ? 3 : width === 16 ? 5 : width === 32 ? 10 : 19;
		return sqlDecimal(value.value, precision);
	}
	return undefined;
}

function approximateNumber(value: unknown): number {
	return isSqlDecimal(value) ? Number(formatSqlDecimal(value)) : Number(value);
}

function applyArithmetic(
	operator: ArithmeticOperator,
	left: ArithmeticValue,
	right: ArithmeticValue,
): ArithmeticValue {
	if (left.value == null || right.value == null)
		return arithmeticValue(null, false, widerIntegerBits(left, right));
	if (isSqlDecimal(left.value) || isSqlDecimal(right.value)) {
		const a = decimalOperand(left);
		const b = decimalOperand(right);
		if (a && b) {
			if ((operator === "/" || operator === "%") && b.unscaled === 0n)
				throw new TableQueryError(
					operator === "/" ? "Division by zero" : "Modulo by zero",
				);
			return arithmeticValue(decimalArithmetic(operator, a, b), false);
		}
	}
	if (
		(typeof left.value !== "number" &&
			typeof left.value !== "bigint" &&
			!isSqlDecimal(left.value)) ||
		(typeof right.value !== "number" &&
			typeof right.value !== "bigint" &&
			!isSqlDecimal(right.value))
	)
		throw new TableQueryError("Arithmetic requires numeric operands");
	if (
		(operator === "/" || operator === "%") &&
		(right.value === 0 || right.value === 0n)
	)
		throw new TableQueryError(
			operator === "/" ? "Division by zero" : "Modulo by zero",
		);
	if (
		left.integer &&
		right.integer &&
		!isSqlDecimal(left.value) &&
		!isSqlDecimal(right.value)
	) {
		const a = BigInt(left.value);
		const b = BigInt(right.value);
		const result =
			operator === "+"
				? a + b
				: operator === "-"
					? a - b
					: operator === "*"
						? a * b
						: operator === "/"
							? a / b
							: a % b;
		return arithmeticValue(
			typeof left.value === "bigint" ||
				typeof right.value === "bigint" ||
				result > BigInt(Number.MAX_SAFE_INTEGER) ||
				result < BigInt(Number.MIN_SAFE_INTEGER)
				? result
				: Number(result),
			true,
			widerIntegerBits(left, right),
		);
	}
	const a = approximateNumber(left.value);
	const b = approximateNumber(right.value);
	return arithmeticValue(
		operator === "+"
			? a + b
			: operator === "-"
				? a - b
				: operator === "*"
					? a * b
					: operator === "/"
						? a / b
						: a % b,
		false,
	);
}

function combineArithmetic(
	operands: readonly ArithmeticReader[],
	operators: readonly ArithmeticOperator[],
): ArithmeticReader {
	if (!operators.length) return operands[0]!;
	return withNumericType(
		(row) => {
			let value = operands[0]!(row);
			for (const [index, operator] of operators.entries())
				value = applyArithmetic(operator, value, operands[index + 1]!(row));
			return value;
		},
		() =>
			operands
				.slice(1)
				.reduce<SqlNumericType | undefined>(
					(type, operand) => widerSqlNumericType(type, operand.numericType?.()),
					operands[0]!.numericType?.(),
				),
	);
}

function parseArithmeticExpression(
	cursor: SqlCursor,
	resolveColumn: (token: SqlToken) => SqlExpression,
): SqlExpression {
	const expression = parseArithmeticReader(cursor, resolveColumn);
	const read = (row: Readonly<Record<string, unknown>>) =>
		expression(row).value;
	return expression.numericType
		? Object.assign(read, { numericType: expression.numericType })
		: read;
}

function parseArithmeticReader(
	cursor: SqlCursor,
	resolveColumn: (token: SqlToken) => SqlExpression,
): ArithmeticReader {
	const nesting = expressionNesting.get(cursor) ?? 0;
	if (nesting >= MAX_SQL_NESTING)
		return cursor.fail("Expression nesting is too deep");
	expressionNesting.set(cursor, nesting + 1);
	try {
		return parseArithmeticAtDepth(cursor, resolveColumn);
	} finally {
		if (nesting) expressionNesting.set(cursor, nesting);
		else expressionNesting.delete(cursor);
	}
}

function parseArithmeticAtDepth(
	cursor: SqlCursor,
	resolveColumn: (token: SqlToken) => SqlExpression,
): ArithmeticReader {
	function grouped(reader: ArithmeticReader, start: number): ArithmeticReader {
		return groupedSqlReader(cursor, reader, start);
	}
	function binary(
		depth: number,
		operators: readonly ArithmeticOperator[],
		operand: (depth: number) => ArithmeticReader,
	): ArithmeticReader {
		const start = cursor.mark();
		const operands = [operand(depth)];
		const found: ArithmeticOperator[] = [];
		const ends: number[] = [];
		for (;;) {
			const operator = arithmeticOperator(cursor.current());
			if (!operator || !operators.includes(operator)) break;
			cursor.take();
			found.push(operator);
			operands.push(operand(depth));
			ends.push(cursor.mark() - start);
		}
		const matches = groupingPrefixes(cursor, start, ends.slice(0, -1));
		const normal = combineArithmetic(operands, found);
		const read = (row: Readonly<Record<string, unknown>>): ArithmeticValue => {
			if (!matches.size) return normal(row);
			let index = 0;
			for (const matched of matches.keys()) index = matched;
			let value = arithmeticValue(readSqlColumn(row, matches.get(index)!));
			for (let next = index; next < found.length; next++)
				value = applyArithmetic(found[next]!, value, operands[next + 1]!(row));
			return value;
		};
		return grouped(
			normal.numericType ? withNumericType(read, normal.numericType) : read,
			start,
		);
	}
	function sum(depth: number): ArithmeticReader {
		return binary(depth, ["+", "-"], product);
	}
	function concatenate(depth: number): ArithmeticReader {
		const start = cursor.mark();
		const values = [sum(depth)];
		const ends: number[] = [];
		while (isConcatOperator(cursor.current())) {
			cursor.take();
			values.push(sum(depth));
			ends.push(cursor.mark() - start);
		}
		if (values.length === 1) return grouped(values[0]!, start);
		const matches = groupingPrefixes(cursor, start, ends.slice(0, -1));
		return grouped((row) => {
			let result = "";
			let index = 0;
			for (const matched of matches.keys()) index = matched;
			for (let next = index; next < values.length; next++) {
				const part =
					next === index && matches.size
						? readSqlColumn(row, matches.get(index)!)
						: values[next]!(row).value;
				if (part == null) return arithmeticValue(null);
				if (typeof part !== "string")
					throw new TableQueryError("Concatenation requires strings");
				result += part;
			}
			return arithmeticValue(result);
		}, start);
	}
	function product(depth: number): ArithmeticReader {
		return binary(depth, ["*", "/", "%"], primary);
	}
	function primary(depth: number): ArithmeticReader {
		const start = cursor.mark();
		return grouped(primaryValue(depth), start);
	}
	function primaryValue(depth: number): ArithmeticReader {
		if (depth > MAX_SQL_NESTING)
			return cursor.fail("Arithmetic nesting is too deep");
		const operator = arithmeticOperator(cursor.current());
		if (operator === "+" || operator === "-")
			return parseUnarySql(cursor, operator, () => primary(depth + 1));
		if (cursor.consumeSymbol("("))
			return parseParenthesizedSql(cursor, () =>
				parseConditionalValueReader(cursor, resolveColumn, () =>
					concatenate(depth + 1),
				),
			);
		const constructed = parseSqlConstructor(cursor, () =>
			parseConditionalValueReader(cursor, resolveColumn, () =>
				concatenate(depth + 1),
			),
		);
		if (constructed) return constructed;
		return parseSqlPrimaryValue(cursor, resolveColumn, () =>
			concatenate(depth + 1),
		);
	}
	return concatenate(0);
}

function parseSqlPrimaryValue(
	cursor: SqlCursor,
	resolveColumn: (token: SqlToken) => SqlExpression,
	operand: () => ArithmeticReader,
): ArithmeticReader {
	if (cursor.consumeKeyword("CASE")) {
		return parseCaseExpression(cursor, resolveColumn);
	}
	if (
		cursor.current()?.kind === "identifier" &&
		["CAST", "TRY_CAST"].includes(cursor.current()!.value.toUpperCase()) &&
		cursor.peek(1)?.value === "("
	) {
		return parseCastExpression(cursor, resolveColumn);
	}
	if (
		cursor.current()?.kind === "identifier" &&
		cursor.current()?.value.toUpperCase() === "EXTRACT" &&
		cursor.peek(1)?.value === "("
	) {
		return parseExtractCall(cursor, operand);
	}
	if (
		cursor.current()?.kind === "identifier" &&
		isSqlBareCurrentTimeFunction(cursor.current()!.value) &&
		cursor.peek(1)?.value !== "("
	) {
		const name = cursor.take()!.value.toUpperCase();
		return () => arithmeticValue(evaluateSqlScalar(name, []));
	}
	if (
		cursor.current()?.kind === "identifier" &&
		isSqlTimestampFunction(cursor.current()!.value) &&
		cursor.peek(1)?.value === "("
	) {
		return parseTimestampArithmeticCall(cursor, operand);
	}
	const jsonFunction = parseJsonCallIfPresent(cursor, operand, resolveColumn);
	if (jsonFunction) return jsonFunction;
	if (
		cursor.current()?.kind === "identifier" &&
		isSqlGroupingFunction(cursor.current()!.value) &&
		cursor.peek(1)?.value === "("
	)
		return parseSqlGroupingFunction(cursor);
	if (
		cursor.current()?.kind === "identifier" &&
		isSqlScalarFunction(cursor.current()!.value) &&
		cursor.peek(1)?.value === "("
	) {
		return parseScalarCall(cursor, operand, resolveColumn);
	}
	if (
		cursor.current()?.kind === "identifier" &&
		cursor.current()?.value.toUpperCase() === "COALESCE" &&
		cursor.peek(1)?.value === "("
	)
		return parseArithmeticCoalesceCall(cursor, operand);
	const token = cursor.current();
	if (!token) return cursor.fail("Expected a value");
	const literal = parseLiteralValue(cursor);
	if (literal) {
		const value = arithmeticValue(
			literal.literal,
			token?.kind === "number" && /^\d+$/u.test(token.value),
		);
		const read = () => value;
		return typeof value.value === "number" || typeof value.value === "bigint"
			? withNumericType(read, () =>
					value.integer
						? value.integerBits === 64
							? "BIGINT"
							: "INT"
						: "DOUBLE",
				)
			: read;
	}
	if (token?.kind !== "identifier" && token?.kind !== "quoted-identifier")
		return cursor.fail("Expected a column or literal");
	cursor.take();
	const read = resolveColumn(token);
	const reference = cursor.columnReferences.at(-1);
	const column =
		reference?.position === token.position
			? () => reference.column
			: (read.sqlColumn ?? (() => token.value));
	return typedReader(read, () => cursor.numericTypes.get(column()));
}

function groupingNode(
	cursor: SqlCursor,
	start: number,
): SqlGroupingContext["nodes"][number] | undefined {
	if (!cursor.groupingAllowed || cursor.inAggregate) return undefined;
	const tokens = cursor.tokensSince(start);
	if (!tokens.length) return undefined;
	const node: SqlGroupingContext["nodes"][number] = {
		tokens,
		start: tokens[0]!.position,
		end: tokens[tokens.length - 1]!.position,
	};
	cursor.grouping.nodes.push(node);
	return node;
}

function groupedSqlReader(
	cursor: SqlCursor,
	reader: ArithmeticReader,
	start: number,
): ArithmeticReader {
	const node = groupingNode(cursor, start);
	if (!node) return reader;
	const result = (row: Readonly<Record<string, unknown>>) => {
		return node.column
			? arithmeticValue(readSqlColumn(row, node.column))
			: reader(row);
	};
	return reader.numericType
		? withNumericType(result, reader.numericType)
		: result;
}

function parseUnarySql(
	cursor: SqlCursor,
	operator: "+" | "-",
	operand: () => ArithmeticReader,
): ArithmeticReader {
	const next = cursor.peek(1);
	if (next?.kind === "number") {
		cursor.take();
		cursor.take();
		const value = projectionNumber(`${operator}${next.value}`);
		return () => arithmeticValue(value, /^\d+$/u.test(next.value));
	}
	cursor.take();
	const value = operand();
	return withNumericType(
		(row) => {
			const input = value(row);
			if (isSqlDecimal(input.value))
				return arithmeticValue(
					operator === "-"
						? { ...input.value, unscaled: -input.value.unscaled }
						: input.value,
					false,
				);
			return applyArithmetic(operator, arithmeticValue(0, true), input);
		},
		() => value.numericType?.(),
	);
}

function parseParenthesizedSql(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader {
	if (startsSqlSubquery(cursor)) {
		if (!cursor.scalarSubquery)
			return cursor.fail("Scalar subqueries are not supported here");
		const value = cursor.scalarSubquery();
		if (!cursor.consumeSymbol(")")) return cursor.fail("Expected )");
		return typedReader(value, value.numericType ?? (() => undefined));
	}
	const values = [operand()];
	while (cursor.consumeSymbol(",")) values.push(operand());
	if (!cursor.consumeSymbol(")")) return cursor.fail("Expected )");
	return values.length === 1
		? values[0]!
		: (row) => arithmeticValue(sqlRow(values.map((value) => value(row).value)));
}

function sqlRow(values: readonly unknown[]): Readonly<Record<string, unknown>> {
	return Object.fromEntries(
		values.map((value, index) => [`f${index}`, value ?? null]),
	);
}

function parseSqlConstructor(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader | undefined {
	const token = cursor.current();
	if (token?.kind !== "identifier") return undefined;
	const kind = token.value.toUpperCase();
	const bracket = kind === "ARRAY" || kind === "MAP";
	if (
		(!bracket && kind !== "ROW") ||
		cursor.peek(1)?.value !== (bracket ? "[" : "(")
	)
		return undefined;
	cursor.take();
	cursor.take();
	const close = bracket ? "]" : ")";
	const values: ArithmeticReader[] = [];
	if (!cursor.consumeSymbol(close)) {
		do values.push(operand());
		while (cursor.consumeSymbol(","));
		if (!cursor.consumeSymbol(close)) return cursor.fail(`Expected ${close}`);
	}
	if (kind === "MAP" && values.length % 2)
		return cursor.fail("MAP requires key/value pairs");
	return (row) => {
		const elements = values.map((value) => value(row).value);
		if (kind === "ROW") return arithmeticValue(sqlRow(elements));
		if (kind === "MAP")
			return arithmeticValue(
				evaluateSqlScalar("MAP_FROM_ARRAYS", [
					elements.filter((_, index) => index % 2 === 0),
					elements.filter((_, index) => index % 2 === 1),
				]),
			);
		return arithmeticValue(elements);
	};
}

function parseJsonConstructorIfPresent(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader | undefined {
	if (cursor.current()?.kind !== "identifier" || cursor.peek(1)?.value !== "(")
		return undefined;
	const name = cursor.current()!.value.toUpperCase();
	if (name === "JSON_ARRAY") return parseJsonArrayCall(cursor, operand);
	if (name === "JSON_OBJECT") return parseJsonObjectCall(cursor, operand);
	return undefined;
}

function parseJsonCallIfPresent(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
	resolveColumn: (token: SqlToken) => SqlExpression,
): ArithmeticReader | undefined {
	const jsonQuery = parseJsonQueryIfPresent(cursor, operand);
	if (jsonQuery) return jsonQuery;
	const jsonValue = parseJsonValueIfPresent(cursor, operand, resolveColumn);
	if (jsonValue) return jsonValue;
	const jsonExists = parseJsonExistsIfPresent(cursor, operand);
	return jsonExists ?? parseJsonConstructorIfPresent(cursor, operand);
}

function parseJsonConstructorValue(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader {
	if (
		cursor.current()?.kind !== "identifier" ||
		cursor.current()?.value.toUpperCase() !== "JSON" ||
		cursor.peek(1)?.value !== "("
	)
		return operand();
	cursor.take();
	cursor.take();
	const value = operand();
	if (!cursor.consumeSymbol(")")) return cursor.fail("Expected ) after JSON");
	return (row) => {
		const jsonText = value(row).value;
		if (jsonText == null || (typeof jsonText === "string" && !jsonText.trim()))
			return arithmeticValue(null, false);
		if (typeof jsonText !== "string")
			throw new TableQueryError("JSON requires a string");
		return arithmeticJsonVariantValue(normalizeSqlJsonText(jsonText));
	};
}

interface ParsedSqlJsonQueryBehavior {
	readonly clause: "EMPTY" | "ERROR";
	readonly behavior: SqlJsonQueryBehavior;
}

function parseJsonQueryBehavior(
	cursor: SqlCursor,
): ParsedSqlJsonQueryBehavior | undefined {
	let mode: SqlJsonQueryBehavior["mode"];
	if (cursor.consumeKeyword("NULL")) mode = "NULL";
	else if (cursor.consumeKeyword("ERROR")) mode = "ERROR";
	else if (cursor.consumeKeyword("EMPTY")) {
		if (cursor.consumeKeyword("ARRAY")) mode = "EMPTY_ARRAY";
		else if (cursor.consumeKeyword("OBJECT")) mode = "EMPTY_OBJECT";
		else
			return cursor.fail("Expected ARRAY or OBJECT after EMPTY in JSON_QUERY");
	} else return undefined;
	if (!cursor.consumeKeyword("ON"))
		return cursor.fail("Expected ON EMPTY or ON ERROR in JSON_QUERY");
	let clause: "EMPTY" | "ERROR";
	if (cursor.consumeKeyword("EMPTY")) clause = "EMPTY";
	else if (cursor.consumeKeyword("ERROR")) clause = "ERROR";
	else return cursor.fail("Expected EMPTY or ERROR in JSON_QUERY");
	return { clause, behavior: { mode } };
}

function parseJsonQueryReturningType(
	cursor: SqlCursor,
): SqlJsonQueryReturnType {
	if (
		cursor.current()?.kind === "identifier" &&
		cursor.current()?.value.toUpperCase() === "ARRAY"
	) {
		cursor.take();
		if (
			cursor.current()?.kind !== "operator" ||
			cursor.current()?.value !== "<"
		)
			return cursor.fail("Expected < after ARRAY in JSON_QUERY RETURNING type");
		cursor.take();
		const elementType = parseJsonValueReturningType(cursor);
		if (
			cursor.current()?.kind !== "operator" ||
			cursor.current()?.value !== ">"
		)
			return cursor.fail("Expected > after ARRAY element type in JSON_QUERY");
		cursor.take();
		return { kind: "array", elementType };
	}
	const type = parseJsonValueReturningType(cursor);
	if (type.kind !== "string")
		return cursor.fail("JSON_QUERY RETURNING supports STRING or ARRAY types");
	return { kind: "string", sqlType: type };
}

function parseJsonQueryWrapper(
	cursor: SqlCursor,
): SqlJsonQueryWrapper | undefined {
	if (cursor.consumeKeyword("WITHOUT")) {
		cursor.consumeKeyword("ARRAY");
		if (!cursor.consumeKeyword("WRAPPER"))
			return cursor.fail("Expected WRAPPER after WITHOUT in JSON_QUERY");
		return "WITHOUT_ARRAY";
	}
	if (!cursor.consumeKeyword("WITH")) return undefined;
	const conditional = cursor.consumeKeyword("CONDITIONAL");
	if (!conditional) cursor.consumeKeyword("UNCONDITIONAL");
	cursor.consumeKeyword("ARRAY");
	if (!cursor.consumeKeyword("WRAPPER"))
		return cursor.fail("Expected WRAPPER after WITH in JSON_QUERY");
	return conditional ? "CONDITIONAL_ARRAY" : "UNCONDITIONAL_ARRAY";
}

function parseJsonQueryIfPresent(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader | undefined {
	if (
		cursor.current()?.kind !== "identifier" ||
		cursor.current()?.value.toUpperCase() !== "JSON_QUERY" ||
		cursor.peek(1)?.value !== "("
	)
		return undefined;
	cursor.take();
	cursor.take();
	const jsonValue = operand();
	if (!cursor.consumeSymbol(","))
		return cursor.fail("Expected , after JSON_QUERY input");
	const path = operand();
	let returnType: SqlJsonQueryReturnType = { kind: "string" };
	let wrapper: SqlJsonQueryWrapper = "WITHOUT_ARRAY";
	let onEmpty: SqlJsonQueryBehavior = { mode: "NULL" };
	let onError: SqlJsonQueryBehavior = { mode: "NULL" };
	let returningSpecified = false;
	let wrapperSpecified = false;
	let emptySpecified = false;
	let errorSpecified = false;
	while (cursor.current()?.value !== ")") {
		if (cursor.consumeKeyword("RETURNING")) {
			if (returningSpecified)
				return cursor.fail("RETURNING specified more than once in JSON_QUERY");
			returningSpecified = true;
			returnType = parseJsonQueryReturningType(cursor);
			continue;
		}
		const option = cursor.current()?.value.toUpperCase();
		if (option === "WITHOUT" || option === "WITH") {
			if (wrapperSpecified)
				return cursor.fail("Wrapper specified more than once in JSON_QUERY");
			wrapperSpecified = true;
			wrapper = parseJsonQueryWrapper(cursor)!;
			continue;
		}
		const behavior = parseJsonQueryBehavior(cursor);
		if (!behavior) return cursor.fail("Expected a JSON_QUERY option");
		if (behavior.clause === "EMPTY") {
			if (emptySpecified)
				return cursor.fail("ON EMPTY specified more than once in JSON_QUERY");
			emptySpecified = true;
			onEmpty = behavior.behavior;
		} else {
			if (errorSpecified)
				return cursor.fail("ON ERROR specified more than once in JSON_QUERY");
			errorSpecified = true;
			onError = behavior.behavior;
		}
	}
	if (!cursor.consumeSymbol(")"))
		return cursor.fail("Expected ) after JSON_QUERY");
	return (row) =>
		arithmeticValue(
			evaluateSqlJsonQuery(
				jsonValue(row).value,
				path(row).value,
				returnType,
				wrapper,
				onEmpty,
				onError,
			),
			false,
		);
}

interface ParsedSqlJsonValueBehavior {
	readonly clause: "EMPTY" | "ERROR";
	readonly mode: SqlJsonValueBehavior["mode"];
	readonly defaultValue?: ArithmeticReader;
}

function parseJsonValueBehavior(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
	resolveColumn: (token: SqlToken) => SqlExpression,
): ParsedSqlJsonValueBehavior | undefined {
	let mode: SqlJsonValueBehavior["mode"];
	let defaultValue: ArithmeticReader | undefined;
	if (cursor.consumeKeyword("NULL")) mode = "NULL";
	else if (cursor.consumeKeyword("ERROR")) mode = "ERROR";
	else if (cursor.consumeKeyword("DEFAULT")) {
		mode = "DEFAULT";
		defaultValue = parseConditionalValueReader(cursor, resolveColumn, operand);
	} else return undefined;
	if (!cursor.consumeKeyword("ON"))
		return cursor.fail("Expected ON EMPTY or ON ERROR in JSON_VALUE");
	let clause: "EMPTY" | "ERROR";
	if (cursor.consumeKeyword("EMPTY")) clause = "EMPTY";
	else if (cursor.consumeKeyword("ERROR")) clause = "ERROR";
	else return cursor.fail("Expected EMPTY or ERROR in JSON_VALUE");
	return {
		clause,
		mode,
		...(defaultValue === undefined ? {} : { defaultValue }),
	};
}

function parseJsonValueReturningType(cursor: SqlCursor): SqlCastType {
	const token = cursor.take();
	if (token?.kind !== "identifier")
		return cursor.fail("Expected a RETURNING type in JSON_VALUE");
	let name = token.value.toUpperCase();
	if (name === "DOUBLE") cursor.consumeKeyword("PRECISION");
	if (name === "CHARACTER" && cursor.consumeKeyword("VARYING"))
		name = "VARCHAR";
	const supported = new Set([
		"STRING",
		"VARCHAR",
		"BOOLEAN",
		"TINYINT",
		"SMALLINT",
		"INT",
		"INTEGER",
		"BIGINT",
		"FLOAT",
		"REAL",
		"DOUBLE",
		"DECIMAL",
		"DEC",
		"NUMERIC",
	]);
	if (!supported.has(name))
		return cursor.fail(`Unsupported JSON_VALUE RETURNING type ${name}`);
	const parameters: number[] = [];
	if (cursor.consumeSymbol("(")) {
		do {
			const parameter = cursor.take();
			if (
				parameter?.kind !== "number" ||
				!/^[0-9]+$/u.test(parameter.value) ||
				!Number.isSafeInteger(Number(parameter.value))
			)
				return cursor.fail("Expected a type parameter in JSON_VALUE");
			parameters.push(Number(parameter.value));
		} while (cursor.consumeSymbol(","));
		if (!cursor.consumeSymbol(")"))
			return cursor.fail("Expected ) after JSON_VALUE type parameters");
	}
	const type = sqlCastType(name, parameters);
	if (!type)
		return cursor.fail(`Unsupported JSON_VALUE RETURNING type ${name}`);
	return type;
}

function parseJsonValueIfPresent(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
	resolveColumn: (token: SqlToken) => SqlExpression,
): ArithmeticReader | undefined {
	if (
		cursor.current()?.kind !== "identifier" ||
		cursor.current()?.value.toUpperCase() !== "JSON_VALUE" ||
		cursor.peek(1)?.value !== "("
	)
		return undefined;
	cursor.take();
	cursor.take();
	const jsonValue = operand();
	if (!cursor.consumeSymbol(","))
		return cursor.fail("Expected , after JSON_VALUE input");
	const path = operand();
	let returningType = sqlCastType("STRING", [])!;
	let returningSpecified = false;
	let onEmpty: ParsedSqlJsonValueBehavior = { clause: "EMPTY", mode: "NULL" };
	let onError: ParsedSqlJsonValueBehavior = { clause: "ERROR", mode: "NULL" };
	let sawEmpty = false;
	let sawError = false;
	while (cursor.current()?.value !== ")") {
		if (cursor.consumeKeyword("RETURNING")) {
			if (returningSpecified)
				return cursor.fail("RETURNING specified more than once in JSON_VALUE");
			returningSpecified = true;
			returningType = parseJsonValueReturningType(cursor);
			continue;
		}
		const behavior = parseJsonValueBehavior(cursor, operand, resolveColumn);
		if (!behavior) return cursor.fail("Expected a JSON_VALUE option");
		if (behavior.clause === "EMPTY") {
			if (sawEmpty)
				return cursor.fail("ON EMPTY specified more than once in JSON_VALUE");
			sawEmpty = true;
			onEmpty = behavior;
		} else {
			if (sawError)
				return cursor.fail("ON ERROR specified more than once in JSON_VALUE");
			sawError = true;
			onError = behavior;
		}
	}
	if (!cursor.consumeSymbol(")"))
		return cursor.fail("Expected ) after JSON_VALUE");
	const behaviorForRow = (
		behavior: ParsedSqlJsonValueBehavior,
		row: Readonly<Record<string, unknown>>,
	): SqlJsonValueBehavior => ({
		mode: behavior.mode,
		...(behavior.defaultValue === undefined
			? {}
			: { defaultValue: () => behavior.defaultValue!(row).value }),
	});
	return (row) => {
		const result = evaluateSqlJsonValue(
			jsonValue(row).value,
			path(row).value,
			returningType,
			behaviorForRow(onEmpty, row),
			behaviorForRow(onError, row),
		);
		return arithmeticValue(
			result,
			returningType.kind === "integer",
			returningType.kind === "integer" ? returningType.bits : undefined,
		);
	};
}

function parseJsonExistsIfPresent(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader | undefined {
	if (
		cursor.current()?.kind !== "identifier" ||
		cursor.current()?.value.toUpperCase() !== "JSON_EXISTS" ||
		cursor.peek(1)?.value !== "("
	)
		return undefined;
	cursor.take();
	cursor.take();
	const jsonValue = operand();
	if (!cursor.consumeSymbol(","))
		return cursor.fail("Expected , after JSON_EXISTS input");
	const path = operand();
	let errorBehavior: SqlJsonExistsOnError = "FALSE";
	for (const behavior of ["TRUE", "FALSE", "UNKNOWN", "ERROR"] as const) {
		if (!cursor.consumeKeyword(behavior)) continue;
		errorBehavior = behavior;
		if (!cursor.consumeKeyword("ON") || !cursor.consumeKeyword("ERROR"))
			return cursor.fail("Expected ON ERROR in JSON_EXISTS");
		break;
	}
	if (!cursor.consumeSymbol(")"))
		return cursor.fail("Expected ) after JSON_EXISTS");
	return (row) =>
		arithmeticValue(
			evaluateSqlJsonExists(
				jsonValue(row).value,
				path(row).value,
				errorBehavior,
			),
			false,
		);
}

function parseArithmeticCoalesceCall(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader {
	cursor.take();
	cursor.take();
	const operands = [operand()];
	while (cursor.consumeSymbol(",")) operands.push(operand());
	if (operands.length < 2 || !cursor.consumeSymbol(")"))
		return cursor.fail("COALESCE requires at least two operands");
	return commonTypeReader(operands, (row) => {
		const nulls: ArithmeticValue[] = [];
		for (const read of operands) {
			const value = read(row);
			if (value.value != null) return value;
			nulls.push(value);
		}
		return arithmeticValue(null, false, widerIntegerBits(...nulls));
	});
}

function parseExtractCall(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader {
	cursor.take();
	if (!cursor.consumeSymbol("("))
		return cursor.fail("Expected ( after EXTRACT");
	const unit = cursor.parseIdentifier().toUpperCase();
	if (!isSqlDatePart(unit))
		return cursor.fail(`Unsupported date or time field ${unit}`);
	if (!cursor.consumeKeyword("FROM"))
		return cursor.fail("Expected FROM in EXTRACT");
	const value = operand();
	if (!cursor.consumeSymbol(")"))
		return cursor.fail("Expected ) after EXTRACT");
	return (row) => {
		const input = value(row).value;
		return arithmeticValue(
			input == null ? null : extractSqlDatePart(unit, input),
		);
	};
}

function isSqlTimestampFunction(name: string): boolean {
	return ["TIMESTAMPADD", "TIMESTAMPDIFF"].includes(name.toUpperCase());
}

function isSqlBareCurrentTimeFunction(name: string): boolean {
	return [
		"CURRENT_DATE",
		"CURRENT_TIME",
		"CURRENT_TIMESTAMP",
		"LOCALTIME",
		"LOCALTIMESTAMP",
	].includes(name.toUpperCase());
}

function parseTimestampArithmeticCall(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader {
	const name = cursor.take()!.value.toUpperCase();
	if (!cursor.consumeSymbol("(")) return cursor.fail("Expected (");
	const token = cursor.take();
	if (token?.kind !== "identifier")
		return cursor.fail(`Expected a time unit in ${name}`);
	const unit = sqlTimestampUnit(token.value);
	if (!unit) return cursor.fail(`Unsupported time unit ${token.value}`);
	if (!cursor.consumeSymbol(","))
		return cursor.fail(`Expected , after time unit in ${name}`);
	const first = operand();
	if (!cursor.consumeSymbol(",")) return cursor.fail(`Expected , in ${name}`);
	const second = operand();
	if (!cursor.consumeSymbol(")"))
		return cursor.fail(`Expected ) after ${name}`);
	return (row) => {
		const firstValue = first(row).value;
		const secondValue = second(row).value;
		if (firstValue == null || secondValue == null) return arithmeticValue(null);
		return arithmeticValue(
			name === "TIMESTAMPADD"
				? addSqlTimestamp(unit, firstValue, secondValue)
				: diffSqlTimestamp(unit, firstValue, secondValue),
		);
	};
}

type SqlJsonNullPolicy = "NULL" | "ABSENT";

function startsSqlJsonNullPolicy(cursor: SqlCursor): boolean {
	return (
		["NULL", "ABSENT"].includes(cursor.current()?.value.toUpperCase() ?? "") &&
		cursor.peek(1)?.value.toUpperCase() === "ON"
	);
}

function parseSqlJsonNullPolicy(
	cursor: SqlCursor,
	fallback: SqlJsonNullPolicy,
): SqlJsonNullPolicy {
	if (!startsSqlJsonNullPolicy(cursor)) return fallback;
	const policy = cursor.take()!.value.toUpperCase() as SqlJsonNullPolicy;
	if (!cursor.consumeKeyword("ON") || !cursor.consumeKeyword("NULL"))
		return cursor.fail("Expected ON NULL in JSON constructor");
	return policy;
}

function parseJsonArrayCall(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader {
	cursor.take();
	if (!cursor.consumeSymbol("(")) return cursor.fail("Expected (");
	const values: ArithmeticReader[] = [];
	let policy: SqlJsonNullPolicy = "ABSENT";
	if (!cursor.consumeSymbol(")")) {
		if (!startsSqlJsonNullPolicy(cursor)) {
			values.push(parseJsonConstructorValue(cursor, operand));
			while (cursor.consumeSymbol(","))
				values.push(parseJsonConstructorValue(cursor, operand));
		}
		policy = parseSqlJsonNullPolicy(cursor, policy);
		if (!cursor.consumeSymbol(")"))
			return cursor.fail("Expected ) after JSON_ARRAY");
	}
	return (row) => {
		const elements: string[] = [];
		for (const read of values) {
			const value = read(row);
			if (value.value == null) {
				if (policy === "NULL") elements.push("null");
			} else elements.push(serializeJsonArgument(value));
		}
		return arithmeticJsonValue(`[${elements.join(",")}]`);
	};
}

function parseJsonObjectCall(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
): ArithmeticReader {
	cursor.take();
	if (!cursor.consumeSymbol("(")) return cursor.fail("Expected (");
	const pairs: { key: ArithmeticReader; value: ArithmeticReader }[] = [];
	let policy: SqlJsonNullPolicy = "NULL";
	if (!cursor.consumeSymbol(")")) {
		if (!startsSqlJsonNullPolicy(cursor)) {
			do {
				cursor.consumeKeyword("KEY");
				const key = operand();
				if (
					!cursor.consumeKeyword("VALUE") &&
					!cursor.consumeSymbol(":") &&
					!cursor.consumeSymbol(",")
				)
					return cursor.fail("Expected VALUE after JSON_OBJECT key");
				pairs.push({
					key,
					value: parseJsonConstructorValue(cursor, operand),
				});
			} while (cursor.consumeSymbol(","));
		}
		policy = parseSqlJsonNullPolicy(cursor, policy);
		if (!cursor.consumeSymbol(")"))
			return cursor.fail("Expected ) after JSON_OBJECT");
	}
	return (row) => {
		const fields = new Map<string, string>();
		for (const pair of pairs) {
			const key = pair.key(row).value;
			if (typeof key !== "string")
				throw new TableQueryError("JSON_OBJECT keys must be strings");
			const value = pair.value(row);
			if (value.value == null && policy === "ABSENT") {
				fields.delete(key);
				continue;
			}
			fields.set(
				key,
				value.value == null ? "null" : serializeJsonArgument(value),
			);
		}
		const properties = [...fields.entries()]
			.sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))
			.map(([key, value]) => `${JSON.stringify(key)}:${value}`);
		return arithmeticJsonValue(`{${properties.join(",")}}`);
	};
}

function parseScalarCall(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
	resolveColumn: (token: SqlToken) => SqlExpression,
): ArithmeticReader {
	const { name, args, firstArgumentTokens, trimSyntax } = parseScalarArguments(
		cursor,
		operand,
		resolveColumn,
	);
	if (name === "TRIM" && args.length === 2 && !trimSyntax)
		return cursor.fail("Expected FROM in TRIM");
	const [min, max] = sqlScalarArity(name);
	if (args.length < min || args.length > max)
		return cursor.fail(`Invalid argument count for ${name}`);
	if (name === "JSON_STRING")
		return (row) => {
			const value = args[0]!(row);
			return value.value == null
				? arithmeticValue(null, false)
				: arithmeticValue(serializeJsonArgument(value), false);
		};
	if (name === "IF")
		return commonTypeReader(args.slice(1), (row) => {
			const condition = args[0]!(row).value;
			if (condition != null && typeof condition !== "boolean")
				throw new TableQueryError("IF condition must be boolean");
			return args[condition === true ? 1 : 2]!(row);
		});
	if (name === "IFNULL")
		return commonTypeReader(args, (row) => {
			const value = args[0]!(row);
			return value.value == null ? args[1]!(row) : value;
		});
	if (name === "RAND" || name === "RAND_INTEGER") {
		const hasSeed =
			(name === "RAND" && args.length === 1) ||
			(name === "RAND_INTEGER" && args.length === 2);
		const literalSeed = hasSeed && isSqlIntegerLiteral(firstArgumentTokens);
		let unseededRandom: JavaRandom | undefined;
		let literalSeededRandom: JavaRandom | undefined;
		const randomForSeed = (seed: number): JavaRandom => {
			if (!literalSeed) return new JavaRandom(seed);
			if (!literalSeededRandom) literalSeededRandom = new JavaRandom(seed);
			return literalSeededRandom;
		};
		const int32 = (argument: ArithmeticValue, label: string): number => {
			const value = argument.value;
			if (
				!argument.integer ||
				typeof value !== "number" ||
				!Number.isInteger(value) ||
				value < -2147483648 ||
				value > 2147483647
			)
				throw new TableQueryError(
					`${name} argument ${label} must be a 32-bit integer`,
				);
			return value;
		};
		const randomWithoutSeed = () =>
			(unseededRandom ??= new JavaRandom(randomSeed()));
		return (row) => {
			const values = args.map((arg) => arg(row));
			if (values.some((value) => value.value == null))
				return arithmeticValue(null, false);
			if (name === "RAND") {
				const seed = values.length ? int32(values[0]!, "seed") : undefined;
				return arithmeticValue(
					(seed === undefined
						? randomWithoutSeed()
						: randomForSeed(seed)
					).nextDouble(),
					false,
				);
			}
			const seed = values.length === 2 ? int32(values[0]!, "seed") : undefined;
			const bound = int32(values[values.length - 1]!, "bound");
			if (bound <= 0)
				throw new TableQueryError("RAND_INTEGER bound must be positive");
			return arithmeticValue(
				(seed === undefined
					? randomWithoutSeed()
					: randomForSeed(seed)
				).nextInt(bound),
				true,
				32,
			);
		};
	}
	return withNumericType(
		(row) => {
			const result = evaluateScalarCall(
				name,
				args.map((arg) => arg(row)),
			);
			return name === "TO_DATE" ? { ...result, dateOnly: true } : result;
		},
		() => scalarCallNumericType(name, args),
	);
}

function scalarCallNumericType(
	name: string,
	args: readonly ArithmeticReader[],
): SqlNumericType | undefined {
	if (floatingScalarFunctions.has(name)) return "DOUBLE";
	const types = args.map((arg) => arg.numericType?.());
	if (name === "GREATEST" || name === "LEAST")
		return types.reduce(widerSqlNumericType);
	if (name === "MOD") return widerSqlNumericType(types[0], types[1]);
	return name === "NULLIF" || integerScalarFunctions.has(name)
		? types[0]
		: undefined;
}

function parseScalarArguments(
	cursor: SqlCursor,
	operand: () => ArithmeticReader,
	resolveColumn: (token: SqlToken) => SqlExpression,
): {
	name: string;
	args: ArithmeticReader[];
	firstArgumentTokens: readonly SqlToken[];
	trimSyntax: boolean;
} {
	let name = cursor.take()!.value.toUpperCase();
	if (!cursor.consumeSymbol("(")) return cursor.fail("Expected (");
	const args: ArithmeticReader[] = [];
	let firstArgumentTokens: readonly SqlToken[] = [];
	let trimMode: string | undefined;
	let trimSyntax = false;
	if (name === "TRIM") {
		for (const mode of ["BOTH", "LEADING", "TRAILING"]) {
			if (cursor.consumeKeyword(mode)) {
				trimMode = mode;
				break;
			}
		}
	}
	if (name === "IF") {
		const condition = parseCondition(cursor, resolveColumn);
		args.push((row) => arithmeticValue(condition(row)));
		if (!cursor.consumeSymbol(","))
			return cursor.fail("Expected , after IF condition");
		args.push(parseConditionalValueReader(cursor, resolveColumn, operand));
		if (!cursor.consumeSymbol(","))
			return cursor.fail("Expected , after IF true value");
		args.push(parseConditionalValueReader(cursor, resolveColumn, operand));
		if (!cursor.consumeSymbol(")")) return cursor.fail("Expected ) after IF");
	} else if (!cursor.consumeSymbol(")")) {
		const trimFrom = name === "TRIM" && cursor.consumeKeyword("FROM");
		const firstArgumentStart = cursor.mark();
		const first = trimFrom ? () => arithmeticValue(" ") : operand();
		firstArgumentTokens = cursor.tokensSince(firstArgumentStart);
		if (name === "OVERLAY" && cursor.consumeKeyword("PLACING")) {
			args.push(first, operand());
			if (!cursor.consumeKeyword("FROM"))
				return cursor.fail("Expected FROM in OVERLAY");
			args.push(operand());
			if (cursor.consumeKeyword("FOR")) args.push(operand());
		} else if (name === "SUBSTRING" && cursor.consumeKeyword("FROM")) {
			args.push(first, operand());
			if (cursor.consumeKeyword("FOR")) args.push(operand());
		} else if (name === "POSITION" && cursor.consumeKeyword("IN")) {
			args.push(first, operand());
			if (cursor.consumeKeyword("FROM")) args.push(operand());
		} else if (
			name === "TRIM" &&
			(trimFrom || trimMode || cursor.current()?.value.toUpperCase() === "FROM")
		) {
			trimSyntax = true;
			if (!trimFrom && !cursor.consumeKeyword("FROM"))
				return cursor.fail("Expected FROM in TRIM");
			args.push(operand(), first);
			if (trimMode === "LEADING") name = "LTRIM";
			if (trimMode === "TRAILING") name = "RTRIM";
		} else {
			args.push(first);
			while (cursor.consumeSymbol(",")) {
				const argumentStart = cursor.mark();
				args.push(operand());
				const tokens = cursor.tokensSince(argumentStart);
				if (
					args.length === 2 &&
					["REGEXP", "REGEXP_EXTRACT", "REGEXP_REPLACE"].includes(name) &&
					tokens.length === 1 &&
					tokens[0]!.kind === "string" &&
					!isSqlRegexPatternValid(tokens[0]!.value)
				)
					throw new TableQueryError(
						"Invalid regular expression",
						tokens[0]!.position,
					);
			}
		}
		if (!cursor.consumeSymbol(")")) return cursor.fail("Expected )");
	}
	return { name, args, firstArgumentTokens, trimSyntax };
}

function isSqlIntegerLiteral(tokens: readonly SqlToken[]): boolean {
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

const int32ScalarArguments: Readonly<Record<string, readonly number[]>> = {
	SUBSTRING: [1, 2],
	SUBSTR: [1, 2],
	LEFT: [1],
	RIGHT: [1],
	LPAD: [1],
	RPAD: [1],
	INSTR: [2, 3],
	LOCATE: [2],
	POSITION: [2],
	SPLIT_INDEX: [2],
	REPEAT: [1],
	ROUND: [1],
	TRUNCATE: [1],
	REGEXP_EXTRACT: [2],
};

function isInt32Argument(argument: ArithmeticValue): boolean {
	return (
		argument.integerBits !== 64 &&
		(argument.value == null ||
			(argument.integer &&
				typeof argument.value === "number" &&
				Number.isInteger(argument.value) &&
				argument.value >= -2147483648 &&
				argument.value <= 2147483647))
	);
}

function commonDecimalResult(
	best: ArithmeticValue,
	args: readonly ArithmeticValue[],
): ArithmeticValue | undefined {
	if (!args.some((arg) => isSqlDecimal(arg.value))) return undefined;
	const decimals = args.map(decimalOperand);
	if (!decimals.every((value): value is SqlDecimal => value !== undefined))
		return undefined;
	const scale = Math.max(...decimals.map((value) => value.scale));
	const whole = Math.max(
		...decimals.map((value) => value.precision - value.scale),
	);
	const resultScale = Math.min(scale, 38 - whole);
	return arithmeticValue(
		sqlDecimal(
			best.value as SqlDecimal | number | bigint,
			whole + resultScale,
			resultScale,
		),
		false,
	);
}

/** Numeric functions whose result has the type of their first argument. */
const integerScalarFunctions: ReadonlySet<string> = new Set([
	"ABS",
	"CEIL",
	"CEILING",
	"FLOOR",
	"ROUND",
	"TRUNCATE",
	"MOD",
	"SIGN",
]);

/** Numeric functions that always return a floating-point number. */
const floatingScalarFunctions: ReadonlySet<string> = new Set([
	"SQRT",
	"EXP",
	"LN",
	"LOG",
	"LOG10",
	"LOG2",
	"SIN",
	"COS",
	"TAN",
	"ASIN",
	"ACOS",
	"ATAN",
	"ATAN2",
	"SINH",
	"COSH",
	"TANH",
	"COT",
	"DEGREES",
	"RADIANS",
	"POWER",
	"PI",
	"E",
]);

function evaluateScalarCall(
	name: string,
	args: readonly ArithmeticValue[],
): ArithmeticValue {
	for (const index of int32ScalarArguments[name] ?? []) {
		const argument = args[index];
		if (argument && !isInt32Argument(argument))
			throw new TableQueryError(
				`${name} argument ${index + 1} must be a 32-bit integer`,
			);
	}
	if (
		name === "ELT" &&
		args[0]!.value != null &&
		(!args[0]!.integer ||
			(typeof args[0]!.value !== "number" &&
				typeof args[0]!.value !== "bigint"))
	)
		throw new TableQueryError("ELT index must be an integer");
	if (
		name === "REGEXP_EXTRACT_ALL" &&
		args[2]?.value != null &&
		!args[2].integer
	)
		throw new TableQueryError(
			"REGEXP_EXTRACT_ALL group index must be an integer",
		);
	if (name === "CHR" && args[0]!.value != null && !args[0]!.integer)
		throw new TableQueryError("CHR num must be an integer");
	if (
		name === "BIN" &&
		args[0]!.value != null &&
		(!args[0]!.integer ||
			(typeof args[0]!.value !== "number" &&
				typeof args[0]!.value !== "bigint"))
	)
		throw new TableQueryError("BIN num must be an integer");
	if (
		name === "HEX" &&
		args[0]!.value != null &&
		typeof args[0]!.value !== "string" &&
		(!args[0]!.integer ||
			(typeof args[0]!.value !== "number" &&
				typeof args[0]!.value !== "bigint"))
	)
		throw new TableQueryError("HEX expr must be an integer or string");
	if (name === "OVERLAY") {
		for (const arg of args.slice(2)) {
			if (
				arg.value != null &&
				(!arg.integer ||
					(typeof arg.value !== "number" && typeof arg.value !== "bigint"))
			)
				throw new TableQueryError("OVERLAY pos and len must be integers");
		}
	}
	if (name === "INSTR") {
		const occurrence = args[3]?.value;
		if (typeof occurrence === "number" && occurrence < 1)
			throw new TableQueryError("INSTR occurrence must be positive");
	}
	if (name === "NULLIF") {
		return compareValues("=", args[0]!.value, args[1]!.value) === true
			? arithmeticValue(null, false, args[0]!.integerBits)
			: args[0]!;
	}
	if (name === "GREATEST" || name === "LEAST") {
		if (args.some((arg) => arg.value == null))
			return arithmeticValue(null, false, widerIntegerBits(...args));
		const best = args
			.slice(1)
			.reduce(
				(best, arg) =>
					compareValues(
						name === "GREATEST" ? ">" : "<",
						arg.value,
						best.value,
					) === true
						? arg
						: best,
				args[0]!,
			);
		const decimal = commonDecimalResult(best, args);
		if (decimal) return decimal;
		return arithmeticValue(
			best.value,
			args.every((arg) => arg.integer),
			widerIntegerBits(...args),
		);
	}
	if (name === "SIGN" && [8, 16].includes(args[0]!.integerBits ?? 32))
		throw new TableQueryError("SIGN does not support TINYINT or SMALLINT");
	const preservesMinimum = name === "ABS" && isMinimumInteger(args[0]!);
	const value = evaluateSqlScalar(
		name,
		args.map((arg) => arg.value),
	);
	const preserveInteger = integerScalarFunctions.has(name);
	const floating = floatingScalarFunctions.has(name);
	const integerArguments = name === "MOD" ? args.slice(0, 2) : args.slice(0, 1);
	const integerBits =
		preserveInteger && name !== "MOD"
			? args[0]?.integerBits
			: preserveInteger
				? widerIntegerBits(...integerArguments)
				: undefined;
	return arithmeticValue(
		preservesMinimum ? args[0]!.value : value,
		floating
			? false
			: preserveInteger
				? args[0]?.integer && (name !== "MOD" || args[1]?.integer)
				: undefined,
		integerBits,
	);
}

function parseCaseExpression(
	cursor: SqlCursor,
	resolveColumn: (token: SqlToken) => SqlExpression,
): ArithmeticReader {
	const simple =
		cursor.current()?.kind === "identifier" &&
		cursor.current()?.value.toUpperCase() === "WHEN"
			? undefined
			: parseArithmeticExpression(cursor, resolveColumn);
	const branches: {
		matches: SqlPredicateExpression;
		result: ArithmeticReader;
	}[] = [];
	while (cursor.consumeKeyword("WHEN")) {
		let matches: SqlPredicateExpression;
		if (simple) {
			const values = [parseArithmeticExpression(cursor, resolveColumn)];
			while (cursor.consumeSymbol(","))
				values.push(parseArithmeticExpression(cursor, resolveColumn));
			matches = (row) => {
				const value = simple(row);
				return values.some(
					(candidate) => compareValues("=", value, candidate(row)) === true,
				);
			};
		} else matches = parseCondition(cursor, resolveColumn);
		if (!cursor.consumeKeyword("THEN")) return cursor.fail("Expected THEN");
		branches.push({
			matches,
			result: parseConditionalValueReader(cursor, resolveColumn, () =>
				parseArithmeticReader(cursor, resolveColumn),
			),
		});
	}
	if (!branches.length) return cursor.fail("CASE requires WHEN");
	const otherwise = cursor.consumeKeyword("ELSE")
		? parseConditionalValueReader(cursor, resolveColumn, () =>
				parseArithmeticReader(cursor, resolveColumn),
			)
		: () => arithmeticValue(null);
	if (!cursor.consumeKeyword("END")) return cursor.fail("Expected END");
	return commonTypeReader(
		[...branches.map(({ result }) => result), otherwise],
		(row) => {
			for (const branch of branches)
				if (branch.matches(row) === true) return branch.result(row);
			return otherwise(row);
		},
	);
}

function parseConditionalValueReader(
	cursor: SqlCursor,
	resolveColumn: (token: SqlToken) => SqlExpression,
	parseValue: () => ArithmeticReader,
): ArithmeticReader {
	if (!startsBooleanProjection(cursor)) return parseValue();
	const predicate = parseCondition(cursor, resolveColumn);
	return (row) => arithmeticValue(predicate(row));
}

function parseCastExpression(
	cursor: SqlCursor,
	resolveColumn: (token: SqlToken) => SqlExpression,
): ArithmeticReader {
	const safe = cursor.take()!.value.toUpperCase() === "TRY_CAST";
	if (!cursor.consumeSymbol("(")) return cursor.fail("Expected (");
	const value = parseArithmeticReader(cursor, resolveColumn);
	if (!cursor.consumeKeyword("AS")) return cursor.fail("Expected AS in CAST");
	let name = cursor.parseIdentifier().toUpperCase();
	if (name === "DOUBLE") cursor.consumeKeyword("PRECISION");
	if (name === "CHARACTER" && cursor.consumeKeyword("VARYING"))
		name = "VARCHAR";
	const parameters: number[] = [];
	if (cursor.consumeSymbol("(")) {
		do {
			const token = cursor.take();
			if (
				token?.kind !== "number" ||
				!/^\d+$/u.test(token.value) ||
				!Number.isSafeInteger(Number(token.value))
			)
				return cursor.fail("Expected a type parameter");
			parameters.push(Number(token.value));
		} while (cursor.consumeSymbol(","));
		if (!cursor.consumeSymbol(")"))
			return cursor.fail("Expected ) after type parameters");
	}
	const type = sqlCastType(name, parameters);
	if (!type) return cursor.fail(`Unsupported CAST type ${name}`);
	if (!cursor.consumeSymbol(")")) return cursor.fail("Expected ) after CAST");
	return withNumericType(
		(row) => {
			const input = value(row);
			try {
				let source = input.value;
				if (
					type.kind === "string" &&
					input.dateOnly &&
					source instanceof Date &&
					Number.isFinite(source.getTime())
				)
					source = source.toISOString().slice(0, 10);
				else if (
					type.kind === "string" &&
					input.timestampPrecision !== undefined &&
					source instanceof Date &&
					Number.isFinite(source.getTime())
				)
					source = sqlTimestampText(source, input.timestampPrecision);
				else if (
					type.kind === "string" &&
					!input.integer &&
					typeof source === "number" &&
					Number.isFinite(source)
				)
					source = sqlFloatingText(source);
				const result = castSqlValue(source, type);
				const converted = arithmeticValue(
					result,
					type.kind === "integer"
						? true
						: type.kind === "decimal" || type.kind === "float"
							? false
							: undefined,
					type.kind === "integer" ? type.bits : undefined,
				);
				if (type.kind === "date") return { ...converted, dateOnly: true };
				return type.kind === "timestamp"
					? { ...converted, timestampPrecision: type.precision }
					: converted;
			} catch (error) {
				if (!(error instanceof TypeError)) throw error;
				if (safe) return arithmeticValue(null);
				throw new TableQueryError(`CAST to ${name} failed`);
			}
		},
		() =>
			type.kind === "integer"
				? ({ 8: "TINYINT", 16: "SMALLINT", 32: "INT", 64: "BIGINT" } as const)[
						type.bits
					]
				: type.kind === "float"
					? type.single
						? "FLOAT"
						: "DOUBLE"
					: undefined,
	);
}

function sqlFloatingText(value: number): string {
	if (Object.is(value, -0)) return "-0.0";
	const magnitude = Math.abs(value);
	if (magnitude >= 10_000_000 || (magnitude > 0 && magnitude < 0.001)) {
		const [mantissa, exponent] = value.toExponential().split("e");
		return `${mantissa!.includes(".") ? mantissa : `${mantissa}.0`}E${Number(exponent)}`;
	}
	const text = String(value);
	return text.includes(".") ? text : `${text}.0`;
}

function valueFollowsParentheses(cursor: SqlCursor): boolean {
	let depth = 0;
	for (let offset = 0; ; offset++) {
		const token = cursor.peek(offset);
		if (!token) return false;
		if (token.kind !== "symbol") continue;
		if (token.value === "(") depth++;
		if (token.value !== ")" || --depth !== 0) continue;
		const next = cursor.peek(offset + 1);
		if (
			((next?.kind === "identifier" && next.value.toUpperCase() === "IS") ||
				(next?.kind === "operator" &&
					["=", "<>", "!=", "<", "<=", ">", ">="].includes(next.value))) &&
			containsGroupedPredicate(cursor, offset)
		)
			return false;
		return Boolean(
			arithmeticOperator(next) ||
				next?.kind === "operator" ||
				(next?.kind === "identifier" &&
					["IS", "IN", "NOT", "BETWEEN", "LIKE", "SIMILAR"].includes(
						next.value.toUpperCase(),
					)),
		);
	}
}

function containsGroupedPredicate(cursor: SqlCursor, end: number): boolean {
	let cases = 0;
	for (let offset = 0; offset <= end; offset++) {
		const token = cursor.peek(offset)!;
		if (token.kind === "identifier") {
			const word = token.value.toUpperCase();
			if (word === "CASE") cases++;
			else if (word === "END" && cases) cases--;
			else if (
				!cases &&
				[
					"IS",
					"AND",
					"OR",
					"NOT",
					"IN",
					"BETWEEN",
					"EXISTS",
					"LIKE",
					"SIMILAR",
				].includes(word)
			)
				return true;
		} else if (
			!cases &&
			token.kind === "operator" &&
			["=", "<>", "!=", "<", "<=", ">", ">="].includes(token.value)
		)
			return true;
	}
	return false;
}

function groupedPredicate(
	cursor: SqlCursor,
	predicate: SqlPredicateExpression,
	start: number,
): SqlPredicateExpression {
	const node = groupingNode(cursor, start);
	if (!node) return predicate;
	return (row) =>
		node.column
			? toSqlBoolean(readSqlColumn(row, node.column))
			: predicate(row);
}

function combineGroupedPredicates(
	cursor: SqlCursor,
	start: number,
	operands: readonly SqlPredicateExpression[],
	ends: readonly number[],
	combine: (left: boolean | null, right: boolean | null) => boolean | null,
): SqlPredicateExpression {
	const normal = combineConditions(operands, combine);
	if (!cursor.groupingAllowed || cursor.inAggregate) return normal;
	const matches = groupingPrefixes(cursor, start, ends.slice(0, -1));
	return groupedPredicate(
		cursor,
		(row) => {
			if (!matches.size) return normal(row);
			let index = 0;
			for (const matched of matches.keys()) index = matched;
			let value = toSqlBoolean(readSqlColumn(row, matches.get(index)!));
			for (let next = index + 1; next < operands.length; next++)
				value = combine(value, operands[next]!(row));
			return value;
		},
		start,
	);
}

function finishGroupedPredicate(
	cursor: SqlCursor,
	expression: SqlPredicateExpression,
	parseValue: () => SqlExpression,
	applyIs: (value: SqlExpression) => SqlPredicateExpression,
): SqlPredicateExpression {
	const operator = cursor.current();
	if (
		operator?.kind === "operator" &&
		["=", "<>", "!=", "<", "<=", ">", ">="].includes(operator.value)
	) {
		cursor.take();
		const right = parseValue();
		return applyIs((row) =>
			compareValues(operator.value, expression(row), right(row)),
		);
	}
	return applyIs(expression);
}

function parseCondition(
	cursor: SqlCursor,
	resolveColumn: (token: SqlToken) => SqlExpression,
	subquery: SqlSubqueryParser | undefined = cursor.inAggregate
		? cursor.aggregateSubquery
		: undefined,
): SqlPredicateExpression {
	const start = cursor.mark();
	const { current, consumeKeyword, consumeSymbol, fail } = cursor;
	let nesting = 0;
	const enterNesting = (): void => {
		if (++nesting > MAX_SQL_NESTING) fail(SQL_NESTING_ERROR);
	};
	function parseOrExpression(): SqlPredicateExpression {
		const start = cursor.mark();
		const operands = [parseAndExpression()];
		const ends: number[] = [];
		while (consumeKeyword("OR")) {
			operands.push(parseAndExpression());
			ends.push(cursor.mark() - start);
		}
		return combineGroupedPredicates(cursor, start, operands, ends, sqlOr);
	}

	function parseAndExpression(): SqlPredicateExpression {
		const start = cursor.mark();
		const operands = [parseNotExpression()];
		const ends: number[] = [];
		while (consumeKeyword("AND")) {
			operands.push(parseNotExpression());
			ends.push(cursor.mark() - start);
		}
		return combineGroupedPredicates(cursor, start, operands, ends, sqlAnd);
	}

	function parseNotExpression(): SqlPredicateExpression {
		const start = cursor.mark();
		return groupedPredicate(cursor, parseNotExpressionBody(), start);
	}

	function parseNotExpressionBody(): SqlPredicateExpression {
		if (consumeKeyword("NOT")) {
			enterNesting();
			const expression = parseNotExpression();
			nesting -= 1;
			return (row) => {
				const value = expression(row);
				return value === null ? null : !value;
			};
		}
		if (
			current()?.kind === "symbol" &&
			current()?.value === "(" &&
			!startsSqlSubquery(cursor) &&
			!valueFollowsParentheses(cursor)
		) {
			cursor.take();
			enterNesting();
			const expression = parseOrExpression();
			if (!consumeSymbol(")")) fail("Expected )");
			nesting -= 1;
			return finishGroupedPredicate(
				cursor,
				expression,
				parseValueExpression,
				applyIsPredicates,
			);
		}
		if (subquery && consumeKeyword("EXISTS")) {
			if (!consumeSymbol("(")) fail("Expected ( after EXISTS");
			const expression = subquery("exists");
			if (!consumeSymbol(")")) fail("Expected ) after EXISTS");
			return applyIsPredicates(expression);
		}

		const leftStart = cursor.mark();
		const left = parseValueExpression();
		const leftDefinition = tokenDefinition(cursor.tokensSince(leftStart));
		const pattern = parsePatternPredicate(cursor, left, parseValueExpression);
		if (pattern) return applyIsPredicates(pattern);
		const between = parseBetweenPredicate(cursor, left, parseValueExpression);
		if (between) return applyIsPredicates(between);
		const membership = parseInPredicate(
			cursor,
			left,
			leftDefinition,
			parseValueExpression,
			subquery,
		);
		if (membership) return applyIsPredicates(membership);
		const operator = current();
		if (operator?.kind === "operator") {
			cursor.take();
			const right = parseValueExpression();
			return applyIsPredicates((row) =>
				compareValues(operator.value, left(row), right(row)),
			);
		}
		return applyIsPredicates(left);
	}

	function applyIsPredicates(value: SqlExpression): SqlPredicateExpression {
		return parseIsPredicates(cursor, value, parseValueExpression);
	}

	function parseValueExpression(): SqlExpression {
		return parseArithmeticExpression(cursor, resolveColumn);
	}
	const previousScalar = cursor.scalarSubquery;
	if (subquery) cursor.scalarSubquery = () => subquery("scalar");
	try {
		const predicate = parseOrExpression();
		const grouped = groupedSqlReader(
			cursor,
			(row) => arithmeticValue(predicate(row)),
			start,
		);
		return (row) => grouped(row).value as boolean | null;
	} finally {
		if (previousScalar) cursor.scalarSubquery = previousScalar;
		else delete cursor.scalarSubquery;
	}
}

function parseInPredicate(
	cursor: SqlCursor,
	left: SqlExpression,
	leftDefinition: string,
	parseValue: () => SqlExpression,
	subquery: SqlSubqueryParser | undefined,
): SqlPredicateExpression | undefined {
	const notIn =
		cursor.current()?.kind === "identifier" &&
		cursor.current()?.value.toUpperCase() === "NOT" &&
		cursor.peek(1)?.value.toUpperCase() === "IN";
	if (notIn) cursor.take();
	if (!cursor.consumeKeyword("IN")) {
		if (notIn) return cursor.fail("Expected IN after NOT");
		return undefined;
	}
	if (!cursor.consumeSymbol("(")) return cursor.fail("Expected ( after IN");
	let expression: SqlExpression;
	if (startsSqlSubquery(cursor)) {
		if (!subquery) return cursor.fail("Subqueries are not supported here");
		expression = subquery("in", left, leftDefinition);
	} else {
		const values = [parseValue()];
		while (cursor.consumeSymbol(",")) values.push(parseValue());
		expression = (row) =>
			sqlIn(
				left(row),
				values.map((value) => value(row)),
			);
	}
	if (!cursor.consumeSymbol(")")) return cursor.fail("Expected ) after IN");
	return (row) => {
		const value = toSqlBoolean(expression(row));
		return value === null ? null : notIn ? !value : value;
	};
}

function parseBetweenPredicate(
	cursor: SqlCursor,
	left: SqlExpression,
	parseValue: () => SqlExpression,
): SqlExpression | undefined {
	const negate =
		cursor.current()?.kind === "identifier" &&
		cursor.current()?.value.toUpperCase() === "NOT" &&
		cursor.peek(1)?.kind === "identifier" &&
		cursor.peek(1)?.value.toUpperCase() === "BETWEEN";
	if (negate) cursor.take();
	if (!cursor.consumeKeyword("BETWEEN")) return undefined;
	const lower = parseValue();
	if (!cursor.consumeKeyword("AND"))
		return cursor.fail("Expected AND after BETWEEN");
	const upper = parseValue();
	return (row) => {
		const value = left(row);
		const result = sqlAnd(
			compareValues(">=", value, lower(row)),
			compareValues("<=", value, upper(row)),
		);
		return result === null ? null : negate ? !result : result;
	};
}

function parsePatternPredicate(
	cursor: SqlCursor,
	left: SqlExpression,
	parseValueExpression: () => SqlExpression,
): SqlExpression | undefined {
	const { current, consumeKeyword, fail } = cursor;
	const negate =
		current()?.kind === "identifier" &&
		current()?.value.toUpperCase() === "NOT" &&
		cursor.peek(1)?.kind === "identifier" &&
		["LIKE", "SIMILAR"].includes(cursor.peek(1)!.value.toUpperCase());
	if (negate) cursor.take();
	const kind = consumeKeyword("LIKE")
		? "like"
		: consumeKeyword("SIMILAR")
			? "similar"
			: undefined;
	if (!kind) return undefined;
	if (kind === "similar" && !consumeKeyword("TO"))
		fail("Expected TO after SIMILAR");
	const pattern = parseValueExpression();
	const escapeExpression = consumeKeyword("ESCAPE")
		? parseValueExpression()
		: undefined;
	const match = sqlPatternMatcher(kind);
	return (row) => {
		const result = match(left(row), pattern(row), escapeExpression?.(row));
		return result === null ? null : negate ? !result : result;
	};
}

function parseIsPredicates(
	cursor: SqlCursor,
	value: SqlExpression,
	parseValueExpression: () => SqlExpression,
): SqlPredicateExpression {
	const { consumeKeyword, fail } = cursor;
	let expression = value;
	let nesting = 0;
	while (consumeKeyword("IS")) {
		if (++nesting > MAX_SQL_NESTING) fail(SQL_NESTING_ERROR);
		const negate = consumeKeyword("NOT");
		const previous = expression;
		if (consumeKeyword("NULL")) {
			expression = (row) => (previous(row) == null) !== negate;
		} else if (consumeKeyword("DISTINCT")) {
			if (!consumeKeyword("FROM")) fail("Expected FROM after DISTINCT");
			const right = parseValueExpression();
			expression = (row) => {
				const leftValue = previous(row);
				const rightValue = right(row);
				const equal = isSqlNotDistinctFrom(leftValue, rightValue);
				return negate ? equal : !equal;
			};
		} else if (consumeKeyword("JSON")) {
			let kind: SqlJsonKind = "VALUE";
			if (consumeKeyword("SCALAR")) kind = "SCALAR";
			else if (consumeKeyword("ARRAY")) kind = "ARRAY";
			else if (consumeKeyword("OBJECT")) kind = "OBJECT";
			else consumeKeyword("VALUE");
			expression = (row) => {
				const input = previous(row);
				if (input == null) return null;
				if (typeof input !== "string")
					throw new TableQueryError("IS JSON requires a string");
				const matches = isSqlJsonText(input, kind);
				return negate ? !matches : matches;
			};
		} else {
			let expected: SqlBoolean;
			if (consumeKeyword("TRUE")) expected = true;
			else if (consumeKeyword("FALSE")) expected = false;
			else if (consumeKeyword("UNKNOWN")) expected = null;
			else
				return fail(
					"Expected NULL, TRUE, FALSE, UNKNOWN, DISTINCT or JSON after IS",
				);
			expression = (row) =>
				(toSqlBoolean(previous(row)) === expected) !== negate;
		}
	}
	return (row) => toSqlBoolean(expression(row));
}

function startsSqlSubquery(cursor: SqlCursor): boolean {
	let offset = 0;
	while (
		cursor.peek(offset)?.kind === "symbol" &&
		cursor.peek(offset)?.value === "("
	)
		offset++;
	const token = cursor.peek(offset);
	return (
		token?.kind === "identifier" &&
		["SELECT", "VALUES", "WITH"].includes(token.value.toUpperCase())
	);
}

/** SQL membership uses three-valued equality, including for an empty input. */
export function sqlIn(
	value: unknown,
	candidates: Iterable<unknown>,
): boolean | null {
	let unknown = false;
	for (const candidate of candidates) {
		const equal = compareValues("=", value, candidate);
		if (equal === true) return true;
		if (equal === null) unknown = true;
	}
	return unknown ? null : false;
}

export const subqueryMarks = Symbol("SQL subquery marks");
type MarkedSqlRow = Readonly<Record<string, unknown>> & {
	readonly [subqueryMarks]?: readonly unknown[];
};

/** Evaluates a WHERE predicate with the current subquery results. */
export function evaluateSubqueryPredicate(
	predicate: NonNullable<ParsedSelectQuery["predicate"]>,
	row: Readonly<Record<string, unknown>>,
	marks: readonly unknown[],
): boolean {
	return predicate({ ...row, [subqueryMarks]: marks });
}

interface SqlCursor {
	readonly numericTypes: SqlColumnTypes;
	readonly fork: (start?: number) => SqlCursor;
	scalarSubquery?: () => SqlExpression;
	aggregateScalarSubquery?: () => SqlExpression;
	aggregateSubquery?: SqlSubqueryParser;
	inAggregate?: boolean;
	groupingAllowed?: boolean;
	readonly grouping: SqlGroupingContext;
	readonly groupingResolver?: SqlGroupingSourceResolver;
	groupingScopes?: readonly (readonly SqlCommonTableExpression[])[];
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
		expression: PendingSqlRank;
		index: number;
		alias: string;
		column: string;
	}[];
	readonly over: PendingSqlOverAggregate[];
	readonly mark: () => number;
	readonly tokensSince: (start: number) => readonly SqlToken[];
	readonly textSince: (start: number) => string;
}

/** Reads the optional qualifier following an identifier. */
function finishColumnName(cursor: SqlCursor, first: string): string {
	const position = cursor.peek(-1)?.position;
	const qualified = cursor.consumeSymbol(".");
	const column = qualified ? `${first}.${cursor.parseIdentifier()}` : first;
	if (position !== undefined)
		cursor.grouping.references.set(position, {
			column,
			width: qualified ? 3 : 1,
		});
	return column;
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

function parseOptionalFrom(
	cursor: SqlCursor,
	projections: ParsedSelectQuery["projections"],
): Pick<
	ParsedSelectQuery,
	| "viewName"
	| "viewAlias"
	| "join"
	| "additionalJoins"
	| "window"
	| "sourceLess"
	| "unnestSource"
	| "derived"
> {
	if (cursor.consumeKeyword("FROM")) return parseFrom(cursor);
	if (projections === "*" || projections.some((item) => "star" in item))
		return cursor.fail("SELECT * requires FROM");
	return { viewName: "", viewAlias: "", sourceLess: true };
}

function parseValues(cursor: SqlCursor): SqlValues {
	const rows: unknown[][] = [];
	do {
		const row: unknown[] = [];
		const tuple = cursor.consumeSymbol("(");
		do {
			const value = parseArithmeticExpression(cursor, () =>
				cursor.fail("VALUES requires constant expressions"),
			);
			row.push(value({}));
		} while (tuple && cursor.consumeSymbol(","));
		if (tuple && !cursor.consumeSymbol(")")) return cursor.fail("Expected )");
		if (rows.length && rows[0]!.length !== row.length)
			return cursor.fail("VALUES rows must have the same number of columns");
		rows.push(row);
	} while (cursor.consumeSymbol(","));
	const columns = rows[0]!.map((_, index) => `EXPR$${index}`);
	return {
		columns,
		rows: rows.map((row) =>
			Object.fromEntries(columns.map((column, index) => [column, row[index]])),
		),
	};
}

function parseColumnAliases(cursor: SqlCursor): readonly string[] | undefined {
	if (!cursor.consumeSymbol("(")) return undefined;
	const columns: string[] = [];
	do columns.push(cursor.parseIdentifier());
	while (cursor.consumeSymbol(","));
	if (!cursor.consumeSymbol(")")) return cursor.fail("Expected )");
	if (new Set(columns).size !== columns.length)
		return cursor.fail("Inline table aliases must be unique");
	return columns;
}

function parseTableSource(
	cursor: SqlCursor,
): Pick<ParsedSelectQuery, "viewName" | "viewAlias" | "derived"> {
	if (!cursor.consumeSymbol("(")) {
		const viewName = cursor.parseIdentifier();
		return { viewName, viewAlias: parseTableAlias(cursor) ?? viewName };
	}
	// The table alias precedes the optional column aliases.
	const start = cursor.mark();
	const token = cursor.current();
	if (
		!token ||
		(!(token.kind === "symbol" && token.value === "(") &&
			!(
				token.kind === "identifier" &&
				["SELECT", "VALUES", "WITH"].includes(token.value.toUpperCase())
			))
	)
		return cursor.fail("Expected SELECT or VALUES in derived table");
	let depth = 0;
	for (;;) {
		const current = cursor.current();
		if (!current) return cursor.fail("Expected ) in derived table");
		if (current.kind === "symbol" && current.value === ")") {
			if (depth === 0) break;
			depth--;
		} else if (current.kind === "symbol" && current.value === "(") {
			if (++depth > MAX_SQL_NESTING)
				return cursor.fail("Derived table nesting is too deep");
		}
		cursor.take();
	}
	const statement = cursor.textSince(start);
	cursor.take();
	const viewAlias = parseTableAlias(cursor) ?? "SUBQUERY";
	const columns = parseColumnAliases(cursor);
	return {
		viewName: "",
		viewAlias,
		derived: { statement, ...(columns && { columns }) },
	};
}

function parseFrom(
	cursor: SqlCursor,
): Pick<
	ParsedSelectQuery,
	| "viewName"
	| "viewAlias"
	| "join"
	| "additionalJoins"
	| "window"
	| "derived"
	| "unnestSource"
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
	const leadingLateral =
		token?.kind === "identifier" &&
		token.value.toUpperCase() === "LATERAL" &&
		cursor.peek(1)?.value.toUpperCase() === "UNNEST" &&
		cursor.peek(2)?.value === "(";
	if (leadingLateral) cursor.take();
	const startsWithUnnest =
		cursor.current()?.kind === "identifier" &&
		cursor.current()?.value.toUpperCase() === "UNNEST" &&
		cursor.peek(1)?.value === "(";
	const source = startsWithUnnest
		? { viewName: "", viewAlias: "UNNEST$INPUT", unnestSource: true as const }
		: parseTableSource(cursor);
	const { viewAlias } = source;
	const aliases = [viewAlias];
	const joins: ParsedSqlJoin[] = [];
	if (startsWithUnnest) {
		const unnest = parseUnnestJoin(cursor, "cross", viewAlias, aliases);
		joins.push(unnest);
		aliases.push(unnest.rightAlias);
	}
	while (true) {
		const parsedKind = parseJoinKind(cursor);
		const comma = parsedKind === undefined && cursor.consumeSymbol(",");
		if (parsedKind === undefined && !comma) break;
		const kind = comma ? "cross" : parsedKind!;
		const lateral = cursor.consumeKeyword("LATERAL");
		if (
			cursor.current()?.kind === "identifier" &&
			cursor.current()?.value.toUpperCase() === "UNNEST" &&
			cursor.peek(1)?.value === "("
		) {
			if (kind === "right" || kind === "full")
				cursor.fail("UNNEST supports CROSS JOIN and LEFT JOIN");
			const unnest = parseUnnestJoin(cursor, kind, viewAlias, aliases);
			joins.push(unnest);
			aliases.push(unnest.rightAlias);
			continue;
		}
		if (lateral) cursor.fail("LATERAL requires UNNEST");
		if (kind === "cross") cursor.fail("CROSS JOIN requires UNNEST");
		const right = parseTableSource(cursor);
		let leftTime: string | undefined;
		let rightAlias = right.viewAlias;
		if (cursor.consumeKeyword("FOR")) {
			if (kind !== "inner" && kind !== "left")
				cursor.fail("Temporal joins support INNER and LEFT joins");
			if (
				!cursor.consumeKeyword("SYSTEM_TIME") ||
				!cursor.consumeKeyword("AS") ||
				!cursor.consumeKeyword("OF")
			)
				cursor.fail("Expected SYSTEM_TIME AS OF after FOR");
			const alias = cursor.parseIdentifier();
			if (!cursor.consumeSymbol("."))
				cursor.fail("Temporal join requires a qualified event-time column");
			leftTime = `${alias}.${cursor.parseIdentifier()}`;
			rightAlias = parseTableAlias(cursor) ?? rightAlias;
		}
		if ([...aliases, rightAlias].some((alias) => alias.includes(".")))
			cursor.fail("Join aliases cannot contain dots");
		if (aliases.includes(rightAlias))
			cursor.fail("Join aliases must be distinct");
		if (!cursor.consumeKeyword("ON")) cursor.fail("Expected ON");
		const conditionStart = cursor.mark();
		const keys = parseJoinConditions(
			cursor,
			aliases,
			rightAlias,
			joins.length > 0,
		);
		joins.push({
			source: "table",
			kind,
			viewName: right.viewName,
			...(right.derived && { derived: right.derived }),
			...(leftTime && {
				temporal: {
					leftTime,
					condition: tokenDefinition(cursor.tokensSince(conditionStart)),
				},
			}),
			leftAlias: viewAlias,
			rightAlias,
			...keys,
		});
		aliases.push(rightAlias);
	}
	return {
		...source,
		...(joins[0] && { join: joins[0] }),
		...(joins.length > 1 && { additionalJoins: joins.slice(1) }),
	};
}

function parseUnnestJoin(
	cursor: SqlCursor,
	kind: ParsedSqlJoin["kind"],
	leftAlias: string,
	aliases: readonly string[],
): ParsedSqlUnnestJoin {
	if (!cursor.consumeKeyword("UNNEST") || !cursor.consumeSymbol("("))
		return cursor.fail("Expected UNNEST(");
	const expressionStart = cursor.mark();
	const collectionReferences: SqlColumnReference[] = [];
	const collection = parseArithmeticExpression(cursor, (token) => {
		const column = finishColumnName(cursor, token.value);
		const reference = { column, position: token.position };
		collectionReferences.push(reference);
		if (
			column.includes(".") &&
			!aliases.some((alias) => column.startsWith(`${alias}.`))
		)
			cursor.columnReferences.push(reference);
		return sqlColumnReader(column);
	});
	const expressionTokens = cursor.tokensSince(expressionStart);
	if (!cursor.consumeSymbol(")")) cursor.fail("Expected ) after UNNEST input");
	const withOrdinality = cursor.consumeKeyword("WITH");
	if (withOrdinality && !cursor.consumeKeyword("ORDINALITY"))
		cursor.fail("Expected ORDINALITY after WITH");
	const rightAlias = parseTableAlias(cursor) ?? `UNNEST$${aliases.length}`;
	const columnAliases = parseColumnAliases(cursor);
	if (withOrdinality && columnAliases && columnAliases.length < 2)
		cursor.fail("UNNEST WITH ORDINALITY requires a value and position column");
	if ([...aliases, rightAlias].some((alias) => alias.includes(".")))
		cursor.fail("Join aliases cannot contain dots");
	if (aliases.includes(rightAlias))
		cursor.fail("Join aliases must be distinct");
	if (withOrdinality && kind !== "cross")
		cursor.fail("UNNEST WITH ORDINALITY supports CROSS JOIN only");
	if (kind === "left" || kind === "inner") {
		if (!cursor.consumeKeyword("ON") || !cursor.consumeKeyword("TRUE"))
			cursor.fail("JOIN UNNEST requires ON TRUE unless it is a CROSS JOIN");
	} else if (cursor.consumeKeyword("ON")) {
		cursor.fail("CROSS JOIN UNNEST does not accept ON");
	}
	const simpleColumn = isSimpleSqlColumn(expressionTokens)
		? collectionReferences[0]?.column
		: undefined;
	const collectionKind = sqlUnnestConstructorKind(expressionTokens);
	const defaultColumns = unnestConstructorColumns(expressionTokens);
	const knownColumns = columnAliases ?? defaultColumns;
	const defaultOutputColumns = knownColumns
		? [
				...knownColumns,
				...(withOrdinality && !columnAliases ? ["ORDINALITY"] : []),
			]
		: undefined;
	return {
		source: "unnest",
		kind: kind === "left" ? "left" : "cross",
		viewName: "",
		leftAlias,
		rightAlias,
		unnest: {
			collection,
			collectionReferences,
			...(simpleColumn && { collectionColumn: simpleColumn }),
			...(collectionKind && { collectionKind }),
			...(columnAliases && { columnAliases }),
			...(defaultOutputColumns && {
				defaultColumns: defaultOutputColumns,
			}),
			...(withOrdinality && { withOrdinality: true }),
		},
	};
}

function sqlUnnestConstructorKind(
	tokens: readonly SqlToken[],
): "array" | "map" | undefined {
	if (tokens[0]?.kind !== "identifier") return undefined;
	const name = tokens[0].value.toUpperCase();
	if (name === "ARRAY" && tokens[1]?.value === "[") return "array";
	if (
		(name === "MAP" && tokens[1]?.value === "[") ||
		(["MAP_UNION", "MAP_FROM_ARRAYS", "MAP_FROM_ENTRIES"].includes(name) &&
			tokens[1]?.value === "(")
	)
		return "map";
	return undefined;
}

function unnestConstructorColumns(
	tokens: readonly SqlToken[],
): readonly string[] | undefined {
	const kind = sqlUnnestConstructorKind(tokens);
	if (kind === "map") return ["KEY", "VALUE"];
	if (kind !== "array") return undefined;
	let depth = 1;
	let atElementStart = true;
	for (let index = 2; index < tokens.length; index += 1) {
		const token = tokens[index]!;
		if (depth === 1 && atElementStart) {
			const open =
				token.kind === "identifier" &&
				token.value.toUpperCase() === "ROW" &&
				tokens[index + 1]?.kind === "symbol" &&
				tokens[index + 1]?.value === "("
					? index + 1
					: token.kind === "symbol" && token.value === "("
						? index
						: -1;
			if (open >= 0) {
				const count = sqlRowFieldCount(tokens, open);
				if (open !== index || count > 1)
					return Array.from({ length: count }, (_, field) => `f${field}`);
			}
		}
		atElementStart =
			depth === 1 && token.kind === "symbol" && token.value === ",";
		if (token.kind !== "symbol") continue;
		if (token.value === "(" || token.value === "[") depth += 1;
		else if (token.value === ")" || token.value === "]") depth -= 1;
	}
	return ["EXPR$0"];
}

function sqlRowFieldCount(tokens: readonly SqlToken[], open: number): number {
	if (tokens[open + 1]?.kind === "symbol" && tokens[open + 1]?.value === ")")
		return 0;
	let depth = 1;
	let fields = 1;
	for (let index = open + 1; index < tokens.length && depth; index += 1) {
		const token = tokens[index]!;
		if (token.kind !== "symbol") continue;
		const value = token.value;
		if (value === "(" || value === "[") depth += 1;
		else if (value === ")" || value === "]") depth -= 1;
		else if (value === "," && depth === 1) fields += 1;
	}
	return fields;
}

function isSimpleSqlColumn(tokens: readonly SqlToken[]): boolean {
	return (
		(tokens.length === 1 &&
			(tokens[0]?.kind === "identifier" ||
				tokens[0]?.kind === "quoted-identifier")) ||
		(tokens.length === 3 &&
			(tokens[0]?.kind === "identifier" ||
				tokens[0]?.kind === "quoted-identifier") &&
			tokens[1]?.value === "." &&
			(tokens[2]?.kind === "identifier" ||
				tokens[2]?.kind === "quoted-identifier"))
	);
}

function parseSqlSubquery(
	cursor: SqlCursor,
	kind: ParsedSqlSubquery["kind"],
	outerScopes: readonly SqlScope[],
	leftValue?: SqlExpression,
	leftDefinition?: string,
	depth = 0,
): ParsedSqlSubquery {
	const referenceStarts = outerScopes.map((scope) => scope.references.length);
	function expression(minimum: number, level: number): ParsedSqlSubquery {
		if (depth + level >= MAX_SQL_NESTING) return cursor.fail(SQL_NESTING_ERROR);
		const start = cursor.mark();
		const definitions = startsSqlWith(cursor)
			? parseSqlWithClause(cursor)
			: undefined;
		const previous = cursor.groupingScopes;
		if (definitions) cursor.groupingScopes = [...(previous ?? []), definitions];
		try {
			return expressionBody(minimum, level, start, definitions);
		} finally {
			if (previous) cursor.groupingScopes = previous;
			else delete cursor.groupingScopes;
		}
	}
	function expressionBody(
		minimum: number,
		level: number,
		start: number,
		definitions: readonly SqlCommonTableExpression[] | undefined,
	): ParsedSqlSubquery {
		let left: ParsedSqlSubquery;
		if (cursor.consumeSymbol("(")) {
			left = expression(0, level + 1);
			if (!cursor.consumeSymbol(")"))
				return cursor.fail("Expected ) in set query");
		} else {
			left = parseSqlSubquerySelect(
				cursor,
				kind,
				outerScopes,
				leftValue,
				leftDefinition,
				depth + level,
			);
		}
		let operations = 0;
		for (;;) {
			const token = cursor.current();
			const word =
				token?.kind === "identifier" ? token.value.toUpperCase() : "";
			const precedence =
				word === "INTERSECT"
					? 2
					: word === "UNION" || word === "EXCEPT"
						? 1
						: 0;
			if (precedence <= minimum) {
				if (minimum === 0) left = parseSubqueryOrder(cursor, left, outerScopes);
				return {
					...left,
					...(definitions && { with: [...definitions, ...(left.with ?? [])] }),
					definition: JSON.stringify([
						kind,
						leftDefinition,
						tokenDefinition(cursor.tokensSince(start)),
					]),
				};
			}
			if (++operations > MAX_SQL_NESTING) return cursor.fail(SQL_NESTING_ERROR);
			cursor.take();
			const all = cursor.consumeKeyword("ALL");
			if (!all) cursor.consumeKeyword("DISTINCT");
			const right = expression(precedence, level + 1);
			const operation = word.toLowerCase() as "union" | "intersect" | "except";
			if (left.order || left.with) {
				const combined = {
					...left,
					setBase: left,
					setOperations: [{ kind: operation, all, right }],
				};
				delete combined.order;
				delete combined.with;
				left = combined;
			} else {
				left = {
					...left,
					setOperations: [
						...(left.setOperations ?? []),
						{ kind: operation, all, right },
					],
				};
			}
		}
	}
	const subquery = expression(0, 0);
	const outerReferences = outerScopes.flatMap((scope, index) =>
		scope.references.slice(referenceStarts[index]),
	);
	return outerReferences.length ? { ...subquery, outerReferences } : subquery;
}

function resolveSubqueryColumn(
	cursor: SqlCursor,
	token: SqlToken,
	source: Pick<ParsedSelectQuery, "viewAlias" | "join" | "sourceLess">,
	outerScopes: readonly SqlScope[],
	innerAliases: readonly string[],
	references: SqlColumnReference[],
): SqlExpression {
	const column = finishColumnName(cursor, token.value);
	const owner =
		sqlColumnScope(column, outerScopes, innerAliases) ??
		(source.sourceLess && !column.includes(".")
			? outerScopes.find((scope) => scope.aliases.length > 0)
			: undefined);
	if (owner) {
		owner.references.push({ column, position: token.position });
		return sqlColumnReader(column);
	}
	if (
		column.includes(".") &&
		!innerAliases.some((alias) => column.startsWith(`${alias}.`))
	)
		return cursor.fail("Unknown subquery table alias");
	if (source.sourceLess || source.join) {
		references.push({ column, position: token.position });
		return sqlColumnReader(column);
	}
	const local = column.startsWith(`${source.viewAlias}.`)
		? column.slice(source.viewAlias.length + 1)
		: column;
	references.push({ column: local, position: token.position });
	return sqlColumnReader(`${source.viewAlias}.${local}`);
}

function parseSubqueryOrder(
	cursor: SqlCursor,
	subquery: ParsedSqlSubquery,
	outer: readonly SqlScope[],
): ParsedSqlSubquery {
	const keys: NonNullable<ParsedSqlSubquery["order"]>["keys"][number][] = [];
	const references: SqlColumnReference[] = [];
	const aggregateReferences: SqlColumnReference[] = [];
	const aggregates = [...(subquery.aggregation?.aggregates ?? [])];
	if (cursor.consumeKeyword("ORDER")) {
		if (!cursor.consumeKeyword("BY")) return cursor.fail("Expected BY");
		do {
			const evaluate = parseSubqueryOrderKey(
				cursor,
				subquery,
				outer,
				references,
				aggregateReferences,
				aggregates,
			);
			const descending = cursor.consumeKeyword("DESC");
			if (!descending) cursor.consumeKeyword("ASC");
			let nullsFirst = !descending;
			if (cursor.consumeKeyword("NULLS")) {
				if (cursor.consumeKeyword("FIRST")) nullsFirst = true;
				else if (cursor.consumeKeyword("LAST")) nullsFirst = false;
				else return cursor.fail("Expected FIRST or LAST");
			}
			keys.push({ evaluate, descending, nullsFirst });
		} while (cursor.consumeSymbol(","));
	}
	let offset = 0;
	let fetch: number | undefined;
	const count = () => {
		const token = cursor.current();
		if (
			token?.kind !== "number" ||
			!/^\d+$/u.test(token.value) ||
			!Number.isSafeInteger(Number(token.value))
		)
			return cursor.fail("Expected a nonnegative row count");
		cursor.take();
		return Number(token.value);
	};
	const offsetFirst = cursor.consumeKeyword("OFFSET");
	if (offsetFirst) {
		offset = count();
		if (!cursor.consumeKeyword("ROW")) cursor.consumeKeyword("ROWS");
	}
	if (cursor.consumeKeyword("FETCH")) {
		if (!cursor.consumeKeyword("FIRST") && !cursor.consumeKeyword("NEXT"))
			return cursor.fail("Expected FIRST or NEXT");
		fetch = cursor.current()?.kind === "number" ? count() : 1;
		if (!cursor.consumeKeyword("ROW") && !cursor.consumeKeyword("ROWS"))
			return cursor.fail("Expected ROW or ROWS");
		if (!cursor.consumeKeyword("ONLY")) return cursor.fail("Expected ONLY");
	} else if (cursor.consumeKeyword("LIMIT")) {
		fetch = count();
		if (!offsetFirst && cursor.consumeKeyword("OFFSET")) offset = count();
	}
	if (!keys.length && !offset && fetch === undefined) return subquery;
	if (fetch !== undefined && !Number.isSafeInteger(offset + fetch))
		return cursor.fail("Combined offset and fetch is too large");
	const aliases = sqlSourceAliases(subquery.query);
	moveOuterReferences(references, outer, aliases, !!subquery.query.sourceLess);
	moveOuterReferences(
		aggregateReferences,
		outer,
		aliases,
		!!subquery.query.sourceLess,
	);
	const aggregation =
		subquery.aggregation ??
		(aggregates.length ? { groupBy: [], aggregates } : undefined);
	if (
		!subquery.aggregation &&
		aggregation &&
		(subquery.resultProjections === "*" ||
			subquery.resultProjections.some(
				(projection) => sqlProjectionColumns(projection).length,
			))
	)
		return cursor.fail("ORDER BY aggregate requires grouped projections");
	const grouping = createGroupingContext();
	setGroupingSource({ ...cursor, grouping }, subquery.query);
	const local = (name: string) => groupingColumnKey(grouping, name);
	if (subquery.distinct && subquery.resultProjections !== "*") {
		for (const { column } of references)
			if (
				!subquery.resultProjections.some(
					(projection) =>
						!projection.expression &&
						!projection.coalesce &&
						local(projection.column) === local(column),
				)
			)
				return cursor.fail(`ORDER BY column ${column} must be projected`);
	}
	if (aggregation)
		for (const { column } of references) {
			if (!aggregation.groupBy.some((key) => local(key) === local(column)))
				return cursor.fail(`Column ${column} must appear in GROUP BY`);
		}
	const innerColumns = [
		...subquery.innerColumns,
		...[...references, ...aggregateReferences].map(({ column }) =>
			!subquery.query.join && column.startsWith(`${subquery.innerAlias}.`)
				? column.slice(subquery.innerAlias.length + 1)
				: column,
		),
	];
	return {
		...subquery,
		innerColumns,
		...(aggregation && {
			aggregation: { ...aggregation, aggregates },
		}),
		order: { keys, offset, ...(fetch === undefined ? {} : { fetch }) },
	};
}

function parseSubqueryOrderKey(
	cursor: SqlCursor,
	subquery: ParsedSqlSubquery,
	outer: readonly SqlScope[],
	references: SqlColumnReference[],
	aggregateReferences: SqlColumnReference[],
	aggregates: SqlAggregateProjection[],
): NonNullable<ParsedSqlSubquery["order"]>["keys"][number]["evaluate"] {
	const token = cursor.current();
	const next = cursor.peek(1);
	if (
		token?.kind === "number" &&
		(!next ||
			(next.kind === "symbol" && [",", ")"].includes(next.value)) ||
			(next.kind === "identifier" &&
				["ASC", "DESC", "NULLS", "OFFSET", "FETCH", "LIMIT"].includes(
					next.value.toUpperCase(),
				)))
	) {
		cursor.take();
		const position = Number(token.value);
		if (
			!/^\d+$/u.test(token.value) ||
			!Number.isSafeInteger(position) ||
			position < 1 ||
			(subquery.resultProjections !== "*" &&
				position > subquery.resultProjections.length)
		)
			return cursor.fail("ORDER BY position is out of range");
		return (_row, values) => {
			if (position > values.length)
				throw new TableQueryError("ORDER BY position is out of range");
			return values[position - 1];
		};
	}
	const aliases = sqlSourceAliases(subquery.query);
	const scoped: SqlCursor = {
		...cursor,
		numericTypes: subquery.query.numericTypes ?? cursor.numericTypes,
		columnReferences: references,
		grouping: createGroupingContext(),
		groupingAllowed: true,
	};
	setGroupingSource(scoped, subquery.query);
	delete scoped.inAggregate;
	if (
		subquery.aggregation?.groupingSets &&
		!subquery.setOperations &&
		!subquery.setBase
	) {
		scoped.grouping.marker = subquery.aggregation.groupingSets.marker;
		for (const expression of subquery.aggregation.groupingSets.expressions ??
			[])
			scoped.grouping.expressions.set(expression.definition, expression);
	}
	const evaluate = parseArithmeticExpression(scoped, (name) => {
		if (name.kind === "identifier" && cursor.consumeSymbol("(")) {
			if (subquery.setOperations || subquery.setBase)
				return cursor.fail("ORDER BY aggregate requires a grouped subquery");
			const projection = parseAggregateCall(
				{ ...scoped, columnReferences: aggregateReferences },
				name.value,
			);
			let alias = `__subquery_order_${aggregates.length}`;
			while (
				aggregates.some((item) => item.alias === alias) ||
				subquery.aggregation?.groupBy.includes(alias) ||
				(subquery.resultProjections !== "*" &&
					subquery.resultProjections.some((item) => item.alias === alias))
			)
				alias += "_";
			aggregates.push({ ...projection, alias });
			return sqlColumnReader(alias);
		}
		const qualified =
			cursor.current()?.kind === "symbol" && cursor.current()?.value === ".";
		if (
			!qualified &&
			subquery.resultProjections !== "*" &&
			subquery.resultProjections.some((item) => item.alias === name.value)
		)
			return sqlColumnReader(name.value);
		if (subquery.setOperations || subquery.setBase) {
			if (qualified || subquery.resultProjections !== "*")
				return cursor.fail(`Unknown ORDER BY column ${name.value}`);
			return sqlColumnReader(name.value);
		}
		return resolveSubqueryColumn(
			scoped,
			name,
			subquery.query,
			outer,
			aliases,
			references,
		);
	});
	if (scoped.grouping.calls.length || scoped.grouping.expressions.size) {
		if (subquery.setOperations || subquery.setBase)
			return cursor.fail("Grouping functions require a grouped subquery");
		const aggregation = subquery.aggregation;
		finishGrouping(
			scoped,
			aggregation && {
				columns: aggregation.groupBy,
				sets: aggregation.groupingSets?.sets ?? [aggregation.groupBy],
				advanced: true,
			},
		);
		const covered = groupingCoverage(scoped.grouping);
		for (let index = references.length - 1; index >= 0; index--)
			if (covered(references[index]!.position)) references.splice(index, 1);
	}
	return evaluate;
}

function parseValuesSubquery(
	cursor: SqlCursor,
	start: number,
	kind: ParsedSqlSubquery["kind"],
	leftValue?: SqlExpression,
): ParsedSqlSubquery {
	const values = parseValues(cursor);
	if (kind === "in" && values.columns.length !== 1)
		return cursor.fail("IN requires one projected column");
	return {
		definition: tokenDefinition(cursor.tokensSince(start)),
		kind,
		query: {
			viewName: "",
			viewAlias: "VALUES",
			values,
			projections: "*",
			columnReferences: [],
		},
		innerAlias: "VALUES",
		innerColumns: [],
		resultProjections: values.columns.map((column) => ({
			column,
			alias: column,
		})),
		leftKeys: [],
		rightKeys: [],
		matches: () => true,
		...(leftValue && { leftValue }),
	};
}

function parseSqlSubquerySelect(
	cursor: SqlCursor,
	kind: ParsedSqlSubquery["kind"],
	outerScopes: readonly SqlScope[],
	leftValue?: SqlExpression,
	leftDefinition?: string,
	depth = 0,
): ParsedSqlSubquery {
	if (depth >= MAX_SQL_NESTING) return cursor.fail(SQL_NESTING_ERROR);
	const start = cursor.mark();
	if (cursor.consumeKeyword("VALUES"))
		return parseValuesSubquery(cursor, start, kind, leftValue);
	if (!cursor.consumeKeyword("SELECT"))
		return cursor.fail("Expected SELECT in subquery");
	const distinct = cursor.consumeKeyword("DISTINCT");
	if (!distinct) cursor.consumeKeyword("ALL");
	const references: SqlColumnReference[] = [];
	const scoped = scopedSqlCursor(cursor, references);
	const projectionSubqueries: ParsedSqlSubquery[] = [];
	const projections = parseScopedSubqueryProjections(
		cursor,
		scoped,
		kind,
		outerScopes,
		projectionSubqueries,
		depth,
	);
	const source = parseOptionalFrom(scoped, projections);
	setGroupingSource(scoped, source);
	const innerAlias = source.viewAlias;
	const innerAliases = sqlSourceAliases(source);
	scoped.numericTypes.ownAliases(innerAliases);
	const moveReferences = () =>
		moveOuterReferences(
			references,
			outerScopes,
			innerAliases,
			!!source.sourceLess,
		);
	moveReferences();
	const correlatedAliases = outerScopes.flatMap((scope) =>
		scope.aliases.filter((alias) => !innerAliases.includes(alias)),
	);
	const nestedScopes: readonly SqlScope[] = [
		{ aliases: innerAliases, references },
		...outerScopes,
	];
	const subqueries: ParsedSqlSubquery[] = [];
	let condition: SqlPredicateExpression = () => true;
	const leftKeys: string[] = [];
	const rightKeys: string[] = [];
	const nullSafeKeys: boolean[] = [];
	if (cursor.consumeKeyword("WHERE")) {
		const start = cursor.mark();
		condition = parseCondition(
			scoped,
			(token) =>
				resolveSubqueryColumn(
					scoped,
					token,
					source,
					outerScopes,
					innerAliases,
					references,
				),
			subqueryMarkParser(scoped, subqueries, nestedScopes, depth + 1),
		);
		appendSubqueryJoinKeys(
			cursor.tokensSince(start),
			correlatedAliases,
			innerAliases,
			Boolean(source.join),
			leftKeys,
			rightKeys,
			nullSafeKeys,
		);
	}
	const grouping = parseGrouping(scoped);
	const groupBy = grouping?.columns;
	const havingSubqueries: ParsedSqlSubquery[] = [];
	const havingReferences: SqlColumnReference[] = [];
	const having = parseHaving(
		scoped,
		groupBy ?? [],
		outerScopes,
		innerAliases,
		subqueryMarkParser(
			{ ...cursor, numericTypes: scoped.numericTypes },
			havingSubqueries,
			[{ aliases: innerAliases, references: havingReferences }, ...outerScopes],
			depth + 1,
		),
	);
	const groupingSets = finishGrouping(
		scoped,
		grouping,
		having?.aggregates,
		projections,
	);
	validateHavingReferences(havingReferences, groupBy ?? [], scoped.grouping);
	references.push(...havingReferences);
	moveReferences();
	validateGrouping(projections, groupBy, cursor.fail, Boolean(having));
	validateScalarGrouping(
		projectionSubqueries,
		projections,
		groupBy,
		Boolean(having),
		scoped.grouping,
	);
	const plan = subqueryAggregationPlan(projections, groupBy, having);
	const innerColumns = subqueryInnerColumns(
		references,
		innerAlias,
		Boolean(source.join),
	);
	return {
		definition: subqueryDefinition(kind, leftDefinition, cursor, start),
		kind,
		query: {
			...source,
			numericTypes: scoped.numericTypes,
			projections: "*",
			columnReferences: [],
		},
		innerAlias,
		innerColumns,
		resultProjections: (plan?.columns ?? projections) as
			| readonly SqlColumnProjection[]
			| "*",
		...(distinct && { distinct }),
		...(projectionSubqueries.length && { projectionSubqueries }),
		leftKeys,
		rightKeys,
		...(nullSafeKeys.some(Boolean) && { nullSafeKeys }),
		matches: (row, marks = []) =>
			condition({ ...row, [subqueryMarks]: marks }) === true,
		...(subqueries.length && { subqueries }),
		...(leftValue && { leftValue }),
		...(plan && {
			aggregation: {
				groupBy: groupBy ?? [],
				...(groupingSets && { groupingSets }),
				aggregates: plan.aggregates,
				...subqueryHaving(having, havingSubqueries),
			},
		}),
	};
}

function subqueryHaving(
	having: ReturnType<typeof parseHaving>,
	havingSubqueries: readonly ParsedSqlSubquery[],
) {
	return {
		...(having && {
			having: having.predicate,
			havingAggregates: having.aggregates,
		}),
		...(havingSubqueries.length > 0 && { havingSubqueries }),
	};
}

function subqueryAggregationPlan(
	projections: ParsedSelectQuery["projections"],
	groupBy: readonly string[] | undefined,
	having: ReturnType<typeof parseHaving>,
) {
	if (
		projections === "*" ||
		(!groupBy && !having && !projections.some(sqlHasAggregate))
	)
		return undefined;
	return sqlAggregationColumns(
		projections,
		groupBy ?? [],
		having?.aggregates ?? [],
	);
}

function scopedSqlCursor(
	cursor: SqlCursor,
	references: SqlColumnReference[],
): SqlCursor {
	return {
		...cursor,
		numericTypes: new SqlColumnTypes(cursor.numericTypes),
		columnReferences: references,
		ranks: [],
		over: [],
		grouping: createGroupingContext(),
		groupingAllowed: false,
	};
}

function subqueryDefinition(
	kind: ParsedSqlSubquery["kind"],
	leftDefinition: string | undefined,
	cursor: SqlCursor,
	start: number,
): string {
	return JSON.stringify([
		kind,
		leftDefinition,
		tokenDefinition(cursor.tokensSince(start)),
	]);
}

function subqueryInnerColumns(
	references: readonly SqlColumnReference[],
	alias: string,
	joined: boolean,
): string[] {
	return references.map(({ column }) =>
		!joined && column.startsWith(`${alias}.`)
			? column.slice(alias.length + 1)
			: column,
	);
}

function appendSubqueryJoinKeys(
	tokens: readonly SqlToken[],
	outerAliases: readonly string[],
	innerAliases: readonly string[],
	joined: boolean,
	leftKeys: string[],
	rightKeys: string[],
	nullSafeKeys: boolean[],
): void {
	for (const alias of innerAliases) {
		const keys = extractJoinKeys(tokens, outerAliases, alias, true);
		leftKeys.push(...keys.leftKeys);
		nullSafeKeys.push(...(keys.nullSafeKeys ?? keys.leftKeys.map(() => false)));
		rightKeys.push(
			...keys.rightKeys.map((key) => (joined ? `${alias}.${key}` : key)),
		);
	}
}

function moveOuterReferences(
	references: SqlColumnReference[],
	scopes: readonly SqlScope[],
	localAliases: readonly string[],
	sourceLess: boolean,
): void {
	for (let index = references.length - 1; index >= 0; index--) {
		const reference = references[index]!;
		const owner =
			sqlColumnScope(reference.column, scopes, localAliases) ??
			(sourceLess && !reference.column.includes(".")
				? scopes.find((scope) => scope.aliases.length > 0)
				: undefined);
		if (owner) {
			owner.references.push(reference);
			references.splice(index, 1);
		}
	}
}

function parseScopedSubqueryProjections(
	cursor: SqlCursor,
	scoped: SqlCursor,
	kind: ParsedSqlSubquery["kind"],
	outer: readonly SqlScope[],
	subqueries: ParsedSqlSubquery[],
	depth: number,
): ParsedSelectQuery["projections"] {
	delete scoped.inAggregate;
	const projectionSubquery = projectionSubqueryReader(
		scoped,
		subqueries,
		outer,
		depth + 1,
	);
	scoped.scalarSubquery = () => projectionSubquery("scalar");
	scoped.aggregateScalarSubquery = scoped.scalarSubquery;
	scoped.aggregateSubquery = projectionSubquery;
	const projections = parseSubqueryProjections(cursor, scoped, kind);
	delete scoped.scalarSubquery;
	if (scoped.over.length)
		return cursor.fail("OVER subqueries require a registered view");
	return projections;
}

function parseSubqueryProjections(
	cursor: SqlCursor,
	scoped: SqlCursor,
	kind: ParsedSqlSubquery["kind"],
): ParsedSelectQuery["projections"] {
	const projections = parseProjections(scoped);
	if (
		(kind === "in" || kind === "scalar") &&
		projections !== "*" &&
		projections.length !== 1
	)
		return cursor.fail(
			`${kind === "in" ? "IN" : "Scalar subquery"} requires one projected column`,
		);
	if (kind === "in" && projections === "*")
		return cursor.fail("IN requires one projected column");
	if (
		kind === "exists" &&
		projections !== "*" &&
		projections.some((item) => "star" in item)
	)
		return cursor.fail("EXISTS requires a row projection");
	if (scoped.ranks.length)
		return cursor.fail("Rank subqueries require a registered view");
	return projections;
}

function tokenDefinition(tokens: readonly SqlToken[]): string {
	return JSON.stringify(tokens.map(({ kind, value }) => [kind, value]));
}

function parseJoinKind(cursor: SqlCursor): ParsedSqlJoin["kind"] | undefined {
	let kind: ParsedSqlJoin["kind"];
	if (cursor.consumeKeyword("LEFT")) kind = "left";
	else if (cursor.consumeKeyword("RIGHT")) kind = "right";
	else if (cursor.consumeKeyword("FULL")) kind = "full";
	else if (cursor.consumeKeyword("INNER")) kind = "inner";
	else if (cursor.consumeKeyword("CROSS")) {
		if (!cursor.consumeKeyword("JOIN")) cursor.fail("Expected JOIN");
		return "cross";
	} else if (cursor.consumeKeyword("JOIN")) return "inner";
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
				"CROSS",
				"JOIN",
				"LATERAL",
				"UNNEST",
				"ON",
				"FOR",
				"WITH",
				"WHERE",
				"GROUP",
				"HAVING",
				"WINDOW",
				"QUALIFY",
				"UNION",
				"INTERSECT",
				"EXCEPT",
				"ORDER",
				"OFFSET",
				"FETCH",
				"LIMIT",
			].includes(token.value.toUpperCase()))
	) {
		return cursor.parseIdentifier();
	}
	return undefined;
}

interface JoinKeys {
	readonly leftKeys: string[];
	readonly rightKeys: string[];
	readonly nullSafeKeys?: boolean[];
	readonly pure: boolean;
}

function parseJoinConditions(
	cursor: SqlCursor,
	leftAliases: readonly string[],
	rightAlias: string,
	qualifiedLeft: boolean,
): Pick<
	ParsedSqlTableJoin,
	"leftKeys" | "rightKeys" | "nullSafeKeys" | "condition"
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
		return sqlColumnReader(column);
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
		...(keys.nullSafeKeys && { nullSafeKeys: keys.nullSafeKeys }),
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
		const word =
			token.kind === "identifier" && tokens[index - 1]?.value !== "."
				? token.value.toUpperCase()
				: "";
		if (word === "CASE" || (token.kind === "symbol" && token.value === "("))
			depth += 1;
		else if (
			(word === "END" && depth > 0) ||
			(token.kind === "symbol" && token.value === ")")
		) {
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
		const nullSafeKeys = parts.flatMap(
			(part) => part.nullSafeKeys ?? part.leftKeys.map(() => false),
		);
		return {
			leftKeys: parts.flatMap((part) => part.leftKeys),
			rightKeys: parts.flatMap((part) => part.rightKeys),
			...(nullSafeKeys.some(Boolean) && { nullSafeKeys }),
			pure: parts.every((part) => part.pure),
		};
	}
	const identifier = (token: SqlToken | undefined) =>
		token?.kind === "identifier" || token?.kind === "quoted-identifier";
	const keyword = (index: number, word: string) =>
		tokens[index]?.kind === "identifier" &&
		tokens[index]?.value.toUpperCase() === word;
	const nullSafe =
		tokens.length === 10 &&
		keyword(3, "IS") &&
		keyword(4, "NOT") &&
		keyword(5, "DISTINCT") &&
		keyword(6, "FROM");
	const equality =
		tokens.length === 7 &&
		tokens[3]?.kind === "operator" &&
		tokens[3].value === "=";
	const secondIndex = nullSafe ? 7 : 4;
	if (
		(nullSafe || equality) &&
		identifier(tokens[0]) &&
		tokens[1]?.value === "." &&
		identifier(tokens[2]) &&
		identifier(tokens[secondIndex]) &&
		tokens[secondIndex + 1]?.value === "." &&
		identifier(tokens[secondIndex + 2])
	) {
		const first = tokens[0]!.value;
		const second = tokens[secondIndex]!.value;
		const firstKey = tokens[2]!.value;
		const secondKey = tokens[secondIndex + 2]!.value;
		if (leftAliases.includes(first) && second === rightAlias)
			return {
				leftKeys: [qualifiedLeft ? `${first}.${firstKey}` : firstKey],
				rightKeys: [secondKey],
				...(nullSafe && { nullSafeKeys: [true] }),
				pure: true,
			};
		if (first === rightAlias && leftAliases.includes(second))
			return {
				leftKeys: [qualifiedLeft ? `${second}.${secondKey}` : secondKey],
				rightKeys: [firstKey],
				...(nullSafe && { nullSafeKeys: [true] }),
				pure: true,
			};
	}
	return { leftKeys: [], rightKeys: [], pure: false };
}

function parseHaving(
	cursor: SqlCursor,
	groupBy: readonly string[],
	outer: readonly SqlScope[] = [],
	localAliases: readonly string[] = [],
	subquery?: SqlSubqueryParser,
): ParsedSelectQuery["having"] {
	if (!cursor.consumeKeyword("HAVING")) return undefined;
	cursor.groupingAllowed = true;
	const aggregates: SqlAggregateProjection[] = [];
	const used = new Set(groupBy);
	const expression = parseCondition(
		cursor,
		(token) => {
			if (
				token.kind === "identifier" &&
				cursor.current()?.value === "(" &&
				!isSqlScalarFunction(token.value) &&
				token.value.toUpperCase() !== "EXTRACT" &&
				!isSqlTimestampFunction(token.value) &&
				cursor.consumeSymbol("(")
			) {
				const call = parseAggregateCall(cursor, token.value);
				let projection = aggregates.find(
					(item) =>
						item.aggregate === call.aggregate &&
						item.column === call.column &&
						item.distinct === call.distinct &&
						item.ignoreNulls === call.ignoreNulls &&
						item.onNull === call.onNull &&
						item.keyExpression?.definition === call.keyExpression?.definition &&
						item.percentageExpression?.definition ===
							call.percentageExpression?.definition &&
						item.frequencyExpression?.definition ===
							call.frequencyExpression?.definition &&
						item.filter?.definition === call.filter?.definition &&
						item.expression?.definition === call.expression?.definition &&
						item.separatorExpression?.definition ===
							call.separatorExpression?.definition &&
						JSON.stringify(item.columns) === JSON.stringify(call.columns),
				);
				if (!projection) {
					let alias = `__having_${aggregates.length}`;
					while (used.has(alias)) alias += "_";
					used.add(alias);
					projection = { ...call, alias, arithmetic: true };
					aggregates.push(projection);
				}
				const { alias } = projection;
				return sqlColumnReader(alias);
			}
			const column = finishColumnName(cursor, token.value);
			const owner = sqlColumnScope(column, outer, localAliases);
			if (owner) {
				owner.references.push({ column, position: token.position });
				return sqlColumnReader(column);
			}
			const reference = { column, position: token.position };
			cursor.columnReferences.push(reference);
			cursor.grouping.havingReferences.push(reference);
			return (row) =>
				readSqlColumn(row, groupedColumn(cursor.grouping, column));
		},
		subquery,
	);
	cursor.groupingAllowed = false;
	return { predicate: (row) => expression(row) === true, aggregates };
}

/** Whether a projection contains an aggregate value. */
export function sqlHasAggregate(
	projection: SqlColumnProjection | SqlAggregateProjection,
): boolean {
	return (
		"aggregate" in projection ||
		Boolean(
			projection.expression?.aggregates?.length ||
				projection.expression?.grouping,
		)
	);
}

/** Assigns stable names to aggregate values used by projections and HAVING. */
export function sqlAggregationColumns(
	projections: readonly (SqlColumnProjection | SqlAggregateProjection)[],
	groupBy: readonly string[],
	having: readonly SqlAggregateProjection[],
	prefix = "__aggregate_",
): {
	readonly aggregates: readonly SqlAggregateProjection[];
	readonly columns: readonly SqlColumnProjection[];
} {
	const aggregates = [...having];
	const used = new Set([...groupBy, ...aggregates.map(({ alias }) => alias)]);
	const columns = projections.map((projection, index) => {
		if (!("aggregate" in projection)) {
			for (const slot of projection.expression?.aggregates ?? []) {
				while (used.has(slot.alias)) slot.alias += "_";
				used.add(slot.alias);
				aggregates.push({
					...slot.projection,
					alias: slot.alias,
					arithmetic: true,
				});
			}
			return projection;
		}
		let name = `${prefix}${index}`;
		while (used.has(name)) name += "_";
		used.add(name);
		aggregates.push({ ...projection, alias: name });
		return { column: name, alias: projection.alias };
	});
	return { aggregates, columns };
}

function parseAggregateCall(
	cursor: SqlCursor,
	name: string,
): Omit<SqlAggregateProjection, "alias"> {
	const previous = cursor.inAggregate;
	const previousScalar = cursor.scalarSubquery;
	cursor.inAggregate = true;
	if (cursor.aggregateScalarSubquery)
		cursor.scalarSubquery = cursor.aggregateScalarSubquery;
	try {
		return parseAggregateCallBody(cursor, name);
	} finally {
		if (previous) cursor.inAggregate = previous;
		else delete cursor.inAggregate;
		if (previousScalar) cursor.scalarSubquery = previousScalar;
		else delete cursor.scalarSubquery;
	}
}

function parseAggregateCallBody(
	cursor: SqlCursor,
	name: string,
): Omit<SqlAggregateProjection, "alias"> {
	const aggregate = name.toLowerCase();
	if (!isAggregateFunction(aggregate))
		return cursor.fail(`Unknown aggregate ${name}`);
	const functionName = aggregate === "variance" ? "var_samp" : aggregate;
	const distinct = cursor.consumeKeyword("DISTINCT");
	const all = !distinct && cursor.consumeKeyword("ALL");
	let column: string | undefined;
	let columns: string[] | undefined;
	let expression: SqlAggregateInput | undefined;
	let percentageExpression: SqlAggregateInput | undefined;
	let frequencyExpression: SqlAggregateInput | undefined;
	let separatorExpression: SqlAggregateInput | undefined;
	let keyExpression: SqlAggregateInput | undefined;
	let ignoreNulls = false;
	let onNull: "NULL" | "ABSENT" | undefined;
	if (aggregate === "first_value" || aggregate === "last_value") {
		if (distinct || all)
			return cursor.fail(`${name} does not accept DISTINCT or ALL`);
		expression = parseAggregateExpression(cursor);
	} else if (aggregate === "percentile") {
		if (distinct || all)
			return cursor.fail(`${name} does not accept DISTINCT or ALL`);
		expression = parseAggregateExpression(cursor);
		if (!cursor.consumeSymbol(","))
			return cursor.fail("Expected percentage in PERCENTILE");
		percentageExpression = parsePercentilePercentage(cursor);
		if (cursor.consumeSymbol(","))
			frequencyExpression = parseAggregateExpression(cursor);
	} else if (aggregate === "listagg") {
		if (distinct || all)
			return cursor.fail(`${name} does not accept DISTINCT or ALL`);
		expression = parseAggregateExpression(cursor);
		if (cursor.consumeSymbol(","))
			separatorExpression = parseAggregateExpression(cursor);
	} else if (aggregate === "array_agg") {
		expression = parseAggregateExpression(cursor);
		if (cursor.consumeKeyword("RESPECT")) {
			if (!cursor.consumeKeyword("NULLS"))
				return cursor.fail("Expected NULLS after RESPECT");
		} else if (cursor.consumeKeyword("IGNORE")) {
			if (!cursor.consumeKeyword("NULLS"))
				return cursor.fail("Expected NULLS after IGNORE");
			ignoreNulls = true;
		}
		if (cursor.current()?.value.toUpperCase() === "ORDER")
			return cursor.fail("ORDER BY is not supported by ARRAY_AGG");
	} else if (aggregate === "json_arrayagg" || aggregate === "json_objectagg") {
		if (distinct || all)
			return cursor.fail(`${name} does not accept DISTINCT or ALL`);
		if (aggregate === "json_objectagg") {
			cursor.consumeKeyword("KEY");
			keyExpression = parseAggregateExpression(cursor);
			if (!cursor.consumeKeyword("VALUE"))
				return cursor.fail("Expected VALUE after JSON_OBJECTAGG key");
			expression = parseAggregateExpression(cursor);
		} else expression = parseAggregateExpression(cursor);
		onNull = parseSqlJsonNullPolicy(
			cursor,
			aggregate === "json_arrayagg" ? "ABSENT" : "NULL",
		);
	} else if (cursor.consumeSymbol("*")) {
		if (aggregate !== "count" || distinct || all)
			cursor.fail("Only COUNT(*) accepts *");
	} else if (startsAggregateInput(cursor)) {
		expression = parseAggregateExpression(cursor);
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
	let filter: SqlAggregateFilter | undefined;
	if (cursor.consumeKeyword("FILTER")) {
		if (!cursor.consumeSymbol("(")) cursor.fail("Expected ( after FILTER");
		if (!cursor.consumeKeyword("WHERE"))
			cursor.fail("Expected WHERE after FILTER (");
		const start = cursor.mark();
		const columns: string[] = [];
		const predicate = parseCondition(
			cursor,
			(token) => {
				const name = finishColumnName(cursor, token.value);
				columns.push(name);
				cursor.columnReferences.push({
					column: name,
					position: token.position,
				});
				return sqlColumnReader(name);
			},
			cursor.aggregateSubquery,
		);
		filter = {
			evaluate: (row) => predicate(row) === true,
			columns,
			definition: tokenDefinition(cursor.tokensSince(start)),
		};
		if (!cursor.consumeSymbol(")")) cursor.fail("Expected ) after FILTER");
	}
	return {
		aggregate: functionName,
		...(column !== undefined && { column }),
		...(columns && { columns }),
		...(expression && { expression }),
		...(percentageExpression && { percentageExpression }),
		...(frequencyExpression && { frequencyExpression }),
		...(separatorExpression && { separatorExpression }),
		...(keyExpression && { keyExpression }),
		...(ignoreNulls && { ignoreNulls }),
		...(onNull && { onNull }),
		...(filter && { filter }),
		...(distinct && { distinct }),
	};
}

function parseAggregateExpression(cursor: SqlCursor): SqlAggregateInput {
	const start = cursor.mark();
	const references: string[] = [];
	const resolveColumn = (token: SqlToken): SqlExpression => {
		const column = finishColumnName(cursor, token.value);
		references.push(column);
		cursor.columnReferences.push({ column, position: token.position });
		return sqlColumnReader(column);
	};
	const reader = parseArithmeticReader(cursor, resolveColumn);
	return {
		...(reader.numericType && { numericType: reader.numericType }),
		evaluate: (row) => reader(row).value,
		evaluateValue: (row) => {
			const result = reader(row);
			return {
				value: result.value,
				integer: result.integer,
				...(result.integerBits !== undefined && {
					integerBits: result.integerBits,
				}),
				...(result.jsonVariant && { jsonVariant: true as const }),
			};
		},
		columns: references,
		definition: tokenDefinition(cursor.tokensSince(start)),
	};
}

function parsePercentilePercentage(cursor: SqlCursor): SqlAggregateInput {
	const start = cursor.mark();
	if (!cursor.consumeKeyword("ARRAY")) return parseAggregateExpression(cursor);
	if (!cursor.consumeSymbol("["))
		return cursor.fail("Expected [ after ARRAY in PERCENTILE");
	const elements: SqlAggregateInput[] = [];
	if (!cursor.consumeSymbol("]")) {
		do elements.push(parseAggregateExpression(cursor));
		while (cursor.consumeSymbol(","));
		if (!cursor.consumeSymbol("]"))
			return cursor.fail("Expected ] after PERCENTILE percentage array");
	}
	return {
		evaluate: (row) => elements.map((element) => element.evaluate(row)),
		columns: elements.flatMap((element) => element.columns),
		definition: tokenDefinition(cursor.tokensSince(start)),
	};
}

function startsAggregateInput(cursor: SqlCursor): boolean {
	const token = cursor.current();
	return Boolean(
		startsArithmeticProjection(cursor) ||
			token?.kind === "number" ||
			token?.kind === "string" ||
			(token?.kind === "identifier" &&
				(["NULL", "TRUE", "FALSE"].includes(token.value.toUpperCase()) ||
					cursor.peek(1)?.value === "(")),
	);
}

function parseOverWindow(cursor: SqlCursor): SqlOverWindow {
	const expect = (word: string) => {
		if (!cursor.consumeKeyword(word)) cursor.fail(`Expected ${word}`);
	};
	const column = () => {
		const position = cursor.current()?.position ?? cursor.end;
		const name = finishColumnName(cursor, cursor.parseIdentifier());
		cursor.columnReferences.push({ column: name, position });
		return name;
	};
	if (!cursor.consumeSymbol("(")) return cursor.fail("Expected (");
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
		let nullsFirst = !descending;
		if (cursor.consumeKeyword("NULLS")) {
			if (cursor.consumeKeyword("FIRST")) nullsFirst = true;
			else if (cursor.consumeKeyword("LAST")) nullsFirst = false;
			else cursor.fail("Expected FIRST or LAST");
		}
		orderBy.push({ column: name, descending, nullsFirst });
	} while (cursor.consumeSymbol(","));
	const explicitFrame = ["ROWS", "RANGE"].includes(
		cursor.current()?.value.toUpperCase() ?? "",
	);
	const frame = parseOverFrame(cursor);
	if (!cursor.consumeSymbol(")")) return cursor.fail("Expected ) after OVER");
	return {
		partitionBy,
		orderBy: orderBy[0]!,
		...(orderBy.length > 1 && { thenBy: orderBy.slice(1) }),
		...(explicitFrame && { explicitFrame: true }),
		frame,
	};
}

function parseOverFrame(cursor: SqlCursor): SqlOverWindow["frame"] {
	const kind = cursor.consumeKeyword("ROWS")
		? "rows"
		: cursor.consumeKeyword("RANGE")
			? "range"
			: undefined;
	if (!kind) return { kind: "range" };
	const between = cursor.consumeKeyword("BETWEEN");
	let preceding: number | undefined;
	let interval: true | undefined;
	if (cursor.consumeKeyword("CURRENT")) {
		if (!cursor.consumeKeyword("ROW")) return cursor.fail("Expected ROW");
		preceding = 0;
	} else {
		if (!cursor.consumeKeyword("UNBOUNDED")) {
			if (
				kind === "range" &&
				cursor.current()?.value.toUpperCase() === "INTERVAL"
			) {
				preceding = parseWindowInterval(cursor);
				interval = true;
			} else {
				const value = cursor.take();
				if (
					value?.kind !== "number" ||
					(kind === "rows" && !/^\d+$/u.test(value.value))
				)
					return cursor.fail("Expected a frame offset");
				preceding = Number(value.value);
			}
			if (
				!Number.isFinite(preceding) ||
				preceding < 0 ||
				(kind === "rows" && !Number.isSafeInteger(preceding))
			)
				return cursor.fail("Invalid frame offset");
		}
		if (!cursor.consumeKeyword("PRECEDING"))
			return cursor.fail("Expected PRECEDING");
	}
	if (
		between &&
		(!cursor.consumeKeyword("AND") ||
			!cursor.consumeKeyword("CURRENT") ||
			!cursor.consumeKeyword("ROW"))
	)
		return cursor.fail("OVER frames must end at CURRENT ROW");
	return {
		kind,
		...(preceding !== undefined && { preceding }),
		...(interval && { interval }),
	};
}

function parseNamedOverWindows(cursor: SqlCursor): Map<string, SqlOverWindow> {
	const windows = new Map<string, SqlOverWindow>();
	if (!cursor.consumeKeyword("WINDOW")) return windows;
	do {
		const name = cursor.parseIdentifier().toLowerCase();
		if (windows.has(name)) return cursor.fail(`Duplicate window ${name}`);
		if (!cursor.consumeKeyword("AS")) return cursor.fail("Expected AS");
		windows.set(name, parseOverWindow(cursor));
	} while (cursor.consumeSymbol(","));
	return windows;
}

function registerOverAggregate(
	cursor: SqlCursor,
	aggregate: Omit<SqlAggregateProjection, "alias">,
): string | undefined {
	if (!cursor.consumeKeyword("OVER")) return undefined;
	if (
		aggregate.aggregate === "json_arrayagg" ||
		aggregate.aggregate === "json_objectagg"
	)
		return cursor.fail(
			`${aggregate.aggregate.toUpperCase()} does not support OVER windows`,
		);
	const column = `__sql_over_${cursor.over.length}`;
	const window =
		cursor.current()?.value === "("
			? parseOverWindow(cursor)
			: cursor.parseIdentifier().toLowerCase();
	cursor.over.push({ column, aggregate, window });
	return column;
}

function isNavigationFunction(name: string): boolean {
	return ["LAG", "LEAD"].includes(name.toUpperCase());
}

function registerNavigation(cursor: SqlCursor, name: string): string {
	const start = cursor.mark();
	const resolve = (token: SqlToken): SqlExpression => {
		const column = finishColumnName(cursor, token.value);
		cursor.columnReferences.push({ column, position: token.position });
		return sqlColumnReader(column);
	};
	const value = parseArithmeticExpression(cursor, resolve);
	let offset = 1;
	let fallback: SqlExpression = () => null;
	if (cursor.consumeSymbol(",")) {
		const negative = cursor.current()?.value === "-";
		if (negative) cursor.take();
		const sign = negative ? -1 : 1;
		if (sign === 1 && cursor.current()?.value === "+") cursor.take();
		const token = cursor.take();
		if (token?.kind !== "number" || !/^\d+$/u.test(token.value))
			return cursor.fail("Navigation offset must be an integer");
		offset = sign * Number(token.value);
		if (!Number.isSafeInteger(offset))
			return cursor.fail("Invalid navigation offset");
		if (cursor.consumeSymbol(","))
			fallback = parseArithmeticExpression(cursor, resolve);
	}
	if (!cursor.consumeSymbol(")")) return cursor.fail("Expected )");
	const definition = `${name.toUpperCase()}(${cursor.textSince(start)}`;
	if (!cursor.consumeKeyword("OVER")) return cursor.fail("Expected OVER");
	const window =
		cursor.current()?.value === "("
			? parseOverWindow(cursor)
			: cursor.parseIdentifier().toLowerCase();
	const column = `__sql_over_${cursor.over.length}`;
	cursor.over.push({
		column,
		navigation: {
			distance: name.toUpperCase() === "LAG" ? -offset : offset,
			value,
			fallback,
			definition,
			numericType: () =>
				widerSqlNumericType(value.numericType?.(), fallback.numericType?.()),
		},
		window,
	});
	return column;
}

function resolveOverAggregates(
	cursor: SqlCursor,
	windows: ReadonlyMap<string, SqlOverWindow>,
): SqlOverProjection[] {
	return cursor.over.map(({ column, aggregate, navigation, window }) => {
		const resolved = typeof window === "string" ? windows.get(window) : window;
		if (!resolved) return cursor.fail(`Unknown window ${window}`);
		if (navigation) {
			if (resolved.explicitFrame)
				return cursor.fail("Navigation functions cannot use a frame clause");
			return { column, navigation, window: resolved };
		}
		if (
			resolved.thenBy &&
			resolved.frame.kind === "range" &&
			(resolved.frame.interval || (resolved.frame.preceding ?? 0) > 0)
		)
			return cursor.fail("Bounded RANGE requires one ordering column");
		return { column, aggregate: aggregate!, window: resolved };
	});
}

type SqlRankingFunction = "row_number" | "rank" | "dense_rank";

function rankingFunction(
	token: SqlToken | undefined,
): SqlRankingFunction | undefined {
	if (token?.kind !== "identifier") return undefined;
	const name = token.value.toLowerCase();
	return name === "row_number" || name === "rank" || name === "dense_rank"
		? name
		: undefined;
}

function parseRankExpression(
	cursor: SqlCursor,
	kind: SqlRankingFunction,
): PendingSqlRank {
	if (!cursor.consumeSymbol("(") || !cursor.consumeSymbol(")"))
		return cursor.fail("Ranking functions require empty arguments");
	if (!cursor.consumeKeyword("OVER")) return cursor.fail("Expected OVER");
	const window =
		cursor.current()?.value === "("
			? parseOverWindow(cursor)
			: cursor.parseIdentifier().toLowerCase();
	return { kind, window };
}

function resolveRankExpression(
	pending: PendingSqlRank,
	windows: ReadonlyMap<string, SqlOverWindow>,
	cursor: SqlCursor,
): SqlRankExpression {
	const window =
		typeof pending.window === "string"
			? windows.get(pending.window)
			: pending.window;
	if (!window) return cursor.fail(`Unknown window ${pending.window}`);
	if (window.explicitFrame)
		return cursor.fail("Ranking functions cannot use a frame clause");
	return {
		...(pending.kind !== "row_number" && { kind: pending.kind }),
		partitionBy: window.partitionBy,
		orderBy: [window.orderBy, ...(window.thenBy ?? [])],
	};
}

function registerRank(
	cursor: SqlCursor,
	expression: PendingSqlRank,
	index = -1,
	alias = "",
): string {
	const column = `__sql_rank_${cursor.ranks.length}`;
	cursor.ranks.push({ expression, index, alias, column });
	return column;
}

function isRankIntegerTokens(tokens: readonly SqlToken[]): boolean {
	const value =
		tokens[0]?.value === "+" || tokens[0]?.value === "-"
			? tokens.slice(1)
			: tokens;
	return (
		value.length === 1 &&
		value[0]?.kind === "number" &&
		/^\d+$/u.test(value[0].value)
	);
}

function isRankCallTokens(tokens: readonly SqlToken[]): boolean {
	if (
		!rankingFunction(tokens[0]) ||
		tokens[1]?.value !== "(" ||
		tokens[2]?.value !== ")" ||
		tokens[3]?.value.toUpperCase() !== "OVER"
	)
		return false;
	if (tokens[4]?.value !== "(") return tokens.length === 5;
	let depth = 0;
	for (let index = 4; index < tokens.length; index++) {
		if (tokens[index]?.value === "(") depth++;
		if (tokens[index]?.value === ")" && --depth === 0)
			return index === tokens.length - 1;
	}
	return false;
}

/** Keeps simple rank bounds on the bounded ranking operator. */
function useLegacyRank(cursor: SqlCursor): boolean {
	if (
		cursor.ranks.length > 1 ||
		cursor.ranks.some(({ index }) => index < 0) ||
		(cursor.over.length &&
			(cursor.ranks.length ||
				cursor.current()?.value.toUpperCase() === "QUALIFY"))
	)
		return false;
	if (cursor.current()?.value.toUpperCase() !== "QUALIFY") return true;
	const tokens: SqlToken[] = [];
	for (let offset = 1; ; offset++) {
		const token = cursor.peek(offset);
		if (!token || token.value === ";") break;
		tokens.push(token);
	}
	let depth = 0;
	for (let index = 0; index < tokens.length; index++) {
		const token = tokens[index]!;
		if (token.value === "(") depth++;
		else if (token.value === ")") depth--;
		else if (
			!depth &&
			token.kind === "operator" &&
			["=", "!=", "<>", "<", "<=", ">", ">="].includes(token.value)
		) {
			const left = tokens.slice(0, index);
			const right = tokens.slice(index + 1);
			const rank = isRankIntegerTokens(left)
				? right
				: isRankIntegerTokens(right)
					? left
					: [];
			return cursor.ranks.length
				? rank.length === 1 && rank[0]?.value === cursor.ranks[0]?.alias
				: isRankCallTokens(rank);
		}
	}
	return false;
}

function parseGeneralQualify(
	cursor: SqlCursor,
	projections: ParsedSelectQuery["projections"],
): ParsedSelectQuery["qualify"] {
	if (!cursor.consumeKeyword("QUALIFY")) return undefined;
	const expression = parseCondition(cursor, (token) => {
		const kind = rankingFunction(token);
		if (kind && cursor.current()?.value === "(") {
			const column = registerRank(cursor, parseRankExpression(cursor, kind));
			return sqlColumnReader(column);
		}
		if (token.kind === "identifier" && cursor.consumeSymbol("(")) {
			const column = isNavigationFunction(token.value)
				? registerNavigation(cursor, token.value)
				: registerOverAggregate(
						cursor,
						parseAggregateCall(cursor, token.value),
					);
			if (!column) return cursor.fail("QUALIFY aggregates require OVER");
			return sqlColumnReader(column);
		}
		const column = finishColumnName(cursor, token.value);
		const projection =
			projections === "*"
				? undefined
				: projections.find(
						(item) =>
							!("aggregate" in item) && !item.star && item.alias === column,
					);
		if (projection && !("aggregate" in projection))
			return (row) => readSqlProjection(row, projection);
		cursor.columnReferences.push({ column, position: token.position });
		return sqlColumnReader(column);
	});
	if (!cursor.ranks.length && !cursor.over.length)
		return cursor.fail("QUALIFY requires a window function");
	return (row) => expression(row) === true;
}

function parseQualify(
	cursor: SqlCursor,
	windows: ReadonlyMap<string, SqlOverWindow>,
): ParsedSqlRank | undefined {
	if (cursor.ranks.length > 1)
		cursor.fail("Only one ranking function is supported");
	const projected = cursor.ranks[0];
	if (!cursor.consumeKeyword("QUALIFY"))
		return projected
			? {
					...resolveRankExpression(projected.expression, windows, cursor),
					limit: Number.MAX_SAFE_INTEGER,
					projectionIndex: projected.index,
				}
			: undefined;
	const reversed =
		cursor.current()?.kind === "number" ||
		(["+", "-"].includes(cursor.current()?.value ?? "") &&
			cursor.peek(1)?.kind === "number");
	const filter = reversed ? parseRankFilter(cursor, true) : undefined;
	let expression: PendingSqlRank;
	const kind = rankingFunction(cursor.current());
	if (kind && cursor.peek(1)?.value === "(") {
		cursor.take();
		if (projected) return cursor.fail("Use the projected ranking alias");
		expression = parseRankExpression(cursor, kind);
	} else {
		const alias = cursor.parseIdentifier();
		if (!projected || alias !== projected.alias)
			return cursor.fail("QUALIFY must reference a ranking function");
		expression = projected.expression;
	}
	return {
		...resolveRankExpression(expression, windows, cursor),
		...(filter ?? parseRankFilter(cursor)),
		...(projected && { projectionIndex: projected.index }),
	};
}

function parseRankFilter(
	cursor: SqlCursor,
	reversed = false,
): Pick<ParsedSqlRank, "limit" | "filter"> {
	let value = reversed ? parseRankInteger(cursor) : undefined;
	const operator = cursor.take();
	if (
		operator?.kind !== "operator" ||
		!["=", "!=", "<>", "<", "<=", ">", ">="].includes(operator.value)
	)
		return cursor.fail("QUALIFY requires an integer rank comparison");
	value ??= parseRankInteger(cursor);
	const comparison = reversed
		? ((
				{ "<": ">", "<=": ">=", ">": "<", ">=": "<=" } as Record<string, string>
			)[operator.value] ?? operator.value)
		: operator.value;
	switch (comparison) {
		case "<=":
			return { limit: Math.max(0, value) };
		case "<":
			return { limit: value <= 1 ? 0 : value - 1 };
		case "=":
			return value <= 1
				? { limit: Math.max(0, value) }
				: { limit: value, filter: { operator: "eq", value } };
		case "!=":
		case "<>":
			return value < 1
				? { limit: Number.MAX_SAFE_INTEGER }
				: { limit: Number.MAX_SAFE_INTEGER, filter: { operator: "ne", value } };
		case ">":
			return value < 1
				? { limit: Number.MAX_SAFE_INTEGER }
				: { limit: Number.MAX_SAFE_INTEGER, filter: { operator: "gt", value } };
		default:
			return value <= 1
				? { limit: Number.MAX_SAFE_INTEGER }
				: { limit: Number.MAX_SAFE_INTEGER, filter: { operator: "ge", value } };
	}
}

function parseRankInteger(cursor: SqlCursor): number {
	const negative = cursor.current()?.value === "-";
	if (negative || cursor.current()?.value === "+") cursor.take();
	const token = cursor.take();
	if (token?.kind !== "number" || !/^\d+$/u.test(token.value))
		return cursor.fail("QUALIFY requires an integer rank comparison");
	const value = Number(token.value) * (negative ? -1 : 1);
	if (!Number.isSafeInteger(value))
		return cursor.fail("Rank comparison is out of range");
	return value;
}

function arithmeticInCoalesce(cursor: SqlCursor): boolean {
	let depth = 1;
	for (let offset = 2; ; offset++) {
		const token = cursor.peek(offset);
		if (!token) return false;
		if (
			token.kind === "identifier" &&
			["CASE", "CAST", "TRY_CAST", "SELECT", "VALUES"].includes(
				token.value.toUpperCase(),
			)
		)
			return true;
		if (token.kind === "symbol" && token.value === "(") depth++;
		else if (token.kind === "symbol" && token.value === ")") {
			if (--depth === 0)
				return (
					arithmeticOperator(cursor.peek(offset + 1)) !== undefined ||
					isConcatOperator(cursor.peek(offset + 1))
				);
		} else if (
			arithmeticOperator(token) ||
			isConcatOperator(token) ||
			(token.kind === "identifier" &&
				cursor.peek(offset + 1)?.value === "(" &&
				(rankingFunction(token) ||
					isSqlScalarFunction(token.value) ||
					isAggregateFunction(token.value.toLowerCase()) ||
					isNavigationFunction(token.value)))
		)
			return true;
	}
}

function arithmeticAfterCall(cursor: SqlCursor): boolean {
	let depth = 0;
	for (let offset = 1; ; offset++) {
		const token = cursor.peek(offset);
		if (!token) return false;
		if (token.kind !== "symbol") continue;
		if (token.value === "(") depth++;
		else if (token.value === ")" && --depth === 0) {
			let end = offset + 1;
			const filter = cursor.peek(end);
			if (
				filter?.kind === "identifier" &&
				filter.value.toUpperCase() === "FILTER"
			) {
				if (cursor.peek(end + 1)?.value !== "(") return false;
				end += 2;
				let level = 1;
				while (level) {
					const part = cursor.peek(end++);
					if (!part) return false;
					if (part.kind === "symbol" && part.value === "(") level++;
					if (part.kind === "symbol" && part.value === ")") level--;
				}
			}
			const next = cursor.peek(end);
			if (next?.kind !== "identifier" || next.value.toUpperCase() !== "OVER")
				return arithmeticOperator(next) !== undefined || isConcatOperator(next);
			end++;
			if (cursor.peek(end)?.value === "(") {
				let level = 0;
				do {
					const part = cursor.peek(end++);
					if (!part) return false;
					if (part.kind === "symbol" && part.value === "(") level++;
					if (part.kind === "symbol" && part.value === ")") level--;
				} while (level);
			} else end++;
			return (
				arithmeticOperator(cursor.peek(end)) !== undefined ||
				isConcatOperator(cursor.peek(end))
			);
		}
	}
}

function startsArithmeticProjection(cursor: SqlCursor): boolean {
	const token = cursor.current();
	if (!token) return false;
	if (
		token.kind === "identifier" &&
		(((token.value.toUpperCase() === "ARRAY" ||
			token.value.toUpperCase() === "MAP") &&
			cursor.peek(1)?.value === "[") ||
			(token.value.toUpperCase() === "ROW" && cursor.peek(1)?.value === "("))
	)
		return true;
	if (
		token.kind === "identifier" &&
		isSqlBareCurrentTimeFunction(token.value) &&
		cursor.peek(1)?.value !== "("
	)
		return true;
	if (
		token.kind === "identifier" &&
		(token.value.toUpperCase() === "CASE" ||
			(["CAST", "TRY_CAST"].includes(token.value.toUpperCase()) &&
				cursor.peek(1)?.value === "("))
	)
		return true;
	if (
		token.kind === "identifier" &&
		(token.value.toUpperCase() === "EXTRACT" ||
			isSqlTimestampFunction(token.value) ||
			isSqlScalarFunction(token.value) ||
			isSqlGroupingFunction(token.value)) &&
		cursor.peek(1)?.value === "("
	)
		return true;
	if (
		token.kind === "identifier" &&
		token.value.toUpperCase() === "COALESCE" &&
		cursor.peek(1)?.value === "("
	)
		return arithmeticInCoalesce(cursor);
	if (token.kind === "identifier" && cursor.peek(1)?.value === "(")
		return arithmeticAfterCall(cursor);
	if (token.kind === "symbol" && token.value === "(") return true;
	if (token.kind === "operator" && ["+", "-"].includes(token.value))
		return true;
	const qualified =
		cursor.peek(1)?.kind === "symbol" && cursor.peek(1)?.value === ".";
	const next = cursor.peek(qualified ? 3 : 1);
	return arithmeticOperator(next) !== undefined || isConcatOperator(next);
}

/** Finds a predicate outside function arguments and CASE expressions. */
function startsBooleanProjection(cursor: SqlCursor): boolean {
	let wrappers = 0;
	while (
		cursor.peek(wrappers)?.kind === "symbol" &&
		cursor.peek(wrappers)?.value === "("
	)
		wrappers++;
	let depth = 0;
	let cases = 0;
	for (let offset = 0; ; offset++) {
		const token = cursor.peek(offset);
		if (!token) return false;
		if (token.kind === "symbol") {
			if (token.value === "(" || token.value === "[") depth++;
			else if (token.value === ")" || token.value === "]") {
				if (--depth < 0) return false;
			} else if (token.value === "," && depth === 0) return false;
		} else if (token.kind === "identifier") {
			const word = token.value.toUpperCase();
			if (word === "CASE") cases++;
			else if (word === "END" && cases) cases--;
			else if (!cases && depth <= wrappers) {
				if (["WHEN", "THEN", "ELSE", "END"].includes(word)) return false;
				if (
					["AS", "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT"].includes(
						word,
					)
				)
					return false;
				if (
					[
						"IS",
						"IN",
						"BETWEEN",
						"AND",
						"OR",
						"NOT",
						"EXISTS",
						"LIKE",
						"SIMILAR",
					].includes(word)
				)
					return true;
			}
		} else if (
			!cases &&
			depth <= wrappers &&
			token.kind === "operator" &&
			["=", "<>", "!=", "<", "<=", ">", ">="].includes(token.value)
		)
			return true;
	}
}

function parseArithmeticProjection(
	cursor: SqlCursor,
	index: number,
	predicate = false,
): SqlColumnProjection {
	const columns: string[] = [];
	const references: SqlColumnReference[] = [];
	cursor.grouping.projections.push({ columns, references });
	const aggregates: SqlExpressionAggregate[] = [];
	const groupingCalls = cursor.grouping.calls.length;
	const resolve = (token: SqlToken): SqlExpression => {
		const kind = rankingFunction(token);
		if (kind && cursor.current()?.value === "(") {
			const column = registerRank(cursor, parseRankExpression(cursor, kind));
			return sqlColumnReader(column);
		}
		if (token.kind === "identifier" && cursor.consumeSymbol("(")) {
			if (isNavigationFunction(token.value)) {
				const column = registerNavigation(cursor, token.value);
				return sqlColumnReader(column);
			}
			const projection = parseAggregateCall(cursor, token.value);
			const over = registerOverAggregate(cursor, {
				...projection,
				arithmetic: true,
			});
			if (over) return sqlColumnReader(over);
			const aggregate = {
				projection,
				alias: `__sql_expression_${index}_${aggregates.length}`,
			};
			aggregates.push(aggregate);
			return Object.assign(
				(row: Readonly<Record<string, unknown>>) =>
					readSqlColumn(row, aggregate.alias),
				{ sqlColumn: () => aggregate.alias },
			);
		}
		const column = finishColumnName(cursor, token.value);
		columns.push(column);
		references.push({ column, position: token.position });
		cursor.columnReferences.push({ column, position: token.position });
		return (row) => readSqlColumn(row, groupedColumn(cursor.grouping, column));
	};
	const reader = predicate ? undefined : parseArithmeticReader(cursor, resolve);
	const evaluate = reader
		? (row: Readonly<Record<string, unknown>>) => reader(row).value
		: parseCondition(cursor, resolve, cursor.aggregateSubquery);
	const alias = cursor.consumeKeyword("AS")
		? cursor.parseIdentifier()
		: `EXPR$${index}`;
	return {
		column: alias,
		alias,
		expression: {
			evaluate,
			...(reader?.numericType && { numericType: reader.numericType }),
			columns,
			...(aggregates.length && { aggregates }),
			...(cursor.grouping.calls.length > groupingCalls && { grouping: true }),
		},
	};
}

function parseProjections(
	cursor: SqlCursor,
): readonly (SqlColumnProjection | SqlAggregateProjection)[] | "*" {
	const { current, consumeKeyword, consumeSymbol, parseIdentifier } = cursor;
	cursor.groupingAllowed = true;
	const star = consumeSymbol("*");
	if (star && !consumeSymbol(",")) {
		cursor.groupingAllowed = false;
		return "*";
	}
	const columns: (SqlColumnProjection | SqlAggregateProjection)[] = star
		? [{ column: "*", alias: "*", star: true }]
		: [];
	const aliases = new Set<string>(star ? ["*"] : []);
	do {
		const start = cursor.mark();
		const position = current()?.position ?? cursor.end;
		const predicate = startsBooleanProjection(cursor);
		if (predicate || startsArithmeticProjection(cursor)) {
			const expression = parseArithmeticProjection(
				cursor,
				columns.length,
				predicate,
			);
			claimOutputColumn(aliases, expression.alias, position);
			columns.push(expression);
			continue;
		}
		const literal = parseLiteralProjection(cursor, columns.length);
		if (literal) {
			claimOutputColumn(aliases, literal.alias, position);
			columns.push(literal);
			continue;
		}
		const unquoted = current()?.kind === "identifier";
		const rankKind = rankingFunction(current());
		const first = parseIdentifier();
		if (rankKind && cursor.current()?.value === "(") {
			const expression = parseRankExpression(cursor, rankKind);
			const alias = consumeKeyword("AS")
				? parseIdentifier()
				: `EXPR$${columns.length}`;
			claimOutputColumn(aliases, alias, position);
			const column = registerRank(cursor, expression, columns.length, alias);
			columns.push({ column, alias });
			continue;
		}
		if (unquoted && first.toUpperCase() === "COALESCE" && consumeSymbol("(")) {
			const operands = parseCoalesceOperands(cursor, 1);
			const tokens = cursor.tokensSince(start);
			const alias = consumeKeyword("AS")
				? parseIdentifier()
				: `EXPR$${columns.length}`;
			claimOutputColumn(aliases, alias, position);
			const projection: SqlColumnProjection = {
				column: coalesceColumns(operands)[0] ?? alias,
				coalesce: operands,
				alias,
			};
			cursor.grouping.coalesces.push({
				tokens,
				bind: (column) =>
					Object.assign(projection, {
						expression: {
							evaluate: (row: Readonly<Record<string, unknown>>) =>
								readSqlColumn(row, column),
							columns: [],
						},
					}),
			});
			columns.push(projection);
			continue;
		}
		if (unquoted && isNavigationFunction(first) && consumeSymbol("(")) {
			const column = registerNavigation(cursor, first);
			const alias = consumeKeyword("AS")
				? parseIdentifier()
				: `EXPR$${columns.length}`;
			claimOutputColumn(aliases, alias, position);
			columns.push({ column, alias });
			continue;
		}
		const call =
			unquoted && consumeSymbol("(")
				? parseAggregateCall(cursor, first)
				: undefined;
		const over = call && registerOverAggregate(cursor, call);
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
		columns.push(
			over
				? { column: over, alias }
				: call
					? { ...call, alias }
					: { column, alias },
		);
	} while (consumeSymbol(","));
	cursor.groupingAllowed = false;
	return columns;
}

function parseLiteralProjection(
	cursor: SqlCursor,
	index: number,
): SqlColumnProjection | undefined {
	const literal = parseLiteralValue(cursor);
	if (!literal) return undefined;
	const alias = cursor.consumeKeyword("AS")
		? cursor.parseIdentifier()
		: `EXPR$${index}`;
	return { column: alias, alias, coalesce: [literal] };
}

function parseLiteralValue(
	cursor: SqlCursor,
): { readonly literal: unknown } | undefined {
	const token = cursor.current();
	if (!token) return undefined;
	if (
		token.kind === "operator" &&
		["+", "-"].includes(token.value) &&
		cursor.peek(1)?.kind === "number"
	) {
		cursor.take();
		return { literal: projectionNumber(token.value + cursor.take()!.value) };
	}
	const word = token.kind === "identifier" ? token.value.toUpperCase() : "";
	if (
		token.kind !== "number" &&
		token.kind !== "string" &&
		!["NULL", "TRUE", "FALSE"].includes(word)
	)
		return undefined;
	cursor.take();
	const value =
		token.kind === "number"
			? projectionNumber(token.value)
			: token.kind === "string"
				? token.value
				: word === "NULL"
					? null
					: word === "TRUE";
	return { literal: value };
}

function parseCoalesceOperands(
	cursor: SqlCursor,
	depth: number,
): SqlCoalesceOperand[] {
	if (depth > MAX_SQL_NESTING) cursor.fail("COALESCE nesting is too deep");
	const operands: SqlCoalesceOperand[] = [];
	do {
		const literal = parseLiteralValue(cursor);
		if (literal) {
			operands.push(literal);
			continue;
		}
		const token = cursor.take();
		if (!token) return cursor.fail("Expected a COALESCE operand");
		if (
			token.kind === "identifier" &&
			token.value.toUpperCase() === "COALESCE" &&
			cursor.consumeSymbol("(")
		)
			operands.push({ coalesce: parseCoalesceOperands(cursor, depth + 1) });
		else if (
			token.kind === "identifier" ||
			token.kind === "quoted-identifier"
		) {
			const column = finishColumnName(cursor, token.value);
			cursor.columnReferences.push({ column, position: token.position });
			operands.push(column);
		} else cursor.fail("Expected a COALESCE operand");
	} while (cursor.consumeSymbol(","));
	if (operands.length < 2 || !cursor.consumeSymbol(")"))
		cursor.fail("COALESCE requires at least two operands");
	return operands;
}

function projectionNumber(value: string): number | bigint | SqlDecimal {
	const decimal = /^[-+]?(\d*)\.(\d+)$/u.exec(value);
	if (decimal) {
		const scale = decimal[2]!.length;
		const precision =
			Math.max(1, decimal[1]!.replace(/^0+/u, "").length) + scale;
		if (precision > 38)
			throw new TableQueryError("Decimal literal precision exceeds 38 digits");
		return sqlDecimal(value, precision, scale);
	}
	const number = Number(value);
	if (!Number.isFinite(number) && !/^[-+]?\d+$/u.test(value))
		throw new TableQueryError(
			"Numeric literal is outside the finite number range",
		);
	return /^[-+]?\d+$/u.test(value) && !Number.isSafeInteger(number)
		? BigInt(value)
		: number;
}

function coalesceColumns(operands: readonly SqlCoalesceOperand[]): string[] {
	return operands.flatMap((operand) =>
		typeof operand === "string"
			? [operand]
			: "coalesce" in operand
				? coalesceColumns(operand.coalesce)
				: [],
	);
}

/** Returns columns when a COALESCE contains only columns and null literals. */
export function sqlNullCoalesceColumns(
	operands: readonly SqlCoalesceOperand[],
): string[] | undefined {
	const columns: string[] = [];
	for (const operand of operands) {
		if (typeof operand === "string") columns.push(operand);
		else if ("literal" in operand) {
			if (operand.literal !== null) return undefined;
		} else {
			const nested = sqlNullCoalesceColumns(operand.coalesce);
			if (!nested) return undefined;
			columns.push(...nested);
		}
	}
	return columns;
}

/** Returns the input columns used by a projection. */
export function sqlProjectionColumns(
	projection: SqlColumnProjection,
): readonly string[] {
	if (projection.expression) return projection.expression.columns;
	return projection.coalesce
		? coalesceColumns(projection.coalesce)
		: [projection.column];
}

const MAX_GROUPING_SETS = 4096;

interface ParsedGrouping {
	readonly columns: readonly string[];
	readonly sets: readonly (readonly string[])[];
	readonly advanced: boolean;
}

function createGroupingContext(): SqlGroupingContext {
	return {
		calls: [],
		expressions: new Map(),
		columns: new Map(),
		definitions: new Map(),
		nodes: [],
		prefixes: [],
		prefixesBound: false,
		projections: [],
		coalesces: [],
		havingReferences: [],
		references: new Map(),
		sets: [],
		ids: [],
		marker: "__sql_grouping_set",
	};
}

function setGroupingSource(cursor: SqlCursor, source: SqlGroupingSource): void {
	const aliases = sqlSourceAliases(source);
	if (aliases.length === 1) cursor.grouping.sourceAlias = aliases[0]!;
	else if (source.join && cursor.groupingResolver) {
		const resolver = cursor.groupingResolver;
		const scopes = cursor.groupingScopes ?? [];
		let resolve: ReturnType<SqlGroupingSourceResolver> | undefined;
		cursor.grouping.resolveColumn = (column, position) => {
			resolve ??= resolver(source, scopes);
			return resolve(column, position);
		};
	}
}

function seedOrderGrouping(cursor: SqlCursor, query: SqlOrderGrouping): void {
	setGroupingSource(cursor, query);
	const context = cursor.grouping;
	if (query.projections !== "*")
		context.outputAliases = new Set(
			query.projections.map(({ alias }) => alias),
		);
	if (!query.groupingSets) return;
	context.marker = query.groupingSets.marker;
	for (const expression of query.groupingSets.expressions ?? [])
		context.expressions.set(expression.definition, expression);
}

function groupingColumnKey(
	context: SqlGroupingContext,
	column: string,
): string {
	if (context.resolveColumn && !column.startsWith("\0"))
		return context.resolveColumn(column);
	const prefix = context.sourceAlias && `${context.sourceAlias}.`;
	return prefix && column.startsWith(prefix)
		? column.slice(prefix.length)
		: column;
}

function groupedColumn(context: SqlGroupingContext, column: string): string {
	if (!context.columns.size || context.outputAliases?.has(column))
		return column;
	return context.columns.get(groupingColumnKey(context, column)) ?? column;
}

function scopedGroupingDefinition(
	context: SqlGroupingContext,
	definition: string,
): string {
	if (!context.sourceAlias) return definition;
	const cached = context.definitions.get(definition);
	if (cached !== undefined) return cached;
	const tokens = JSON.parse(definition) as [string, string][];
	const identifier = (token: [string, string] | undefined) =>
		token?.[0] === "identifier" || token?.[0] === "quoted-identifier";
	const qualifier = (index: number) =>
		identifier(tokens[index]) &&
		tokens[index]?.[1] === context.sourceAlias &&
		tokens[index + 1]?.[0] === "symbol" &&
		tokens[index + 1]?.[1] === "." &&
		identifier(tokens[index + 2]);
	const normalized = tokens.filter(
		(_, index) => !qualifier(index) && !(index > 0 && qualifier(index - 1)),
	);
	const key = JSON.stringify(normalized);
	context.definitions.set(definition, key);
	return key;
}

function groupingTokens(tokens: readonly SqlToken[]): readonly SqlToken[] {
	let result = tokens;
	while (result[0]?.value === "(" && result.at(-1)?.value === ")") {
		let depth = 0;
		let enclosed = true;
		for (let index = 0; index < result.length - 1; index++) {
			if (result[index]?.kind !== "symbol") continue;
			if (result[index]?.value === "(") depth++;
			if (result[index]?.value === ")" && --depth === 0) {
				enclosed = false;
				break;
			}
		}
		if (!enclosed) break;
		result = result.slice(1, -1);
	}
	return result;
}

function groupingDefinition(
	tokens: readonly SqlToken[],
	context?: SqlGroupingContext,
): string {
	const normalized = groupingTokens(tokens);
	const parts: [string, string][] = [];
	for (let index = 0; index < normalized.length; index++) {
		const token = normalized[index]!;
		const reference = context?.references.get(token.position);
		if (
			reference &&
			context?.resolveColumn &&
			!context.outputAliases?.has(reference.column)
		) {
			parts.push([
				"column",
				context.resolveColumn(reference.column, token.position),
			]);
			index += reference.width - 1;
			continue;
		}
		parts.push([
			token.kind,
			token.kind === "identifier" &&
			(normalized[index + 1]?.value === "(" ||
				isSqlBareCurrentTimeFunction(token.value) ||
				[
					"CASE",
					"WHEN",
					"THEN",
					"ELSE",
					"END",
					"AS",
					"AND",
					"OR",
					"NOT",
					"IS",
					"NULL",
					"TRUE",
					"FALSE",
				].includes(token.value.toUpperCase()) ||
				normalized[index - 1]?.value.toUpperCase() === "AS")
				? token.value.toUpperCase()
				: token.value,
		]);
	}
	return JSON.stringify(parts);
}

function volatileSqlFunction(tokens: readonly SqlToken[]): string | undefined {
	for (const [index, token] of tokens.entries()) {
		if (token.kind !== "identifier" || tokens[index - 1]?.value === ".")
			continue;
		const name = token.value.toUpperCase();
		const call = tokens[index + 1]?.value === "(";
		if (
			isSqlBareCurrentTimeFunction(name) ||
			(call &&
				[
					"RAND",
					"RAND_INTEGER",
					"UUID",
					"NOW",
					"CURRENT_ROW_TIMESTAMP",
				].includes(name)) ||
			(name === "UNIX_TIMESTAMP" && call && tokens[index + 2]?.value === ")")
		)
			return name;
	}
	return undefined;
}

/** Checks grouping keys before a changelog or repeatedly evaluated query is planned. */
export function validateSqlGroupingDeterminism(
	grouping: SqlGroupingSets | undefined,
	repeated: boolean,
): void {
	if (!repeated) return;
	const expression = grouping?.expressions?.find(({ volatile }) => volatile);
	if (expression)
		throw new TableQueryError(
			`Grouping key ${expression.volatile} requires append-only input and a single evaluation`,
		);
}

function groupingArgument(
	tokens: readonly SqlToken[],
	context: SqlGroupingContext,
): GroupingArgument {
	const simple = groupingTokens(tokens);
	const bare =
		simple.length === 1 && simple[0]?.kind === "identifier"
			? simple[0].value.toUpperCase()
			: undefined;
	const value =
		bare !== undefined &&
		(isSqlBareCurrentTimeFunction(bare) ||
			["NULL", "TRUE", "FALSE"].includes(bare));
	return {
		definition: groupingDefinition(simple, context),
		tokens: simple,
		...(!value &&
			isSimpleSqlColumn(simple) && {
				column: simple.map(({ value }) => value).join(""),
			}),
	};
}

function groupingPrefixes(
	cursor: SqlCursor,
	start: number,
	ends: readonly number[],
): Map<number, string> {
	const matches = new Map<number, string>();
	if (ends.length && cursor.groupingAllowed && !cursor.inAggregate)
		cursor.grouping.prefixes.push({
			tokens: cursor.tokensSince(start),
			ends,
			matches,
		});
	return matches;
}

function groupingCoverage(
	context: SqlGroupingContext,
): (position: number) => boolean {
	if (!context.expressions.size) return () => false;
	for (const node of context.nodes) {
		const expression = context.expressions.get(
			scopedGroupingDefinition(
				context,
				groupingDefinition(node.tokens, context),
			),
		);
		if (expression) node.column = expression.column;
	}
	if (!context.prefixesBound) {
		context.prefixesBound = true;
		let maxTokens = 0;
		for (const definition of context.expressions.keys())
			maxTokens = Math.max(
				maxTokens,
				(JSON.parse(definition) as unknown[]).length,
			);
		for (const prefix of context.prefixes) {
			for (const [index, end] of prefix.ends.entries()) {
				if (end > maxTokens + 2 * MAX_SQL_NESTING) break;
				const tokens = prefix.tokens.slice(0, end);
				const definition = scopedGroupingDefinition(
					context,
					groupingDefinition(tokens, context),
				);
				const expression = context.expressions.get(definition);
				if (!expression) continue;
				prefix.matches.set(index + 1, expression.column);
				context.nodes.push({
					tokens,
					start: tokens[0]!.position,
					end: tokens[tokens.length - 1]!.position,
					column: expression.column,
				});
			}
		}
	}
	const ranges = context.nodes
		.filter(({ column }) => column !== undefined)
		.sort((left, right) => left.start - right.start);
	let end = -1;
	const ends = ranges.map((range) => (end = Math.max(end, range.end)));
	return (position) => {
		let low = 0;
		let high = ranges.length;
		while (low < high) {
			const middle = (low + high) >>> 1;
			if (ranges[middle]!.start <= position) low = middle + 1;
			else high = middle;
		}
		return low > 0 && ends[low - 1]! >= position;
	};
}

function parenthesizedGroupExpression(cursor: SqlCursor): boolean {
	let depth = 0;
	for (let offset = 0; ; offset++) {
		const token = cursor.peek(offset);
		if (!token) return false;
		if (token.kind !== "symbol") continue;
		if (token.value === "(") depth++;
		else if (token.value === ")" && --depth === 0) {
			const next = cursor.peek(offset + 1);
			return arithmeticOperator(next) !== undefined || isConcatOperator(next);
		}
	}
}

function parseGrouping(cursor: SqlCursor): ParsedGrouping | undefined {
	if (!cursor.consumeKeyword("GROUP")) return undefined;
	if (!cursor.consumeKeyword("BY")) cursor.fail("Expected BY");
	const distinct = cursor.consumeKeyword("DISTINCT");
	if (!distinct) cursor.consumeKeyword("ALL");
	const columns: string[] = [];
	let advanced = false;
	let duplicate: string | undefined;
	const merge = (left: readonly string[], right: readonly string[]) => [
		...new Set([...left, ...right]),
	];
	const checkSize = (size: number) => {
		if (size > MAX_GROUPING_SETS)
			cursor.fail(`Grouping sets exceed the limit of ${MAX_GROUPING_SETS}`);
	};
	function column(): string {
		const start = cursor.mark();
		const scalarSubquery = cursor.scalarSubquery;
		delete cursor.scalarSubquery;
		let evaluate: SqlExpression;
		try {
			const resolve = (token: SqlToken): SqlExpression => {
				if (cursor.current()?.value === "(")
					return cursor.fail("Aggregate functions cannot be used in GROUP BY");
				const column = finishColumnName(cursor, token.value);
				cursor.columnReferences.push({ column, position: token.position });
				return sqlColumnReader(column);
			};
			evaluate = startsBooleanProjection(cursor)
				? parseCondition(cursor, resolve)
				: parseArithmeticExpression(cursor, resolve);
		} finally {
			if (scalarSubquery) cursor.scalarSubquery = scalarSubquery;
		}
		const tokens = cursor.tokensSince(start);
		const argument = groupingArgument(tokens, cursor.grouping);
		let name = argument.column;
		if (!name) {
			advanced = true;
			const definition = scopedGroupingDefinition(
				cursor.grouping,
				argument.definition,
			);
			let expression = cursor.grouping.expressions.get(definition);
			if (!expression) {
				const volatile = volatileSqlFunction(tokens);
				expression = {
					column: `\0sql_group_expression_${cursor.grouping.expressions.size}`,
					definition,
					evaluate,
					...(volatile && { volatile }),
				};
				cursor.grouping.expressions.set(definition, expression);
			}
			name = expression.column;
		}
		const key = groupingColumnKey(cursor.grouping, name);
		const existing = columns.find(
			(column) => groupingColumnKey(cursor.grouping, column) === key,
		);
		if (existing) {
			duplicate ??= existing;
			name = existing;
		} else columns.push(name);
		return name;
	}
	function tuple(depth = 0): string[] {
		if (depth >= MAX_SQL_NESTING)
			return cursor.fail("Grouping nesting is too deep");
		if (cursor.current()?.value === "(" && parenthesizedGroupExpression(cursor))
			return [column()];
		if (!cursor.consumeSymbol("(")) return [column()];
		advanced = true;
		const values: string[] = [];
		if (!cursor.consumeSymbol(")")) {
			do values.push(...tuple(depth + 1));
			while (cursor.consumeSymbol(","));
			if (!cursor.consumeSymbol(")")) cursor.fail("Expected )");
		}
		return [...new Set(values)];
	}
	function item(depth = 0): string[][] {
		if (depth >= MAX_SQL_NESTING)
			return cursor.fail("Grouping nesting is too deep");
		const token = cursor.current();
		const word = token?.kind === "identifier" ? token.value.toUpperCase() : "";
		if (word === "GROUPING" && cursor.peek(1)?.value.toUpperCase() === "SETS") {
			advanced = true;
			cursor.take();
			cursor.take();
			if (!cursor.consumeSymbol("(")) return cursor.fail("Expected (");
			const sets: string[][] = [];
			do {
				sets.push(...item(depth + 1));
				checkSize(sets.length);
			} while (cursor.consumeSymbol(","));
			if (!cursor.consumeSymbol(")")) return cursor.fail("Expected )");
			return sets;
		}
		if (
			(word === "ROLLUP" || word === "CUBE") &&
			cursor.peek(1)?.value === "("
		) {
			advanced = true;
			cursor.take();
			cursor.take();
			const units: string[][] = [];
			do units.push(tuple(depth + 1));
			while (cursor.consumeSymbol(","));
			if (!cursor.consumeSymbol(")")) return cursor.fail("Expected )");
			if (word === "ROLLUP") {
				checkSize(units.length + 1);
				return Array.from({ length: units.length + 1 }, (_, index) =>
					units.slice(0, units.length - index).reduce(merge, [] as string[]),
				);
			}
			checkSize(2 ** units.length);
			let sets: string[][] = [[]];
			for (const unit of units)
				sets = sets.flatMap((set) => [merge(set, unit), set]);
			return sets;
		}
		return [tuple(depth + 1)];
	}
	let sets: string[][] = [[]];
	do {
		const next = item();
		checkSize(sets.length * next.length);
		sets = sets.flatMap((left) => next.map((right) => merge(left, right)));
	} while (cursor.consumeSymbol(","));
	if (distinct) {
		const seen = new Set<string>();
		sets = sets.filter((set) => {
			const key = JSON.stringify([...set].sort());
			if (seen.has(key)) return false;
			seen.add(key);
			return true;
		});
	}
	if (!advanced && duplicate)
		cursor.fail(`Duplicate grouping column ${duplicate}`);
	return { columns, sets, advanced: advanced || distinct };
}

function finishGrouping(
	cursor: SqlCursor,
	grouping: ParsedGrouping | undefined,
	having: readonly SqlAggregateProjection[] = [],
	projections: ParsedSelectQuery["projections"] = "*",
): SqlGroupingSets | undefined {
	const context = cursor.grouping;
	for (const column of grouping?.columns ?? [])
		context.columns.set(groupingColumnKey(context, column), column);
	const covered = groupingCoverage(context);
	for (const coalesce of context.coalesces) {
		const expression = context.expressions.get(
			scopedGroupingDefinition(
				context,
				groupingDefinition(coalesce.tokens, context),
			),
		);
		if (expression) coalesce.bind(expression.column);
	}
	if (grouping && projections !== "*") {
		const coalesceOperand = (
			operand: SqlCoalesceOperand,
		): SqlCoalesceOperand =>
			typeof operand === "string"
				? groupedColumn(context, operand)
				: "coalesce" in operand
					? { coalesce: operand.coalesce.map(coalesceOperand) }
					: operand;
		for (const projection of projections) {
			if ("aggregate" in projection || projection.expression || projection.star)
				continue;
			if (projection.coalesce)
				Object.assign(projection, {
					coalesce: projection.coalesce.map(coalesceOperand),
				});
			else
				Object.assign(projection, {
					column: groupedColumn(context, projection.column),
				});
		}
	}
	for (const projection of context.projections) {
		const columns = projection.references
			.filter(({ position }) => !covered(position))
			.map(({ column }) => groupedColumn(context, column));
		projection.columns.splice(0, projection.columns.length, ...columns);
	}
	for (const { column, position } of context.havingReferences)
		if (
			!covered(position) &&
			!grouping?.columns.includes(groupedColumn(context, column))
		)
			throw new TableQueryError(
				`Column ${column} must appear in GROUP BY`,
				position,
			);
	if (!grouping) {
		if (context.calls.length)
			cursor.fail("Grouping functions require GROUP BY");
		return undefined;
	}
	for (const call of context.calls)
		for (const argument of call.arguments) {
			const column =
				argument.column !== undefined
					? groupedColumn(context, argument.column)
					: context.expressions.get(
							scopedGroupingDefinition(
								context,
								groupingDefinition(argument.tokens, context),
							),
						)?.column;
			if (!column || !grouping.columns.includes(column))
				cursor.fail(`Grouping expression must appear in GROUP BY`);
			call.columns.push(column);
		}
	for (const expression of context.expressions.values())
		if (
			cursor.columnReferences.some(({ column }) => column === expression.column)
		)
			cursor.fail("Grouping expression conflicts with a column name");
	if (!grouping.advanced && !context.calls.length) return undefined;
	while (
		grouping.columns.includes(context.marker) ||
		having.some(({ alias }) => alias === context.marker)
	)
		context.marker += "_";
	const seen = new Map<string, number>();
	context.sets = grouping.sets;
	context.ids = grouping.sets.map((set) => {
		const key = JSON.stringify([...set].sort());
		const id = seen.get(key) ?? 0;
		seen.set(key, id + 1);
		return id;
	});
	return {
		sets: grouping.sets,
		marker: context.marker,
		...(context.expressions.size && {
			expressions: [...context.expressions.values()],
		}),
	};
}

function isSqlGroupingFunction(name: string): boolean {
	return ["GROUPING", "GROUPING_ID", "GROUP_ID"].includes(name.toUpperCase());
}

function parseSqlGroupingFunction(cursor: SqlCursor): ArithmeticReader {
	const name = cursor.take()!.value.toUpperCase();
	if (!cursor.groupingAllowed || cursor.inAggregate)
		return cursor.fail(`${name} requires a grouped result`);
	if (!cursor.consumeSymbol("(")) return cursor.fail("Expected (");
	const args: GroupingArgument[] = [];
	const columns: string[] = [];
	if (name !== "GROUP_ID") {
		cursor.groupingAllowed = false;
		do {
			const start = cursor.mark();
			const resolve = (token: SqlToken): SqlExpression => {
				if (cursor.current()?.value === "(")
					return cursor.fail("Expected a grouping expression");
				finishColumnName(cursor, token.value);
				return () => null;
			};
			if (startsBooleanProjection(cursor)) parseCondition(cursor, resolve);
			else parseArithmeticExpression(cursor, resolve);
			args.push(groupingArgument(cursor.tokensSince(start), cursor.grouping));
			if (args.length > 63)
				return cursor.fail(`${name} accepts at most 63 columns`);
		} while (cursor.consumeSymbol(","));
		cursor.groupingAllowed = true;
	}
	if (!cursor.consumeSymbol(")")) return cursor.fail("Expected )");
	cursor.grouping.calls.push({ arguments: args, columns });
	const context = cursor.grouping;
	return (row) => {
		if (context.sets.length === 1) return arithmeticValue(0, true, 64);
		const index = readSqlColumn(row, context.marker);
		if (typeof index !== "number" || !context.sets[index])
			throw new TableQueryError("Missing grouping set identity");
		if (name === "GROUP_ID")
			return arithmeticValue(context.ids[index]!, true, 64);
		const set = context.sets[index]!;
		let mask = 0n;
		for (const column of columns)
			mask = (mask << 1n) | (set.includes(column) ? 0n : 1n);
		return arithmeticValue(
			mask <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(mask) : mask,
			true,
			64,
		);
	};
}

function validateScalarGrouping(
	subqueries: readonly ParsedSqlSubquery[],
	projections: ParsedSelectQuery["projections"],
	groupBy: readonly string[] | undefined,
	having: boolean,
	context: SqlGroupingContext,
): void {
	if (
		!groupBy &&
		!having &&
		(projections === "*" || !projections.some(sqlHasAggregate))
	)
		return;
	const normalize = (column: string) => groupingColumnKey(context, column);
	const grouped = new Set(groupBy?.map(normalize));
	for (const subquery of subqueries) {
		if (subquery.beforeAggregation) continue;
		for (const { column, position } of subquery.outerReferences ?? [])
			if (!grouped.has(normalize(column)))
				throw new TableQueryError(
					`Column ${column} must appear in GROUP BY`,
					position,
				);
	}
}

function validateGrouping(
	projections: readonly (SqlColumnProjection | SqlAggregateProjection)[] | "*",
	groupBy: readonly string[] | undefined,
	fail: SqlCursor["fail"],
	having: boolean,
	projectedAliases?: ReadonlySet<string>,
): void {
	if (projections === "*") {
		if (groupBy || having) fail("SELECT * cannot be used with grouping");
		return;
	}
	if (!groupBy && !having && !projections.some(sqlHasAggregate)) return;
	for (const projection of projections) {
		if (!("aggregate" in projection)) {
			for (const column of sqlProjectionColumns(projection))
				if (!groupBy?.includes(column) && !projectedAliases?.has(column))
					fail(`Column ${column} must appear in GROUP BY`);
		}
	}
}

/** Validates grouping after adding expressions needed by an ordering clause. */
export function validateSqlGrouping(query: ParsedSelectQuery): void {
	validateGrouping(
		query.projections,
		query.groupBy,
		(message) => {
			throw new TableQueryError(message);
		},
		Boolean(query.having),
	);
}

/** Evaluates a column or a COALESCE expression in a SQL projection. */
export function readSqlProjection(
	row: Readonly<Record<string, unknown>>,
	projection: SqlColumnProjection,
): unknown {
	if (projection.expression) return projection.expression.evaluate(row);
	if (!projection.coalesce) return readSqlColumn(row, projection.column);
	return readCoalesce(row, projection.coalesce);
}

function readCoalesce(
	row: Readonly<Record<string, unknown>>,
	operands: readonly SqlCoalesceOperand[],
): unknown {
	for (const operand of operands) {
		const value =
			typeof operand === "string"
				? readSqlColumn(row, operand)
				: "literal" in operand
					? operand.literal
					: readCoalesce(row, operand.coalesce);
		if (value != null) return value;
	}
	return null;
}

function isAggregateFunction(
	value: string,
): value is SqlAggregateFunction | "variance" {
	return [
		"count",
		"sum",
		"avg",
		"stddev_pop",
		"stddev_samp",
		"var_pop",
		"var_samp",
		"variance",
		"first_value",
		"last_value",
		"percentile",
		"min",
		"max",
		"collect",
		"array_agg",
		"listagg",
		"json_arrayagg",
		"json_objectagg",
	].includes(value);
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

/** Compare values with SQL scalar and composite comparison semantics. */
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
