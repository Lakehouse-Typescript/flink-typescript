# Table API and SQL

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

The Table API builds structured projections, filters, and aggregations over
DataStreams. SQL queries use the same stream bridge. Append-only tables return
rows through `toDataStream()`, and updating tables return changes through
`toChangelogStream()`.

## Materialized views

Attach a view to a table before starting the job. Each changelog event updates one process-local map. Use a unique name and keep the key columns in the same order across restarts.

```ts
const totals = tables.sqlQuery("SELECT region, SUM(amount) AS total FROM Orders GROUP BY region")
const view = totals.materialize({ name: "regional", primaryKey: ["region"], maxRows: 10000 })
await env.execute("regional totals")
const west = view.lookup("west")
const allRegions = view.snapshot()
```

For continuous jobs, read the view while execution is running. Both methods return independent copies. An update pair temporarily removes the old row before adding its replacement. Use an empty key array for a single global aggregate and call `lookup()` to read it.

Enable checkpointing to restore the view with the job. Each checkpoint copies all current rows. Live reads can roll back to the latest checkpoint on retry. The optional `maxRows` limit fails the job when a new key would exceed capacity.

## Typed Table API

Create a `TableEnvironment` from the execution environment, then convert an
object-record stream with `fromDataStream()`. Use `where()` or `filter()` to
keep rows and `select()` or `selectColumns()` to shape output fields.

```ts
import {
  collectSink,
  StreamExecutionEnvironment,
  TableEnvironment,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const tables = TableEnvironment.create(env);
const purchases = tables.fromDataStream(env.fromElements(
  { customerId: 'a', amount: 12, kind: 'purchase' },
  { customerId: 'b', amount: 20, kind: 'purchase' },
  { customerId: 'a', amount: 0, kind: 'view' },
));

const sink = purchases
  .where((purchase) => purchase.kind === 'purchase')
  .select((purchase) => ({
    customer: purchase.customerId,
    total: purchase.amount,
  }))
  .toDataStream()
  .sinkTo(collectSink());

const result = await env.execute('table-projection');
const projectedRecords = result.sinks.find(
  ({ id }) => id === sink.id,
)!.value as Array<{
  value: { customer: string; total: number };
}>;
console.log(projectedRecords.map((record) => record.value));
```

```text
[ { customer: 'a', total: 12 }, { customer: 'b', total: 20 } ]
```

`selectColumns('customerId', 'amount')` keeps named fields with their original
TypeScript types. `select()` accepts a typed projection callback and can build
renamed or computed output rows.

Use `orderBy()` with typed scalar columns. Each key accepts `direction` and
`nulls`. Set `offset` and `fetch` to select a range.

```ts
import { collectSink, StreamExecutionEnvironment, TableEnvironment } from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const tables = TableEnvironment.create(env);
const scores = tables.fromDataStream(env.fromElements(
  { player: 'player-1', score: 9 },
  { player: 'player-2', score: 12 },
));
const leaders = scores.orderBy({
  by: [{ column: 'score', direction: 'desc', nulls: 'last' }, { column: 'player' }],
  fetch: 1,
  uid: 'leaders',
});
leaders.toChangelogStream().sinkTo(collectSink());
await env.execute('leaders');
```

A global sort emits rows at the end of the input by default. With `fetch`,
the table maintains a streaming Top-N. A declared event-time column can also
emit ordered append-only rows as watermarks advance. See
[SQL ordering and limits](#sql-ordering-and-limits) for the shared behavior.

## Streaming aggregation

Use `aggregate()` to group rows and maintain `count`, `sum`, `avg`, `min`,
`max`, `sum0`, `first_value`, `last_value`, `stddev_pop`, `stddev_samp`,
`var_pop`, `var_samp`, `percentile`, `collect`, `array_agg`, `listagg`,
`json_arrayagg`, or `json_objectagg` columns. `sum0` returns zero for empty groups and
groups containing only nulls. An empty result is `0` for number columns.
BigInt columns return `number | bigint` because the runtime infers the
numeric type from the values it receives.
`collect` returns a native `Map` from each non-null value to its multiplicity;
with `distinct: true`, each value has a count of one.
`array_agg` returns a native JavaScript array, preserves `NULL` values by
default, and can skip them with `ignoreNulls: true`. Use `distinct: true` to
keep one copy of each value. Its array order follows the input rows. `listagg`
concatenates non-null string values, using `,` by default. Set `separator` to
use a fixed separator or `separatorColumn` to read one for each row. A `NULL`
`separatorColumn` makes that concatenation step `NULL`, and the next value
starts a new string. `first_value` and `last_value` skip null values and follow
the input order. These aggregates preserve their values as rows are inserted,
updated, and deleted. JSON aggregates return JSON text;
`json_objectagg` takes `keyColumn` for its keys and `column` for its values.
Set `onNull` to choose `NULL` or `ABSENT`; defaults vary by function.
`percentile` accepts a `percentage` number or array, or a `percentageColumn`.
Set `frequency` to a constant integer or `frequencyColumn` to read an integer
weight from each row; omitted frequencies count once. Values contribute when
non-null and paired with a positive frequency. A scalar percentage returns a
number, and an array returns a number array. The first percentage evaluated
for each group sets its output shape and percentiles.
An empty `groupBy` produces one global group. Grouped state is checkpointed by
key and can be redistributed when parallelism changes. Typed aggregations infer
the output fields from the grouping columns and aggregate aliases. Nullable
aggregate results include `null` in their types.

```ts
import {
  collectSink,
  StreamExecutionEnvironment,
  TableEnvironment,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const tables = TableEnvironment.create(env);
const orders = tables.fromDataStream(env.fromElements(
  { region: 'a', amount: 12 },
  { region: 'a', amount: 20 },
));
const sink = orders.aggregate({
  groupBy: ['region'],
  aggregates: [
    { function: 'count', as: 'orders' },
    { function: 'sum', column: 'amount', as: 'total' },
    { function: 'array_agg', column: 'amount', as: 'amounts' },
    {
      function: 'percentile',
      column: 'amount',
      percentage: 0.5,
      frequency: 2,
      as: 'weightedMedian',
    },
  ],
}).toChangelogStream().sinkTo(collectSink());

const result = await env.execute('regional-totals');
console.log(JSON.stringify(sink.valueFrom(result).map(({ value }) => value)));
```

```text
[{"kind":"insert","row":{"region":"a","orders":1,"total":12,"amounts":[12],"weightedMedian":12}},{"kind":"update-before","row":{"region":"a","orders":1,"total":12,"amounts":[12],"weightedMedian":12}},{"kind":"update-after","row":{"region":"a","orders":2,"total":32,"amounts":[12,20],"weightedMedian":16}}]
```

Each change carries a `kind` and a `row`. Feed an existing stream of changes
into `fromChangelogStream()` to aggregate updates and deletes. Supply the old
row for `update-before` and `delete`, and the new row for `update-after`.
Filters and projections also work on updating tables. A group emits a delete
when its last row is removed. The global group starts with an insert even for
empty input and remains present after all rows are removed.

Pass `count` alone to count rows. With a column, it counts non-null
values. `sum`, `avg`, `min`, `max`, and the variance aggregates ignore null
and missing values and return null for an empty set of values. `array_agg` follows
its NULL policy and returns null when its result array is empty. `listagg`
ignores null strings and returns null when its result is empty. `sum` and
`avg` accept finite numbers or bigints of one type per group. `avg` returns a
number. `stddev_pop` and `var_pop` use the population denominator;
`stddev_samp` and `var_samp` use the sample denominator and return null with
fewer than two values. Variance results are numbers. `min` and `max` retain
distinct values and their counts so they can process retractions.
Set `parallelism` in the aggregation options to partition groups across
subtasks. Global aggregation runs at parallelism 1. Numerically equal integral
`number` and `bigint` values share a group. The group retains the first row's
representation of its key.

Set `uid` in the aggregation options to give its state a stable ID across
graph edits and savepoint restores. SQL queries accept the same settings in
their second argument, for example
`sqlQuery(query, { aggregate: { uid: 'regional-totals', parallelism: 2 } })`.
Keep the grouping and aggregate definitions stable when restoring the UID.
Restored groups check their definition when accessed.

## SQL over a registered stream

Register a stream or table as a temporary view with
`createTemporaryView()`. `sqlQuery()` accepts `SELECT` with optional column
aliases, `WHERE`, `GROUP BY`, and `HAVING` clauses. Use `FROM` to read a view.
Omit `FROM` to start the query with one row. For example,
`SELECT 'ready' AS status` produces one row, and `SELECT 1 AS n WHERE FALSE`
produces none. These queries also work in set operations and subquery predicates.
Projection supports `*`, named columns, `COUNT`, `SUM`, `AVG`, `STDDEV_POP`,
`STDDEV_SAMP`, `VAR_POP`, `VAR_SAMP`, `VARIANCE`, `FIRST_VALUE`, `LAST_VALUE`,
`MIN`, `MAX`, `PERCENTILE`, `COLLECT`, `ARRAY_AGG`, `LISTAGG`, `JSON_ARRAYAGG`,
and `JSON_OBJECTAGG`. `COUNT(*)` counts rows.
Two columns with the same output name fail the query with a `TableQueryError`. Conditions support
scalar comparisons,
`IS NULL`, `IS NOT NULL`, `IS [NOT] TRUE`, `IS [NOT] FALSE`,
`IS [NOT] UNKNOWN`, `IS [NOT] JSON [VALUE | SCALAR | ARRAY | OBJECT]`,
`IS [NOT] DISTINCT FROM`, `[NOT] LIKE`,
`[NOT] SIMILAR TO`, `IN`, `NOT`, `AND`, `OR`, and parentheses.
Predicates can also appear in projections.

### Numeric column types

Declare numeric types when a column can contain whole-number floating-point
values. The declaration carries through arithmetic, aggregates, and derived
tables. By default, the values determine the numeric types.

```ts
tables.createTemporaryView('Measurements', measurements, {
  columns: ['sensor', 'value'],
  columnTypes: { value: 'DOUBLE' },
});
```

Supported types are `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `FLOAT`, and `DOUBLE`.
Integer division follows SQL integer semantics. A `DOUBLE` column keeps
floating-point division even when its current value is a whole number.
The declared type also carries through joins, set operations, subqueries,
`ORDER BY`, `OVER`, and window table functions.

### JSON validation

Use IS JSON to check whether a string contains a JSON value. VALUE accepts any
JSON value; SCALAR accepts strings, numbers, booleans, and JSON null. ARRAY and
OBJECT accept those respective kinds. Add NOT to reverse the result. A SQL NULL
input returns UNKNOWN. The first JSON value determines the result, so trailing
content is allowed.

    SELECT payload
    FROM Events
    WHERE payload IS JSON OBJECT


Use `VALUES` to supply rows directly. Name columns with a table alias to
filter or join the rows.

```sql
SELECT v.id, v.label
FROM (VALUES (1, 'ready'), (2, 'running')) AS v(id, label)
WHERE v.id = 2
```

Standalone `VALUES (1), (2)` queries expose columns named `EXPR$0`,
`EXPR$1`, and so on. Values can also be used in set operations and
`IN` or `EXISTS` subqueries.

Use a derived table to query the result of another SQL query. The inner
query can filter, aggregate, join, or combine rows with set operations.
An optional column list renames its output by position.

```sql
SELECT d.customerId, d.total
FROM (
  SELECT customerId, SUM(amount) AS total
  FROM Orders
  GROUP BY customerId
) AS d
WHERE d.total > 100
```

Derived tables track changes from their inputs. Keep the query definition
stable when restoring a savepoint.

Use a `WITH` clause to name a query for the duration of one statement.
Each definition can use earlier definitions, and an optional column list
renames the result by position.

```sql
WITH totals(customerId, total) AS (
  SELECT customerId, SUM(amount)
  FROM Orders
  GROUP BY customerId
),
large_orders AS (
  SELECT customerId, total FROM totals WHERE total > 100
)
SELECT customerId, total FROM large_orders
```

References to the same definition share its stream and its changes. A nested
`WITH` clause can define names for its own query, including names used by an
outer query. Registered views remain available throughout the statement.

Arithmetic expressions support `+`, `-`, `*`, `/`, and `%`, including unary
signs and parentheses. Multiplication, division, and modulo bind before
addition and subtraction. A null operand produces null. Integer division
truncates toward zero, and integer results beyond the safe number range use
`bigint`. Division or modulo by zero raises a `TableQueryError` for integer
and fractional operands. The remainder has the sign of the left operand.

```sql
SELECT price * quantity AS total
FROM Orders
WHERE (price + fee) / 2 > 10
```

Integer-valued JavaScript numbers and `bigint` values use integer arithmetic.
SQL decimal literals such as `1.25` use exact decimal arithmetic and return
`SqlDecimal` values. JavaScript fractional numbers and SQL literals written
with an exponent use floating-point arithmetic. Exponent literals must be
within the finite JavaScript number range.

### Scalar functions

SQL expressions support scalar functions in projections, filters, aggregate
arguments, subqueries, and ordering. For example

```sql
SELECT UPPER(TRIM(customerName)) AS name,
       SUBSTRING(orderCode FROM 1 FOR 3) AS prefix
FROM Orders
WHERE ABS(amount) > 10
```

String and binary functions include `ASCII`, `BIN`, `CHR`, `HEX`, `UNHEX`,
`UPPER`, `LOWER`, `INITCAP`, `IS_ALPHA`, `IS_DECIMAL`, `IS_DIGIT`,
`IS_VALID_UTF8`, `MAKE_VALID_UTF8`, `CHAR_LENGTH`,
`CHARACTER_LENGTH`, `LENGTH`, `CONCAT`,
`CONCAT_WS`, `ELT`, `JSON`, `JSON_ARRAY`, `JSON_EXISTS`, `JSON_LENGTH`, `JSON_OBJECT`,
`JSON_QUERY`, `JSON_QUOTE`, `JSON_STRING`, `JSON_TYPE`, `JSON_UNQUOTE`, `JSON_VALUE`, `SUBSTRING`,
`SUBSTR`, `LEFT`,
`RIGHT`, `REPLACE`, `REVERSE`,
`LPAD`, `RPAD`, `OVERLAY`, `TRIM`, `LTRIM`, `RTRIM`, `BTRIM`, `REPEAT`,
`STARTSWITH`, `ENDSWITH`, `POSITION`, `INSTR`, `LOCATE`, `REGEXP`, `REGEXP_COUNT`,
`REGEXP_EXTRACT`, `REGEXP_EXTRACT_ALL`, `REGEXP_INSTR`, `REGEXP_REPLACE`,
`REGEXP_SUBSTR`, `SPLIT`, `SPLIT_INDEX`,
`FROM_BASE64`, `TO_BASE64`, `URL_ENCODE`, `URL_DECODE`, and `TRANSLATE`. The
`||` operator concatenates strings.
`IS_ALPHA(str)` returns true when every character is a Unicode letter, and
`IS_DIGIT(str)` returns true when every character is a Unicode decimal digit.
Both require a nonempty string. `IS_DECIMAL(str)` recognizes values accepted
by Flink's Java integer and floating-point parsers, including signed decimal
and exponent forms, hexadecimal floating-point forms, `NaN`, and `Infinity`.
All three return SQL `NULL` for a null input.
Collection functions include `CARDINALITY`, `ELEMENT`, `ARRAY_APPEND`,
`ARRAY_PREPEND`, `ARRAY_CONCAT`, `ARRAY_REVERSE`, `ARRAY_SLICE`,
`ARRAY_CONTAINS`, `ARRAY_DISTINCT`, `ARRAY_POSITION`, `ARRAY_REMOVE`,
`ARRAY_UNION`, `ARRAY_EXCEPT`, `ARRAY_INTERSECT`, `ARRAY_SORT`, `ARRAY_MIN`,
`ARRAY_MAX`, `ARRAY_JOIN`, `MAP_KEYS`, `MAP_VALUES`, `MAP_ENTRIES`,
`MAP_CONTAINS_KEY`, `MAP_UNION`, `MAP_FROM_ARRAYS`, and `MAP_FROM_ENTRIES`.
Arrays use JavaScript arrays, and maps use JavaScript `Map` values.
`CARDINALITY(array)` returns the number of array elements, and
`CARDINALITY(map)` returns the number of map entries. `ELEMENT(array)` returns
the sole element, or SQL `NULL` for an empty array; arrays with multiple
elements raise a `TableQueryError`. `ARRAY_APPEND` and `ARRAY_PREPEND` return
copies with the given element at the end or beginning, including when that
element is SQL `NULL`. `ARRAY_CONCAT` combines its input arrays, and
`ARRAY_REVERSE` returns a reversed copy. `ARRAY_SLICE` uses 1-based inclusive
offsets; zero selects from the beginning, negative offsets count from the end,
and an omitted end offset selects through the end of the array. Collection
functions return SQL `NULL` when a required input is SQL `NULL`.
`ARRAY_CONTAINS` supports SQL `NULL` elements. `ARRAY_POSITION` returns the
first 1-based position, `0` when absent, and SQL `NULL` when either input is
SQL `NULL`. `ARRAY_REMOVE` removes every matching element, including SQL
`NULL` elements when the search value is SQL `NULL`. `ARRAY_DISTINCT`,
`ARRAY_UNION`, `ARRAY_EXCEPT`, and `ARRAY_INTERSECT` remove duplicates while
preserving first-seen order; set operations follow the first array's order.
These functions use SQL value equality for composite elements. `ARRAY_SORT`
sorts numeric, datetime, character, and binary elements in ascending order by
default, with SQL `NULL` values first. Set `ascending_order` to reverse the
direction; `null_first` independently chooses the position of SQL `NULL`
values. `ARRAY_MIN` and `ARRAY_MAX` ignore SQL `NULL` elements and return SQL
`NULL` for empty arrays and arrays of SQL `NULL` values. `ARRAY_JOIN` joins string elements
with a delimiter, omits SQL `NULL` elements by default, and accepts an optional
replacement string for them.
`MAP_KEYS`, `MAP_VALUES`, and `MAP_ENTRIES` return arrays in map iteration
order. Each `MAP_ENTRIES` value is a `{ key, value }` record.
`MAP_CONTAINS_KEY(map, key)` returns whether the key is present, including a
SQL `NULL` key; a SQL `NULL` map returns SQL `NULL`. Map lookups and
construction use SQL key equality. `MAP_UNION` merges maps from left to right,
so later values replace earlier values for matching keys.
`MAP_FROM_ARRAYS(keys, values)` pairs entries at matching positions, with the
last value used when a key appears more than once.
`MAP_FROM_ENTRIES` reads two-field row records and returns SQL `NULL` if the
array contains a SQL `NULL` entry. Repeated SQL-equal keys keep the first key
position and use the last value.
Regex functions accept common Java pattern syntax, including grouping,
alternation, character classes, quantifiers, Unicode categories,
quoted literals with `\Q...\E`, and leading `(?i)`, `(?m)`, and `(?s)` flags.
Use simple literal lookarounds and word boundaries in SQL. For general
lookarounds or backreferences, preprocess the text in your application.
As in Java, use `(?s)` for `.` to include line terminators (`\n`, `\r`,
U+0085, U+2028, or U+2029). The `\s` class matches only the ASCII
whitespace characters space, `\t`, `\n`, `\x0B`, `\f`, and `\r`. By default,
`$` matches the very end of the input, after any final line terminator.
Java also matches before that terminator. With `(?m)`, `^` and `$` recognize only
`\n`. For text with `\r\n` line endings, match the `\r` yourself, as in
`(?m)^key=(.*?)\r?$`. A character class can contain another class, such as
`[a[bc]]`. Use a single explicit character set in place of class
intersections (`[a-z&&[^b]]`) or a nested negated class.
Repeated searches that exceed the work limit raise a `TableQueryError`.
`REGEXP(str, regex)` checks for a match; an empty or invalid dynamic pattern
returns false. `REGEXP_COUNT` counts nonoverlapping matches. `REGEXP_EXTRACT`
returns group 0 by default, while `REGEXP_EXTRACT_ALL` returns group 1 by default.
Group 0 selects the complete match and positive indexes select capture groups.
`REGEXP_EXTRACT_ALL` returns the selected group from each match; a nonmatching
pattern returns an empty array, while an index beyond the available groups
returns SQL `NULL`.
`REGEXP_INSTR` returns the 1-based UTF-16 position of the first match, or 0
for an unmatched pattern. `REGEXP_SUBSTR` returns the first matched substring.
`REGEXP_REPLACE` replaces every match and inserts the replacement text
literally, including `$` and `\`. Invalid dynamic patterns
return SQL `NULL` for regex functions other than `REGEXP`. `REGEXP`,
`REGEXP_EXTRACT`, and `REGEXP_REPLACE` validate literal patterns when the
query is parsed.
`IS_VALID_UTF8(binary_str)` returns true when a binary value contains
well-formed UTF-8, including the empty binary value. It returns false when a
byte sequence is malformed; a null input returns SQL `NULL`.
`MAKE_VALID_UTF8(binary_str)` decodes UTF-8 bytes into text and replaces each
malformed sequence with U+FFFD. Well-formed input returns unchanged. A null
input returns SQL `NULL`.
`JSON_STRING(expr)` writes strings, booleans, numbers, arrays, objects, maps,
binary values, and JavaScript `Date` values as compact JSON text. Maps and
objects are ordered by key, binary values use Base64, and `Date` values use
ISO date-time text from their UTC fields. Nested null values are written as
JSON `null`; non-finite numbers are written as JSON strings.
`JSON_ARRAY(expr, ...)` returns compact JSON array text and omits null values
unless `NULL ON NULL` is specified. `JSON_OBJECT(key VALUE expr, ...)` returns
compact JSON object text, sorts its keys, and writes null values as JSON
`null` by default; `ABSENT ON NULL` omits them. `KEY` is optional, and
`VALUE`, a comma, or a colon can separate each key and value. Strings are
escaped as JSON strings, while nested `JSON_ARRAY` and `JSON_OBJECT` calls
remain JSON values.
Use `JSON(text)` as a value in `JSON_ARRAY` or `JSON_OBJECT` to embed a parsed
JSON value directly. It reads the first JSON value, writes compact
JSON with object keys sorted, and maps empty or whitespace-only text to SQL
`NULL`; the text `null` remains JSON `null`.
`JSON_EXISTS(json_value, path [TRUE | FALSE | UNKNOWN | ERROR ON ERROR])`
checks whether a JSON path finds a non-null value; JSON `null` counts as
missing. An empty wildcard or filter result returns `TRUE`. Paths
start at `$` and support object properties, array indexes, property and index
unions, slices, wildcards, and recursive descent (such as `$..price`). Filter
predicates can select values such as `$.items[?(@.price < 10)]`; they support
comparisons, membership and set operators, `size`, `empty`, `contains`, `all`,
regular expressions, and the `&&`, `||`, and `!` operators. Tail functions
include `avg()`, `stddev()`, `sum()`, `min()`, `max()`, `concat(x)`,
`length()`/`size()`, `append(x)`, `keys()`, `first()`, `last()`, and `index(n)`.
`JSON_VALUE` and `JSON_QUERY` use the same path selectors and tail functions.
Prefix a path with `lax` or `strict` to choose its mode.
Unprefixed paths use strict mode. In lax mode, invalid JSON input and
missing property or index matches return false. The default is `FALSE ON
ERROR`; `UNKNOWN ON ERROR` returns SQL `NULL`, and `ERROR ON ERROR` raises a
`TableQueryError` for errors. A SQL `NULL` input returns SQL `NULL`. Only the
first JSON value is read; following text is ignored.
`JSON_VALUE(json_value, path [RETURNING type] [behavior ON EMPTY] [behavior ON ERROR])`
returns a scalar selected by the path. The default return type is `STRING`, and
the default for both behaviors is `NULL`. Behaviors accept `NULL`, `ERROR`, or
`DEFAULT expr`. Supported return types include `STRING`, `VARCHAR`, `BOOLEAN`,
integer types, `FLOAT`, `DOUBLE`, and `DECIMAL`. Paths default to strict mode.
Default expressions are evaluated only when their behavior is selected. If an
`ON EMPTY` default expression or its conversion fails, `ON ERROR` applies.
In strict mode, a missing path, JSON `null`, an object, an array, or invalid
JSON uses `ON ERROR`. In lax mode these conditions use `ON EMPTY`. Both
modes use `ON ERROR` for return-type conversion errors.
For `BOOLEAN`, strings accept `true`, `t`, `yes`, `y`, `1`, `false`, `f`, `no`,
`n`, and `0`, ignoring case; numbers convert when they equal `0` or `1`.
Integer results truncate toward zero, while decimal results round half away
from zero. A SQL `NULL` JSON input or path returns SQL `NULL`. Only the first
JSON value is read; following text is ignored.
`JSON_QUERY(json_value, path [RETURNING type] [wrapper] [behavior ON EMPTY] [behavior ON ERROR])`
returns the selected JSON value as compact JSON text, or as a SQL array when
`RETURNING ARRAY<type>` is specified. Array element types include `STRING`,
`BOOLEAN`, integer types, `FLOAT`, `DOUBLE`, and `DECIMAL`; each element uses
the same conversions as `JSON_VALUE`, and a conversion error follows `ON ERROR`.
The default return type is `STRING`, the wrapper is `WITHOUT ARRAY WRAPPER`,
and both behaviors default to `NULL`. Behaviors accept `NULL`, `ERROR`,
`EMPTY ARRAY`, or `EMPTY OBJECT`. `EMPTY ARRAY` returns `[]` as text for a
string result and an empty SQL array for an array result; `EMPTY OBJECT` uses a
string result.
`WITH CONDITIONAL ARRAY WRAPPER` wraps a selected scalar or object and leaves
an array unchanged. `WITH UNCONDITIONAL ARRAY WRAPPER` always wraps the
selected non-null value.
A bare `WITH WRAPPER` is shorthand for `WITH UNCONDITIONAL ARRAY WRAPPER`.
In strict mode, scalar results use `ON ERROR` unless wrapped, and JSON `null`
uses `ON ERROR`. In lax mode, unwrapped scalars, JSON `null`, and missing paths
use `ON EMPTY`. A SQL `NULL` input returns SQL `NULL`.
`JSON_TYPE(json_string [, path])` returns `object`, `array`, `string`,
`number`, `boolean`, or `null` for the selected JSON value.
`JSON_LENGTH(json_string [, path])` counts object fields or array elements;
a scalar, including JSON `null`, has length 1. Paths begin with `$` and can
select fields, array indices, unions, slices, wildcard matches, recursive
descent, filter predicates, and tail functions such as `length()` or `keys()`.
Examples include `$.items[0].name`, `$.items[0,2]`, `$.items[1:3]`,
`$.items[*]`, `$..price`, and `$.items[?(@.price < 10)]`. JSON_TYPE and
JSON_LENGTH use unprefixed paths.
Invalid JSON, a missing path, or a path with multiple matches returns SQL
`NULL`; only the first JSON value is read from the input.
`POSITION(search_str IN str [FROM start_pos])` searches from an optional
1-based start position. `INSTR(str, search_str [, start_pos [, occurrence]])`
returns the 1-based position of the requested occurrence. A positive start
position searches forward from and includes that position. A negative start
counts from the end and searches backward, so a match must end at or before
that position. A zero start position returns 0, and overlapping matches count
as separate occurrences. An empty search string returns position 1 for a
positive start and one past the end for a negative start. The optional
arguments accept `TINYINT`, `SMALLINT`, and `INT` values, and `occurrence` must
be positive.
`LPAD(str, len, pad_str)` and `RPAD(str, len, pad_str)` pad to `len`
Unicode code points and truncate longer strings to their first `len` code
points. Their `len` accepts `TINYINT`, `SMALLINT`, and `INT`; a negative length
or empty `pad_str` returns SQL `NULL`.
`ASCII(str)` returns the signed first UTF-8 byte of its first character, or 0
for an empty string. `CHR(num)` maps nonnegative numbers to Latin-1 characters
modulo 256 and returns an empty string for negative numbers. `REVERSE(str)`
reverses Unicode code points while keeping supplementary characters intact.
`INITCAP(str)` changes ASCII letters within ASCII letter-and-digit words; other
characters stay as written and mark a word boundary.
`SPLIT(str, delim)` returns an array and matches `delim` as literal text.
Leading, trailing, or repeated delimiters preserve empty elements, and empty
input returns an empty array. An empty delimiter splits on UTF-16 code units;
the two halves of a supplementary character each return `?`. Null arguments
return SQL `NULL`.
`SPLIT_INDEX(str, separator, index)` returns the zero-based field at `index`.
The separator is literal, and empty fields are preserved. An empty separator
splits on Java whitespace characters; repeated whitespace also creates empty
fields. `index` accepts `TINYINT`, `SMALLINT`, or `INT`; cast `BIGINT` to `INT`.
Empty input, a negative index, or an index beyond the available fields returns
SQL `NULL`. Use
`TRIM([BOTH | LEADING | TRAILING] [trim_str] FROM str)` to remove each
character in `trim_str` independently; `TRIM(str)` removes spaces. `LTRIM`,
`RTRIM`, and `BTRIM` also remove each character in their optional trim set.
Their default trim set contains the space character U+0020.
`URL_ENCODE(str)` encodes UTF-8 bytes in `application/x-www-form-urlencoded`
format, using `+` for spaces. `URL_DECODE(str)` changes `+` to a space and
decodes percent escapes as UTF-8; invalid UTF-8 bytes become U+FFFD, and
malformed percent escapes return SQL `NULL`.
`TO_BASE64(value)` encodes a string's UTF-8 bytes or a `Uint8Array` with the
standard Base64 alphabet and padding on a single line. `FROM_BASE64(str)`
decodes standard Base64 into UTF-8 text; invalid UTF-8 bytes become U+FFFD.
Padding may be omitted, while whitespace, URL-safe characters, or malformed
padding produce a query error. Null arguments return SQL `NULL`.
`UNHEX(str)` decodes hexadecimal characters into a `Uint8Array`. Odd-length
input adds a zero byte before the decoded pairs, and invalid characters return
SQL `NULL`.
`ELT(index, expr, ...)` returns the expression at the 1-based index. A null or
out-of-range index returns SQL `NULL`. The chosen expression determines the
result, even if other expressions are null.
`JSON_QUOTE(str)` wraps the string in double quotes and escapes double quotes,
backslashes, slashes, and common control characters. Non-ASCII characters use
`\u` escapes. `JSON_UNQUOTE(str)` removes the quotes and decodes escapes from a
quoted JSON string; other text is returned unchanged. Null arguments return
SQL `NULL`.
`BIN(num)` returns an integer’s binary digits, and `HEX(expr)` returns an
integer’s hexadecimal digits or the uppercase hexadecimal form of a string’s
UTF-8 bytes. Negative integers use 64-bit two’s-complement output.
The numeric parameters of `SUBSTRING`, `SUBSTR`, `LEFT`, `RIGHT`, `LPAD`, `RPAD`,
`POSITION`, `LOCATE`, `INSTR`, `REPEAT`, `ROUND`, and `TRUNCATE` accept
`TINYINT`, `SMALLINT`, and `INT`; cast `BIGINT` values to `INT` first.
`OVERLAY(str PLACING replacement FROM pos [FOR len])` replaces UTF-16 code
units beginning at `pos`; its default `len` is the replacement’s UTF-16 length.
Positions below 1 or past the end leave `str` unchanged. A zero or negative
`len` returns the prefix and replacement, dropping the rest of `str`. A
position can split a supplementary character, matching Flink’s SQL behavior.
String positions start at 1 and count Unicode code points. For `SUBSTRING`,
zero starts at the first character and negative positions count back from the
end. Positions outside the string produce an empty string, and a negative
`SUBSTRING` length produces SQL `NULL`. For `POSITION` and `LOCATE`, a start
below 1 acts as 1, and an empty search string returns position 1. `CONCAT_WS`
skips null values after the separator. An empty `REPLACE` search string places
its replacement before every UTF-16 code unit and at the end, including
between the two surrogate units of a supplementary character. An empty source
string receives the replacement once.

Numeric functions include `ABS`, `CEIL`, `CEILING`, `FLOOR`,
`ROUND`, `TRUNCATE`, `MOD`, `SIGN`, `POWER`, `SQRT`,
`EXP`, `LN`, `LOG`, `LOG10`, `LOG2`, and the trigonometric
and angle conversion functions. `PI()` and `E()` return constants.
`RAND()` and `RAND(seed)` return pseudorandom doubles in `[0, 1)`. A literal
seed produces a repeatable sequence across rows; a nonliteral seed expression
creates a generator for each row, so repeated seed values return the same first
value.
`RAND_INTEGER(bound)` returns pseudorandom integers in `[0, bound)`, and
`RAND_INTEGER(seed, bound)` uses the same seed behavior. Both forms require
`bound > 0`. Seeds and bounds accept `TINYINT`, `SMALLINT`, or `INT`. Null
arguments return SQL `NULL`.
`ROUND(x [, digits])` and `TRUNCATE(x [, digits])` default to zero digits;
negative digits round or truncate to the left of the decimal point.
Both functions require finite inputs, and floating-point `TRUNCATE` accepts
values with an absolute magnitude below `1E20`.
`ABS` preserves integer width, including each type's minimum value. `SIGN`
accepts `INT`, `BIGINT`, `DECIMAL`, and floating-point values, and returns NaN
when its input is NaN. `IS_NAN(num)` returns true for NaN, false for other
numbers including infinity, and SQL `NULL` for a null input.
Use `NULLIF`, `GREATEST`, and `LEAST` to compare scalar values.
These functions follow SQL null propagation.

Hash functions include `MD5`, `SHA1`, `SHA224`, `SHA256`, `SHA384`,
`SHA512`, and `SHA2`. They return lowercase hexadecimal digests. String
values are hashed as UTF-8 bytes, and `Uint8Array` values are hashed as bytes.
`SHA2(str, hash_length)` accepts `224`, `256`, `384`, or `512`. Null inputs
return SQL `NULL`.
`UUID()` returns a version 4 UUID string using a cryptographically strong
pseudorandom generator.

```sql
SELECT MD5(name) AS md5,
       SHA256(name) AS sha256,
       SHA2(name, 224) AS sha224
FROM Customers
```

Date and timestamp accessors include `YEAR`, `QUARTER`, `MONTH`,
`WEEK`, `DAYOFYEAR`, `DAYOFMONTH`, `DAYOFWEEK`, `HOUR`,
`MINUTE`, and `SECOND`. Use `EXTRACT(unit FROM value)` for fields
including `ISOYEAR`, `ISODOW`, `MILLISECOND`, `MICROSECOND`,
`NANOSECOND`, and `EPOCH`. These functions read UTC fields from JavaScript
`Date` values, which preserve timestamp precision to milliseconds.
`CURRENT_DATE`, `CURRENT_TIME`, `CURRENT_TIMESTAMP`, `LOCALTIME`,
`LOCALTIMESTAMP`, `NOW()`, and `CURRENT_ROW_TIMESTAMP()` evaluate for each
row and use UTC. They return JavaScript `Date` values: dates are at UTC
midnight, time-only values use second precision on 1970-01-01 UTC, and
timestamps use millisecond precision.
`FROM_UNIXTIME(seconds[, pattern])` formats epoch seconds in UTC, using
`yyyy-MM-dd HH:mm:ss` by default and Java `SimpleDateFormat` patterns when
provided. `UNIX_TIMESTAMP()` returns the current epoch time in seconds for each
row. `UNIX_TIMESTAMP(text[, pattern])` parses a UTC timestamp with Java
`SimpleDateFormat` patterns and returns its epoch seconds. Fractional seconds
are truncated toward zero, and an unparseable value returns `Long.MIN_VALUE`.
Null arguments return SQL `NULL`.
`DATE_FORMAT(timestamp, pattern)` uses Java `DateTimeFormatter` patterns.
`YYYY` and `ww` give the ISO week year and week number, so 2021-01-01
formats as `2020-53` with `YYYY-ww`.
The string overload parses `yyyy-MM-dd HH:mm:ss` and formats the result with
Java `SimpleDateFormat` patterns.
`TO_DATE(text[, pattern])` recognizes year, year-month, and full date values,
as well as timestamp text, using `yyyy-MM-dd` as its default format.
`TO_TIMESTAMP(text[, pattern])` uses `yyyy-MM-dd HH:mm:ss` by default and
accepts date-only values and fractional seconds. A supplied pattern is tried
first, with Flink's standard timestamp parser also accepting its standard
date and timestamp forms. Date parsing uses UTC, and unrecognized input
produces SQL `NULL`. `TO_DATE` patterns use Java `SimpleDateFormat` syntax,
while `TO_TIMESTAMP` patterns use Java `DateTimeFormatter` syntax.
Timestamp patterns support calendar quarters with `Q` and `q` and
day-of-year fields with `D`. Localized quarter names use the host locale
and Java 21 locale data. Use `g` for a modified Julian day, `A` for
milliseconds of day, `N` for nanoseconds of day, and `n` for nanoseconds
of second. Parsed timestamps retain millisecond precision.
`TIMESTAMPADD(unit, amount, value)` adds an integer number of `YEAR`,
`QUARTER`, `MONTH`, `WEEK`, `DAY`, `HOUR`, `MINUTE`, or `SECOND` units.
`TIMESTAMPDIFF(unit, start, end)` returns the signed number of whole units
between two values using the same units. Calendar additions preserve the UTC
time and adjust to the last day when the target month is shorter. Both
functions accept plural units and `SQL_TSI_` unit names.

```sql
SELECT YEAR(createdAt) AS orderYear,
       EXTRACT(DOY FROM createdAt) AS dayOfYear,
       DATE_FORMAT(createdAt, 'yyyy-MM-dd') AS createdDateText,
       TO_DATE(createdDateString) AS createdDate,
       TO_TIMESTAMP(timestampString, 'yyyy-MM-dd HH:mm:ss') AS parsedTimestamp,
       TIMESTAMPADD(MONTH, 1, createdAt) AS nextMonth,
       TIMESTAMPDIFF(DAY, createdAt, shippedAt) AS daysToShip
FROM Orders
```

Use `BETWEEN` to match an inclusive range, or `NOT BETWEEN` to match values
outside it. Both bounds can be expressions. SQL null comparisons follow
three-valued logic.

```sql
SELECT orderId FROM Orders WHERE price BETWEEN 10 AND 50
```

Aggregate arguments and results can also use arithmetic. For example,
`SUM(price * quantity)` computes each order's total before summing, and
`COALESCE(SUM(price * quantity), 0) + SUM(fee)` combines aggregate results.
These expressions work in grouped queries, window queries, and subqueries.
SQL `SUM` and `AVG` add integers exactly: a sum is a `bigint` once it leaves
the safe integer range, and number and bigint integers can share a group.
Floating-point inputs keep the sum floating-point.

`VAR_POP` and `VAR_SAMP` compute population and sample variance;
`STDDEV_POP` and `STDDEV_SAMP` return their square roots. `VARIANCE` is a
synonym for `VAR_SAMP`. Each accepts `ALL` or `DISTINCT`, ignores NULL inputs,
and supports `FILTER (WHERE ...)`, grouped, windowed, and `OVER` aggregation.
Sample results are `NULL` when fewer than two values remain.

`FIRST_VALUE(expression)` and `LAST_VALUE(expression)` return the first and
last non-null values. Grouped and windowed aggregation follows input arrival
order; `OVER` aggregation follows the window order and frame. Both support
`FILTER (WHERE ...)` and changelog retractions.

`PERCENTILE(expression, percentage[, frequency])` returns a continuous
percentile, using linear interpolation between adjacent values. A percentage
can be a number from 0 to 1 or an array such as `ARRAY[0.25, 0.75]`; the array
form returns a number array. `frequency` defaults to one and weights each
value. The optional frequency is an integer; rows contribute when the value is
non-NULL and the frequency is positive. The first percentage evaluated for
each group determines the result shape and percentiles. Empty input and empty
percentage arrays return NULL. The aggregate supports `FILTER (WHERE ...)`,
grouped, windowed, and `OVER` aggregation, plus changelog inserts, updates, and
deletes.

`COLLECT([ALL | DISTINCT] expression)` returns a native `Map` from each
non-null value to its multiplicity. `ALL` is the default; with `DISTINCT`,
each value's count is one. It supports `FILTER (WHERE ...)`, grouped, windowed,
and `OVER` aggregation, plus changelog inserts, updates, and deletes. An empty
result is an empty `Map`.

`JSON_ARRAYAGG(expression [NULL | ABSENT ON NULL])` builds a JSON array string
and defaults to `ABSENT ON NULL`. `JSON_OBJECTAGG([KEY] key VALUE expression
[NULL | ABSENT ON NULL])` builds a JSON object string, requires unique
non-null string keys, and defaults to `NULL ON NULL`. Both functions preserve
their current values as grouped input rows are inserted, updated, and deleted.
They also accept `FILTER (WHERE ...)` and work in grouped and windowed
aggregations. An empty global aggregation returns `[]` or `{}` respectively.
Duplicate `JSON_OBJECTAGG` keys raise a `TableQueryError`.

`ARRAY_AGG([ALL | DISTINCT] expression [RESPECT NULLS | IGNORE NULLS])`
returns a native array of values, or `NULL` for an empty result. It
defaults to `ALL` and `RESPECT NULLS`; use `DISTINCT` for one copy of each
value, or `IGNORE NULLS` to skip SQL `NULL` values. The input stream controls
array order. It supports `FILTER (WHERE ...)` and grouped, windowed, and `OVER`
aggregation.

Retractions remove the earliest matching occurrence. With `DISTINCT`, each
value appears at the position of its earliest remaining occurrence.
Append-only inputs retain one occurrence per distinct value. Updating inputs
retain occurrences for retractions. Keep the input change mode stable when
restoring an `ARRAY_AGG(DISTINCT ...)` savepoint.

`LISTAGG(expression [, separator])` joins non-null string values with the
separator and returns `NULL` for an empty result. The separator defaults to
`,` and is placed between values. SQL accepts a separator expression; typed
`aggregate()` accepts a fixed `separator` or a `separatorColumn`. Both forms
follow the order rows reach each group and support `FILTER (WHERE ...)` in
grouped, windowed, and `OVER` aggregation with changelog retractions. A `NULL`
separator makes that concatenation step `NULL`; a later value starts a new
string.

Use `DISTINCT` inside an aggregate to count or combine each unique value once.
`COUNT(DISTINCT region, product)` counts distinct pairs with both values
present. `ARRAY_AGG(DISTINCT value)` preserves one `NULL` unless `IGNORE NULLS`
is selected. `ALL` explicitly selects the default behavior. The typed Table
API also accepts `distinct: true` and, for counts of pairs or tuples,
`columns`. Distinct aggregate state is checkpointed with the group and
supports retractions.

Use `FILTER (WHERE ...)` to choose which rows contribute to an individual
aggregate. For example, `SUM(amount) FILTER (WHERE paid = TRUE)` sums paid
orders while other aggregates in the same query can use different conditions.
Only `TRUE` rows contribute. Filters work in grouped queries, window
aggregations, and `OVER` frames, including with `DISTINCT`.
Grouped and windowed filters can also use scalar, `IN`, and `EXISTS`
subqueries. `OVER` queries evaluate filters on append-only input.

Use `SELECT DISTINCT` to keep one row per projected value. It also works with
`*`, grouped queries, joins, and window results. The typed `table.distinct()`
method keeps one row per complete record. Both track values until their last
retraction. Set `distinct: { uid: 'unique-orders', parallelism: 2 }` in SQL
options to configure the distinct operator and restore its state.

For example, `SELECT region, SUM(amount) AS total FROM Orders GROUP BY region`
returns an updating table. Select grouped columns alongside aggregates and use
`toChangelogStream()` to consume the result. Omit `GROUP BY` to
aggregate over the global group.

Use `GROUPING SETS` to compute several groupings in one query. `ROLLUP` adds
each prefix and the global group, while `CUBE` includes every combination.

```sql
SELECT region, product, GROUPING(region, product) AS grouping, SUM(amount) AS total
FROM Orders
GROUP BY ROLLUP(region, product)
```

Omitted grouping columns appear as `NULL`. `GROUPING` and `GROUPING_ID` return
a bit mask in argument order, with the rightmost argument in the lowest bit.
`GROUP_ID()` numbers repeated copies of the same grouping set from zero.
Use `GROUP BY DISTINCT` to keep one copy of each set. An empty set produces a
global row even when the input is empty.

Grouping items accept SQL expressions, column names, and tuples. Multiple grouping
items combine by taking their Cartesian product. Queries can expand to 4,096 sets.
Use deterministic grouping expressions for updating inputs and subqueries, such
as `LOWER(region)`. Append-only queries also accept functions such as `UUID()`
and `RAND()` as grouping keys.

## Collection expansion

Use `UNNEST` to turn each array element, multiset occurrence, or map entry into
a row. `CROSS JOIN` expands each input row independently. Add `WITH ORDINALITY`
to include a position starting at 1; array positions follow array order.

```sql
SELECT o.id, u.item, u.position
FROM Orders AS o
CROSS JOIN UNNEST(o.items) WITH ORDINALITY AS u(item, position)
```

`LEFT JOIN UNNEST ... ON TRUE` preserves an input row when its collection is
empty or NULL, with NULL values for the expanded columns.

```sql
SELECT o.id, u.item
FROM Orders AS o
LEFT JOIN UNNEST(o.items) AS u(item) ON TRUE
```

Map expansion exposes a key and a value. ROW elements expand into one column
per field, and column aliases rename those fields by position. Collections can
also be supplied directly with `ARRAY[...]`, `MAP[...]`, and `ROW(...)`.

```sql
SELECT r.id, r.label
FROM UNNEST(ARRAY[ROW(1, 'ready'), ROW(2, 'running')]) AS r(id, label)
```

`COLLECT` results expand as multisets, repeating each value by its count.
For a native JavaScript `Map` supplied by a stream, one value alias selects
multiset expansion and two value aliases select key/value expansion. With
`WITH ORDINALITY`, the final alias names the position. Explicit aliases also
describe the output fields of ROW collections when their values are empty.
Expansion follows input inserts and retractions, so updating tables can use
the result in later joins and aggregations.

## Set operations

Combine query results with `UNION`, `INTERSECT`, or `EXCEPT`. Each operation
accepts `ALL` to retain multiplicities and `DISTINCT` to return each row once.
The default is `DISTINCT`. Columns align by position and the result uses the
left query's column names. For `SELECT *`, declare the view's columns in
order when registering it.

```sql
SELECT customerId FROM OnlineOrders
UNION ALL
SELECT customerId FROM StoreOrders
```

The typed Table API provides `union`, `unionAll`, `intersect`, `intersectAll`,
`minus`, and `minusAll`. Both inputs use the same row type. Set operations
track row counts as inputs change. Consume updating results with
`toChangelogStream()`.

Configure a SQL set operator with `set: { uid: 'customers', parallelism: 2 }`.
Use `set.left` and `set.right` to configure the corresponding query operands.
`INTERSECT` binds more tightly than `UNION` and `EXCEPT`, and parentheses
group operands explicitly.
Set expressions also work inside `IN` and `EXISTS`, including correlated
operands. Each operand applies its own `SELECT DISTINCT` and aggregation
before the set operation.

## SQL conditional expressions and casts

Use searched or simple `CASE` to choose a value. Conditions follow SQL null
semantics, and the first true branch supplies the result. An omitted `ELSE`
returns null.

Use `IF(condition, true_value, false_value)` to choose between two values.
A null condition selects `false_value`, and only the selected value is
evaluated. `IFNULL(expr, null_replacement)` returns `expr` when it is present
and evaluates `null_replacement` only when `expr` is null. `IFNULL` matches
`COALESCE(expr, null_replacement)`.
The result branches of `IF` and `CASE` can return Boolean predicates.

```sql
SELECT IF(amount > 0, status = 'paid', status = 'pending') AS is_complete
FROM Orders
```

```sql
SELECT id,
       CASE WHEN score >= 90 THEN 'high'
            WHEN score >= 50 THEN 'medium'
            ELSE 'low' END AS band,
       CASE status WHEN 'paid', 'settled' THEN TRUE ELSE FALSE END AS complete
FROM Orders
```

`CAST(value AS type)` converts a scalar value. `TRY_CAST` returns null when
the conversion fails. Expressions inside either cast are evaluated normally.
These expressions also work in filters, aggregate inputs, and ordering keys.

Supported types include `BOOLEAN`, `STRING`, `CHAR(n)`, `VARCHAR(n)`,
integer types, `FLOAT`, `DOUBLE`, `DECIMAL(p, s)`, `DATE`, and
`TIMESTAMP(p)`. Decimal precision supports up to 38 digits and timestamps
support millisecond precision. Dates and timestamps use JavaScript `Date`
values in UTC. Integer casts return numbers through `INT` and bigints for
`BIGINT`.

Conversions follow Flink's cast rules. A string casts to `BOOLEAN` from
`true`, `t`, `yes`, `y`, or `1`, and from `false`, `f`, `no`, `n`, or `0`,
ignoring case and surrounding spaces. A string with a fractional part, such
as `'12.7'`, casts to an integer type by dropping the fraction. A
floating-point value beyond the range of `INT` or `BIGINT` casts to that
type's limit, as a Java cast does. `TRUE` and `FALSE` cast to 1 and 0 in
every numeric type. A timestamp casts to a string such as
`2024-01-31 10:11:12.345`, and that string casts back to the same timestamp.
Dates can also be used as grouping keys and with `MIN` and `MAX`.

Decimal casts and decimal arithmetic return `SqlDecimal` values. Each value
contains an integer `unscaled` coefficient, a `scale`, and a `precision`.
Use `formatSqlDecimal` to display the value at full precision.

```ts
import { formatSqlDecimal, sqlDecimal } from "flink-typescript";

const amount = sqlDecimal("12345678901234567890.12", 22, 2);
formatSqlDecimal(amount); // "12345678901234567890.12"
```

`sqlDecimal` accepts strings, numbers, bigints, and decimal values. Pass a
string for values that need more precision than a JavaScript number can hold.
Decimal values can be grouped, compared, aggregated, and checkpointed.
For JSON responses, format decimal values as strings before serialization.

## SQL subquery predicates

Use `EXISTS` and `NOT EXISTS` to filter rows by the presence of matching
records. `IN` and `NOT IN` compare a value with the single projected column
of a subquery. Correlated predicates can reference the outer view by its
qualified name. A simple `EXISTS` checks row presence alone and skips evaluation
of the selected expressions.

```sql
SELECT o.orderId
FROM Orders o
WHERE EXISTS (
  SELECT 1 FROM Shipments s WHERE s.orderId = o.orderId
)
```

The result tracks changes to both inputs. `IN` follows SQL null semantics,
including when the subquery is empty. Literal lists such as `status IN ('paid',
'shipped')` are also supported. Use `toChangelogStream()` for updating results.

Scalar subqueries can be used in predicates and projections, including
aggregate inputs. For example, `amount > (SELECT AVG(amount) FROM Orders)`
compares an amount with the global average. A scalar subquery returns null
for an empty result and raises a query error for multiple rows.

Subqueries can join registered views using the same inner and outer equi-joins
as ordinary queries. Qualify columns that appear in more than one view.
They can also group rows and use aggregates in the projection or `HAVING`.
A global aggregate (with `GROUP BY` omitted) produces one row even for
empty input. In that row, `COUNT(*)` is zero and `SUM`, `AVG`, `MIN`, and `MAX`
are null.

Subqueries also accept `ORDER BY`, `OFFSET`, `FETCH`, and `LIMIT`.
For a correlated query, ordering and limits apply to the matching rows for
each outer row. Changes to the inner table can change the selected rows.

```sql
SELECT o.orderId
FROM Orders o
WHERE o.carrierId IN (
  SELECT s.carrierId FROM Shipments s
  WHERE s.orderId = o.orderId
  ORDER BY s.shippedAt DESC, s.carrierId
  FETCH FIRST 1 ROW ONLY
)
```

Nested predicates can reference qualified columns from any enclosing query.
Aliases are scoped to their query and shadow aliases with the same name in
outer queries. In `HAVING`, references to the current query must use grouping
columns.

```sql
SELECT o.orderId
FROM Orders o
WHERE EXISTS (
  SELECT 1 FROM Shipments s
  JOIN Carriers c ON s.carrierId = c.id
  WHERE s.orderId = o.orderId AND c.active = TRUE
)
```

```sql
SELECT o.orderId
FROM Orders o
WHERE EXISTS (
  SELECT 1 FROM Shipments s
  WHERE s.orderId = o.orderId
  GROUP BY s.carrierId
  HAVING COUNT(*) >= 2
)
```

Set `subquery: { uid: 'order-exists', parallelism: 2 }` for keyed correlated
subqueries. Each predicate uses the supplied UID with an index suffix beginning
at `/0`. For nested predicates, and whenever the planner extracts zero equality
keys, the runtime partitions outer rows by value and broadcasts inner
changes to each subtask.
Set `parallelism` to distribute the outer rows. The default is 1.
Each subtask retains the inner rows needed to evaluate its predicates.
Nested predicates use equality indexes when their key columns share a SQL
scalar type.
Predicates in `HAVING` use the `/having`
UID suffix before their index. Keep the predicate order stable when restoring
state.

When both inputs are window relations and the correlation equates both window
bounds, the result emits final rows at window close and releases the window
state. Additional correlation conditions can refine the match.

## Window joins

Register window relations as temporary views and join on both window bounds.
The join emits final rows when both inputs close the window and clears the
corresponding state. Inner, left, right, and full joins support additional
equality keys and conditions. Updating inputs can retract rows before close.

```sql
SELECT l.orderId, r.shipmentId
FROM WindowedOrders l LEFT JOIN WindowedShipments r
ON l.window_start = r.window_start
AND l.window_end = r.window_end
AND l.orderId = r.orderId
```

Window bounds can be renamed in a projection. Joining ordinary tables with
similarly named columns uses the regular updating join. Configure state and
parallelism with `sqlQuery(query, { join: { uid: 'order-join', parallelism: 2 } })`.

For full outer joins, use `COALESCE` to carry the bounds from either side
into a downstream window operation. The projection accepts columns, literals,
and nested `COALESCE` expressions. It returns the first non-null value.
Integer literals use numbers within the safe integer range and bigints beyond it.

```sql
SELECT l.orderId, r.shipmentId,
       COALESCE(l.window_start, r.window_start) AS window_start,
       COALESCE(l.window_end, r.window_end) AS window_end
FROM WindowedOrders l FULL JOIN WindowedShipments r
ON l.window_start = r.window_start
AND l.window_end = r.window_end
AND l.orderId = r.orderId
```

## SQL ordering and limits

Use `ORDER BY` to sort a query result. Keys can be columns, output aliases,
one-based output positions, or scalar expressions. A query can also order by
an unprojected input column or a grouped aggregate.

```sql
SELECT player, score
FROM Scores
ORDER BY score DESC NULLS LAST, player
OFFSET 2 ROWS FETCH NEXT 3 ROWS ONLY
```

`LIMIT 3` is also available. Use `LIMIT 3 OFFSET 2` to skip two rows before
applying the limit.
Ascending keys place nulls first and descending keys place them last by
default. Add a tie-breaker for repeatable results.
To preserve earlier ordering when restoring existing rankings, specify
`ASC NULLS LAST` or `DESC NULLS FIRST` explicitly.

With a limit, the query maintains a streaming Top-N and exposes changes through
`toChangelogStream()`. The emitted changes describe the current selection;
their arrival order can differ from the final sort order. Updating inputs retain
the candidates needed to replace retracted rows.

Omit the limit to buffer the current rows until input ends,
then emit them in order. Use `toDataStream()` to consume that finite result.
The operator holds watermarks until it emits the sorted rows. Global ordering
runs at parallelism 1. Set `order: { uid: 'score-order' }` in the query options
to identify its checkpointed state.

For an append-only stream with event-time watermarks, declare the timestamp
column when registering the view. An ascending first sort key on that column
emits rows as the watermark reaches their timestamps. Secondary keys order rows
with the same timestamp. The result is append-only and can be read with
`toDataStream()`, including when the query uses a limit.

```js
tables.createTemporaryView('Events', watermarkedEvents, {
  columns: ['eventTime', 'id', 'priority'],
  eventTimeColumn: 'eventTime',
});
const ordered = tables.sqlQuery(
  'SELECT id FROM Events ORDER BY eventTime ASC, priority DESC, id'
);
```

Use dates or integer epoch milliseconds for the declared column and align the
stream watermarks to that time. Rows at or before the current watermark are
late and are dropped. Updating tables, grouped queries, and other sort keys
continue to use the general ordering operators.

## Ordered SQL aggregates

Use `OVER` to compute an aggregate for each row. `PARTITION BY` keeps each
partition's frame independent. `ROWS` counts preceding rows, while `RANGE`
includes every row with an order value inside the inclusive boundary. Equal
order values share the same `RANGE` result.

```sql
SELECT orderId, product,
       SUM(amount) OVER w AS recentTotal,
       COUNT(*) OVER w AS recentCount
FROM Orders
WINDOW w AS (
  PARTITION BY product ORDER BY orderTime
  RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
)
```

`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `PERCENTILE`, `FIRST_VALUE`, and
`LAST_VALUE` support ordered frames. `FIRST_VALUE` and `LAST_VALUE` skip null
inputs. Use
`ROWS BETWEEN 10 PRECEDING AND CURRENT ROW` for the current row and up to
ten earlier rows. The default frame is `RANGE BETWEEN UNBOUNDED PRECEDING
AND CURRENT ROW`. Numeric order values also support numeric range offsets.
`DISTINCT` is available within aggregates.

For live results, declare the ordering column as `eventTimeColumn` or
`processingTimeColumn` on the view. Event-time frames advance with watermarks
and discard rows at or before the current watermark. Processing-time frames
advance with the local clock. Other ordering columns are sorted when the input
ends. For input already ordered by a column within each partition, declare
`orderedColumn` on the view to emit results as rows arrive. The column must
increase or stay equal within each partition. A `RANGE` frame emits a group of
equal values when the next value arrives or the input ends. Ordered aggregates
consume append-only tables and produce append-only results. A query can use
several window definitions. Row frames and peer-based range frames also accept
multiple ordering columns.

Set `{ over: { uid: 'recent-orders', parallelism: 2 } }` in `sqlQuery()`
options to configure checkpointed state. Global frames run at parallelism 1.
When a query uses multiple frames, the operator UIDs have an index suffix.
Keep the frame definitions stable when restoring a savepoint.

## SQL row navigation

Use `LAG` and `LEAD` to read values from neighboring rows in a partition.

```sql
SELECT orderId,
       LAG(amount, 1, 0) OVER (
         PARTITION BY product ORDER BY orderTime
       ) AS previousAmount
FROM Orders
```

The optional offset defaults to one. A zero offset reads the current row.
The optional default is evaluated on the current row when the target row is
absent. A target containing SQL NULL yields NULL. Named windows and multiple
ordering columns are supported.

`LAG` advances with event-time watermarks, processing time, or a declared
`orderedColumn`. Future offsets in `LEAD` and negative `LAG` run when the
input ends. Navigation uses the same `over` options and checkpointed state as
ordered aggregates. Keep the navigation expressions stable when restoring a
savepoint.

## Streaming Top-N

Use `ROW_NUMBER()` with `QUALIFY` to keep the first N rows in each
partition. The result is a changelog as rows enter, move within, or leave
the ranking. Add a tie-breaker to `ORDER BY` when the order must be repeatable.

Use `RANK()` to keep ties at the boundary. The next rank advances by the size of the tied group.
`DENSE_RANK()` numbers distinct ordering values consecutively, so the
first N ranks can include several rows each.

```sql
SELECT team, player, score,
       RANK() OVER (PARTITION BY team ORDER BY score DESC) AS r
FROM Scores
QUALIFY r <= 3
```

```sql
SELECT team, player, score,
       ROW_NUMBER() OVER (PARTITION BY team ORDER BY score DESC, player) AS rn
FROM Scores
QUALIFY rn <= 3
```

The rank can also appear directly in `QUALIFY`, such as
`QUALIFY ROW_NUMBER() OVER (ORDER BY score DESC NULLS LAST) = 1`.
Qualifiers support comparisons, arithmetic, `AND`, `OR`, `NOT`, `IN`,
and null checks. They can reference source columns, projected aliases, and
window expressions.

```sql
SELECT team, player,
       RANK() OVER (PARTITION BY team ORDER BY score DESC) AS score_rank,
       ROW_NUMBER() OVER (PARTITION BY team ORDER BY player) AS player_number
FROM Scores
QUALIFY score_rank <= 3 AND player_number >= 2 AND score IS NOT NULL
```

Simple rank bounds use the bounded ranking operator. General qualifiers and
multiple rankings maintain the rows needed to evaluate each window.
Use `SELECT *, ROW_NUMBER() OVER (...) AS rn` to include all input columns.
Use `toChangelogStream()` to consume the result. Omit the rank from the projection
to emit changes only when rows enter or leave the top set.

Omit `QUALIFY` to keep a running rank for every row in each partition as
the input changes.
For window relations partitioned by both window bounds, the final ranks
are emitted when the window closes.

Sort keys accept numbers, bigints, dates, strings, and booleans. Nulls sort
first for ascending keys and last for descending keys by default. Specify
`NULLS FIRST` or `NULLS LAST` to choose their position. Equal sort keys retain
their arrival order within a partition.

Set `{ rank: { uid: 'team-ranking', parallelism: 2 } }` in `sqlQuery()`
options to configure the checkpointed operator. Global rankings run at
parallelism 1. Append-only inputs retain the top ranks per partition,
including ties. Full rankings retain every row in the partition.
Multiple rankings use indexed UID suffixes for their checkpointed operators.
Updating inputs retain the candidates needed to refill the ranking after a
retraction. Register a grouped result as a temporary view to rank its rows.

When a new row ties at the cutoff, the operator emits the new row directly.
For `DENSE_RANK()`, this also applies to ties at earlier ranks. When ranks
move, the changelog lists removals before additions in ranking order.

When `PARTITION BY` includes both window bounds from a SQL window relation
or window aggregation, Top-N emits final rows when the window closes. It then
clears the ranking state. The result can be read with `toDataStream()`. Window
boundaries can be renamed in a projection before registering the view.

```sql
SELECT team, player, window_start, window_end
FROM TUMBLE(TABLE Scores, DESCRIPTOR(eventTime), INTERVAL '5' MINUTES)
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY window_start, window_end, team ORDER BY score DESC, player
) <= 3
```

## Windowed SQL aggregation

Use `TUMBLE`, `HOP`, `CUMULATE`, or `SESSION` in `FROM` to emit final
aggregates as event-time windows close. Group by `window_start` and
`window_end` and select the fields you need. Window boundaries and
`window_time` are epoch milliseconds. `window_time` is one millisecond before
the exclusive end.

Window functions also produce a relation of the original rows and their
window columns. A plain projection emits each fixed-window assignment as the
row arrives. Hopping and cumulative windows can produce several assignments
for one row. Session projections emit rows with their final bounds when the
session closes.

```sql
SELECT orderId, window_start, window_end
FROM HOP(TABLE Orders, DESCRIPTOR(eventTime),
         INTERVAL '1' MINUTE, INTERVAL '5' MINUTES)
WHERE region = 'north'
```

Fixed-window projections preserve input changelog kinds. Use
`toChangelogStream()` for updating input. Session projections emit final rows
through `toDataStream()`. Set `{ window: { uid, parallelism } }` in
`sqlQuery()` options to configure state and parallelism for a plain window
projection.

Grouping by both `window_start` and `window_end` emits final window
aggregates. Other groupings use ordinary streaming aggregation and emit
changes as window assignments arrive. This includes global aggregates and
grouping by one boundary or by an input column. Read these results through
`toChangelogStream()`.

```ts
const totals = tables.sqlQuery(`
  SELECT region, window_start, window_end, SUM(amount) AS total
  FROM TUMBLE(TABLE Orders, DESCRIPTOR(eventTime), INTERVAL '5' MINUTES)
  GROUP BY region, window_start, window_end
`, { aggregate: { uid: 'five-minute-totals', parallelism: 2 } });
const output = totals.toDataStream();
```

An event-time column contains a `Date` or an integer epoch-millisecond
timestamp. Source watermarks determine when event-time windows close. Bounded
streams close their remaining windows at the end of input. Null timestamps are
skipped and records for closed windows are discarded.

Declare a virtual processing-time column when registering a view to use the
runtime clock with any of the four window functions.

```ts
tables.createTemporaryView('LiveOrders', orders, {
  columns: ['region', 'amount'],
  processingTimeColumn: 'procTime',
});

const liveTotals = tables.sqlQuery(`
  SELECT region, window_start, window_end, SUM(amount) AS total
  FROM TUMBLE(TABLE LiveOrders, DESCRIPTOR(procTime), INTERVAL '5' SECONDS)
  GROUP BY region, window_start, window_end
`, { aggregate: { uid: 'live-totals', parallelism: 2 } });
```

The virtual column is available in ordinary queries as epoch milliseconds.
Its name must be distinct from the source columns. Processing-time windows use
the runtime clock and close while the source is idle. Retractions use the
original row's time while its window remains open. Bounded jobs wait for
pending processing-time windows to close.

Use `HOP` with a slide and size, or `CUMULATE` with a step and maximum size.
The maximum size must be a multiple of the step. These functions and
`TUMBLE` accept an optional alignment offset. `SESSION` takes an inactivity
gap and can partition sessions before aggregation.

Window arguments can also be named. Put `DATA` first and quote `OFFSET` when
using it as a parameter name.

```sql
SELECT window_start, window_end, SUM(amount) AS total
FROM TUMBLE(DATA => TABLE Orders, TIMECOL => DESCRIPTOR(eventTime),
            SIZE => INTERVAL '5' MINUTES, `OFFSET` => INTERVAL '1' MINUTE)
GROUP BY window_start, window_end
```

```sql
SELECT customer, window_start, window_end, COUNT(*) AS orders
FROM SESSION(TABLE Orders PARTITION BY customer, DESCRIPTOR(eventTime),
             INTERVAL '10' MINUTES)
GROUP BY customer, window_start, window_end
```

Intervals use integer milliseconds, seconds, minutes, hours, or days. Window
queries support `WHERE`, `HAVING`, and the same aggregate functions as grouped
queries. They also consume changelog tables. Session retractions can split a
session before it closes. The output is append-only.

For append-only fixed windows with `WHERE` omitted, aggregates over input
columns update their accumulators as records arrive. This keeps window state
small for counts, sums, averages, and extrema.

The aggregate UID identifies window state across savepoint restores. Session
queries also use a derived `/sessions` UID for session assignment state.
Processing-time queries use `/processing-time` and, for changelog
normalization, `/processing-changes`. Keep the query definition stable when
restoring these UIDs.

## Event-time temporal joins

Use `FOR SYSTEM_TIME AS OF` to join each row to the version of a keyed view
that was current at the row's event time. Declare the event-time column on both
views and the primary key on the versioned view. Both streams supply watermarks
for their declared event times.

```ts
tables.createTemporaryView('Orders', orders, {
  columns: ['id', 'currency', 'eventTime'],
  eventTimeColumn: 'eventTime',
});
tables.createTemporaryView('Rates', rates, {
  columns: ['currency', 'rate', 'versionTime'],
  eventTimeColumn: 'versionTime',
  primaryKey: ['currency'],
});

const enriched = tables.sqlQuery(`
  SELECT o.id, r.rate
  FROM Orders AS o
  LEFT JOIN Rates FOR SYSTEM_TIME AS OF o.eventTime AS r
  ON o.currency = r.currency
`);
```

An inner join emits rows with a matching version. A left join also emits rows
with null version fields for unmatched rows. The `ON` equality
must cover the versioned view's primary key. Consecutive temporal joins can
share the probe's event-time column, including across `UNNEST` operations.
Regular joins materialize their time columns, so a later temporal join needs
a new probe view with an explicitly declared event-time column. A versioned
side's time column is materialized in the join result. A left join retains a null probe
time as an unmatched row.

Versioned views can use deterministic SQL filters on primary-key columns.
Place conditions on versioned values in the join's `ON` clause so they apply
to the selected version. In the Table API, use the `matches` callback for
these conditions. A Table API `where()` callback on a versioned input is
treated as a filter whose key stability is unknown.
Simple projections and filters preserve the key and event-time attributes,
including when a view is named in a `WITH` clause. Column aliases rename those
attributes along with the projected columns.

The operator buffers probes until both inputs' watermarks reach their event
time. It retains the latest version at or before the watermark and any newer
versions. A delete or update-before marks a version as removed. Probes arriving
at or before the current watermark wait for the next watermark and use the
versions retained in state. Times may be `Date` values or safe integer
milliseconds.

The typed Table API offers `temporalJoin()` and `leftTemporalJoin()` with
`leftKey`, `rightKey`, `leftTime`, `rightTime`, and `select` callbacks. An
optional `matches` callback filters the selected version. Set `uid` and
`parallelism` to configure checkpointed state, and keep the callbacks stable
when restoring it.

## Regular joins

Use `join()` for an inner equi-join and `leftJoin()`, `rightJoin()`, or
`fullJoin()` to retain unmatched rows. Keys can be scalars or tuples of scalars.
Joins treat null and NaN keys as unmatched. For outer joins, the
projection receives `null` for the absent side.

```ts
import {
  collectSink,
  StreamExecutionEnvironment,
  TableEnvironment,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const tables = TableEnvironment.create(env);
const orders = tables.fromDataStream(env.fromElements({ product: 1, amount: 12 }));
const products = tables.fromDataStream(env.fromElements({ id: 1, name: 'Tea' }));
const joined = orders.leftJoin(products, {
  leftKey: (order) => order.product,
  rightKey: (product) => product.id,
  select: (order, product) => ({ amount: order.amount, name: product?.name ?? null }),
  uid: 'order-products',
});
const sink = joined.toChangelogStream().sinkTo(collectSink());
const result = await env.execute('order-products');
console.log(sink.valueFrom(result).at(-1)?.value);
```

```text
{ kind: 'insert', row: { amount: 12, name: 'Tea' } }
```

Regular joins retain both inputs in checkpointed state. Changes on either side
can add or retract results. A left join retracts an unmatched row when its
first match arrives and restores it when its last match is removed. Right and
full joins apply the same rule to unmatched right rows. Use
deterministic key selectors, `matches` conditions, and projections so retractions reproduce the
original rows. Set `parallelism` and `uid` to partition and identify the state.
An optional `matches(left, right)` condition filters pairs with equal keys.
Set `nullSafeKeys` to a boolean array to match nulls in selected key positions.
For example, `[true, false]` matches nulls in the first component of a
two-part key and uses ordinary equality in the second.
Outer joins retain rows unmatched by the full condition. Keep
the join definition and conditions stable when restoring the UID.

SQL supports chained inner, left, right, and full equi-joins between registered
views. Join keys use qualified names and can be combined with `AND`. The `ON` clause can
also include comparisons, `IS NULL`, `NOT`, and `OR` conditions. Use
`IS NOT DISTINCT FROM` for a key that should match nulls on both sides.
At least one equality or null-safe equality between the views must be required
by the conjunction.

```sql
SELECT o.region, p.name
FROM Orders AS o
LEFT JOIN Products AS p ON o.product = p.id AND p.available = TRUE
```

Other clauses can use qualified columns. Unqualified columns require declared
schemas on both views and must identify one side unambiguously. `SELECT *`
returns qualified property names for joined rows. Pass
`{ join: { uid: 'order-products', parallelism: 2 } }` as the second argument to
`sqlQuery()` to configure the join operator.
For chained joins, the first operator uses the supplied UID and later operators
append `/2`, `/3`, and so on. Keep the join order stable when restoring state.
For `SELECT *` with an outer join, declare the columns of each nullable view
so unmatched rows can include its fields with null values.

`HAVING` filters groups using grouping columns and aggregate expressions.
For example, `SELECT region FROM Orders GROUP BY region HAVING SUM(amount) > 50`
emits a change as each region crosses the threshold. Aggregate expressions in
`HAVING` can be independent of the selected columns. When `GROUP BY` is omitted,
`HAVING` operates on the global group. Conditions use the same comparisons and
null rules as `WHERE`.

```ts
import {
  collectSink,
  StreamExecutionEnvironment,
  TableEnvironment,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const tables = TableEnvironment.create(env);
tables.createTemporaryView('Orders', env.fromElements(
  { customerId: 'a', amount: 12 },
  { customerId: 'b', amount: 34 },
));

const sink = tables.sqlQuery(`
  SELECT customerId AS customer, amount
  FROM Orders
  WHERE amount >= 20
`).toDataStream().sinkTo(collectSink());

const result = await env.execute('sql-orders');
const orderRecords = result.sinks.find(
  ({ id }) => id === sink.id,
)!.value as Array<{
  value: { customer: string; amount: number };
}>;
console.log(orderRecords.map((record) => record.value));
```

```text
[ { customer: 'b', amount: 34 } ]
```

View names use case-insensitive matching. Column identifiers match
the row's own property names, and SQL comparisons follow SQL null filtering
rules, described [below](#comparisons). Use `from(name)` to build more Table
API operations from a registered view, then attach the result to a DataStream
sink or operator using the appropriate stream bridge.

### Comparisons

A comparison with NULL on either side is unknown, so `WHERE` drops the row.
Use `IS NULL` to keep it. `IS NOT DISTINCT FROM` treats null values as equal,
and `IS DISTINCT FROM` treats them as different. Both return a boolean even
when either operand is null, and compare nested values null-safely. Boolean
expressions support `IS [NOT] TRUE`, `IS [NOT] FALSE`, and `IS [NOT] UNKNOWN`.
Scalar comparisons require both sides to have the same scalar type. The
operators `=`, `<>` (or `!=`), `<`, `<=`, `>`, and `>=` compare these values
consistently:

| Operands | How they compare |
| --- | --- |
| Numbers, as `number` or `bigint` | By value, exactly even when one is a `number` and the other a `bigint`. `-0` equals `0`. Comparisons involving NaN follow IEEE 754, even for two NaN values. `<>` returns true and every other comparison returns false. |
| Strings | By UTF-16 code units, like JavaScript's `<`. |
| Booleans | `FALSE` sorts before `TRUE`. |
| Dates | By epoch milliseconds, including values produced by `DATE` and `TIMESTAMP` casts. |

Numeric literals compare with `number` and `bigint` columns alike. Other
operand pairs, including invalid dates, raise a `TableQueryError`. Equality
also compares arrays by position, maps by their key/value pairs regardless of
entry order, and row objects by field name. Array and map elements compare
null-safely. Row fields use SQL three-valued equality, so a null field yields
UNKNOWN unless another field makes the rows unequal.

A `WHERE` clause may join any number of conditions with `AND` and `OR`, but
may nest parentheses and `NOT` at most 100 levels deep; `sqlQuery()` throws
a `TableQueryError` for a deeper query.

### String patterns

Use `LIKE` to match an entire string. `%` matches any number of characters,
including line breaks, and `_` matches one Unicode character within a line.
An optional `ESCAPE` character matches a following wildcard or itself
literally.

```sql
SELECT name FROM Customers WHERE name LIKE 'A!_%' ESCAPE '!'
```

`SIMILAR TO` uses the same `%` and `_` wildcards and also supports alternatives,
groups, character classes, and repetition. For example,
`code SIMILAR TO '(AB|CD)[0-9]{2}'` matches
`AB12` and `CD34`. Both predicates accept `NOT` and return UNKNOWN when
an operand is null. Patterns and escape characters can come from columns.
The matcher limits patterns to 65,536 UTF-16 code units and 16,384
compiled states.

### Missing columns and view schemas

Stream rows can carry a subset of columns. An omitted property reads as
SQL NULL. `IS NULL` is true, comparisons are unknown, so `WHERE`
drops the row, and a projected missing column is `null` in the output row.

```ts
import {
  collectSink,
  StreamExecutionEnvironment,
  TableEnvironment,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const tables = TableEnvironment.create(env);
tables.createTemporaryView('Notes', env.fromElements<{
  id: number;
  note?: string;
}>({ id: 1, note: 'x' }, { id: 2 }));

const sink = tables.sqlQuery('SELECT id, note FROM Notes WHERE note IS NULL')
  .toDataStream()
  .sinkTo(collectSink());

const result = await env.execute('sql-missing-notes');
const noteRecords = result.sinks.find(
  ({ id }) => id === sink.id,
)!.value as Array<{
  value: { id: number; note: string | null };
}>;
console.log(noteRecords.map((record) => record.value));
```

```text
[ { id: 2, note: null } ]
```

By default, a misspelled column also reads as NULL. To catch typos, pass
the view's columns when you register it. `sqlQuery()` then throws a
`TableQueryError` with the column's position for any column outside the
schema, before the job runs. Declared columns absent from a row still read as
NULL. Given an `orders` DataStream from the same environment:

```ts
tables.createTemporaryView('Orders', orders, {
  columns: ['customerId', 'amount', 'coupon'],
});
tables.sqlQuery('SELECT customerId FROM Orders WHERE ammount > 10');
// TableQueryError: Unknown column ammount at position 36
```
