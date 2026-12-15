# Table API and SQL

The Table API builds structured projections, filters, and aggregations over
DataStreams. SQL queries use the same stream bridge. Append-only tables return
rows through `toDataStream()`, and updating tables return changes through
`toChangelogStream()`.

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

## Streaming aggregation

Use `aggregate()` to group rows and maintain `count`, `sum`, `avg`, `min`, or
`max` columns. An empty `groupBy` produces one global group. Grouped state is
checkpointed by key and can be redistributed when parallelism changes.
Typed aggregations infer the output fields from the grouping columns and
aggregate aliases. Nullable aggregate results include `null` in their types.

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
  ],
}).toChangelogStream().sinkTo(collectSink());

const result = await env.execute('regional-totals');
console.log(sink.valueFrom(result).map(({ value }) => value));
```

```text
[
  { kind: 'insert', row: { region: 'a', orders: 1, total: 12 } },
  { kind: 'update-before', row: { region: 'a', orders: 1, total: 12 } },
  { kind: 'update-after', row: { region: 'a', orders: 2, total: 32 } }
]
```

Each change carries a `kind` and a `row`. Feed an existing stream of changes
into `fromChangelogStream()` to aggregate updates and deletes. Supply the old
row for `update-before` and `delete`, and the new row for `update-after`.
Filters and projections also work on updating tables. A group emits a delete
when its last row is removed. The global group starts with an insert even for
empty input and remains present after all rows are removed.

`count` without a column counts rows. With a column, it counts non-null
values. The other functions ignore null and missing values and return null
when no values remain. `sum` and `avg` accept finite numbers or bigints of one
type per group. `avg` returns a number. `min` and `max` retain distinct values
and their counts so they can process retractions. Set `parallelism` in the
aggregation options to partition groups across subtasks. Global aggregation
runs at parallelism 1. Numerically equal integral `number` and `bigint` values
share a group. The group retains the first row's representation of its key.

Set `uid` in the aggregation options to give its state a stable ID across
graph edits and savepoint restores. SQL queries accept the same settings in
their second argument, for example
`sqlQuery(query, { aggregate: { uid: 'regional-totals', parallelism: 2 } })`.
Keep the grouping and aggregate definitions stable when restoring the UID.
Restored groups check their definition when accessed.

## SQL over a registered stream

Register a stream or table as a temporary view with
`createTemporaryView()`. `sqlQuery()` accepts a single `SELECT` with a view in
`FROM`, optional column aliases, `WHERE`, `GROUP BY`, and `HAVING` clauses. Projection
supports `*`, named columns, and `COUNT`, `SUM`, `AVG`, `MIN`, and `MAX` over
columns. `COUNT(*)` counts rows. Two columns with the same output name fail
the query with a `TableQueryError`. Conditions support scalar comparisons,
`IS NULL`, `IS NOT NULL`, `NOT`, `AND`, `OR`, and parentheses.

Use `DISTINCT` inside an aggregate to count or combine each non-null value
once. `COUNT(DISTINCT region, product)` counts distinct pairs with both values
present. `ALL` explicitly selects the default behavior. The typed Table API
also accepts `distinct: true` and, for counts of pairs or tuples, `columns`.
Distinct value counts are checkpointed with the group and support retractions.

Use `SELECT DISTINCT` to keep one row per projected value. It also works with
`*`, grouped queries, joins, and window results. The typed `table.distinct()`
method keeps one row per complete record. Both track values until their last
retraction. Set `distinct: { uid: 'unique-orders', parallelism: 2 }` in SQL
options to configure the distinct operator and restore its state.

For example, `SELECT region, SUM(amount) AS total FROM Orders GROUP BY region`
returns an updating table. Select grouped columns alongside aggregates and use
`toChangelogStream()` to consume the result. Without `GROUP BY`, aggregates
operate on the global group.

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

## Streaming Top-N

Use `ROW_NUMBER()` with `QUALIFY` to keep the first N rows in each
partition. The result is a changelog as rows enter, move within, or leave
the ranking. Add a tie-breaker to `ORDER BY` when the order must be repeatable.

```sql
SELECT team, player, score,
       ROW_NUMBER() OVER (PARTITION BY team ORDER BY score DESC, player) AS rn
FROM Scores
QUALIFY rn <= 3
```

The rank can also appear directly in `QUALIFY`, such as
`QUALIFY ROW_NUMBER() OVER (ORDER BY score DESC NULLS LAST) = 1`.
Use `SELECT *, ROW_NUMBER() OVER (...) AS rn` to include all input columns.
Use `toChangelogStream()` to consume the result. Without a projected rank,
the query emits changes only when rows enter or leave the top set.

Sort keys accept numbers, bigints, dates, strings, and booleans. Nulls sort
last for ascending keys and first for descending keys by default. Specify
`NULLS FIRST` or `NULLS LAST` to choose their position. Equal sort keys retain
their arrival order within a partition.

Set `{ rank: { uid: 'team-ranking', parallelism: 2 } }` in `sqlQuery()`
options to configure the checkpointed operator. Global rankings run at
parallelism 1. Append-only inputs retain the top N rows per partition.
Updating inputs retain the candidates needed to refill the ranking after a
retraction. Register a grouped result as a temporary view to rank its rows.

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

For append-only fixed windows without a `WHERE` clause, aggregates over input
columns update their accumulators as records arrive. This keeps window state
small for counts, sums, averages, and extrema.

The aggregate UID identifies window state across savepoint restores. Session
queries also use a derived `/sessions` UID for session assignment state.
Processing-time queries use `/processing-time` and, for changelog
normalization, `/processing-changes`. Keep the query definition stable when
restoring these UIDs.

## Regular joins

Use `join()` for an inner equi-join and `leftJoin()`, `rightJoin()`, or
`fullJoin()` to retain unmatched rows. Keys can be scalars or tuples of scalars.
Null and NaN keys do not match. The projection receives `null` for the missing
side of an outer join.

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
Outer joins retain rows that have no matches under the full condition. Keep
the join definition and conditions stable when restoring the UID.

SQL supports chained inner, left, right, and full equi-joins between registered
views. Join keys use qualified names and can be combined with `AND`. The `ON` clause can
also include comparisons, `IS NULL`, `NOT`, and `OR` conditions. At least one
equality between the two views must be required by the conjunction.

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
`HAVING` can be independent of the selected columns. Without `GROUP BY`,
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

View names are resolved without case sensitivity. Column identifiers match
the row's own property names, and SQL comparisons follow SQL null filtering
rules, described [below](#comparisons). Use `from(name)` to build more Table
API operations from a registered view, then attach the result to a DataStream
sink or operator using the appropriate stream bridge.

### Comparisons

A comparison with NULL on either side is unknown, so `WHERE` drops the row.
Use `IS NULL` to keep it. Otherwise both sides must have the same scalar type,
and `=`, `<>` (or `!=`), `<`, `<=`, `>`, and `>=` compare them consistently:

| Operands | How they compare |
| --- | --- |
| Numbers, as `number` or `bigint` | By value, exactly even when one is a `number` and the other a `bigint`. `-0` equals `0`. As in IEEE 754, NaN equals no number, itself included, and is neither less nor greater than any: `<>` is true for it and every other operator false. |
| Strings | By UTF-16 code units, like JavaScript's `<`. |
| Booleans | `FALSE` sorts before `TRUE`. |

Any other pair fails the job with a `TableQueryError`, whichever operator
compares it: a string with a number, for example, or a value that is not a
scalar, such as a `Date`. Numeric literals compare with `number` and `bigint`
columns alike.

A `WHERE` clause may join any number of conditions with `AND` and `OR`, but
may nest parentheses and `NOT` at most 100 levels deep; `sqlQuery()` throws
a `TableQueryError` for a deeper query.

### Missing columns and view schemas

Stream rows don't need to carry every column. A property missing from a row
reads as SQL NULL: `IS NULL` is true, comparisons are unknown, so `WHERE`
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

Without a schema, a misspelled column also reads as NULL. To catch typos, pass
the view's columns when you register it. `sqlQuery()` then throws a
`TableQueryError` with the column's position for any column outside the
schema, before the job runs. Declared columns that a row lacks still read as
NULL. Given an `orders` DataStream from the same environment:

```ts
tables.createTemporaryView('Orders', orders, {
  columns: ['customerId', 'amount', 'coupon'],
});
tables.sqlQuery('SELECT customerId FROM Orders WHERE ammount > 10');
// TableQueryError: Unknown column ammount at position 36
```
