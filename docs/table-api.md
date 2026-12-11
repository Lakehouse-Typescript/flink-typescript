# Table API and SQL

The Table API builds structured row projections and filters over a
DataStream. SQL queries use the same stream bridge and return an append-only
Table that can go back to a DataStream.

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

## SQL over a registered stream

Register a stream or table as a temporary view with
`createTemporaryView()`. `sqlQuery()` accepts a single `SELECT` with a view in
`FROM`, optional column aliases, and an optional `WHERE` clause. Projection
supports `*` and named columns; two columns with the same output name fail
the query with a `TableQueryError`. Conditions support scalar comparisons,
`IS NULL`, `IS NOT NULL`, `NOT`, `AND`, `OR`, and parentheses.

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
API operations from a registered view, then call `toDataStream()` to attach
the result to any DataStream sink or operator.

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
