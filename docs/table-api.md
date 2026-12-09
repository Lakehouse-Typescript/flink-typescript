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

purchases
  .where((purchase) => purchase.kind === 'purchase')
  .select((purchase) => ({
    customer: purchase.customerId,
    total: purchase.amount,
  }))
  .toDataStream()
  .sinkTo(collectSink());

const result = await env.execute('table-projection');
const projectedRecords = result.sinks[0]?.value as readonly {
  value: { customer: string; total: number };
  timestamp?: number;
}[];
console.log(projectedRecords.map((record) => record.value));
```

```text
[
  { customer: 'a', total: 12 },
  { customer: 'b', total: 20 }
]
```

`selectColumns('customerId', 'amount')` keeps named fields with their original
TypeScript types. `select()` accepts a typed projection callback and can build
renamed or computed output rows.

## SQL over a registered stream

Register a stream or table as a temporary view with
`createTemporaryView()`. `sqlQuery()` accepts a single `SELECT` with a view in
`FROM`, optional column aliases, and an optional `WHERE` clause. Projection
supports `*` and named columns. Conditions support scalar comparisons,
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

tables.sqlQuery(`
  SELECT customerId AS customer, amount
  FROM Orders
  WHERE amount >= 20
`).toDataStream().sinkTo(collectSink());

const result = await env.execute('sql-orders');
const orderRecords = result.sinks[0]?.value as readonly {
  value: { customer: string; amount: number };
  timestamp?: number;
}[];
console.log(orderRecords.map((record) => record.value));
```

```text
[ { customer: 'b', amount: 34 } ]
```

View names are resolved without case sensitivity. Column identifiers match
the row property names, and SQL comparisons follow SQL null filtering rules.
Use `from(name)` to build more Table API operations from a registered view,
then call `toDataStream()` to attach the result to any DataStream sink or
operator.
