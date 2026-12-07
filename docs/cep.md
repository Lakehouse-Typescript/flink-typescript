# Complex event processing

Build sequential event patterns over a stream. Each named stage filters
events, while the transition to the next stage controls which intervening
records are accepted. Use `keyBy()` to match separately per key; `DataStream.match()`
matches all records as one key.

```ts
import {
  Pattern,
  StreamExecutionEnvironment,
  WatermarkStrategy,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const events = env.fromElements(
  { accountId: 'a', kind: 'purchase', amount: 12, timestamp: 1_000 },
  { accountId: 'a', kind: 'view', amount: 0, timestamp: 2_000 },
  { accountId: 'a', kind: 'purchase', amount: 90, timestamp: 3_000 },
);

const purchasePattern = Pattern.begin('first')
  .where((event) => event.kind === 'purchase')
  .followedBy('large')
  .where((event, match) =>
    event.kind === 'purchase' && event.amount > match.first?.[0]?.amount
  )
  .within(5_000);

events.assignTimestampsAndWatermarks(
  (event) => event.timestamp,
  WatermarkStrategy.forMonotonousTimestamps(),
).keyBy((event) => event.accountId)
  .match(purchasePattern)
  .select(({ first, large }) => ({
    accountId: first?.[0]?.accountId,
    firstAmount: first?.[0]?.amount,
    nextAmount: large?.[0]?.amount,
  }))
  .forEach((alert) => console.log(alert));

await env.execute('larger-purchase-alerts');
```

`next()` requires the next input record to match the stage. `followedBy()` skips
nonmatching records and selects the first later record that matches.
`followedByAny()` emits a result for each later record that matches. Use
`within(milliseconds)` to bound a sequence by the event timestamps; the input
needs assigned timestamps for bounded patterns.

Pattern partial matches use keyed managed state and event-time timers, so they
are included in job checkpoints and savepoints. Each match is a read-only
record keyed by stage name; its values are arrays so the shape remains ready
for patterns that collect multiple events per stage.
