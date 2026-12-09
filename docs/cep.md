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

type PurchaseEvent = {
  accountId: string;
  kind: 'purchase' | 'view';
  amount: number;
  timestamp: number;
};

const events = env.fromElements<PurchaseEvent>(
  { accountId: 'a', kind: 'purchase', amount: 12, timestamp: 1_000 },
  { accountId: 'a', kind: 'view', amount: 0, timestamp: 2_000 },
  { accountId: 'a', kind: 'purchase', amount: 90, timestamp: 3_000 },
);

const purchasePattern = Pattern.begin<PurchaseEvent>('first')
  .where((event) => event.kind === 'purchase')
  .followedBy('large')
  .where((event, match) => {
    const firstAmount = match.first?.[0]?.amount;
    return firstAmount !== undefined && event.kind === 'purchase' &&
      event.amount > firstAmount;
  })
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
needs assigned timestamps for bounded patterns. The upper bound is exclusive:
the final event timestamp must be earlier than the first event timestamp plus
the configured duration. Calling `within()` more than once keeps the shortest
bound, as Flink applies the smallest time constraint of a pattern.

Bounded patterns run in event time. Each record waits until the watermark
passes its timestamp, and then records are matched in timestamp order, so the
input also needs a watermark strategy. Records at or behind the current
watermark are dropped. Patterns without `within()` match records as they
arrive and do not wait for watermarks.

Pattern partial matches use keyed managed state and event-time timers, so they
are included in job checkpoints and savepoints. A bounded partial match leaves
state once the watermark reaches its deadline, because no record that could
complete it can arrive after that. Each match is a read-only
record keyed by stage name; its values are arrays so the shape remains ready
for patterns that collect multiple events per stage.
