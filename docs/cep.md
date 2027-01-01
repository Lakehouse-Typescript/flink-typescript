# Complex event processing

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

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

Use `whereEvent()` for a pure condition that only reads the current event.
It lets simple two-stage patterns focus work on candidates for the next
stage. Use `where()` when a condition needs earlier matches. Event-only
conditions should produce the same result each time they see the same event.

Use `notNext()` to exclude the immediately following record. Use
`notFollowedBy()` to exclude records between two matching stages. Both take
a stage name and a condition. A terminal `notFollowedBy()` requires
`within()` and releases the match when the interval ends. A terminal
`notNext()` releases the match when the next record arrives and satisfies
the exclusion. Place each negative stage after a required stage. Each
negative stage checks one position or interval.

```ts
import { Pattern } from 'flink-typescript';

const completed = Pattern.begin<{ kind: string }>('request')
  .where((event) => event.kind === 'request')
  .notFollowedBy('cancelled')
  .where((event) => event.kind === 'cancelled')
  .followedBy('response')
  .where((event) => event.kind === 'response')
  .within(5_000);
```

Use `times(count)` on a stage to require an exact number of occurrences, or
`times(from, to)` to allow a range. `optional()` allows a stage to be omitted.
Use `oneOrMore()` or `timesOrMore(count)` for a loop. Repeated occurrences use
`followedBy` contiguity by default. Add
`consecutive()` for adjacent occurrences or `allowCombinations()` to consider
every combination of matching occurrences. `greedy()` prefers a repeated stage
over the following stage. An unbounded loop can use `until(condition)` to stop
when a record meets the condition. The following stage can still use that record.
Use `or(condition)` to combine the current stage's conditions with an alternative.

```ts
import { Pattern } from 'flink-typescript';

const repeated = Pattern.begin<{ kind: string }>('purchase')
  .where((event) => event.kind === 'purchase')
  .times(3)
  .consecutive()
  .followedBy('confirmation')
  .where((event) => event.kind === 'confirmation');

const session = Pattern.begin<{ kind: string }>('activity')
  .where((event) => event.kind === 'view')
  .or((event) => event.kind === 'purchase')
  .oneOrMore()
  .until((event) => event.kind === 'logout')
  .followedBy('end')
  .where((event) => event.kind === 'logout');
```

Choose an after-match strategy when starting a pattern to control overlapping
matches. The default is `AfterMatchSkipStrategy.noSkip()`.

```ts
import { AfterMatchSkipStrategy, Pattern } from 'flink-typescript';

type PurchaseEvent = { kind: 'purchase' | 'view' };

const overlapping = Pattern.begin<PurchaseEvent>(
  'first', AfterMatchSkipStrategy.skipToNext(),
)
  .where((event) => event.kind === 'purchase')
  .followedByAny('later')
  .where((event) => event.kind === 'purchase')
  .within(5_000);
```

| Strategy | Starts retained after a match |
| --- | --- |
| `noSkip()` | Every start |
| `skipToNext()` | Starts after the match's first event |
| `skipPastLastEvent()` | Starts after the match's last event |
| `skipToFirst(name)` | Starts at or after the first event of the named stage |
| `skipToLast(name)` | Starts at or after the last event of the named stage |

Named strategies refer to a stage in the pattern. For a named stage,
`throwExceptionOnMiss()` requires that the stage occur after the first event of
the match. Repeated stages expose their first and last events as separate skip
boundaries. With a skip strategy, completed
matches wait for earlier starts to finish or expire before they are emitted.
Restore live CEP state with the same strategy. To change it, finish or expire
the active matches before saving state, or begin with fresh CEP state.

Use `inEventTime()` to match in timestamp order with an open-ended time range.
Calling `within()` also selects event time and expires partial matches at the
deadline. Event-time patterns wait for watermarks and require timestamped input.
Event-time patterns accept records newer than the current watermark. The
default mode matches records as they arrive, including records whose timestamps
decrease.

Use `sideOutputLateData(tag)` before `select()` to retain records at or
behind the watermark. Read the tagged records from the selected stream.

```ts
import {
  OutputTag, Pattern, StreamExecutionEnvironment, WatermarkStrategy,
} from 'flink-typescript';

type Purchase = { accountId: string; kind: string; timestamp: number };
const env = new StreamExecutionEnvironment();
const purchases = env.fromElements<Purchase>(
  { accountId: 'a', kind: 'purchase', timestamp: 1 },
);
const pattern = Pattern.begin<Purchase>('purchase')
  .where((event) => event.kind === 'purchase')
  .inEventTime();
const late = new OutputTag<Purchase>('late-purchases');
const matches = purchases.assignTimestampsAndWatermarks(
  (event) => event.timestamp, WatermarkStrategy.forMonotonousTimestamps(),
).keyBy((event) => event.accountId)
  .match(pattern)
  .sideOutputLateData(late)
  .select((match) => match);

matches.getSideOutput(late).forEach((event) => console.log(event));
await env.execute('late-purchases');
```

Use `sideOutputTimedOut(tag)` to collect partial matches that reach their
`within()` deadline. The side output carries the partial match and its deadline
as the event timestamp. A terminal `notFollowedBy()` completes at its deadline
and is emitted through the main output.

```ts
import {
  OutputTag, Pattern, StreamExecutionEnvironment, WatermarkStrategy,
  type PatternMatch,
} from 'flink-typescript';

type RequestEvent = { kind: string; time: number };
const env = new StreamExecutionEnvironment();
const events = env.fromElements<RequestEvent>({ kind: 'request', time: 1 });
const timedOut = new OutputTag<PatternMatch<RequestEvent>>('timed-out');
const requests = events.assignTimestampsAndWatermarks(
  (event) => event.time, WatermarkStrategy.forMonotonousTimestamps(),
).match(
  Pattern.begin<RequestEvent>('request')
    .where((event) => event.kind === 'request')
    .followedBy('response')
    .where((event) => event.kind === 'response')
    .within(5_000),
).sideOutputTimedOut(timedOut).select((match) => match.request?.[0]);

requests.getSideOutput(timedOut).forEach((match) => console.log(match.request));
await env.execute('request-timeouts');
```

```ts
const ordered = Pattern.begin<PurchaseEvent>('first')
  .where((event) => event.kind === 'purchase')
  .followedBy('next')
  .where((event) => event.kind === 'purchase')
  .inEventTime();
```

Pattern partial matches use keyed managed state and event-time timers, so they
are included in job checkpoints and savepoints. A bounded partial match leaves
state once the watermark reaches its deadline. A terminal `notFollowedBy()`
emits its match at that deadline when every record in the interval passes the exclusion check.
Each match is a read-only
record keyed by stage name; its values are arrays so the shape remains ready
for patterns that collect multiple events per stage.
