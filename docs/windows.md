# Windows and watermarks

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

Use windows to summarize groups of records. Event-time windows use the
timestamp on each record. Processing-time windows use the job's clock.
Count windows group a fixed number of records per key.

On this page

- [Total purchases by event time](#total-purchases-by-event-time)
- [Choose a window](#choose-a-window)
- [Handle late records](#handle-late-records)
- [Choose how windows emit results](#choose-how-windows-emit-results)
- [Use window contents and metadata](#use-window-contents-and-metadata)
- [Align source watermarks](#align-source-watermarks)

## Total purchases by event time

This example totals purchases in one-minute intervals for each customer.
A watermark marks how far the job believes event time has advanced.
`forBoundedOutOfOrderness(2_000)` keeps it about two seconds behind
the latest timestamp observed, giving out-of-order records time to arrive.
Install `flink-typescript` in an application directory as shown in the
[quickstart](../README.md#quickstart), save this as `purchase-windows.mjs`
there, and run `node purchase-windows.mjs`.

```js
import { StreamExecutionEnvironment, WatermarkStrategy } from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const purchases = env.fromElements(
  { customerId: 'a', amount: 12, occurredAt: 1_000 },
  { customerId: 'a', amount: 34, occurredAt: 2_500 },
  { customerId: 'a', amount: 10, occurredAt: 61_000 },
).assignTimestampsAndWatermarks(
  (purchase) => purchase.occurredAt,
  WatermarkStrategy.forBoundedOutOfOrderness(2_000),
);

purchases.keyBy((purchase) => purchase.customerId)
  .windowTumbling(60_000)
  .reduce((total, purchase) => ({
    ...purchase,
    amount: total.amount + purchase.amount,
  }))
  .forEach(({ amount }) => console.log(amount));

await env.execute('purchase-windows');
```

It prints the accumulated amount for each customer window.

```text
46
10
```

A window includes its start and excludes its end. For example, a purchase
at `60_000` belongs to the second window. `reduce()` emits the running
value, and `aggregate()` emits the value returned by `getResult()`. Both
set the stream timestamp to `end - 1`. Use a process-window function to
include the key or window bounds in an output. When a finite source ends,
its final watermark closes the remaining event-time windows.

`assignTimestampsAndWatermarks()` adds a timestamp assigner and a
watermark generator. `setParallelism(n)` on the stream it returns sets
both, and also the source when you pass the strategy to `fromSource()`.
Give them the parallelism of their input so each generator reads one
upstream partition in order. A generator that reads several merged
partitions follows the fastest one, so a slower partition's records can
arrive behind the watermark and count as late.

A watermark generator replaces event time, as Flink's does: it drops the
watermarks and idleness that operators before it emit, keeping only the
final watermark at the end of the input. To assign timestamps again from
another field, call `assignTimestampsAndWatermarks()` again. The new
strategy then determines lateness. Watermarks
that a source emits still count when you pass the strategy to
`fromSource()`.

## Choose a window

Durations are in milliseconds.

| Window | Event time | Processing time |
| --- | --- | --- |
| Tumbling, for separate intervals of equal length | `windowTumbling(size)` | `windowTumblingProcessingTime(size)` |
| Sliding, for intervals that start every `slide` | `windowSliding(size, slide)` | `windowSlidingProcessingTime(size, slide)` |
| Cumulative, for expanding intervals within each cycle | `windowCumulating(size, step)` | `windowCumulatingProcessingTime(size, step)` |
| Session, for bursts of activity separated by a gap | `windowSession(gap)` | `windowSessionProcessingTime(gap)` |

For example, `windowCumulating(12_000, 4_000)` creates windows
`[0, 4_000)`, `[0, 8_000)`, and `[0, 12_000)` in each aligned
12-second cycle. A record contributes to each remaining step in its cycle.
Both cumulative methods accept an optional alignment offset in milliseconds.
The cycle size is a positive multiple of the step.

Time windows work on keyed streams, and session gaps can be fixed or
selected per event. A record's session covers `[timestamp, timestamp + gap)`,
and sessions that overlap or touch merge, as in Flink. With a gap of
`10`, records at `0` and `10` share the session `[0, 20)`, while a record
at `30` starts a new one. A session aggregate calls `add()` once per
accepted record in each execution attempt, including a record that bridges
two sessions. It combines the accumulated values with `merge()`.
Checkpoint restore rebuilds pending window deadlines.

Processing-time windows fire on timers driven by the runtime clock. Like
Flink's window operator, they pass upstream event-time watermarks through
unchanged, keeping downstream operators on the upstream event-time
timeline. A window function's `context.currentWatermark()` returns that
upstream watermark. Restoring a checkpoint resumes the saved watermark.
When parallelism changes, each new subtask resumes from the lowest saved
watermark across the previous subtasks. A terminal checkpoint starts a
fresh event-time timeline for new input.
If a bounded job has open processing-time windows, it waits for them to
fire and then sends the final end-of-input watermark.

`windowGlobal()` puts an unkeyed stream into one global window. On a keyed
stream it creates one global window per key. The global window uses the
`NeverTrigger` default, so it accumulates state throughout the job and
keeps it in the window. Choose tumbling, sliding, or session windows for
results emitted at time boundaries.

For a count window, use `keyBy(...).countWindow(size, slide?)`. The slide
defaults to the size. A smaller slide creates overlapping windows.
Results fire after each slide's worth of records, beginning at the first
slide. Sliding count windows can therefore emit partial windows until they
reach `size`. Count-window reductions and aggregates are checkpointed by key
and can move between subtasks on savepoint restore. Count windows copy
checkpointable records into the buffer and pass copies to callbacks.
Large buffers built during processing are copied in batches at checkpoints.

## Handle late records

An event-time window can emit when the watermark reaches its last
timestamp. Set `allowedLateness(ms)` to keep the window open for
updates after that first result. Each accepted late update can emit a
new result for the same window.

To keep records that arrive after cleanup, give `sideOutputLateData()`
an `OutputTag` and read that stream with `getSideOutput(tag)`. This
example emits a watermark after each purchase so you can see when the
first window accepts a late update and when it sends one to the side
output.

```js
import {
  collectSink,
  OutputTag,
  StreamExecutionEnvironment,
  WatermarkStrategy,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const latePurchases = new OutputTag('late-purchases');
const watermarks = WatermarkStrategy.forGenerator(() => ({
  onEvent(_purchase, timestamp, output) {
    output.emitWatermark(timestamp);
  },
  onPeriodicEmit() {},
}));

const totals = env.fromElements(
  { customerId: 'a', amount: 12, occurredAt: 1_000 },
  { customerId: 'a', amount: 10, occurredAt: 60_000 },
  { customerId: 'a', amount: 34, occurredAt: 2_000 },
  { customerId: 'a', amount: 8, occurredAt: 66_000 },
  { customerId: 'a', amount: 3, occurredAt: 3_000 },
)
  .assignTimestampsAndWatermarks((purchase) => purchase.occurredAt, watermarks)
  .keyBy((purchase) => purchase.customerId)
  .windowTumbling(60_000)
  .allowedLateness(5_000)
  .sideOutputLateData(latePurchases)
  .reduce((total, purchase) => ({
    ...purchase,
    amount: total.amount + purchase.amount,
  }), {
    process(customerId, context, [total], output) {
      output.collect({
        customerId,
        windowStart: context.window().start,
        amount: total.amount,
      });
    },
  });

const latestTotals = new Map();
totals.forEach(({ customerId, windowStart, amount }) => {
  const key = `${customerId}/${windowStart}`;
  latestTotals.set(key, amount);
  console.log('Window update:', key, amount);
});
const late = totals.getSideOutput(latePurchases)
  .sinkTo(collectSink(), 'Late purchases');

const result = await env.execute('late-purchases');
const lateRecords = /** @type {Array<{ value: { amount: number } }>} */ (
  result.sinks.find(({ id }) => id === late.id)?.value
);
console.log('Too late:', lateRecords.map(({ value }) => value.amount));
```

The first window emits at a total of 12. The purchase at `2_000` raises
that window's total to 46 within the five seconds of allowed lateness. Treat
each output as the latest value for its `(customerId, windowStart)` key; the
second update replaces 12 with 46. By the time the purchase at `3_000`
arrives, the watermark has passed cleanup and that record goes to the side
output.

```text
Window update: a/0 12
Window update: a/0 46
Window update: a/60000 18
Too late: [ 3 ]
```

After the job completes, `latestTotals` contains one value per window:

```js
console.log([...latestTotals]);
```

```text
[ [ 'a/0', 46 ], [ 'a/60000', 18 ] ]
```

## Choose how windows emit results

| API | Use it when |
| --- | --- |
| `reduce(reducer)` | The running result has the same type as an input record. The reducer may return a promise. |
| `reduceSync(reducer)` | The reducer returns its result directly. |
| `aggregate(aggregateFunction)` | You want a custom accumulator and a separate result type. Implement `createAccumulator`, `add`, `merge`, and `getResult`. |
| `process(processWindowFunction)` | You need the full window contents, window bounds, state, or side outputs. |
| `reduce(reducer, processWindowFunction)` or `aggregate(aggregateFunction, processWindowFunction)` | You want to combine values incrementally and use window metadata when emitting a result. |

A process window function can read the current watermark, keyed global
state, and window state. The runtime releases per-window state at cleanup.
Use `clear(context)` for custom cleanup.

At parallelism 1 you can pass one process window function object. Above 1,
pass a factory such as `() => new TotalsWindow()` so each subtask gets its
own instance. The types enforce this: the parallelism you give to
`setParallelism()` on the keyed stream, or on the window, is part of the
window's type. A parallelism known only at run time also needs a factory.

```ts
keyed.setParallelism(4).windowTumbling(60_000).process(() => new TotalsWindow());
```

`setParallelism()` on a window returns a new window stream and leaves the
one you called it on unchanged, so use the stream it returns.

`reduce()`, `aggregate()`, and count windows emit a copy of their result, so
downstream operators can change the record while preserving window state.
Results use the same copy rules as checkpoint state. Class instances
arrive as plain objects. Use data properties and keep functions in the
operator.

## Use window contents and metadata

Use `process()` when an output needs details from every record or the window
bounds. This example calculates a total and emits a count to a side output for
each customer window.

```js
import {
  collectSink,
  OutputTag,
  StreamExecutionEnvironment,
  WatermarkStrategy,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const windowCounts = new OutputTag('window-counts');
const purchases = env.fromElements(
  { customerId: 'a', amount: 12, occurredAt: 1_000 },
  { customerId: 'a', amount: 34, occurredAt: 2_500 },
  { customerId: 'a', amount: 10, occurredAt: 61_000 },
).assignTimestampsAndWatermarks(
  (purchase) => purchase.occurredAt,
  WatermarkStrategy.forBoundedOutOfOrderness(2_000),
);

const summaries = purchases.keyBy((purchase) => purchase.customerId)
  .windowTumbling(60_000)
  .process({
    process(customerId, context, records, output) {
      const values = [...records];
      output.collect({
        customerId,
        windowStart: context.window().start,
        total: values.reduce((sum, purchase) => sum + purchase.amount, 0),
      });
      context.output(windowCounts, { customerId, count: values.length });
    },
  });

const totalsSink = summaries.sinkTo(collectSink(), 'Window totals');
const countsSink = summaries.getSideOutput(windowCounts)
  .sinkTo(collectSink(), 'Window counts');

const result = await env.execute('purchase-window-details');
const totalRecords = /** @type {Array<{
  value: { customerId: string; windowStart: number; total: number };
}>} */ (
  result.sinks.find(({ id }) => id === totalsSink.id)?.value
);
const countRecords = /** @type {Array<{
  value: { customerId: string; count: number };
}>} */ (
  result.sinks.find(({ id }) => id === countsSink.id)?.value
);
console.log(totalRecords.map(({ value }) => value));
console.log(countRecords.map(({ value }) => value));
```

The first sink contains totals by window, and the second contains the count
for each window.

```text
[
  { customerId: 'a', windowStart: 0, total: 46 },
  { customerId: 'a', windowStart: 60000, total: 10 }
]
[ { customerId: 'a', count: 2 }, { customerId: 'a', count: 1 } ]
```

`ProcessWindowFunction` receives the key, a `ProcessWindowContext`, the
window's records, and a collector. `context.window()` returns `{ start, end }`;
`context.output(tag, value)` sends a record to the stream returned by
`getSideOutput(tag)`.

## Align source watermarks

- Change the default 200 ms watermark interval with
  `env.setAutoWatermarkInterval(ms)`. The built-in bounded-out-of-order
  and monotonically increasing strategies emit periodically.
- Use `withIdleness(timeoutMs)` to let the combined watermark advance
  while inputs are idle.
- Use `WatermarkStrategy.forGenerator()` to choose when to emit
  watermarks, or `WatermarkStrategy.noWatermarks()` for a
  processing-time job.

To keep readers' watermarks close together, pass a strategy with a
timestamp assigner to `fromSource()`. Give related sources the same
alignment group, drift limit, and update interval.

```ts
const strategy = WatermarkStrategy.forBoundedOutOfOrderness(2_000)
  .withTimestampAssigner((event: { occurredAt: number }) => event.occurredAt)
  .withWatermarkAlignment('purchases', 10_000, 1_000);

const aligned = env.fromSource(
  () => [{ occurredAt: 3_000 }, { occurredAt: 4_000 }],
  strategy,
  'Aligned purchases',
);
```

A strategy takes its record type from its timestamp assigner or watermark
generator. Here, `strategy` is a
`WatermarkStrategy<{ occurredAt: number }>`. `fromSource()`,
`assignTimestampsAndWatermarks()`, and `withWatermarks()` reject it for a
stream of other records. A strategy with neither, such as
`forBoundedOutOfOrderness(2_000)`, fits any stream. When you annotate a
variable that holds a typed strategy, include the type argument: a bare
`WatermarkStrategy` annotation only accepts strategies that fit any record.

A source that gets ahead pauses when its watermark exceeds the group's
minimum by more than the allowed drift. Worker groups coordinate the
minimum across workers. [Split readers](streams.md#build-a-split-source)
can pause and resume individual splits as the group watermark moves.

With checkpointing enabled, a source that alignment has paused reads on when
a checkpoint starts, until it passes on the checkpoint barrier. This
lets the checkpoint proceed independently of slower sources. The paused
source can get a few records further ahead than the drift limit.
