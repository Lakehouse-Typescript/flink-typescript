# Build a stream

A source reads records, transformations change or select them, and
a sink writes the results. These calls build an execution graph.
Call `env.execute(jobName)` to run it.

On this page

- [Read, transform, and collect records](#read-transform-and-collect-records)
- [Read from a source](#read-from-a-source)
- [Transform records](#transform-records)
- [Treat shared records as immutable](#treat-shared-records-as-immutable)
- [Write to a sink](#write-to-a-sink)
- [Set parallelism](#set-parallelism)
- [Enrich records with async I/O](#enrich-records-with-async-io)
- [Build a split source](#build-a-split-source)

## Read, transform, and collect records

Install `flink-typescript` in an application directory as shown in the
[quickstart](../README.md#quickstart), save this as `collect.mjs` there, and
run `node collect.mjs`. It reads three values, doubles each one, and collects
the results.

```js
import { collectSink, StreamExecutionEnvironment } from 'flink-typescript';

const env = new StreamExecutionEnvironment();

const doubled = env.fromElements(1, 2, 3)
  .map((value) => value * 2)
  .sinkTo(collectSink(), 'Doubled values');

const result = await env.execute('double-values');
const doubledRecords = /** @type {Array<{ value: number }>} */ (
  result.sinks.find(({ id }) => id === doubled.id)?.value
);
console.log(doubledRecords.map((record) => record.value));
```

```text
[ 2, 4, 6 ]
```

## Read from a source

| Input | API |
| --- | --- |
| Values supplied one by one | `fromElements(...values)` |
| An iterable such as an array | `fromCollection(values)` |
| An inclusive signed 64-bit `bigint` range | `fromSequence(first, last)` |
| An async iterable or a function that opens one | `fromAsyncIterable(input)` |
| A custom factory, checkpointable source, or split source | `fromSource(source, name?)` |
| Rows from an Iceberg table or REST catalog | [Iceberg sources](iceberg.md#choose-a-source) |

Pass a factory to open fresh input on each execution attempt. Its
`SourceContext` includes the job name, cancellation signal, and subtask
information when available. A one-shot input, such as a generator object
passed to `fromAsyncIterable()` or `fromCollection()`, can be read only
once. If a restart or a second `execute()` would read it again, the job
fails with an error that names the fix instead of finishing without records. A slow sink can make upstream stages wait.
When a job fails or is cancelled, it waits up to five seconds for sources
to close (their `finally` blocks) before it settles or restarts. A source
whose pending read ignores the cancellation signal keeps closing in the
background after that.
Use a source that saves its read position to [resume from a checkpoint](checkpoints.md).

## Transform records

- Use `map()` to transform a record, `flatMap()` to emit zero or more
  records from it, or `filter()` to keep matching records.
- Use `union()` to merge streams of the same type. Branches that share
  a source read it once per execution attempt.
- Use `keyBy()` to group records before a keyed reduction, window, or
  process function. Roll up values with [keyed aggregations](state.md#rolling-aggregations).
- For callbacks that return values directly, `mapSync()`, `filterSync()`,
  `assignTimestampsSync()`, `keyBySync()`, and `reduceSync()` give the
  runtime a synchronous execution path. `reduceSync()` is available after
  `keyBy()` and on time windows. The regular methods also accept
  promise-returning callbacks.

## Treat shared records as immutable

When several operators read the same stream, every branch receives the
same record objects: within a process, the runtime passes records
between operators without copying them. A function that changes its
input therefore changes what every other branch sees. A keyed
`reduce()` keeps a key's first record object as its running value, so
the change can corrupt its state too. Apache Flink, with object reuse
off as it is by default, gives each branch its own copy, so code
ported from Flink can break here.

Treat records as read-only. Don't change a function's input, including
the running value that `reduce()` passes in; return a new object
instead, for example with `{ ...record, amount }`.

In this example one branch totals purchases by customer and another
converts amounts to cents. The first run converts by changing its
input, which corrupts the totals; the second returns new objects.

```js
import { collectSink, StreamExecutionEnvironment } from 'flink-typescript';

async function totalsWith(toCents) {
  const env = new StreamExecutionEnvironment();
  const purchases = env.fromElements(
    { customerId: 'a', amount: 12 },
    { customerId: 'a', amount: 34 },
  );
  const totals = purchases
    .keyBy((purchase) => purchase.customerId)
    .reduce((total, purchase) => ({
      ...purchase,
      amount: total.amount + purchase.amount,
    }))
    .sinkTo(collectSink());
  purchases.map(toCents).sinkTo(collectSink());
  const result = await env.execute('purchase-totals');
  const totalRecords = /** @type {Array<{ value: { amount: number } }>} */ (
    result.sinks.find(({ id }) => id === totals.id)?.value
  );
  return totalRecords.map(({ value }) => value.amount);
}

// Changes its input: the totals branch sees amounts in cents.
console.log(await totalsWith((purchase) => {
  purchase.amount *= 100;
  return purchase;
}));

// Returns a new object: the totals are unaffected.
console.log(await totalsWith((purchase) => ({
  ...purchase,
  amount: purchase.amount * 100,
})));
```

```text
[ 1200, 4600 ]
[ 12, 46 ]
```

## Write to a sink

| Destination | API |
| --- | --- |
| A callback for each value and its optional timestamp | `forEach(callback)` |
| An in-memory array of `{ value, timestamp }` records from small, bounded input | `sinkTo(collectSink())` |
| An external destination | `sinkTo(sink)` with a `StreamSink` or an [Iceberg sink](iceberg.md#choose-a-sink) |

Call `env.executionPlan()` to inspect the graph before running it.
`sinkTo()` returns a sink with an `id`. After execution, find its entry in
`result.sinks` by that id; each entry includes the sink's name and return
value. In TypeScript, assert the expected shape of the value. A `forEach()`
sink reports how many records it handled.

## Set parallelism

`setParallelism(n)` sets how many subtasks run an operator. `n` must be
an integer from 1 to 32768; any other value throws a `RangeError`. What
it changes depends on the stream you call it on:

| Called on | Effect |
| --- | --- |
| `DataStream` | Sets the parallelism of the operator that produced the stream and returns the same stream. Partitioning methods such as `rebalance()` return a stream of the same operator, so calling it there changes that operator. On a stream from `assignTimestamps()` or `withWatermarks()` and their variants, it also sets the assigners and generators directly before it, and the source when the watermark strategy was given to `fromSource()`. |
| `KeyedStream` | Returns a new keyed stream. Keyed operators, windows, and keyed sinks created from it run at `n`; window and interval joins started from it do not. The stream you called it on keeps its parallelism. |
| `TimeWindowedStream`, `CountWindowedStream` | Returns a new window stream whose `reduce()`, `aggregate()`, or `process()` runs at `n`. The stream you called it on keeps its parallelism. |
| `DataStreamSink` | Sets the number of sink writers. Only a sink factory can run more than one; otherwise it throws `Sink <name> requires a writer factory for parallelism above one`. |

A keyed or time-window stream carries its parallelism in its type, so a
window function given as a single object, rather than a factory, is
accepted only at parallelism 1. Use the stream that `setParallelism()`
returns: here the map runs as two subtasks, and only the second
reduction runs as three.

```js
import { collectSink, StreamExecutionEnvironment } from 'flink-typescript';

const env = new StreamExecutionEnvironment();

const keyed = env.fromElements(1, 2, 3, 4, 5, 6)
  .map((value) => value * 10, 'Scale')
  .setParallelism(2)
  .keyBy((value) => value % 3);
const parallelKeyed = keyed.setParallelism(3);

keyed.reduce((total, value) => total + value, 'Totals')
  .sinkTo(collectSink(), 'Totals sink');
parallelKeyed.reduce((total, value) => total + value, 'Parallel totals')
  .sinkTo(collectSink(), 'Parallel totals sink');

for (const { name, parallelism } of env.executionPlan().nodes) {
  console.log(name, parallelism);
}
```

```text
Elements Source 1
Scale 2
Totals 1
Parallel totals 3
```

Most operators start at parallelism 1 and take a new one from
`setParallelism()` on the stream they return, including the two-input
operators of `connect()`, window joins, and interval joins. These
operators instead get their parallelism when they are created:

- Operators created from a `KeyedStream`, such as `reduce()` and the
  other rolling aggregations, `map()`, `flatMap()`, `filter()`, the rich
  functions, `process()`, `asyncWait()`, `assignTimestamps()`, and keyed
  time and count windows. They run at the parallelism of the keyed or
  window stream, so set it there first.
- Windows over a `DataStream` without `keyBy()`, and `DataStream.match()`,
  at parallelism 1.
- `union()` and `getSideOutput()`, at parallelism 1.
- Sources that cannot run in parallel, such as `fromAsyncIterable()` and
  the [Kafka source](kafka.md), at parallelism 1.

`setParallelism()` on the stream such an operator returns accepts only
its current parallelism. Any other value throws
`Operator <name> runs at parallelism <n> and cannot change it after it is
created`, followed by a hint to set it on the `KeyedStream` first. See
[Parallelism and workers](workers.md) to run subtasks across processes.

## Enrich records with async I/O

Use `asyncWait()` to overlap lookups or requests. `capacity` sets how
many requests a subtask can work on at once. `timeoutMs` limits the
total time for a record, including retries. Results come out in input
order by default. Set `outputMode: 'unordered'` to emit results as they
finish within each watermark or side-output boundary.

This example looks up customer names in memory, and the first lookup
takes longer than the second. The factory gives each subtask its own
async function instance.

```ts
import {
  fixedDelayAsyncRetryStrategy,
  StreamExecutionEnvironment,
} from 'flink-typescript';

type EnrichedEvent = { customerId: string; customerName: string };
const env = new StreamExecutionEnvironment();
const customers = new Map([['a', 'customer-1'], ['b', 'customer-2']]);
const events = env.fromElements({ customerId: 'a' }, { customerId: 'b' });

events.asyncWait<EnrichedEvent>(() => ({
  asyncInvoke(event, result) {
    const customerName = customers.get(event.customerId);
    const delayMs = event.customerId === 'a' ? 20 : 0;
    setTimeout(() => {
      result.complete(customerName ? [{ ...event, customerName }] : []);
    }, delayMs);
  },
  timeout(event, result) {
    result.complete([{ ...event, customerName: 'Unknown' }]);
  },
}), {
  capacity: 8,
  timeoutMs: 1_000,
  retryStrategy: fixedDelayAsyncRetryStrategy<EnrichedEvent>({
    maxAttempts: 2,
    backoffTimeMs: 50,
    resultPredicate: (rows) => rows.length === 0,
  }),
}).forEach((event) => console.log(event.customerName));

await env.execute('customer-lookup');
```

The second lookup finishes first, but the results come out in input order:

```text
customer-1
customer-2
```

- Complete each `ResultFuture` once with `complete(values)` or
  `completeExceptionally(error)`. Use `complete([])` to emit zero records.
- Set a `timeout()` hook to emit a fallback result when a request times
  out. The default timeout behavior fails the operator.
- Retry on matching results, exceptions, or both. `maxAttempts` counts
  retries after the first request. Use
  `exponentialBackoffAsyncRetryStrategy()` for a growing retry delay.
- When bounded input ends, an already scheduled retry runs immediately.
  Requests still in flight finish without starting further retries.
- Choose replay-safe calls for requests with side effects. Checkpoints
  capture in-flight input and managed async function state, and recovery
  reissues pending requests before reading new input.

## Build a split source

Use `SplitStreamSource` to distribute files, ranges, or partitions among
readers. Each unit of work is a split. The enumerator assigns splits
and the runtime creates one reader per source subtask. Set the number
of readers with `env.fromSource(source).setParallelism(readerCount)`.

| Component | Responsibilities |
| --- | --- |
| `createEnumerator(context, restoredState)` | Discover work, assign it with `context.assignSplit()`, and snapshot pending work. For bounded input, call `context.signalNoMoreSplits(subtaskIndex)` after a reader's last assignment. |
| `createReader(context)` | Receive splits through `addSplits()`, emit events from `read()`, and save or restore split positions with `snapshotState()` and `restoreState()`. |
| Reader context | Request work with `requestSplit()` and send custom events with `sendSourceEventToCoordinator()`. |
| Enumerator context | Inspect `registeredReaders()` and send custom events with `sendEventToSourceReader()`. Split requests can include a worker ID for locality. |

A reader can emit records with timestamps, watermarks, and active or idle
status events. Include a `splitId` to track watermarks and idleness per
split. An active status event can register a split before its first record.
Implement `pauseOrResumeSplits()` for per-split
[watermark alignment](windows.md#align-source-watermarks).

When a split has no more events, yield a `split-finished` event for it from
`read()`. Watermark generation then drops the split from the combined
watermark and from its checkpointed state. Without this event, a finished
split holds back event time until the reader ends.

```ts
async *read() {
	for (const row of rows) {
		yield { kind: "record", value: row, splitId: "file-a" };
	}
	yield { kind: "split-finished", splitId: "file-a" };
}
```

The runtime passes the checkpoint ID to snapshot callbacks when taking a
checkpoint. Sources, readers, and enumerators can use
`notifyCheckpointComplete()`, `notifyCheckpointAborted()`, and `close()`
for lifecycle work. With checkpointing enabled, a reader closes after its
final source barrier is processed.

Checkpoints keep each split with exactly one owner:

- When the first reader reaches a checkpoint, the runtime snapshots the
  enumerator. This happens before any reader snapshot for that checkpoint.
- A reader receives assignments, `signalNoMoreSplits()`, and custom events
  sent after that enumerator snapshot only after the reader's own snapshot.
  For a reader that has not reached the checkpoint yet, these calls resolve
  when the runtime queues the action.
- The checkpoint stores assignments that were sent before the enumerator
  snapshot but that the reader had not applied when it took its snapshot.

On restore, the runtime calls the enumerator's optional
`addSplitsBack(splits, subtaskIndex)` method before `start()`. The splits are
those stored assignments, grouped by the reader they were sent to. Add them
back to pending work. If the enumerator has no `addSplitsBack()`, the runtime
assigns the splits to the same reader again before `start()`.

On rescale, saved split states are assigned round-robin unless the source
implements `rescaleSubtaskStates()`. The default rescale also returns stored
in-flight assignments to the enumerator through `addSplitsBack()`, with
reader indexes taken modulo the new parallelism. In a worker group, worker 0
hosts the enumerator and reader subtask 0. Split assignments and custom events are
acknowledged after the receiver handles them. Use structured-cloneable
values for event payloads. [Worker groups](workers.md#run-a-local-worker-group)
