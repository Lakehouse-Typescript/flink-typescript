# State and process functions

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

Use state to remember information between records. Keyed state keeps
a separate value or collection for each key. Operator state is shared
by the records handled by one subtask.

On this page

- [Rolling aggregations](#rolling-aggregations)
- [Keep keyed state and use timers](#keep-keyed-state-and-use-timers)
- [Expire keyed state](#expire-keyed-state)
- [Send records to a side output](#send-records-to-a-side-output)
- [Use rich functions and operator state](#use-rich-functions-and-operator-state)
- [Spill managed state to local files](#spill-managed-state-to-local-files)

## Rolling aggregations

After `keyBy()`, a rolling aggregation emits a new result for the
current key on each input record. Each result is an independent copy,
keeping the stored aggregate stable as the result moves downstream. A
class instance
arrives as a plain object.

| Need | API |
| --- | --- |
| A total or extreme value | `sum()`, `min()`, or `max()` |
| The full record with the smallest or largest selected value | `minBy()` or `maxBy()` |
| A custom running update | `reduce(reducer)` or `reduceSync(reducer)` |

Use `reduceSync()` when the reducer returns its value directly. Use
`reduce()` when it returns a promise or when one reducer needs to handle both.

For example, given a `purchases` stream with `customerId` and
`amount`, compute a running total and track the largest purchase.
For `sum()`, the first callback selects the amount and the second
writes the total back to the result record. Numeric streams can call
`sum()`, `min()`, and `max()` directly.

```ts
const totals = purchases.keyBy((purchase) => purchase.customerId)
  .sum(
    (purchase) => purchase.amount,
    (purchase, amount) => ({ ...purchase, amount }),
  );

const largest = purchases.keyBy((purchase) => purchase.customerId)
  .maxBy((purchase) => purchase.amount);
```

`minBy()` and `maxBy()` compare numbers, strings, bigints, or dates.
On a tie they keep the earliest match by default. Pass `false` as
the second argument to keep the latest match.

Keyed streams also support map, flat map, filter, rich transforms,
async I/O, timestamp assignment, union, side outputs, and sinks. Use
`keyBy()` again if the next stage should group by a different key.

## Keep keyed state and use timers

State handles return and store copies. For a growing collection, use
`ListState.add()` to append individual values or `MapState` to keep entries
separate. Repeatedly reading and replacing a large `ValueState` copies the
whole value each time. Reading a list with `get()` also copies the list.

Give the state a name and type with a descriptor. In `open()`, use
the descriptor to get a state handle. Read or update that handle
inside the callbacks for the current key.

This example adds each payment to its account total. Each payment also
registers a timer one minute after its event timestamp. An event-time
timer fires when the watermark reaches the timer's timestamp. If the
timestamp is already at or behind the current watermark, the timer fires
when the next advancing watermark arrives. While a watermark fires timers,
`onTimer()` can register more: one at or behind that watermark fires in
the same pass, unless that key's timer for that timestamp already fired in
it. A timer that registers itself again then waits for the next
advancing watermark, so each key and timestamp fires at most once per
pass.

```ts
import {
  StreamExecutionEnvironment,
  ValueStateDescriptor,
  WatermarkStrategy,
  type ValueState,
} from 'flink-typescript';

type AccountTotal = { accountId: string; total: number };
const env = new StreamExecutionEnvironment();
const totalDescriptor = new ValueStateDescriptor<number>('account-total', 0);

env.fromElements(
  { accountId: 'a', amount: 12, occurredAt: 1_000 },
  { accountId: 'a', amount: 34, occurredAt: 2_500 },
)
  .assignTimestampsAndWatermarks(
    (payment) => payment.occurredAt,
    WatermarkStrategy.forBoundedOutOfOrderness(2_000),
  )
  .keyBy((payment) => payment.accountId)
  .process<AccountTotal>(() => {
    let total: ValueState<number>;
    return {
      open(context) {
        total = context.getState(totalDescriptor);
      },
      processElement(payment, context) {
        total.update((total.value() ?? 0) + payment.amount);
        if (context.timestamp !== undefined) {
          context.timerService().registerEventTimeTimer(context.timestamp + 60_000);
        }
      },
      onTimer(_timestamp, context, output) {
        output.collect({ accountId: context.key, total: total.value() ?? 0 });
      },
    };
  })
  .forEach((value, timestamp) => console.log(timestamp, value.accountId, value.total));

await env.execute('account-totals');
```

The bounded input sends its final watermark after both payments.
Both timers then fire and read the current total of 46.

```text
61000 a 46
62500 a 46
```

- Use `ListStateDescriptor` or `MapStateDescriptor` to keep a
  collection per key.
- For deadlines based on the job's clock, call
  `context.timerService().registerProcessingTimeTimer(timestamp)`.
  When a bounded input ends, the runtime clears pending processing-time timers
  and the final watermark fires every event-time timer.
  Use event-time timers for output a bounded job must produce.
- Enable [checkpointing](checkpoints.md) to save state and pending
  timers for recovery.
- A record output inherits the input timestamp. A timer output
  inherits the timer timestamp. Pass a timestamp to `collect()`
  to set it explicitly.

## Expire keyed state

Enable a processing-time TTL on a keyed state descriptor. This example
expires an account total ten minutes after its last update.

```ts
import { ValueStateDescriptor, type StateTtlConfig } from 'flink-typescript';

const ttl: StateTtlConfig = { ttlMs: 10 * 60_000 };
const total = new ValueStateDescriptor<number>('account-total', 0)
  .enableTimeToLive(ttl);
```

Use the descriptor with `context.getState()` in `open()`. List and map
descriptors support the same configuration. Each list element and map
entry has its own expiration time.

Set `updateOnRead: true` to refresh the expiration time when a value is
read. Expired values are hidden by default. Set
`visibility: 'return-expired-if-not-cleaned-up'` to allow one final read
of an expired value before it is removed.

State is cleaned up on access and during checkpoints. Restored state
retains its timestamps. Enabling TTL for previously saved state starts
its expiration clock when the descriptor is opened. Disabling TTL
preserves the saved values. TTL applies to keyed state, including keyed
window state.

## Send records to a side output

Use a side output to send selected records to their own sink.
Create a typed `OutputTag`. In a process function, send records
to the tag with `context.output()`, then attach a sink to
`getSideOutput(tag)`. This example routes negative values to a
rejected-record stream.

```ts
import { OutputTag, StreamExecutionEnvironment } from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const rejectedTag = new OutputTag<number>('rejected');

const accepted = env.fromElements(7, -2).process<number>(() => ({
  processElement(value, context, output) {
    if (value < 0) {
      context.output(rejectedTag, value);
      return;
    }
    output.collect(value);
  },
}));

accepted.forEach((value) => console.log('accepted', value));
accepted.getSideOutput(rejectedTag).forEach((value) => console.log('rejected', value));

await env.execute('validate-values');
```

An unkeyed `ProcessFunction` can read timestamps and use operator
state and lifecycle hooks. Use a keyed process function to register
timers.

## Use rich functions and operator state

Choose `mapRich()`, `flatMapRich()`, or `filterRich()` when a
transformation needs to open a resource, keep state, or register a
metric. Pass a factory so each subtask gets a fresh instance on every
attempt. Set it up in `open(context)` and release resources in
`close()`.

The runtime context provides job and operator identifiers, checkpoint
configuration, the cancellation signal, and the
[operator's metric group](metrics.md#register-a-custom-metric). Register
value, list, or map descriptors in `open()` and use the returned state
handles in record callbacks.

The stream decides what the state handles hold:

- After `keyBy()`, the runtime context is a `KeyedRuntimeContext`. Each
  handle reads and writes the state of the current record's key, as in a
  keyed process function. On savepoint rescale, the state moves with its
  key. Use an unkeyed stream for union list state and the
  `rescaleState()` hook.
- On an unkeyed stream, the runtime context is an
  `OperatorRuntimeContext`. Its handles hold operator state, which all
  records of a subtask share.

```ts
import { StreamExecutionEnvironment, ValueStateDescriptor, type ValueState } from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const seen = new ValueStateDescriptor<number>('seen', 0);

env.fromElements('a', 'b', 'a', 'b')
  .keyBy((value) => value)
  .mapRich(() => {
    let count: ValueState<number>;
    return {
      open(context) {
        count = context.getState(seen);
      },
      map(value) {
        count.update((count.value() ?? 0) + 1);
        return `${value}:${count.value()}`;
      },
    };
  })
  .forEach((value) => console.log(value));

await env.execute('count-per-key');
```

```text
a:1
b:1
a:2
b:2
```

Older checkpoints used operator state for keyed rich functions. When
migrating such a job to keyed state, exclude that operator’s legacy
state from the restore.

On savepoint rescale of an unkeyed rich function, `getListState()`
redistributes list entries evenly across subtasks. `getUnionListState()`
gives each subtask the combined list. For custom value or regular map
state, implement `rescaleState(oldParallelism, newParallelism, states,
context)` and return snapshots keyed by the new subtask indexes. Use
`undefined` as the key for parallelism one.

## Spill managed state to local files

Use `FileSpillStateBackend` to keep managed state values in a local directory
during execution. Value, list, and map state continue to use the same
synchronous handles, and checkpoint snapshots include their current values.

```ts
import {
  FileCheckpointStorage,
  FileSpillStateBackend,
  StreamExecutionEnvironment,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment();
env.setStateBackend(new FileSpillStateBackend({ directory: './state-spill' }));
env.enableCheckpointing(1_000, {
  storage: new FileCheckpointStorage('./checkpoints'),
});

// Build keyed and operator-state transforms as usual.
```

The backend stores managed keyed, operator, and process-window state outside
the JavaScript heap between state calls. Each handle operation reads the value
it needs from disk, and updates are written atomically. Map state reads and
writes single entries. Adding to list state, or to a list in map state as
window and join buffers do, writes only the new items, so it costs the same
however long the list is.

Each keyed value or map entry uses a file. For workloads with many small
keys, compare disk I/O and restore time with the heap backend when choosing
a state backend.

Memory use varies with checkpoint activity.

- **Between checkpoints:** an index of the keys that have state and the names
  of their states. Values stay on disk. After a checkpoint is stored, the
  checkpoint coordinator and `FileCheckpointStorage` release the state they
  wrote and keep only state keys and content digests. The exception is state
  of finished tasks, which the coordinator keeps to carry into later
  checkpoints.
- **During a checkpoint:** large spill-backed snapshots read values in batches
  while operators continue processing. Lists and maps also yield between
  batches within a single state value. Writes preserve files still needed by
  an active snapshot using hard links, with file copies as a fallback. Appends
  detach linked files before changing them. The snapshot releases preserved
  files after reading them. With `FileCheckpointStorage`, the
  `streamSpillStates` option writes captured state by key as it is read.
  Ordinary snapshots and callbacks that inspect checkpoint state keep their
  values in the heap. See [file checkpoints](checkpoints.md#keep-checkpoints-in-files)
  for the format and worker-group behavior. The file backend restores values
  one at a time.

The execution runtime scopes files by job, operator, worker, and subtask, then
removes the execution directory after the job ends. After an abrupt process
exit, the next backend that starts in the same directory clears execution
directories belonging to terminated processes. Each live operator needs its own scope: opening a scope
that is already open invalidates the earlier store, and using that store
throws. Checkpoint storage controls recovery across process restarts.
