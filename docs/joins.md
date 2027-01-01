# Combine streams

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

Combine inputs by merging records, handling each input in its own
callback, or matching records by key and time.

On this page

- [Connect two inputs](#connect-two-inputs)
- [Broadcast rules](#broadcast-rules)
- [Join by a relative time range](#join-by-a-relative-time-range)
- [Join by window](#join-by-window)

| Goal | API |
| --- | --- |
| Merge records of the same type into one stream | `union()` |
| Give each input its own callback | `connect()` |
| Share rules or configuration across subtasks | `broadcast()` and `connect()` |
| Match records by key and a relative event-time range | `intervalJoin()` |
| Match records in a shared window or process both groups | `join()` or `coGroup()` |

## Connect two inputs

`left.connect(right)` sends records from the two inputs to separate
callbacks. Use `map1` and `map2` to emit one message per record, or
`flatMap1` and `flatMap2` to emit multiple messages. Use
`processElement1` and `processElement2` for timestamps, timers,
and side outputs.

```ts
import { StreamExecutionEnvironment } from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const readings = env.fromElements({ sensorId: 'a', celsius: 18 });
const limits = env.fromElements({ sensorId: 'a', maximum: 25 });

readings.connect(limits)
  .map<string>(() => ({
    map1: (reading) => `${reading.sensorId} temperature ${reading.celsius}`,
    map2: (limit) => `${limit.sensorId} limit ${limit.maximum}`,
  }))
  .forEach((message) => console.log(message));

await env.execute('sensor-inputs');
```

The sink prints `a temperature 18` and `a limit 25`. The two inputs
can arrive in either order.

When both inputs share a key, use
`left.connect(right).keyBy(leftKey, rightKey).process(factory)`.
A `KeyedCoProcessFunction` can share managed state between the two
callbacks and register event-time or processing-time timers for the
current key. Get the key with `context.getCurrentKey()`.

Watermarks advance with the slower active input. Checkpoint barriers
align across inputs before the operator snapshots its state. Keyed state
and timers follow their keys on rescale. Use a function factory to give
each subtask its own instance.

## Broadcast rules

Call `broadcast()` to send each update to every downstream subtask.
Pass a `MapStateDescriptor` to retain the updates. The broadcast
callback writes to the map, and the regular record callback can
look up values in it.

Given an `events` stream with `ruleId` and `payload` fields and a
`ruleUpdates` stream, this example labels each event using the rule
available when it is processed. Records and rule updates can arrive
in either order.

```ts
import { type DataStream, MapStateDescriptor } from 'flink-typescript';

type Event = { ruleId: string; payload: string };
type Rule = { id: string; label: string };
declare const events: DataStream<Event>;
declare const ruleUpdates: DataStream<Rule>;

const rules = new MapStateDescriptor<string, Rule>('rules');

const labeled = events.connect(ruleUpdates.broadcast(rules))
  .process<string>(() => ({
    processBroadcastElement(rule, context) {
      context.getBroadcastState(rules).put(rule.id, rule);
    },
    processElement(event, context, output) {
      const rule = context.getBroadcastState(rules).get(event.ruleId);
      output.collect(rule ? `${rule.label}: ${event.payload}` : event.payload);
    },
  }));
```

Connect a keyed stream to a broadcast stream to use
`KeyedBroadcastProcessFunction`. Record callbacks can use keyed state
and timers. A rule update can use
`context.applyToKeyedState(descriptor, callback)` to act on active keys.

On restore, keyed state and timers follow their keys. Each restored
subtask gets the broadcast map. Apply rule updates deterministically
so all copies agree on the value for each key when parallelism changes.

## Join by a relative time range

An interval join matches records with the same key when the right
timestamp falls within a range relative to the left timestamp. This
example matches customer updates from five seconds before a purchase up
to an exclusive upper bound of two seconds after it.

```ts
import { StreamExecutionEnvironment, WatermarkStrategy } from 'flink-typescript';

const env = new StreamExecutionEnvironment();
const watermarks = WatermarkStrategy.forBoundedOutOfOrderness(1_000);
const purchases = env.fromElements({ id: 'p1', customerId: 'a', occurredAt: 10_000 })
  .assignTimestampsAndWatermarks((purchase) => purchase.occurredAt, watermarks);
const updates = env.fromElements({ customerId: 'a', segment: 'member', occurredAt: 9_000 })
  .assignTimestampsAndWatermarks((update) => update.occurredAt, watermarks);

purchases.keyBy((purchase) => purchase.customerId)
  .intervalJoin(updates.keyBy((update) => update.customerId))
  .between(-5_000, 2_000)
  .upperBoundExclusive()
  .process<{ purchaseId: string; segment: string }>(() => ({
    processElement(purchase, update, _context, output) {
      output.collect({ purchaseId: purchase.id, segment: update.segment });
    },
  }))
  .forEach((match) => console.log(match.purchaseId, match.segment));

await env.execute('purchases-with-segments');
```

This prints `p1 member`. The update at `9_000` falls in the purchase's
matching range, from `5_000` inclusive to `12_000` exclusive.

Both bounds are inclusive by default. Use `lowerBoundExclusive()`
or `upperBoundExclusive()` to exclude an edge. Pass `false` to make
that edge inclusive again. The join context provides both input
timestamps, and an output takes the later timestamp by default.
Checkpoints save join buffers and cleanup timers with their keys.

When the effective bounds are equal, the join looks up one timestamp
directly. For a wider range, each input keeps a sorted list of distinct
buffered timestamps per key in memory, even when records spill to disk.
Watermarks release expired buckets and drop the list when the last bucket
expires. After a restart, the join rebuilds each list on first use.

Use `sideOutputLeftLateData()` and `sideOutputRightLateData()` to route
late records from each input to typed `OutputTag`s. Read them from the joined
stream with `getSideOutput(tag)`. Each record keeps its original timestamp.
Records behind the current watermark are late. Records at the watermark can
still match records in the remaining buffers.

## Join by window

Use a window join to match records that share a key and fall in the
same time window. In the interval join example, replace the join
and sink with this code to match purchases and updates in
one-minute windows. Keep the final `env.execute()` call.

```ts
import { type DataStream, TumblingEventTimeWindows } from 'flink-typescript';

type Purchase = { id: string; customerId: string; occurredAt: number };
type Update = { customerId: string; segment: string; occurredAt: number };
declare const purchases: DataStream<Purchase>;
declare const updates: DataStream<Update>;

const matches = purchases.join(updates)
  .where((purchase) => purchase.customerId)
  .equalTo((update) => update.customerId)
  .window(TumblingEventTimeWindows.of(60_000))
  .apply(() => ({
    join(purchase, update) {
      return { purchaseId: purchase.id, segment: update.segment };
    },
  }));

matches.forEach((match) => console.log(match.purchaseId, match.segment));
```

`join().apply()` emits one value per matching pair. Use `flatApply()`
to emit multiple values per pair. Use `coGroup().apply()` to get the
values on both sides as iterables, for example to count matching and
unmatched records per window. Both APIs support tumbling, sliding, and
fixed-gap session windows in event time and processing time. For event
time, assign timestamps and watermarks to both inputs first. Results
use the window's maximum timestamp.

When both bounded inputs finish, processing-time joins and co-groups wait
for their open windows to close. They emit the results before the final
watermark and checkpoint. For example, a session with a 10-second gap
closes 10 seconds after its last record. You can cancel the job during
this wait. When checkpointing is enabled, set
[`checkpointTimeoutMs`](checkpoints.md#limit-checkpoint-duration) to cover
the remaining window time plus the time to save the checkpoint.
