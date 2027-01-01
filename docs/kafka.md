# Kafka connector

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

For a complete event-time pipeline, see [Kafka orders to Iceberg](kafka-to-iceberg.md).

Read Kafka topics with checkpointed offsets or write stream records with
KafkaJS. Install the published package and KafkaJS 2 in your application
directory:

```sh
npm install flink-typescript kafkajs@2
```

## Read a topic

Create a KafkaJS consumer inside the source factory so each job execution owns
its own consumer. The source emits Kafka record timestamps and snapshots the
next offset for every topic partition.

```ts
import { Kafka } from 'kafkajs';
import { StreamExecutionEnvironment, kafkaSource } from 'flink-typescript';

const kafka = new Kafka({ brokers: ['localhost:9092'] });
const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);

const orders = kafkaSource({
  createConsumer: () => kafka.consumer({ groupId: 'order-analytics' }),
  topics: ['orders'],
  fromBeginning: true,
  deserialize: ({ message }) => {
    if (message.value === null) throw new Error('Order record has no value');
    return JSON.parse(Buffer.from(message.value).toString('utf8'));
  },
});

env.fromSource(orders, 'Kafka Orders')
  .map((order) => ({ customerId: order.customerId, amount: order.amount }))
  .forEach(({ customerId, amount }) => console.log(customerId, amount));

await env.execute('order-analytics');
```

The `kafkaSource()` reader runs at parallelism 1. One KafkaJS consumer reads
every assigned partition. Set
`partitionsConsumedConcurrently` to let that consumer process several
partitions concurrently, and give downstream operators their own parallelism
to spread the work. In a [worker group](workers.md#run-a-local-worker-group),
the reader runs on one worker and exchanges carry its records to the others.

### Parallel readers

Use `kafkaParallelSource()` to run one KafkaJS consumer per source subtask.
Pass the supplied partition assigner to each consumer and use the same
exclusive group ID for all readers.

```ts
import { Kafka } from 'kafkajs';
import { StreamExecutionEnvironment, kafkaParallelSource } from 'flink-typescript';

const kafka = new Kafka({ brokers: ['localhost:9092'] });
const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
const orders = kafkaParallelSource({
  groupId: 'order-analytics-parallel',
  createAdmin: () => kafka.admin(),
  createConsumer: (_context, partitionAssigner) => kafka.consumer({
    groupId: 'order-analytics-parallel',
    partitionAssigners: [partitionAssigner],
  }),
  topics: ['orders'],
  fromBeginning: true,
  deserialize: ({ message }) => String(message.value),
});

env.fromSource(orders, 'Kafka Orders')
  .setParallelism(3)
  .uid('orders-source')
  .forEach(console.log);
await env.execute('parallel-orders');
```

Each topic starts at a subtask selected from its name, and its partitions
are assigned round-robin from there. Group rejoins retain this ownership.
Partitions for a subtask become available when that subtask joins. Restoring
a savepoint at a new parallelism redistributes the saved next offsets using
the new ownership. Keep the source UID stable across restores.

The admin client resolves starting offsets before readers open. This includes
partitions awaiting their first record, so their positions are saved in
checkpoints. The client needs permission to read topic offsets and the group's
committed offsets. Partitions created while the job runs start at the earliest
retained offset, whatever `fromBeginning` says. During a fresh start, the source retries temporary group coordinator
errors up to six times with increasing delays. Cancelling the job stops the
retry wait.

Source state records the next offset for each topic partition. The source uses
bounded buffering, controlled with `maxBufferedRecords`.

The broker integration test exercises savepoint restoration at a new
parallelism with committed offsets ahead of the savepoint. Run it against a
Kafka broker with permission to create and delete topics and consumer groups.

```sh
npm run build
KAFKA_BROKERS=localhost:9092 node --test test/kafka-broker.test.mjs
```

With a watermark strategy, Kafka partitions track event time independently.
Use `withIdleness()` to let quiet partitions leave the watermark minimum
until they receive another record. With watermark alignment enabled, the
source pauses and resumes individual Kafka partitions. Custom consumers can
provide `pause()` and `resume()` for alignment and report
`memberAssignment` in group-join events to register partitions before their
first records arrive.

### Where reading starts

For each partition, KafkaJS uses an explicit consumer position first.
Otherwise, it chooses the starting position as follows.

- If the consumer group already has a committed offset for the partition,
  KafkaJS resumes from that committed offset. It takes precedence over
  `fromBeginning`.
- For a new partition or an expired offset, KafkaJS uses `fromBeginning`.
  `true` starts at the earliest retained offset, and `false` (the
  KafkaJS default) starts at the latest offset.

On a fresh start, reuse of an existing `groupId` therefore resumes from the
group's committed offsets. On recovery, saved checkpoint positions take
priority for each partition. For a new partition, `kafkaSource()`
follows the rules above with `fromBeginning` set to `true`.
With `kafkaParallelSource()`, the earliest retained offset is the default for
partitions awaiting their first saved position.

These rules decide only where a partition starts. Once the source has read
from a partition, it keeps its own position there: after a rebalance or a
consumer restart, it seeks the partition back to its next unread record
([details](#rebalances-and-consumer-crashes)).

That position can stop existing, for example when the topic was deleted and
created again. The broker then rejects it, and KafkaJS reads from its own
default offset. The source logs the reset with `console.warn` and continues
from there. It needs a consumer with `on()` and batches with `fetchedOffset`,
which KafkaJS has, to tell a reset from records it has already read.

### Offset commits

When a checkpoint completes, the source commits the offsets captured by that
checkpoint to the consumer group in the background. Checkpoint
processing continues while the broker responds. Commits run in
checkpoint order, one at a time. If several
checkpoints complete while a commit is in flight, only the newest one is
committed next. Closing the source waits for the in-flight commit.

Commits only report progress to Kafka, for example for consumer lag
monitoring. Recovery reads offsets from checkpoint state, so the job and
checkpoint remain active through commit errors. The source counts
commits in the
`commitsSucceeded` and `commitsFailed` metrics, and passes each failure to
`onCommitError(error, { checkpointId, offsets })`.

By default, the source logs the first commit error after a successful commit
with `console.warn`. This keeps logs concise during a broker outage. The next
successful commit reports the number of intervening errors with `console.info`.
Set `onCommitError` or alert on `commitsFailed` to see every failure. If the
callback throws, the source uses the default logging behavior.

### Rebalances and consumer crashes

Each time the consumer joins its group again, for example after a rebalance,
KafkaJS forgets the positions it has read to and starts each partition from
the group's committed offset. The source commits offsets only when a
checkpoint completes, so that offset trails the records already read. Before
the first commit, KafkaJS applies `fromBeginning`. With `false` it would
advance to the latest offset, past unread records. The source listens for the `consumer.group_join` event, and seeks
each partition it has fetched from to the offset after the last record it
read. If the entire first batch is still unread, the partition seeks back
to the start of that batch.

KafkaJS `consumer.run()` resolves once the consumer has joined its group.
KafkaJS reports a later failure, such as a fetch that fails with
`TOPIC_AUTHORIZATION_FAILED`, only through the `consumer.crash` event. The
source listens for both events from before `run()` until the source closes:

- With `restart: false`, the source reports the crash error after delivering
  the records already read. The job's restart strategy determines whether
  the job stops or restarts.
- If KafkaJS restarts the consumer, the source keeps running. The restarted
  consumer rejoins its group, and the source seeks each partition as after a
  rebalance. Partitions that watermark alignment had paused are paused again.
- If a heartbeat fails while the source reads a batch, KafkaJS gets the error
  back, so it can retry, rejoin, or restart as for its own calls.

A consumer client other than KafkaJS reports crashes and rejoins by
implementing the optional `on(eventName, listener)` method of
`KafkaConsumerClient` for `'consumer.crash'` and `'consumer.group_join'`. It
returns a function that removes the listener. Implement `on` to observe
crashes beyond those reported by `run()` and to seek after a rebalance.
Clients that omit `on` rely on `run()` for crash reports, skip these
seeks and treat heartbeat errors other than a rebalance as source
failures.

## Write to a topic

Each writer owns one producer. A checkpoint waits for all outstanding writes.
The writer checks every KafkaJS receipt against its topic and partition. A
missing or failed receipt fails the write and the checkpoint so the job can
recover from its last completed checkpoint.

For batching, return a numeric `partition` from `serialize` for each message.
The writer groups consecutive explicitly routed messages by topic. With
automatic routing it sends one message at a time to verify the partition
chosen by the producer. KafkaJS producers use the default `"partitions"` mode. Custom producers that
resolve with `void` must set `acknowledgement: "request"` on the producer and
resolve only after the entire request succeeds. Rejecting the send fails
the checkpoint in both modes.

Given an `orders` stream of order objects, this example writes each
order as JSON keyed by its customer.

```ts
import { Kafka } from 'kafkajs';
import { type DataStream, kafkaSink } from 'flink-typescript';

type Order = { customerId: string; amount: number };
declare const orders: DataStream<Order>;

const kafka = new Kafka({ brokers: ['localhost:9092'] });

const orderSink = kafkaSink<Order>({
  createProducer: () => kafka.producer(),
  topic: 'orders-enriched',
  batchSize: 100,
  serialize: (order, timestamp) => ({
    key: order.customerId,
    value: JSON.stringify(order),
    ...(timestamp !== undefined && { timestamp: String(timestamp) }),
  }),
});

orders.sinkTo(orderSink, { deliveryGuarantee: 'at-least-once' });
```

Keys, values, and headers can be strings, `Buffer`s, or other `Uint8Array`s.
Use an empty string or omit the header to represent an absent value in
KafkaJS 2. The sink skips `undefined` header values. KafkaJS 2
requires a value other than `null` for each encoded header.

The connector provides at-least-once delivery. If execution resumes from an
earlier completed checkpoint, Kafka records accepted after that checkpoint are
replayed. Downstream applications can use idempotent writes to make repeated
records produce one visible update.
