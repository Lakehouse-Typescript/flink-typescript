# Kafka connector

Read Kafka topics with checkpointed offsets or write stream records with
KafkaJS. The KafkaJS dependency stays optional; install it in the application
that runs the job. As in the [quickstart](../README.md#quickstart), build the
checkout first, then from your application's directory install the checkout
and KafkaJS 2:

```sh
npm install /path/to/flink-typescript kafkajs@2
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

The Kafka source always runs as one source reader: its parallelism is fixed
at 1, and calling `setParallelism()` with any other value on the source stream
throws. One KafkaJS consumer reads every assigned partition. Set
`partitionsConsumedConcurrently` to let that consumer process several
partitions concurrently, and give downstream operators their own parallelism
to spread the work. In a [worker group](workers.md#run-a-local-worker-group),
the reader runs on one worker and exchanges carry its records to the others.

Source state records the next offset for each topic partition. The source uses
bounded buffering, controlled with `maxBufferedRecords`.

### Where reading starts

KafkaJS decides the start position of each partition the consumer has no
explicit position for:

- If the consumer group already has a committed offset for the partition,
  KafkaJS resumes from that committed offset. `fromBeginning` is ignored for
  that partition.
- Only when the group has no valid committed offset does `fromBeginning`
  apply: `true` starts at the earliest retained offset, and `false` (the
  KafkaJS default) starts at the latest offset.

On a fresh start, reuse of an existing `groupId` therefore resumes from the
group's committed offsets. On recovery, the source seeks every partition that
has a saved position in the checkpoint to that position, so committed offsets
do not matter for those partitions. Partitions without a saved position follow
the rules above, with `fromBeginning` forced to `true`: they resume from the
group's committed offset when one exists, and otherwise read from the earliest
retained offset.

These rules decide only where a partition starts. Once the source has read
from a partition, it keeps its own position there: after a rebalance or a
consumer restart, it seeks the partition back to its next unread record
([details](#rebalances-and-consumer-crashes)).

### Offset commits

When a checkpoint completes, the source commits the offsets captured by that
checkpoint to the consumer group in the background. The checkpoint does not
wait for the broker. Commits run one at a time in checkpoint order; if several
checkpoints complete while a commit is in flight, only the newest one is
committed next. Closing the source waits for the in-flight commit.

Commits only report progress to Kafka, for example for consumer lag
monitoring. Recovery reads offsets from checkpoint state, so a failed commit
never fails the checkpoint or the job. The source counts commits in the
`commitsSucceeded` and `commitsFailed` metrics, and passes each failure to
`onCommitError(error, { checkpointId, offsets })`.

Without `onCommitError`, or when it throws, the source logs only the first
failure after a successful commit with `console.warn`, because an unreachable
broker fails the commit of every checkpoint. When a commit succeeds again, it
logs how many commits failed in between with `console.info`. Pass
`onCommitError`, or alert on `commitsFailed`, to see every failure.

### Rebalances and consumer crashes

Each time the consumer joins its group again, for example after a rebalance,
KafkaJS forgets the positions it has read to and starts each partition from
the group's committed offset. The source commits offsets only when a
checkpoint completes, so that offset trails the records already read. Before
the first commit there is none, and KafkaJS applies `fromBeginning`: with
`false` it would skip to the latest offset, past records the source has not
read yet. The source listens for the `consumer.group_join` event, and seeks
each partition it has fetched from to the offset after the last record it
read. A partition whose first batch arrived but whose records were not read
yet seeks back to the start of that batch.

KafkaJS `consumer.run()` resolves once the consumer has joined its group.
KafkaJS reports a later failure, such as a fetch that fails with
`TOPIC_AUTHORIZATION_FAILED`, only through the `consumer.crash` event. The
source listens for both events from before `run()` until the source closes:

- If KafkaJS will not restart the consumer (`restart: false`), the source
  fails with the crash error after the records already read, and the job
  fails or restarts according to its restart strategy.
- If KafkaJS restarts the consumer, the source keeps running. The restarted
  consumer rejoins its group, and the source seeks each partition as after a
  rebalance.

A consumer client other than KafkaJS reports crashes and rejoins by
implementing the optional `on(eventName, listener)` method of
`KafkaConsumerClient` for `'consumer.crash'` and `'consumer.group_join'`. It
returns a function that removes the listener. Without `on`, the source cannot
observe crashes that `run()` does not report, or seek after a rebalance.

## Write to a topic

The sink creates one KafkaJS producer per writer, batches messages by topic,
and flushes buffered messages before acknowledging a checkpoint barrier.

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

orders.sinkTo(orderSink);
```

The connector provides at-least-once delivery. If execution resumes from an
earlier completed checkpoint, Kafka records accepted after that checkpoint are
replayed. Downstream applications can use idempotent writes to make repeated
records produce one visible update.
