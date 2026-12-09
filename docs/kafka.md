# Kafka connector

Read Kafka topics with checkpointed offsets or write stream records with
KafkaJS. The KafkaJS dependency stays optional; install it in the application
that runs the job.

```sh
npm install flink-typescript kafkajs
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

Source state records the next offset for each topic partition. When a
checkpoint completes, the source commits the offsets captured by that
checkpoint to Kafka. On recovery, records before the saved offsets are skipped
after the consumer seeks each assigned partition to its saved position. The
source uses bounded buffering, controlled with `maxBufferedRecords`. During
recovery, the source uses KafkaJS's `fromBeginning` reset policy for partitions
without saved positions, so newly assigned partitions join the restored job. Set
`partitionsConsumedConcurrently` to configure KafkaJS partition read
concurrency within this single source reader.

## Write to a topic

The sink creates one KafkaJS producer per writer, batches messages by topic,
and flushes buffered messages before acknowledging a checkpoint barrier.

```ts
import { Kafka } from 'kafkajs';
import { kafkaSink } from 'flink-typescript';

const kafka = new Kafka({ brokers: ['localhost:9092'] });

const orderSink = kafkaSink({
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
