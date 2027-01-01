# Kafka orders to Iceberg

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

This example reads JSON orders from Kafka, totals amounts per customer in
one-minute event-time windows, and publishes the results to a local Iceberg
table. Checkpoints retain the source offsets, window state, and pending sink
commits across restarts.

Install the packages in an application directory and create an `orders` topic
on your Kafka broker.

```sh
npm install flink-typescript iceberg-typescript kafkajs@2
```

Save this as `orders.ts` and run it with a TypeScript runner such as `npx tsx
orders.ts`. Each Kafka message should contain a JSON object with `customerId`,
an integer `amount`, and `occurredAt` in Unix milliseconds.

```ts
import { existsSync } from 'node:fs';
import { Kafka } from 'kafkajs';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import {
  FileCheckpointStorage, StreamExecutionEnvironment, WatermarkStrategy, kafkaSource,
} from 'flink-typescript';
import { icebergCheckpointedAppendSink } from 'flink-typescript/iceberg';

type Order = { customerId: string; amount: number; occurredAt: number };
type Total = { customer_id: string; window_end: bigint; amount: number };

const location = './orders-iceberg';
const table = existsSync(`${location}/metadata`)
  ? await LocalTable.open(location)
  : await LocalTable.create(location, defineSchema([
      required('customer_id', 'string'),
      required('window_end', 'long'),
      required('amount', 'int'),
    ]));

const kafka = new Kafka({ brokers: ['localhost:9092'] });
const orders = kafkaSource<Order>({
  createConsumer: () => kafka.consumer({ groupId: 'order-totals' }),
  topics: ['orders'],
  fromBeginning: true,
  deserialize: ({ message }) => {
    if (message.value === null) throw new Error('Order has no value');
    const order: Order = JSON.parse(Buffer.from(message.value).toString('utf8'));
    if (typeof order.customerId !== 'string' || !Number.isSafeInteger(order.amount) ||
      !Number.isSafeInteger(order.occurredAt)) throw new Error('Invalid order');
    return order;
  },
});

const env = new StreamExecutionEnvironment().enableCheckpointing({
  intervalMs: 1_000,
  storage: new FileCheckpointStorage('./order-checkpoints'),
});
env.fromSource(orders, 'Orders').uid('orders-source')
  .assignTimestampsAndWatermarks(
    (order) => order.occurredAt,
    WatermarkStrategy.forBoundedOutOfOrderness<Order>(5_000),
  )
  .keyBy((order) => order.customerId)
  .windowTumbling(60_000)
  .process<Total>({
    process(customerId, context, orders, output) {
      let amount = 0;
      for (const order of orders) amount += order.amount;
      output.collect({ customer_id: customerId, window_end: BigInt(context.window().end), amount });
    },
  })
  .sinkTo(icebergCheckpointedAppendSink(table, {
    jobId: 'order-totals', sinkId: 'totals-table',
  }));

const stop = new AbortController();
const cancel = () => stop.abort();
process.once('SIGINT', cancel);
try {
  await env.execute('order-totals', { signal: stop.signal });
} catch (error) {
  if (error !== stop.signal.reason) throw error;
} finally {
  process.off('SIGINT', cancel);
}
```

Windows close as later event timestamps advance the watermark. Send a record
with a timestamp beyond the end of a window plus the five-second delay to
publish that window's total. Keep the job name, source UID, sink IDs, checkpoint
directory, and table location stable when resuming. See the
[Kafka guide](kafka.md) and [Iceberg guide](iceberg.md) for connector options.
