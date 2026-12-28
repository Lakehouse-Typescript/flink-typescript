# Flink TypeScript — Stateful stream processing for Node.js

Build Apache Flink-style pipelines with the DataStream API. Track state by key, group events into time windows and resume from checkpoints in one process or across workers.

Node.js 22.15+ · [`flink-typescript` on npm](https://www.npmjs.com/package/flink-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/flink-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="quickstart"></a>

## Quick start

Install the package in your application directory.

```sh
npm install flink-typescript
```

Save this as `purchases.mjs`. The job filters out page views and keeps a running total for each customer.

```js
import { StreamExecutionEnvironment } from 'flink-typescript';

const env = new StreamExecutionEnvironment();

const events = env.fromElements(
  { customerId: 'a', kind: 'purchase', amount: 12 },
  { customerId: 'a', kind: 'view', amount: 0 },
  { customerId: 'b', kind: 'purchase', amount: 20 },
  { customerId: 'a', kind: 'purchase', amount: 34 },
);

events
  .filterSync((event) => event.kind === 'purchase')
  .keyBySync((event) => event.customerId)
  .reduceSync((total, event) => ({
    ...event,
    amount: total.amount + event.amount,
  }))
  .forEach(({ customerId, amount }) => console.log(customerId, amount));

await env.execute('purchase-totals');
```

Run `node purchases.mjs`. Each purchase prints the updated total for its customer.

```text
a 12
b 20
a 46
```

## Guides

[Group purchases by event time](docs/windows.md#total-purchases-by-event-time) · [Save checkpoints](docs/checkpoints.md) · [Connect Kafka](docs/kafka.md) · [Write Iceberg tables](docs/iceberg.md) · [More examples and development](https://github.com/Lakehouse-Typescript/flink-typescript/blob/main/docs/recipes.md)
