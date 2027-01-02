# Flink TypeScript - Stateful stream processing with windows and checkpoints

Use an Apache Flink-style DataStream API in Node.js to track state by key and group events into time windows. Run a job in one process or across workers and resume it from a checkpoint.

Node.js 22.15+ · [`flink-typescript` on npm](https://www.npmjs.com/package/flink-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Recover a running total](#recover-a-running-total) · [Features](https://github.com/Lakehouse-Typescript/flink-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="quickstart"></a>

## Quick start

Install the package in your application directory.

```sh
npm install flink-typescript
```

Save this as `purchases.mjs`. Each purchase updates the running total for that customer.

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

Run `node purchases.mjs` to see the totals in the order the purchases arrive.

```text
a 12
b 20
a 46
```

Customer `a` spends 12, views a page and later spends 34. The job counts both purchases for a total of 46.

## Recover a running total

Follow the [stateful stream example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/flink-streams.md) to save a checkpoint between purchases. After restoring it, compare each customer’s final total with an uninterrupted run.

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/checkpoint-publication.mjs). After recovery, the output still contains a single `orders-1.json` file.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `StreamExecutionEnvironment`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { StreamExecutionEnvironment } from 'flink-typescript'; console.log(StreamExecutionEnvironment.name)")
```

## Guides

[Group purchases by event time](docs/windows.md#total-purchases-by-event-time) · [Save checkpoints](docs/checkpoints.md) · [Connect Kafka](docs/kafka.md) · [Write Iceberg tables](docs/iceberg.md) · [More examples and development](https://github.com/Lakehouse-Typescript/flink-typescript/blob/main/docs/recipes.md)
