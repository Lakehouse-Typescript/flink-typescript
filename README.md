# Flink TypeScript — Stateful stream processing

Build stateful streaming jobs in TypeScript with Apache Flink-style windows, keyed state, and checkpoints. Group events by key, aggregate them over time, and send results to a sink. Run the DataStream pipeline in one process or distribute it across workers.

Node.js 22.15+ · [`flink-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quickstart) · [Checkpoints](#diagnose-a-checkpoint) · [Features](https://github.com/Lakehouse-Typescript/flink-typescript/blob/main/FEATURES.md) · [Guides](#guides) · [Development](#development) · [License](#license)

Use the [Iceberg connector](docs/iceberg.md) to scan tables, follow new
appends, or publish rows at checkpoints.
Use the [Kafka connector](docs/kafka.md) to read topics with checkpointed
offsets or write records through KafkaJS.
Use [complex event processing](docs/cep.md) to detect keyed event sequences.
Use the [Table API and SQL bridge](docs/table-api.md) for typed row
projections, filters, and streaming aggregations over registered streams.

## Quickstart

Use Node.js 22.15 or later. Create an application directory and install the
published package:

```sh
mkdir flink-purchases
cd flink-purchases
npm init -y
npm install flink-typescript
```

Save this as `purchases.mjs` in the application directory. The job reads four
events and prints a new total for the customer each time a purchase arrives.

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

Run `node purchases.mjs`. Each purchase emits the running total for its key.
The view is filtered out before the keyed reduction. Customer `b` starts at
20 while `a` keeps its earlier 12, so the last purchase brings `a` to 46.

```text
a 12
b 20
a 46
```

To resume a job after a process restart, enable checkpointing with
`FileCheckpointStorage`. The [checkpoint guide](docs/checkpoints.md#keep-checkpoints-in-files)
shows the setup and restore flow.

`filterSync()`, `keyBySync()`, and `reduceSync()` use callbacks that return
values directly. Use the regular methods when a callback returns a promise;
they also accept callbacks that return values. `forEach()` registers the
output and `env.execute()` starts the job.

Filtering first keeps views out of keyed state. In this example, `reduceSync`
retains one running total per customer. For a stream with many new customer
IDs, use a time window when the business question only needs recent totals.

After recovery, `forEach()` can run again for events processed since the last
completed checkpoint. For external writes, use a stable event ID as an
idempotency key so repeated calls have the same effect.

Next, [total purchases in one-minute windows](docs/windows.md#total-purchases-by-event-time)
or [write them to an Iceberg table](docs/iceberg.md#write-and-read-a-local-table).

### Read an async row stream

Use a factory to open a fresh stream for each execution attempt. Save this
as `rows.mjs` and run `node rows.mjs`. It prints `7 paid`. You can replace
the generator with a database client that returns an async iterable.

```js
import { StreamExecutionEnvironment } from 'flink-typescript';

const env = new StreamExecutionEnvironment();
env.fromAsyncIterable(async function* ({ signal }) {
  signal.throwIfAborted();
  yield { id: 7, status: 'paid' };
}).forEach(({ id, status }) => console.log(id, status));
await env.execute('order-status');
```

For a DuckDB connection named `db`, use
`({ signal }) => db.stream('SELECT id, status FROM orders', [], { signal })`
as the factory. Keep the connection open until `execute` settles.

## Guides

| Task | Guide |
| --- | --- |
| Read input, transform records, and write results | [Build a stream](docs/streams.md) |
| Group events by time or count and handle late data | [Windows and watermarks](docs/windows.md) |
| Keep running totals, state, and timers | [State and process functions](docs/state.md) |
| Join inputs or share rules across subtasks | [Combine streams](docs/joins.md) |
| Resume a job or restore state after a graph change | [Checkpoints and savepoints](docs/checkpoints.md) |
| Write a checkpointable source, split source, or two-phase commit sink | [Write sources and sinks](docs/extending.md) |
| Read or write an Iceberg table | [Iceberg connector](docs/iceberg.md) |
| Write stream records to Elasticsearch | [Elasticsearch bulk sink](docs/elasticsearch.md) |
| Read or write Kafka records | [Kafka connector](docs/kafka.md) |
| Detect a sequence of events | [Complex event processing](docs/cep.md) |
| Project, filter, and aggregate rows with tables or SQL | [Table API and SQL](docs/table-api.md) |
| Set parallelism and run worker processes | [Parallelism and workers](docs/workers.md) |
| See record counts, throughput, and watermarks | [Metrics](docs/metrics.md) |
| Secure worker connections, checkpoint files, and SQL queries | [Security model](docs/security.md) |
| Find public types and methods | [API reference](docs/api-reference.md) |
| Choose a runtime, worker layout, and connector | [Execution and compatibility](docs/compatibility.md) |

## Choose an import

| Import | APIs |
| --- | --- |
| `flink-typescript` | DataStream, Table API, SQL, Kafka, sources, sinks, windows, state, and checkpoints |
| `flink-typescript/iceberg` | Iceberg table and REST catalog sources and sinks |
| `flink-typescript/worker` | Worker processes, scheduling, and remote execution |

The package supports Node.js 22.15+, where CI runs the full test suite.
TypeScript projects also need `@types/node` 22 or later, because the
declarations refer to Node.js types.
CI also runs a smoke test of the core runtime on Bun 1.4.5+ and Deno
2.9.6+. The worker walkthrough uses Node.js.

The guides' TypeScript examples run as `.mts` files on Node.js 22.18 or
later, which strips types. On 22.15 to 22.17, run them with
`node --experimental-strip-types`.

## Recover after a partial Kafka acknowledgement

Save this as `recovery.mts` and run `node --experimental-strip-types recovery.mts`. The source waits for a completed checkpoint after row 0. The custom producer then acknowledges only one of two partitions. The runtime restores the saved offset, replays rows 1 and 2 and receives both receipts on retry. The destination uses stable row IDs to absorb duplicates.

```ts
import assert from 'node:assert/strict';
import { StreamExecutionEnvironment, kafkaSink } from 'flink-typescript';

let release!: () => void;
const checkpoint = new Promise<void>(resolve => { release = resolve; });
const attempts: unknown[][] = [];
const delivered = new Set();
let offset = 0;
let partial = true;
const env = new StreamExecutionEnvironment()
  .enableCheckpointing(50)
  .setRestartStrategy({ maxAttempts: 1, delayMs: 1 });
env.fromSource<number>({
  restoreState(saved) { offset = typeof saved === "number" ? saved : 0; },
  snapshotState() { return offset; },
  notifyCheckpointComplete() { if (offset === 1) release(); },
  async *open() {
    if (offset === 0) yield offset++;
    await checkpoint;
    while (offset < 3) yield offset++;
  },
}, 'orders').sinkTo(kafkaSink<number>({
  topic: 'orders', batchSize: 2,
  serialize: id => ({ partition: id % 2, value: String(id) }),
  createProducer: () => ({
    connect() {}, disconnect() {},
    send({ topic, messages }) {
      attempts.push(messages.map(m => m.value));
      const accepted = partial && messages.length === 2 ? messages.slice(0, 1) : messages;
      if (messages.length === 2) partial = false;
      for (const message of accepted) delivered.add(message.value);
      return accepted.map(({ partition }) => {
        if (partition === undefined) throw new Error('Expected a partition');
        return { topicName: topic, partition };
      });
    },
  }),
}), { deliveryGuarantee: 'at-least-once' });
await env.execute('orders');
assert.deepEqual(attempts, [['0'], ['1', '2'], ['1', '2']]);
assert.equal(delivered.size, 3);
```

## Diagnose a checkpoint

Import `isCheckpointStorageError` from `flink-typescript` or
`flink-typescript/errors` to distinguish `"load"` from `"save"`. A match
exposes the job name, checkpoint ID, phase and original cause. For gaps in
Iceberg history, use `error.jobId` and `error.sinkId` on
`IncompleteIcebergSinkCheckpointHistoryError` to identify the affected
destination.

## Development

To run the package source, clone this repository, then install and build it
from the checkout:

```sh
npm ci
npm run build
```

- `npm test` builds the package and runs the Node.js test suite.
- `npm run typecheck` checks the TypeScript source and public API contracts.
- `npm run format` formats source, tests, type tests, and scripts with Biome.
- `npm run format:check` verifies formatting in CI.
- `npm run lint` lints the same files with Biome.
- `npm run check:docs` typechecks the examples in README.md and docs/
  against the build and runs those that show their output. Run
  `npm run build` first.
- CI checks Node.js 22.15, 24, and 26, and runs a stream smoke job on Bun
  1.4.5 and Deno 2.9.6.

See the [roadmap](ROADMAP.md) for the implementation checklist.

### Restore spilled state

Check global and window state separately after restoring a checkpoint. The
spill fixtures also exercise cancellation during recovery and verify that
validation yields to other work.

```sh
npm run build
node --test test/spill-recovery.test.mjs
```

## License

[Apache License 2.0](LICENSE)

[lh-pkg]: https://www.npmjs.com/package/flink-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
