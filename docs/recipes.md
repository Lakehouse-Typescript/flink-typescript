# Flink streaming examples and connectors

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

- [Run a keyed pipeline](#run-a-keyed-pipeline)
- [Guides](#guides)
- [Choose an import](#choose-an-import)
- [Recover after a partial Kafka acknowledgement](#recover-after-a-partial-kafka-acknowledgement)
- [Diagnose a checkpoint](#diagnose-a-checkpoint)
- [Development](#development)

## Run a keyed pipeline

The [purchase totals example](../README.md#quickstart) groups purchases by customer.

To resume a job after a process restart, enable checkpointing with
`FileCheckpointStorage`. The [checkpoint guide](checkpoints.md#keep-checkpoints-in-files)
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

Next, [total purchases in one-minute windows](windows.md#total-purchases-by-event-time)
or [write them to an Iceberg table](iceberg.md#write-and-read-a-local-table).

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
| Read input, transform records, and write results | [Build a stream](streams.md) |
| Group events by time or count and handle late data | [Windows and watermarks](windows.md) |
| Keep running totals, state, and timers | [State and process functions](state.md) |
| Join inputs or share rules across subtasks | [Combine streams](joins.md) |
| Resume a job or restore state after a graph change | [Checkpoints and savepoints](checkpoints.md) |
| Write a checkpointable source, split source, or two-phase commit sink | [Write sources and sinks](extending.md) |
| Read or write an Iceberg table | [Iceberg connector](iceberg.md) |
| Write stream records to Elasticsearch | [Elasticsearch bulk sink](elasticsearch.md) |
| Read or write Kafka records | [Kafka connector](kafka.md) |
| Detect a sequence of events | [Complex event processing](cep.md) |
| Project, filter, and aggregate rows with tables or SQL | [Table API and SQL](table-api.md) |
| Set parallelism and run worker processes | [Parallelism and workers](workers.md) |
| See record counts, throughput, and watermarks | [Metrics](metrics.md) |
| Secure worker connections, checkpoint files, and SQL queries | [Security model](security.md) |
| Find public types and methods | [API reference](api-reference.md) |
| Choose a runtime, worker layout, and connector | [Execution and compatibility](compatibility.md) |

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

See the [roadmap](../ROADMAP.md) for the implementation checklist.

### Restore spilled state

Check global and window state separately after restoring a checkpoint. The
spill fixtures also exercise cancellation during recovery and verify that
validation yields to other work.

```sh
npm run build
node --test test/spill-recovery.test.mjs
```
