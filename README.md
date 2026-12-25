# flink-typescript

Node.js 22.15+ · [npm][lh-pkg] · [Ecosystem][lh-hub]

Build and run streaming jobs in TypeScript with an API inspired by Apache
Flink's DataStream model. Group events by key, summarize them over time
windows, and send the results to a sink. Start in one process and use
worker processes when you need to distribute the job.

[Quick start](#quickstart) · [Guides](#guides) · [Development](#development) · [License](#license)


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

Run `node purchases.mjs`. Customer `a`'s second purchase raises their total
from 12 to 46.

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

After recovery, `forEach()` can run again for events processed since the last
completed checkpoint. For external writes, use a stable event ID as an
idempotency key so repeated calls have the same effect.

Next, [total purchases in one-minute windows](docs/windows.md#total-purchases-by-event-time)
or [write them to an Iceberg table](docs/iceberg.md#write-and-read-a-local-table).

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
| See how it differs from Flink and what it does not do yet | [Differences and limitations](docs/limitations.md) |

See [CHANGELOG.md](CHANGELOG.md) for version-by-version updates.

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

## License

[Apache License 2.0](LICENSE)

[lh-pkg]: https://www.npmjs.com/package/flink-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
