# Iceberg connector

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

For a complete streaming example, see [Kafka orders to Iceberg](kafka-to-iceberg.md).

Read an Iceberg table once, follow new appends as snapshots arrive,
or write to a table from a stream. Use `iceberg-typescript` to open
the table or connect to a REST catalog. Use `flink-typescript/iceberg`
to add it to a job as a source or sink.

On this page

- [Write and read a local table](#write-and-read-a-local-table)
- [Choose a source](#choose-a-source)
- [Follow new appends](#follow-new-appends)
- [Follow row changes](#follow-row-changes)
- [Choose a sink](#choose-a-sink)
- [How checkpointed appends publish](#how-checkpointed-appends-publish)

## Write and read a local table

Install both packages in an application directory as shown in the
[quickstart](../README.md#quickstart):

```sh
mkdir flink-iceberg-example
cd flink-iceberg-example
npm init -y
npm install flink-typescript iceberg-typescript
```

Save this as `iceberg-purchases.mjs` in the example project. One job
writes two purchases to a temporary table. A second job reads them
back after the write job's final checkpoint publishes them.

```js
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { StreamExecutionEnvironment } from 'flink-typescript';
import {
  icebergCheckpointedAppendSink,
  icebergTableSource,
} from 'flink-typescript/iceberg';

const directory = await mkdtemp(join(tmpdir(), 'flink-purchases-'));

try {
  const table = await LocalTable.create(directory, defineSchema([
    required('customer_id', 'string'),
    required('amount', 'int'),
  ]));

  const write = new StreamExecutionEnvironment().enableCheckpointing(1_000);
  write.fromElements(
    { customer_id: 'a', amount: 12 },
    { customer_id: 'b', amount: 34 },
  ).sinkTo(icebergCheckpointedAppendSink(table, {
    jobId: 'purchases',
    sinkId: 'purchase-table',
  }), { deliveryGuarantee: 'exactly-once' });
  await write.execute('purchases');

  const read = new StreamExecutionEnvironment();
  read.fromSource(icebergTableSource(await table.refresh()))
    .forEach((row) => console.log(row));
  await read.execute('read-purchases');
} finally {
  await rm(directory, { recursive: true, force: true });
}
```

Run `node iceberg-purchases.mjs`. It prints the row for each
purchase, with its customer and amount.

```text
{ customer_id: 'a', amount: 12 }
{ customer_id: 'b', amount: 34 }
```

`table.refresh()` opens the latest published table metadata for the
read job. To keep the write job's recovery state across process
restarts, use [file checkpoint storage](checkpoints.md#enable-checkpoints-and-retries).

## Choose a source

| To read | Table handle | REST catalog |
| --- | --- | --- |
| A bounded scan of table rows | `icebergTableSource(table, options?)` | `restIcebergSource(catalog, identifier, options?)` |
| Rows appended within a snapshot range | `icebergTableAppendSource(table, options?)` | `restIcebergAppendSource(catalog, identifier, options?)` |
| Row changes within a snapshot range | `icebergTableChangelogSource(table, options?)` | `restIcebergChangelogSource(catalog, identifier, options?)` |
| Row changes as snapshots arrive | `icebergTableContinuousChangelogSource(table, options?)` | `restIcebergContinuousChangelogSource(catalog, identifier, options?)` |
| Appended rows as snapshots arrive | `icebergTableContinuousAppendSource(table, options?)` | `restIcebergContinuousAppendSource(catalog, identifier, options?)` |

For a fixed snapshot range, pass `fromSnapshotExclusive` to start
after a snapshot and `toSnapshot` to include the last snapshot.
Changelog records carry the row, change type, snapshot ID, and change
ordinal. Source scans receive the job's cancellation signal.

To divide a local table scan among readers, set `setParallelism()` on
the source. Each reader handles one task group at a time by default.
Given an open `table` and an execution environment `env`, this example
uses four readers and allows each to scan two groups concurrently.

```ts
const rows = env.fromSource(
  icebergTableSource(table, { taskGroupConcurrency: 2 }),
).setParallelism(4);
```

The scan pins a snapshot and emits rows as groups make progress.
A scan of the table or of a branch uses the table's current schema, also
when that schema is newer than the snapshot. A scan of a chosen snapshot,
time, or tag uses the schema of that snapshot.
`limit` caps the combined row count across readers. A checkpoint
records the snapshot ID and completed groups so recovery can
redistribute the remaining work.

Readers in one process share the `limit` budget. When the readers run
on more than one worker, every start of the scan divides the budget as
evenly as possible among those workers, and each worker stops at its
share. A fresh start divides all of `limit`. Recovery first subtracts
the rows that every reader already emitted and divides the rest. Each
worker keeps its share. As a result, a scan can return fewer rows than
`limit` even when the table holds more. For example, with
`limit: 10` on two workers, a worker whose task groups hold 3 rows
emits 3, and the other emits at most 5.

When the readers run on more than one [worker](workers.md), each
worker plans task groups with its own table handle, and every worker
must plan the same snapshot. Pass the `snapshotId` scan option for a
fresh start, for example a snapshot ID the job submitter resolves once
and hands to every worker. The source checks for this ID at startup
and raises an error if it is absent, keeping readers on a consistent
snapshot. Recovery uses the checkpointed snapshot ID automatically.

### Checkpoints during a bounded scan

With checkpointing enabled, `icebergTableSource` plans task groups
and reads them the same way at every parallelism, including the
default parallelism of 1, when the table provides
`iterateTaskGroups()`. Each reader can stop for a checkpoint only
after it finishes a task group, or a wave of `taskGroupConcurrency`
groups. A checkpoint triggered while a reader is inside a group
completes when that group ends. The first checkpoint also waits for
task group planning. Recovery skips the groups that the checkpoint
records as completed and reads the others again.

The other bounded sources save their position at the end of the scan.
These are `restIcebergSource`, the append and changelog
sources for a table handle or a REST catalog, `icebergSource`,
`icebergScanSource`, and `icebergTableSource` for a table that omits
`iterateTaskGroups()`. Checkpoints triggered during the scan wait for
the scan to finish.

Each such checkpoint expires after `checkpointTimeoutMs`, which
defaults to 10 minutes. With the default `tolerableCheckpointFailures`
of 0, the first expiry fails the job. A retry starts the scan from the
beginning and needs time to reach that first checkpoint. For these
sources, set `checkpointTimeoutMs` above the longest expected scan time,
or set
`tolerableCheckpointFailures` to cover every checkpoint that can
expire during the scan. To checkpoint a REST catalog table during
the scan, open a table handle with `catalog.openTable(identifier)`
and read it with `icebergTableSource`.

## Follow new appends

A continuous append source polls a branch for new snapshots. Choose
where the job begins the first time it runs.

| `startingStrategy` | First position |
| --- | --- |
| `'latest'` (default) | Include the current branch head. |
| `'latest-exclusive'` | Start after the current branch head. |
| `'earliest'` | Start from the oldest snapshot available on the branch. |
| `{ snapshotId, inclusive }` | Start after the given snapshot by default. Set `inclusive: true` to include it. |

The defaults are branch `main`, a one-second poll interval, and up to
10 snapshots per poll. Change them with `branch`, `pollIntervalMs`,
and `maxSnapshotsPerPoll`. Use `scanOptions` to select columns or
pass other scan options. On recovery the source resumes after the last
completed snapshot range saved in the checkpoint.

Given an open `LocalTable` named `table`, this job prints rows from
future appends until you press Ctrl+C. The adapter passes the job's
cancellation signal through to `LocalTable.refresh({ signal })`.
Iceberg TypeScript 0.4.0 and later support cancellation during refresh.

```ts
import type { LocalTable } from 'iceberg-typescript/table';
import { StreamExecutionEnvironment } from 'flink-typescript';
import { icebergTableContinuousAppendSource } from 'flink-typescript/iceberg';

declare const table: LocalTable;
const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
const stop = new AbortController();
env.fromSource(icebergTableContinuousAppendSource(table, {
  branch: 'main',
  startingStrategy: 'latest-exclusive',
  pollIntervalMs: 1_000,
})).forEach((row) => console.log(row));

const cancel = () => stop.abort();
process.once('SIGINT', cancel);
try {
  await env.execute('live-purchases', { signal: stop.signal });
} catch (error) {
  if (error !== stop.signal.reason) throw error;
} finally {
  process.off('SIGINT', cancel);
}
```

## Follow row changes

Use a continuous changelog source with a table that provides `scanChanges()`.
The same [starting strategies and polling settings](#follow-new-appends)
apply. This example follows future changes to a table with identifier fields.

```ts
import type { LocalTable } from 'iceberg-typescript/table';
import { StreamExecutionEnvironment } from 'flink-typescript';
import { icebergTableContinuousChangelogSource } from 'flink-typescript/iceberg';

declare const table: LocalTable;
const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
const changes = icebergTableContinuousChangelogSource(table, {
  startingStrategy: 'latest-exclusive',
  maxSnapshotsPerPoll: 1,
  scanOptions: { computeUpdates: true },
});
env.fromSource(changes).forEach(({ type, row, snapshotId }) => {
  console.log(snapshotId, type, row);
});
await env.execute('order-changes');
```

`computeUpdates` pairs matching changes as `UPDATE_BEFORE` and `UPDATE_AFTER`.
Other changes arrive as `INSERT` and `DELETE`. The source manages scan bounds,
cancellation and complete snapshot ranges. Use `maxSnapshotsPerPoll` to choose
how many snapshots each scan reads. Keep each change snapshot and its parent
available until the next checkpoint completes. Recovery replays an interrupted
range from the last completed checkpoint. Give append and changelog jobs
separate checkpoint locations.

## Choose a sink

| To write | Table handle | REST catalog |
| --- | --- | --- |
| A bounded append with checkpointing disabled | `icebergAppendSink(table, writeOptions?)` | `restIcebergAppendSink(catalog, identifier, writeOptions?)` |
| Appends coordinated with job checkpoints | `icebergCheckpointedAppendSink(table, options)` | `restIcebergCheckpointedAppendSink(catalog, identifier, options)` |

Give each checkpointed sink a stable `jobId` and `sinkId`. Reuse
both IDs and the branch on recovery. The default branch is `main`.

- Set `checkpointEveryRecords` to cap the rows held in memory for a
  checkpoint batch. Larger batches spill to a temporary directory and
  are removed after staging.
- Checkpointed sinks copy each row as plain data when it arrives, using
  Node's `v8` serializer (the structured clone algorithm), whether the
  batch stays in memory or spills. The writer receives a snapshot of
  the row at arrival. Class instances become plain objects with their
  own enumerable properties. Use structured-cloneable values. The sink
  reports functions and symbols with a `TypeError` on arrival.
- Set `temporaryDirectory` to choose the spill location. It defaults to
  the operating system's temporary directory.
- Set `writerParallelism` to stage a checkpoint batch with more than
  one Iceberg writer. Rows are assigned to writers by a hash of their
  content, so each writer can write to any partition.
  The table's partition spec still decides each row's partition. The
  writers commit to one table and can conflict with each other, so each
  writer retries once per other writer on top of the configured
  `retries`.
- Set the table property `write.target-file-size-bytes` to target a
  file size. Pass `maxRowsPerFile` in `writeOptions` to cap rows per file.
- Pass `partitionWriter: { mode: 'bounded', maxOpenFiles: 16 }` in
  `writeOptions` to cap open partition files. Use `mode: 'clustered'`
  for input already ordered by partition.

## How checkpointed appends publish

1. At a checkpoint barrier, the sink stages an unpublished Iceberg
   snapshot for each writer's batch. It uses a write-audit-publish (WAP)
   ID tied to the row count and batch hash.
2. The runtime saves the source positions, operator state, and staged
   WAP IDs in the checkpoint.
3. The sink publishes the staged appends to the selected branch in
   one table or REST transaction. The published metadata records the
   checkpoint ID and cumulative row count, so a retry can verify or
   finish publication. Recovery also reads WAP IDs from earlier formats.

Keep the staged snapshots and their branch ancestry through recovery
so the sink can verify published work. When intentionally starting a
new sink identity on a table with expired ancestry, set
`allowFreshStartWithIncompleteHistory: true` to mark a fresh start.

A fresh sink can also recover its first checkpoint, or retry its
publication, even after earlier ancestry expires. A staged snapshot can only
be published on top of the snapshot it was staged on, so the sink
looks for its WAP IDs in the branch ancestry back to that snapshot.
If it finds every writer published, it verifies them and keeps the
checkpoint; if it finds none, it publishes the staged appends. This
needs the staged snapshots, and the branch snapshots they were staged
on, to stay in the table until the first checkpoint completes. If
they expire first, recovery stops with
`IncompleteIcebergSinkCheckpointHistoryError` to prevent duplicate
publication.

## Check process recovery

The local Iceberg recovery check stops a writer before and after publication,
then verifies every ID after a separate process resumes from the checkpoint.
Build first and set the row count to scale the workload.

```sh
npm run build
FLINK_ICEBERG_RECOVERY_ROWS=100000 \
  node --test test/iceberg-process-recovery.test.mjs
```

The default is 12 rows per scenario, and the check supports up to 2,000,000.
