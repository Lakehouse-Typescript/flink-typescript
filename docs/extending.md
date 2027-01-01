# Write sources and sinks

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

For custom data sources and destinations, build a connector alongside
the built-in [Iceberg](iceberg.md) and [Kafka](kafka.md) connectors. To
take part in [checkpoints](checkpoints.md), a source saves and restores
its read position, and a sink stages its output and commits it once a
checkpoint is stored.

On this page

- [Write a checkpointable source](#write-a-checkpointable-source)
- [Split work among parallel readers](#split-work-among-parallel-readers)
- [Write a two-phase commit sink](#write-a-two-phase-commit-sink)

| Goal | Implement |
| --- | --- |
| Read one input and resume it after a restart or restore | `CheckpointableStreamSource` |
| Divide input among parallel readers | `SplitStreamSource` |
| Publish output only for completed checkpoints | `StreamSink` with `prepareCheckpoint()` and `commitCheckpoint()` |

Run the TypeScript examples as `.mts` files on Node.js 22.18 or later,
or with `node --experimental-strip-types` on 22.15 to 22.17.

## Write a checkpointable source

A `CheckpointableStreamSource` opens its input for each execution
attempt and saves its position in checkpoints:

- `open(context)` returns the records to read, for example from an
  async generator.
- `snapshotState()` returns the position immediately after the last record
  the source emitted. The runtime calls it before each read of
  an asynchronous input, so advance the position before you yield a
  record. The value must be one that `structuredClone` can copy.
- `restoreState(state)` runs before `open()` in every attempt when
  checkpointing is enabled. It receives the saved position, or
  `undefined` on a fresh start.
- `supportsRestore` says whether the source can restore its position;
  leaving it out counts as `true`. A source that sets it to `false`
  fails a job that enables checkpointing when the job starts.

Optional `notifyCheckpointComplete()`, `notifyCheckpointAborted()`, and
`close()` hooks follow the checkpoints and the end of reading.
For per-split watermark alignment, emit records with a `splitId` from
`openWithCheckpoints()` and implement `pauseOrResumeSplits()` to control
those splits.

For sources that advance their position during a pending read, set
`checkpointMode: "read-boundary"`. The runtime saves the position before
starting each read. An optional `prepareCheckpoint()` hook can associate that
position with a checkpoint ID. Return `undefined` to defer the barrier until
the read finishes. Sources using `"request"` provide a position that is safe
to snapshot at any time, including during a pending read.

This source reads an append-only log from a saved offset. The first run
reads three entries and saves a savepoint. After two more entries
arrive, the restored job reads only those.

```ts
import {
  StreamExecutionEnvironment,
  type CheckpointableStreamSource,
} from 'flink-typescript';

const log = ['login', 'view', 'logout'];

function logSource(): CheckpointableStreamSource<string> {
  let offset = 0;
  return {
    supportsRestore: true,
    restoreState(state) {
      offset = (state as number | undefined) ?? 0;
    },
    async *open() {
      while (offset < log.length) {
        const entry = log[offset];
        offset += 1;
        yield entry;
      }
    },
    snapshotState: () => offset,
  };
}

function buildJob() {
  const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
  env.fromSource(logSource(), 'Log source')
    .uid('log-source')
    .forEach((entry) => console.log(entry));
  return env;
}

const jobName = 'log-reader';
const first = buildJob();
console.log('First run:');
await first.execute(jobName);
const path = await first.createSavepoint('./savepoints/log-reader', jobName);

log.push('login', 'purchase');
console.log('After restore:');
await buildJob().restoreFromSavepoint(path).execute(jobName);
```

The savepoint holds offset 3, so the restored job starts at the fourth
entry.

```text
First run:
login
view
logout
After restore:
login
purchase
```

The stable `uid()` lets the restored job match the saved state to its
source.
A restart under a [restart strategy](checkpoints.md#enable-checkpoints-and-retries)
restores the latest checkpoint the same way.

## Split work among parallel readers

A `SplitStreamSource` divides its input into splits, such as files or
ranges. An enumerator assigns the splits, and the runtime creates one
reader per source subtask. Set the number of readers with
`setParallelism()`. A reader's snapshot holds the splits it still
owns, at their current positions. The enumerator's snapshot holds what
it needs to go on, such as the splits awaiting assignment.
[Split source reference](streams.md#build-a-split-source)

This source reads three ranges of numbers with two readers. The
enumerator deals the ranges out in `start()` and then tells each reader
when all splits have been assigned. A reader waits for splits until then,
and yields a `split-finished` event after the last record of each one.

```ts
import {
  collectSink,
  StreamExecutionEnvironment,
  type SplitSourceReaderEvent,
  type SplitStreamSource,
} from 'flink-typescript';

// `next` is the first number of the range not read yet.
type RangeSplit = { id: string; next: number; end: number };
type Reading = { reader: number; value: number };

function rangeSource(
  ranges: readonly RangeSplit[],
): SplitStreamSource<Reading, RangeSplit, RangeSplit[]> {
  return {
    boundedness: 'bounded',
    createEnumerator(_context, restoredState) {
      // The enumerator saves the splits it has not assigned.
      const pending = [...(restoredState ?? ranges)];
      return {
        async start(context) {
          const readers = context.currentParallelism();
          for (const [index, split] of pending.splice(0).entries()) {
            await context.assignSplit(index % readers, split);
          }
          for (let reader = 0; reader < readers; reader += 1) {
            await context.signalNoMoreSplits(reader);
          }
        },
        addSplitsBack(splits) {
          pending.push(...splits);
        },
        snapshotState: () => [...pending],
      };
    },
    createReader(context) {
      const owned: RangeSplit[] = [];
      let noMoreSplits = false;
      let wake = () => {};
      return {
        restoreState(splits) {
          owned.push(...splits.map((split) => ({ ...split })));
        },
        addSplits(splits) {
          owned.push(...splits.map((split) => ({ ...split })));
          wake();
        },
        notifyNoMoreSplits() {
          noMoreSplits = true;
          wake();
        },
        // Positions cover exactly the records emitted so far.
        snapshotState: () => owned.map((split) => ({ ...split })),
        async *read(): AsyncGenerator<SplitSourceReaderEvent<Reading>> {
          while (true) {
            const split = owned[0];
            if (split && split.next < split.end) {
              const value = split.next;
              split.next += 1;
              yield {
                kind: 'record',
                value: { reader: context.subtaskIndex, value },
                splitId: split.id,
              };
            } else if (split) {
              owned.shift();
              yield { kind: 'split-finished', splitId: split.id };
            } else if (noMoreSplits) {
              return;
            } else {
              await new Promise<void>((resolve) => {
                wake = resolve;
              });
            }
          }
        },
      };
    },
  };
}

const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
const readings = env
  .fromSource(
    rangeSource([
      { id: 'first', next: 1, end: 4 },
      { id: 'second', next: 4, end: 7 },
      { id: 'third', next: 7, end: 10 },
    ]),
    'Ranges',
  )
  .setParallelism(2)
  .sinkTo(collectSink<Reading>());

const result = await env.execute('ranges');
const readingRecords = result.sinks.find(
  ({ id }) => id === readings.id,
)!.value as Array<{
  value: Reading;
}>;
for (const reader of [0, 1]) {
  const values = readingRecords
    .filter(({ value }) => value.reader === reader)
    .map(({ value }) => value.value)
    .sort((left, right) => left - right);
  console.log(`reader ${reader}:`, values.join(' '));
}
```

Reader 0 gets the first and third ranges, and reader 1 the second.

```text
reader 0: 1 2 3 7 8 9
reader 1: 4 5 6
```

On restore at the same parallelism, each reader's `restoreState()`
gets the splits of its last snapshot, and `createEnumerator()` gets the
enumerator's saved state. Splits assigned before the checkpoint and still
pending at the reader's snapshot return through `addSplitsBack()` before
`start()`.

A checkpoint can complete while `read()` waits for the next record. It then
stores the reader's last snapshot together with the splits added since. After
a source event, only the reader knows what changed, so the checkpoint waits
for the read to return. The enumerator stays in every checkpoint until the
last reader finishes.

For parallel readers that manage their own work, implement
`ParallelCheckpointableStreamSource`: its `createSubtaskSources()`
returns one `CheckpointableStreamSource` per subtask, which the runtime
restores, snapshots, and closes like any other.

## Write a two-phase commit sink

Read the full input in the sink’s `write()` method before returning its
result. This preserves every record and lets the job reach its final
checkpoint. The runtime reports early returns, including a `break`, as a
job failure.

A sink gets exactly-once output from checkpoints in two phases:

1. When a checkpoint barrier reaches the sink, the runtime calls
   `prepareCheckpoint(barrier)`. Stage what the sink has written since
   the last checkpoint, for example by closing a transaction, and return
   it. The checkpoint stores the returned committable, so it must be a
   value that `structuredClone` can copy.
2. After the runtime has stored the checkpoint with the committable, it
   calls `commitCheckpoint(barrier, committable)`. Publish the staged
   output there. The sink receives its next record only after the
   checkpoint completes.

Recovery calls `commitCheckpoint()` again, before `open()`, for a
checkpoint with a pending commit. Make commits idempotent, for
example by recording the last committed checkpoint ID with the data.
A sink with `commitCheckpoint()` keeps its saved state under its
`stateKey`, or its name when it has none, so that key must be unique in
the job; keep it stable across versions of the job.

In this example, the source emits two orders, waits until a checkpoint
completes, and emits two more. The table shows each order only after
the checkpoint that covers it commits.

```ts
import {
  StreamExecutionEnvironment,
  type CheckpointableStreamSource,
  type StreamSink,
} from 'flink-typescript';

// The external store: rows become visible when a transaction commits.
const table = { rows: [] as string[], lastCheckpoint: 0n };

function tableSink(): StreamSink<string, number> {
  let transaction: string[] = [];
  return {
    name: 'Table sink',
    open() {
      transaction = [];
    },
    async write(records) {
      let count = 0;
      for await (const { value } of records) {
        transaction.push(value);
        console.log(`write ${value}`);
        count += 1;
      }
      return count;
    },
    prepareCheckpoint() {
      const staged = transaction;
      transaction = [];
      if (staged.length > 0) {
        console.log(`stage ${staged.join(', ')}; table: [${table.rows.join(', ')}]`);
      }
      return staged;
    },
    commitCheckpoint(barrier, staged) {
      // A restore can commit the same checkpoint again.
      if (barrier.checkpointId <= table.lastCheckpoint) return;
      const rows = staged as string[];
      table.rows.push(...rows);
      table.lastCheckpoint = barrier.checkpointId;
      if (rows.length > 0) {
        console.log(`commit; table: [${table.rows.join(', ')}]`);
      }
    },
  };
}

// Emits a and b, waits for a checkpoint to complete, then emits c and d.
function orders(): CheckpointableStreamSource<string> {
  const items = ['a', 'b', 'c', 'd'];
  let position = 0;
  let checkpointCompleted = () => {};
  return {
    restoreState(state) {
      position = (state as number | undefined) ?? 0;
    },
    snapshotState: () => position,
    notifyCheckpointComplete() {
      checkpointCompleted();
    },
    async *open() {
      while (position < items.length) {
        if (position === 2) {
          await new Promise<void>((resolve) => {
            checkpointCompleted = resolve;
          });
        }
        const item = items[position];
        position += 1;
        yield item;
      }
    },
  };
}

const env = new StreamExecutionEnvironment().enableCheckpointing(100);
env.fromSource(orders(), 'Orders').sinkTo(tableSink());
await env.execute('orders-to-table');
```

The first checkpoint stages and commits `a` and `b`. The final
checkpoint, which a bounded job takes when its input ends, commits `c`
and `d`.

```text
write a
write b
stage a, b; table: []
commit; table: [a, b]
write c
write d
stage c, d; table: [a, b]
commit; table: [a, b, c, d]
```

The sink skips empty transactions in its output, because a checkpoint
can also complete before the first order arrives. To give each sink
subtask its own writer, pass a `StreamSinkFactory` to `sinkTo()`; a
checkpoint completes once every writer has prepared it.
The runtime may reopen the same sink on a retry. Clear any uncommitted
in-memory records in `open()` so replay starts with an empty buffer.
[One writer per sink subtask](workers.md#run-one-writer-per-sink-subtask)
