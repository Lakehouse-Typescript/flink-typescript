# Checkpoints and savepoints

Checkpoints save a job's progress for recovery. A savepoint is a
checkpoint you keep at a path you choose, so you can restore state
after changing the graph or the number of subtasks.

On this page

- [Enable checkpoints and retries](#enable-checkpoints-and-retries)
- [Limit checkpoint duration](#limit-checkpoint-duration)
- [Space out checkpoints](#space-out-checkpoints)
- [Keep checkpoints in files](#keep-checkpoints-in-files)
- [Restore from a savepoint](#restore-from-a-savepoint)
- [Checkpoint a worker group](#checkpoint-a-worker-group)

| Goal | API |
| --- | --- |
| Capture progress periodically | `env.enableCheckpointing(options)` |
| Retry a failed execution | `env.setRestartStrategy(options)` |
| Fail checkpoints that do not finish | `checkpointTimeoutMs` and `tolerableCheckpointFailures` options |
| Leave time for records between checkpoints | `minPauseBetweenCheckpointsMs` option |
| Save state from a completed job | `env.createSavepoint(path, jobName)` |
| Save state while a job runs | `env.submit(jobName)`, then `job.triggerSavepoint(path)` |
| Restore a job from a savepoint | `env.restoreFromSavepoint(path, options?)` |

## Try recovery across process exits

After building, run `node examples/checkpoint-publication.mjs` from the
repository root on a system with hard links and SIGKILL support.
The [example](../examples/checkpoint-publication.mjs) saves two orders in
a file checkpoint, exits once before publication and twice after publication,
then starts a fresh worker to acknowledge the pending commit.

The sink links a complete draft to a checkpoint-specific filename. A retry
checks the existing file against the staged contents. Each run uses its own
temporary directory and verifies a single published file. In shared storage,
scope the publication key to the job, sink, writer and checkpoint. Use the
store's atomic create-if-absent operation and retain receipts through recovery.

## Enable checkpoints and retries

Set the checkpoint interval in milliseconds. The default storage keeps
checkpoints in memory within the same environment. Use
`FileCheckpointStorage` to keep them across process restarts.

```js
import { FileCheckpointStorage, StreamExecutionEnvironment } from 'flink-typescript';

const env = new StreamExecutionEnvironment()
  .enableCheckpointing({
    intervalMs: 1_000,
    storage: new FileCheckpointStorage('./checkpoints'),
  })
  .setRestartStrategy({ maxAttempts: 3, delayMs: 1_000 });

env.fromElements(12, 34).forEach((value) => console.log(value));
await env.execute('purchases');
```

To resume in a new environment or process, use the same graph, checkpoint
directory, and job name. Repeating a completed job in the same environment
starts a fresh execution. The file store restores the newest checkpoint
([details](#keep-checkpoints-in-files)). `maxAttempts` counts
restarts after the first execution. Before reading resumes, the runtime
restores source and operator state and recovers pending sink commits.

A [worker group](workers.md) restarts together when a restart strategy is
configured. The group resumes from its latest saved checkpoint, including
any pending sink commits. Before the first checkpoint, it starts from the
beginning. The group supervisor retains a recovery copy while it is running.

A restart reads its sources again. Pass a factory to `fromAsyncIterable()`,
or an array or another repeatable iterable to `fromCollection()`. A
restart that would read a one-shot input again, such as a generator
object, fails with an error instead of finishing without records.

- Use a source that can replay input from a saved position. Collections,
  split sources, and Iceberg sources can save their progress. For custom
  input, implement `CheckpointableStreamSource` or the
  [split source API](streams.md#build-a-split-source).
  [Examples](extending.md)
- Store values that support structured cloning.
- Use transactional or idempotent sink commits for exactly-once output.
  A logging sink can print a record again if recovery replays it.

Sinks can declare a delivery capability with `deliveryGuarantee`. Request the
capability on `sinkTo()` to have the runtime check it before opening sources.
An exactly-once request also requires checkpointing. Put the declaration on a
sink factory when it creates parallel writers. The declaration is the sink's
contract for replay and commit behavior.

```js
stream.sinkTo(checkpointedSink, {
  deliveryGuarantee: 'exactly-once',
});
```

The [Iceberg checkpointed sink](iceberg.md#choose-a-sink) declares
exactly-once delivery. `executionPlan()` includes both the declared capability
and any requested guarantee for each sink.

### What a checkpoint captures

1. The runtime gives the checkpoint an ID. Each source reader marks a
   position it can resume from, even if the reader is idle.
2. A checkpoint barrier marks that position in each stream. Operators
   with multiple inputs wait for all barriers for that ID before
   capturing their state. Checkpoint-aware sinks stage their output.
3. The runtime stores the checkpoint, then the sinks commit their staged
   output. [How Iceberg publication works](iceberg.md#how-checkpointed-appends-publish)

For bounded jobs, the final watermark closes remaining event-time
windows. Pending async results also drain before the terminal
checkpoint, which captures the final output. That final watermark is not
restored: a job restored from the terminal checkpoint, or from a savepoint
of it, starts event time again, so its new records are not late.

Memory checkpoints copy fixed-size shared buffers and their views. Coordinate
concurrent writers while a copy is taken when the bytes must form a consistent
snapshot. For file checkpoints and savepoints, use ordinary `ArrayBuffer` values
or views backed by them. Growable shared buffers and shared WebAssembly memory
can be converted to ordinary buffers before storing them in managed state.

## Space out checkpoints

Heap-backed keyed state with many keys or large lists and maps is copied
in batches. Operators
can continue processing after the barrier while the copy finishes.
The runtime waits for the copy before sink preparation or transfer to
another worker. Small states and custom state stores are copied
synchronously. After a checkpoint
completes, the interval timer does not trigger the next one until
`minPauseBetweenCheckpointsMs` has passed. The default pause is as long
as the previous checkpoint took, which keeps checkpoints to about half
of the job's time at most, even when they take longer than the
interval. Set a pause to keep a fixed share of time for records, or 0 to
trigger on every interval as earlier releases did.

Keyed process, co-process, async, and process-window operators attach their
managed-state snapshots directly to the barrier. Process windows capture
global and per-window state in batches. Window accumulators, timers, and
pending records are copied at the barrier to preserve the checkpoint.

```js
env.enableCheckpointing({
  intervalMs: 1_000,
  minPauseBetweenCheckpointsMs: 5_000,
});
```

The pause applies only to the interval. The final checkpoint of a
bounded job and savepoints start without waiting.

## Limit checkpoint duration

A checkpoint that does not complete within `checkpointTimeoutMs` of its
trigger expires. The default is 600000 (10 minutes), as in Flink. A
checkpoint can stall when a barrier cannot pass a blocked operator, or
when a sink or the checkpoint storage stops responding.

`tolerableCheckpointFailures` sets how many checkpoints in a row may
expire before the job fails. The default is 0, as in Flink: the first
expired checkpoint fails the job, and the restart strategy restores the
latest completed checkpoint. A stalled pipeline rarely recovers on its
own, so a restart is the safe default.

A restart or cancellation first stops the running attempt, so operators
and sinks must return when the `signal` in their context aborts. Sources
get five seconds to close. If an operator or sink is still running six
seconds after the job fails or is cancelled, the job stops waiting for
it: the attempt fails with an error that names the operator or sink,
and the restart or cancellation goes ahead. The abandoned call keeps
running in the background. A sink's `close()` also gets six seconds.

```js
env.enableCheckpointing({
  intervalMs: 1_000,
  checkpointTimeoutMs: 60_000,
  tolerableCheckpointFailures: 2,
});
```

With a tolerance, an expired checkpoint is skipped and the next interval
triggers a new one. A completed checkpoint resets the count. If a sink has
already staged output for an expired checkpoint, the runtime carries that
output into the next completed checkpoint and commits it in checkpoint order.
Recovery replays pending commits, so sink commit methods must be idempotent.
A job with staged output or final state left over from an expired final
checkpoint takes one more checkpoint before it finishes.

Once an attempt fails, it starts no new checkpoint save and no sink
commit. A save it already started can still land, so the restart waits
for that save to settle before it loads the latest checkpoint; a slow
storage delays the restart, and cancelling the job stops the wait. The
restarted attempt continues the checkpoint IDs of the failed one, so a
checkpoint ID is never reused within one `execute()` call.

## Keep checkpoints in files

`FileCheckpointStorage` writes each state value once as a content-addressed
chunk and records a manifest for each checkpoint. Unchanged state values
reuse their chunks, so a checkpoint writes only the values that changed.
The store writes up to four chunks concurrently and syncs the chunk directory
before publishing the manifest.
The store keeps the manifests of the two newest checkpoints, and a copy of
the newest at `<job>.checkpoint`. Between saves it keeps only content
digests in memory, no state values.

Current manifests and savepoints include a SHA-256 integrity digest.
The reader also accepts older files that lack this digest. Use this release
to restore files written in the current format.

When a checkpoint commits sink output, the file store reuses the verified
encodings of unchanged state between the prepared and completed phases.
State changed by a sink commit is encoded in the completed phase.

For large state values, enable `segmentLargeStates` to reuse unchanged parts
of their serialized bytes across checkpoints. Small values still use one
chunk. For example

```js
import { FileCheckpointStorage } from 'flink-typescript';

const storage = new FileCheckpointStorage('./checkpoints', {
  segmentLargeStates: true,
});
```

Segmented files use checkpoint format 4. Readers from this release can load
both formats. Use the default setting when checkpoints also need to be read
by earlier releases. Operators still build full snapshots in memory and
serialize each value on the event loop.
Segmentation also scans each serialized value and can write several files
per value. It is most useful when large values change only in small regions.

For jobs using `FileSpillStateBackend`, enable `streamSpillStates` to write
managed state to checkpoint files in parts as the captured view is read.

```js
import { FileCheckpointStorage } from 'flink-typescript';

const storage = new FileCheckpointStorage('./checkpoints', {
  streamSpillStates: true,
});
```

This uses format 5, which this release can read alongside earlier formats.
The default format remains available for earlier readers. State is streamed
by key, so the largest individual key and snapshot metadata still need heap
space. Worker groups transfer spill-backed state in parts through temporary
files on each receiving worker. Sinks that inspect or commit checkpoint state
receive materialized snapshots. Groups configured to restart also transfer
spill-backed recovery copies in parts. The leader sends keyed state to followers
in parts. File-spill operators restore keyed values from those parts directly
into their local stores. Callbacks that access the full restored state can
materialize it in memory. Worker recovery parts remain available until the
worker closes. Local recovery pins checkpoint parts until the attempt ends, so
checkpoint cleanup can continue during the job. Savepoint requests load the
completed checkpoint before writing the savepoint. The two file options can be
enabled together.

When a job restores, the store reads only the newest checkpoint and checks
every chunk against its SHA-256 digest. If one copy of the newest checkpoint
is damaged, the store uses another copy of the same checkpoint. If every
copy is damaged, loading fails instead of restoring an older checkpoint:
sinks may already have committed the newer checkpoint's output, and sources
may have acknowledged its positions, so an older checkpoint would replay
output. Repair or remove the damaged files, or restore from a savepoint.

One process at a time saves a job's checkpoints, coordinated through a
`<job>.checkpoint.save-lock` file. A lock left by a process on the same
host that exited is removed, and so are temporary files that an interrupted
save left behind for more than 10 minutes. A lock from another host is never
removed automatically; see
[Share checkpoint storage between hosts](workers.md#share-checkpoint-storage-between-hosts).
On Windows, the store skips flushing directory entries, which the platform
does not support. Checkpoint files are trusted when they are loaded; see
[Protect the checkpoint directory](security.md#protect-checkpoint-and-state-files).

### Storage errors

When checkpoint storage fails to load or save, the job, or
`createSavepoint()`, fails with a `CheckpointStorageError`. It says which
checkpoint of which job the storage could not load or save:

- `jobName`: the job name.
- `operation`: `'load'` or `'save'`.
- `checkpointId`: the checkpoint being saved, or the checkpoint whose state
  was loaded again. It is `undefined` when a job or savepoint loads the
  newest checkpoint.
- `phase`: for a save, `'prepared'` when the save before the sink commits
  failed, and `'complete'` for the final save.
- `cause`: the error the storage threw.

A failed save fails the attempt, and the restart strategy restores the
latest completed checkpoint. Loading a damaged checkpoint file fails with
`InvalidCheckpointFileError` instead, which names the job and keeps the
underlying error, when there is one, as its `cause`.

```js
import {
  CheckpointStorageError,
  FileCheckpointStorage,
  StreamExecutionEnvironment,
} from 'flink-typescript';

const env = new StreamExecutionEnvironment().enableCheckpointing({
  intervalMs: 1_000,
  storage: new FileCheckpointStorage('./checkpoints'),
});
env.fromElements(12, 34).forEach((value) => console.log(value));

try {
  await env.execute('purchases');
} catch (error) {
  if (error instanceof CheckpointStorageError) {
    console.error(
      `Could not ${error.operation} checkpoint ${error.checkpointId} of ${error.jobName}`,
      error.cause,
    );
  }
  throw error;
}
```

## Restore from a savepoint

Before the first run, give stateful sources and operators stable IDs
with `uid()`. The runtime uses those IDs to match saved state to the
graph on restore. Generated IDs work for an unchanged graph. A sink
keeps its state under its `stateKey`, or under its name when it has
none, so renaming a sink without a `stateKey` loses its saved state.

This example runs a bounded job that totals purchases by customer and
saves it. It then restores the job with two reduce subtasks and one new
purchase. Install `flink-typescript` in an application directory as shown in
the [quickstart](../README.md#quickstart), save this as `savepoint.mjs` there,
and run `node savepoint.mjs`.

```js
import { StreamExecutionEnvironment } from 'flink-typescript';

function buildJob(parallelism, newPurchases) {
  const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
  const purchases = env.fromElements(
    { customerId: 'a', amount: 12 },
    { customerId: 'a', amount: 34 },
  ).uid('purchase-source');
  const later = env.fromCollection(newPurchases).uid('later-purchases');
  purchases.union(later)
    .keyBy((purchase) => purchase.customerId)
    .setParallelism(parallelism)
    .reduce((total, purchase) => ({
      ...purchase,
      amount: total.amount + purchase.amount,
    }))
    .uid('purchase-totals')
    .forEach(({ customerId, amount }) => console.log(customerId, amount));
  return env;
}

const jobName = 'purchase-totals';
const original = buildJob(1, []);
console.log('First run:');
await original.execute(jobName);

const path = await original.createSavepoint('./savepoints/purchases', jobName);
const restored = buildJob(2, [{ customerId: 'a', amount: 4 }])
  .restoreFromSavepoint(path);
console.log('After restore with two subtasks:');
await restored.execute(jobName);
```

The savepoint records that the first source consumed both purchases and
that customer `a` has a total of 46. The restored job does not read
those purchases again. It adds the new purchase to the restored total.

```text
First run:
a 12
a 46
After restore with two subtasks:
a 50
```

Use a fresh checkpoint directory for a restored job that uses
`FileCheckpointStorage`. Set `allowNonRestoredState: true` when you
intentionally drop state for removed operators. To carry forward
Iceberg commit progress, keep the sink's `jobId` and `sinkId`.

To save state while a job runs, call `env.submit(jobName)` and use the
handle's `triggerSavepoint(path)`. The request completes at the next
completed checkpoint. The handle also exposes `completion` and
`cancel()`.

Keyed state and timers redistribute by key when parallelism changes.
Repeatable collection sources preserve consumed records while
redistributing unread records. Split sources, parallel Iceberg scans,
and supported operator and sink state can also redistribute work.
[Parallelism and state](workers.md#set-operator-parallelism)

### Upgrade jobs that used negative zero as a key

Keyed operations treat `-0` and `0` as the same key. If an older checkpoint
contains separate negative-zero keys, restore reports them before opening
the job. To rebuild that state, replay the source into a job using a fresh
checkpoint directory. Coordinate the replay with downstream sinks so earlier
output is accounted for.

### Upgrade jobs that used sparse array keys

A single-hole array now has its own key, distinct from an empty array. When an
older checkpoint contains this key, restore identifies it before opening the
job. Replay into a fresh checkpoint directory to rebuild the keyed state, and
coordinate the replay with downstream sinks.

## Checkpoint a worker group

Set the same checkpoint interval in every worker environment. Worker 0
stores the merged checkpoint and shares restored state across the group
before execution resumes. Configure `FileCheckpointStorage` on worker 0
to keep that checkpoint across supervisor restarts. The group aligns
barriers across source readers and lets sink owners commit after storage
succeeds. Worker 0 also completes the final checkpoint for sinks on
every worker, so each worker waits for the whole group to finish before
it exits, whatever order the workers finish in. Use the group's
`triggerSavepoint(path)` for a savepoint while the group is running.
[Worker setup](workers.md#run-a-local-worker-group)
