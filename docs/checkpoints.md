# Checkpoints and savepoints

Checkpoints save a job's progress for recovery. A savepoint is a
checkpoint you keep at a path you choose, so you can restore state
after changing the graph or the number of subtasks.

On this page

- [Enable checkpoints and retries](#enable-checkpoints-and-retries)
- [Restore from a savepoint](#restore-from-a-savepoint)
- [Checkpoint a worker group](#checkpoint-a-worker-group)

| Goal | API |
| --- | --- |
| Capture progress periodically | `env.enableCheckpointing(options)` |
| Retry a failed execution | `env.setRestartStrategy(options)` |
| Save state from a completed job | `env.createSavepoint(path, jobName)` |
| Save state while a job runs | `env.submit(jobName)`, then `job.triggerSavepoint(path)` |
| Restore a job from a savepoint | `env.restoreFromSavepoint(path, options?)` |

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

To resume in a new process, use the same graph, checkpoint directory,
and job name. The file store can fall back to an earlier valid
checkpoint. `maxAttempts` counts restarts after the first execution.
Before reading resumes, the runtime restores source and operator state
and recovers pending sink commits.

Restart strategies apply to jobs that run in one process. A
[worker group](workers.md) doesn't restart yet: when it fails, it reports
the original error. If you set a restart strategy, the error says that
restart strategies are not supported in worker groups yet.

A restart reads its sources again. Pass a factory to `fromAsyncIterable()`,
or an array or another repeatable iterable to `fromCollection()`. A
restart that would read a one-shot input again, such as a generator
object, fails with an error instead of finishing without records.

`FileCheckpointStorage` stores state values in content-addressed chunks and
records a full manifest for each checkpoint. Unchanged state values reuse
their existing chunks, while each retained checkpoint can be loaded directly.

- Use a source that can replay input from a saved position. Collections,
  split sources, and Iceberg sources can save their progress. For custom
  input, implement `CheckpointableStreamSource` or the
  [split source API](streams.md#build-a-split-source).
- Store values that support structured cloning.
- Use transactional or idempotent sink commits for exactly-once output.
  A logging sink can print a record again if recovery replays it.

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
checkpoint, which captures the final output.

## Restore from a savepoint

Before the first run, give stateful sources, operators, and sinks
stable IDs with `uid()`. The runtime uses those IDs to match saved
state to the graph on restore. Generated IDs work for an unchanged
graph.

This example runs a bounded job, saves it, then restores the
same source and keyed reduction with two subtasks. Save it as
`savepoint.mjs` in the built checkout and run `node savepoint.mjs`.

```js
import { StreamExecutionEnvironment } from 'flink-typescript';

function buildJob(parallelism) {
  const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
  env.fromElements(
    { customerId: 'a', amount: 12 },
    { customerId: 'a', amount: 34 },
  )
    .uid('purchase-source')
    .setParallelism(parallelism)
    .keyBy((purchase) => purchase.customerId)
    .setParallelism(parallelism)
    .reduce((total, purchase) => ({
      ...purchase,
      amount: total.amount + purchase.amount,
    }))
    .uid('purchase-totals')
    .forEach(() => {});
  return env;
}

const jobName = 'purchase-totals';
const original = buildJob(1);
const first = await original.execute(jobName);
console.log('First run:', first.sinks[0].value);

const path = await original.createSavepoint('./savepoints/purchases', jobName);
const restored = buildJob(2).restoreFromSavepoint(path);
const second = await restored.execute(jobName);
console.log('After restore:', second.sinks[0].value);
```

The savepoint records that both source records were consumed. On
restore, the completed input stays consumed.

```text
First run: 2
After restore: 0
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

## Checkpoint a worker group

Set the same checkpoint interval in every worker environment. Worker 0
stores the merged checkpoint and shares restored state across the group
before execution resumes. Configure `FileCheckpointStorage` on worker 0
to keep that checkpoint across process restarts. The group aligns
barriers across source readers and lets sink owners commit after storage
succeeds. Use the group's `triggerSavepoint(path)` for a savepoint while
the group is running. [Worker setup](workers.md#run-a-local-worker-group)
