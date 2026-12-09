# Parallelism and workers

Set parallelism to give a stage more than one subtask. Run those
subtasks in one process, across local child processes, or on separate
hosts.

On this page

- [Set operator parallelism](#set-operator-parallelism)
- [Route records between subtasks](#route-records-between-subtasks)
- [Run one writer per sink subtask](#run-one-writer-per-sink-subtask)
- [Run a local worker group](#run-a-local-worker-group)
- [Connect workers on separate hosts](#connect-workers-on-separate-hosts)

| Where to run | API |
| --- | --- |
| In the current process | `env.execute()` |
| In one child process | `submitJobModule()` |
| Across local child processes | `submitWorkerGroup()` |
| Across hosts | `startRemoteWorkerGroup()` and `runRemoteWorkerModule()` |

## Set operator parallelism

A subtask is one instance of a source reader, operator, or sink
writer. Set how many instances to run with `setParallelism(n)`.
The default is one. In the same process, subtasks can overlap
asynchronous work. Queues between subtasks apply backpressure when
they fill. The exchanges coordinate watermarks and checkpoint barriers
before passing them downstream.

- **Sources.** Set parallelism on repeatable collections, `fromSequence()`,
  split sources, or [Iceberg table scans](iceberg.md#choose-a-source).
- **Transformations.** Set it after map, flat map, filter, timestamp
  assignment, watermark generation, or a rich transform. Use rich
  function factories for independent per-subtask state.
- **Keyed operations.** Set it on the keyed stream before `reduce()`
  or `process()`. For window reductions, set it on the window before
  calling `reduce()`. All records for a key reach the same subtask.

Keyed operators hash keys into key groups. Each subtask owns a set of
groups, so records with the same key stay together. A savepoint can
move those groups to a different number of subtasks. The group count
stays fixed and comes from max parallelism. Call
`setMaxParallelism(n)` on the resulting keyed operator to set it
explicitly. Both settings appear in the execution plan.

## Route records between subtasks

Configure an outgoing edge before registering the next operator or sink.

| API | Where each record goes |
| --- | --- |
| `rebalance()` | Round-robin across all downstream subtasks. |
| `rescale()` | Round-robin across only the downstream subset assigned to the upstream subtask. |
| `shuffle()` | To a randomly selected downstream subtask. |
| `forward()` | To the matching subtask when both stages have equal parallelism. |
| `global()` | To downstream subtask 0. |
| `partitionCustom(partitioner, keySelector)` | To the zero-based downstream index returned by `partitioner(key, parallelism)`. |
| `broadcast()` | To every downstream subtask. [Broadcast state](joins.md#broadcast-rules) |

## Run one writer per sink subtask

Pass a `StreamSinkFactory` to `sinkTo()` to create a writer for
each subtask. Call `setParallelism()` on the returned sink handle.
This example sends four records to two writers. Each writer prints
its zero-based `subtaskIndex` with the records it receives.

```js
import { StreamExecutionEnvironment } from 'flink-typescript';

const env = new StreamExecutionEnvironment();

env.fromElements('a', 'b', 'c', 'd').rebalance().sinkTo({
  name: 'Print by writer',
  createWriter({ subtaskIndex }) {
    return {
      async write(records, context) {
        let count = 0;
        for await (const { value } of records) {
          context.signal.throwIfAborted();
          console.log(subtaskIndex, value);
          count += 1;
        }
        return count;
      },
    };
  },
}).setParallelism(2);

await env.execute('parallel-writers');
```

Checkpoint-aware writers align commits under one sink acknowledgment.
Implement `rescaleState(oldParallelism, newParallelism, states, context)`
on the factory when its saved writer state must move to new subtasks.

## Run a local worker group

Use Node.js and the built checkout from the [quickstart](../README.md#quickstart).
Save this as `orders-job.mjs`. Each worker calls the exported
factory to build the same graph. The scheduler places the subtasks
across the two workers.

```js
import { StreamExecutionEnvironment } from 'flink-typescript';

export function createStreamExecutionEnvironment() {
  const env = new StreamExecutionEnvironment();
  env.fromElements('a', 'b', 'c', 'd')
    .setParallelism(2)
    .rebalance()
    .sinkTo({
      createWriter: () => ({
        async write(records) {
          let count = 0;
          for await (const _record of records) count += 1;
          return count;
        },
      }),
    })
    .setParallelism(2);
  return env;
}
```

Save this as `run-orders.mjs` next to the job module. The runner
starts two workers with one slot each, so each worker runs one
source reader and one sink writer.

```js
import { submitWorkerGroup } from 'flink-typescript/worker';

const job = submitWorkerGroup(
  new URL('./orders-job.mjs', import.meta.url),
  [{ id: 'worker-a', slots: 1 }, { id: 'worker-b', slots: 1 }],
  'orders',
);

const { workers } = await job.completion;
for (const { workerId, result } of workers) {
  console.log(workerId, result.sinks[0].value);
}
```

Run `node run-orders.mjs`. The writer on each worker handles two
records.

```text
worker-a 2
worker-b 2
```

`submitJobModule()` and `submitWorkerGroup()` both return handles
with `completion`, `cancel()`, and `triggerSavepoint(path)` for a
checkpointed job.

Each operator's parallelism is the total across all workers. To preview
placement, call
`scheduleExecutionPlan(env.executionPlan(), workerSlots)` from
`flink-typescript/worker`. Forward edges prefer matching slots.
Otherwise the scheduler uses the least-loaded slots with stable
tie-breaking.

The environment factory may accept a `WorkerRuntimeContext` with worker
identity, exchange and checkpoint clients, and the worker-slot schedule
when available. Operator, source, and sink contexts also expose
`workerRuntime`. Collection sources and Iceberg table scans distribute
readers across worker slots. Exchanges apply backpressure across
processes, and keyed and broadcast inputs can cross worker boundaries.
[Group checkpoint setup](checkpoints.md#checkpoint-a-worker-group)

## Connect workers on separate hosts

Start the relay with `startRemoteWorkerGroup()`, then start one
worker process per ID with the same job module on each host. The
relay schedules the graph and coordinates data exchanges, checkpoints,
savepoints, and watermark alignment. Use TLS when binding outside
loopback.

```ts
import { readFileSync } from 'node:fs';
import { startRemoteWorkerGroup } from 'flink-typescript/worker';

const group = await startRemoteWorkerGroup(
  [{ id: 'worker-a', slots: 2 }, { id: 'worker-b', slots: 2 }],
  {
    jobName: 'orders',
    host: '0.0.0.0',
    advertiseHost: 'coordinator.example.net',
    tls: {
      key: readFileSync('./coordinator-key.pem'),
      cert: readFileSync('./coordinator-cert.pem'),
    },
  },
);
```

The relay's `group.endpoint` contains its address and registration
token. Pass it as JSON through your deployment's secret configuration
and supply each worker's configured ID. The relay limits simultaneous
connections awaiting registration to `max(16, 2 × worker count)` by default;
set `maxUnauthenticatedConnections` to choose another positive limit. After starting the worker
processes, await `group.completion` on the coordinator.

```ts
import { readFileSync } from 'node:fs';
import {
  runRemoteWorkerModule,
  type RemoteWorkerEndpoint,
} from 'flink-typescript/worker';

const endpoint = JSON.parse(process.env.WORKER_ENDPOINT!) as RemoteWorkerEndpoint;

await runRemoteWorkerModule(new URL('./orders-job.mjs', import.meta.url), {
  endpoint,
  workerId: process.env.WORKER_ID!,
  tls: { ca: readFileSync('./coordinator-ca.pem') },
});
```
