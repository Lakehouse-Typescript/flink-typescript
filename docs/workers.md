# Parallelism and workers

Set parallelism to give a stage more than one subtask. Run those
subtasks in one process, across local child processes, or on separate
hosts.

On this page

- [Set operator parallelism](#set-operator-parallelism)
- [Route records between subtasks](#route-records-between-subtasks)
- [Run one writer per sink subtask](#run-one-writer-per-sink-subtask)
- [Run a local worker group](#run-a-local-worker-group)
- [Scheduling limits](#scheduling-limits)
- [Connect workers on separate hosts](#connect-workers-on-separate-hosts)
- [Authenticate each worker](#authenticate-each-worker)
- [Share checkpoint storage between hosts](#share-checkpoint-storage-between-hosts)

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

Install `flink-typescript` in an application directory as shown in the
[quickstart](../README.md#quickstart). Save this as `orders-job.mjs`. Each worker calls the exported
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
with `completion`, `cancel()`, `close()`, and `triggerSavepoint(path)`
for a checkpointed job.

Each operator's parallelism is the total across all workers. To preview
placement, call
`scheduleExecutionPlan(env.executionPlan(), workerSlots)` from
`flink-typescript/worker`. Forward edges prefer matching slots.
Otherwise the scheduler uses the least-loaded slots with stable
tie-breaking.

The environment factory may accept a `WorkerRuntimeContext` with worker
identity, exchange and checkpoint clients, and the worker-slot schedule
when available. Operator, source, and sink contexts also expose
`workerRuntime`. Collection sources, `fromSequence()`, split sources,
and Iceberg table scans distribute readers across worker slots. Exchanges
apply backpressure across processes, and keyed and broadcast inputs can
cross worker boundaries. A keyed operator may have fewer subtasks than
the group has workers: a worker that runs none of them still sends its
records to the workers that do.
[Group checkpoint setup](checkpoints.md#checkpoint-a-worker-group)

A source that cannot split runs as one reader, on the worker that the
scheduler gives its single subtask, and exchanges carry its records to
the other workers. Such sources are `fromSource()` with a function or
a `CheckpointableStreamSource`, `fromAsyncIterable()`, and
`kafkaSource()`. Their parallelism stays 1. To read in parallel across
workers, use `fromCollection()`, `fromSequence()`, or a
`SplitStreamSource`, whose readers each run in their own slot.

## Scheduling limits

A worker group has as many slots as its workers' `slots` add up to.
The scheduler gives each subtask of one operator or sink its own slot,
and lets subtasks of different operators and sinks share a slot. So
each operator and each sink must fit the group on its own: its
parallelism cannot exceed the group's slot count. The parallelisms of
all operators together may exceed it.

A local or remote group checks this when every worker has sent the
plan it built, before any subtask runs. If an operator or sink has
more subtasks than the group has slots, the group fails with a
`RangeError` that names it, `Operator <name> has parallelism <n>, but
the worker topology has <slots> slots`, or `Sink <name> ...` for a
sink. `scheduleExecutionPlan()` throws the same error, so you can check
a plan before you start workers. This plan has a source, a map with
four subtasks, and a sink.

```js
import { StreamExecutionEnvironment } from 'flink-typescript';
import { scheduleExecutionPlan } from 'flink-typescript/worker';

const env = new StreamExecutionEnvironment();
env.fromElements(1, 2, 3)
  .map((value) => value * 2)
  .setParallelism(4)
  .forEach((value) => console.log(value));
const plan = env.executionPlan();

const { tasks } = scheduleExecutionPlan(plan, [
  { id: 'worker-a', slots: 2 },
  { id: 'worker-b', slots: 2 },
]);
console.log(`${tasks.length} subtasks share 4 slots`);

try {
  scheduleExecutionPlan(plan, [
    { id: 'worker-a', slots: 2 },
    { id: 'worker-b', slots: 1 },
  ]);
} catch (error) {
  console.log(error instanceof RangeError ? error.message : error);
}
```

Four slots hold all six subtasks, but three slots cannot hold the four
map subtasks.

```text
6 subtasks share 4 slots
Operator Map has parallelism 4, but the worker topology has 3 slots
```

## Handle worker failures

A worker group runs as one job. Configure the same
`setRestartStrategy({ maxAttempts: 3, delayMs: 1000 })` on every worker.
When a worker fails, the group stops its other workers and restarts from
the latest checkpoint. Before the first checkpoint, sources start again from
the beginning. Cancelling a group ends its execution.

Local groups relaunch their worker processes. Remote workers reconnect to
the relay after stopping their jobs. If a remote process has exited or
lost its connection, its process supervisor must launch it again with the
same worker ID and endpoint. The relay waits for every worker to register
within `registrationTimeoutMs`.

Use replayable sources and idempotent sink commits. A disconnected remote
process can outlive its connection, so external systems should fence
writes from an older attempt. Configure persistent checkpoint storage on
worker 0 to recover after the supervisor itself stops.
During a running group, the supervisor keeps its latest recovery copy in
its temporary directory and removes it when the group closes. Provide enough
temporary disk space for the recovery copy and its replacement.
With `streamSpillStates` enabled, workers also spool transferred spill state
in parts until the checkpoint completes or aborts. The supervisor keeps its
recovery parts on disk and sends them to the leader on restart. Provide temporary
disk space on each worker and the supervisor for these parts. Workers retain
recovery parts until they close so callbacks can access restored state on demand.
Remote groups transfer oversized checkpoint messages in bounded frames, up to
1 GiB per serialized message. The receiving process uses a temporary file
during transfer.

The default strategy reports failures through `completion`. A configured
strategy reports the failure after its final attempt.

A worker's error reaches `completion` with what can cross between
processes: its `name`, `message`, and `stack`, its `cause` chain, and
its own enumerable properties, such as `code`, that can be
structured-cloned. Properties that cannot, such as functions, are left
out. The class does not cross, so the error arrives as an `Error`;
check its `name` or `code` rather than `instanceof`. When a remote
worker's error does not fit a message frame, the worker sends it again
without its cause and properties, and then without its stack.

A failure also crosses exchanges in the same form: a subtask on another
worker that reads from a failed operator throws a copy of the
operator's error. That worker, and the operator's own worker, may then
fail with the copy or with an error of their own that wraps it, and
either may report first. The group reports the error where the failure
began, the first one that an exchange carried between workers.

`await cancel(reason)` asks every worker to stop and waits for the local
processes to exit. A worker that has not
stopped within `cancelTimeoutMs` receives SIGTERM, and SIGKILL after a
further `killTimeoutMs`. `completion` then rejects with the reason and
says that the group did not stop in time. `close(reason)` skips the
grace period and kills the worker processes at once. Worker processes
are also killed when the submitting process exits. A separate watchdog
stops a local worker whose parent disappears, including when the job blocks
its event loop. Its deadline is the sum of the cancel and kill timeouts.

Local groups send heartbeats every 5 seconds and fail a silent worker after
30 seconds. Set `heartbeatIntervalMs` and `heartbeatTimeoutMs` in the
`submitWorkerGroup()` options to adjust these limits.

Request/reply calls between workers, such as sink commits and source
split requests, fail after `requestTimeoutMs`. Calls that wait for
other workers to make progress, such as exchange acknowledgements
under backpressure and checkpoint barriers, are not timed out. They
still end: a call fails with an error when the worker that owes the
reply finishes first, and stops when its own job is cancelled or fails.

```js
const job = submitWorkerGroup(moduleUrl, workers, 'orders', {
  cancelTimeoutMs: 10_000,
  killTimeoutMs: 5_000,
  requestTimeoutMs: 300_000,
});
```

| Option | Default | Applies to |
| --- | --- | --- |
| `cancelTimeoutMs` | 10 s | local jobs and groups, remote relays |
| `killTimeoutMs` | 5 s | local jobs and groups |
| `requestTimeoutMs` | 5 min | local jobs and groups, remote workers |
| `registrationTimeoutMs` | 60 s | remote relays |
| `heartbeatIntervalMs` | 5 s | remote relays and workers |
| `heartbeatTimeoutMs` | 30 s, or twice `heartbeatIntervalMs` if longer | remote relays and workers |
| `connectTimeoutMs` | 30 s | remote workers |
| `maxFrameBytes` | 64 MiB | remote relays |

## Connect workers on separate hosts

Start the relay with `startRemoteWorkerGroup()`, then start one
worker process per ID with the same job module on each host. The
relay schedules the graph and coordinates data exchanges, checkpoints,
savepoints, and watermark alignment. The relay requires `tls` when its
bind host or `advertiseHost` is outside loopback.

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
and supply each worker's configured ID. After starting the worker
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

`runRemoteWorkerModule()` refuses a plaintext connection to a relay
outside loopback. On a network that already authenticates and encrypts
traffic, set `allowInsecure: true` to connect without TLS.

`maxFrameBytes` limits each frame between the relay and a worker to 64 MiB
by default. Exchanges split record batches to fit, and a single record must
fit in one frame. Checkpoint barriers, recovery snapshots, and checkpoint
requests can span multiple frames, up to 1 GiB per serialized message.
The receiver spools these transfers to its temporary directory and verifies
their checksum before decoding. State is still materialized when a message
is decoded. Raise `maxFrameBytes` to send larger individual records.

A worker tries again when the relay refuses or resets its connection,
or closes it before assigning the worker, for example while the relay
is still starting. It waits between attempts, from 50 ms up to 2
seconds, until `connectTimeoutMs` has passed since the call started. A
relay that rejects the registration, for example for an unknown worker
ID or a wrong token, fails the call at once.

Until a connection registers a worker, it holds one of
`maxUnauthenticatedConnections` waiting slots, `max(16, 2 × worker
count)` by default. It takes the slot when the relay accepts it, before
its TLS handshake. Handshakes that do not finish within 10 seconds are
dropped; set `tls.handshakeTimeout` to change that bound. After the
handshake, a connection has 5 seconds to send its registration. The
relay does not turn new connections away when the slots are full:

- When one address already holds half of the slots, the relay closes
  that address's oldest waiting connection.
- When every slot is taken, it closes the oldest waiting connection
  from the address that holds the most.

Clients that connect and stay silent therefore cannot keep a worker
from registering, and clients at one address cannot push out workers
connecting from another. A worker whose connection is closed this way
tries again.

The relay fails the group when a worker has not registered within
`registrationTimeoutMs`, or when a connected worker sends nothing for
`heartbeatTimeoutMs`. Both sides send a heartbeat every
`heartbeatIntervalMs` and enable TCP keepalive. Workers take the
relay's heartbeat settings from `group.endpoint` unless you override
them. The relay cannot signal processes on other hosts: after
`cancelTimeoutMs` it fails the group and closes the worker
connections, and each `runRemoteWorkerModule()` call then rejects.

Relays and workers speak worker network protocol version 3. Until a
worker registers, both sides exchange only small JSON messages; the
relay decodes structured job data only from registered workers.
Upgrade relays and workers together: a relay rejects a worker on
another protocol version with an error that names both versions. An
older relay closes the connection without a reason, so a worker that
reaches one keeps trying until `connectTimeoutMs` and then fails with
an error that lists why a relay closes a connection that way, including
the protocol version the worker requires.

When a relay rejects a registration, for example for a wrong token or
a missed 5-second registration deadline, the worker's error gives the
relay's reason. A connection that the relay closes to make room gets
no reason; if workers then do not register in time, the group's error
says how many waiting connections the relay closed.

## Authenticate each worker

By default every worker registers with the shared token in
`group.endpoint`, so anyone who holds it can register as any worker ID.
To give each worker its own secret, pass `workerTokens`, a map from
worker ID to token. A listed worker registers only with its own token,
never with the shared one, so one worker's token cannot register
another. Workers that are not listed keep using the shared token; list
every worker so that the shared token registers none of them. Each
worker passes its own token as `token`, which overrides the token in
the endpoint.

To require TLS client certificates as well, set `requestCert` and
`rejectUnauthorized` in the relay's `tls` options, with a `ca` that
signs the workers' certificates:

```ts
import { readFileSync } from 'node:fs';
import { startRemoteWorkerGroup } from 'flink-typescript/worker';

const group = await startRemoteWorkerGroup(
  [{ id: 'worker-a', slots: 2 }, { id: 'worker-b', slots: 2 }],
  {
    jobName: 'orders',
    host: '0.0.0.0',
    advertiseHost: 'coordinator.example.net',
    workerTokens: {
      'worker-a': process.env.WORKER_A_TOKEN!,
      'worker-b': process.env.WORKER_B_TOKEN!,
    },
    tls: {
      key: readFileSync('./coordinator-key.pem'),
      cert: readFileSync('./coordinator-cert.pem'),
      ca: readFileSync('./worker-ca.pem'),
      requestCert: true,
      rejectUnauthorized: true,
    },
  },
);
```

Each worker then passes its own `token`, and its key and certificate
in `tls`:

```ts
import { readFileSync } from 'node:fs';
import {
  runRemoteWorkerModule,
  type RemoteWorkerEndpoint,
} from 'flink-typescript/worker';

const endpoint = JSON.parse(process.env.WORKER_ENDPOINT!) as RemoteWorkerEndpoint;

await runRemoteWorkerModule(new URL('./orders-job.mjs', import.meta.url), {
  endpoint,
  workerId: 'worker-a',
  token: process.env.WORKER_A_TOKEN!,
  tls: {
    ca: readFileSync('./coordinator-ca.pem'),
    key: readFileSync('./worker-a-key.pem'),
    cert: readFileSync('./worker-a-cert.pem'),
  },
});
```

The relay accepts any certificate that the `ca` signed and does not
match certificates to worker IDs; the tokens tie each connection to
one worker. A worker without a certificate fails its TLS handshake. A
worker whose certificate the relay does not accept sees the connection
close and tries again until `connectTimeoutMs`.
[What the relay and its workers trust](security.md)

## Share checkpoint storage between hosts

`FileCheckpointStorage` lets one process at a time save a job's
checkpoints, through a `<job>.checkpoint.save-lock` file next to them,
where `<job>` is the URL-encoded job name.
The lock records the process ID and the host name of the machine that
holds it. A save that finds the lock taken waits up to 60 seconds for
it. A lock left by a process on the same host that has exited is
removed right away.

On storage that several hosts mount, such as NFS, a process cannot see
whether a process on another host still runs, so it never removes a
lock written on another host. If a process stops in the middle of a
save, for example because its host fails, its lock stays until you
remove it or a process on that host takes it over. A save that times out names the process and host that hold
the lock: check that the process has stopped, then delete the lock
file. The same holds for the files in the `<job>.checkpoint.chunks`
directory: a save waits for another host's `.gc-lock`, and cleanup of
unused chunks is skipped while another host's `.writer-*.lock` marker
remains.

Give every host that shares the storage its own host name. A lock
written by an older version, which recorded no host name, is judged as
if it came from the same host.
