# Differences from Flink and known limitations

flink-typescript follows Apache Flink's DataStream model: sources,
operators, and sinks; keyed state; event-time windows and watermarks;
checkpoint barriers and two-phase commit sinks; savepoints and rescaling.
This page lists where it differs from Flink and what it does not do yet,
so you can decide whether it fits a job before you build it.

On this page

- [Execution model](#execution-model)
- [Checkpoints and state](#checkpoints-and-state)
- [Worker groups](#worker-groups)
- [Connectors](#connectors)
- [API differences](#api-differences)
- [Runtimes](#runtimes)

## Execution model

- **One thread per process.** A process runs every subtask on one
  JavaScript event loop. Parallelism within a process overlaps asynchronous
  work, such as I/O in `asyncWait()` or a sink, but adds no CPU: a
  CPU-bound keyed job at parallelism 4 in one process runs slower than at
  parallelism 1, because records also cross exchanges. To use more cores,
  run a [worker group](workers.md), one process per worker.
- **Records flow through async iterators.** Operators pull records rather
  than having them pushed. Chains of stateless operators at parallelism 1
  are fused and read synchronously where they can, but each operator
  boundary that cannot be fused costs a promise per record.
- **Processing-time timers at the end of input.** When a bounded input
  ends, processing-time timers that have not fired are dropped. The final
  watermark fires every event-time timer. See
  [State and process functions](state.md).

## Checkpoints and state

- **Snapshots are synchronous full copies.** At each checkpoint an
  operator copies all of its state with `structuredClone` on the event
  loop. There are no incremental or asynchronous snapshots, and no RocksDB
  backend. Records wait while a large state is copied, so the interval
  timer leaves a pause after each checkpoint, by default as long as the
  checkpoint took; see
  [Space out checkpoints](checkpoints.md#space-out-checkpoints).
- **The spill backend still materializes state at checkpoints.**
  `FileSpillStateBackend` keeps state values on disk between checkpoints,
  but each checkpoint builds the operator's full state in memory. See
  [State and process functions](state.md).
- **Checkpoint state travels with the barriers.** Operator snapshots are
  attached to the barrier that triggered them and collected by the sinks,
  rather than uploaded to shared storage by each task.

## Worker groups

- **No restart inside a group.** When any worker fails, the whole group
  fails and the other workers are cancelled. Resubmit the group from a
  checkpoint or savepoint. See
  [Parallelism and workers](workers.md).
- **Sources that cannot split run on one worker.** Function sources,
  `fromAsyncIterable()`, and `kafkaSource()` read on the worker that runs
  subtask 0, and exchanges carry their records to the other workers.
- **Keyed records can cross workers twice.** A keyed operator in a group
  receives records through a forward exchange and then the keyed exchange.

## Connectors

- **Kafka:** the sink delivers at least once; it does not use Kafka
  transactions. The source runs as one reader at parallelism 1. The tests
  run the connector against fakes of the KafkaJS client, not a broker.
- **Iceberg:** see the [Iceberg connector](iceberg.md) for the supported
  catalog and the commit protocol.

## API differences

- **Milliseconds, not `Duration` or `Time`.** Intervals, window sizes,
  and timeouts are numbers of milliseconds, named with an `Ms` suffix in
  option objects.
- **Keyed windows have their own methods.** A keyed stream declares
  windows with `windowTumbling(ms)`, `windowSliding(size, slide)`,
  `windowSession(gap)`, their processing-time variants, and
  `countWindow(size)`.
  Window joins and co-groups take an assigner, as in Flink:
  `.window(TumblingEventTimeWindows.of(ms))`.
- **`KeyedStream` is not a `DataStream`.** It offers the keyed operators,
  windows, and aggregations. A function that takes a `DataStream` does not
  accept a `KeyedStream`, and `connect()` takes streams before `keyBy()`.
- **Timestamps and watermarks take two arguments.**
  `assignTimestampsAndWatermarks(timestamp, strategy)` takes the timestamp
  function separately from the watermark strategy.
- **Parallelism is set per operator.** There is no environment-wide default
  parallelism. `KeyedStream.setParallelism()` returns a new keyed stream
  instead of changing the one it is called on, so use the stream it
  returns.
- **Shared functions need factories above parallelism 1.** Pass a factory
  that creates a function per subtask for `process()`, rich functions, and
  `asyncWait()`; a single instance works only at parallelism 1.
- **SQL is a small subset.** `sqlQuery()` accepts one `SELECT` over a
  registered view, with column aliases and a `WHERE` clause. There are no
  joins, aggregates, `GROUP BY`, or windows in SQL. See
  [Table API and SQL](table-api.md).
- **Errors are the ones your code throws.** A failure in a user function
  reaches `execute()` or `completion` as that function's error, with no
  wrapper that names the job or operator.

## Runtimes

Node.js 22.15 and later run the full test suite in CI. Bun and Deno run a
smoke test of the core stream runtime only; worker groups, file
checkpoints, and connectors are not tested on them.
