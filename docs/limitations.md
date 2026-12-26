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
  run a [worker group](workers.md), one process per worker. Cross-process
  serialization and coordination add overhead, so benchmark keyed jobs with
  representative records before choosing a worker count.
- **Records flow through async iterators.** Operators pull records rather
  than having them pushed. Chains of stateless operators at parallelism 1
  are fused and read synchronously where they can, but each operator
  boundary that cannot be fused costs a promise per record.
- **Processing-time timers at the end of input.** Bounded jobs wait for
  open processing-time windows, including joins and co-groups, to close.
  User process functions run processing-time timers while their inputs
  are active. The final watermark fires every event-time timer. See
  [State and process functions](state.md).

## Checkpoints and state

- **Snapshots materialize by default.** Heap and file-spill keyed state
  with many keys is copied in batches while operators continue processing.
  File checkpoints can [stream spilled state](checkpoints.md#keep-checkpoints-in-files)
  by key, including transfers between workers and to the supervisor. The runtime
  materializes state for sink preparation and when callbacks access full
  restored state. Worker recovery keeps temporary parts until the worker closes.
  Small states,
  custom stores without snapshot views, and individual
  values are copied synchronously. The interval
  timer leaves a pause after each checkpoint, by default as long as the
  checkpoint took; see
  [Space out checkpoints](checkpoints.md#space-out-checkpoints).
- **Checkpoint state travels with the barriers.** Operator snapshots are
  attached to the barrier that triggered them and collected by the sinks,
  rather than uploaded to shared storage by each task.

## Worker groups

- **Remote process relaunches.** A process supervisor launches a remote
  worker again if it exits or loses its connection. The relay waits for
  the worker to register with the same ID. See
  [Parallelism and workers](workers.md).
- **Sources that cannot split run on one worker.** Function sources,
  `fromAsyncIterable()`, and `kafkaSource()` read on the worker that runs
  subtask 0, and exchanges carry their records to the other workers.
  Use `kafkaParallelSource()` for partitioned Kafka readers.
- **Keyed records can cross workers twice.** A keyed operator in a group
  receives records through a forward exchange and then the keyed exchange.

## Connectors

- **Kafka:** the sink delivers at least once. Parallel sources use a dedicated
  consumer group, an admin client for starting offsets, and deterministic
  partition ownership. The [broker integration test](kafka.md#parallel-readers)
  runs against a Kafka broker when configured.
- **Iceberg:** see the [Iceberg connector](iceberg.md) for the supported
  catalog and the commit protocol.

## API differences

- **Milliseconds, not `Duration` or `Time`.** Intervals, window sizes,
  and timeouts are numbers of milliseconds, named with an `Ms` suffix in
  option objects.
- **Keyed windows have their own methods.** A keyed stream declares
  windows with `windowTumbling(ms)`, `windowSliding(size, slide)`,
  `windowCumulating(size, step)`,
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
- **SQL uses a streaming subset.** `sqlQuery()` supports projections, filtering,
  grouping, ordering, set operations, derived tables, and scalar and predicate
  subqueries.
  Aggregates include `COUNT`, `SUM`, `AVG`, `STDDEV_POP`, `STDDEV_SAMP`,
  `VAR_POP`, `VAR_SAMP`, `VARIANCE`, `FIRST_VALUE`, `LAST_VALUE`, `PERCENTILE`,
  `MIN`, `MAX`, `COLLECT`, `ARRAY_AGG`, `LISTAGG`, `JSON_ARRAYAGG`, and
  `JSON_OBJECTAGG`.
  SQL joins support chained inner, left,
  right, and full equi-joins. Event-time and processing-time SQL windows support
  `TUMBLE`, `HOP`, `CUMULATE`, and `SESSION` projections and aggregation. See
  [Table API and SQL](table-api.md).
- **SQL ordering follows the input lifetime.** Global sorts emit when the
  input ends. Limits and ranking functions with `QUALIFY` maintain a checkpointed
  changelog as rows change. See [SQL ordering](table-api.md#sql-ordering-and-limits)
  and [Streaming Top-N](table-api.md#streaming-top-n).
- **Errors are the ones your code throws.** A failure in a user function
  reaches `execute()` or `completion` as that function's error, with no
  wrapper that names the job or operator.

## Runtimes

Node.js 22.15 and later run the full test suite in CI. Bun and Deno run a
smoke test of the core stream runtime only; worker groups, file
checkpoints, and connectors are not tested on them.
