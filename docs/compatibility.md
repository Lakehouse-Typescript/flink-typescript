# Execution and compatibility

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

Choose a worker layout for your job, see how checkpoints travel through
the stream, and match connectors to your source and delivery requirements.
The TypeScript API follows Apache Flink’s DataStream model, including keyed
state, event-time windows, watermarks, savepoints, and rescaling.

On this page

- [Execution model](#execution-model)
- [Checkpoints and state](#checkpoints-and-state)
- [Worker groups](#worker-groups)
- [Connectors](#connectors)
- [TypeScript API](#typescript-api)
- [Runtimes](#runtimes)

## Execution model

- **Choose parallelism for your workload.** Each process uses one JavaScript
  event loop. Increase parallelism to overlap asynchronous I/O in `asyncWait()`
  or a sink. For CPU-bound jobs, use a [worker group](workers.md) with one
  process per worker to use multiple cores. Within one process, a CPU-bound
  keyed job can run faster at parallelism 1 than at 4 because records cross
  fewer exchanges. Benchmark with representative records to account for
  serialization and coordination between workers.
- **Records flow through async iterators.** Operators pull records. At
  parallelism 1, the runtime fuses chains of stateless operators and reads
  synchronously where possible. Each remaining asynchronous boundary costs
  one promise per record.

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
  The runtime copies small states, individual values and custom stores
  that omit snapshot views synchronously. The interval
  timer leaves a pause after each checkpoint, by default as long as the
  checkpoint took; see
  [Space out checkpoints](checkpoints.md#space-out-checkpoints).
- **Checkpoint state travels with the barriers.** Tasks attach operator snapshots
  to the triggering barrier. Sinks collect these snapshots for storage.

## Worker groups

- **Remote process relaunches.** A process supervisor launches a remote
  worker again if it exits or loses its connection. The relay waits for
  the worker to register with the same ID. See
  [Parallelism and workers](workers.md).
- **Single-worker sources.** Function sources,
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

## TypeScript API

- **Specify durations in milliseconds.** Intervals, window sizes,
  and timeouts are numbers of milliseconds, named with an `Ms` suffix in
  option objects.
- **Keyed windows have their own methods.** A keyed stream declares
  windows with `windowTumbling(ms)`, `windowSliding(size, slide)`,
  `windowCumulating(size, step)`,
  `windowSession(gap)`, their processing-time variants, and
  `countWindow(size)`.
  Window joins and co-groups take an assigner, as in Flink:
  `.window(TumblingEventTimeWindows.of(ms))`.
- **Choose the stream type for each operation.** Call `connect()` and pass
  the `DataStream` to functions that expect it before calling `keyBy()`.
  The resulting `KeyedStream` exposes keyed operators, windows, and aggregations.

- **Timestamps and watermarks take two arguments.**
  `assignTimestampsAndWatermarks(timestamp, strategy)` takes the timestamp
  function separately from the watermark strategy.
- **Set parallelism on each operator.** Each operator has its own setting.
  Use the new keyed stream returned by `KeyedStream.setParallelism()`.

- **Shared functions need factories above parallelism 1.** Pass a factory
  that creates a function per subtask for `process()`, rich functions, and
  `asyncWait()`; a single instance works only at parallelism 1.
- **Query streams with SQL.** `sqlQuery()` supports projections, filtering,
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
- **Your original errors stay intact.** `execute()` or `completion` receives
  the exact error thrown by your function. Include job or operator names
  in that error when you need them for diagnostics.

## Runtimes

CI runs the full suite on Node.js 22.15 and later, including worker groups,
file checkpoints, and connectors. Bun and Deno run smoke tests for the core
stream runtime.
