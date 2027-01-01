# API reference

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

[Imports](#imports) · [Build and execute a job](#build-and-execute-a-job) · [Table API and SQL](#table-api-and-sql) · [Windows and event time](#windows-and-event-time) · [State, timers, and output tags](#state-timers-and-output-tags) · [Sources, sinks, and watermarks](#sources-sinks-and-watermarks) · [Checkpoints, metrics, and workers](#checkpoints-metrics-and-workers)

The package exports its streaming API from `flink-typescript`. Use the
task guides for runnable walkthroughs and the tables here to find the main
types and calls.

## Imports

| Import | Main exports |
| --- | --- |
| `flink-typescript` | Execution environment, streams, Table API, SQL, Kafka, Elasticsearch, CEP, windows, state, watermarks, sinks, checkpoints, and metrics |
| `flink-typescript/iceberg` | Iceberg table and REST catalog sources and sinks |
| `flink-typescript/worker` | Local worker groups, job modules, scheduling, and remote worker relays |

## Build and execute a job

| Type | Main calls |
| --- | --- |
| `StreamExecutionEnvironment` | `fromElements()`, `fromCollection()`, `fromSequence()`, `fromAsyncIterable()`, `fromSource()`, `executionPlan()`, `execute()` |
| `DataStream<T>` | `map()`, `flatMap()`, `filter()`, `filterSync()`, `union()`, `keyBy()`, `connect()`, `join()`, `coGroup()`, `sinkTo()`, `forEach()` |
| `KeyedStream<K, T>` | `filterSync()`, `reduce()`, `reduceSync()`, `sum()`, `min()`, `max()`, `minBy()`, `maxBy()`, `countWindow()`, time-window methods, keyed `process()` |
| `DataStreamSink<T>` | `setParallelism()` before execution. Read its return value from `result.sinks` after execution. Name a sink with `sinkTo(sink, name)` |
| `elasticsearchSink(options)` | Buffered Elasticsearch bulk indexing with stable document IDs and replay-safe upserts |

`mapSync()`, `filterSync()`, `keyBySync()`, keyed `reduceSync()`, and
time-window `reduceSync()` accept callbacks that return values directly and
let the runtime use its synchronous execution path. The regular variants
also accept promise-returning callbacks. See [Build a stream](streams.md).

## Table API and SQL

| Type | Main calls |
| --- | --- |
| `TableEnvironment` | `create()`, `fromDataStream()`, `fromChangelogStream()`, `createTemporaryView()`, `from()`, `sqlQuery()`, `dropTemporaryView()` |
| `Table<T>` | `where()`, `filter()`, `select()`, `selectColumns()`, `aggregate()`, `join()`, `leftJoin()`, `rightJoin()`, `fullJoin()`, `toDataStream()`, `toChangelogStream()` |
| `SqlDecimal` | `sqlDecimal()`, `isSqlDecimal()`, `formatSqlDecimal()` |

Tables bridge DataStreams to typed projections, filters, and aggregations.
SQL supports `SELECT`, `WHERE`, equi-joins, `GROUP BY`, and `HAVING`. See
[Table API and SQL](table-api.md).

## Windows and event time

`TimeWindowedStream<K, T>` provides event-time and processing-time tumbling,
sliding, cumulative, and session windows, plus global windows. Use `reduce()`, `aggregate()`, or
`process()` to choose how a window produces output. `allowedLateness()` keeps
event-time windows open for late updates, and `sideOutputLateData()` selects a
tag for records that reach a cleaned-up window.

`ProcessWindowFunction<IN, OUT, KEY>` receives the key, a
`ProcessWindowContext<KEY>`, the window records, and a collector. The context
exposes `window()`, `currentWatermark()`, `currentProcessingTime()`,
`windowState()`, `globalState()`, and `output(tag, value)`. See [Windows and
watermarks](windows.md), including the [process-window example](windows.md#use-window-contents-and-metadata).

## State, timers, and output tags

| Type | Purpose |
| --- | --- |
| `ValueStateDescriptor<T>` | Store one value per key or window |
| `ListStateDescriptor<T>` | Store a list of values per key or window |
| `MapStateDescriptor<K, V>` | Store a map per key or describe broadcast state |
| `OutputTag<T>` | Name a typed side output |
| `KeyedProcessFunction<K, IN, OUT>` | Process keyed records with keyed state and event-time or processing-time timers |
| `ProcessFunction<IN, OUT>` | Process unkeyed records with operator state and side outputs. Timers need a keyed stream: use `KeyedProcessFunction` |

`StreamExecutionEnvironment.setStateBackend()` accepts a `StateBackend`.
`FileSpillStateBackend` keeps managed value, list, and map state in local files
during execution while checkpoint snapshots capture state for recovery. See
[State and process functions](state.md#spill-managed-state-to-local-files).

See [State and process functions](state.md) and [Combine streams](joins.md).

## Sources, sinks, and watermarks

`StreamSource<T>` accepts a collection, iterable, async iterable, checkpointed
source, or split source. `kafkaSource()` adapts a KafkaJS consumer factory and
saves offsets with checkpoints. Split sources use `SplitStreamSource`,
`StreamSplitEnumerator`, and `StreamSourceReader` to distribute work and save
reader progress.

`StreamSink<T, TResult>` writes records through `open()`, `write()`, and
`close()`. A `StreamSinkFactory<T, TResult>` creates independent writers for
parallel subtasks. `collectSink()` gathers records from bounded jobs, while
`forEachSink()` delivers records to a callback.
`kafkaSink()` adapts a KafkaJS producer factory with batched writes and
checkpoint barrier flushing. See the [Kafka connector guide](kafka.md).
`Pattern.begin()` builds keyed event sequences and accepts an optional
`AfterMatchSkipStrategy`. Use `next()`, `followedBy()`, `followedByAny()`,
`notNext()`, `notFollowedBy()`, stage conditions and quantifiers,
`inEventTime()`, and `within()`. Call `DataStream.match()` or
`KeyedStream.match()` followed by `select()` to emit matches. Configure
`sideOutputLateData()` and `sideOutputTimedOut()` before selecting, then read
their typed tags with `getSideOutput()`. See
[Complex event processing](cep.md).

`WatermarkStrategy` builds bounded-out-of-orderness, monotonous, custom, and
no-watermark strategies. Add a timestamp assigner or watermark alignment
configuration when constructing a source. A timestamp assigner receives the
record and the timestamp it already carries, or `undefined`. By default,
`fromSource(source, strategy)` keeps the timestamps the source set,
such as Kafka record timestamps. See [Build a stream](streams.md),
[Windows and watermarks](windows.md), and [Parallelism and workers](workers.md).

## Checkpoints, metrics, and workers

| Type or function | Purpose |
| --- | --- |
| `MemoryCheckpointStorage`, `FileCheckpointStorage` | Store job checkpoints |
| `FileSavepointStorage` | Store named savepoints |
| `Counter`, `Gauge`, `Meter`, `Histogram` | Report operator and job metrics |
| `submitWorkerGroup()` from `flink-typescript/worker` | Run a job in local worker processes |
| `startRemoteWorkerGroup()` from `flink-typescript/worker` | Start a TCP or TLS worker relay |
| `runRemoteWorkerModule()` from `flink-typescript/worker` | Connect a remote worker process to the relay |

See [Checkpoints and savepoints](checkpoints.md), [Metrics](metrics.md), and
[Parallelism and workers](workers.md).
