# Changelog

## Unreleased

### Breaking changes

- A watermark generator after another operator now drops that operator's
  watermarks and idleness, as in Flink, keeping only the final watermark.
  Assigning timestamps again therefore no longer marks records late against
  the earlier watermarks.
- A timer that `onTimer()` registers again for a timestamp that already fired
  in the same watermark advance now waits for the next advance instead of
  failing the job.
- SQL casts follow Flink: `'yes'`, `'y'`, `'1'`, `'no'`, `'n'`, and `'0'` cast
  to `BOOLEAN`; strings with a fraction cast to `INT` and `BIGINT` by
  truncating it; and floating-point values saturate at the integer limits.
- In SQL regex functions, `.` no longer matches `\r`, U+0085, U+2028, or
  U+2029, and `\s` matches only ASCII whitespace, as in Java.
- SQL regex functions reject character class intersections such as
  `[a-z&&[^b]]` and nesting with negated classes, which gave wrong matches.
- Casting a SQL timestamp to `STRING` returns `2024-01-31 10:11:12.345`, as in
  Flink, instead of an ISO 8601 string.
- `DATE_FORMAT` with the week fields `YYYY` and `ww` follows ISO 8601 weeks.
- Partitions that `kafkaParallelSource()` finds while a job runs always start
  at their earliest offset, even with `fromBeginning: false`.
- Workers use network protocol version 4. Upgrade relays and remote workers
  together.

### Fixed

#### Checkpoints and workers

- Records staged by a final checkpoint that expired are committed by one more
  checkpoint instead of being lost, and a source that finished in it does not
  start over after a failure.
- A union no longer fails the job when one input is late for an expired
  checkpoint, or when spilled state of an input that ended is streamed to
  checkpoint files.
- Split sources keep their enumerator in checkpoints after reader 0 finishes.
  Splits assigned later were read twice after a failure.
- Checkpoints complete while a split reader waits for the first record of a
  newly assigned split, instead of expiring.
- Watermark alignment no longer blocks checkpoints of a paused source, which
  could deadlock the job.
- Records of one key keep their order when a stream enters a parallel keyed
  operator, also across workers.
- The final checkpoint of a worker other than the first starts at once instead
  of waiting for the next interval, where it could expire.
- Worker processes that are stopped after a failure no longer leave
  `flink-checkpoint-stream-*` directories behind.

#### Streams, windows, and state

- When one watermark closes several windows of a key, each window is cleaned up
  before a later one fires.
- Windows accept `allowedLateness(Number.MAX_SAFE_INTEGER)`.
- Window joins and co-groups count late records in `numLateRecordsDropped`.
- Event-time timers registered while the input ends no longer fire twice with
  checkpointing enabled.
- Changing a `MapState` with a TTL while iterating over it works as without a
  TTL.
- The final checkpoint no longer waits for the backoff of an `asyncWait()`
  retry.

#### Connectors

- The Iceberg sink commits rows staged by an expired checkpoint once. A second
  checkpoint in that state failed the job, also after each restart.
- Iceberg writers no longer run out of retries by conflicting with each other
  when `writerParallelism` exceeds the configured `retries`.
- Iceberg scans of the current table read renamed and added columns by the
  table's current schema, also before a snapshot with that schema exists.
- The Kafka source follows KafkaJS to its default offset when the saved offset
  is out of range, instead of skipping the records there.
- KafkaJS recovers from failed heartbeats during a batch instead of the source
  failing.
- Kafka partitions that watermark alignment paused stay paused after KafkaJS
  restarts its consumer.
- The Kafka sink sends `Uint8Array` keys, values, and headers as bytes instead
  of text such as `104,105`, and leaves out undefined headers.

#### Table API and SQL

- Declared column types carry through joins, set operations, subqueries,
  `ORDER BY`, `OVER`, and windows. A `DOUBLE` column was divided as an integer
  there when it held a whole number.
- `SUM` accepts groups that mix integers and decimals, and stays floating-point
  for `DOUBLE` columns beyond the safe integer range.
- Joins and `IN` subqueries match equal `Date` values.
- `UNNEST` expands an array of decimals into values instead of the decimals'
  internal fields.
- `IS DISTINCT FROM` works in a query that also has a scalar subquery.
- Booleans cast to numeric types.
- Regex functions free compiled patterns, which could exhaust the regex
  engine's memory after several thousand distinct patterns.
- SQL `SUM` and `AVG` add integers exactly beyond the safe integer range,
  promoting the sum to `bigint`, and accept number and bigint inputs in one
  group.

#### Other fixes

- Restoring from a savepoint of a finished bounded job no longer restores its
  final watermark, which made every new record late.
- Keyed state for keys between -1 and 0, such as `-0.5`, restores after a
  failure instead of being rejected as legacy negative zero.
- The Elasticsearch sink sends its buffered documents at each checkpoint, so
  restoring from that checkpoint does not lose them.
- A cancelled or restarting job waits for a source read by several operators
  to finish closing.
- `asyncWait()` keeps restored in-flight requests within `capacity`, and stops
  retries at the end of input even when every slot is busy.
- Heap `MapState` iteration visits only the entries present when it began.
- Sink `numRecordsIn` no longer counts side outputs that pass the sink by.
- `triggerSavepoint()` rejects instead of staying pending when a submitted job
  fails before it starts.

## 0.4.0 — 2026-12-16

- Add sink delivery guarantee declarations and preflight requests on `sinkTo()`.
- Add a replay-safe Elasticsearch bulk sink with bounded requests and stable document IDs.
- Add CEP repetition, exclusions, after-match skip strategies, and typed side
  outputs for late records and timed-out partial matches.
- Fire overdue event-time timers on the next advancing watermark, following Flink.
- Support exact SQL decimals up to 38 digits. Decimal results now use
  `SqlDecimal` values, including decimal literals, with `formatSqlDecimal` for
  display.
- Align interval join cleanup with watermarks and route late inputs to typed side outputs.
- Add event-time temporal joins for versioned tables and SQL `FOR SYSTEM_TIME AS OF`.
- Add query-scoped SQL `WITH` expressions with column aliases and shared streams.
- Add SQL `UNNEST` for arrays, multisets, maps, and ROW values, with ordinality
  and left joins. Add `ARRAY`, `MAP`, and `ROW` constructors.
- Add Flink SQL `CARDINALITY` for arrays and maps.
- Add Flink SQL `ELEMENT`, `ARRAY_APPEND`, `ARRAY_PREPEND`, `ARRAY_CONCAT`,
  `ARRAY_REVERSE`, and `ARRAY_SLICE` functions.
- Add Flink SQL `ARRAY_CONTAINS`, `ARRAY_DISTINCT`, `ARRAY_POSITION`,
  `ARRAY_REMOVE`, `ARRAY_UNION`, `ARRAY_EXCEPT`, and `ARRAY_INTERSECT` functions.
- Add Flink SQL `ARRAY_SORT`, `ARRAY_MIN`, `ARRAY_MAX`, and `ARRAY_JOIN` functions.
- Add Flink SQL `MAP_KEYS`, `MAP_VALUES`, `MAP_CONTAINS_KEY`, `MAP_UNION`, and
  `MAP_FROM_ARRAYS` functions.
- Add Flink SQL `MAP_ENTRIES` and `MAP_FROM_ENTRIES` with SQL key equality and
  last-value-wins duplicate handling.
- Add SQL aggregate `FILTER (WHERE ...)` for grouped, windowed, and `OVER` queries.
- Add Flink `COLLECT` multiset aggregation with distinct values and retractions.
- Add Flink `FIRST_VALUE` and `LAST_VALUE` aggregates for grouped, windowed,
  and `OVER` queries.
- Add weighted `PERCENTILE` aggregation with scalar and array percentages.
- Add the typed `SUM0` aggregate with zero results for all-null groups.
- Add Flink variance and standard deviation aggregates with distinct inputs and retractions.
- Add Flink SQL `LISTAGG` with optional separators and changelog retractions.
- Add Flink SQL `ARRAY_AGG` with DISTINCT, NULL handling, and retractions.
- Add Flink SQL `JSON_ARRAYAGG` and `JSON_OBJECTAGG` with NULL policies and
  retractions.
- Parse predicates in SQL `IF` conditions and support Boolean-valued `IF` and
  `CASE` branches with lazy evaluation.
- Add Flink SQL `MD5`, `SHA1`, `SHA224`, `SHA256`, `SHA384`, `SHA512`, and
  `SHA2` functions.
- Add Flink SQL `JSON_QUOTE`, `JSON_UNQUOTE`, `IS JSON`, `IS_VALID_UTF8`, and
  `MAKE_VALID_UTF8`.
- Add Flink SQL `JSON_STRING` serialization for scalar and nested runtime values.
- Add Flink SQL `JSON_ARRAY` and `JSON_OBJECT` constructors with null policies.
- Add Flink SQL `JSON` values for inserting parsed text into those constructors.
- Add Flink SQL JSON path unions, slices, recursive descent, filters, and tail functions.
- Add Flink SQL `JSON_TYPE` and `JSON_LENGTH` with JSON path access.
- Add Flink SQL `JSON_VALUE` scalar extraction, typed conversion, and fallback behavior.
- Add Flink SQL `JSON_QUERY` wrappers, typed arrays, and fallback behavior.
- Match Flink SQL `JSON_EXISTS` first-value, JSON-null, wildcard, and filter semantics.
- Match Flink's literal replacement behavior in SQL `REGEXP_REPLACE`.
- Extend the Table API and SQL with ordering, set operations, derived tables,
  scalar and correlated subqueries, window functions, and additional scalar
  expressions.
- Add segmented checkpoint encoding and recovery, state TTL, and observed-input
  support.
- Improve cancellation, restore, rescaling, and table behavior with focused
  regression coverage.

## 0.3.0 — 2026-12-15

- Add typed streaming tables with changelog-aware filters and projections,
  aggregations, distinct rows, and inner and outer joins.
- Extend SQL with joins, retractable aggregates, distinct aggregates,
  event-time and processing-time windows, and `ROW_NUMBER()` ranking.
- Add cumulative windows to the DataStream API.
- Allow worker groups to retry failures and restore from their latest
  checkpoint. Local workers restart as processes, and remote workers can
  reconnect through the relay.
- Improve checkpoint, async operator, source, sink, and worker behavior under
  cancellation, failures, and recovery.

## 0.2.1 — 2026-12-13

- Accept `iceberg-typescript` 0.1.2 and newer as an optional peer dependency.

## 0.2.0

### Breaking changes

- A sink or sink writer whose `write()` returns before its input ends
  fails the job. It used to succeed with the rest of the input silently
  unwritten. Read `records` until they end.
- A SQL query whose projection names the same output column twice, such
  as `SELECT a AS x, b AS x`, fails with a `TableQueryError` instead of
  keeping only the last column.
- After a checkpoint completes, the interval waits as long as that
  checkpoint took before triggering the next, so checkpoints take at most
  about half of a job's time. Set `minPauseBetweenCheckpointsMs: 0` to
  trigger on every interval as before.
- Worker channels use protocol version 2. A worker registers with a JSON
  frame before the relay decodes any structured data, so workers and relays
  must be upgraded together.
- Rich functions on a keyed stream (`mapRich()`, `flatMapRich()`, and
  `filterRich()` after `keyBy()`) now get keyed state. Checkpoints and
  savepoints that stored their state as operator state cannot be restored.
- Checkpoints that do not complete within `checkpointTimeoutMs` (default
  10 minutes) expire. By default a job fails on the first expired
  checkpoint; set `tolerableCheckpointFailures` to allow more.
- A SQL query reads a column missing from a row as `NULL` instead of
  `undefined`.
- An Iceberg source that starts fresh on several workers needs the
  `snapshotId` scan option, so every worker plans the same task groups.
- Restarting a job that read a one-shot iterable from `fromCollection()` or
  `fromAsyncIterable()` now fails with an explanation instead of silently
  reading nothing. Pass an array or a factory to make the source repeatable.
- Worker groups no longer restart individual workers. A failed group
  reports its original error. When the job set a restart strategy, the
  error says restart strategies are not supported in worker groups yet.
- `WatermarkStrategy` takes the element type it applies to, and
  `assignTimestampsAndWatermarks()`, `withWatermarks()`, and `fromSource()`
  check it against the stream. A variable annotated as a bare
  `WatermarkStrategy` that holds a typed strategy needs a type argument.
- Value, list, and map state descriptors are invariant in their types, so a
  `MapStateDescriptor<string, number>` no longer widens to one of
  `number | string`.
- `TimeWindowedStream.setParallelism()`, `KeyedStream.setParallelism()`,
  and `CountWindowedStream.setParallelism()` return a new stream instead of
  changing the one they are called on. Use the stream they return: code
  that calls `keyed.setParallelism(4);` as a statement and keeps using
  `keyed` now runs at parallelism 1, without an error. Before, the type of
  `keyed` still said parallelism 1 while its windows ran in parallel, so a
  shared window process function type-checked and then failed at run time.
- `filter()` and `filterRich()` narrow the stream's type when given a type
  guard, including the guards TypeScript 5.5 infers, so an annotation wider
  than the narrowed stream may no longer compile.
- `DataStreamSink` and `KeyedStateContext` check their record and key
  types: a `DataStreamSink<number>` is no longer a `DataStreamSink<string>`.
- `SourceContext` no longer publishes the runtime hooks
  `watermarkAlignment`, `createStateValueStorage`, and
  `sourceReaderControl`.
- The root and Iceberg declarations reference `@types/node`, which
  TypeScript users need installed (it is an optional peer dependency).
- Keyed and window aggregations (`reduce()`, `sum()`, `min()`, `max()`,
  `aggregate()`, and count windows) emit a copy of their result, so changing
  the emitted record downstream no longer changes the stored state. A result
  that is a class instance arrives as plain data, and a result holding a
  function fails to copy.
- A pending savepoint in a worker group fails when worker 0 completes,
  instead of waiting for the rest of the group.
- A remote worker connection must register within 5 seconds.
- Checkpoint storage failures reject `execute()`, `createSavepoint()`, and
  savepoint restores with a `CheckpointStorageError` that names the job,
  the operation, and the checkpoint; the storage's own error is its
  `cause`. Damaged checkpoint files still fail with
  `InvalidCheckpointFileError`.
- `KafkaConsumerClient.on()` also takes `'consumer.group_join'`, and the
  payload's `error` and `restart` are optional. A custom consumer typed for
  `'consumer.crash'` alone needs the wider signature; KafkaJS consumers fit.
- Checkpoint IDs keep increasing when a job restarts within one
  `execute()`, instead of starting again.
- A SQL `WHERE` comparison between values of different types, or with a
  value that is not a scalar such as a `Date`, fails the job with a
  `TableQueryError` for every operator. Before, `=` and `<>` silently
  compared such values as unequal while `<` and the other orderings threw.
  Booleans can now be ordered (`FALSE < TRUE`), `=` treats `-0` as `0`,
  and NaN compares as in IEEE 754.
- `withWatermarks(strategy)` applies the strategy's timestamp assigner in a
  new `"<name> Timestamp Assigner"` operator, as `fromSource()` does. Before,
  it ignored the assigner, so a job failed on records without timestamps or
  kept the timestamps records already had. Savepoints of jobs that relied on
  generated operator IDs and used such a strategy need `uid()` on their
  operators to restore.
- The published types no longer include the environment's graph-building
  methods (`stream()`, `addTransform()`, `addTwoInputTransform()`,
  `addUnion()`, `registerSink()`, `setNodeUid()`, `setNodeParallelism()`,
  `setNodeMaxParallelism()`, `setSinkParallelism()`, and
  `markNodeKeyedStateful()`), the constructors of the stream classes and
  `RunningStreamJob`, or `DataStream`'s graph fields. Build streams with the
  environment's source methods and the stream operators instead.

### Added

- The Iceberg connector supports `iceberg-typescript` 0.7.x as an optional peer.
- Optional `append()` on `StateValueStorage` and its `mapState`, so a
  custom state backend can add to a list without reading it whole.
- `minPauseBetweenCheckpointsMs` checkpoint option: the least time from
  one checkpoint completing to the interval triggering the next.
- `CheckpointStorageError`, with `jobName`, `operation`, `checkpointId`,
  `phase`, and the storage's error as `cause`.
- `sinkTo()` returns a sink typed by its value, and `sink.valueFrom(result)`
  reads that value after the job. `SinkFactoryValue<T>` describes the value
  of a sink with one writer per subtask.
- Checkpoint timeouts and tolerated failures, with the
  `checkpoints.numberOfFailedCheckpoints` gauge.
- Worker heartbeats (`heartbeatIntervalMs`, `heartbeatTimeoutMs`),
  registration and request timeouts, and cancellation that escalates from
  `SIGTERM` to `SIGKILL` (`cancelTimeoutMs`, `killTimeoutMs`) so worker
  processes never outlive their parent.
- Remote relays bound TLS handshakes, and remote workers refuse a plaintext
  connection to a relay outside loopback unless `allowInsecure` is set.
- Kafka sources commit offsets in the background and report failures to
  `onCommitError` with `KafkaOffsetCommitFailure`.
- Split sources can return splits with `addSplitsBack()`, and readers can
  emit typed `SourceSplitFinishedEvent`s.
- `createTemporaryView()` takes `columns`, so queries that name unknown
  columns fail when they are planned.
- `AnyMapStateDescriptor`, `AnyListStateDescriptor`, and
  `AnyValueStateDescriptor`, which `broadcast()` and `applyToKeyedState()`
  accept, so typed descriptors such as `MapStateDescriptor<string, Rule>`
  compile.
- Remote relays take `workerTokens`, so each worker registers with its own
  token, and workers take a `token` option. Mutual TLS is documented and
  tested.
- Remote workers retry a refused or reset registration with backoff until
  `connectTimeoutMs`.
- Kafka sources fail when KafkaJS reports a consumer crash it will not
  restart from, and seek back to their read position after a restart.
  `KafkaConsumerClient` can report crashes with `on('consumer.crash')`.
- `filterSync()` adds a synchronous predicate for `DataStream` and
  `KeyedStream`. `reduceSync()` adds synchronous reducers for `KeyedStream`
  and time windows.

### Documentation

- New page, [Differences from Flink and known limitations](docs/limitations.md).
- The README says TypeScript projects need `@types/node`, and README and
  CONTRIBUTING list Node.js 26 among the CI versions.
- docs/cep.md says a repeated `within()` keeps the shortest bound.
- `docs/security.md` describes the trust model: worker relay
  authentication and TLS, what an authenticated worker can do, why
  checkpoint and savepoint storage must be trusted, and how SQL is run.
- `docs/extending.md` has checked examples of a checkpointable source, a
  split source, and a two-phase-commit sink.
- The guides document that branches of a stream share record objects, the
  worker scheduling limits, and how parallelism applies to each kind of
  stream.
- Corrected the Iceberg `limit` split, the `heartbeatTimeoutMs` default,
  when `InvalidCheckpointFileError` has a `cause`, and the README's
  development notes.
- Every public export and member has TSDoc.

### Fixed

- Re-keying a record updates its existing hidden key instead of trying to
  add the key twice.
- Keyed and co-process `process()` operators, and processing-time
  windows, no longer keep memory for every record. Each record added a
  reaction to the pending processing-timer promise, so retained heap grew
  by about 250 bytes per record until the job ended: 106 MB after 400,000
  records, now 12 MB. The same jobs also run about 1.5 times faster.
- `FileSpillStateBackend` creates its execution owner file exclusively, so
  a link at its path is not followed.
- Keyed operators and windows in a worker group no longer hang when their
  subtasks do not cover every worker, for example parallelism 1 on two
  workers.
- Checkpointed keyed jobs in worker groups complete checkpoints. Barriers
  used to wait for every worker's input to end, so the first checkpoint
  expired.
- In a worker group, `fromSource()` with a function or a
  `CheckpointableStreamSource`, `fromAsyncIterable()`, and `kafkaSource()`
  run as one reader on one worker instead of failing with
  `createSubtaskSources is not a function`.
- A worker group that fails across an exchange reports the original error,
  with its name, code, cause, and stack, instead of a plain `Error` raised
  where the failure arrived. Workers forward the whole error description.
- The published declarations give streams, joins, sinks, running jobs, and
  running worker groups a `protected` constructor, so `new DataStream()`
  no longer compiles and then fails at run time.
- `FileCheckpointStorage` and `FileSavepointStorage` create missing
  directories with mode `0700`, and the `.previous` backup is written to a
  new file and renamed into place, so a link at its path is replaced
  rather than followed.
- A TLS relay given `handshakeTimeout: undefined` keeps the 10 second
  default instead of Node's 120 seconds.
- `connect()` given a keyed stream fails with a `TypeError` that says to
  connect before `keyBy()`, instead of claiming the streams belong to
  different environments.
- `setParallelism()` after `assignTimestampsAndWatermarks()` now applies to
  the timestamp assigner as well as the watermark generator. Before, one
  assigner merged every partition, and parallel event-time jobs silently
  dropped records as late.
- Checkpointed worker groups with more than one exchange no longer fail with
  "conflicting state": union checkpoints compare saved states by value.
- A worker group finishes, and commits its final checkpoint, whatever order
  its workers finish in. Before, it could hang when worker 0 finished first.
- An operator or sink that ignores the abort signal no longer blocks
  recovery or `cancel()`. After 6 seconds the job stops waiting and names
  the stuck operator.
- A restart no longer races the failed attempt. The failed attempt starts
  no checkpoint save or sink commit after it fails, and the restart waits
  for saves already in flight before it loads storage. Before, a late save
  could move custom storage back to an older checkpoint after the restart
  had loaded it, duplicating or losing records, and `FileCheckpointStorage`
  failed the restart with "conflicting state".
- A failed attempt's sources close before the restart opens them again.
  Before, a failing `prepareCheckpoint()` left the source open for good,
  and behind a parallel exchange the source closed only after the restart
  had reopened it.
- A checkpointed source that waits for records keeps emitting barriers.
  Before, a checkpoint requested while the source waited at a barrier could
  expire and fail the job.
- The Kafka source seeks its partitions back to the next unread offsets
  after a consumer group rebalance. Before, a rebalance before the first
  offset commit made KafkaJS skip to the latest offset.
- Two-input keyed operators (interval and window joins, `coGroup()`,
  `KeyedCoProcessFunction`, and keyed broadcast) at parallelism 1 used the
  key of an earlier `keyBy()` when a keyed operator such as `filter()` came
  between, so they silently missed matches or read another key's state.
  Every keyed exchange now sets its own key on the records it routes.
- An interval join no longer misses matches when records at timestamps
  `-0` and `0` share a key.
- `sqlQuery()` rejects a `WHERE` clause nesting parentheses and `NOT` more
  than 100 levels deep with a `TableQueryError` instead of a stack
  overflow, and long chains of `AND` and `OR` no longer overflow the stack
  when the job runs.
- Checkpoint state too large for a remote worker frame fails with an error
  that names the checkpoint, the largest operator states, and the
  `maxFrameBytes` option that raises the limit, instead of a bare
  `RangeError`.
- Errors from workers keep their `name`, `cause` chain, and properties that
  can be cloned, such as `code`, when they cross to the coordinator.
- `Table.selectColumns()` copies a column named `__proto__` as data instead
  of replacing the output row's prototype, and reads only a row's own
  properties. A `Table` cannot wrap a stream of another environment.
- A worker group accepts savepoint replies only from worker 0, which it
  asked; a reply from another worker fails the group. The relay compares
  registration tokens by their SHA-256 digests, so timing no longer reveals
  a token's length.
- Loading a checkpoint whose every stored copy is damaged fails with
  `InvalidCheckpointFileError`, with each copy's error in its `cause`,
  instead of a bare `AggregateError`.
- `forEach()` sinks are typed by the record count they return, and `sum()`,
  `min()`, and `max()` compile on a keyed stream of any parallelism.
- A job whose source never waits on I/O no longer holds the event loop until
  it finishes. Sinks give timers a turn every 5 ms, so periodic checkpoints
  are taken, processing-time timers and heartbeats fire, and `cancel()` or
  an abort signal stops an unbounded job. Before, a 1M-record job with a
  20 ms checkpoint interval saved only its final checkpoint, and an
  unbounded job could not be cancelled.
- A checkpoint trigger after a job stops, or a failure from a worker that
  already finished, no longer fails a successful worker group.
- A job stuck on a checkpoint fails when the checkpoint expires instead of
  letting the process exit with the job unsettled.
- A window, list append, join, or split checkpoint with hundreds of
  thousands of values no longer overflows the call stack.
- `sink.valueFrom()` rejects a result from another environment's job.
- `FileSavepointStorage.load()` reports a file that is not a savepoint as
  "Invalid savepoint file at <path>", with the decoding error as `cause`.
- An interval join whose exclusive bounds leave an empty interval fails
  when it is built instead of never matching.
- A remote worker given `tls` options for a plaintext relay endpoint fails
  instead of connecting without TLS, and `runRemoteWorkerModule()` rejects
  an empty module path as `submitJobModule()` does.
- Idle connections to a remote relay can no longer lock workers out:
  waiting connections have a deadline and a per-address cap, and the oldest
  is closed to make room. A refused worker's error says why.
- A checkpoint lock held by a process on another host is never removed as
  stale, and a save that times out names the lock's holder.
- Bounded Iceberg table scans at parallelism 1 checkpoint between task
  groups instead of only at the end. The sources that still checkpoint
  only at the end are documented, with the timeout settings they need.
- A fresh-start Iceberg sink recovers its first checkpoint after old
  snapshots expire, as long as the staged snapshots' parents remain.
- A checkpointed Iceberg sink run without graph checkpointing no longer
  skips rows when the table already has progress for its job and sink ID,
  as a rerun with the same IDs does. Before, it treated its first batches
  as already committed, dropped them, and reported success. The run now
  fails before writing and says to use a new `sinkId`.
- Keyed `connect().keyBy().process()` jobs with checkpointing no longer fail
  with a duplicate barrier when a source finishes during a checkpoint.
- Each source emits one barrier per checkpoint, and aborted checkpoints
  release everything waiting for them.
- The checkpoint coordinator writes a prepared snapshot only when sinks
  have commits to replay, and no longer keeps a full clone of the last
  checkpoint's state.
- File checkpoint storage compares state digests instead of re-reading
  every generation: saves are 4 to 18 times faster and loads 13 times
  faster for a 300,000-entry state. Stale lock removal no longer deletes
  a lock another process just took, and temporary files left by
  interrupted saves are removed.
- Spill state is scoped to each parallel subtask and fenced when a scope is
  reopened. `MapState.entriesWhere()` predicates get copies.
- Touching session windows merge. Processing-time windows forward upstream
  watermarks, keep timers unless a deadline moves earlier, and no longer
  crash on a rejected prefetch.
- Source timestamps survive into timestamp assigners, which also receive
  the previous timestamp.
- Interval joins rebuild their timestamp indexes when reopened.
- Workers drop late exchange deliveries instead of crashing, route watermark
  alignment requests to the right group, and deliver a cancel before close.
- Split enumerator and reader checkpoints are ordered while assignments are
  in flight. Finished splits release their watermarks.
- Source teardown no longer waits forever on a paused generator.
- Iceberg sinks stage the same row shape at every batch size, and Iceberg
  sources agree on a row budget across workers.
- An idle Kafka source reader can be cancelled.

### Improved

- Synchronous source, filter, keyed reduction, and window paths avoid
  promise handling for each record.
- CEP patterns with `within()` buffer each record once instead of copying
  the whole buffer per record: 1,000 events took 13.6 s and now take
  0.7 s. Savepoints from earlier builds still restore.
- With `FileSpillStateBackend`, adding to list state and to window and
  join buffers writes only the new items: a one-key coGroup of 2,000
  records per side took 17.8 s and now takes 0.3 s.
- Checkpoints no longer starve a job when copying state takes longer than
  the interval. With 80,000 records over 20,000 keys and a 50 ms
  interval, a keyed reduce took 44 to 109 s and 500 to 600 checkpoints;
  it now takes about 0.3 s and 3 checkpoints.
- Built-in collection and sequence sources read synchronously: a
  checkpointed 200,000-record collection runs in about 140 ms instead of
  about 2 s.
- Count windows append without `Array#shift`, window state is cloned once
  per barrier, and split watermarks aggregate incrementally.
- Checkpointed sources with asynchronous reads share one wait per
  checkpoint request and copy simple source state without
  `structuredClone`: about 4 times faster per record (200,000 records,
  2,128 ms before, 454 ms after).
- Remote worker groups encode each exchange batch once instead of twice
  (about 10% less time in an exchange-bound job).
- Keyed state builds key tokens without `JSON.stringify`; the token format,
  and so savepoints, are unchanged.
- `flatMap()` and `flatMapRich()`, keyed or not, await only results and
  items that are promises: a 200,000-record `flatMap()` returning one-element
  arrays runs in about two thirds of the time.
- No function in the source is longer than 150 lines, and the source has no
  import cycles. Operator fusion, the per-attempt runtime, worker-group
  checkpoints, and the source runtime have their own modules.
  `npm run check:structure` enforces both rules.
- `DataStream` and `KeyedStream` are a thin API layer: operator code lives in
  `stream-operators.ts` and `keyed-aggregations.ts`, `KeyedStream` in
  `keyed-stream.ts`, and `data-stream.ts` shrank from 2,597 to 1,114 lines.
  Graph nodes rescale state from one request object instead of eight
  positional arguments. A test checks that every form of each record
  operator (unfused, per element, in place, and fused) gives the same
  output.
- Tests pin the key group and subtask of representative keys, and restore a
  committed savepoint written by an earlier build at three parallelisms, so
  a change to key hashing or state encoding fails the tests.
- `npm test` also enforces 85% line and branch coverage for each file, and
  operator fusion has behaviour tests (69% to 100% of lines covered).
- Biome reports floating promises in `src/`.
- Biome's recommended lint rules are on.
- `npm run check:docs` typechecks every documentation example and runs each
  one that shows its output, failing when the output differs.
- CI also runs the tests, structure, type, and package checks on macOS and
  Windows, tests the oldest supported iceberg-typescript (0.1.2), and stops
  any job that runs too long. Dependabot keeps npm and GitHub Actions
  dependencies current.
- `npm run check:types` compiles the API type tests against the published
  declaration files, and `prepublishOnly` runs the full check.
- `npm run check:package` installs the packed tarball into an empty project
  and checks that its entry points import, run a job, and typecheck.
  Packing now builds from an empty `dist/`, so stale build output is never
  published.
- Setting parallelism on a keyed operator explains how to do it on the
  `KeyedStream` instead.
- Without `onCommitError`, Kafka offset-commit failures are logged once per
  run of failures rather than on every checkpoint.

## 0.1.0

### Added

- DataStream transforms, event-time and processing-time windows, keyed state,
  joins, async I/O, and source and sink APIs.
- Checkpoint and savepoint storage with restoration and rescaling.
- Local and remote worker execution, metrics, and optional Iceberg connectors.
- KafkaJS source and sink adapters with checkpointed offsets and batched writes.
- Keyed event pattern matching with strict and relaxed transitions and event-time bounds.
- File checkpoints reuse content-addressed state chunks across generations.
- Stream-backed Table API with typed projections and SQL `SELECT`/`WHERE` queries.
- Opt-in file-backed managed state for keyed, operator, and process-window state.
- Task guides, API reference, contribution workflow, and CI across Node.js,
  Bun, and Deno.

### Improved

- Process-window callbacks schedule and emit ready event-time windows in fresh
  executions.
- Window deadline scheduling starts with the first watermark for every window
  runtime.
- Metrics preserve event-time buckets when buffered observations are flushed.
- Async stream merges report iterator failures without leaving sibling read
  rejections unhandled.
- Remote worker relays limit registration frames until the worker identity and
  secret have been verified.
- Remote workers drain their final result or failure frame before ending a
  connection.
- Window processor factories are enforced by the TypeScript API after setting
  parallelism, with compile-time contract coverage.
- Timed window `reduce()` emits the reduced record, with window metadata
  available through process-window functions.
- Synchronous `filter()` preserves the fast iterator path in stream pipelines.
- The benchmark suite measures the map, filter, key-by, and reduce pipeline and
  discards measured output records.
- Local-table integration tests run against the pinned Iceberg development
  dependency.
- Window APIs, state rescaling, keyed operators, and connected streams live in
  focused modules.
- Biome formatting is available locally and checked in CI.
- Test fixtures exercise batch exchanges, backpressure, retry attempts,
  checkpoint restoration, window processing, and stream fast paths.
