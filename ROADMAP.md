# Roadmap

The project builds a TypeScript stream processing engine around Flink's
DataStream model. Compatibility follows Apache Flink's documented stream,
time, state, and checkpoint semantics. Iceberg reads and writes use the public
APIs from `iceberg-typescript`.

Start with the [quickstart](README.md#quickstart) for a runnable job or
find a task in the [guides](README.md#guides).

## DataStream API and local execution

- [x] Bounded collection and async iterable sources
- [x] Typed map, flat map, filter, union, keyed reduce, and rolling sum/min/max/minBy/maxBy operators
- [x] KeyedStream transforms, windows, aggregation, re-keying, timestamps, union, side outputs, and sinks with keyed parallel routing
- [x] Keyed tumbling and sliding count windows with checkpointed reduce and aggregate
- [x] Bounded Async I/O with result futures, timeouts, ordering modes, in-flight request checkpoint/replay, and managed async function state snapshots
- [x] Async I/O retry strategies with result and exception predicates
- [x] Broadcast routing with optional read-only and mutable BroadcastState access
- [x] General ConnectedStreams with CoMap, CoFlatMap, CoProcess, timers, and side outputs
- [x] DataStream ProcessFunction with timestamp context, side outputs, lifecycle hooks, and operator state
- [x] Keyed ConnectedStreams with keyed state and event-time and processing-time timers
- [x] Keyed interval joins with event-time bounds, timestamped outputs, and checkpointed state
- [x] Event-time and processing-time tumbling, sliding, and session window joins and coGroups with checkpointed keyed buffers
- [x] Generate source watermarks and track idleness independently per split, combining progress across active splits
- [x] Keyed broadcast processing with keyed state, broadcast state, apply-to-keyed-state updates, and timers
- [x] Async sinks with bounded in-flight queues and backpressure
- [x] Fan-out stream graphs with shared source execution
- [x] Deterministic execution plans and per-sink results
- [x] Event timestamps, periodic and custom watermarks, input idleness, source-level and worker-group watermark alignment with split pause/resume controls, and event-time windows
- [x] Checkpointed tumbling, sliding, and session processing-time windows
- [x] Checkpointed source contracts and restoration for repeatable collections
- [x] Flink-style split sources with checkpoint-ID-aware snapshots and lifecycle notifications, reader registration and locality hints, round-robin split redistribution, bidirectional source events, worker-group routing, and coordinator-aware scheduling
- [x] Keyed reduction and tumbling window state snapshots and restoration
- [x] ProcessWindowFunction with window metadata, keyed and per-window state, side outputs, and cleanup hooks
- [x] Window AggregateFunction with incremental accumulators and process-window metadata
- [x] Checkpoint and rescale process-window state across keyed subtasks
- [x] Keyed process functions with ValueState, ListState, MapState, lifecycle hooks, and event-time timers
- [x] Central checkpoint triggers aligned to source safe points
- [x] Sliding and fixed or dynamic session windows, allowed lateness, and late-data outputs
- [x] Rich map, flat map, and filter operators with per-attempt lifecycle hooks
- [x] Operator-local value, list, and map state plus keyed managed state, restored from checkpoints

## Table API and SQL

- [x] Convert append-only DataStreams to typed Tables and back
- [x] Apply typed row filters, field projections, and computed projections
- [x] Query registered streams with a SQL `SELECT`/`WHERE` subset
- [x] Query singleton rows and inline SQL VALUES tables with column aliases
- [x] Query derived tables with aliases, joins, set operations, and streaming changes
- [x] Share query-scoped SQL WITH expressions across references
- [x] Join event-time rows to checkpointed table versions with temporal joins
- [x] Evaluate SQL arithmetic in projections, predicates, and inline values
- [x] Evaluate arithmetic in SQL aggregate inputs and results
- [x] Evaluate Flink SQL CARDINALITY for arrays and maps
- [x] Evaluate Flink SQL ELEMENT and array append, prepend, concat, reverse, and slice functions
- [x] Evaluate Flink SQL array membership, positional, distinct, removal, and set functions
- [x] Evaluate Flink SQL array ordering, extrema, and string joining functions
- [x] Evaluate Flink SQL map key, value, entry, union, membership, and array construction functions
- [x] Expand arrays, multisets, maps, and ROW values with SQL UNNEST and ordinality
- [x] Aggregate multiset values with COLLECT, DISTINCT, and retractions
- [x] Return zero for typed SUM0 aggregates with all-null input
- [x] Aggregate first and last non-null values in grouped, windowed, and OVER
  queries
- [x] Compute weighted PERCENTILE values with scalar and array percentages
- [x] Compute Flink variance and standard deviation aggregates with retractions
- [x] Concatenate aggregate values with LISTAGG and custom separators
- [x] Aggregate native arrays with ARRAY_AGG, DISTINCT, and NULL policies
- [x] Aggregate JSON arrays and objects with JSON_ARRAYAGG and JSON_OBJECTAGG
- [x] Filter individual SQL aggregates in grouped, windowed, and OVER queries
- [x] Evaluate SQL CASE, CAST, and TRY_CAST expressions
- [x] Evaluate SQL IF conditions and Boolean-valued IF and CASE branches
- [x] Evaluate Flink SQL MD5 and SHA hash functions
- [x] Evaluate Flink SQL JSON_QUOTE, JSON_UNQUOTE, and IS JSON expressions
- [x] Serialize Flink SQL JSON_STRING scalar and nested runtime values
- [x] Evaluate Flink SQL JSON_ARRAY and JSON_OBJECT constructors
- [x] Insert parsed JSON text into Flink SQL JSON_ARRAY and JSON_OBJECT values
- [x] Evaluate Flink SQL JSON_TYPE and JSON_LENGTH functions with JSON paths,
  unions, slices, recursive descent, filters, and tail functions
- [x] Extract Flink SQL JSON_VALUE scalars with typed returns and fallback behavior
- [x] Select Flink SQL JSON_QUERY values with wrappers, typed arrays, and fallback behavior
- [x] Evaluate Flink SQL IS_VALID_UTF8 for binary values
- [x] Evaluate Flink SQL MAKE_VALID_UTF8 binary decoding
- [x] Evaluate checkpointed SQL OVER aggregates with row and value frames
- [x] Group and aggregate updating tables with checkpointed keyed state and SQL changelogs
- [x] Compute SQL grouping sets, rollups, cubes, and grouping identifiers over expressions
- [x] Filter streaming SQL groups with `HAVING` expressions
- [x] Aggregate event-time SQL windows with checkpointed session assignments and changelog inputs
- [x] Project and aggregate SQL window relations on event time and processing time
- [x] Group window relations with ordinary streaming aggregates and changelog output
- [x] Join updating tables with checkpointed inner and outer equi-joins
- [x] Emit final SQL window joins and release their keyed state at window close
- [x] Preserve full outer window bounds through SQL COALESCE projections
- [x] Rank streaming tables with checkpointed SQL `ROW_NUMBER` Top-N queries
- [x] Include ties in checkpointed SQL `RANK` and `DENSE_RANK` Top-N queries
- [x] Maintain full ranking projections and integer rank comparisons in `QUALIFY`
- [x] Emit final, state-clearing SQL Top-N results for window relations
- [x] Order SQL results by columns, positions, expressions, and aggregates with checkpointed limits
- [x] Emit append-only SQL event-time ordering as watermarks advance
- [x] Order typed Tables with scalar keys, limits, and event-time attributes
- [x] Evaluate streaming SQL EXISTS and IN predicates with correlated and windowed state
- [x] Join registered views inside SQL subqueries with scoped column resolution
- [x] Evaluate grouped and correlated aggregate subqueries with SQL empty-group semantics
- [x] Resolve nested SQL subqueries across lexical scopes in WHERE and HAVING
- [x] Parallelize nested subqueries with keyed outer state and broadcast inner changes
- [x] Parallelize subqueries with non-equality correlations and rescale broadcast state
- [x] Index equality correlations within nested SQL predicates
- [x] Maintain SQL and typed table UNION, INTERSECT and EXCEPT results with duplicate counts and retractions
- [x] Evaluate correlated set expressions inside SQL IN and EXISTS predicates
- [x] Apply ordered limits to each correlated SQL predicate subquery
- [x] Evaluate scalar SQL subqueries in projections, aggregate inputs, and predicates
- [x] Evaluate SQL BETWEEN and NOT BETWEEN with three-valued null logic

## State storage

- [x] Spill managed value, list, and map state to scoped local files
- [x] Snapshot spilled values through the existing checkpoint and savepoint contracts

## Iceberg integration

- [x] Iceberg table, REST catalog, incremental append, and changelog sources
- [x] Append sink for local, SQL, and REST table APIs
- [x] Resumable checkpointed appends with atomic Iceberg snapshot summaries
- [x] Barrier-aligned sink preparation and idempotent Iceberg commits
- [x] Bounded Iceberg scans restore at their completed snapshot range
- [x] Staged Iceberg WAP snapshots before checkpoint completion with branch-aware publication
- [x] Continuous local and REST append sources with branch starts and checkpointed snapshot ranges
- [x] Optional local Iceberg task-group concurrency with scan-wide row limits
- [x] Parallel local and REST checkpointed append writers with atomic branch publication
- [x] Partition-aware Iceberg row routing and file sizing controls through append options

## Kafka integration

- [x] KafkaJS consumer source with bounded buffering and checkpointed offsets
- [x] Parallel Kafka readers with deterministic partition ownership and rescaled offsets
- [x] Restore Kafka partitions to the checkpointed offsets and commit them on completion
- [x] KafkaJS producer sink with per-writer producers, topic batches, and checkpoint flushing

## Complex event processing

- [x] Keyed and non-keyed pattern stages with event filters, strict and relaxed contiguity, and alternative matches
- [x] Event-time sequence bounds with checkpointed partial-match state and timer cleanup
- [x] Exact, ranged, optional, and looping stages with greedy and stop conditions
- [x] Immediate and interval-based exclusions with checkpointed deadlines
- [x] Send timed-out partial matches and late records to typed side outputs
- [x] After-match skip strategies with checkpointed match ordering and Flink reference cases

## Runtime

- [x] Local asynchronous execution
- [x] Sink restore hooks that load Iceberg progress before sources start
- [x] Periodic time-based checkpoint barriers with union alignment
- [x] In-memory and filesystem checkpoint storage
- [x] Restore source and operator snapshots when a job is executed again
- [x] Graph topology signature validation for checkpoint restoration
- [x] Fixed-delay job retries from the latest checkpoint
- [x] AbortSignal cancellation for long-running jobs
- [x] Submitted local-job handles with completion, cancellation, and savepoint requests
- [x] File savepoints with stable operator UIDs and state migration across graph edits
- [x] Redistribute keyed state and Iceberg split progress when restoring at a different parallelism
- [x] Route keyed records and redistribute keyed state through Flink-style max-parallelism key groups
- [x] Match Flink key-group hashing and migrate checkpoints from earlier hash layouts
- [x] Drain bounded event-time windows before terminal checkpoints
- [x] Redistribute repeatable collection source progress across reader parallelism changes
- [x] Emit bounded bigint sequences through ordered, checkpointed, rescalable reader splits
- [x] Redistribute rich-operator list state with even-split and union semantics
- [x] Allow rich operators to redistribute custom value and regular map state
- [x] Redistribute BroadcastState maps to every subtask on savepoint rescale
- [x] Redistribute classic source and operator state with built-in Flink modes and source-specific policies
- [x] Keyed reduce, process, and window subtasks with bounded hash exchange and aligned checkpoints
- [x] Local map, flat map, filter, timestamp, and watermark subtasks with round-robin exchange and per-subtask rich state
- [x] Local DataStream edge partitioning with rebalance, shuffle, rescale, forward, global, and custom partitioning
- [x] Parallel local source readers for repeatable collections and Iceberg task groups
- [x] Factory-based parallel sinks with per-writer contexts, aligned commits, and savepoint state rescaling
- [x] Submit explicit job modules to isolated local worker processes with cancellation and savepoint forwarding
- [x] Run local worker groups with per-worker runtime contexts and backpressured IPC exchange primitives
- [x] Apply worker-slot schedules to local worker groups with graph-wide task placement and stage exchanges
- [x] Store file checkpoint state in content-addressed chunks with full-manifest restore and generation cleanup
- [x] Reuse content-defined segments of large serialized file checkpoint values
- [x] Coordinate checkpoint triggers, merged state, sink commits, savepoints, and watermark alignment across worker groups
- [x] Flink-style user counters, gauges, meters, and histograms with operator-subtask result snapshots
- [x] Automatic per-subtask record counts, rolling rates, watermark gauges, and late-window drop counts
- [x] Exchange stream records across distributed worker processes through the TCP/TLS relay
- [x] Route split requests and acknowledged assignments between worker processes
- [x] Add periodic metric reporter lifecycle hooks and process resource gauges
- [x] Produce deterministic worker-slot placement previews from execution plans
