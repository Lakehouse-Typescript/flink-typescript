# Changelog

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
