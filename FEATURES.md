# Flink TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start)

## Build streaming jobs

- Transform events with the DataStream API, group by key and aggregate over time windows.
- Join streams, match event patterns or express projections and filters with SQL.

## Connect sources and sinks

- Read from Kafka and track offsets in checkpoints.
- Scan Iceberg tables, follow appends and publish rows at checkpoints.

## Recover state

- Store checkpoints in memory or on disk and restart jobs from saved positions.
- Run with worker processes and recover from a partial batch acknowledgment.

[Quickstart](README.md#quickstart) · [Checkpoint guide](docs/checkpoints.md) · [Recover after a partial Kafka acknowledgement](docs/recipes.md#recover-after-a-partial-kafka-acknowledgement)
