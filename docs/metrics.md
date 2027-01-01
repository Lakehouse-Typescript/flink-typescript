# Metrics

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

Read `result.metrics` when a job finishes. Register a reporter for
periodic snapshots while it runs. Each snapshot identifies its scope,
such as an operator, sink, or subtask.

On this page

- [Built-in metrics](#built-in-metrics)
- [Register a custom metric](#register-a-custom-metric)
- [Report metrics while a job runs](#report-metrics-while-a-job-runs)

## Built-in metrics

| Metrics | What to inspect |
| --- | --- |
| `numRecordsIn`, `numRecordsOut` | Records entering and leaving a stage. |
| `numRecordsInPerSecond`, `numRecordsOutPerSecond` | Rolling throughput. |
| `currentInputWatermark`, `currentOutputWatermark` | Event-time progress. Connected operators also expose each input's watermark. |
| `numLateRecordsDropped` | Late records discarded after a window's cleanup, including by window joins and co-groups. For keyed windows, use a [late-data side output](windows.md#handle-late-records) to keep them. |
| `process` scope | Process memory in bytes, CPU time in microseconds, and uptime in seconds. |

## Register a custom metric

Use `context.getMetricGroup()` from a rich operator, keyed state
context, or sink. Pick a metric based on what you want to measure.

| Measure | API |
| --- | --- |
| A running count | `counter(name)` |
| A value read on demand | `gauge(name, readValue)` |
| A rolling one-minute rate | `meter(name)` |
| A distribution of samples | `histogram(name)` |

The default histogram summarizes the latest 2,048 samples and
tracks the cumulative count. This example counts all records handled
by a map operator.

```ts
import { StreamExecutionEnvironment, type Counter } from 'flink-typescript';

const env = new StreamExecutionEnvironment();

env.fromElements(1, 2, 3).mapRich(() => {
  let processed: Counter;
  return {
    open(context) {
      processed = context.getMetricGroup().counter('processed');
    },
    map(value) {
      processed.inc();
      return value;
    },
  };
}).forEach(() => {});

const { metrics } = await env.execute('count-records');
for (const group of metrics) {
  const processed = group.metrics.processed;
  if (processed?.type === 'counter') console.log(processed.value);
}
```

This prints `3`.

## Report metrics while a job runs

Register the reporter before `env.execute()`. The factory creates
one reporter per execution attempt and calls `report(groups)`
every 10 seconds by default. The snippet below changes the
interval to five seconds and logs reporter errors. Add `open()`
and `close()` for setup and cleanup.

```ts
env.addMetricReporter(({ jobName }) => ({
  report(groups) {
    console.log(jobName, groups);
  },
}), {
  intervalMs: 5_000,
  onError(error, phase) {
    console.error(`Metric reporter ${phase} failed`, error);
  },
});
```
