# Elasticsearch bulk sink

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

`elasticsearchSink()` writes stream records through a caller-provided client
using Elasticsearch bulk `index` actions. It groups records into bounded
requests and uses a stable document ID for each record, so replay writes to the
same document.

```ts
import { StreamExecutionEnvironment, elasticsearchSink } from 'flink-typescript';
import type { ElasticsearchBulkClient } from 'flink-typescript';

interface Transaction {
  transactionId: string;
  account: string;
  amount: number;
}

declare const client: ElasticsearchBulkClient<Transaction>;
const environment = new StreamExecutionEnvironment().enableCheckpointing(1_000);

environment.fromElements(
  { transactionId: 'txn-1', account: 'A-1', amount: 12 },
  { transactionId: 'txn-2', account: 'A-2', amount: 25 },
).sinkTo(elasticsearchSink({
  client,
  index: 'transactions',
  documentId: (transaction) => transaction.transactionId,
  batchSize: 500,
}), 'Transactions to Elasticsearch');

await environment.execute('transactions-to-elasticsearch');
await client.close?.();
```

The sink creates a writer for each subtask, so set the sink parallelism when
the client and target index can handle concurrent writers. `batchSize` counts
documents per bulk request and defaults to 500. Each checkpoint also sends
the documents buffered before its barrier, keeping them available after
a restart from that checkpoint. Set `refresh` to `true` or
`'wait_for'` when the job needs a search-visible write before it completes.

The connector reports an at-least-once delivery guarantee. Its stable-ID
`index` operations make replay idempotent for a given record and ID. A bulk
item failure raises `ElasticsearchBulkSinkError`, which fails the attempt so
checkpoint recovery can replay the affected input. For checkpoint-coordinated
table publication, use the [Iceberg checkpointed sink](iceberg.md#choose-a-sink).
