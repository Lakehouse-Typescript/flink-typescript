import type { RestCatalog, TableIdentifier } from "iceberg-typescript/rest";
import type { LocalTable } from "iceberg-typescript/table";
import { StreamExecutionEnvironment } from "../src/index.js";
import {
	icebergTableContinuousChangelogSource,
	restIcebergContinuousChangelogSource,
} from "../src/iceberg/index.js";

declare const table: LocalTable;
declare const catalog: RestCatalog;
declare const identifier: TableIdentifier;
const env = new StreamExecutionEnvironment();
const local = icebergTableContinuousChangelogSource(table, {
	scanOptions: { computeUpdates: true, identifierColumns: ["order_id"] },
});
const remote = restIcebergContinuousChangelogSource(catalog, identifier, {
	startingStrategy: { snapshotId: 42n },
	scanOptions: { columns: ["order_id"], computeUpdates: true },
});
for (const source of [local, remote]) {
	env.fromSource(source).map((change) => {
		const type: "INSERT" | "DELETE" | "UPDATE_BEFORE" | "UPDATE_AFTER" =
			change.type;
		const snapshotId: bigint = change.snapshotId;
		return { type, snapshotId, row: change.row };
	});
}
icebergTableContinuousChangelogSource(table, {
	// @ts-expect-error A row limit could advance a checkpoint across unread changes.
	scanOptions: { limit: 1 },
});
restIcebergContinuousChangelogSource(catalog, identifier, {
	// @ts-expect-error Each poll selects its own upper bound.
	scanOptions: { toSnapshot: 41n },
});
