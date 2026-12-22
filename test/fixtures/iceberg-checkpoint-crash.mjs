import { join } from "node:path";
import { LocalTable } from "iceberg-typescript/table";
import {
	FileCheckpointStorage,
	StreamExecutionEnvironment,
} from "../../dist/index.js";
import { icebergCheckpointedAppendSink } from "../../dist/iceberg/index.js";

const [directory, mode] = process.argv.slice(2);
const rowCount = Number(process.env.FLINK_ICEBERG_RECOVERY_ROWS ?? 12);
if (!Number.isSafeInteger(rowCount) || rowCount < 1 || rowCount > 2_000_000) {
	throw new RangeError("Recovery row count must be between 1 and 2000000");
}
const table = await LocalTable.open(join(directory, "table"));
const files = new FileCheckpointStorage(join(directory, "checkpoints"));
let prepared = false;

async function stopAtCrashPoint() {
	process.send?.({ type: "crash-point", mode });
	await new Promise(() => setInterval(() => {}, 1_000));
}

const storage = {
	load: (jobName) => files.load(jobName),
	async save(snapshot) {
		const hasStagedRows = [...snapshot.pendingSinkCommits.values()].some(
			(commit) => commit?.staged?.length > 0,
		);
		if (
			mode === "after-publish" &&
			prepared &&
			snapshot.pendingSinkCommits.size === 0
		) {
			await stopAtCrashPoint();
		}
		await files.save(snapshot);
		if (hasStagedRows) {
			prepared = true;
			if (mode === "before-publish") await stopAtCrashPoint();
		}
	},
};

const environment = new StreamExecutionEnvironment();
environment.enableCheckpointing(60_000, { storage });
environment
	.fromSequence(1n, BigInt(rowCount))
	.uid("source")
	.map((id) => ({ id }), "Order rows")
	.sinkTo(
		icebergCheckpointedAppendSink(table, {
			jobId: "process-recovery",
			sinkId: "sink",
			checkpointEveryRecords: 1_000,
			writerParallelism: 2,
			temporaryDirectory: join(directory, "scratch"),
		}),
		{ deliveryGuarantee: "exactly-once" },
	);

const result = await environment.execute("process-recovery");
process.send?.({
	type: "completed",
	records: String(result.sinks[0]?.value.recordsCommitted),
});
