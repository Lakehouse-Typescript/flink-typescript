import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";
import {
	icebergCheckpointedAppendSink,
	icebergTableContinuousAppendSource,
} from "../dist/iceberg/index.js";

let localTableModule;
try {
	const localTableUrl = import.meta.resolve("iceberg-typescript/table");
	localTableModule = await import(localTableUrl);
} catch (error) {
	if (error?.code !== "ERR_MODULE_NOT_FOUND") {
		throw error;
	}
}

test("continuous Iceberg source refreshes a local table before reading", {
	skip: localTableModule === undefined,
}, async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-iceberg-source-"));
	try {
		const table = await localTableModule.LocalTable.create(directory, {
			type: "struct",
			"schema-id": 0,
			fields: [{ id: 1, name: "id", type: "long", required: true }],
		});
		await table.append([{ id: 1n }]);
		const source = icebergTableContinuousAppendSource(table, {
			startingStrategy: "earliest",
		});
		const iterator = source.openWithCheckpoints({
			signal: new AbortController().signal,
			checkpointingEnabled: false,
		});
		try {
			assert.deepEqual((await iterator.next()).value, { kind: "checkpoint" });
			assert.deepEqual((await iterator.next()).value, {
				kind: "record",
				value: { id: 1n },
			});
		} finally {
			await iterator.return();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("checkpointed and grouped Iceberg writes publish to a local table", {
	skip: localTableModule === undefined,
}, async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-iceberg-checkpoint-"));
	try {
		const table = await localTableModule.LocalTable.create(
			directory,
			{
				type: "struct",
				"schema-id": 0,
				"identifier-field-ids": [1],
				fields: [{ id: 1, name: "id", type: "long", required: true }],
			},
			{ formatVersion: 2 },
		);
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(10, {
			storage: new MemoryCheckpointStorage(),
		});
		environment
			.fromElements({ id: 1n }, { id: 2n }, { id: 3n }, { id: 4n })
			.sinkTo(
				icebergCheckpointedAppendSink(table, {
					jobId: "local-integration-job",
					sinkId: "local-integration-sink",
					checkpointEveryRecords: 4,
					writerParallelism: 2,
				}),
			);

		const result = await environment.execute("local-iceberg-integration");
		const rows = [];
		for await (const row of (await table.refresh()).scan()) {
			rows.push(row);
		}
		assert.deepEqual(
			rows.map(({ id }) => id).sort((left, right) => Number(left - right)),
			[1n, 2n, 3n, 4n],
		);
		assert.equal(result.sinks[0]?.value.recordsCommitted, 4n);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("restart after a completed checkpoint resumes a local Iceberg sink once", {
	skip: localTableModule === undefined,
}, async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-iceberg-restart-"));
	try {
		const table = await localTableModule.LocalTable.create(
			directory,
			{
				type: "struct",
				"schema-id": 0,
				"identifier-field-ids": [1],
				fields: [{ id: 1, name: "id", type: "long", required: true }],
			},
			{ formatVersion: 2 },
		);
		const checkpointStorage = new MemoryCheckpointStorage();
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(5, { storage: checkpointStorage });
		environment.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
		let position = 0;
		let opens = 0;
		const source = {
			supportsRestore: true,
			openWithCheckpoints() {
				const attempt = ++opens;
				return (async function* () {
					yield { kind: "checkpoint" };
					while (position < 2) {
						const value = { id: BigInt(position + 1) };
						position += 1;
						yield { kind: "record", value };
						yield { kind: "checkpoint" };
						if (attempt === 1 && position === 1) {
							let checkpoint;
							for (let poll = 0; poll < 1_000; poll += 1) {
								checkpoint = await checkpointStorage.load("iceberg-restart");
								const hasSourcePosition = [...(checkpoint?.states ?? [])].some(
									([key, state]) => key.startsWith("source:") && state === 1,
								);
								const sinkState = checkpoint?.states.get(sink.stateKey);
								if (
									hasSourcePosition &&
									checkpoint?.pendingSinkCommits.size === 0 &&
									sinkState?.recordsCommitted === 1n
								) {
									break;
								}
								await new Promise((resolve) => setTimeout(resolve, 2));
							}
							assert.ok(checkpoint, "first checkpoint was not stored");
							assert.equal(checkpoint?.pendingSinkCommits.size, 0);
							throw new Error("restart after completed Iceberg checkpoint");
						}
					}
				})();
			},
			snapshotState() {
				return position;
			},
			restoreState(state) {
				position = state === undefined ? 0 : state;
			},
		};
		const sink = icebergCheckpointedAppendSink(table, {
			jobId: "iceberg-restart",
			sinkId: "restart-sink",
			checkpointEveryRecords: 10,
		});
		environment.fromCheckpointableSource(source).uid("source").sinkTo(sink);

		const result = await environment.execute("iceberg-restart");
		const rows = [];
		for await (const row of (await table.refresh()).scan()) {
			rows.push(row);
		}
		assert.equal(opens, 2);
		assert.deepEqual(
			rows.map(({ id }) => id).sort((left, right) => Number(left - right)),
			[1n, 2n],
		);
		assert.equal(result.sinks[0]?.value.recordsCommitted, 2n);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
