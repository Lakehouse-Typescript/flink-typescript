import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
	collectSink,
} from "../dist/index.js";
import {
	icebergCheckpointedAppendSink,
	icebergTableContinuousAppendSource,
	icebergTableSource,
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

/** Runs `action` on a new local table whose rows have an ID and a name. */
async function withLocalTable(action) {
	const directory = await mkdtemp(join(tmpdir(), "flink-iceberg-table-"));
	try {
		return await action(
			await localTableModule.LocalTable.create(directory, {
				type: "struct",
				"schema-id": 0,
				fields: [
					{ id: 1, name: "id", type: "long", required: true },
					{ id: 2, name: "name", type: "string", required: false },
				],
			}),
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

async function tableIds(table) {
	const ids = [];
	for await (const { id } of (await table.refresh()).scan()) {
		ids.push(Number(id));
	}
	return ids.sort((left, right) => left - right);
}

test("the Iceberg sink commits rows staged by an expired checkpoint once", {
	skip: localTableModule === undefined,
}, async () => {
	await withLocalTable(async (table) => {
		const storage = new MemoryCheckpointStorage();
		const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
		let stall = true;
		// The second run restores the state that the first one saved.
		for (let run = 0; run < 2; run += 1) {
			const env = new StreamExecutionEnvironment().enableCheckpointing({
				intervalMs: 30,
				checkpointTimeoutMs: 300,
				tolerableCheckpointFailures: 100,
				storage,
			});
			let position = 0;
			const rows = env.fromSource(
				{
					restoreState(state) {
						position = state ?? 0;
					},
					snapshotState: () => position,
					async *open() {
						while (position < 40) {
							const id = BigInt(position++);
							yield { id };
							await sleep(10);
						}
					},
				},
				"rows",
			);
			rows.sinkTo(
				icebergCheckpointedAppendSink(table, { jobId: "job", sinkId: "sink" }),
				"iceberg",
			);
			// One slow barrier makes a checkpoint expire after Iceberg staged it.
			rows.sinkTo(
				{
					name: "slow",
					async write(records) {
						for await (const _record of records);
					},
					async prepareCheckpoint() {
						if (!stall) return;
						stall = false;
						await sleep(500);
					},
				},
				"slow",
			);
			await env.execute("expired-iceberg-checkpoint");
			assert.deepEqual(
				await tableIds(table),
				Array.from({ length: 40 }, (_, index) => index),
			);
		}
	});
});

test("more Iceberg writers than commit retries still publish every row", {
	skip: localTableModule === undefined,
}, async () => {
	for (const retries of [undefined, 0]) {
		await withLocalTable(async (table) => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
			env
				.fromCollection(
					Array.from({ length: 60 }, (_, index) => ({ id: BigInt(index) })),
				)
				.sinkTo(
					icebergCheckpointedAppendSink(table, {
						jobId: "job",
						sinkId: "sink",
						writerParallelism: 6,
						...(retries !== undefined && { retries }),
					}),
				);
			await env.execute("parallel-iceberg-writers");
			assert.equal((await tableIds(table)).length, 60);
		});
	}
});

test("the Iceberg source reads a renamed column under its current name", {
	skip: localTableModule === undefined,
}, async () => {
	await withLocalTable(async (created) => {
		const written = await created.append([{ id: 1n, name: "a" }]);
		// The rename writes no snapshot, so the newest one has the old schema.
		const table = await written.updateSchema((update) =>
			update.renameColumn("name", "label"),
		);
		const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
		const sink = env
			.fromSource(icebergTableSource(table))
			.sinkTo(collectSink());
		assert.deepEqual(
			sink
				.valueFrom(await env.execute("renamed-column"))
				.map(({ value }) => value),
			[{ id: 1n, label: "a" }],
		);
	});
});
