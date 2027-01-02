import assert from "node:assert/strict";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FLINK_CHECKPOINT_SUMMARY,
	icebergAppendSink,
	icebergCheckpointedAppendSink,
	icebergSinkStateKey,
	IncompleteIcebergSinkCheckpointHistoryError,
	restIcebergAppendSink,
	restIcebergCheckpointedAppendSink,
} from "../dist/iceberg/index.js";
import { StreamExecutionEnvironment } from "../dist/index.js";

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

function sinkContext(overrides = {}) {
	return {
		executionId: "iceberg-sink-1",
		jobName: "iceberg-sink-test",
		sinkName: "Iceberg Checkpointed Append Sink",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: false,
		...overrides,
	};
}

function createLocalTable(initialSnapshot) {
	const metadata = {
		"current-snapshot-id": initialSnapshot?.["snapshot-id"] ?? null,
		snapshots: initialSnapshot ? [initialSnapshot] : [],
	};
	let nextSnapshotId = initialSnapshot
		? BigInt(initialSnapshot["snapshot-id"]) + 1n
		: 1n;
	const append = async (input, options = {}) => {
		const rows = [];
		for await (const row of input) rows.push(row);
		const snapshotId = nextSnapshotId++;
		const snapshot = {
			"snapshot-id": snapshotId,
			"parent-snapshot-id": metadata["current-snapshot-id"],
			summary: {
				...options.snapshotSummary,
				...(options.wapId && { "wap.id": options.wapId }),
				"added-records": String(rows.length),
			},
		};
		metadata.snapshots.push(snapshot);
		if (!options.stageOnly) metadata["current-snapshot-id"] = snapshotId;
		return snapshotId;
	};
	const publishSnapshot = async (snapshotId) => {
		const source = metadata.snapshots.find(
			(snapshot) => BigInt(snapshot["snapshot-id"]) === BigInt(snapshotId),
		);
		assert.ok(source, `snapshot ${snapshotId} is available for publication`);
		const previous = metadata["current-snapshot-id"];
		if (source["parent-snapshot-id"] === previous) {
			metadata["current-snapshot-id"] = BigInt(snapshotId);
			return table;
		}
		const publishedId = nextSnapshotId++;
		metadata.snapshots.push({
			"snapshot-id": publishedId,
			"parent-snapshot-id": previous,
			summary: {
				"source-snapshot-id": String(snapshotId),
				...(source.summary?.["wap.id"] && {
					"published-wap-id": source.summary["wap.id"],
				}),
				"added-records": source.summary?.["added-records"] ?? "0",
			},
		});
		metadata["current-snapshot-id"] = publishedId;
		return table;
	};
	const table = {
		metadata,
		async refresh() {
			return table;
		},
		async transaction(work) {
			return work({
				table: {
					metadata,
					append,
					async cherryPick(snapshotId) {
						await publishSnapshot(snapshotId);
					},
				},
			});
		},
		async cherryPick(snapshotId) {
			return publishSnapshot(snapshotId);
		},
	};
	return table;
}

function createRestCatalog() {
	const table = createLocalTable();
	const calls = [];
	const catalog = {
		calls,
		table,
		async loadTableMetadata(identifier, options) {
			calls.push(["load", identifier, options]);
			return { metadata: table.metadata };
		},
		async transaction(identifier, work, options) {
			calls.push(["transaction", identifier, options]);
			return work({
				table: { metadata: table.metadata },
				append: (rows, appendOptions) =>
					table.transaction((transaction) =>
						transaction.table.append(rows, appendOptions),
					),
				async cherryPick(snapshotId) {
					await table.cherryPick(snapshotId);
				},
			});
		},
		async cherryPick(identifier, snapshotId, options) {
			calls.push(["cherryPick", identifier, snapshotId, options]);
			await table.cherryPick(snapshotId);
		},
	};
	return catalog;
}

function checkpointBarrier(checkpointId) {
	return {
		kind: "checkpoint",
		checkpointId: BigInt(checkpointId),
		states: new Map(),
	};
}

async function* records(values) {
	for (const value of values) yield { value, timestamp: undefined };
}

function startCheckpointedSinkWrite(sink, context, values) {
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			for (const [index, value] of values.entries()) {
				yield { value, timestamp: index };
			}
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	return { ready: ready.promise, release, writing };
}

test("checkpointed sink batches non-checkpointed writes and persists progress summaries", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "sink",
		checkpointEveryRecords: 2,
		writeOptions: { format: "parquet" },
		snapshotSummary: { source: "unit" },
	});
	const context = sinkContext();
	assert.equal(await sink.restoreState(context), undefined);
	const result = await sink.write(
		records([{ id: 1 }, { id: 2 }, { id: 3 }]),
		context,
	);
	assert.deepEqual(result, {
		jobId: "job",
		sinkId: "sink",
		checkpointId: 2n,
		recordsCommitted: 3n,
	});
	assert.equal(table.metadata.snapshots.length, 2);
	assert.equal(
		table.metadata.snapshots[0]?.summary?.[
			FLINK_CHECKPOINT_SUMMARY.checkpointId
		],
		"1",
	);
	assert.equal(
		table.metadata.snapshots[1]?.summary?.[
			FLINK_CHECKPOINT_SUMMARY.checkpointId
		],
		"2",
	);
	assert.equal(
		table.metadata.snapshots[1]?.summary?.[
			FLINK_CHECKPOINT_SUMMARY.recordsCommitted
		],
		"3",
	);
	assert.equal(table.metadata.snapshots[1]?.summary?.source, "unit");
});

test("checkpointed sink reports empty writes without inventing checkpoint progress", async () => {
	const sink = icebergCheckpointedAppendSink(createLocalTable(), {
		jobId: "empty-job",
		sinkId: "empty-sink",
	});
	const context = sinkContext({ sinkName: sink.name });
	await sink.restoreState(context);
	assert.deepEqual(await sink.write(records([]), context), {
		jobId: "empty-job",
		sinkId: "empty-sink",
		checkpointId: undefined,
		recordsCommitted: 0n,
	});
});

test("finite event-time windows flush into the final Iceberg checkpoint", async () => {
	const table = createLocalTable();
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(60_000);
	environment
		.fromElements({ key: "last", timestamp: 5, value: 1 })
		.assignTimestamps(({ timestamp }) => timestamp)
		.keyBy(({ key }) => key)
		.windowTumbling(100)
		.reduce((left, right) => ({
			// biome-ignore lint/performance/noAccumulatingSpread: a window reduce, not Array#reduce.
			...left,
			value: left.value + right.value,
		}))
		.sinkTo(
			icebergCheckpointedAppendSink(table, {
				jobId: "finite-windows",
				sinkId: "window-output",
			}),
		);

	const result = await environment.execute("finite-window-checkpoint");
	assert.equal(result.sinks[0]?.value.recordsCommitted, 1n);
	assert.equal(result.sinks[0]?.value.checkpointId, 1n);
	assert.equal(table.metadata.snapshots.length, 1);
	assert.equal(table.metadata.snapshots[0]?.summary?.["added-records"], "1");
	assert.notEqual(table.metadata["current-snapshot-id"], null);
});

test("checkpointed sink stages each writer and publishes the batch after the barrier", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "parallel-sink",
		writerParallelism: 2,
		snapshotSummary: { source: "unit" },
		writeOptions: { compression: "zstd" },
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	const atBarrier = deferred();
	const release = deferred();
	const input = (async function* () {
		for (const value of [{ id: 3 }, { id: 1 }, { id: 4 }, { id: 2 }]) {
			yield { value, timestamp: value.id };
		}
		atBarrier.resolve();
		await release.promise;
	})();
	const writing = sink.write(input, context);
	await atBarrier.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);
	assert.equal(table.metadata["current-snapshot-id"], null);
	assert.equal(table.metadata.snapshots.length, 2);
	assert.equal(committable.staged.length, 2);
	assert.deepEqual(
		committable.staged.map(({ rowCount }) => rowCount),
		[2, 2],
	);
	assert.ok(
		committable.staged.every(({ wapId }) =>
			wapId.startsWith("flink-typescript:v3:"),
		),
	);
	const committed = await sink.commitCheckpoint(barrier, committable, context);
	assert.equal(committed.checkpointId, 1n);
	assert.equal(committed.recordsCommitted, 4n);
	assert.notEqual(table.metadata["current-snapshot-id"], null);
	assert.deepEqual(
		await sink.commitCheckpoint(barrier, committable, context),
		committed,
	);
	release.resolve();
	assert.deepEqual(await writing, {
		jobId: "job",
		sinkId: "parallel-sink",
		checkpointId: 1n,
		recordsCommitted: 4n,
	});
});

test("checkpointed sink stages plain-data row snapshots at every batch size", async () => {
	class Purchase {
		constructor(id) {
			this.id = id;
			this.payload = Buffer.from(`row-${id}`);
			this.tags = ["new"];
		}

		get label() {
			return `purchase-${this.id}`;
		}
	}
	const temporaryRoot = await mkdtemp(
		join(tmpdir(), "iceberg-sink-row-shape-test-"),
	);
	const stageRows = async (
		rowCount,
		checkpointingEnabled,
		writerParallelism,
	) => {
		const table = createLocalTable();
		const appended = [];
		const transaction = table.transaction.bind(table);
		table.transaction = (work, options) =>
			transaction(
				({ table: inner }) =>
					work({
						table: {
							...inner,
							async append(input, appendOptions) {
								const rows = [];
								for await (const row of input) rows.push(row);
								appended.push(...rows);
								return inner.append(rows, appendOptions);
							},
						},
					}),
				options,
			);
		const sink = icebergCheckpointedAppendSink(table, {
			jobId: "row-shape",
			sinkId: `rows-${rowCount}-${checkpointingEnabled}-${writerParallelism}`,
			checkpointEveryRecords: 2,
			writerParallelism,
			temporaryDirectory: join(
				temporaryRoot,
				`${rowCount}-${writerParallelism}`,
			),
		});
		const context = sinkContext({ checkpointingEnabled });
		await sink.restoreState(context);
		const rows = Array.from({ length: rowCount }, (_, id) => new Purchase(id));
		if (!checkpointingEnabled) {
			await sink.write(records(rows), context);
			for (const row of rows) row.tags.push("changed");
			return appended;
		}
		const { ready, release, writing } = startCheckpointedSinkWrite(
			sink,
			context,
			rows,
		);
		await ready;
		// Rows are captured when they reach the sink, not at the barrier.
		for (const row of rows) row.tags.push("changed");
		const barrier = checkpointBarrier(1);
		const committable = await sink.prepareCheckpoint(barrier, context);
		await sink.commitCheckpoint(barrier, committable, context);
		release.resolve();
		await writing;
		return appended;
	};

	try {
		// In memory, spilled, spilled across writers, and without checkpoints.
		for (const [rowCount, checkpointingEnabled, writerParallelism] of [
			[1, true, 1],
			[2, true, 2],
			[3, true, 1],
			[3, true, 2],
			[3, false, 1],
		]) {
			const appended = await stageRows(
				rowCount,
				checkpointingEnabled,
				writerParallelism,
			);
			assert.equal(appended.length, rowCount);
			for (const row of appended) {
				assert.equal(Object.getPrototypeOf(row), Object.prototype);
				assert.equal(row.label, undefined);
				assert.ok(Buffer.isBuffer(row.payload));
				assert.deepEqual(row.tags, ["new"]);
			}
			assert.deepEqual(
				appended.map(({ id }) => id).sort(),
				Array.from({ length: rowCount }, (_, id) => id),
			);
		}
	} finally {
		await rm(temporaryRoot, { recursive: true, force: true });
	}
});

test("checkpointed sink spills rows past its memory limit and cleans up files", async () => {
	const temporaryRoot = await mkdtemp(
		join(tmpdir(), "iceberg-sink-spill-test-"),
	);
	const temporaryDirectory = join(temporaryRoot, "batches");
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "spill-job",
		sinkId: "spill-sink",
		checkpointEveryRecords: 1,
		temporaryDirectory,
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			yield { value: { id: 2 }, timestamp: 2 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);

	try {
		await ready.promise;
		assert.equal((await readdir(temporaryDirectory)).length, 1);
		const barrier = checkpointBarrier(1);
		const committable = await sink.prepareCheckpoint(barrier, context);
		assert.equal(committable.staged.length, 1);
		assert.equal(committable.staged[0]?.rowCount, 2);
		assert.equal((await readdir(temporaryDirectory)).length, 0);
		const committed = await sink.commitCheckpoint(
			barrier,
			committable,
			context,
		);
		assert.equal(committed.recordsCommitted, 2n);
		assert.equal(table.metadata.snapshots[0]?.summary?.["added-records"], "2");
	} finally {
		release.resolve();
		await writing;
		await rm(temporaryRoot, { recursive: true, force: true });
	}
});

test("grouped publication stops after configured retryable conflicts", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "parallel-retry-exhaustion",
		writerParallelism: 2,
		retries: 1,
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	const atBarrier = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			for (const value of [{ id: 1 }, { id: 2 }]) {
				yield { value, timestamp: value.id };
			}
			atBarrier.resolve();
			await release.promise;
		})(),
		context,
	);
	await atBarrier.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);
	const conflict = Object.assign(new Error("temporary publication conflict"), {
		status: 409,
	});
	let attempts = 0;
	table.transaction = async () => {
		attempts += 1;
		throw conflict;
	};

	try {
		await assert.rejects(
			sink.commitCheckpoint(barrier, committable, context),
			(error) => error === conflict,
		);
		assert.equal(attempts, 2);
	} finally {
		release.resolve();
		await writing;
	}
});

test("WAP staging stops after configured retryable conflicts", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "staging-retry-exhaustion",
		retries: 1,
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	const atBarrier = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			atBarrier.resolve();
			await release.promise;
		})(),
		context,
	);
	await atBarrier.promise;
	const barrier = checkpointBarrier(1);
	const conflict = Object.assign(new Error("temporary staging conflict"), {
		status: 409,
	});
	let attempts = 0;
	table.transaction = async () => {
		attempts += 1;
		throw conflict;
	};

	try {
		await assert.rejects(
			sink.prepareCheckpoint(barrier, context),
			(error) => error === conflict,
		);
		assert.equal(attempts, 2);
	} finally {
		release.resolve();
		await writing;
	}
});

test("single REST writer publication validates staged identity and snapshot IDs", async () => {
	const catalog = createRestCatalog();
	const table = catalog.table;
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "job",
		sinkId: "single-writer-validation",
	});
	const context = sinkContext({
		sinkName: sink.name,
		checkpointingEnabled: true,
	});
	await sink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);
	const staged = committable.staged[0];
	const changedWapId = {
		...committable,
		staged: [{ ...staged, wapId: "foreign-writer" }],
	};
	await assert.rejects(
		sink.commitCheckpoint(barrier, changedWapId, context),
		/invalid writer IDs/u,
	);

	try {
		const committed = await sink.commitCheckpoint(
			barrier,
			committable,
			context,
		);
		assert.equal(committed.recordsCommitted, 1n);
		const published = table.metadata.snapshots.find(
			(candidate) => candidate.summary?.["wap.id"] === staged.wapId,
		);
		assert.ok(published);
		published.summary["published-wap-id"] = staged.wapId;
		const sourceSnapshotId = staged.snapshotId.toString();
		published.summary["source-snapshot-id"] = sourceSnapshotId;
		for (const [snapshotId, expectedError] of [
			["invalid", /Invalid Iceberg staged snapshot ID/u],
			[0n, /must be positive/u],
			[Number.MAX_SAFE_INTEGER + 1, /not a safe integer/u],
		]) {
			published.summary["source-snapshot-id"] = snapshotId;
			await assert.rejects(
				sink.commitCheckpoint(barrier, committable, context),
				expectedError,
			);
		}
		published.summary["source-snapshot-id"] = sourceSnapshotId;
		assert.deepEqual(
			await sink.commitCheckpoint(barrier, committable, context),
			committed,
		);
	} finally {
		release.resolve();
		await writing;
	}
});

test("REST staging preserves the write error when recovery metadata is unavailable", async () => {
	const catalog = createRestCatalog();
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "job",
		sinkId: "stage-recovery-error",
		retries: 0,
	});
	const context = sinkContext({
		sinkName: sink.name,
		checkpointingEnabled: true,
	});
	await sink.restoreState(context);

	const appendError = new Error("stage append failed");
	catalog.table.metadata.snapshots = undefined;
	catalog.transaction = async () => {
		throw appendError;
	};
	let metadataLoads = 0;
	catalog.loadTableMetadata = async () => {
		metadataLoads += 1;
		if (metadataLoads === 2) throw new Error("recovery metadata unavailable");
		return { metadata: catalog.table.metadata };
	};

	const pending = startCheckpointedSinkWrite(sink, context, [{ id: 1 }]);
	await pending.ready;
	const barrier = checkpointBarrier(1);
	await assert.rejects(
		sink.prepareCheckpoint(barrier, context),
		(error) => error === appendError,
	);
	pending.release.resolve();
	await pending.writing;
	assert.equal(metadataLoads, 2);
});

test("single REST publication preserves the publish error when recovery metadata is unavailable", async () => {
	const catalog = createRestCatalog();
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "job",
		sinkId: "single-publish-recovery-error",
	});
	const context = sinkContext({
		sinkName: sink.name,
		checkpointingEnabled: true,
	});
	await sink.restoreState(context);
	const pending = startCheckpointedSinkWrite(sink, context, [{ id: 1 }]);
	await pending.ready;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);

	const publishError = new Error("single publish failed");
	catalog.cherryPick = async () => {
		throw publishError;
	};
	let metadataLoads = 0;
	catalog.loadTableMetadata = async () => {
		metadataLoads += 1;
		if (metadataLoads === 2) throw new Error("recovery metadata unavailable");
		return { metadata: catalog.table.metadata };
	};

	await assert.rejects(
		sink.commitCheckpoint(barrier, committable, context),
		(error) => error === publishError,
	);
	pending.release.resolve();
	await pending.writing;
	assert.equal(metadataLoads, 2);
});

test("grouped REST publication preserves its error when recovery metadata is unavailable", async () => {
	const catalog = createRestCatalog();
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "job",
		sinkId: "group-publish-recovery-error",
		writerParallelism: 2,
		retries: 0,
	});
	const context = sinkContext({
		sinkName: sink.name,
		checkpointingEnabled: true,
	});
	await sink.restoreState(context);
	const pending = startCheckpointedSinkWrite(sink, context, [
		{ id: 1 },
		{ id: 2 },
	]);
	await pending.ready;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);

	const publishError = new Error("group publish failed");
	catalog.transaction = async () => {
		throw publishError;
	};
	let metadataLoads = 0;
	catalog.loadTableMetadata = async () => {
		metadataLoads += 1;
		if (metadataLoads === 2) throw new Error("recovery metadata unavailable");
		return { metadata: catalog.table.metadata };
	};

	await assert.rejects(
		sink.commitCheckpoint(barrier, committable, context),
		(error) => error === publishError,
	);
	pending.release.resolve();
	await pending.writing;
	assert.equal(metadataLoads, 2);
});

test("pending grouped commits recover after writer parallelism changes", async () => {
	const table = createLocalTable();
	const originalSink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "rescaled-writers",
		writerParallelism: 2,
	});
	const originalContext = sinkContext({ checkpointingEnabled: true });
	await originalSink.restoreState(originalContext);
	const ready = deferred();
	const release = deferred();
	const writing = originalSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			yield { value: { id: 2 }, timestamp: 2 };
			ready.resolve();
			await release.promise;
		})(),
		originalContext,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const storedCommittable = structuredClone(
		await originalSink.prepareCheckpoint(barrier, originalContext),
	);
	assert.equal(storedCommittable.staged.length, 2);

	const recoveredSink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "rescaled-writers",
		writerParallelism: 3,
	});
	const recoveredContext = sinkContext({
		checkpointingEnabled: true,
		hasPendingCheckpointCommit: true,
	});
	await recoveredSink.restoreState(recoveredContext);
	const committed = await recoveredSink.commitCheckpoint(
		barrier,
		storedCommittable,
		recoveredContext,
	);

	assert.equal(committed.recordsCommitted, 2n);
	assert.notEqual(table.metadata["current-snapshot-id"], null);
	release.resolve();
	await writing;
});

test("replayed checkpoint batches reuse staged WAP snapshots regardless of row order", async () => {
	const table = createLocalTable();
	const firstSink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "staged-replay",
	});
	const firstContext = sinkContext({ checkpointingEnabled: true });
	await firstSink.restoreState(firstContext);
	const firstReady = deferred();
	const firstRelease = deferred();
	const firstWriting = firstSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			yield { value: { id: 2 }, timestamp: 2 };
			firstReady.resolve();
			await firstRelease.promise;
		})(),
		firstContext,
	);
	await firstReady.promise;
	const barrier = checkpointBarrier(1);
	await firstSink.prepareCheckpoint(barrier, firstContext);
	assert.equal(table.metadata.snapshots.length, 1);
	firstRelease.resolve();
	await firstWriting;

	const replaySink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "staged-replay",
	});
	const replayContext = sinkContext({ checkpointingEnabled: true });
	await replaySink.restoreState(replayContext);
	const replayReady = deferred();
	const replayRelease = deferred();
	const replayWriting = replaySink.write(
		(async function* () {
			yield { value: { id: 2 }, timestamp: 2 };
			yield { value: { id: 1 }, timestamp: 1 };
			replayReady.resolve();
			await replayRelease.promise;
		})(),
		replayContext,
	);
	await replayReady.promise;
	const replayed = await replaySink.prepareCheckpoint(barrier, replayContext);

	assert.equal(table.metadata.snapshots.length, 1);
	assert.equal(replayed.staged.length, 1);
	assert.deepEqual(
		await replaySink.commitCheckpoint(barrier, replayed, replayContext),
		{
			jobId: "job",
			sinkId: "staged-replay",
			checkpointId: 1n,
			recordsCommitted: 2n,
		},
	);
	replayRelease.resolve();
	await replayWriting;
});

test("already committed WAP progress requires the exact writers and batch hashes", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "overlapping-run",
		writerParallelism: 2,
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			yield { value: { id: 2 }, timestamp: 2 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const firstBarrier = checkpointBarrier(1);
	const firstCommittable = await sink.prepareCheckpoint(firstBarrier, context);
	await sink.commitCheckpoint(firstBarrier, firstCommittable, context);
	release.resolve();
	await writing;

	const stateKey = icebergSinkStateKey("job", "overlapping-run");
	const resumedContext = sinkContext({
		checkpointingEnabled: true,
		restoredCheckpointId: 1n,
		restoredState: new Map([
			[
				stateKey,
				{
					jobId: "job",
					sinkId: "overlapping-run",
					checkpointId: 1n,
					recordsCommitted: 2n,
				},
			],
		]),
	});
	await sink.restoreState(resumedContext);
	const secondReady = deferred();
	const secondRelease = deferred();
	const secondWriting = sink.write(
		(async function* () {
			yield { value: { id: 3 }, timestamp: 3 };
			yield { value: { id: 4 }, timestamp: 4 };
			secondReady.resolve();
			await secondRelease.promise;
		})(),
		resumedContext,
	);
	await secondReady.promise;
	const secondBarrier = checkpointBarrier(2);
	const secondCommittable = await sink.prepareCheckpoint(
		secondBarrier,
		resumedContext,
	);
	await sink.commitCheckpoint(secondBarrier, secondCommittable, resumedContext);
	try {
		await assert.rejects(
			sink.commitCheckpoint(
				secondBarrier,
				{
					...secondCommittable,
					staged: secondCommittable.staged.map((append) => ({
						...append,
						batchHash: "a".repeat(64),
					})),
				},
				resumedContext,
			),
			/does not match its batch/u,
		);
		await assert.rejects(
			sink.commitCheckpoint(
				secondBarrier,
				{
					...secondCommittable,
					staged: [
						{
							...secondCommittable.staged[0],
							wapId: "flink-typescript:v2:job:overlapping-run:main:2:4",
							rowCount: 2,
						},
					],
				},
				resumedContext,
			),
			/unexpected WAP writer|expected WAP writer/u,
		);
	} finally {
		secondRelease.resolve();
		await secondWriting;
	}
});

test("WAP recovery rejects missing, duplicate, and misdirected publication markers", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "publication-proof",
		writerParallelism: 2,
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			yield { value: { id: 2 }, timestamp: 2 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);
	try {
		await sink.commitCheckpoint(barrier, committable, context);
		const published = table.metadata.snapshots.find(
			(snapshot) =>
				snapshot["snapshot-id"] === table.metadata["current-snapshot-id"],
		);
		assert.ok(published);
		const publishedSource = published.summary["source-snapshot-id"];

		published.summary["source-snapshot-id"] = "999";
		await assert.rejects(
			sink.commitCheckpoint(barrier, committable, context),
			/from a different snapshot/u,
		);
		published.summary["source-snapshot-id"] = publishedSource;

		delete published.summary["source-snapshot-id"];
		await assert.rejects(
			sink.commitCheckpoint(barrier, committable, context),
			/without a source snapshot/u,
		);
		published.summary["source-snapshot-id"] = publishedSource;

		const publishedWapId = published.summary["published-wap-id"];
		delete published.summary["published-wap-id"];
		published.summary["wap.id"] = publishedWapId;
		await assert.rejects(
			sink.commitCheckpoint(barrier, committable, context),
			/from a different snapshot/u,
		);
		delete published.summary["wap.id"];
		published.summary["published-wap-id"] = publishedWapId;

		const sourceIndex = table.metadata.snapshots.findIndex(
			(snapshot) => BigInt(snapshot["snapshot-id"]) === BigInt(publishedSource),
		);
		assert.notEqual(sourceIndex, -1);
		const [missingSource] = table.metadata.snapshots.splice(sourceIndex, 1);
		const missingWapId = published.summary["published-wap-id"];
		const mismatchedProof = {
			...committable,
			staged: committable.staged.map((append) =>
				append.wapId === missingWapId
					? { ...append, batchHash: "0".repeat(64) }
					: append,
			),
		};
		await assert.rejects(
			sink.commitCheckpoint(barrier, mismatchedProof, context),
			/does not prove its staged batch/u,
		);
		assert.deepEqual(
			await sink.commitCheckpoint(barrier, committable, context),
			{
				jobId: "job",
				sinkId: "publication-proof",
				checkpointId: 1n,
				recordsCommitted: 2n,
			},
		);
		table.metadata.snapshots.splice(sourceIndex, 0, missingSource);

		const duplicate = {
			...published,
			"snapshot-id": 999n,
			"parent-snapshot-id": published["snapshot-id"],
			summary: { ...published.summary },
		};
		table.metadata.snapshots.push(duplicate);
		table.metadata["current-snapshot-id"] = duplicate["snapshot-id"];
		await assert.rejects(
			sink.commitCheckpoint(barrier, committable, context),
			/published WAP writer .* more than once/u,
		);
		table.metadata.snapshots.pop();
		table.metadata["current-snapshot-id"] = published["snapshot-id"];

		const firstWriter = table.metadata.snapshots.find(
			(snapshot) =>
				snapshot.summary?.["wap.id"] === committable.staged[0].wapId,
		);
		assert.ok(firstWriter);
		firstWriter.summary["wap.id"] = "detached-writer";
		await assert.rejects(
			sink.commitCheckpoint(barrier, committable, context),
			/has not published expected WAP writer/u,
		);
	} finally {
		release.resolve();
		await writing;
	}
});

test("local grouped publication recovers when its transaction response is lost", async () => {
	const table = createLocalTable();
	const originalTransaction = table.transaction.bind(table);
	let transactions = 0;
	table.transaction = async (work, options) => {
		transactions += 1;
		const result = await originalTransaction(work, options);
		if (transactions === 3) {
			throw Object.assign(new Error("group commit response lost"), {
				code: "COMMIT_STATE_UNKNOWN",
			});
		}
		return result;
	};
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "local-unknown-group-outcome",
		writerParallelism: 2,
		retries: 1,
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			for (const id of [2, 1]) yield { value: { id }, timestamp: id };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);

	const committed = await sink.commitCheckpoint(barrier, committable, context);
	assert.equal(committed.recordsCommitted, 2n);
	assert.equal(transactions, 4);
	assert.notEqual(table.metadata["current-snapshot-id"], null);
	release.resolve();
	await writing;
});

test("checkpointed sink hashes supported row values and rejects unstable values", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "stable-row-values",
		writerParallelism: 2,
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	class RowValue {
		constructor() {
			this.label = "row";
		}
	}
	const nullPrototype = Object.assign(Object.create(null), {
		value: "null prototype",
	});
	const supported = {
		id: 1,
		nested: {
			nil: null,
			missing: undefined,
			enabled: true,
			disabled: false,
			nan: Number.NaN,
			positiveInfinity: Number.POSITIVE_INFINITY,
			negativeInfinity: Number.NEGATIVE_INFINITY,
			negativeZero: -0,
			count: 9n,
			date: new Date("2026-01-02T03:04:05.000Z"),
			view: new Uint16Array([3, 7]),
			buffer: new Uint8Array([4, 8]).buffer,
			array: ["value", 3],
			map: new Map([
				["b", 2],
				["a", 1],
			]),
			set: new Set(["b", "a"]),
			nullPrototype,
			classInstance: new RowValue(),
		},
	};
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: supported, timestamp: 1 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);
	const result = await sink.commitCheckpoint(barrier, committable, context);
	release.resolve();
	await writing;
	assert.equal(result?.recordsCommitted, 1n);
	assert.equal(table.metadata.snapshots.length, 1);

	// Values the structured clone algorithm rejects fail as the row arrives.
	for (const [kind, invalid] of Object.entries({
		function: { value: () => undefined },
		symbol: { value: Symbol("row") },
	})) {
		const invalidSink = icebergCheckpointedAppendSink(createLocalTable(), {
			jobId: "job",
			sinkId: `uncloneable-${kind}`,
			writerParallelism: 2,
		});
		const invalidContext = sinkContext({ checkpointingEnabled: true });
		await invalidSink.restoreState(invalidContext);
		await assert.rejects(
			invalidSink.write(
				(async function* () {
					yield { value: invalid, timestamp: 1 };
				})(),
				invalidContext,
			),
			(error) =>
				error instanceof TypeError &&
				/structured-cloneable/u.test(error.message),
		);
	}

	const circular = {};
	circular.self = circular;
	for (const [kind, invalid] of Object.entries({
		invalidDate: { value: new Date(Number.NaN) },
		circular: { value: circular },
	})) {
		const invalidTable = createLocalTable();
		const invalidSink = icebergCheckpointedAppendSink(invalidTable, {
			jobId: "job",
			sinkId: `unstable-${kind}`,
			writerParallelism: 2,
		});
		const invalidContext = sinkContext({ checkpointingEnabled: true });
		await invalidSink.restoreState(invalidContext);
		const invalidReady = deferred();
		const invalidRelease = deferred();
		const invalidWriting = invalidSink.write(
			(async function* () {
				yield { value: invalid, timestamp: 1 };
				invalidReady.resolve();
				await invalidRelease.promise;
			})(),
			invalidContext,
		);
		await invalidReady.promise;
		const error = await invalidSink
			.prepareCheckpoint(checkpointBarrier(1), invalidContext)
			.then(
				() => undefined,
				(cause) => cause,
			);
		assert.ok(
			error instanceof TypeError,
			`${kind} value error: ${error ?? "none"}`,
		);
		invalidRelease.resolve();
		await invalidWriting;
		assert.equal(invalidTable.metadata.snapshots.length, 0);
	}
});

test("checkpointed sink recovers staged and committed writes after unknown outcomes", async () => {
	const stagedTable = createLocalTable();
	const stagedTransaction = stagedTable.transaction.bind(stagedTable);
	let stagedAttempts = 0;
	stagedTable.transaction = async (work, options) => {
		stagedAttempts += 1;
		const result = await stagedTransaction(work, options);
		if (stagedAttempts === 1) {
			throw Object.assign(new Error("stage acknowledgement lost"), {
				code: "COMMIT_STATE_UNKNOWN",
			});
		}
		return result;
	};
	const stagedSink = icebergCheckpointedAppendSink(stagedTable, {
		jobId: "job",
		sinkId: "unknown-stage",
		retries: 1,
	});
	const stagedContext = sinkContext({ checkpointingEnabled: true });
	await stagedSink.restoreState(stagedContext);
	const stagedAtBarrier = deferred();
	const releaseStaged = deferred();
	const stagedWriting = stagedSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			stagedAtBarrier.resolve();
			await releaseStaged.promise;
		})(),
		stagedContext,
	);
	await stagedAtBarrier.promise;
	const barrier = checkpointBarrier(1);
	const committable = await stagedSink.prepareCheckpoint(
		barrier,
		stagedContext,
	);
	assert.equal(stagedAttempts, 1);
	assert.equal(committable.staged.length, 1);
	assert.equal(stagedTable.metadata["current-snapshot-id"], null);
	const committed = await stagedSink.commitCheckpoint(
		barrier,
		committable,
		stagedContext,
	);
	assert.equal(committed.recordsCommitted, 1n);
	assert.equal(stagedTable.metadata.snapshots.length, 1);
	releaseStaged.resolve();
	await stagedWriting;

	const appendTable = createLocalTable();
	const appendTransaction = appendTable.transaction.bind(appendTable);
	let appendAttempts = 0;
	appendTable.transaction = async (work, options) => {
		appendAttempts += 1;
		const result = await appendTransaction(work, options);
		if (appendAttempts === 1) {
			throw Object.assign(new Error("commit acknowledgement lost"), {
				icebergCode: "COMMIT_STATE_UNKNOWN",
			});
		}
		return result;
	};
	const appendSink = icebergCheckpointedAppendSink(appendTable, {
		jobId: "job",
		sinkId: "unknown-commit",
		retries: 1,
	});
	const appendContext = sinkContext();
	await appendSink.restoreState(appendContext);
	const result = await appendSink.write(records([{ id: 2 }]), appendContext);
	assert.equal(result.recordsCommitted, 1n);
	assert.equal(appendAttempts, 2);
	assert.equal(appendTable.metadata.snapshots.length, 1);
});

test("checkpointed sink handles empty barriers and validates checkpoint committables", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "empty",
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	const writing = sink.write(records([]), context);
	const barrier = checkpointBarrier(1);
	const empty = await sink.prepareCheckpoint(barrier, context);
	assert.equal(empty.next, undefined);
	assert.equal(await sink.commitCheckpoint(barrier, empty, context), undefined);
	assert.deepEqual(await writing, {
		jobId: "job",
		sinkId: "empty",
		checkpointId: undefined,
		recordsCommitted: 0n,
	});
	await assert.rejects(
		sink.commitCheckpoint(barrier, null, context),
		/Invalid Iceberg sink checkpoint committable/u,
	);
	const prepared = {
		staged: [
			{
				snapshotId: 1n,
				wapId: "flink-typescript:v2:job:empty:main:1:1",
				batchHash: "a".repeat(64),
				rowCount: 1,
			},
		],
		previous: undefined,
		next: {
			jobId: "job",
			sinkId: "empty",
			checkpointId: 1n,
			recordsCommitted: 1n,
		},
	};
	await assert.rejects(
		sink.commitCheckpoint(checkpointBarrier(2), prepared, context),
		/different checkpoint ID/u,
	);

	const missingStartup = sinkContext({ checkpointingEnabled: true });
	await assert.rejects(
		sink.prepareCheckpoint(barrier, missingStartup),
		/before sink startup/u,
	);
	const noBarrier = sinkContext({ checkpointingEnabled: false });
	assert.equal(await sink.prepareCheckpoint(barrier, noBarrier), undefined);
});

test("checkpointed sink validates restored states and committable shapes", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "committable-shapes",
	});
	const context = sinkContext({ checkpointingEnabled: true });
	const barrier = checkpointBarrier(1);
	const next = {
		jobId: "job",
		sinkId: "committable-shapes",
		checkpointId: 1n,
		recordsCommitted: 1n,
	};
	const staged = {
		snapshotId: 1n,
		wapId: "flink-typescript:v2:job:committable-shapes:main:1:1",
		batchHash: "a".repeat(64),
		rowCount: 1,
	};

	await assert.rejects(
		sink.restoreState(
			sinkContext({
				restoredState: new Map([[sink.stateKey, { checkpointId: 1n }]]),
			}),
		),
		/Invalid restored Iceberg sink checkpoint state/u,
	);

	const invalidCommittables = [
		null,
		{ staged: [] },
		{ staged: [null], next },
		{ staged: [{}], next },
		{ staged: [{ ...staged, batchHash: "A".repeat(64) }], next },
		{ staged: [{ ...staged, rowCount: 0 }], next },
		{
			staged: [staged],
			previous: { ...next, jobId: 3 },
			next,
		},
		{ staged: [staged], next: { ...next, checkpointId: "1" } },
		{ staged: [staged] },
		{ next },
	];
	for (const committable of invalidCommittables) {
		await assert.rejects(
			sink.commitCheckpoint(barrier, committable, context),
			/Invalid Iceberg sink checkpoint committable/u,
		);
	}

	const previous = {
		jobId: "job",
		sinkId: "committable-shapes",
		checkpointId: 1n,
		recordsCommitted: 4n,
	};
	assert.deepEqual(
		await sink.commitCheckpoint(barrier, { previous }, context),
		previous,
	);
});

test("checkpointed sink fails closed when a staged write is missing or publication is lost", async () => {
	const missing = createLocalTable();
	missing.transaction = async () => undefined;
	const missingSink = icebergCheckpointedAppendSink(missing, {
		jobId: "job",
		sinkId: "missing-staged-write",
		retries: 0,
	});
	const missingContext = sinkContext({ checkpointingEnabled: true });
	await missingSink.restoreState(missingContext);
	const missingReady = deferred();
	const missingRelease = deferred();
	const missingWriting = missingSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			missingReady.resolve();
			await missingRelease.promise;
		})(),
		missingContext,
	);
	await missingReady.promise;
	await assert.rejects(
		missingSink.prepareCheckpoint(checkpointBarrier(1), missingContext),
		/did not retain staged WAP snapshot/u,
	);
	missingRelease.resolve();
	await missingWriting;

	const expiredStage = createLocalTable();
	const expiredSink = icebergCheckpointedAppendSink(expiredStage, {
		jobId: "job",
		sinkId: "expired-before-publication",
		retries: 0,
	});
	const expiredContext = sinkContext({ checkpointingEnabled: true });
	await expiredSink.restoreState(expiredContext);
	const expiredReady = deferred();
	const expiredRelease = deferred();
	const expiredWriting = expiredSink.write(
		(async function* () {
			yield { value: { id: 9 }, timestamp: 9 };
			expiredReady.resolve();
			await expiredRelease.promise;
		})(),
		expiredContext,
	);
	await expiredReady.promise;
	const expiredBarrier = checkpointBarrier(1);
	const expiredCommittable = await expiredSink.prepareCheckpoint(
		expiredBarrier,
		expiredContext,
	);
	const stagedIndex = expiredStage.metadata.snapshots.findIndex(
		({ "snapshot-id": id }) =>
			BigInt(id) === expiredCommittable.staged[0].snapshotId,
	);
	assert.notEqual(stagedIndex, -1);
	expiredStage.metadata.snapshots.splice(stagedIndex, 1);
	try {
		await assert.rejects(
			expiredSink.commitCheckpoint(
				expiredBarrier,
				expiredCommittable,
				expiredContext,
			),
			/staged WAP snapshot .* is missing/u,
		);
	} finally {
		expiredRelease.resolve();
		await expiredWriting;
	}

	const unpublished = createLocalTable();
	unpublished.cherryPick = async () => unpublished;
	const unpublishedSink = icebergCheckpointedAppendSink(unpublished, {
		jobId: "job",
		sinkId: "unpublished-staged-write",
	});
	const unpublishedContext = sinkContext({ checkpointingEnabled: true });
	await unpublishedSink.restoreState(unpublishedContext);
	const unpublishedReady = deferred();
	const unpublishedRelease = deferred();
	const unpublishedWriting = unpublishedSink.write(
		(async function* () {
			yield { value: { id: 2 }, timestamp: 2 };
			unpublishedReady.resolve();
			await unpublishedRelease.promise;
		})(),
		unpublishedContext,
	);
	await unpublishedReady.promise;
	const barrier = checkpointBarrier(1);
	const committable = await unpublishedSink.prepareCheckpoint(
		barrier,
		unpublishedContext,
	);
	await assert.rejects(
		unpublishedSink.commitCheckpoint(barrier, committable, unpublishedContext),
		/did not publish checkpoint/u,
	);
	unpublishedRelease.resolve();
	await unpublishedWriting;
});

test("checkpointed sink rejects table progress with missing committed rows", async () => {
	const prior = {
		"snapshot-id": 1n,
		"parent-snapshot-id": null,
		summary: {
			[FLINK_CHECKPOINT_SUMMARY.jobId]: "job",
			[FLINK_CHECKPOINT_SUMMARY.sinkId]: "short-progress",
			[FLINK_CHECKPOINT_SUMMARY.checkpointId]: "1",
			[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]: "1",
			[FLINK_CHECKPOINT_SUMMARY.version]: "1",
		},
	};
	const table = createLocalTable(prior);
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "short-progress",
		checkpointEveryRecords: 1,
		retries: 0,
	});
	const restored = {
		jobId: "job",
		sinkId: "short-progress",
		checkpointId: 1n,
		recordsCommitted: 1n,
	};
	const context = sinkContext({
		checkpointingEnabled: true,
		restoredCheckpointId: 1n,
		restoredState: new Map([[sink.stateKey, restored]]),
	});
	await sink.restoreState(context);
	await table.transaction(async ({ table: transactionTable }) => {
		await transactionTable.append((async function* () {})(), {
			snapshotSummary: {
				[FLINK_CHECKPOINT_SUMMARY.jobId]: "job",
				[FLINK_CHECKPOINT_SUMMARY.sinkId]: "short-progress",
				[FLINK_CHECKPOINT_SUMMARY.checkpointId]: "2",
				[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]: "1",
				[FLINK_CHECKPOINT_SUMMARY.version]: "1",
			},
		});
	});
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 2 }, timestamp: 2 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(2);
	const committable = await sink.prepareCheckpoint(barrier, context);
	try {
		await assert.rejects(
			sink.commitCheckpoint(barrier, committable, context),
			/missing committed records/u,
		);
		assert.equal(table.metadata.snapshots.length, 3);
	} finally {
		release.resolve();
		await writing;
	}
});

test("Iceberg checkpoint progress cannot resume without its graph checkpoint", async () => {
	const sink = icebergCheckpointedAppendSink(createLocalTable(), {
		jobId: "job",
		sinkId: "requires-graph-state",
	});
	const context = sinkContext({
		restoredState: new Map([
			[
				sink.stateKey,
				{
					jobId: "job",
					sinkId: "requires-graph-state",
					checkpointId: 1n,
					recordsCommitted: 1n,
				},
			],
		]),
	});

	let consumed = false;
	const input = (async function* () {
		consumed = true;
		yield { value: { id: 1 }, timestamp: 1 };
	})();
	await assert.rejects(
		sink.write(input, context),
		/requires graph checkpointing/u,
	);
	assert.equal(consumed, false);
});

test("grouped publication rejects invalid staged writer sets and metadata", async () => {
	const cases = [
		{
			name: "invalid writer ID",
			change({ committable }) {
				committable.staged[0].wapId = "foreign-writer";
			},
			error: /invalid writer IDs/u,
		},
		{
			name: "duplicate writer ID",
			change({ committable }) {
				committable.staged[1].wapId = committable.staged[0].wapId;
			},
			error: /invalid writer IDs/u,
		},
		{
			name: "duplicate snapshot ID",
			change({ committable }) {
				committable.staged[1].snapshotId = committable.staged[0].snapshotId;
			},
			error: /share a snapshot ID/u,
		},
		{
			name: "incomplete row coverage",
			change({ committable }) {
				committable.staged[0].rowCount += 1;
			},
			error: /do not cover the checkpoint batch/u,
		},
		{
			name: "missing WAP snapshot",
			change({ committable, table }) {
				const missingWapId = committable.staged[0].wapId;
				table.metadata.snapshots = table.metadata.snapshots.filter(
					(snapshot) => snapshot.summary?.["wap.id"] !== missingWapId,
				);
			},
			error: /staged WAP snapshot .* is missing/u,
		},
		{
			name: "changed WAP snapshot contents",
			change({ committable, table }) {
				const wapId = committable.staged[0].wapId;
				const snapshot = table.metadata.snapshots.find(
					(item) => item.summary?.["wap.id"] === wapId,
				);
				snapshot.summary[FLINK_CHECKPOINT_SUMMARY.batchHash] = "f".repeat(64);
			},
			error: /does not match its batch/u,
		},
		{
			name: "duplicate WAP metadata",
			change({ committable, table }) {
				const wapId = committable.staged[0].wapId;
				const snapshot = table.metadata.snapshots.find(
					(item) => item.summary?.["wap.id"] === wapId,
				);
				table.metadata.snapshots.push({
					...snapshot,
					"snapshot-id": snapshot["snapshot-id"] + 100n,
				});
			},
			error: /duplicate staged WAP ID/u,
		},
		{
			name: "changed snapshot identity",
			change({ committable }) {
				committable.staged[0].snapshotId += 10n;
			},
			error: /staged WAP snapshot .* changed/u,
		},
	];

	for (const [index, scenario] of cases.entries()) {
		const table = createLocalTable();
		const sink = icebergCheckpointedAppendSink(table, {
			jobId: "job",
			sinkId: `group-validation-${index}`,
			writerParallelism: 2,
		});
		const context = sinkContext({ checkpointingEnabled: true });
		await sink.restoreState(context);
		const ready = deferred();
		const release = deferred();
		const writing = sink.write(
			(async function* () {
				yield { value: { id: 1 }, timestamp: 1 };
				yield { value: { id: 2 }, timestamp: 2 };
				ready.resolve();
				await release.promise;
			})(),
			context,
		);
		await ready.promise;
		const barrier = checkpointBarrier(1);
		const committable = await sink.prepareCheckpoint(barrier, context);
		scenario.change({ committable, table });
		try {
			await assert.rejects(
				sink.commitCheckpoint(barrier, committable, context),
				scenario.error,
				scenario.name,
			);
		} finally {
			release.resolve();
			await writing;
		}
	}
});

test("checkpointed sink rejects rows that finish outside a graph checkpoint and honors aborts", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "unflushed",
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await sink.restoreState(context);
	await assert.rejects(
		sink.write(records([{ id: 1 }]), context),
		/outside a checkpoint/u,
	);

	const controller = new AbortController();
	controller.abort(new Error("sink aborted"));
	await assert.rejects(
		sink.write(
			records([{ id: 2 }]),
			sinkContext({
				signal: controller.signal,
				checkpointingEnabled: true,
			}),
		),
		/sink aborted/u,
	);
});

test("checkpointed sink preserves cancellation during publication", async () => {
	const table = createLocalTable();
	const controller = new AbortController();
	const failure = new Error("publication aborted");
	table.cherryPick = async (_snapshotId, options) => {
		assert.equal(options.signal, controller.signal);
		controller.abort(failure);
		options.signal.throwIfAborted();
	};
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "cancel-publish",
	});
	const context = sinkContext({
		signal: controller.signal,
		checkpointingEnabled: true,
	});
	await sink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);

	await assert.rejects(
		sink.commitCheckpoint(barrier, committable, context),
		(error) => error === failure,
	);
	assert.equal(table.metadata["current-snapshot-id"], null);
	release.resolve();
	await writing;
});

test("checkpointed sink restores table progress only with matching graph state", async () => {
	const prior = {
		"snapshot-id": 1n,
		"parent-snapshot-id": null,
		summary: {
			[FLINK_CHECKPOINT_SUMMARY.jobId]: "job",
			[FLINK_CHECKPOINT_SUMMARY.sinkId]: "sink",
			[FLINK_CHECKPOINT_SUMMARY.checkpointId]: "1",
			[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]: "5",
			[FLINK_CHECKPOINT_SUMMARY.version]: "1",
		},
	};
	const table = createLocalTable(prior);
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "sink",
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await assert.rejects(
		sink.restoreState(context),
		/no matching source and operator checkpoint/u,
	);

	const restored = {
		jobId: "job",
		sinkId: "sink",
		checkpointId: 1n,
		recordsCommitted: 5n,
	};
	const restoredContext = sinkContext({
		checkpointingEnabled: true,
		restoredCheckpointId: 1n,
		restoredState: new Map([[sink.stateKey, restored]]),
	});
	assert.deepEqual(await sink.restoreState(restoredContext), restored);
	const currentSnapshotId = table.metadata["current-snapshot-id"];
	table.metadata["current-snapshot-id"] = null;
	await assert.rejects(
		sink.restoreState(restoredContext),
		IncompleteIcebergSinkCheckpointHistoryError,
	);
	table.metadata["current-snapshot-id"] = currentSnapshotId;
	const behind = sinkContext({
		checkpointingEnabled: true,
		restoredCheckpointId: 2n,
		restoredState: new Map([
			[sink.stateKey, { ...restored, checkpointId: 2n, recordsCommitted: 5n }],
		]),
	});
	await assert.rejects(
		sink.restoreState(behind),
		/behind the restored graph checkpoint/u,
	);
	const lowerRecords = sinkContext({
		checkpointingEnabled: true,
		restoredCheckpointId: 1n,
		restoredState: new Map([
			[sink.stateKey, { ...restored, recordsCommitted: 6n }],
		]),
	});
	await assert.rejects(
		sink.restoreState(lowerRecords),
		/record progress is behind/u,
	);
});

test("checkpointed sink rejects table progress one checkpoint ahead of the restored job checkpoint", async () => {
	// The table already holds checkpoint 2. Restoring job checkpoint 1 would
	// replay source records that checkpoint 2 published.
	const table = createLocalTable({
		"snapshot-id": 2n,
		"parent-snapshot-id": null,
		summary: {
			[FLINK_CHECKPOINT_SUMMARY.jobId]: "job",
			[FLINK_CHECKPOINT_SUMMARY.sinkId]: "sink",
			[FLINK_CHECKPOINT_SUMMARY.checkpointId]: "2",
			[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]: "7",
			[FLINK_CHECKPOINT_SUMMARY.version]: "1",
		},
	});
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "sink",
	});
	const restoredAt = (checkpointId, recordsCommitted) =>
		sinkContext({
			checkpointingEnabled: true,
			restoredCheckpointId: checkpointId,
			restoredState: new Map([
				[
					sink.stateKey,
					{ jobId: "job", sinkId: "sink", checkpointId, recordsCommitted },
				],
			]),
		});

	await assert.rejects(
		sink.restoreState(restoredAt(1n, 5n)),
		/Iceberg sink checkpoint 2 has no matching source and operator checkpoint/u,
	);
	assert.deepEqual(await sink.restoreState(restoredAt(2n, 7n)), {
		jobId: "job",
		sinkId: "sink",
		checkpointId: 2n,
		recordsCommitted: 7n,
	});
});

test("checkpointed sink rejects incomplete history by default and allows an explicit fresh sink", async () => {
	const table = createLocalTable({
		"snapshot-id": 2n,
		"parent-snapshot-id": 1n,
		summary: {},
	});
	const strict = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "new",
	});
	await assert.rejects(
		strict.restoreState(sinkContext()),
		IncompleteIcebergSinkCheckpointHistoryError,
	);
	const fresh = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "fresh-v2",
		allowFreshStartWithIncompleteHistory: true,
	});
	assert.equal(await fresh.restoreState(sinkContext()), undefined);
});

test("explicit fresh sinks can publish after ancestry has expired", async () => {
	const table = createLocalTable({
		"snapshot-id": 2n,
		"parent-snapshot-id": 1n,
		summary: {},
	});
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "fresh-expired-history",
		allowFreshStartWithIncompleteHistory: true,
	});
	const context = sinkContext({ checkpointingEnabled: true });
	assert.equal(await sink.restoreState(context), undefined);
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);

	const committed = await sink.commitCheckpoint(barrier, committable, context);

	assert.equal(committed.recordsCommitted, 1n);
	assert.equal(
		table.metadata["current-snapshot-id"],
		committable.staged[0].snapshotId,
	);
	release.resolve();
	await writing;
});

/** A table whose only retained snapshot has an expired parent. */
function createExpiredHistoryTable() {
	return createLocalTable({
		"snapshot-id": 2n,
		"parent-snapshot-id": 1n,
		summary: {},
	});
}

/** The WAP IDs published on the main branch, newest first. */
function publishedWapIds(table) {
	const snapshots = new Map(
		table.metadata.snapshots.map((snapshot) => [
			BigInt(snapshot["snapshot-id"]),
			snapshot,
		]),
	);
	const published = [];
	let current = table.metadata["current-snapshot-id"];
	while (current !== null && current !== undefined) {
		const snapshot = snapshots.get(BigInt(current));
		if (!snapshot) break;
		const wapId =
			snapshot.summary?.["published-wap-id"] ?? snapshot.summary?.["wap.id"];
		if (wapId) published.push(wapId);
		current = snapshot["parent-snapshot-id"];
	}
	return published;
}

/** Stage checkpoint 1 of a fresh sink and return its stored committable. */
async function stageFreshCheckpoint(table, writerParallelism) {
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "fresh-replay",
		writerParallelism,
		allowFreshStartWithIncompleteHistory: true,
	});
	const context = sinkContext({ checkpointingEnabled: true });
	assert.equal(await sink.restoreState(context), undefined);
	const write = startCheckpointedSinkWrite(sink, context, [
		{ id: 1 },
		{ id: 2 },
	]);
	await write.ready;
	const barrier = checkpointBarrier(1);
	const committable = structuredClone(
		await sink.prepareCheckpoint(barrier, context),
	);
	return { sink, context, barrier, committable, write };
}

/** Restore a new sink instance and replay the pending checkpoint 1 commit. */
async function replayFreshCheckpoint(table, writerParallelism, staged) {
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "fresh-replay",
		writerParallelism,
		allowFreshStartWithIncompleteHistory: true,
	});
	const context = sinkContext({
		checkpointingEnabled: true,
		hasPendingCheckpointCommit: true,
		restoredCheckpointId: 1n,
	});
	await sink.restoreState(context);
	return sink.commitCheckpoint(staged.barrier, staged.committable, context);
}

test("a fresh sink replays its first checkpoint after ancestry has expired", async () => {
	for (const writerParallelism of [1, 2]) {
		for (const publishedBeforeCrash of [false, true]) {
			const label = `writers=${writerParallelism} published=${publishedBeforeCrash}`;
			const table = createExpiredHistoryTable();
			const staged = await stageFreshCheckpoint(table, writerParallelism);
			const wapIds = staged.committable.staged.map(({ wapId }) => wapId);
			if (publishedBeforeCrash) {
				await staged.sink.commitCheckpoint(
					staged.barrier,
					staged.committable,
					staged.context,
				);
				// Another writer commits on top before the job recovers.
				await table.transaction(({ table: current }) =>
					current.append([{ id: 99 }]),
				);
			}
			staged.write.release.resolve();
			await staged.write.writing;

			const committed = await replayFreshCheckpoint(
				table,
				writerParallelism,
				staged,
			);

			assert.equal(committed.checkpointId, 1n, label);
			assert.equal(committed.recordsCommitted, 2n, label);
			assert.deepEqual(
				publishedWapIds(table).sort(),
				[...wapIds].sort(),
				`${label}: each writer is published exactly once`,
			);
		}
	}
});

test("a fresh sink retries a conflicting first publication after ancestry has expired", async () => {
	const table = createExpiredHistoryTable();
	const transaction = table.transaction.bind(table);
	let transactions = 0;
	table.transaction = async (work, options) => {
		transactions += 1;
		// Transactions 1 and 2 stage the two writers; 3 publishes them.
		if (transactions === 3) {
			throw Object.assign(new Error("concurrent commit"), {
				code: "COMMIT_CONFLICT",
			});
		}
		return transaction(work, options);
	};
	const staged = await stageFreshCheckpoint(table, 2);

	const committed = await staged.sink.commitCheckpoint(
		staged.barrier,
		staged.committable,
		staged.context,
	);

	assert.equal(transactions, 4);
	assert.equal(committed.recordsCommitted, 2n);
	assert.deepEqual(
		publishedWapIds(table).sort(),
		staged.committable.staged.map(({ wapId }) => wapId).sort(),
	);
	staged.write.release.resolve();
	await staged.write.writing;
});

test("a fresh sink does not replay its first checkpoint when expiry hides where it was staged", async () => {
	const expire = (table, snapshotId) => {
		const index = table.metadata.snapshots.findIndex(
			(snapshot) => BigInt(snapshot["snapshot-id"]) === BigInt(snapshotId),
		);
		assert.notEqual(index, -1);
		table.metadata.snapshots.splice(index, 1);
	};
	const appendOther = (table, id) =>
		table.transaction(({ table: current }) => current.append([{ id }]));
	// Each scenario hides whether a writer was published before the crash.
	const scenarios = [
		{
			name: "the snapshot the batch was staged on expired",
			createTable: createExpiredHistoryTable,
			async expireAfterStaging(table) {
				await appendOther(table, 99);
				expire(table, 2n);
			},
		},
		{
			name: "the staged snapshot expired",
			createTable: createExpiredHistoryTable,
			async expireAfterStaging(table, staged) {
				expire(table, staged.committable.staged[0].snapshotId);
			},
		},
		{
			name: "the batch was staged on an empty branch",
			createTable: () => createLocalTable(),
			async expireAfterStaging(table) {
				await appendOther(table, 98);
				const [first] = table.metadata.snapshots.filter(
					(snapshot) => !snapshot.summary["wap.id"],
				);
				await appendOther(table, 99);
				expire(table, first["snapshot-id"]);
			},
		},
	];
	for (const scenario of scenarios) {
		for (const writerParallelism of [1, 2]) {
			const label = `${scenario.name}, writers=${writerParallelism}`;
			const table = scenario.createTable();
			const staged = await stageFreshCheckpoint(table, writerParallelism);
			staged.write.release.resolve();
			await staged.write.writing;
			await scenario.expireAfterStaging(table, staged);

			await assert.rejects(
				replayFreshCheckpoint(table, writerParallelism, staged),
				IncompleteIcebergSinkCheckpointHistoryError,
				label,
			);
			assert.deepEqual(publishedWapIds(table), [], label);
		}
	}
});

test("REST checkpointed sink stages and transactionally publishes checkpointed rows", async () => {
	const catalog = createRestCatalog();
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "rest-job",
		sinkId: "rest-sink",
		writeOptions: { format: "avro" },
	});
	const context = sinkContext({
		sinkName: sink.name,
		checkpointingEnabled: true,
	});
	await sink.restoreState(context);
	const atBarrier = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			atBarrier.resolve();
			await release.promise;
		})(),
		context,
	);
	await atBarrier.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);
	assert.equal(catalog.table.metadata["current-snapshot-id"], null);
	const result = await sink.commitCheckpoint(barrier, committable, context);
	assert.deepEqual(result, {
		jobId: "rest-job",
		sinkId: "rest-sink",
		checkpointId: 1n,
		recordsCommitted: 1n,
	});
	assert.ok(
		catalog.calls.some(
			([kind, identifier]) =>
				kind === "transaction" && identifier === "db.events",
		),
	);
	assert.equal(
		catalog.table.metadata["current-snapshot-id"],
		committable.staged[0].snapshotId,
	);
	release.resolve();
	assert.equal((await writing).recordsCommitted, 1n);
});

test("REST checkpointed sink publishes grouped writers in one transaction", async () => {
	const catalog = createRestCatalog();
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "rest-job",
		sinkId: "parallel-rest",
		writerParallelism: 2,
	});
	const context = sinkContext({
		sinkName: sink.name,
		checkpointingEnabled: true,
	});
	await sink.restoreState(context);
	const atBarrier = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			for (const id of [4, 1, 3, 2]) {
				yield { value: { id }, timestamp: id };
			}
			atBarrier.resolve();
			await release.promise;
		})(),
		context,
	);
	await atBarrier.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);
	assert.equal(committable.staged.length, 2);
	const result = await sink.commitCheckpoint(barrier, committable, context);
	assert.equal(result.recordsCommitted, 4n);
	assert.equal(catalog.table.metadata.snapshots.length, 3);
	assert.equal(
		catalog.table.metadata.snapshots.filter(
			({ summary }) => summary?.["published-wap-id"] !== undefined,
		).length,
		1,
	);
	assert.ok(catalog.calls.some(([kind]) => kind === "transaction"));
	const publishedSnapshot = catalog.table.metadata["current-snapshot-id"];
	assert.notEqual(publishedSnapshot, null);
	assert.deepEqual(
		await sink.commitCheckpoint(barrier, committable, context),
		result,
	);
	assert.equal(
		catalog.table.metadata["current-snapshot-id"],
		publishedSnapshot,
	);
	release.resolve();
	await writing;
});

test("REST grouped publication handles missing cherry-pick and unknown outcomes", async () => {
	const unsupported = createRestCatalog();
	const originalUnsupportedTransaction =
		unsupported.transaction.bind(unsupported);
	unsupported.transaction = (identifier, work, options) =>
		originalUnsupportedTransaction(
			identifier,
			(transaction) =>
				work({
					table: transaction.table,
					append: transaction.append,
				}),
			options,
		);
	const unsupportedSink = restIcebergCheckpointedAppendSink(
		unsupported,
		"db.events",
		{ jobId: "rest-job", sinkId: "no-cherry-pick", writerParallelism: 2 },
	);
	const unsupportedContext = sinkContext({
		sinkName: unsupportedSink.name,
		checkpointingEnabled: true,
	});
	await unsupportedSink.restoreState(unsupportedContext);
	const unsupportedReady = deferred();
	const unsupportedRelease = deferred();
	const unsupportedWriting = unsupportedSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			yield { value: { id: 2 }, timestamp: 2 };
			unsupportedReady.resolve();
			await unsupportedRelease.promise;
		})(),
		unsupportedContext,
	);
	await unsupportedReady.promise;
	const unsupportedBarrier = checkpointBarrier(1);
	const unsupportedCommittable = await unsupportedSink.prepareCheckpoint(
		unsupportedBarrier,
		unsupportedContext,
	);
	await assert.rejects(
		unsupportedSink.commitCheckpoint(
			unsupportedBarrier,
			unsupportedCommittable,
			unsupportedContext,
		),
		/transactional cherry-pick support/u,
	);
	unsupportedRelease.resolve();
	await unsupportedWriting;

	const catalog = createRestCatalog();
	const originalTransaction = catalog.transaction.bind(catalog);
	let transactions = 0;
	catalog.transaction = async (identifier, work, options) => {
		transactions += 1;
		const result = await originalTransaction(identifier, work, options);
		if (transactions === 3) {
			throw Object.assign(new Error("publication acknowledgement lost"), {
				status: 409,
			});
		}
		return result;
	};
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "rest-job",
		sinkId: "unknown-group-outcome",
		writerParallelism: 2,
		retries: 1,
	});
	const context = sinkContext({
		sinkName: sink.name,
		checkpointingEnabled: true,
	});
	await sink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			for (const id of [2, 1]) yield { value: { id }, timestamp: id };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);
	assert.equal(committable.staged.length, 2);
	const committed = await sink.commitCheckpoint(barrier, committable, context);
	assert.equal(committed.recordsCommitted, 2n);
	assert.equal(transactions, 4);
	assert.notEqual(catalog.table.metadata["current-snapshot-id"], null);
	release.resolve();
	await writing;
});

test("REST grouped publication recovers lost responses and rejects unpublished transactions", async () => {
	const catalog = createRestCatalog();
	const originalTransaction = catalog.transaction.bind(catalog);
	let transactions = 0;
	catalog.transaction = async (identifier, work, options) => {
		transactions += 1;
		const result = await originalTransaction(identifier, work, options);
		if (transactions === 3) {
			throw new Error("publication acknowledgement lost");
		}
		return result;
	};
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "rest-job",
		sinkId: "lost-response-without-retry",
		writerParallelism: 2,
		retries: 0,
	});
	const context = sinkContext({
		sinkName: sink.name,
		checkpointingEnabled: true,
	});
	await sink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			yield { value: { id: 2 }, timestamp: 2 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await sink.prepareCheckpoint(barrier, context);
	const committed = await sink.commitCheckpoint(barrier, committable, context);
	assert.equal(committed.recordsCommitted, 2n);
	assert.equal(transactions, 3);
	release.resolve();
	await writing;

	const unpublished = createRestCatalog();
	const underlyingTransaction = unpublished.transaction.bind(unpublished);
	unpublished.transaction = (identifier, work, options) =>
		underlyingTransaction(
			identifier,
			(transaction) =>
				work({
					...transaction,
					async cherryPick() {},
				}),
			options,
		);
	const unpublishedSink = restIcebergCheckpointedAppendSink(
		unpublished,
		"db.events",
		{ jobId: "rest-job", sinkId: "unpublished-group", writerParallelism: 2 },
	);
	const unpublishedContext = sinkContext({
		sinkName: unpublishedSink.name,
		checkpointingEnabled: true,
	});
	await unpublishedSink.restoreState(unpublishedContext);
	const unpublishedReady = deferred();
	const unpublishedRelease = deferred();
	const unpublishedWriting = unpublishedSink.write(
		(async function* () {
			yield { value: { id: 3 }, timestamp: 3 };
			yield { value: { id: 4 }, timestamp: 4 };
			unpublishedReady.resolve();
			await unpublishedRelease.promise;
		})(),
		unpublishedContext,
	);
	await unpublishedReady.promise;
	const unpublishedBarrier = checkpointBarrier(1);
	const unpublishedCommittable = await unpublishedSink.prepareCheckpoint(
		unpublishedBarrier,
		unpublishedContext,
	);
	await assert.rejects(
		unpublishedSink.commitCheckpoint(
			unpublishedBarrier,
			unpublishedCommittable,
			unpublishedContext,
		),
		/did not publish checkpoint/u,
	);
	unpublishedRelease.resolve();
	await unpublishedWriting;
});

test("checkpointed sink refuses a fresh writer against existing table progress", async () => {
	const table = createLocalTable();
	const options = { jobId: "job", sinkId: "existing-progress" };
	const firstSink = icebergCheckpointedAppendSink(table, options);
	const firstContext = sinkContext({ checkpointingEnabled: true });
	await firstSink.restoreState(firstContext);
	const firstReady = deferred();
	const firstRelease = deferred();
	const firstWriting = firstSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			firstReady.resolve();
			await firstRelease.promise;
		})(),
		firstContext,
	);
	await firstReady.promise;
	const firstBarrier = checkpointBarrier(1);
	const firstCommittable = await firstSink.prepareCheckpoint(
		firstBarrier,
		firstContext,
	);
	await firstSink.commitCheckpoint(
		firstBarrier,
		firstCommittable,
		firstContext,
	);
	firstRelease.resolve();
	await firstWriting;

	const freshSink = icebergCheckpointedAppendSink(table, options);
	const freshContext = sinkContext({
		executionId: "fresh-execution",
		checkpointingEnabled: true,
	});
	const freshReady = deferred();
	const freshRelease = deferred();
	const freshWriting = freshSink.write(
		(async function* () {
			yield { value: { id: 2 }, timestamp: 2 };
			freshReady.resolve();
			await freshRelease.promise;
		})(),
		freshContext,
	);
	await freshReady.promise;
	const freshBarrier = checkpointBarrier(2);
	const freshCommittable = await freshSink.prepareCheckpoint(
		freshBarrier,
		freshContext,
	);
	await assert.rejects(
		freshSink.commitCheckpoint(freshBarrier, freshCommittable, freshContext),
		/no restored checkpoint state/u,
	);
	freshRelease.resolve();
	await freshWriting;
});

test("REST checkpointed sink uses non-checkpointed batches and validates required options", async () => {
	const catalog = createRestCatalog();
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "rest-job",
		sinkId: "batch-sink",
		checkpointEveryRecords: 2,
	});
	const context = sinkContext({ sinkName: sink.name });
	await sink.restoreState(context);
	const result = await sink.write(
		records([{ id: 1 }, { id: 2 }, { id: 3 }]),
		context,
	);
	assert.equal(result.checkpointId, 2n);
	assert.equal(result.recordsCommitted, 3n);
	assert.ok(catalog.calls.some(([kind]) => kind === "transaction"));
	assert.throws(
		() => icebergCheckpointedAppendSink({}, { jobId: "", sinkId: "sink" }),
		/require jobId and sinkId/u,
	);
	assert.throws(
		() =>
			icebergCheckpointedAppendSink(
				{},
				{ jobId: "job", sinkId: "sink", checkpointEveryRecords: 0 },
			),
		/checkpointEveryRecords/u,
	);
	assert.throws(
		() =>
			icebergCheckpointedAppendSink(
				{},
				{ jobId: "job", sinkId: "sink", retries: -1 },
			),
		/retries/u,
	);
	assert.throws(
		() =>
			icebergCheckpointedAppendSink(
				{},
				{ jobId: "job", sinkId: "sink", branch: "" },
			),
		/require a branch name/u,
	);
	assert.throws(
		() =>
			icebergCheckpointedAppendSink(
				{},
				{ jobId: "job", sinkId: "sink", writerParallelism: 0 },
			),
		/writerParallelism/u,
	);
	assert.throws(
		() =>
			icebergCheckpointedAppendSink(
				{},
				{
					jobId: "job",
					sinkId: "sink",
					allowFreshStartWithIncompleteHistory: "yes",
				},
			),
		/must be a boolean/u,
	);
});

test("REST batch retries recover an append committed before a conflict response", async () => {
	const catalog = createRestCatalog();
	const originalTransaction = catalog.transaction.bind(catalog);
	let transactions = 0;
	catalog.transaction = async (identifier, work, options) => {
		transactions += 1;
		const result = await originalTransaction(identifier, work, options);
		if (transactions === 1) {
			throw Object.assign(new Error("REST commit response lost"), {
				code: "COMMIT_CONFLICT",
			});
		}
		return result;
	};
	const sink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "rest-job",
		sinkId: "rest-unknown-batch",
		checkpointEveryRecords: 1,
		retries: 1,
	});
	const context = sinkContext({ sinkName: sink.name });
	await sink.restoreState(context);
	const result = await sink.write(records([{ id: 8 }]), context);

	assert.equal(result.checkpointId, 1n);
	assert.equal(result.recordsCommitted, 1n);
	assert.equal(transactions, 2);
	assert.equal(catalog.table.metadata.snapshots.length, 1);
});

test("local batch retries recover an append committed before a conflict response", async () => {
	const table = createLocalTable();
	const originalTransaction = table.transaction.bind(table);
	let transactions = 0;
	table.transaction = async (work, options) => {
		transactions += 1;
		const result = await originalTransaction(work, options);
		if (transactions === 1) {
			throw Object.assign(new Error("local commit response lost"), {
				code: "COMMIT_CONFLICT",
			});
		}
		return result;
	};
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "local-unknown-batch",
		checkpointEveryRecords: 1,
		retries: 1,
	});
	const context = sinkContext({ sinkName: sink.name });
	await sink.restoreState(context);
	const result = await sink.write(records([{ id: 8 }]), context);

	assert.equal(result.checkpointId, 1n);
	assert.equal(result.recordsCommitted, 1n);
	assert.equal(transactions, 2);
	assert.equal(table.metadata.snapshots.length, 1);
});

test("local and REST batches stop after retryable conflicts exhaust their retries", async () => {
	const localTable = createLocalTable();
	let localTransactions = 0;
	localTable.transaction = async () => {
		localTransactions += 1;
		throw Object.assign(new Error("local conflict exhausted"), {
			status: 409,
		});
	};
	const localSink = icebergCheckpointedAppendSink(localTable, {
		jobId: "job",
		sinkId: "local-conflict-exhausted",
		checkpointEveryRecords: 1,
		retries: 0,
	});
	const localContext = sinkContext();
	await localSink.restoreState(localContext);
	await assert.rejects(
		localSink.write(records([{ id: 1 }]), localContext),
		/local conflict exhausted/u,
	);
	assert.equal(localTransactions, 1);

	const catalog = createRestCatalog();
	let restTransactions = 0;
	catalog.transaction = async () => {
		restTransactions += 1;
		throw Object.assign(new Error("REST conflict exhausted"), {
			status: 409,
		});
	};
	const restSink = restIcebergCheckpointedAppendSink(catalog, "db.events", {
		jobId: "rest-job",
		sinkId: "rest-conflict-exhausted",
		checkpointEveryRecords: 1,
		retries: 0,
	});
	const restContext = sinkContext({ sinkName: restSink.name });
	await restSink.restoreState(restContext);
	await assert.rejects(
		restSink.write(records([{ id: 1 }]), restContext),
		/REST conflict exhausted/u,
	);
	assert.equal(restTransactions, 1);
});

test("checkpointed sinks preserve failures thrown as primitive values", async () => {
	const table = createLocalTable();
	table.transaction = async () => {
		throw "primitive transaction failure";
	};
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "primitive-failure",
		checkpointEveryRecords: 1,
	});
	const context = sinkContext();
	await sink.restoreState(context);

	await assert.rejects(
		sink.write(records([{ id: 1 }]), context),
		(error) => error === "primitive transaction failure",
	);
});

test("retry delay preserves an abort that arrives while its listener is installed", async () => {
	const table = createLocalTable();
	let attempts = 0;
	table.transaction = async () => {
		attempts += 1;
		throw Object.assign(new Error("temporary conflict"), { status: 409 });
	};
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "retry-abort-race",
		checkpointEveryRecords: 1,
		retries: 2,
	});
	const controller = new AbortController();
	const signal = {
		get aborted() {
			return controller.signal.aborted;
		},
		get reason() {
			return controller.signal.reason;
		},
		throwIfAborted() {
			controller.signal.throwIfAborted();
		},
		addEventListener(type, listener, options) {
			controller.signal.addEventListener(type, listener, options);
			if (type === "abort" && !controller.signal.aborted) {
				controller.abort(new Error("abort during retry listener registration"));
			}
		},
		removeEventListener(type, listener) {
			controller.signal.removeEventListener(type, listener);
		},
	};
	const context = sinkContext({ signal });
	await sink.restoreState(context);

	await assert.rejects(
		sink.write(records([{ id: 1 }]), context),
		/abort during retry listener registration/u,
	);
	assert.equal(attempts, 1);
});

test("local sinks preserve non-retryable append and publication failures", async () => {
	const appendFailure = new Error("local append rejected");
	const appendTable = createLocalTable();
	appendTable.transaction = async () => {
		throw appendFailure;
	};
	const appendSink = icebergCheckpointedAppendSink(appendTable, {
		jobId: "job",
		sinkId: "non-retryable-append",
		checkpointEveryRecords: 1,
		retries: 0,
	});
	const appendContext = sinkContext();
	await appendSink.restoreState(appendContext);
	await assert.rejects(
		appendSink.write(records([{ id: 1 }]), appendContext),
		(error) => error === appendFailure,
	);
	assert.equal(appendTable.metadata.snapshots.length, 0);

	const publicationFailure = new Error("local publication rejected");
	const publishTable = createLocalTable();
	publishTable.cherryPick = async () => {
		throw publicationFailure;
	};
	const publishSink = icebergCheckpointedAppendSink(publishTable, {
		jobId: "job",
		sinkId: "non-retryable-publish",
	});
	const context = sinkContext({ checkpointingEnabled: true });
	await publishSink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = publishSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await publishSink.prepareCheckpoint(barrier, context);
	await assert.rejects(
		publishSink.commitCheckpoint(barrier, committable, context),
		(error) => error === publicationFailure,
	);
	assert.equal(publishTable.metadata["current-snapshot-id"], null);
	release.resolve();
	await writing;
});

test("REST sinks preserve non-retryable append and publication failures", async () => {
	const appendFailure = new Error("REST append rejected");
	const appendCatalog = createRestCatalog();
	appendCatalog.transaction = async () => {
		throw appendFailure;
	};
	const appendSink = restIcebergCheckpointedAppendSink(
		appendCatalog,
		"db.events",
		{
			jobId: "job",
			sinkId: "rest-non-retryable-append",
			checkpointEveryRecords: 1,
			retries: 0,
		},
	);
	const appendContext = sinkContext({ sinkName: appendSink.name });
	await appendSink.restoreState(appendContext);
	await assert.rejects(
		appendSink.write(records([{ id: 1 }]), appendContext),
		(error) => error === appendFailure,
	);
	assert.equal(appendCatalog.table.metadata.snapshots.length, 0);

	const publicationFailure = new Error("REST publication rejected");
	const publishCatalog = createRestCatalog();
	publishCatalog.cherryPick = async () => {
		throw publicationFailure;
	};
	const publishSink = restIcebergCheckpointedAppendSink(
		publishCatalog,
		"db.events",
		{ jobId: "job", sinkId: "rest-non-retryable-publish" },
	);
	const context = sinkContext({
		sinkName: publishSink.name,
		checkpointingEnabled: true,
	});
	await publishSink.restoreState(context);
	const ready = deferred();
	const release = deferred();
	const writing = publishSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			ready.resolve();
			await release.promise;
		})(),
		context,
	);
	await ready.promise;
	const barrier = checkpointBarrier(1);
	const committable = await publishSink.prepareCheckpoint(barrier, context);
	await assert.rejects(
		publishSink.commitCheckpoint(barrier, committable, context),
		(error) => error === publicationFailure,
	);
	assert.equal(publishCatalog.table.metadata["current-snapshot-id"], null);
	release.resolve();
	await writing;
});

test("grouped publishers preserve non-retryable transaction failures", async () => {
	const localFailure = new Error("local grouped transaction rejected");
	const localTable = createLocalTable();
	const originalLocalTransaction = localTable.transaction.bind(localTable);
	let localTransactions = 0;
	localTable.transaction = async (work, options) => {
		localTransactions += 1;
		if (localTransactions === 3) throw localFailure;
		return originalLocalTransaction(work, options);
	};
	const localSink = icebergCheckpointedAppendSink(localTable, {
		jobId: "job",
		sinkId: "local-group-failure",
		writerParallelism: 2,
		retries: 0,
	});
	const localContext = sinkContext({ checkpointingEnabled: true });
	await localSink.restoreState(localContext);
	const localReady = deferred();
	const localRelease = deferred();
	const localWriting = localSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			yield { value: { id: 2 }, timestamp: 2 };
			localReady.resolve();
			await localRelease.promise;
		})(),
		localContext,
	);
	await localReady.promise;
	const localBarrier = checkpointBarrier(1);
	const localCommittable = await localSink.prepareCheckpoint(
		localBarrier,
		localContext,
	);
	await assert.rejects(
		localSink.commitCheckpoint(localBarrier, localCommittable, localContext),
		(error) => error === localFailure,
	);
	assert.equal(localTransactions, 3);
	localRelease.resolve();
	await localWriting;

	const restFailure = new Error("REST grouped transaction rejected");
	const restCatalog = createRestCatalog();
	const originalRestTransaction = restCatalog.transaction.bind(restCatalog);
	let restTransactions = 0;
	restCatalog.transaction = async (identifier, work, options) => {
		restTransactions += 1;
		if (restTransactions === 3) throw restFailure;
		return originalRestTransaction(identifier, work, options);
	};
	const restSink = restIcebergCheckpointedAppendSink(restCatalog, "db.events", {
		jobId: "job",
		sinkId: "rest-group-failure",
		writerParallelism: 2,
		retries: 0,
	});
	const restContext = sinkContext({
		sinkName: restSink.name,
		checkpointingEnabled: true,
	});
	await restSink.restoreState(restContext);
	const restReady = deferred();
	const restRelease = deferred();
	const restWriting = restSink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: 1 };
			yield { value: { id: 2 }, timestamp: 2 };
			restReady.resolve();
			await restRelease.promise;
		})(),
		restContext,
	);
	await restReady.promise;
	const restBarrier = checkpointBarrier(1);
	const restCommittable = await restSink.prepareCheckpoint(
		restBarrier,
		restContext,
	);
	await assert.rejects(
		restSink.commitCheckpoint(restBarrier, restCommittable, restContext),
		(error) => error === restFailure,
	);
	assert.equal(restTransactions, 3);
	restRelease.resolve();
	await restWriting;
});

test("append sinks forward values and reject graph checkpointing before any append", async () => {
	const localCalls = [];
	const restCalls = [];
	const local = icebergAppendSink(
		{
			async append(rows, options) {
				const values = [];
				for await (const value of rows) values.push(value);
				localCalls.push({ values, options });
				return values.length;
			},
		},
		{ fileFormat: "parquet" },
	);
	const rest = restIcebergAppendSink(
		{
			async append(identifier, rows, options) {
				const values = [];
				for await (const value of rows) values.push(value);
				restCalls.push({ identifier, values, options });
			},
		},
		"db.events",
		{ branch: "main" },
	);
	assert.equal(await local.write(records([{ id: 1 }]), sinkContext()), 1);
	await rest.write(records([{ id: 2 }]), sinkContext());
	assert.deepEqual(localCalls[0]?.values, [{ id: 1 }]);
	assert.deepEqual(restCalls[0], {
		identifier: "db.events",
		values: [{ id: 2 }],
		options: { branch: "main" },
	});
	const beforeLocal = localCalls.length;
	const beforeRest = restCalls.length;
	const checkpointedContext = sinkContext({ checkpointingEnabled: true });
	await assert.rejects(
		local.write(records([{ id: 3 }]), checkpointedContext),
		/checkpointed Iceberg sink/u,
	);
	await assert.rejects(
		rest.write(records([{ id: 4 }]), checkpointedContext),
		/checkpointed Iceberg sink/u,
	);
	assert.equal(localCalls.length, beforeLocal);
	assert.equal(restCalls.length, beforeRest);
});

test("an uncheckpointed rerun with the same IDs fails instead of skipping batches", async () => {
	const table = createLocalTable();
	const options = { jobId: "rerun", sinkId: "sink", checkpointEveryRecords: 2 };
	const ids = (values) => records(values.map((id) => ({ id })));

	assert.deepEqual(
		await icebergCheckpointedAppendSink(table, options).write(
			ids([1, 2, 3, 4]),
			sinkContext({ executionId: "first" }),
		),
		{ jobId: "rerun", sinkId: "sink", checkpointId: 2n, recordsCommitted: 4n },
	);
	const snapshotsAfterFirstRun = table.metadata.snapshots.length;

	// The second run numbers its batches from 1 again. Before, its first
	// batch looked already committed by the stored progress and was skipped.
	await assert.rejects(
		icebergCheckpointedAppendSink(table, options).write(
			ids([5, 6, 7, 8, 9, 10]),
			sinkContext({ executionId: "second" }),
		),
		/already has progress for job rerun and sink sink at checkpoint 2.*use a new sinkId/su,
	);
	assert.equal(table.metadata.snapshots.length, snapshotsAfterFirstRun);

	assert.deepEqual(
		await icebergCheckpointedAppendSink(table, {
			...options,
			sinkId: "other-sink",
		}).write(ids([5, 6, 7]), sinkContext({ executionId: "third" })),
		{
			jobId: "rerun",
			sinkId: "other-sink",
			checkpointId: 2n,
			recordsCommitted: 3n,
		},
	);
});

test("published writers prove a checkpoint after the prior checkpoint expires", async () => {
	for (const writerParallelism of [1, 2]) {
		const options = { jobId: "job", sinkId: "sink", writerParallelism };
		const table = createLocalTable();
		const sink = icebergCheckpointedAppendSink(table, options);
		const ctx = sinkContext({ checkpointingEnabled: true });
		const first = startCheckpointedSinkWrite(sink, ctx, [{ id: 1 }]);
		await first.ready;
		const barrier = checkpointBarrier(1);
		const prior = await sink.commitCheckpoint(
			barrier,
			await sink.prepareCheckpoint(barrier, ctx),
			ctx,
		);
		first.release.resolve();
		await first.writing;
		const secondCtx = sinkContext({
			...ctx,
			restoredCheckpointId: 1n,
			restoredState: new Map([[sink.stateKey, prior]]),
		});
		await sink.restoreState(secondCtx);
		const oldHead = table.metadata["current-snapshot-id"];
		await table.transaction(({ table: current }) =>
			current.append([{ id: 99 }]),
		);
		table.metadata.snapshots = table.metadata.snapshots.filter(
			(s) => s["snapshot-id"] !== oldHead,
		);
		const second = startCheckpointedSinkWrite(sink, secondCtx, [
			{ id: 2 },
			{ id: 3 },
		]);
		await second.ready;
		const next = checkpointBarrier(2);
		const batch = await sink.prepareCheckpoint(next, secondCtx);
		try {
			const result = await sink.commitCheckpoint(next, batch, secondCtx);
			assert.equal(result.checkpointId, 2n);
			const replay = icebergCheckpointedAppendSink(table, options);
			const recovery = {
				...secondCtx,
				restoredCheckpointId: 2n,
				hasPendingCheckpointCommit: true,
			};
			await replay.restoreState(recovery);
			const head = table.metadata["current-snapshot-id"];
			assert.deepEqual(
				await replay.commitCheckpoint(next, batch, recovery),
				result,
			);
			assert.equal(table.metadata["current-snapshot-id"], head);
			if (writerParallelism === 2) {
				const parent = table.metadata.snapshots.find(
					(s) => s["snapshot-id"] === head,
				)["parent-snapshot-id"];
				table.metadata.snapshots = table.metadata.snapshots.filter(
					(s) => s["snapshot-id"] !== parent,
				);
				await assert.rejects(
					replay.commitCheckpoint(next, batch, recovery),
					/has not published expected WAP writer/u,
				);
				assert.equal(table.metadata["current-snapshot-id"], head);
			}
		} finally {
			second.release.resolve();
			await second.writing;
		}
	}
});
