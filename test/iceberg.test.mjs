import assert from "node:assert/strict";
import test from "node:test";
import {
	icebergAppendSink,
	icebergCheckpointedAppendSink,
	icebergScanSource,
	icebergSource,
	icebergSinkStateKey,
	IncompleteIcebergSinkCheckpointHistoryError,
	FLINK_CHECKPOINT_SUMMARY,
	readIcebergSinkCheckpoint,
	restIcebergAppendSink,
	restIcebergSource,
} from "../dist/iceberg/index.js";

const context = {
	executionId: "iceberg-1",
	jobName: "iceberg-test",
	signal: new AbortController().signal,
};

async function collect(input) {
	const values = [];
	for await (const value of input) {
		values.push(value);
	}
	return values;
}

test("wraps iterable, scan, and REST catalog sources", async () => {
	const iterableSource = icebergSource(() => [{ id: 1 }]);
	assert.deepEqual(await collect(iterableSource.open(context)), [{ id: 1 }]);
	assert.deepEqual(
		await collect(
			icebergScanSource(async function* () {
				yield { id: 2 };
			}).open(context),
		),
		[{ id: 2 }],
	);
	const calls = [];
	const source = restIcebergSource(
		{
			scan(identifier, options) {
				calls.push({ identifier, options });
				return (async function* () {
					yield { id: 3 };
				})();
			},
		},
		["warehouse", "events"],
		{ snapshotId: 7 },
	);
	assert.deepEqual(await collect(source.open(context)), [{ id: 3 }]);
	assert.deepEqual(calls, [
		{
			identifier: ["warehouse", "events"],
			options: { snapshotId: 7, signal: context.signal },
		},
	]);
});

test("appends row values to a table with its options and returns its result", async () => {
	const rows = [{ id: 1 }, { id: 2 }];
	const calls = [];
	const sink = icebergAppendSink(
		{
			async append(input, options) {
				calls.push({ rows: await collect(input), options });
				return "snapshot-1";
			},
		},
		{ branch: "main" },
	);
	assert.equal(sink.name, "Iceberg Append Sink");
	const result = await sink.write(
		(async function* () {
			yield { value: rows[0], timestamp: 10 };
			yield { value: rows[1], timestamp: 20 };
		})(),
		context,
	);
	assert.equal(result, "snapshot-1");
	assert.deepEqual(calls, [{ rows, options: { branch: "main" } }]);
});

test("appends REST rows and forwards the table identifier and options", async () => {
	const rows = [{ event: "opened" }];
	const calls = [];
	const sink = restIcebergAppendSink(
		{
			async append(identifier, input, options) {
				calls.push({ identifier, rows: await collect(input), options });
				return 1;
			},
		},
		"db.events",
		{ snapshotProperties: { source: "test" } },
	);
	assert.equal(sink.name, "REST Iceberg Append Sink");
	assert.equal(
		await sink.write(
			(async function* () {
				yield { value: rows[0], timestamp: undefined };
			})(),
			context,
		),
		1,
	);
	assert.deepEqual(calls, [
		{
			identifier: "db.events",
			rows,
			options: { snapshotProperties: { source: "test" } },
		},
	]);
});

test("loads a REST table before appending rows", async () => {
	const calls = [];
	const sink = restIcebergAppendSink(
		{
			async loadTable(identifier, options) {
				calls.push({ identifier, signal: options.signal });
				return {
					async append(rows, writeOptions) {
						calls.push({ rows: await collect(rows), options: writeOptions });
						return "snapshot-2";
					},
				};
			},
		},
		"db.events",
		{ branch: "main" },
	);
	const result = await sink.write(
		(async function* () {
			yield { value: { id: 1 }, timestamp: undefined };
		})(),
		context,
	);
	assert.equal(result, "snapshot-2");
	assert.deepEqual(calls, [
		{ identifier: "db.events", signal: context.signal },
		{ rows: [{ id: 1 }], options: { branch: "main" } },
	]);
});

test("append sinks propagate aborts before yielding the next row", async () => {
	const controller = new AbortController();
	controller.abort(new Error("append cancelled"));
	let appended = false;
	const sink = icebergAppendSink({
		async append(rows) {
			appended = true;
			return collect(rows);
		},
	});
	await assert.rejects(
		sink.write(
			(async function* () {
				yield { value: { id: 1 }, timestamp: undefined };
			})(),
			{ ...context, signal: controller.signal },
		),
		/append cancelled/u,
	);
	assert.equal(appended, true);
});

test("append sinks reject graph checkpointing before writing any rows", async () => {
	const checkpointContext = { ...context, checkpointingEnabled: true };
	let localAppends = 0;
	let restAppends = 0;
	const local = icebergAppendSink({
		async append() {
			localAppends += 1;
		},
	});
	const rest = restIcebergAppendSink(
		{
			async append() {
				restAppends += 1;
			},
		},
		"db.events",
	);
	const rows = (async function* () {
		yield { value: { id: 1 }, timestamp: undefined };
	})();

	await assert.rejects(
		local.write(rows, checkpointContext),
		/checkpointed Iceberg sink/u,
	);
	await assert.rejects(
		rest.write(rows, checkpointContext),
		/checkpointed Iceberg sink/u,
	);
	assert.equal(localAppends, 0);
	assert.equal(restAppends, 0);
});

test("checkpoint history can stop at an expired parent or reject it explicitly", () => {
	const metadata = {
		"current-snapshot-id": 3n,
		snapshots: [
			{
				"snapshot-id": 3n,
				"parent-snapshot-id": 2n,
				summary: {},
			},
		],
	};

	assert.equal(
		readIcebergSinkCheckpoint(metadata, "main", "job", "sink"),
		undefined,
	);
	assert.throws(
		() =>
			readIcebergSinkCheckpoint(metadata, "main", "job", "sink", {
				rejectIncompleteHistory: true,
			}),
		IncompleteIcebergSinkCheckpointHistoryError,
	);
});

test("Iceberg sink state keys keep main legacy and scope other branches", () => {
	assert.equal(
		icebergSinkStateKey("job", "sink"),
		icebergSinkStateKey("job", "sink", "main"),
	);
	assert.notEqual(
		icebergSinkStateKey("job", "sink", "main"),
		icebergSinkStateKey("job", "sink", "archive"),
	);
});

test("checkpointed append stages and publishes only after a barrier", async () => {
	const table = createLocalTable();
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "sink",
	});
	const sinkContext = {
		...context,
		sinkName: sink.name,
		checkpointingEnabled: true,
		restoredState: new Map(),
	};
	assert.equal(await sink.restoreState(sinkContext), undefined);

	let reachedBarrier;
	let releaseRecords;
	const atBarrier = new Promise((resolve) => {
		reachedBarrier = resolve;
	});
	const release = new Promise((resolve) => {
		releaseRecords = resolve;
	});
	const records = (async function* () {
		yield { value: { id: 1 }, timestamp: 10 };
		reachedBarrier();
		await release;
	})();
	const write = sink.write(records, sinkContext);
	await atBarrier;

	const barrier = {
		kind: "checkpoint",
		checkpointId: 1n,
		states: new Map(),
	};
	const committable = await sink.prepareCheckpoint(barrier, sinkContext);
	assert.equal(table.metadata["current-snapshot-id"], null);
	const committed = await sink.commitCheckpoint(
		barrier,
		committable,
		sinkContext,
	);
	assert.equal(committed.checkpointId, 1n);
	assert.equal(committed.recordsCommitted, 1n);
	assert.equal(table.metadata["current-snapshot-id"], 1n);

	releaseRecords();
	const result = await write;
	assert.equal(result.checkpointId, 1n);
	assert.equal(result.recordsCommitted, 1n);
});

test("checkpointed sink refuses old progress without a graph checkpoint", async () => {
	const snapshot = {
		"snapshot-id": 1n,
		"parent-snapshot-id": null,
		summary: {
			[FLINK_CHECKPOINT_SUMMARY.jobId]: "job",
			[FLINK_CHECKPOINT_SUMMARY.sinkId]: "sink",
			[FLINK_CHECKPOINT_SUMMARY.checkpointId]: "1",
			[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]: "3",
			[FLINK_CHECKPOINT_SUMMARY.version]: "1",
		},
	};
	const table = createLocalTable(snapshot);
	const sink = icebergCheckpointedAppendSink(table, {
		jobId: "job",
		sinkId: "sink",
	});
	const restored = await sink.restoreState({
		...context,
		sinkName: sink.name,
		checkpointingEnabled: false,
		restoredState: new Map(),
	});
	const sinkContext = {
		...context,
		sinkName: sink.name,
		checkpointingEnabled: false,
		restoredState: new Map([[sink.stateKey, restored]]),
	};

	await assert.rejects(
		sink.write((async function* () {})(), sinkContext),
		/requires graph checkpointing/u,
	);
});

function createLocalTable(initialSnapshot) {
	const metadata = {
		"current-snapshot-id": initialSnapshot?.["snapshot-id"] ?? null,
		snapshots: initialSnapshot ? [initialSnapshot] : [],
	};
	let nextSnapshotId = initialSnapshot
		? initialSnapshot["snapshot-id"] + 1n
		: 1n;
	const appendSnapshot = async (rows, options = {}) => {
		const values = [];
		for await (const row of rows) values.push(row);
		const snapshotId = nextSnapshotId++;
		const snapshot = {
			"snapshot-id": snapshotId,
			"parent-snapshot-id": metadata["current-snapshot-id"],
			summary: {
				...options.snapshotSummary,
				...(options.wapId && { "wap.id": options.wapId }),
				"added-records": String(values.length),
			},
		};
		metadata.snapshots.push(snapshot);
		if (!options.stageOnly) metadata["current-snapshot-id"] = snapshotId;
		return snapshotId;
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
					append: appendSnapshot,
					cherryPick: async (snapshotId) => {
						metadata["current-snapshot-id"] = snapshotId;
					},
				},
			});
		},
		async cherryPick(snapshotId) {
			metadata["current-snapshot-id"] = snapshotId;
			return table;
		},
	};
	return table;
}
