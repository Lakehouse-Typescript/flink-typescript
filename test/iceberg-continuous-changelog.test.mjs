import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	icebergTableContinuousChangelogSource,
	icebergTableContinuousAppendSource,
	restIcebergContinuousChangelogSource,
} from "../dist/iceberg/index.js";

const context = () => ({
	signal: AbortSignal.timeout(10000),
	checkpointingEnabled: true,
});
const next = async (iterator) => (await iterator.next()).value;
const checkpoint = { kind: "checkpoint" };

test("continuous changelog replays interrupted REST snapshots and checkpoints empty ranges", async () => {
	const calls = [];
	const metadata = {
		refs: { audit: { type: "branch", "snapshot-id": 3n } },
		snapshots: [
			{ "snapshot-id": 1n },
			{ "snapshot-id": 2n, "parent-snapshot-id": 1n },
			{ "snapshot-id": 3n, "parent-snapshot-id": 2n },
		],
	};
	const catalog = {
		async loadTable(id, options) {
			assert.equal(id, "orders");
			assert.equal(options.snapshots, "all");
			assert.ok(options.signal instanceof AbortSignal);
			return { metadata };
		},
		async *scanChanges(id, options) {
			assert.equal(id, "orders");
			assert.equal(options.branch, "audit");
			assert.equal(options.computeUpdates, true);
			assert.ok(options.signal instanceof AbortSignal);
			calls.push([options.fromSnapshotExclusive, options.toSnapshot]);
			if (options.toSnapshot === 2n) {
				yield { type: "UPDATE_BEFORE", row: { id: 1 } };
				yield { type: "UPDATE_AFTER", row: { id: 1 } };
			}
		},
	};
	const makeSource = () =>
		restIcebergContinuousChangelogSource(catalog, "orders", {
			branch: "audit",
			startingStrategy: { snapshotId: 1n },
			maxSnapshotsPerPoll: 1,
			scanOptions: { computeUpdates: true },
		});
	const first = makeSource();
	const stream = first.openWithCheckpoints(context());
	assert.deepEqual(await next(stream), checkpoint);
	const position = first.snapshotState();
	assert.equal((await next(stream)).value.type, "UPDATE_BEFORE");
	assert.deepEqual(first.snapshotState(), position);
	await stream.return();
	const restored = makeSource();
	await restored.restoreState(structuredClone(position));
	const resumed = restored.openWithCheckpoints(context());
	assert.deepEqual(await next(resumed), checkpoint);
	assert.equal((await next(resumed)).value.type, "UPDATE_BEFORE");
	assert.equal((await next(resumed)).value.type, "UPDATE_AFTER");
	assert.deepEqual(await next(resumed), checkpoint);
	assert.equal(restored.snapshotState().snapshotId, 2n);
	assert.deepEqual(await next(resumed), checkpoint);
	assert.equal(restored.snapshotState().snapshotId, 3n);
	await resumed.return();
	assert.deepEqual(calls, [
		[1n, 2n],
		[1n, 2n],
		[2n, 3n],
	]);
	const append = icebergTableContinuousAppendSource({}, { branch: "audit" });
	await assert.rejects(append.restoreState(position), /Invalid restored/);
	const { mode, ...oldAppend } = position;
	assert.equal(mode, "changelog");
	await assert.rejects(restored.restoreState(oldAppend), /Invalid restored/);
	await assert.rejects(
		restored.restoreState({ ...position, branch: "main" }),
		/branch/,
	);
});

test("continuous changelogs reserve scan bounds and complete each range", () => {
	for (const key of [
		"limit",
		"branch",
		"signal",
		"fromSnapshotExclusive",
		"fromSnapshotInclusive",
		"toSnapshot",
	]) {
		assert.throws(
			() =>
				icebergTableContinuousChangelogSource(
					{},
					{ scanOptions: { [key]: 1 } },
				),
			new RegExp(key),
		);
	}
});

let iceberg;
try {
	iceberg = await import("iceberg-typescript/table");
} catch (error) {
	if (error?.code !== "ERR_MODULE_NOT_FOUND") throw error;
}

test("a local Iceberg feed resumes on a new handle and follows updates and deletes", {
	skip: !iceberg,
}, async (t) => {
	const id = 9_007_199_254_740_993n;
	const directory = await mkdtemp(join(tmpdir(), "flink-change-stream-"));
	t.after(() => rm(directory, { recursive: true, force: true }));
	let table = await iceberg.LocalTable.create(
		directory,
		{
			type: "struct",
			"schema-id": 0,
			"identifier-field-ids": [1],
			fields: [
				{ id: 1, name: "id", type: "long", required: true },
				{ id: 2, name: "label", type: "string", required: false },
			],
		},
		{ formatVersion: 2 },
	);
	table = await table.append([{ id, label: "first" }]);
	const options = {
		startingStrategy: "earliest",
		maxSnapshotsPerPoll: 1,
		scanOptions: { computeUpdates: true },
	};
	const first = icebergTableContinuousChangelogSource(table, options);
	const iterator = first.openWithCheckpoints(context());
	assert.deepEqual(await next(iterator), checkpoint);
	assert.equal((await next(iterator)).value.type, "INSERT");
	assert.deepEqual(await next(iterator), checkpoint);
	const saved = first.snapshotState();
	await iterator.return();
	table = await table.mergeInto([{ id, label: "second" }], {
		keys: ["id"],
	});
	const restarted = icebergTableContinuousChangelogSource(
		await iceberg.LocalTable.open(directory),
		options,
	);
	await restarted.restoreState(saved);
	const stream = restarted.openWithCheckpoints(context());
	assert.deepEqual(await next(stream), checkpoint);
	const before = (await next(stream)).value;
	const after = (await next(stream)).value;
	assert.deepEqual(
		[before.type, before.row.label, after.type, after.row.label],
		["UPDATE_BEFORE", "first", "UPDATE_AFTER", "second"],
	);
	assert.deepEqual(await next(stream), checkpoint);
	const deletion = await table.deleteWhere({
		op: "eq",
		column: "id",
		value: id,
	});
	const deleted = (await next(stream)).value;
	assert.deepEqual(
		[deleted.type, deleted.row.id, deleted.row.label],
		["DELETE", id, "second"],
	);
	assert.equal(
		restarted.snapshotState().snapshotId,
		table.metadata["current-snapshot-id"],
	);
	assert.deepEqual(await next(stream), checkpoint);
	assert.equal(
		restarted.snapshotState().snapshotId,
		deletion.metadata["current-snapshot-id"],
	);
	await stream.return();
});
