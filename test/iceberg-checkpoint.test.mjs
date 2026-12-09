import assert from "node:assert/strict";
import test from "node:test";
import {
	FLINK_CHECKPOINT_SUMMARY,
	icebergSinkCheckpointSummary,
	icebergSinkStateKey,
	icebergSinkWapId,
	IncompleteIcebergSinkCheckpointHistoryError,
	isIcebergSinkCheckpoint,
	isIcebergSinkWapIdForCheckpoint,
	readIcebergSinkWapEvidence,
	readIcebergSinkCheckpoint,
	readIcebergSinkWapAncestry,
} from "../dist/iceberg/checkpoint.js";

const checkpoint = {
	jobId: "job:one",
	sinkId: "sink/one",
	checkpointId: 4n,
	recordsCommitted: 7n,
};

function snapshot(id, parent, summary = {}) {
	return {
		"snapshot-id": BigInt(id),
		"parent-snapshot-id": parent === undefined ? null : BigInt(parent),
		summary,
	};
}

test("checkpoint summary and branch state keys preserve stable identity", () => {
	assert.deepEqual(
		icebergSinkCheckpointSummary(checkpoint, {
			note: "batch",
			[FLINK_CHECKPOINT_SUMMARY.jobId]: "override",
		}),
		{
			note: "batch",
			[FLINK_CHECKPOINT_SUMMARY.jobId]: "job:one",
			[FLINK_CHECKPOINT_SUMMARY.sinkId]: "sink/one",
			[FLINK_CHECKPOINT_SUMMARY.checkpointId]: "4",
			[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]: "7",
			[FLINK_CHECKPOINT_SUMMARY.version]: "1",
		},
	);
	assert.equal(
		icebergSinkStateKey("job:one", "sink/one"),
		"flink-typescript:job%3Aone:sink%2Fone",
	);
	assert.equal(
		icebergSinkStateKey("job:one", "sink/one", "archive/2026"),
		"flink-typescript:job%3Aone:sink%2Fone:archive%2F2026",
	);
	assert.equal(isIcebergSinkCheckpoint(checkpoint), true);
	assert.equal(
		isIcebergSinkCheckpoint({ ...checkpoint, checkpointId: 1 }),
		false,
	);
	assert.equal(isIcebergSinkCheckpoint(null), false);
});

test("WAP IDs encode writer identity and parse legacy single-writer IDs", () => {
	const writerWapId = icebergSinkWapId(checkpoint, "archive/2026", "writer 0");
	assert.match(writerWapId, /^flink-typescript:v2:/u);
	assert.equal(
		isIcebergSinkWapIdForCheckpoint(
			writerWapId,
			checkpoint,
			"archive/2026",
			true,
		),
		true,
	);
	assert.equal(
		isIcebergSinkWapIdForCheckpoint(writerWapId, checkpoint, "main", true),
		false,
	);
	assert.equal(
		isIcebergSinkWapIdForCheckpoint(
			writerWapId,
			{ ...checkpoint, recordsCommitted: 8n },
			"archive/2026",
			true,
		),
		false,
	);
	assert.equal(
		isIcebergSinkWapIdForCheckpoint(
			writerWapId,
			checkpoint,
			"archive/2026",
			false,
		),
		false,
	);
	assert.equal(
		isIcebergSinkWapIdForCheckpoint(
			"ordinary-snapshot",
			checkpoint,
			"main",
			false,
		),
		false,
	);
	assert.throws(
		() => icebergSinkWapId(checkpoint, "main", ""),
		/writer ID must be non-empty/u,
	);

	const evidence = { batchHash: "a".repeat(64), rowCount: 3 };
	const provedWapId = icebergSinkWapId(
		checkpoint,
		"archive/2026",
		"writer 0",
		evidence,
	);
	assert.match(provedWapId, /^flink-typescript:v3:/u);
	assert.equal(
		isIcebergSinkWapIdForCheckpoint(
			provedWapId,
			checkpoint,
			"archive/2026",
			true,
		),
		true,
	);
	assert.deepEqual(readIcebergSinkWapEvidence(provedWapId), evidence);
	assert.equal(readIcebergSinkWapEvidence(writerWapId), undefined);
	assert.throws(
		() =>
			icebergSinkWapId(checkpoint, "main", undefined, {
				batchHash: "bad",
				rowCount: 1,
			}),
		/SHA-256 hash and positive row count/u,
	);
	assert.throws(
		() =>
			icebergSinkWapId(checkpoint, "main", undefined, {
				batchHash: "a".repeat(64),
				rowCount: 0,
			}),
		/SHA-256 hash and positive row count/u,
	);

	const legacy = [
		encodeURIComponent(checkpoint.jobId),
		encodeURIComponent(checkpoint.sinkId),
		encodeURIComponent("main"),
		"4",
		"7",
	].join(":");
	const legacyWapId = `flink-typescript:v1:${legacy}`;
	assert.equal(
		isIcebergSinkWapIdForCheckpoint(legacyWapId, checkpoint, "main", false),
		true,
	);
	assert.deepEqual(
		readIcebergSinkCheckpoint(
			{
				"current-snapshot-id": 1,
				snapshots: [snapshot(1, undefined, { "wap.id": legacyWapId })],
			},
			"main",
			checkpoint.jobId,
			checkpoint.sinkId,
		),
		checkpoint,
	);
});

test("checkpoint ancestry reads current branch refs and ordinary Iceberg summaries", () => {
	const summary = icebergSinkCheckpointSummary(checkpoint);
	const main = {
		"current-snapshot-id": 2,
		snapshots: [snapshot(1, undefined, summary), snapshot(2, 1)],
	};
	assert.deepEqual(
		readIcebergSinkCheckpoint(
			main,
			"main",
			checkpoint.jobId,
			checkpoint.sinkId,
		),
		checkpoint,
	);
	const branched = {
		refs: { archive: { "snapshot-id": "1", type: "branch" } },
		snapshots: [snapshot(1, undefined, summary)],
	};
	assert.deepEqual(
		readIcebergSinkCheckpoint(
			branched,
			"archive",
			checkpoint.jobId,
			checkpoint.sinkId,
		),
		checkpoint,
	);
	assert.equal(
		readIcebergSinkCheckpoint(
			{ "current-snapshot-id": "-1" },
			"main",
			"job",
			"sink",
		),
		undefined,
	);
	assert.equal(readIcebergSinkCheckpoint({}, "main", "job", "sink"), undefined);
	assert.equal(
		readIcebergSinkCheckpoint({}, "missing", "job", "sink"),
		undefined,
	);
	assert.equal(
		readIcebergSinkCheckpoint(
			{
				"current-snapshot-id": 1,
				snapshots: [snapshot(1, undefined, { "wap.id": "ordinary-snapshot" })],
			},
			"main",
			"job",
			"sink",
		),
		undefined,
	);
	assert.throws(
		() =>
			readIcebergSinkCheckpoint(
				{ refs: { tag: { "snapshot-id": 1, type: "tag" } } },
				"tag",
				"job",
				"sink",
			),
		/missing snapshot 1/u,
	);
});

test("checkpoint ancestry rejects duplicate, missing, cyclic, and invalid snapshot metadata", () => {
	assert.throws(
		() =>
			readIcebergSinkCheckpoint(
				{
					"current-snapshot-id": 1,
					snapshots: [snapshot(1), snapshot(1)],
				},
				"main",
				"job",
				"sink",
			),
		/duplicate snapshot ID 1/u,
	);
	assert.throws(
		() =>
			readIcebergSinkCheckpoint(
				{
					"current-snapshot-id": 3,
					snapshots: [snapshot(1)],
				},
				"main",
				"job",
				"sink",
			),
		/missing snapshot 3/u,
	);
	assert.throws(
		() =>
			readIcebergSinkCheckpoint(
				{
					"current-snapshot-id": 1,
					snapshots: [snapshot(1, 2), snapshot(2, 1)],
				},
				"main",
				"job",
				"sink",
			),
		/ancestry contains a cycle/u,
	);
	assert.throws(
		() =>
			readIcebergSinkCheckpoint(
				{
					"current-snapshot-id": Number.MAX_SAFE_INTEGER + 1,
					snapshots: [],
				},
				"main",
				"job",
				"sink",
			),
		/not a safe integer/u,
	);
	assert.throws(
		() =>
			readIcebergSinkCheckpoint(
				{
					"current-snapshot-id": "-2",
					snapshots: [],
				},
				"main",
				"job",
				"sink",
			),
		/Invalid Iceberg snapshot ID/u,
	);
});

test("checkpoint summaries validate format versions, positive offsets, and decimals", () => {
	const summary = {
		[FLINK_CHECKPOINT_SUMMARY.jobId]: checkpoint.jobId,
		[FLINK_CHECKPOINT_SUMMARY.sinkId]: checkpoint.sinkId,
		[FLINK_CHECKPOINT_SUMMARY.checkpointId]: "4",
		[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]: "7",
		[FLINK_CHECKPOINT_SUMMARY.version]: "2",
	};
	assert.throws(
		() =>
			readIcebergSinkCheckpoint(
				{
					"current-snapshot-id": 1,
					snapshots: [snapshot(1, undefined, summary)],
				},
				"main",
				checkpoint.jobId,
				checkpoint.sinkId,
			),
		/without a TypeScript replay offset/u,
	);
	for (const [checkpointId, recordsCommitted] of [
		["0", "1"],
		["1", "0"],
	]) {
		assert.throws(
			() =>
				readIcebergSinkCheckpoint(
					{
						"current-snapshot-id": 1,
						snapshots: [
							snapshot(1, undefined, {
								...summary,
								[FLINK_CHECKPOINT_SUMMARY.version]: "1",
								[FLINK_CHECKPOINT_SUMMARY.checkpointId]: checkpointId,
								[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]: recordsCommitted,
							}),
						],
					},
					"main",
					checkpoint.jobId,
					checkpoint.sinkId,
				),
			/progress must be positive/u,
		);
	}
	for (const invalid of ["01", "-1", "4.5", ""]) {
		assert.throws(
			() =>
				readIcebergSinkCheckpoint(
					{
						"current-snapshot-id": 1,
						snapshots: [
							snapshot(1, undefined, {
								...summary,
								[FLINK_CHECKPOINT_SUMMARY.version]: "1",
								[FLINK_CHECKPOINT_SUMMARY.checkpointId]: invalid,
							}),
						],
					},
					"main",
					checkpoint.jobId,
					checkpoint.sinkId,
				),
			/Invalid Iceberg sink checkpoint ID/u,
		);
	}
	assert.throws(
		() =>
			readIcebergSinkCheckpoint(
				{
					"current-snapshot-id": 1,
					snapshots: [
						snapshot(1, undefined, {
							...summary,
							[FLINK_CHECKPOINT_SUMMARY.version]: "1",
							[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]: "x",
						}),
					],
				},
				"main",
				checkpoint.jobId,
				checkpoint.sinkId,
			),
		/Invalid Iceberg sink committed record count/u,
	);
});

test("WAP summaries ignore other sink identities and reject malformed matching IDs", () => {
	const otherWap = icebergSinkWapId({
		...checkpoint,
		sinkId: "other-sink",
	});
	assert.equal(
		readIcebergSinkCheckpoint(
			{
				"current-snapshot-id": 1,
				snapshots: [snapshot(1, undefined, { "wap.id": otherWap })],
			},
			"main",
			checkpoint.jobId,
			checkpoint.sinkId,
		),
		undefined,
	);

	for (const wapId of [
		"flink-typescript:v2:too:few",
		"flink-typescript:v2:%:sink:main:1:1",
		"flink-typescript:v2:job:sink:main:0:1",
		"flink-typescript:v2:job:sink:main:1:0",
		"flink-typescript:v2:job:sink:main:1:1:",
		`flink-typescript:v3:job:sink:main:1:1:${"a".repeat(64)}:0`,
		`flink-typescript:v3:job:sink:main:1:1:bad:1`,
		`flink-typescript:v3:job:sink:main:1:1:${"a".repeat(64)}:9007199254740992`,
		`flink-typescript:v3:job:sink:main:1:1:${"a".repeat(64)}:1:`,
	]) {
		assert.throws(
			() =>
				readIcebergSinkCheckpoint(
					{
						"current-snapshot-id": 1,
						snapshots: [snapshot(1, undefined, { "wap.id": wapId })],
					},
					"main",
					checkpoint.jobId,
					checkpoint.sinkId,
				),
			/Iceberg (sink checkpoint|WAP ID)|Invalid Flink Iceberg WAP ID/u,
		);
	}
});

test("expired ancestry stops by default and raises an actionable error on request", () => {
	const metadata = {
		"current-snapshot-id": 3n,
		snapshots: [snapshot(3, 2)],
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

test("WAP ancestry stops at the prior checkpoint and handles expired history safely", () => {
	const prior = { ...checkpoint, checkpointId: 3n, recordsCommitted: 5n };
	const targetWap = icebergSinkWapId(checkpoint, "main", "writers-2-0");
	const priorWap = icebergSinkWapId(prior);
	const metadata = {
		"current-snapshot-id": 5n,
		snapshots: [
			snapshot(3, undefined, { "wap.id": priorWap }),
			snapshot(4, 3, { "published-wap-id": targetWap }),
			snapshot(5, 4, { operation: "append" }),
		],
	};
	assert.deepEqual(
		readIcebergSinkWapAncestry(
			metadata,
			"main",
			checkpoint.jobId,
			checkpoint.sinkId,
			{
				stopAtCheckpointId: prior.checkpointId,
			},
		).map(({ "snapshot-id": id }) => id),
		[5n, 4n, 3n],
	);
	assert.deepEqual(
		readIcebergSinkWapAncestry(
			metadata,
			"main",
			checkpoint.jobId,
			checkpoint.sinkId,
			{
				stopAtCheckpointId: checkpoint.checkpointId,
			},
		).map(({ "snapshot-id": id }) => id),
		[5n, 4n],
	);
	assert.deepEqual(readIcebergSinkWapAncestry({}, "main", "job", "sink"), []);
	const withoutSummary = {
		"current-snapshot-id": 8n,
		snapshots: [{ "snapshot-id": 8n, "parent-snapshot-id": null }],
	};
	assert.deepEqual(
		readIcebergSinkWapAncestry(withoutSummary, "main", "job", "sink", {
			stopAtCheckpointId: 8n,
		}),
		withoutSummary.snapshots,
	);

	assert.throws(
		() =>
			readIcebergSinkWapAncestry(
				{
					"current-snapshot-id": 9n,
					snapshots: [
						snapshot(9, undefined, {
							"wap.id": "flink-typescript:v2:%:x:main:4:7",
						}),
					],
				},
				"main",
				checkpoint.jobId,
				checkpoint.sinkId,
				{
					stopAtCheckpointId: checkpoint.checkpointId,
				},
			),
		/Invalid Flink Iceberg WAP ID/u,
	);

	const incomplete = {
		"current-snapshot-id": 6n,
		snapshots: [snapshot(6, 7)],
	};
	assert.throws(
		() => readIcebergSinkWapAncestry(incomplete, "main", "job", "sink"),
		IncompleteIcebergSinkCheckpointHistoryError,
	);
	assert.deepEqual(
		readIcebergSinkWapAncestry(incomplete, "main", "job", "sink", {
			allowIncompleteHistory: true,
		}),
		incomplete.snapshots,
	);
	assert.throws(
		() =>
			readIcebergSinkWapAncestry(
				{
					"current-snapshot-id": 1,
					snapshots: [snapshot(1, 2), snapshot(2, 1)],
				},
				"main",
				"job",
				"sink",
			),
		/ancestry contains a cycle/u,
	);
	assert.throws(
		() =>
			readIcebergSinkWapAncestry(
				{
					"current-snapshot-id": 1,
					snapshots: [snapshot(1), snapshot(1)],
				},
				"main",
				"job",
				"sink",
			),
		/duplicate snapshot ID/u,
	);
	assert.throws(
		() =>
			readIcebergSinkWapAncestry(
				{
					"current-snapshot-id": 2,
					snapshots: [snapshot(1)],
				},
				"main",
				"job",
				"sink",
			),
		/missing snapshot 2/u,
	);
});
