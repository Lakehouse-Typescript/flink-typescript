import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import {
	lstat,
	mkdir,
	mkdtemp,
	readFile,
	readdir,
	rm,
	stat,
	symlink,
	utimes,
	writeFile,
} from "node:fs/promises";
import test from "node:test";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { deserialize, serialize } from "node:v8";
import { closeFileHandleQuietly } from "../dist/stream/checkpoint-file-io.js";
import { InvalidCheckpointFileError } from "../dist/index.js";
import {
	checkpointStateKey,
	FileCheckpointStorage,
	FileSavepointStorage,
	MemoryCheckpointStorage,
	mergeCheckpointStates,
	withCheckpointState,
} from "../dist/stream/checkpoint-storage.js";
import { cloneCheckpointState } from "../dist/stream/checkpoint-values.js";

function checkpoint(
	jobName,
	checkpointId,
	states = new Map(),
	pending = new Map(),
) {
	return {
		jobName,
		graphSignature: "graph-v1",
		checkpointId: BigInt(checkpointId),
		states,
		pendingSinkCommits: pending,
	};
}

function savepoint(checkpointId = 1n) {
	return {
		jobName: "savepoint-test",
		graphSignature: "graph-v1",
		topologySignature: "topology-v1",
		checkpointId,
		operators: [
			{
				uid: "source",
				uidIsExplicit: true,
				kind: "source",
				parallelism: 1,
				states: new Map([[undefined, { position: 4 }]]),
			},
		],
		sinkStates: new Map([["sink", { committed: 4 }]]),
	};
}

/**
 * Matches the error for a checkpoint whose every stored copy is damaged: an
 * InvalidCheckpointFileError whose cause lists one error per copy.
 */
function invalidWithCopies(count) {
	return (error) => {
		assert.ok(error instanceof InvalidCheckpointFileError);
		assert.ok(error.cause instanceof AggregateError);
		assert.equal(error.cause.errors.length, count);
		for (const copyError of error.cause.errors) {
			assert.ok(copyError instanceof InvalidCheckpointFileError);
		}
		return true;
	};
}

async function withTempDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-checkpoint-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("memory checkpoints isolate saved and loaded state", async () => {
	const storage = new MemoryCheckpointStorage();
	const state = { values: [1] };
	await storage.save(
		checkpoint("memory-job", 1, new Map([["source:1", state]])),
	);
	state.values.push(2);
	const loaded = await storage.load("memory-job");
	assert.deepEqual(loaded?.states.get("source:1"), { values: [1] });
	loaded.states.get("source:1").values.push(3);
	assert.deepEqual((await storage.load("memory-job"))?.states.get("source:1"), {
		values: [1],
	});
	assert.equal(await storage.load("missing"), undefined);
});

test("checkpoint state helpers clone, overlay, merge, and detect conflicts", () => {
	assert.equal(checkpointStateKey("source", 2), "source:2");
	assert.equal(checkpointStateKey("operator", 4, 1), "operator:4:1");
	const state = { values: [1] };
	const original = {
		kind: "checkpoint",
		checkpointId: 1n,
		states: new Map([["source:1", state]]),
	};
	const overlaid = withCheckpointState(original, "operator:2", state);
	state.values.push(2);
	assert.deepEqual(overlaid.states.get("operator:2"), { values: [1] });
	assert.equal(original.states.has("operator:2"), false);
	assert.deepEqual(cloneCheckpointState({ value: 1 }), { value: 1 });
	assert.deepEqual(
		mergeCheckpointStates(
			new Map([["source:1", { position: 2 }]]),
			new Map([
				["source:1", { position: 2 }],
				["operator:1", 7],
			]),
		),
		new Map([
			["source:1", { position: 2 }],
			["operator:1", 7],
		]),
	);
	assert.throws(
		() =>
			mergeCheckpointStates(
				new Map([["source:1", { position: 2 }]]),
				new Map([["source:1", { position: 3 }]]),
			),
		/conflicting state for source:1/u,
	);
});

test("file checkpoint storage advances, uses history, and reads legacy backups", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "warehouse/job one";
		assert.equal(await storage.load(jobName), undefined);
		await storage.save(checkpoint(jobName, 1, new Map([["position", 1]])));
		await storage.save(checkpoint(jobName, 2, new Map([["position", 2]])));
		assert.equal((await storage.load(jobName))?.checkpointId, 2n);
		const file = join(directory, `${encodeURIComponent(jobName)}.checkpoint`);
		await writeFile(file, "broken primary checkpoint");
		assert.equal((await storage.load(jobName))?.checkpointId, 2n);
		const latestGeneration = join(`${file}.history`, "2-complete.bin");
		const validGeneration = await readFile(latestGeneration);
		await writeFile(latestGeneration, "broken checkpoint generation");
		await assert.rejects(storage.load(jobName), (error) => {
			assert.ok(error instanceof InvalidCheckpointFileError);
			assert.equal(error.name, "InvalidCheckpointFileError");
			assert.equal(error.jobName, jobName);
			assert.match(error.message, /Invalid checkpoint file/u);
			return true;
		});
		await writeFile(latestGeneration, validGeneration);
		await rm(`${file}.history`, { recursive: true });
		assert.equal((await storage.load(jobName))?.checkpointId, 1n);
	});
});

test("file checkpoint storage restores a valid backup when the primary is missing or corrupt", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "backup-recovery";
		const path = join(directory, `${encodeURIComponent(jobName)}.checkpoint`);
		const backup = `${path}.previous`;
		const snapshot = checkpoint(
			jobName,
			4,
			new Map([["source:1", { position: 9 }]]),
		);

		await writeFile(backup, serialize({ formatVersion: 2, snapshot }));
		assert.equal((await storage.load(jobName))?.checkpointId, 4n);

		await writeFile(path, "corrupt primary checkpoint");
		assert.equal((await storage.load(jobName))?.checkpointId, 4n);
	});
});

test("file checkpoint storage replaces a link at the backup path instead of writing through it", {
	skip: process.platform === "win32",
}, async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(join(directory, "checkpoints"));
		const outside = join(directory, "outside.txt");
		await writeFile(outside, "not a checkpoint");
		await storage.save(checkpoint("linked-backup", 1));
		const path = join(directory, "checkpoints", "linked-backup.checkpoint");
		await symlink(outside, `${path}.previous`);

		await storage.save(checkpoint("linked-backup", 2));

		assert.equal(await readFile(outside, "utf8"), "not a checkpoint");
		const backup = await lstat(`${path}.previous`);
		assert.equal(backup.isSymbolicLink(), false);
		assert.equal(backup.mode & 0o777, 0o600);
		const restoredBackup = deserialize(await readFile(`${path}.previous`));
		assert.equal(restoredBackup.snapshot.checkpointId, 1n);
	});
});

test("file checkpoint and savepoint storage create missing directories closed to others", {
	skip: process.platform === "win32",
}, async () => {
	await withTempDirectory(async (directory) => {
		const checkpoints = join(directory, "checkpoints", "nested");
		const storage = new FileCheckpointStorage(checkpoints);
		await storage.save(checkpoint("private-directories", 1));
		const savepoints = new FileSavepointStorage();
		const savepointDirectory = join(directory, "savepoints", "nested");
		await savepoints.save(
			join(savepointDirectory, "private.savepoint"),
			savepoint(),
		);
		const created = [
			checkpoints,
			join(checkpoints, "private-directories.checkpoint.history"),
			savepointDirectory,
		];
		for (const path of created) {
			assert.equal((await stat(path)).mode & 0o077, 0, path);
		}
	});
});

test("file checkpoint storage advances from history when the primary is corrupt", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const path = join(directory, "history-recovery.checkpoint");
		await storage.save(checkpoint("history-recovery", 1));
		await writeFile(path, "corrupt primary checkpoint");

		await storage.save(checkpoint("history-recovery", 2));

		assert.equal((await storage.load("history-recovery"))?.checkpointId, 2n);
		const repaired = deserialize(await readFile(path));
		assert.equal(repaired.snapshot.checkpointId, 2n);
	});
});

test("file checkpoint storage rejects newer corrupt history generations", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "newer-corrupt-history";
		await storage.save(checkpoint(jobName, 1));
		const history = join(
			directory,
			`${encodeURIComponent(jobName)}.checkpoint.history`,
		);
		await writeFile(
			join(history, "2-complete.bin"),
			serialize({
				formatVersion: 2,
				snapshot: checkpoint(jobName, 1),
			}),
		);

		await assert.rejects(storage.load(jobName), /Invalid checkpoint file/u);
	});
});

test("file checkpoint storage surfaces history path I/O errors", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		await writeFile(
			join(directory, "blocked.checkpoint.history"),
			"not a directory",
		);

		await assert.rejects(storage.load("blocked"), { code: "ENOTDIR" });
	});
});

test("file checkpoint storage upgrades version 1 snapshots without pending sinks", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const legacy = {
			jobName: "legacy-format",
			graphSignature: "graph-v1",
			checkpointId: 1n,
			states: new Map([["source:1", { position: 4 }]]),
		};
		const path = join(directory, "legacy-format.checkpoint");
		await writeFile(path, serialize({ formatVersion: 1, snapshot: legacy }));
		const restored = await storage.load("legacy-format");
		assert.equal(restored?.checkpointId, 1n);
		assert.deepEqual(restored?.states, legacy.states);
		assert.deepEqual(restored?.pendingSinkCommits, new Map());

		await writeFile(
			path,
			serialize({
				formatVersion: 1,
				snapshot: checkpoint("legacy-format", 1),
			}),
		);
		assert.equal((await storage.load("legacy-format"))?.checkpointId, 1n);

		await storage.save(checkpoint("legacy-format", 2));
		const current = deserialize(await readFile(path));
		assert.equal(current.formatVersion, 6);
		assert.equal(current.manifestVersion, 3);
		assert.equal((await storage.load("legacy-format"))?.checkpointId, 2n);
	});
});

test("file checkpoint storage rejects stale and conflicting checkpoint progress", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		await assert.rejects(
			storage.save(checkpoint("progress", 0)),
			/Invalid checkpoint snapshot/u,
		);
		await assert.rejects(storage.save(null), /Invalid checkpoint snapshot/u);
		await assert.rejects(
			storage.save({
				...checkpoint("invalid-worker-count", 1),
				workerGroupWorkerCount: 1,
			}),
			/Invalid checkpoint snapshot/u,
		);
		await storage.save(checkpoint("progress", 2, new Map([["x", 2]])));
		await assert.rejects(
			storage.save(checkpoint("progress", 1)),
			/cannot replace newer/u,
		);
		await assert.rejects(
			storage.save(checkpoint("progress", 2, new Map([["x", 3]]))),
			/conflicting state/u,
		);
		await assert.rejects(
			storage.save(
				checkpoint(
					"progress",
					2,
					new Map([["x", 2]]),
					new Map([[1, "commit"]]),
				),
			),
			/Completed checkpoint 2 cannot be replaced by a prepared checkpoint/u,
		);
	});
});

test("file checkpoint storage accepts prepared then completed checkpoints", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const states = new Map([
			["source:1", 3],
			["operator:2", { count: 4 }],
			["sink:iceberg", { checkpointId: 0n }],
		]);
		await storage.save(
			checkpoint("prepare", 1, states, new Map([[1, "commit-1"]])),
		);
		await storage.save(
			checkpoint(
				"prepare",
				1,
				new Map([
					["source:1", 3],
					["operator:2", { count: 4 }],
					["sink:iceberg", { checkpointId: 1n }],
					["sink:audit", { checkpointId: 1n }],
				]),
			),
		);
		assert.equal((await storage.load("prepare"))?.pendingSinkCommits.size, 0);
		assert.deepEqual(
			(await storage.load("prepare"))?.states.get("sink:iceberg"),
			{
				checkpointId: 1n,
			},
		);
		await assert.rejects(
			storage.save(
				checkpoint(
					"prepare",
					1,
					new Map([
						["source:1", 3],
						["operator:2", { count: 4 }],
						["sink:iceberg", { checkpointId: 2n }],
						["sink:audit", { checkpointId: 1n }],
					]),
				),
			),
			/conflicting state/u,
		);
	});
});

test("file checkpoint storage only permits sink state changes at completion", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const preparedStates = new Map([
			["source:1", { position: 2 }],
			["operator:2:0", { count: 2 }],
			["sink:one", { committed: 1n }],
		]);
		const completedStates = new Map([
			["source:1", { position: 2 }],
			["operator:2:0", { count: 2 }],
			["sink:one", { committed: 2n }],
			["sink:two", { committed: 1n }],
		]);
		const invalidCompletedStates = [
			new Map([...completedStates, ["source:1", { position: 3 }]]),
			new Map([...completedStates].filter(([key]) => key !== "operator:2:0")),
			new Map([...completedStates, ["operator:3", { count: 1 }]]),
			new Map([...completedStates].filter(([key]) => key !== "sink:one")),
		];

		for (const [index, states] of invalidCompletedStates.entries()) {
			const jobName = `invalid-completion-${index}`;
			await storage.save(
				checkpoint(jobName, 1, preparedStates, new Map([[1, "commit-1"]])),
			);
			await assert.rejects(
				storage.save(checkpoint(jobName, 1, states)),
				/conflicting state/u,
			);
		}

		await storage.save(
			checkpoint(
				"invalid-completion-graph-signature",
				1,
				preparedStates,
				new Map([[1, "commit-1"]]),
			),
		);
		await assert.rejects(
			storage.save({
				...checkpoint("invalid-completion-graph-signature", 1, completedStates),
				graphSignature: "another-graph",
			}),
			/conflicting state/u,
		);
	});
});

test("file checkpoint storage rejects conflicting prepared and duplicate generations", async () => {
	assert.throws(
		() => new FileCheckpointStorage(""),
		/directory must not be empty/u,
	);
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const pending = checkpoint(
			"prepared-conflict",
			1,
			new Map([["source", 1]]),
			new Map([[1, "first"]]),
		);
		await storage.save(pending);
		await assert.rejects(
			storage.save(
				checkpoint(
					"prepared-conflict",
					1,
					new Map([["source", 1]]),
					new Map([[1, "second"]]),
				),
			),
			/Prepared checkpoint 1 has conflicting state/u,
		);

		await storage.save(
			checkpoint("generation-conflict", 1, new Map([["source", 1]])),
		);
		const generation = join(
			directory,
			"generation-conflict.checkpoint.history",
			"1-complete.bin",
		);
		await writeFile(
			generation,
			serialize({
				formatVersion: 2,
				snapshot: checkpoint(
					"generation-conflict",
					1,
					new Map([["source", 2]]),
				),
			}),
		);
		await assert.rejects(
			storage.load("generation-conflict"),
			/conflicting stored generations/u,
		);
	});
});

test("file checkpoint storage keeps two recent generations and accepts an identical save", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		await storage.save(checkpoint("retention", 1));
		await storage.save(checkpoint("retention", 2));
		await storage.save(checkpoint("retention", 3));
		const history = join(directory, "retention.checkpoint.history");
		await writeFile(
			join(history, "retention-note.txt"),
			"not a checkpoint generation",
		);
		assert.deepEqual((await readdir(history)).sort(), [
			"2-complete.bin",
			"3-complete.bin",
			"retention-note.txt",
		]);
		await storage.save(checkpoint("retention", 3));
		assert.equal((await storage.load("retention"))?.checkpointId, 3n);
	});
});

test("file checkpoint storage reuses unchanged state chunks and prunes unreferenced chunks", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "incremental-state";
		const checkpointPath = join(directory, `${jobName}.checkpoint`);
		const history = `${checkpointPath}.history`;
		const chunkDirectory = `${checkpointPath}.chunks`;

		await storage.save(
			checkpoint(
				jobName,
				1,
				new Map([
					["source:0", { offset: 1 }],
					["operator:1", { values: [1] }],
				]),
			),
		);
		await storage.save(
			checkpoint(
				jobName,
				2,
				new Map([
					["source:0", { offset: 1 }],
					["operator:1", { values: [1, 2] }],
				]),
			),
		);

		const first = deserialize(
			await readFile(join(history, "1-complete.bin")),
		).snapshot;
		const second = deserialize(
			await readFile(join(history, "2-complete.bin")),
		).snapshot;
		assert.equal(
			first.stateChunks.get("source:0"),
			second.stateChunks.get("source:0"),
		);
		assert.notEqual(
			first.stateChunks.get("operator:1"),
			second.stateChunks.get("operator:1"),
		);
		assert.equal(
			(await readdir(chunkDirectory)).filter((file) => file.endsWith(".bin"))
				.length,
			3,
		);
		assert.deepEqual(
			(await storage.load(jobName))?.states,
			new Map([
				["source:0", { offset: 1 }],
				["operator:1", { values: [1, 2] }],
			]),
		);

		await storage.save(
			checkpoint(jobName, 3, new Map([["source:0", { offset: 2 }]])),
		);
		const chunksAfterPrune = await readdir(chunkDirectory);
		assert.equal(
			chunksAfterPrune.includes(`${first.stateChunks.get("operator:1")}.bin`),
			false,
		);
		assert.equal((await storage.load(jobName))?.checkpointId, 3n);
	});
});

test("file checkpoint storage validates chunk checksums before loading state", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "incremental-corruption";
		const checkpointPath = join(directory, `${jobName}.checkpoint`);
		const history = `${checkpointPath}.history`;
		const chunkDirectory = `${checkpointPath}.chunks`;
		await storage.save(
			checkpoint(jobName, 1, new Map([["source:0", { offset: 1 }]])),
		);
		await storage.save(
			checkpoint(jobName, 2, new Map([["source:0", { offset: 2 }]])),
		);
		const latest = deserialize(
			await readFile(join(history, "2-complete.bin")),
		).snapshot;
		await writeFile(
			join(chunkDirectory, `${latest.stateChunks.get("source:0")}.bin`),
			"corrupt state chunk",
		);

		await assert.rejects(storage.load(jobName), /Invalid checkpoint file/u);
	});
});

test("file checkpoint storage rejects a state chunk replaced by other valid state", async () => {
	await withTempDirectory(async (directory) => {
		const jobName = "replaced-state-chunk";
		const checkpointPath = join(directory, `${jobName}.checkpoint`);
		await new FileCheckpointStorage(directory).save(
			checkpoint(jobName, 1, new Map([["source:0", { offset: 1 }]])),
		);
		const envelope = deserialize(await readFile(checkpointPath));
		const digest = envelope.snapshot.stateChunks.get("source:0");
		// The chunk still deserializes, but to state its digest does not name.
		await writeFile(
			join(`${checkpointPath}.chunks`, `${digest}.bin`),
			serialize({ offset: 99 }),
		);

		await assert.rejects(
			new FileCheckpointStorage(directory).load(jobName),
			invalidWithCopies(2),
		);
	});
});

test("file checkpoint storage rejects missing and unreadable state chunks", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "missing-state-chunk";
		const checkpointPath = join(directory, `${jobName}.checkpoint`);
		const history = `${checkpointPath}.history`;
		const chunkDirectory = `${checkpointPath}.chunks`;
		await storage.save(
			checkpoint(jobName, 1, new Map([["source:0", { offset: 1 }]])),
		);

		const envelope = deserialize(await readFile(checkpointPath));
		const bytes = Buffer.from([0xff, 0x00, 0x01]);
		const digest = createHash("sha256").update(bytes).digest("hex");
		envelope.snapshot.stateChunks.set("source:0", digest);
		await writeFile(join(chunkDirectory, `${digest}.bin`), bytes);
		await writeFile(checkpointPath, serialize(envelope));
		await writeFile(join(history, "1-complete.bin"), serialize(envelope));
		await assert.rejects(storage.load(jobName), invalidWithCopies(2));

		await rm(join(chunkDirectory, `${digest}.bin`));
		await assert.rejects(storage.load(jobName), invalidWithCopies(2));
	});
});

test("file checkpoint storage falls back from a malformed chunk manifest", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "malformed-chunk-manifest";
		const checkpointPath = join(directory, `${jobName}.checkpoint`);
		await storage.save(
			checkpoint(jobName, 1, new Map([["source:0", { offset: 1 }]])),
		);

		const envelope = deserialize(await readFile(checkpointPath));
		envelope.snapshot.stateChunks = new Map([["source:0", "invalid-digest"]]);
		await writeFile(checkpointPath, serialize(envelope));

		assert.equal((await storage.load(jobName))?.checkpointId, 1n);
	});
});

test("file checkpoint chunk cleanup waits for writers and removes stale leases", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "chunk-writer-leases";
		const checkpointPath = join(directory, `${jobName}.checkpoint`);
		const chunkDirectory = `${checkpointPath}.chunks`;
		await mkdir(chunkDirectory, { recursive: true });

		const orphan = Buffer.from("orphaned checkpoint state");
		const orphanDigest = createHash("sha256").update(orphan).digest("hex");
		await writeFile(join(chunkDirectory, `${orphanDigest}.bin`), orphan);
		const activeWriterPath = join(
			chunkDirectory,
			`.writer-${process.pid}-held.lock`,
		);
		await writeFile(activeWriterPath, String(process.pid));
		const staleWriterPath = join(
			chunkDirectory,
			".writer-2147483647-stale.lock",
		);
		await writeFile(staleWriterPath, "2147483647");

		await storage.save(checkpoint(jobName, 1));
		assert.ok((await readdir(chunkDirectory)).includes(`${orphanDigest}.bin`));
		assert.ok(
			(await readdir(chunkDirectory)).includes(basename(activeWriterPath)),
		);
		assert.equal(
			(await readdir(chunkDirectory)).includes(".writer-2147483647-stale.lock"),
			false,
		);

		await rm(activeWriterPath);
		await storage.save(checkpoint(jobName, 2));
		assert.equal(
			(await readdir(chunkDirectory)).includes(`${orphanDigest}.bin`),
			false,
		);
	});
});

test("file checkpoint writers wait for an active chunk cleanup lease", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "chunk-gc-wait";
		const checkpointPath = join(directory, `${jobName}.checkpoint`);
		const chunkDirectory = `${checkpointPath}.chunks`;
		await mkdir(chunkDirectory, { recursive: true });
		const gcLockPath = join(chunkDirectory, ".gc-lock");
		await writeFile(gcLockPath, String(process.pid));

		const releaseLock = new Promise((resolve) => {
			setTimeout(async () => {
				await rm(gcLockPath, { force: true });
				resolve();
			}, 30);
		});
		await storage.save(checkpoint(jobName, 1));
		await releaseLock;
		assert.equal((await storage.load(jobName))?.checkpointId, 1n);
	});
});

test("file checkpoint storage ignores older corruption and rejects malformed envelopes", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		await storage.save(checkpoint("history-corruption", 1));
		await storage.save(checkpoint("history-corruption", 2));
		const history = join(directory, "history-corruption.checkpoint.history");
		await writeFile(join(history, "1-complete.bin"), "corrupt old generation");
		await writeFile(join(history, "unrecognized.bin"), "ignored");
		assert.equal((await storage.load("history-corruption"))?.checkpointId, 2n);

		const path = join(directory, "malformed.checkpoint");
		const valid = checkpoint("malformed", 1);
		for (const envelope of [
			null,
			{ formatVersion: 9, snapshot: valid },
			{ formatVersion: 1, snapshot: null },
			{ formatVersion: 2, snapshot: { ...valid, jobName: "another-job" } },
			{ formatVersion: 2, snapshot: { ...valid, states: [] } },
			{
				formatVersion: 1,
				snapshot: { ...valid, pendingSinkCommits: "invalid" },
			},
		]) {
			await writeFile(path, serialize(envelope));
			await assert.rejects(
				storage.load("malformed"),
				/Invalid checkpoint file/u,
			);
		}

		await writeFile(path, serialize({ formatVersion: 2, snapshot: valid }));
		// Loaded state is freshly deserialized, so it is returned without
		// another full clone.
		const clone = globalThis.structuredClone;
		try {
			globalThis.structuredClone = () => {
				throw new Error("snapshot clone failed");
			};
			assert.equal((await storage.load("malformed"))?.checkpointId, 1n);
		} finally {
			globalThis.structuredClone = clone;
		}
	});
});

test("file checkpoint storage reports corrupt history with and without legacy files", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		for (const [jobName, expectedError] of [
			["combined-corruption", invalidWithCopies(2)],
			["history-only-corruption", /Invalid checkpoint file/u],
		]) {
			const path = join(directory, `${jobName}.checkpoint`);
			const history = `${path}.history`;
			await mkdir(history, { recursive: true });
			await writeFile(join(history, "1-complete.bin"), "broken generation");
			if (jobName === "combined-corruption") {
				await writeFile(path, "broken primary");
			}
			await assert.rejects(storage.load(jobName), expectedError);
		}
	});
});

test("file checkpoint storage reports invalid primary and backup files", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const file = join(directory, "broken.checkpoint");
		await writeFile(file, "bad primary");
		await assert.rejects(storage.load("broken"), /Invalid checkpoint file/u);
		await writeFile(`${file}.previous`, "bad backup");
		await assert.rejects(storage.load("broken"), invalidWithCopies(2));
		await assert.rejects(
			storage.save(checkpoint("broken", 0)),
			/Invalid checkpoint snapshot/u,
		);
		assert.equal((await readFile(file)).toString(), "bad primary");

		await writeFile(
			join(directory, "backup-only.checkpoint.previous"),
			"bad backup",
		);
		await assert.rejects(
			storage.load("backup-only"),
			/Invalid checkpoint file/u,
		);
	});
});

test("file checkpoint storage writes generations despite legacy lock files", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		await Promise.all([
			storage.save(checkpoint("concurrent", 1)),
			storage.save(checkpoint("concurrent", 2)),
		]);
		assert.equal((await storage.load("concurrent"))?.checkpointId, 2n);

		const file = join(directory, "stale.checkpoint");
		const lock = `${file}.lock`;
		await writeFile(lock, "malformed lock owner");
		const old = new Date(Date.now() - 60_000);
		await utimes(lock, old, old);
		await storage.save(checkpoint("stale", 1));
		assert.equal((await storage.load("stale"))?.checkpointId, 1n);
		assert.equal(await readFile(lock, "utf8"), "malformed lock owner");

		const activeFile = join(directory, "active.checkpoint");
		await writeFile(
			`${activeFile}.lock`,
			JSON.stringify({ pid: process.pid, token: "held" }),
		);
		await storage.save(checkpoint("active", 1));
		assert.equal((await storage.load("active"))?.checkpointId, 1n);
	});
});

test("file checkpoint storage removes legacy temporary files after write failures", async () => {
	await withTempDirectory(async (directory) => {
		const jobName = "legacy-path-is-directory";
		const path = join(directory, `${encodeURIComponent(jobName)}.checkpoint`);
		await writeFile(
			path,
			serialize({ formatVersion: 2, snapshot: checkpoint(jobName, 1) }),
		);
		await mkdir(`${path}.previous`);
		const storage = new FileCheckpointStorage(directory);

		await assert.rejects(storage.save(checkpoint(jobName, 2)), {
			code: "EISDIR",
		});
		assert.equal(
			(await readdir(directory)).some((filename) => filename.endsWith(".tmp")),
			false,
		);
	});
});

test("failed checkpoint writes release queued saves and remove temporary files", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const failed = storage.save(
			checkpoint(
				"queued-after-failure",
				1,
				new Map([["unserializable", Symbol("checkpoint state")]]),
			),
		);
		const next = storage.save(checkpoint("queued-after-failure", 1));

		await assert.rejects(failed, /could not be cloned/u);
		await next;

		const loaded = await storage.load("queued-after-failure");
		assert.equal(loaded?.checkpointId, 1n);
		assert.deepEqual(
			(
				await readdir(
					join(directory, "queued-after-failure.checkpoint.history"),
				)
			).sort(),
			["1-complete.bin"],
		);
	});
});

test("file checkpoint storage never regresses under concurrent process saves", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "cross-process";
		await storage.save(checkpoint(jobName, 1));
		const startFile = join(directory, "start-writers");
		const moduleUrl = new URL(
			"../dist/stream/checkpoint-storage.js",
			import.meta.url,
		).href;
		const script = `
      import { readFile, writeFile } from 'node:fs/promises';
      const [moduleUrl, directory, rawId, readyPath, startPath] = process.argv.slice(1);
      const { FileCheckpointStorage } = await import(moduleUrl);
      const id = BigInt(rawId);
      await writeFile(readyPath, 'ready');
      while (true) {
        try { await readFile(startPath); break; }
        catch (error) {
          if (error.code !== 'ENOENT') throw error;
          await new Promise((resolve) => setTimeout(resolve, 2));
        }
      }
      const states = id === 2n
        ? new Map(Array.from({ length: 1000 }, (_, index) => ['state:' + index, index]))
        : new Map([['position', Number(id)]]);
      try {
        await new FileCheckpointStorage(directory).save({
          jobName: '${jobName}',
          graphSignature: 'graph-v1',
          checkpointId: id,
          states,
          pendingSinkCommits: new Map(),
        });
        process.stdout.write('saved');
      } catch (error) {
        if (/cannot replace newer|superseded by newer checkpoint/u.test(error.message)) {
          process.stdout.write('superseded');
        } else {
          throw error;
        }
      }
    `;
		const writers = [2, 3].map((id) => {
			const readyPath = join(directory, `writer-${id}.ready`);
			const child = spawn(
				process.execPath,
				[
					"--input-type=module",
					"-e",
					script,
					moduleUrl,
					directory,
					String(id),
					readyPath,
					startFile,
				],
				{ stdio: ["ignore", "pipe", "pipe"] },
			);
			const stdout = [];
			const stderr = [];
			child.stdout.on("data", (chunk) => stdout.push(chunk));
			child.stderr.on("data", (chunk) => stderr.push(chunk));
			const completion = new Promise((resolve, reject) => {
				child.once("error", reject);
				child.once("close", (code) => {
					if (code === 0) {
						resolve(Buffer.concat(stdout).toString());
					} else {
						reject(new Error(Buffer.concat(stderr).toString()));
					}
				});
			});
			return { readyPath, completion };
		});

		for (const { readyPath } of writers) {
			let ready = false;
			for (let attempt = 0; attempt < 500 && !ready; attempt += 1) {
				try {
					await readFile(readyPath);
					ready = true;
				} catch (error) {
					if (error.code !== "ENOENT") throw error;
					await new Promise((resolve) => setTimeout(resolve, 2));
				}
			}
			assert.equal(ready, true, "writer did not reach the start barrier");
		}
		await writeFile(startFile, "go");
		const outcomes = await Promise.all(
			writers.map(({ completion }) => completion),
		);
		assert.ok(outcomes.includes("saved"));
		assert.ok(
			outcomes.every(
				(outcome) => outcome === "saved" || outcome === "superseded",
			),
		);
		assert.equal((await storage.load(jobName))?.checkpointId, 3n);
	});
});

test("file checkpoint storage rejects when both current and backup are corrupt", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		await storage.save(checkpoint("both-bad", 1));
		await storage.save(checkpoint("both-bad", 2));
		const file = join(directory, "both-bad.checkpoint");
		await rm(`${file}.history`, { recursive: true });
		await writeFile(file, "bad primary");
		await writeFile(`${file}.previous`, "bad backup");
		await assert.rejects(storage.load("both-bad"), invalidWithCopies(2));
	});
});

test("file savepoint storage round trips snapshots and validates paths and data", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileSavepointStorage();
		const path = join(directory, "savepoints", "point.bin");
		const snapshot = savepoint();
		assert.equal(await storage.load(path), undefined);
		await storage.save(path, snapshot);
		snapshot.sinkStates.set("later", true);
		const loaded = await storage.load(path);
		assert.deepEqual(loaded?.sinkStates, new Map([["sink", { committed: 4 }]]));
		assert.equal(loaded?.operators[0]?.states.get(undefined).position, 4);
		await assert.rejects(storage.load("  "), /path must not be empty/u);
		await assert.rejects(
			storage.save("  ", savepoint()),
			/path must not be empty/u,
		);
		await assert.rejects(storage.save(path, {}), /Invalid savepoint snapshot/u);
		await writeFile(
			path,
			serialize({ formatVersion: 1, snapshot: savepoint(2n) }),
		);
		assert.equal((await storage.load(path))?.checkpointId, 2n);
		await writeFile(path, "not v8 data");
		await assert.rejects(storage.load(path), (error) => {
			assert.match(error.message, /^Invalid savepoint file at .+/u);
			assert.match(String(error.cause), /deserialize|data/u);
			return true;
		});

		const blockedParent = join(directory, "blocked-parent");
		await writeFile(blockedParent, "not a directory");
		const blockedPath = join(blockedParent, "point.bin");
		if (process.platform === "win32") {
			assert.equal(await storage.load(blockedPath), undefined);
		} else {
			await assert.rejects(storage.load(blockedPath), { code: "ENOTDIR" });
		}

		const occupiedPath = join(directory, "occupied-savepoint");
		await mkdir(occupiedPath);
		await assert.rejects(storage.save(occupiedPath, savepoint()), (error) => {
			assert.ok(["EISDIR", "EPERM"].includes(error.code));
			return true;
		});
		assert.deepEqual(await readdir(occupiedPath), []);
	});
});

test("file savepoint storage validates operator identities and subtask states", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileSavepointStorage();
		const path = join(directory, "invalid-savepoint.bin");
		const valid = savepoint();
		const operator = valid.operators[0];
		const invalidSnapshots = [
			null,
			{ ...valid, jobName: 4 },
			{ ...valid, graphSignature: "" },
			{ ...valid, topologySignature: "" },
			{ ...valid, checkpointId: 0n },
			{ ...valid, operators: {} },
			{ ...valid, sinkStates: [] },
			{ ...valid, operators: [null] },
			{ ...valid, operators: [{ ...operator, uid: "" }] },
			{ ...valid, operators: [{ ...operator, uidIsExplicit: "yes" }] },
			{ ...valid, operators: [{ ...operator, kind: "sink" }] },
			{ ...valid, operators: [{ ...operator, parallelism: 0 }] },
			{ ...valid, operators: [{ ...operator, maxParallelism: 0 }] },
			{
				...valid,
				operators: [{ ...operator, maxParallelism: Number.MAX_SAFE_INTEGER }],
			},
			{
				...valid,
				operators: [{ ...operator, keyGroupHashAlgorithm: "unknown" }],
			},
			{ ...valid, operators: [{ ...operator, states: [] }] },
			{
				...valid,
				operators: [{ ...operator, states: new Map([[-1, "bad"]]) }],
			},
			{ ...valid, operators: [operator, { ...operator, uid: "source" }] },
			{ ...valid, sinkStates: new Map([[1, "bad key"]]) },
		];
		for (const snapshot of invalidSnapshots) {
			await writeFile(path, serialize({ formatVersion: 2, snapshot }));
			await assert.rejects(storage.load(path), /Invalid savepoint file/u);
		}
		await writeFile(
			path,
			serialize({
				formatVersion: 2,
				snapshot: {
					...valid,
					topologySignature: undefined,
					operators: [{ ...operator, states: new Map([[0, { position: 1 }]]) }],
				},
			}),
		);
		assert.deepEqual(
			(await storage.load(path))?.operators[0]?.states,
			new Map([[0, { position: 1 }]]),
		);
		await writeFile(path, serialize({ formatVersion: 9, snapshot: valid }));
		await assert.rejects(storage.load(path), /Invalid savepoint file/u);
	});
});

test("file handle cleanup ignores close failures", async () => {
	let closes = 0;
	await closeFileHandleQuietly({
		async close() {
			closes += 1;
		},
	});
	await closeFileHandleQuietly({
		async close() {
			closes += 1;
			throw new Error("close failed");
		},
	});
	assert.equal(closes, 2);
});

test("a damaged primary chunk never rolls recovery back to an older backup", async () => {
	await withTempDirectory(async (directory) => {
		const job = "primary-chunk";
		const path = join(directory, `${job}.checkpoint`);
		const storage = new FileCheckpointStorage(directory);
		const snapshot = (id) => checkpoint(job, id, new Map([["source:0", id]]));
		await storage.save(snapshot(4));
		await storage.save(snapshot(5));
		const latest = deserialize(await readFile(path)).snapshot;
		await rm(`${path}.history`, { recursive: true });
		await rm(
			join(`${path}.chunks`, `${latest.stateChunks.get("source:0")}.bin`),
		);
		await assert.rejects(
			new FileCheckpointStorage(directory).load(job),
			InvalidCheckpointFileError,
		);
		await writeFile(
			`${path}.previous`,
			serialize({ formatVersion: 2, snapshot: snapshot(5) }),
		);
		assert.equal(
			(await new FileCheckpointStorage(directory).load(job)).checkpointId,
			5n,
		);
	});
});
