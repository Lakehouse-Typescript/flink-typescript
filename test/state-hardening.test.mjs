import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
	chmod,
	mkdir,
	mkdtemp,
	readdir,
	readFile,
	rm,
	utimes,
	writeFile,
} from "node:fs/promises";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { deserialize, serialize } from "node:v8";
import {
	removeStaleTemporaryFiles,
	syncDirectory,
} from "../dist/stream/checkpoint-file-io.js";
import {
	acquireCheckpointSaveLock,
	releaseCheckpointLease,
} from "../dist/stream/checkpoint-locks.js";
import {
	FileCheckpointStorage,
	FileSavepointStorage,
} from "../dist/stream/checkpoint-storage.js";
import {
	createOwnerFileIfMissing,
	currentProcessIdentity,
	isOwnerProcessAlive,
	parseProcessOwner,
	removeOwnerFileIf,
	removeStaleOwnerFile,
} from "../dist/stream/process-owner.js";

const require = createRequire(import.meta.url);
const runningAsRoot = process.getuid?.() === 0;

function checkpoint(jobName, checkpointId, states = new Map(), pending) {
	return {
		jobName,
		graphSignature: "graph-v1",
		checkpointId: BigInt(checkpointId),
		states,
		pendingSinkCommits: pending ?? new Map(),
	};
}

async function withTempDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-hardening-"));
	try {
		await run(directory);
	} finally {
		await chmod(directory, 0o700).catch(() => {});
		await rm(directory, { recursive: true, force: true });
	}
}

/** Counts stored state chunks that `run` reads through node:fs/promises. */
async function countChunkReads(run) {
	const fs = require("node:fs/promises");
	const readFileOriginal = fs.readFile;
	let reads = 0;
	fs.readFile = async (path, ...rest) => {
		const contents = await readFileOriginal(path, ...rest);
		if (/\.chunks[/\\][a-f0-9]{64}\.bin$/u.test(String(path))) reads += 1;
		return contents;
	};
	syncBuiltinESMExports();
	try {
		await run();
	} finally {
		fs.readFile = readFileOriginal;
		syncBuiltinESMExports();
	}
	return reads;
}

async function backdate(path, ageMs) {
	const time = new Date(Date.now() - ageMs);
	await utimes(path, time, time);
}

test("file checkpoint storage saves and loads without re-reading stored state", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const large = Array.from({ length: 2_000 }, (_, index) => ({ index }));
		const snapshot = (checkpointId, counter) =>
			checkpoint(
				"no-rereads",
				checkpointId,
				new Map([
					["operator:1", large],
					["operator:2", { counter }],
				]),
			);
		await storage.save(snapshot(1, 1));

		const saveReads = await countChunkReads(async () => {
			// The coordinator saves a prepared and a completed snapshot; an
			// identical save of the stored checkpoint must not read it back.
			await storage.save(snapshot(1, 1));
			await storage.save(snapshot(2, 2));
		});
		assert.equal(saveReads, 0);

		let loaded;
		const loadReads = await countChunkReads(async () => {
			loaded = await new FileCheckpointStorage(directory).load("no-rereads");
		});
		// Only the newest generation's two state chunks are read.
		assert.equal(loadReads, 2);
		assert.equal(loaded.checkpointId, 2n);
		assert.deepEqual(loaded.states.get("operator:2"), { counter: 2 });
	});
});

test("file checkpoint storage keeps no copy of saved state", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const clone = globalThis.structuredClone;
		globalThis.structuredClone = () => {
			throw new Error("checkpoint state was cloned");
		};
		try {
			await storage.save(
				checkpoint("no-clones", 1, new Map([["source:1", { offset: 1 }]])),
			);
			await storage.save(
				checkpoint("no-clones", 2, new Map([["source:1", { offset: 2 }]])),
			);
			const loaded = await storage.load("no-clones");
			assert.deepEqual(loaded.states.get("source:1"), { offset: 2 });
		} finally {
			globalThis.structuredClone = clone;
		}
	});
});

test("file checkpoint storage still loads state when saved bytes differ", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		// Equal values whose serialized bytes differ (key order) still agree.
		await storage.save(
			checkpoint("reordered", 1, new Map([["source:1", { a: 1, b: 2 }]])),
		);
		await storage.save(
			checkpoint("reordered", 1, new Map([["source:1", { b: 2, a: 1 }]])),
		);
		const prepared = new Map([["source:1", { a: 1, b: 2 }]]);
		await storage.save(
			checkpoint("reordered-commit", 1, prepared, new Map([[1, "commit"]])),
		);
		await storage.save(
			checkpoint(
				"reordered-commit",
				1,
				new Map([
					["source:1", { b: 2, a: 1 }],
					["sink", "done"],
				]),
			),
		);
		assert.equal(
			(await new FileCheckpointStorage(directory).load("reordered-commit"))
				?.pendingSinkCommits.size,
			0,
		);
		await assert.rejects(
			storage.save(
				checkpoint("reordered", 1, new Map([["source:1", { a: 1, b: 3 }]])),
			),
			/conflicting state/u,
		);
	});
});

test("file checkpoint storage completes a prepared checkpoint migrated from legacy keyed state", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const legacy = (jobName, states, pending = new Map([[1, "txn-4"]])) => ({
			jobName,
			graphSignature: "v8:{old}",
			checkpointId: 4n,
			states,
			pendingSinkCommits: pending,
		});
		const migrated = (jobName, states, graphSignature = "v9:{new}") => ({
			jobName,
			graphSignature,
			checkpointId: 4n,
			states,
			pendingSinkCommits: new Map(),
		});
		const preparedStates = new Map([
			["operator:1:0", { a: 1 }],
			["source:2", { offset: 7 }],
			["sink", "staged"],
		]);
		await storage.save(legacy("legacy", preparedStates));
		// Recovery migrates keyed state to the new partitioning, commits the
		// sink, and stores the completed checkpoint under the new signature.
		await storage.save(
			migrated(
				"legacy",
				new Map([
					["operator:1:1", { a: 1 }],
					["source:2", { offset: 7 }],
					["sink", "committed"],
				]),
			),
		);
		const restarted = await new FileCheckpointStorage(directory).load("legacy");
		assert.equal(restarted.graphSignature, "v9:{new}");
		assert.equal(restarted.pendingSinkCommits.size, 0);
		assert.equal(restarted.states.get("sink"), "committed");

		const invalid = [
			// An operator that the prepared checkpoint did not have.
			migrated(
				"legacy-new-operator",
				new Map([...preparedStates, ["operator:9:0", {}]]),
			),
			// Sink state that disappeared.
			migrated("legacy-lost-sink", new Map([["operator:1:0", { a: 1 }]])),
			// Another legacy signature is not a migration.
			migrated("legacy-v7", preparedStates, "v7:{other}"),
		];
		for (const completion of invalid) {
			await storage.save(legacy(completion.jobName, preparedStates));
			await assert.rejects(storage.save(completion), /conflicting state/u);
		}
	});
});

test("checkpoint locks identify this process consistently across module copies", async () => {
	// Every copy of the module reads the identity from one global slot.
	assert.equal(
		globalThis[Symbol.for("flink-typescript.process-identity")],
		currentProcessIdentity(),
	);

	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const lockPath = join(directory, "shared.checkpoint.save-lock");
		// Another copy of the module measures a slightly different start time.
		await writeFile(
			lockPath,
			JSON.stringify({
				pid: process.pid,
				processStartTime: currentProcessIdentity().processStartTime + 3,
				token: "other-module-copy",
			}),
		);
		let saved = false;
		const save = storage.save(checkpoint("shared", 1)).then(() => {
			saved = true;
		});
		await new Promise((resolve) => setTimeout(resolve, 60));
		assert.equal(saved, false, "a live lock of this process was taken over");
		await rm(lockPath);
		await save;
		assert.equal((await storage.load("shared"))?.checkpointId, 1n);
	});
});

test("process owners detect exited and restarted processes", () => {
	const self = currentProcessIdentity();
	assert.equal(isOwnerProcessAlive(parseProcessOwner(String(self.pid))), true);
	assert.equal(isOwnerProcessAlive(parseProcessOwner("not a pid")), false);
	assert.equal(isOwnerProcessAlive({ pid: 2_147_483_647 }), false);
	assert.equal(
		isOwnerProcessAlive({
			pid: self.pid,
			processStartTime: self.processStartTime - 60_000,
		}),
		false,
	);
	assert.deepEqual(
		parseProcessOwner(
			JSON.stringify({ pid: 3, processStart: "linux:1", processStartTime: 4 }),
		),
		{ pid: 3, processStart: "linux:1", processStartTime: 4 },
	);
	assert.deepEqual(parseProcessOwner(JSON.stringify({ pid: "3" })), {
		pid: Number.NaN,
	});
	if (self.processStart !== undefined) {
		// A previous run of a process that got the same PID.
		assert.equal(
			isOwnerProcessAlive({ pid: self.pid, processStart: "linux:1" }),
			false,
		);
		assert.equal(
			isOwnerProcessAlive({ pid: self.pid, processStart: self.processStart }),
			true,
		);
		// Another process that reused the PID of an exited owner.
		assert.equal(
			isOwnerProcessAlive({ pid: process.ppid, processStart: "linux:1" }),
			false,
		);
	}
	assert.equal(isOwnerProcessAlive({ pid: process.ppid }), true);
});

test("stale lock removal keeps a lock that replaced the stale one", async () => {
	await withTempDirectory(async (directory) => {
		const lockPath = join(directory, "job.save-lock");
		await writeFile(lockPath, JSON.stringify({ pid: 2_147_483_647 }));
		const replacement = JSON.stringify({ pid: process.pid, token: "new" });
		const removed = await removeOwnerFileIf(lockPath, () => {
			// Another process removes the stale lock and takes it before this
			// process acts on what it read.
			require("node:fs").writeFileSync(lockPath, replacement);
			return true;
		});
		assert.equal(removed, false);
		assert.equal(await readFile(lockPath, "utf8"), replacement);
		assert.deepEqual(await readdir(directory), ["job.save-lock"]);

		assert.equal(
			await removeOwnerFileIf(lockPath, () => {
				require("node:fs").rmSync(lockPath);
				return true;
			}),
			false,
		);
		assert.equal(await removeStaleOwnerFile(lockPath), false);
		await writeFile(lockPath, JSON.stringify({ pid: 2_147_483_647 }));
		assert.equal(await removeStaleOwnerFile(lockPath), true);
		assert.deepEqual(await readdir(directory), []);
		await assert.rejects(removeStaleOwnerFile(directory), { code: "EISDIR" });
	});
});

test("releasing a checkpoint lease keeps a lock that another owner took", async () => {
	await withTempDirectory(async (directory) => {
		const lockPath = join(directory, "job.checkpoint.save-lock");
		const lease = await acquireCheckpointSaveLock(lockPath);
		const otherOwner = JSON.stringify({ pid: process.pid, token: "other" });
		await writeFile(lockPath, otherOwner);
		await releaseCheckpointLease(lease);
		assert.equal(await readFile(lockPath, "utf8"), otherOwner);

		await rm(lockPath);
		const next = await acquireCheckpointSaveLock(lockPath);
		assert.equal(await createOwnerFileIfMissing(lockPath), undefined);
		await releaseCheckpointLease(next);
		assert.deepEqual(await readdir(directory), []);
	});
});

test("file checkpoint storage removes temporary files left by interrupted saves", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		await storage.save(checkpoint("crashed", 1));
		const path = join(directory, "crashed.checkpoint");
		const uuid = "0f0e0d0c-0b0a-4908-8706-050403020100";
		const youngUuid = "1f0e0d0c-0b0a-4908-8706-050403020100";
		const stale = [
			`${path}.${uuid}.tmp`,
			`${path}.save-lock.${uuid}.tmp`,
			`${path}.save-lock.${uuid}.stale`,
			join(`${path}.history`, `2-complete.bin.${uuid}.tmp`),
			join(`${path}.chunks`, `${"a".repeat(64)}.bin.${uuid}.tmp`),
			join(`${path}.chunks`, `.gc-lock.${uuid}.tmp`),
		];
		const kept = [
			// Possibly an active write.
			`${path}.${youngUuid}.tmp`,
			// Another job's files.
			join(directory, `crashed.checkpoint.other.checkpoint.${uuid}.tmp`),
			join(directory, `other.checkpoint.${uuid}.tmp`),
		];
		for (const file of [...stale, ...kept]) {
			await writeFile(file, "partial");
			await backdate(file, file.includes(youngUuid) ? 1_000 : 3_600_000);
		}

		await storage.save(checkpoint("crashed", 2));

		for (const file of stale) {
			await assert.rejects(readFile(file), { code: "ENOENT" }, file);
		}
		for (const file of kept) {
			assert.equal(await readFile(file, "utf8"), "partial");
		}
		assert.equal(
			await removeStaleTemporaryFiles(join(directory, "missing"), /x/u, 0),
			0,
		);
	});
});

test("checkpoint directory syncs tolerate platforms without directory handles", async (t) => {
	const missingDirectory = join(tmpdir(), "flink-ts-missing-directory");
	await syncDirectory(missingDirectory, "win32");
	if (process.platform !== "win32") {
		await assert.rejects(syncDirectory(missingDirectory), { code: "ENOENT" });
	}
	if (runningAsRoot) {
		t.skip("root can open unreadable directories");
		return;
	}
	await withTempDirectory(async (directory) => {
		const checkpoints = join(directory, "checkpoints");
		await mkdir(checkpoints);
		// Files can be created, but the directory itself cannot be opened,
		// as on Windows.
		await chmod(checkpoints, 0o300);
		try {
			const storage = new FileCheckpointStorage(checkpoints);
			await storage.save(checkpoint("no-directory-handle", 1));
			await storage.save(checkpoint("no-directory-handle", 2));
			assert.equal(
				(await storage.load("no-directory-handle"))?.checkpointId,
				2n,
			);
			const savepoint = join(checkpoints, "savepoint");
			await new FileSavepointStorage().save(savepoint, {
				jobName: "no-directory-handle",
				graphSignature: "graph-v1",
				checkpointId: 2n,
				operators: [],
				sinkStates: new Map(),
			});
			assert.equal(
				(await new FileSavepointStorage().load(savepoint))?.checkpointId,
				2n,
			);
		} finally {
			await chmod(checkpoints, 0o700);
		}
	});
});

test("file checkpoint storage rewrites state chunks that changed after it verified them", async () => {
	await withTempDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const jobName = "chunk-repair";
		const chunks = join(directory, `${jobName}.checkpoint.chunks`);
		const states = (value) =>
			new Map([
				["source:1", { offset: value }],
				["operator:2", { total: value }],
			]);
		const chunkFile = (value) =>
			`${createHash("sha256").update(serialize(value)).digest("hex")}.bin`;
		const save = (instance, checkpointId, value) =>
			instance.save({
				...checkpoint(jobName, checkpointId, states(value)),
				workerGroupWorkerCount: 2,
			});
		await save(storage, 1, 1);
		await save(storage, 2, 2);
		// Chunks of the older checkpoint are damaged in place and deleted.
		await writeFile(join(chunks, chunkFile({ offset: 1 })), "damaged");
		await rm(join(chunks, chunkFile({ total: 1 })));

		await save(storage, 3, 1);
		const loaded = await new FileCheckpointStorage(directory).load(jobName);
		assert.equal(loaded.workerGroupWorkerCount, 2);
		assert.deepEqual(loaded.states, states(1));

		// A chunk that a previous process wrote is reused after checking it.
		const otherChunks = join(directory, "other.checkpoint.chunks");
		await mkdir(otherChunks, { recursive: true });
		for (const value of [{ offset: 1 }, { total: 1 }]) {
			await writeFile(
				join(otherChunks, chunkFile(value)),
				await readFile(join(chunks, chunkFile(value))),
			);
		}
		const before = await readdir(otherChunks);
		await new FileCheckpointStorage(directory).save(
			checkpoint("other", 1, states(1)),
		);
		assert.deepEqual(
			(await readdir(otherChunks)).filter((file) => file.endsWith(".bin")),
			before,
		);

		// A path that cannot hold a chunk fails the save.
		await mkdir(join(chunks, chunkFile({ offset: 4 })));
		await assert.rejects(save(storage, 4, 4), { code: "EISDIR" });
	});
});

test("file checkpoint storage validates an unknown primary file before keeping it as a backup", async () => {
	await withTempDirectory(async (directory) => {
		const jobName = "unknown-primary";
		const path = join(directory, `${jobName}.checkpoint`);
		const writer = new FileCheckpointStorage(directory);
		await writer.save(checkpoint(jobName, 1, new Map([["source:1", 1]])));
		await writer.save(checkpoint(jobName, 2, new Map([["source:1", 2]])));
		// The primary holds an older valid checkpoint that no instance loaded.
		const olderGeneration = await readFile(
			join(`${path}.history`, "1-complete.bin"),
		);
		await writeFile(path, olderGeneration);

		await new FileCheckpointStorage(directory).save(
			checkpoint(jobName, 3, new Map([["source:1", 3]])),
		);
		assert.deepEqual(await readFile(`${path}.previous`), olderGeneration);

		// Many checkpoints in one instance keep a bounded set of known files.
		const busy = new FileCheckpointStorage(directory);
		for (let checkpointId = 1; checkpointId <= 70; checkpointId += 1) {
			await busy.save(
				checkpoint("busy", checkpointId, new Map([["source:1", checkpointId]])),
			);
		}
		assert.equal((await busy.load("busy"))?.checkpointId, 70n);
	});
});

test("file checkpoint storage skips an unreadable copy while comparing stored copies", async () => {
	await withTempDirectory(async (directory) => {
		const jobName = "unreadable-copy";
		const path = join(directory, `${jobName}.checkpoint`);
		const storage = new FileCheckpointStorage(directory);
		await storage.save(checkpoint(jobName, 1, new Map([["source:1", 1]])));
		// The primary copy references a chunk that does not exist.
		const envelope = deserialize(await readFile(path));
		envelope.snapshot.stateChunks.set("source:1", "f".repeat(64));
		await writeFile(path, serialize(envelope));

		const loaded = await new FileCheckpointStorage(directory).load(jobName);
		assert.equal(loaded.states.get("source:1"), 1);
	});
});

test("concurrent stale checkpoint cleaners leave one live lease", async () => {
	await withTempDirectory(async (directory) => {
		const path = join(directory, "job.save-lock");
		await writeFile(path, JSON.stringify({ pid: 2147483647 }));
		let active = 0,
			maximum = 0;
		await Promise.all(
			Array.from({ length: 6 }, async () => {
				const lease = await acquireCheckpointSaveLock(path);
				try {
					active++;
					maximum = Math.max(maximum, active);
					await new Promise((resolve) => setTimeout(resolve, 10));
					assert.equal(await readFile(path, "utf8"), lease.contents);
				} finally {
					active--;
					await releaseCheckpointLease(lease);
				}
			}),
		);
		assert.equal(maximum, 1);
		assert.deepEqual(await readdir(directory), []);
	});
});
