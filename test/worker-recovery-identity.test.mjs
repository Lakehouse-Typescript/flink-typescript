import assert from "node:assert/strict";
import { mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FileCheckpointStorage,
	checkpointSaveDigest,
} from "../dist/stream/checkpoint-storage.js";
import { InvalidCheckpointFileError } from "../dist/stream/checkpoint-file-format.js";
import { WorkerRecoveryStorage } from "../dist/stream/worker-recovery-storage.js";
import { WorkerRecoveryStore } from "../dist/stream/worker-recovery-store.js";

function snapshot(id) {
	return {
		jobName: "identity",
		graphSignature: "graph",
		checkpointId: BigInt(id),
		states: new Map([["operator:1", { value: id }]]),
		pendingSinkCommits: new Map(),
	};
}

async function withDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-recovery-identity-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("matching verified recovery reuses the supervisor snapshot", async () => {
	await withDirectory(async (directory) => {
		const files = new FileCheckpointStorage(directory);
		const supervisor = new WorkerRecoveryStore();
		try {
			const first = snapshot(1);
			await new WorkerRecoveryStorage(
				files,
				{
					storeRecoverySnapshot: (value, digest) =>
						supervisor.save(value, undefined, digest),
				},
				undefined,
			).save(first);
			const recovery = await supervisor.loadForWorker();
			assert.match(recovery.fileDigest, /^[a-f0-9]{64}$/u);
			assert.equal(checkpointSaveDigest(files, { ...first }), undefined);
			const reader = new FileCheckpointStorage(directory);
			reader.readNewest = async () => {
				throw new Error("unexpected materialization");
			};
			assert.equal(
				await new WorkerRecoveryStorage(
					reader,
					{},
					recovery.snapshot,
					recovery.fileDigest,
				).load("identity"),
				recovery.snapshot,
			);
		} finally {
			await supervisor.close();
		}
	});
});

test("changed, missing, and damaged files retain normal recovery behavior", async () => {
	await withDirectory(async (directory) => {
		const files = new FileCheckpointStorage(directory);
		const first = snapshot(1);
		await files.save(first);
		const digest = checkpointSaveDigest(files, first);
		const recovery = new WorkerRecoveryStorage(files, {}, first, digest);
		await files.save(snapshot(2));
		assert.equal((await recovery.load("identity")).checkpointId, 2n);
		const chunks = await readdir(join(directory, "identity.checkpoint.chunks"));
		for (const chunk of chunks.filter((name) => name.endsWith(".bin")))
			await writeFile(
				join(directory, "identity.checkpoint.chunks", chunk),
				"damaged",
			);
		await assert.rejects(recovery.load("identity"), InvalidCheckpointFileError);
	});
	await withDirectory(async (directory) => {
		const recovery = snapshot(1);
		assert.equal(
			await new WorkerRecoveryStorage(
				new FileCheckpointStorage(directory),
				{},
				recovery,
				"missing",
			).load("identity"),
			recovery,
		);
	});
});

test("custom file storage methods keep their recovery semantics", async () => {
	await withDirectory(async (directory) => {
		class CustomFiles extends FileCheckpointStorage {
			async load() {
				return snapshot(2);
			}
			async save() {}
		}
		const files = new CustomFiles(directory);
		const first = snapshot(1);
		await files.save(first);
		assert.equal(checkpointSaveDigest(files, first), undefined);
		assert.equal(
			(
				await new WorkerRecoveryStorage(files, {}, first, "unused").load(
					"identity",
				)
			).checkpointId,
			2n,
		);
	});
});
