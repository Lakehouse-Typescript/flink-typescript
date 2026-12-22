import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { deserialize, serialize } from "node:v8";
import { InvalidCheckpointFileError } from "../dist/index.js";
import { parseCheckpointFile } from "../dist/stream/checkpoint-file-format.js";
import {
	FileCheckpointStorage,
	FileSavepointStorage,
} from "../dist/stream/checkpoint-storage.js";

test("checkpoint manifests detect changed bytes and read legacy files", async () => {
	const directory = await mkdtemp(join(tmpdir(), "checkpoint-integrity-"));
	try {
		const snapshot = {
			jobName: "integrity",
			graphSignature: "graph",
			checkpointId: 7n,
			states: new Map([["operator:1", { count: 42 }]]),
			pendingSinkCommits: new Map([[1, { rows: ["a"] }]]),
		};
		await new FileCheckpointStorage(directory).save(snapshot);
		const path = join(directory, "integrity.checkpoint");
		const bytes = await readFile(path);
		assert.equal(deserialize(bytes).formatVersion, 6);
		for (let index = 0; index < bytes.length; index++) {
			const damaged = Buffer.from(bytes);
			damaged[index] ^= 1;
			assert.throws(
				() => parseCheckpointFile(path, damaged, "integrity"),
				InvalidCheckpointFileError,
			);
		}
		const legacy = serialize({ formatVersion: 2, snapshot });
		assert.equal(
			parseCheckpointFile(path, legacy, "integrity").inline.checkpointId,
			7n,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("savepoints detect changed bytes and read legacy files", async () => {
	const directory = await mkdtemp(join(tmpdir(), "savepoint-integrity-"));
	try {
		const path = join(directory, "savepoint");
		const storage = new FileSavepointStorage();
		const snapshot = {
			jobName: "integrity",
			graphSignature: "graph",
			topologySignature: "topology",
			checkpointId: 1n,
			operators: [],
			sinkStates: new Map(),
		};
		await storage.save(path, snapshot);
		const bytes = await readFile(path);
		bytes[bytes.length - 1] ^= 1;
		await writeFile(path, bytes);
		await assert.rejects(storage.load(path), /Invalid savepoint/u);
		await writeFile(path, serialize({ formatVersion: 2, snapshot }));
		assert.equal((await storage.load(path)).checkpointId, 1n);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
