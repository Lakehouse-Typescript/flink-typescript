import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { deserialize } from "node:v8";
import {
	FileCheckpointStorage,
	checkpointSaveDigest,
} from "../dist/stream/checkpoint-storage.js";
import { WorkerRecoveryStorage } from "../dist/stream/worker-recovery-storage.js";

function snapshot(checkpointId, value) {
	return {
		jobName: "job",
		graphSignature: "graph",
		checkpointId,
		states: new Map([["operator:1", { value }]]),
		pendingSinkCommits: new Map(),
	};
}

test("recovery reuses a matching verified manifest and loads changed files", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-recovery-manifest-"));
	try {
		const storage = new FileCheckpointStorage(directory);
		const recovery = snapshot(1n, "first");
		await storage.save(recovery);
		const digest = checkpointSaveDigest(storage, recovery);
		assert.match(digest, /^[a-f0-9]{64}$/u);
		const wrapper = new WorkerRecoveryStorage(storage, {}, recovery, digest);
		assert.equal(await wrapper.load("job"), recovery);
		assert.equal(await storage.matchesManifest("other", digest), false);
		await new FileCheckpointStorage(directory).save(snapshot(2n, "second"));
		assert.deepEqual(await wrapper.load("job"), snapshot(2n, "second"));
		const path = join(directory, "job.checkpoint");
		const manifest = deserialize(await readFile(path));
		await writeFile(join(directory, "job.checkpoint"), "broken");
		assert.deepEqual(await wrapper.load("job"), snapshot(2n, "second"));
		const chunk = manifest.snapshot.stateChunks.get("operator:1");
		await writeFile(join(`${path}.chunks`, `${chunk}.bin`), "broken");
		await assert.rejects(wrapper.load("job"), /Invalid checkpoint file/u);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
