import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import test from "node:test";
import { encodeCheckpointStream } from "../dist/stream/checkpoint-stream-format.js";
import { WorkerGroupCoordinator } from "../dist/stream/worker-group-coordinator.js";
import { WorkerRecoveryStore } from "../dist/stream/worker-recovery-store.js";

test("stopped groups discard staged parts after pending saves", async () => {
	const store = new WorkerRecoveryStore();
	const retained = randomUUID();
	const abandoned = randomUUID();
	try {
		const entries = new Map();
		const encoded = await encodeCheckpointStream(
			{
				template: { entries },
				sections: [
					{
						entries,
						async *read() {
							yield ["key", 42];
						},
						close() {},
					},
				],
			},
			(bytes, digest) => store.putPart(retained, digest, bytes),
		);
		const snapshot = {
			jobName: "job",
			graphSignature: "graph",
			checkpointId: 1n,
			states: new Map([["operator:1", undefined]]),
			pendingSinkCommits: new Map(),
		};
		const saving = store.save(
			snapshot,
			new Map([
				[
					"operator:1",
					{
						transferId: retained,
						root: encoded.bytes,
						parts: encoded.parts,
					},
				],
			]),
		);
		const bytes = Buffer.from("abandoned");
		const digest = createHash("sha256").update(bytes).digest("hex");
		const writing = store.putPart(abandoned, digest, bytes);
		bytes.fill(0);
		const cleaning = store.discardUnretainedParts();
		await Promise.all([saving, writing, cleaning]);
		assert.ok((await store.readPart(retained, encoded.parts[0])).length);
		await assert.rejects(store.readPart(abandoned, digest));
		assert.deepEqual(
			(await store.load()).states.get("operator:1").entries,
			new Map([["key", 42]]),
		);
		const another = randomUUID();
		const part = Buffer.from("abandoned");
		await store.putPart(another, digest, part);
		const group = new WorkerGroupCoordinator(
			[{ id: "worker", slots: 1 }],
			undefined,
			{
				recoveryStore: store,
			},
		);
		void group.completion.catch(() => {});
		group.close();
		await assert.rejects(group.completion);
		await store.loadForWorker();
		await assert.rejects(store.readPart(another, digest));
		assert.ok((await store.readPart(retained, encoded.parts[0])).length);
	} finally {
		await store.close();
	}
});
