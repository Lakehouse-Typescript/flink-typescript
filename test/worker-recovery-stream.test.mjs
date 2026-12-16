import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { encodeCheckpointStream } from "../dist/stream/checkpoint-stream-format.js";
import { WorkerRecoveryStore } from "../dist/stream/worker-recovery-store.js";

function snapshot(checkpointId) {
	return {
		jobName: "job",
		graphSignature: "graph",
		checkpointId,
		states: new Map([["operator:1", undefined]]),
		pendingSinkCommits: new Map(),
	};
}

test("streamed recovery copies survive reads and release superseded parts", async () => {
	const store = new WorkerRecoveryStore();
	const transferId = randomUUID();
	const entries = new Map();
	const value = new Uint8Array(1_100_000).fill(7);
	try {
		const encoded = await encodeCheckpointStream(
			{
				template: { entries },
				sections: [
					{
						entries,
						async *read() {
							yield ["key", value];
							yield ["other", value];
						},
						close() {},
					},
				],
			},
			(bytes, digest) => store.putPart(transferId, digest, bytes),
		);
		const transfer = { transferId, root: encoded.bytes, parts: encoded.parts };
		assert.equal(encoded.parts.length, 2);
		const refs = new Map([["operator:1", transfer]]);
		await store.save(snapshot(1n), refs);
		store.discardPart(transferId);
		const manifest = await store.loadForWorker();
		assert.deepEqual(manifest.streamedStates, refs);
		assert.deepEqual(
			(await store.load()).states.get("operator:1").entries.get("key"),
			value,
		);
		assert.deepEqual(
			(await store.load()).states.get("operator:1").entries.get("other"),
			value,
		);
		assert.ok((await store.readPart(transferId, encoded.parts[0])).length > 0);
		await store.save(snapshot(2n));
		await assert.rejects(store.readPart(transferId, encoded.parts[0]));
		assert.equal((await store.load()).checkpointId, 2n);
	} finally {
		await store.close();
	}
	await assert.rejects(
		store.putPart(transferId, "0".repeat(64), value),
		/closed/u,
	);
});

test("invalid streamed recovery manifests leave the last copy intact", async () => {
	const store = new WorkerRecoveryStore();
	try {
		await store.save(snapshot(1n));
		const invalid = new Map([
			[
				"missing",
				{ transferId: randomUUID(), root: Buffer.alloc(0), parts: [] },
			],
		]);
		await assert.rejects(
			store.save(snapshot(2n), invalid),
			/Invalid streamed recovery state/u,
		);
		assert.equal((await store.load()).checkpointId, 1n);
	} finally {
		await store.close();
	}
});
