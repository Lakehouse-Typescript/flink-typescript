import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FileCheckpointStorage,
	MemoryCheckpointStorage,
} from "../dist/stream/checkpoint-storage.js";
import { cloneCheckpointState } from "../dist/stream/checkpoint-values.js";

test("checkpoint copies detach shared bytes and preserve graph links", () => {
	const buffer = new SharedArrayBuffer(16);
	const bytes = new Uint8Array(buffer, 4, 4);
	const view = new DataView(buffer, 4, 4);
	bytes[0] = 42;
	const state = {
		buffer,
		bytes,
		view,
		map: new Map(),
		set: new Set(),
		error: new Error("cause", { cause: buffer }),
	};
	state.self = state;
	state.map.set(buffer, bytes);
	state.set.add(view);
	const copy = cloneCheckpointState(state);
	assert.notEqual(copy.buffer, buffer);
	assert.equal(copy.self, copy);
	assert.equal(copy.bytes.buffer, copy.buffer);
	assert.equal(copy.view.buffer, copy.buffer);
	assert.equal(copy.map.get(copy.buffer), copy.bytes);
	assert.equal(copy.set.has(copy.view), true);
	assert.equal(copy.error.cause, copy.buffer);
	bytes[0] = 7;
	assert.equal(copy.view.getUint8(0), 42);
	copy.bytes[0] = 12;
	assert.equal(bytes[0], 7);
});

test("memory checkpoints isolate shared bytes on save and load", async () => {
	const storage = new MemoryCheckpointStorage();
	const bytes = new Uint8Array(new SharedArrayBuffer(2));
	bytes[0] = 1;
	await storage.save({
		jobName: "shared",
		graphSignature: "graph",
		checkpointId: 1n,
		states: new Map([["state", bytes]]),
		pendingSinkCommits: new Map(),
	});
	bytes[0] = 2;
	const first = (await storage.load("shared")).states.get("state");
	assert.equal(first[0], 1);
	first[0] = 3;
	assert.equal((await storage.load("shared")).states.get("state")[0], 1);
});

test("shared WebAssembly memory and growable buffers report unsupported copies", () => {
	const memory = new WebAssembly.Memory({
		initial: 1,
		maximum: 1,
		shared: true,
	});
	assert.throws(
		() => cloneCheckpointState({ memory }),
		/Shared WebAssembly memory/u,
	);
	const growable = new SharedArrayBuffer(4, { maxByteLength: 8 });
	if (growable.growable)
		assert.throws(
			() => cloneCheckpointState(growable),
			/Growable shared buffers/u,
		);
});

test("file checkpoints report shared buffers that cannot be serialized", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-shared-checkpoint-"));
	try {
		const storage = new FileCheckpointStorage(directory);
		await assert.rejects(
			storage.save({
				jobName: "shared",
				graphSignature: "graph",
				checkpointId: 1n,
				states: new Map([["state", new SharedArrayBuffer(4)]]),
				pendingSinkCommits: new Map(),
			}),
			/SharedArrayBuffer/u,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
