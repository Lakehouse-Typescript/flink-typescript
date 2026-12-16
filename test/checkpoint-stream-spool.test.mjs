import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import { access, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { join } from "node:path";
import test from "node:test";
import { PendingCheckpointState } from "../dist/stream/checkpoint-pending.js";
import { encodeCheckpointStream } from "../dist/stream/checkpoint-stream-format.js";
import { CheckpointStreamSpool } from "../dist/stream/checkpoint-stream-spool.js";

test("concurrent writes publish only complete checkpoint parts", async () => {
	const spool = new CheckpointStreamSpool();
	const id = randomUUID();
	const bytes = Buffer.from("checkpoint part");
	const digest = createHash("sha256").update(bytes).digest("hex");
	const original = fs.writeFile;
	let started;
	let resume;
	const writing = new Promise((resolve) => {
		started = resolve;
	});
	const paused = new Promise((resolve) => {
		resume = resolve;
	});
	let first = true;
	fs.writeFile = async (path, data, options) => {
		if (!first) return original(path, data, options);
		first = false;
		await original(path, data.subarray(0, 3), options);
		started();
		await paused;
		return original(path, data);
	};
	syncBuiltinESMExports();
	const pending = spool.put(id, digest, bytes);
	try {
		await writing;
		await spool.put(id, digest, bytes);
		assert.deepEqual(await spool.read(id, digest), bytes);
	} finally {
		resume();
		await pending;
		fs.writeFile = original;
		syncBuiltinESMExports();
		spool.close();
	}
});

test("transferred streams replay from disk and release their files", async () => {
	const spool = new CheckpointStreamSpool();
	const id = randomUUID();
	const entries = new Map();
	const plan = {
		template: { entries },
		sections: [
			{
				entries,
				async *read() {
					yield ["a", { value: 1 }];
					yield ["b", 2];
				},
				close() {},
			},
		],
	};
	try {
		const { bytes: root, parts } = await encodeCheckpointStream(
			plan,
			(bytes, digest) => spool.put(id, digest, bytes),
		);
		const transfer = { transferId: id, root, parts };
		const directory = spool.directory;
		const pending = spool.open(transfer);
		assert.deepEqual(
			(await pending.result).entries,
			new Map([
				["a", { value: 1 }],
				["b", 2],
			]),
		);
		await assert.rejects(access(join(directory, id)));
		await assert.rejects(spool.read(id, parts[0]), /ENOENT/u);
	} finally {
		spool.close();
	}
});

test("spool validates references and detects damaged parts", async () => {
	const spool = new CheckpointStreamSpool();
	const id = randomUUID();
	const entries = new Map();
	const plan = {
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
	};
	try {
		const { bytes: root, parts } = await encodeCheckpointStream(
			plan,
			(bytes, digest) => spool.put(id, digest, bytes),
		);
		await assert.rejects(
			spool.put("../bad", parts[0], Buffer.alloc(0)),
			/reference/u,
		);
		await assert.rejects(spool.put(id, "bad", Buffer.alloc(0)), /reference/u);
		await assert.rejects(spool.put(id, parts[0], Buffer.alloc(0)), /digest/u);
		assert.throws(
			() => spool.open({ transferId: "bad", root, parts }),
			/reference/u,
		);
		assert.throws(
			() => spool.open({ transferId: id, root, parts: [] }),
			/references/u,
		);
		await writeFile(join(spool.directory, id, parts[0]), "corrupt");
		await assert.rejects(
			spool.open({ transferId: id, root, parts }).result,
			/digest/u,
		);
	} finally {
		spool.close();
	}
	spool.close();
	await assert.rejects(
		spool.put(id, "0".repeat(64), Buffer.alloc(0)),
		/closed/u,
	);
});

test("a transferred capture can still be materialized for another consumer", async () => {
	const entries = new Map();
	const plan = {
		template: { entries },
		sections: [
			{
				entries,
				async *read() {
					yield ["key", 1];
				},
				close() {},
			},
		],
	};
	const state = new PendingCheckpointState(undefined, plan);
	assert.equal(state.takeStream(), plan);
	state.provideReplayStream(Promise.resolve(plan));
	assert.deepEqual((await state.result).entries, new Map([["key", 1]]));
	assert.throws(
		() => state.provideReplayStream(Promise.resolve(plan)),
		/cannot be replayed/u,
	);
});
