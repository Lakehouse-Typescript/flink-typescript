import assert from "node:assert/strict";
import { syncBuiltinESMExports } from "node:module";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import v8 from "node:v8";
import {
	FileCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";
import {
	encodeCheckpoint,
	VerifiedChunks,
	writeStateSegments,
} from "../dist/stream/checkpoint-file-format.js";
import { saveCheckpointSnapshot } from "../dist/stream/checkpoint-storage.js";

async function withDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-encoding-cache-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("checkpoint chunks are written in bounded batches and drained on failure", async () => {
	await withDirectory(async (directory) => {
		const pending = [];
		const chunks = new VerifiedChunks();
		chunks.has = () =>
			new Promise((resolve, reject) => pending.push({ resolve, reject }));
		const states = new Map(
			Array.from({ length: 8 }, (_, index) => [`operator:${index}`, { index }]),
		);
		const failure = new Error("chunk failed");
		let settled = false;
		const encoding = encodeCheckpoint(
			{
				jobName: "batch",
				graphSignature: "graph",
				checkpointId: 1n,
				states,
				pendingSinkCommits: new Map(),
			},
			directory,
			chunks,
		).then(
			() => {
				settled = true;
			},
			(error) => {
				settled = true;
				return error;
			},
		);
		assert.equal(pending.length, 4);
		pending[0].reject(failure);
		await new Promise((resolve) => setImmediate(resolve));
		assert.equal(settled, false);
		for (const write of pending.slice(1)) write.reject(failure);
		assert.equal(await encoding, failure);
		assert.equal(pending.length, 4);
	});
});

test("serialization errors drain previously queued checkpoint writes", async () => {
	await withDirectory(async (directory) => {
		let release;
		const chunks = new VerifiedChunks();
		chunks.has = () =>
			new Promise((resolve) => {
				release = resolve;
			});
		const failure = new Error("serialization failed");
		const states = new Map([
			["operator:1", { value: 1 }],
			[
				"operator:2",
				{
					get value() {
						throw failure;
					},
				},
			],
		]);
		let settled = false;
		const encoding = encodeCheckpoint(
			{
				jobName: "drain",
				graphSignature: "graph",
				checkpointId: 1n,
				states,
				pendingSinkCommits: new Map(),
			},
			directory,
			chunks,
		).catch((error) => {
			settled = true;
			return error;
		});
		await new Promise((resolve) => setImmediate(resolve));
		assert.equal(settled, false);
		release(true);
		assert.equal(await encoding, failure);
	});
});

test("large state values are written in separate batches", async () => {
	await withDirectory(async (directory) => {
		const pending = [];
		const chunks = new VerifiedChunks();
		chunks.has = () =>
			new Promise((resolve, reject) => pending.push({ resolve, reject }));
		const states = new Map([
			["operator:1", Buffer.alloc(5 * 1024 * 1024, 1)],
			["operator:2", Buffer.alloc(5 * 1024 * 1024, 2)],
		]);
		const failure = new Error("chunk failed");
		const encoding = encodeCheckpoint(
			{
				jobName: "large",
				graphSignature: "graph",
				checkpointId: 1n,
				states,
				pendingSinkCommits: new Map(),
			},
			directory,
			chunks,
		).catch((error) => error);
		assert.equal(pending.length, 1);
		pending[0].reject(failure);
		assert.equal(await encoding, failure);
		assert.equal(pending.length, 1);
	});
});

test("segment writes are bounded and drain before a failure is returned", async () => {
	const pending = [];
	const failure = new Error("write failed");
	let settled = false;
	const writing = writeStateSegments(
		Buffer.alloc(5 * 1024 * 1024),
		() => new Promise((resolve, reject) => pending.push({ resolve, reject })),
	).then(
		() => {
			settled = true;
		},
		(error) => {
			settled = true;
			return error;
		},
	);
	assert.equal(pending.length, 4);
	pending[0].reject(failure);
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(settled, false);
	for (const write of pending.slice(1)) write.resolve();
	assert.equal(await writing, failure);
	assert.equal(pending.length, 4);
});

for (const segmented of [false, true]) {
	test(`checkpoint phases reuse verified encodings with segmentation ${segmented}`, async () => {
		await withDirectory(async (directory) => {
			const storage = new FileCheckpointStorage(directory, {
				segmentLargeStates: segmented,
			});
			const cache = new Map();
			const payload = Buffer.alloc(2 * 1024 * 1024, 7);
			let reads = 0;
			const state = {
				get payload() {
					reads++;
					return payload;
				},
			};
			const states = new Map([
				["operator:1", state],
				["sink:2", { position: 1 }],
			]);
			const prepared = {
				jobName: "cache",
				graphSignature: "graph",
				checkpointId: 1n,
				states,
				pendingSinkCommits: new Map([[2, "commit"]]),
			};
			await saveCheckpointSnapshot(storage, prepared, cache);
			assert.equal(reads, 1);
			states.set("sink:2", { position: 2 });
			const completed = { ...prepared, pendingSinkCommits: new Map() };
			await saveCheckpointSnapshot(storage, completed, cache);
			assert.equal(reads, 1);
			const restored = await storage.load("cache");
			assert.deepEqual(restored.states.get("operator:1"), { payload });
			assert.deepEqual(restored.states.get("sink:2"), { position: 2 });
		});
	});
}

test("a missing cached chunk is rebuilt before completing encoding", async () => {
	await withDirectory(async (directory) => {
		const cache = new Map();
		const chunks = new VerifiedChunks();
		const payload = Buffer.alloc(2 * 1024 * 1024, 9);
		let reads = 0;
		const state = {
			get payload() {
				reads++;
				return payload;
			},
		};
		const prepared = {
			jobName: "repair",
			graphSignature: "graph",
			checkpointId: 1n,
			states: new Map([["operator:1", state]]),
			pendingSinkCommits: new Map([[1, "commit"]]),
		};
		const initial = await encodeCheckpoint(
			prepared,
			directory,
			chunks,
			true,
			cache,
		);
		const part = cache.get("operator:1").parts[0];
		const path = join(directory, `${part}.bin`);
		const bytes = await readFile(path);
		await rm(path);
		const completed = await encodeCheckpoint(
			{ ...prepared, pendingSinkCommits: new Map() },
			directory,
			chunks,
			true,
			cache,
		);
		assert.equal(reads, 2);
		assert.deepEqual(
			completed.descriptor.stateDigests,
			initial.descriptor.stateDigests,
		);
		assert.deepEqual(await readFile(path), bytes);
	});
});

test("public file saves re-encode mutable values on each call", async () => {
	await withDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory);
		const value = { count: 1 };
		const snapshot = {
			jobName: "mutable",
			graphSignature: "graph",
			checkpointId: 1n,
			states: new Map([["operator:1", value]]),
			pendingSinkCommits: new Map(),
		};
		await storage.save(snapshot);
		value.count = 2;
		await assert.rejects(storage.save(snapshot), /conflicting state/u);
		assert.deepEqual((await storage.load("mutable")).states.get("operator:1"), {
			count: 1,
		});
	});
});

test("a job reuses source encodings across a two-phase sink commit", async () => {
	await withDirectory(async (directory) => {
		const serialize = v8.serialize;
		let encodings = 0;
		let commits = 0;
		try {
			v8.serialize = (value) => {
				if (value?.checkpointProbe === true) encodings++;
				return serialize(value);
			};
			syncBuiltinESMExports();
			const env = new StreamExecutionEnvironment().enableCheckpointing({
				intervalMs: 60_000,
				storage: new FileCheckpointStorage(directory),
			});
			env
				.fromCheckpointableSource({
					checkpointMode: "end",
					restoreState() {},
					snapshotState() {
						return { checkpointProbe: true, position: 1 };
					},
					*open() {
						yield 1;
					},
				})
				.sinkTo({
					stateKey: "sink:commit",
					async write(records) {
						for await (const _record of records) {
						}
					},
					prepareCheckpoint() {
						return "staged";
					},
					commitCheckpoint() {
						commits++;
						return { committed: true };
					},
				});
			await env.execute("encoding-cache");
			assert.equal(commits, 1);
			assert.equal(encodings, 1);
		} finally {
			v8.serialize = serialize;
			syncBuiltinESMExports();
		}
	});
});
