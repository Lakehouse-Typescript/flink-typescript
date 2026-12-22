import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { deserialize, serialize } from "node:v8";
import {
	FileCheckpointStorage,
	FileSpillStateBackend,
	InvalidCheckpointFileError,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
} from "../dist/index.js";
import { checkpointSegments } from "../dist/stream/checkpoint-segments.js";

function data(size) {
	const bytes = Buffer.allocUnsafe(size);
	let seed = 123456789;
	for (let index = 0; index < size; index++) {
		seed ^= seed << 13;
		seed ^= seed >>> 17;
		seed ^= seed << 5;
		bytes[index] = seed & 255;
	}
	return bytes;
}

function checkpoint(id, payload) {
	return {
		jobName: "segments",
		graphSignature: "graph",
		checkpointId: BigInt(id),
		states: new Map([
			["operator:1", { payload }],
			["source:0", { offset: id }],
		]),
		pendingSinkCommits: new Map(),
	};
}

async function withDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-checkpoint-segments-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("checkpoint segment boundaries are deterministic and preserve every byte", () => {
	for (const bytes of [Buffer.alloc(0), data(100), data(3 * 1024 * 1024)]) {
		const segments = [...checkpointSegments(bytes)];
		assert.deepEqual(Buffer.concat(segments), bytes);
		assert.deepEqual(
			segments.map(({ length }) => length),
			[...checkpointSegments(bytes)].map(({ length }) => length),
		);
		assert.ok(segments.every(({ length }) => length <= 1024 * 1024));
	}
});

test("segmented checkpoints reuse unchanged data and restore across storage instances", async () => {
	await withDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory, {
			segmentLargeStates: true,
		});
		const path = join(directory, "segments.checkpoint");
		const first = data(4 * 1024 * 1024);
		const second = Buffer.concat([
			first.subarray(0, 100),
			Buffer.from("inserted bytes"),
			first.subarray(100),
		]);
		await storage.save(checkpoint(1, first));
		const initial = deserialize(await readFile(path));
		assert.equal(initial.formatVersion, 6);
		assert.equal(initial.manifestVersion, 4);
		const firstParts = initial.snapshot.segments.get(
			initial.snapshot.stateChunks.get("operator:1"),
		);
		assert.ok(firstParts.length > 2);
		await storage.save(checkpoint(2, second));
		const next = deserialize(await readFile(path));
		const nextParts = next.snapshot.segments.get(
			next.snapshot.stateChunks.get("operator:1"),
		);
		assert.ok(
			nextParts.filter((digest) => firstParts.includes(digest)).length >=
				firstParts.length - 2,
		);
		assert.deepEqual(
			await new FileCheckpointStorage(directory).load("segments"),
			checkpoint(2, second),
		);
		await new FileCheckpointStorage(directory).save(
			checkpoint(3, Buffer.from("small")),
		);
		assert.equal(deserialize(await readFile(path)).manifestVersion, 3);
		assert.deepEqual(
			await storage.load("segments"),
			checkpoint(3, Buffer.from("small")),
		);
		await storage.save(checkpoint(4, data(4 * 1024 * 1024).fill(7)));
		const files = new Set(await readdir(`${path}.chunks`));
		for (const digest of firstParts.filter((part) => !nextParts.includes(part)))
			assert.equal(files.has(`${digest}.bin`), false);
	});
});

test("segmented checkpoints detect damaged parts and inconsistent roots", async () => {
	await withDirectory(async (directory) => {
		const storage = new FileCheckpointStorage(directory, {
			segmentLargeStates: true,
		});
		const path = join(directory, "segments.checkpoint");
		await storage.save(checkpoint(1, data(2 * 1024 * 1024)));
		const envelope = deserialize(await readFile(path));
		const root = envelope.snapshot.stateChunks.get("operator:1");
		const parts = envelope.snapshot.segments.get(root);
		const partPath = join(`${path}.chunks`, `${parts[0]}.bin`);
		const original = await readFile(partPath);
		await rm(partPath);
		await assert.rejects(
			new FileCheckpointStorage(directory).load("segments"),
			InvalidCheckpointFileError,
		);
		await writeFile(partPath, "damaged");
		await assert.rejects(
			new FileCheckpointStorage(directory).load("segments"),
			InvalidCheckpointFileError,
		);
		await writeFile(partPath, original);
		parts.reverse();
		await writeFile(path, serialize(envelope));
		await writeFile(
			join(`${path}.history`, "1-complete.bin"),
			serialize(envelope),
		);
		await assert.rejects(
			new FileCheckpointStorage(directory).load("segments"),
			InvalidCheckpointFileError,
		);
		parts[0] = "invalid";
		await writeFile(path, serialize(envelope));
		await writeFile(
			join(`${path}.history`, "1-complete.bin"),
			serialize(envelope),
		);
		await assert.rejects(
			new FileCheckpointStorage(directory).load("segments"),
			InvalidCheckpointFileError,
		);
	});
});

test("segmentation is opt-in and options are captured at construction", async () => {
	await withDirectory(async (directory) => {
		assert.throws(
			() => new FileCheckpointStorage(directory, { segmentLargeStates: "yes" }),
			TypeError,
		);
		const options = { segmentLargeStates: false };
		const storage = new FileCheckpointStorage(directory, options);
		options.segmentLargeStates = true;
		await storage.save(checkpoint(1, data(2 * 1024 * 1024)));
		assert.equal(
			deserialize(await readFile(join(directory, "segments.checkpoint")))
				.manifestVersion,
			3,
		);
	});
});

test("prepared and completed checkpoints can use different storage formats", async () => {
	await withDirectory(async (directory) => {
		const segmented = new FileCheckpointStorage(directory, {
			segmentLargeStates: true,
		});
		const regular = new FileCheckpointStorage(directory);
		const payload = data(2 * 1024 * 1024);
		const prepared = {
			...checkpoint(1, payload),
			pendingSinkCommits: new Map([[2, "commit"]]),
		};
		await segmented.save(prepared);
		await regular.save(checkpoint(1, payload));
		assert.deepEqual(await segmented.load("segments"), checkpoint(1, payload));
		await assert.rejects(
			segmented.save(checkpoint(1, data(2 * 1024 * 1024).fill(0))),
			/conflicting state/u,
		);
	});
});

for (const backend of ["heap", "spill"]) {
	test(`a restarted job restores large ${backend} state from a segmented checkpoint`, {
		timeout: 20_000,
	}, async () => {
		await withDirectory(async (directory) => {
			const payload = data(2 * 1024 * 1024);
			const restoredPositions = [];
			let position = 0;
			let resumeFailure;
			const checkpointCompleted = new Promise((resolve) => {
				resumeFailure = resolve;
			});
			const source = {
				supportsRestore: true,
				checkpointMode: "request",
				restoreState(state) {
					position = state ?? 0;
					restoredPositions.push(position);
				},
				snapshotState() {
					return position;
				},
				async *openWithCheckpoints() {
					if (position === 0) {
						position = 1;
						yield { kind: "record", value: "first" };
						await checkpointCompleted;
						throw new Error("restart after checkpoint");
					}
					position = 2;
					yield { kind: "record", value: "second" };
				},
				notifyCheckpointComplete() {
					resumeFailure();
				},
			};
			const storage = new FileCheckpointStorage(directory, {
				segmentLargeStates: true,
			});
			const environment = new StreamExecutionEnvironment()
				.enableCheckpointing({ intervalMs: 20, storage })
				.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
			if (backend === "spill") {
				environment.setStateBackend(
					new FileSpillStateBackend({ directory: join(directory, "spill") }),
				);
			}
			const descriptor = new ValueStateDescriptor("large-value");
			let state;
			environment
				.fromSource(source, "source")
				.keyBy(() => "key")
				.process({
					open(context) {
						state = context.getState(descriptor);
					},
					processElement(value, _context, out) {
						if (value === "first") state.update(payload);
						else assert.deepEqual(Buffer.from(state.value()), payload);
						out.collect(value);
					},
				})
				.sinkTo({
					async write(records) {
						for await (const _record of records) {
						}
					},
				});
			await environment.execute("segmented-restart");
			assert.deepEqual(restoredPositions, [0, 1]);
			const envelope = deserialize(
				await readFile(join(directory, "segmented-restart.checkpoint")),
			);
			assert.equal(envelope.formatVersion, 6);
			assert.equal(envelope.manifestVersion, 4);
		});
	});
}
