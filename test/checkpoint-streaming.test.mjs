import assert from "node:assert/strict";
import {
	mkdir,
	mkdtemp,
	readFile,
	readdir,
	rm,
	writeFile,
} from "node:fs/promises";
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
import { CheckpointCoordinator } from "../dist/stream/checkpoint-coordinator.js";
import {
	captureCheckpointState,
	combineCheckpointStates,
	enableCheckpointStreaming,
	mapCheckpointState,
	materializeCheckpointBarrier,
	PendingCheckpointState,
} from "../dist/stream/checkpoint-pending.js";
import {
	encodeCheckpoint,
	VerifiedChunks,
} from "../dist/stream/checkpoint-file-format.js";
import {
	decodeCheckpointStream,
	encodeCheckpointStream,
	verifyCheckpointStream,
} from "../dist/stream/checkpoint-stream-format.js";
import { KeyedStateBackend } from "../dist/stream/managed-state.js";

async function withStores(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-stream-checkpoint-"));
	const spill = new FileSpillStateBackend({
		directory: join(directory, "spill"),
	});
	const storage = spill.createStateStorage({
		jobName: "stream",
		executionId: "stream",
		operatorId: 1,
		storeName: "keyed-state",
	});
	try {
		await run(directory, spill, storage);
	} finally {
		spill.cleanupExecution("stream");
		await rm(directory, { recursive: true, force: true });
	}
}

function fill(storage, count = 300, bytes = 8192) {
	const backend = new KeyedStateBackend(undefined, undefined, storage);
	const state = backend.getState(new ValueStateDescriptor("value"));
	for (let key = 0; key < count; key++) {
		backend.setCurrentKey(key);
		state.update({ key, bytes: new Uint8Array(bytes).fill(key % 251) });
	}
	return { backend, state };
}

function snapshot(state, id = 1n) {
	return {
		jobName: "stream",
		graphSignature: "graph",
		checkpointId: id,
		states: new Map([["operator:1", state]]),
		pendingSinkCommits: new Map(),
	};
}

test("streamed spill checkpoints retain barrier values and collect obsolete parts", async () => {
	await withStores(async (directory, _spill, storage) => {
		const { backend, state } = fill(storage);
		const expected = backend.snapshot();
		const signal = new AbortController().signal;
		enableCheckpointStreaming(signal);
		const pending = mapCheckpointState(
			captureCheckpointState(backend, signal),
			(value) => ({
				version: 1,
				state: value,
			}),
		);
		assert.ok(pending instanceof PendingCheckpointState);
		assert.equal(pending.stream.template.state.entries.size, 0);
		backend.setCurrentKey(0);
		state.update("new");
		const checkpoints = new FileCheckpointStorage(directory, {
			streamSpillStates: true,
		});
		await checkpoints.save(snapshot(pending));
		const path = join(directory, "stream.checkpoint");
		const manifest = deserialize(await readFile(path));
		assert.equal(manifest.formatVersion, 6);
		assert.equal(manifest.manifestVersion, 5);
		const root = manifest.snapshot.stateChunks.get("operator:1");
		const parts = manifest.snapshot.streams.get(root);
		assert.ok(parts.length >= 3);
		assert.deepEqual(
			(await new FileCheckpointStorage(directory).load("stream")).states.get(
				"operator:1",
			),
			{
				version: 1,
				state: expected,
			},
		);
		await checkpoints.save(snapshot({ ordinary: true }, 2n));
		await checkpoints.save(snapshot({ ordinary: true }, 3n));
		const files = new Set(await readdir(`${path}.chunks`));
		assert.equal(files.has(`${root}.bin`), false);
		for (const part of parts) assert.equal(files.has(`${part}.bin`), false);
	});
});

test("streamed checkpoint restores combined sections and materializes for a sink", async () => {
	await withStores(async (directory, _spill, storage) => {
		const { backend } = fill(storage, 3, 8);
		const signal = new AbortController().signal;
		enableCheckpointStreaming(signal);
		const first = captureCheckpointState(backend, signal);
		const second = { other: true };
		const combined = combineCheckpointStates(
			first,
			second,
			(globalState, windowState) => ({
				globalState,
				windowState,
			}),
		);
		const wrapped = mapCheckpointState(combined, (value) => ({
			version: 2,
			...value,
		}));
		const expected = backend.snapshot();
		const barrier = await materializeCheckpointBarrier({
			kind: "checkpoint",
			checkpointId: 1n,
			states: new Map([["operator:1", wrapped]]),
		});
		assert.deepEqual(barrier.states.get("operator:1"), {
			version: 2,
			globalState: expected,
			windowState: second,
		});
		await new FileCheckpointStorage(directory, {
			streamSpillStates: true,
		}).save(snapshot(wrapped));
		assert.deepEqual(
			(await new FileCheckpointStorage(directory).load("stream")).states,
			barrier.states,
		);
	});
});

test("combined spill views stream independently through window wrappers", async () => {
	await withStores(async (directory, spill, storage) => {
		const first = fill(storage, 3, 8).backend;
		const otherStorage = spill.createStateStorage({
			jobName: "stream",
			executionId: "stream",
			operatorId: 2,
			storeName: "window-state",
		});
		const second = fill(otherStorage, 2, 16).backend;
		const expected = {
			version: 2,
			globalState: first.snapshot(),
			windowState: second.snapshot(),
			windows: new Map(),
		};
		const signal = new AbortController().signal;
		enableCheckpointStreaming(signal);
		const combined = combineCheckpointStates(
			captureCheckpointState(first, signal),
			captureCheckpointState(second, signal),
			(globalState, windowState) => ({ globalState, windowState }),
		);
		const wrapped = mapCheckpointState(combined, (value) => ({
			version: 2,
			...value,
			windows: new Map(),
		}));
		const checkpoints = new FileCheckpointStorage(directory, {
			streamSpillStates: true,
		});
		await checkpoints.save(snapshot(wrapped));
		assert.deepEqual(
			(await checkpoints.load("stream")).states.get("operator:1"),
			expected,
		);
	});
});

test("streamed encodings can be reused for duplicate states and checkpoint phases", async () => {
	await withStores(async (directory, _spill, storage) => {
		const { backend } = fill(storage, 3, 8);
		const expected = backend.snapshot();
		const signal = new AbortController().signal;
		enableCheckpointStreaming(signal);
		const pending = captureCheckpointState(backend, signal);
		const first = snapshot(pending);
		first.states.set("operator:2", pending);
		const chunks = join(directory, "chunks");
		await mkdir(chunks);
		const cache = new Map();
		const verified = new VerifiedChunks();
		const encoded = await encodeCheckpoint(
			first,
			chunks,
			verified,
			false,
			cache,
			true,
		);
		const repeated = await encodeCheckpoint(
			first,
			chunks,
			verified,
			false,
			cache,
			true,
		);
		assert.deepEqual(repeated.manifestBytes, encoded.manifestBytes);
		const checkpoints = new FileCheckpointStorage(directory, {
			streamSpillStates: true,
		});
		const fresh = captureCheckpointState(backend, signal);
		const prepared = snapshot(fresh);
		prepared.pendingSinkCommits.set(0, { pending: true });
		await checkpoints.save(prepared);
		await checkpoints.save(snapshot(expected));
		assert.deepEqual(
			(await checkpoints.load("stream")).states.get("operator:1"),
			expected,
		);
	});
});

test("streamed and segmented state share a manifest and retain their generations", async () => {
	await withStores(async (directory, _spill, storage) => {
		const { backend } = fill(storage, 2, 8);
		const expected = backend.snapshot();
		const signal = new AbortController().signal;
		enableCheckpointStreaming(signal);
		const checkpoints = new FileCheckpointStorage(directory, {
			streamSpillStates: true,
			segmentLargeStates: true,
		});
		const first = snapshot(captureCheckpointState(backend, signal));
		first.states.set("operator:2", new Uint8Array(2 * 1024 * 1024).fill(7));
		await checkpoints.save(first);
		const manifest = deserialize(
			await readFile(join(directory, "stream.checkpoint")),
		);
		assert.equal(manifest.formatVersion, 6);
		assert.equal(manifest.manifestVersion, 5);
		assert.equal(manifest.snapshot.streams.size, 1);
		assert.equal(manifest.snapshot.segments.size, 1);
		await checkpoints.save(snapshot("new", 2n));
		const previous = await checkpoints.loadCompletedCheckpoint("stream", 1n);
		assert.deepEqual(previous.states.get("operator:1"), expected);
		assert.equal(previous.states.get("operator:2").length, 2 * 1024 * 1024);
		assert.equal((await checkpoints.load("stream")).checkpointId, 2n);
	});
});

test("streamed parts and references are checked on restore", async () => {
	await withStores(async (directory, _spill, storage) => {
		const { backend } = fill(storage, 2, 1024);
		const signal = new AbortController().signal;
		enableCheckpointStreaming(signal);
		const checkpoints = new FileCheckpointStorage(directory, {
			streamSpillStates: true,
		});
		await checkpoints.save(snapshot(captureCheckpointState(backend, signal)));
		const path = join(directory, "stream.checkpoint");
		const manifest = deserialize(await readFile(path));
		const root = manifest.snapshot.stateChunks.get("operator:1");
		const parts = manifest.snapshot.streams.get(root);
		const partPath = join(`${path}.chunks`, `${parts[0]}.bin`);
		const original = await readFile(partPath);
		await writeFile(partPath, "corrupt");
		await assert.rejects(
			new FileCheckpointStorage(directory).load("stream"),
			InvalidCheckpointFileError,
		);
		await writeFile(partPath, original);
		parts.push("0".repeat(64));
		const bytes = serialize(manifest);
		await writeFile(path, bytes);
		await writeFile(join(`${path}.history`, "1-complete.bin"), bytes);
		await assert.rejects(
			new FileCheckpointStorage(directory).load("stream"),
			InvalidCheckpointFileError,
		);
	});
});

test("a cold writer validates streamed checkpoints without rebuilding their maps", async () => {
	await withStores(async (directory, _spill, storage) => {
		const { backend } = fill(storage, 3, 1024);
		const keys = new Set(backend.snapshot().entries.keys());
		const signal = new AbortController().signal;
		enableCheckpointStreaming(signal);
		await new FileCheckpointStorage(directory, {
			streamSpillStates: true,
		}).save(snapshot(captureCheckpointState(backend, signal)));
		const path = join(directory, "stream.checkpoint");
		const originalPrimary = await readFile(path);
		const history = join(`${path}.history`, "1-complete.bin");
		const damaged = deserialize(await readFile(history));
		const root = damaged.snapshot.stateChunks.get("operator:1");
		damaged.snapshot.streams.get(root).push("0".repeat(64));
		await writeFile(history, serialize(damaged));
		const originalSet = Map.prototype.set;
		let rebuilt = 0;
		Map.prototype.set = function (key, value) {
			if (keys.has(key)) rebuilt++;
			return originalSet.call(this, key, value);
		};
		try {
			await new FileCheckpointStorage(directory).save(snapshot("next", 2n));
			await writeFile(path, originalPrimary);
			await new FileCheckpointStorage(directory).save(snapshot("latest", 3n));
		} finally {
			Map.prototype.set = originalSet;
		}
		assert.equal(rebuilt, 0);
		assert.equal(
			(await new FileCheckpointStorage(directory).load("stream")).checkpointId,
			3n,
		);
		assert.deepEqual(await readFile(`${path}.previous`), originalPrimary);
	});
});

test("carried state loads selectively and still validates unselected parts", async () => {
	await withStores(async (directory, _spill, storage) => {
		const { backend } = fill(storage, 3, 1024);
		const keys = new Set(backend.snapshot().entries.keys());
		const signal = new AbortController().signal;
		enableCheckpointStreaming(signal);
		const initial = snapshot(captureCheckpointState(backend, signal));
		initial.states.set("operator:2", { value: "carry" });
		const checkpoints = new FileCheckpointStorage(directory, {
			streamSpillStates: true,
		});
		await checkpoints.save(initial);
		const path = join(directory, "stream.checkpoint");
		const manifest = deserialize(await readFile(path));
		const root = manifest.snapshot.stateChunks.get("operator:1");
		const part = manifest.snapshot.streams.get(root)[0];
		const partPath = join(`${path}.chunks`, `${part}.bin`);
		const original = await readFile(partPath);
		await writeFile(partPath, "corrupt");
		await assert.rejects(
			checkpoints.loadSelectedStates("stream", new Set(["operator:2"])),
			InvalidCheckpointFileError,
		);
		await writeFile(partPath, original);
		const restored = {
			...initial,
			states: new Map([
				["operator:1", null],
				["operator:2", null],
			]),
		};
		const sink = { id: 1, stateKey: "sink:one" };
		const coordinator = new CheckpointCoordinator(
			"stream",
			"graph",
			checkpoints,
			[sink],
			restored,
		);
		coordinator.releaseRestoredStates();
		const originalSet = Map.prototype.set;
		let rebuilt = 0;
		Map.prototype.set = function (key, value) {
			if (keys.has(key)) rebuilt++;
			return originalSet.call(this, key, value);
		};
		try {
			await coordinator.acknowledge(
				sink,
				{
					kind: "checkpoint",
					checkpointId: 2n,
					states: new Map([["operator:1", "refreshed"]]),
				},
				undefined,
				{
					executionId: "test",
					jobName: "stream",
					sinkName: "one",
					signal,
					restoredState: new Map(),
				},
			);
		} finally {
			Map.prototype.set = originalSet;
		}
		assert.equal(rebuilt, 0);
		assert.deepEqual(
			(await checkpoints.load("stream")).states.get("operator:2"),
			{ value: "carry" },
		);
	});
});

test("selective loads handle inline checkpoints and missing keys", async () => {
	await withStores(async (directory) => {
		const saved = snapshot("one");
		saved.states.set("operator:2", "two");
		await writeFile(
			join(directory, "stream.checkpoint"),
			serialize({ formatVersion: 2, snapshot: saved }),
		);
		const storage = new FileCheckpointStorage(directory);
		const selected = await storage.loadSelectedStates(
			"stream",
			new Set(["operator:2", "missing"]),
		);
		assert.deepEqual([...selected.states], [["operator:2", "two"]]);
		assert.deepEqual(
			[...(await storage.loadSelectedStates("stream", new Set())).states],
			[],
		);
	});
});

test("a missing stream reference cannot restore the root as ordinary state", async () => {
	await withStores(async (directory, _spill, storage) => {
		const { backend } = fill(storage, 2, 8);
		const signal = new AbortController().signal;
		enableCheckpointStreaming(signal);
		const checkpoints = new FileCheckpointStorage(directory, {
			streamSpillStates: true,
		});
		await checkpoints.save(snapshot(captureCheckpointState(backend, signal)));
		const path = join(directory, "stream.checkpoint");
		const manifest = deserialize(await readFile(path));
		manifest.snapshot.streams.clear();
		const bytes = serialize(manifest);
		await writeFile(path, bytes);
		await writeFile(join(`${path}.history`, "1-complete.bin"), bytes);
		await assert.rejects(
			new FileCheckpointStorage(directory).load("stream"),
			InvalidCheckpointFileError,
		);
	});
});

test("streaming is opt-in and abort releases captured views", async () => {
	await withStores(async (directory, _spill, storage) => {
		assert.throws(
			() => new FileCheckpointStorage(directory, { streamSpillStates: "yes" }),
			TypeError,
		);
		const { backend, state } = fill(storage, 2, 8);
		const controller = new AbortController();
		enableCheckpointStreaming(controller.signal);
		const pending = captureCheckpointState(backend, controller.signal);
		controller.abort(new Error("stop"));
		await assert.rejects(pending.result, /closed|stop/u);
		backend.setCurrentKey(0);
		state.update("after abort");
		const ordinary = captureCheckpointState(
			backend,
			new AbortController().signal,
		);
		assert.ok(!(ordinary instanceof PendingCheckpointState));
		const checkpoints = new FileCheckpointStorage(directory);
		await checkpoints.save(snapshot(ordinary));
		assert.equal(
			deserialize(await readFile(join(directory, "stream.checkpoint")))
				.manifestVersion,
			3,
		);
	});
});

test("stream codec validates paths, frames and releases failed sources", async () => {
	const entries = new Map();
	let closed = 0;
	const section = {
		entries,
		async *read() {
			yield ["a", { value: 1 }];
		},
		close() {
			closed++;
		},
	};
	const chunks = new Map();
	const encoded = await encodeCheckpointStream(
		{ template: { entries }, sections: [section] },
		async (bytes, digest) => chunks.set(digest, bytes),
	);
	assert.equal(closed, 1);
	const read = async (digest) => chunks.get(digest);
	assert.deepEqual(
		(
			await decodeCheckpointStream(encoded.bytes, encoded.parts, read)
		).entries.get("a"),
		{ value: 1 },
	);
	await verifyCheckpointStream(encoded.bytes, encoded.parts, read);
	await assert.rejects(decodeCheckpointStream(encoded.bytes, [], read));
	await assert.rejects(decodeCheckpointStream(serialize({}), [], read));
	await assert.rejects(
		encodeCheckpointStream({ template: {}, sections: [section] }, read),
	);
	assert.equal(closed, 2);
	await assert.rejects(
		encodeCheckpointStream(
			{ template: { entries }, sections: [section] },
			async () => {
				throw new Error("write failed");
			},
		),
		/write failed/u,
	);
	assert.equal(closed, 3);
	await assert.rejects(
		decodeCheckpointStream(encoded.bytes, encoded.parts, async () =>
			Buffer.from([0]),
		),
	);
});

test("stream codec validates every reference and frame", async () => {
	const entries = new Map();
	const encoded = await encodeCheckpointStream(
		{
			template: { state: { entries } },
			sections: [
				{
					entries,
					async *read() {
						yield ["a", 1];
					},
					close() {},
				},
			],
		},
		async () => {},
	);
	const root = deserialize(encoded.bytes);
	const digest = "a".repeat(64);
	const withSection = (section, template = root.template) =>
		serialize({ ...root, template, sections: [section] });
	const section = { path: ["state", "entries"], parts: [digest] };
	for (const invalid of [
		null,
		{ ...section, parts: "bad" },
		{ ...section, parts: [42] },
		{ ...section, parts: ["bad"] },
		{ ...section, path: null },
		{ ...section, path: [] },
		{ ...section, path: ["unknown", "entries"] },
		{ ...section, path: ["windowState", "entries"] },
		{ ...section, path: ["state", "wrong"] },
	]) {
		await assert.rejects(
			decodeCheckpointStream(withSection(invalid), [digest], async () =>
				Buffer.alloc(0),
			),
		);
	}
	await assert.rejects(
		decodeCheckpointStream(
			withSection(section, { state: { entries: 1 } }),
			[digest],
			async () => Buffer.alloc(0),
		),
	);
	await assert.rejects(
		decodeCheckpointStream(
			withSection(section, { state: { entries: new Map([["a", 1]]) } }),
			[digest],
			async () => Buffer.alloc(0),
		),
	);
	await assert.rejects(
		decodeCheckpointStream(
			serialize({ ...root, sections: [section, section] }),
			[digest, digest],
			async () => Buffer.alloc(0),
		),
	);
	await assert.rejects(
		decodeCheckpointStream(withSection(section), ["b".repeat(64)], async () =>
			Buffer.alloc(0),
		),
	);
	const frame = (value) => {
		const bytes = serialize(value);
		const header = Buffer.alloc(4);
		header.writeUInt32BE(bytes.length);
		return Buffer.concat([header, bytes]);
	};
	for (const bytes of [
		Buffer.from([1]),
		Buffer.from([0, 0, 0, 5, 1]),
		frame({}),
		frame(["a"]),
		frame([1, 2]),
		Buffer.concat([frame(["a", 1]), frame(["a", 2])]),
	]) {
		await assert.rejects(
			decodeCheckpointStream(withSection(section), [digest], async () => bytes),
		);
		await assert.rejects(
			verifyCheckpointStream(withSection(section), [digest], async () => bytes),
		);
	}
});

test("stream codec bounds parts and accepts empty sections", async () => {
	const entries = new Map();
	const chunks = new Map();
	const encoded = await encodeCheckpointStream(
		{
			template: { entries },
			sections: [
				{
					entries,
					async *read() {
						yield ["first", Buffer.alloc(700_000, 1)];
						yield ["second", Buffer.alloc(700_000, 2)];
						yield ["large", Buffer.alloc(1_100_000, 3)];
					},
					close() {},
				},
			],
		},
		async (bytes, digest) => chunks.set(digest, bytes),
	);
	assert.equal(encoded.parts.length, 3);
	const restored = await decodeCheckpointStream(
		encoded.bytes,
		encoded.parts,
		async (digest) => chunks.get(digest),
	);
	assert.equal(restored.entries.get("large").length, 1_100_000);
	const empty = await encodeCheckpointStream(
		{
			template: { entries: new Map() },
			sections: [],
		},
		async () => {},
	);
	assert.deepEqual(empty.parts, []);
});

test("local jobs write streamed state and savepoints load the durable checkpoint", async () => {
	await withStores(async (directory, _spill, _storage) => {
		const checkpoints = new FileCheckpointStorage(
			join(directory, "checkpoints"),
			{ streamSpillStates: true },
		);
		const env = new StreamExecutionEnvironment();
		env.setStateBackend(
			new FileSpillStateBackend({ directory: join(directory, "job-spill") }),
		);
		env.enableCheckpointing(1, { storage: checkpoints });
		const descriptor = new ValueStateDescriptor("value");
		const output = [];
		env
			.fromElements(...Array.from({ length: 20 }, (_, key) => ({ key })))
			.keyBy((record) => record.key)
			.process(() => {
				let value;
				return {
					open(context) {
						value = context.getState(descriptor);
					},
					processElement(record, _context, out) {
						value.update(record.key);
						out.collect(record.key);
					},
				};
			})
			.forEach((value) => {
				output.push(value);
			});
		await env.execute("stream-job");
		assert.equal(output.length, 20);
		const saved = await checkpoints.load("stream-job");
		assert.ok(
			[...saved.states.values()].some(
				(value) => value?.state?.entries?.size === 20,
			),
		);
		assert.equal(
			deserialize(
				await readFile(join(directory, "checkpoints", "stream-job.checkpoint")),
			).manifestVersion,
			5,
		);
	});
});

test("checkpoint hooks receive ordinary snapshots with streaming enabled", async () => {
	await withStores(async (directory) => {
		const checkpoints = new FileCheckpointStorage(
			join(directory, "checkpoints"),
			{
				streamSpillStates: true,
			},
		);
		const env = new StreamExecutionEnvironment().enableCheckpointing(20, {
			storage: checkpoints,
		});
		env.setStateBackend(
			new FileSpillStateBackend({ directory: join(directory, "job-spill") }),
		);
		let prepared = 0;
		let committed = 0;
		const descriptor = new ValueStateDescriptor("value");
		env
			.fromElements(1, 2)
			.keyBy((value) => value)
			.process(() => {
				let state;
				return {
					open(context) {
						state = context.getState(descriptor);
					},
					processElement(value, _context, out) {
						state.update(value);
						out.collect(value);
					},
				};
			})
			.sinkTo({
				async write(records) {
					for await (const _record of records) {
					}
				},
				prepareCheckpoint(barrier) {
					for (const value of barrier.states.values()) {
						if (value?.state?.entries instanceof Map) {
							assert.equal(value.state.entries.size, 2);
							prepared++;
						}
					}
					return "ready";
				},
				commitCheckpoint(barrier, committable) {
					assert.equal(committable, "ready");
					assert.ok(
						[...barrier.states.values()].some(
							(value) => value?.state?.entries instanceof Map,
						),
					);
					committed++;
				},
			});
		await env.execute("stream-hooks");
		assert.equal(prepared, 1);
		assert.equal(committed, 1);
		assert.ok(await checkpoints.load("stream-hooks"));
	});
});

test("a restarted job restores streamed spill state", async () => {
	await withStores(async (directory) => {
		let resumeFailure;
		const checkpointCompleted = new Promise((resolve) => {
			resumeFailure = resolve;
		});
		let position = 0;
		const restored = [];
		const source = {
			supportsRestore: true,
			checkpointMode: "request",
			restoreState(state) {
				position = state ?? 0;
				restored.push(position);
			},
			snapshotState() {
				return position;
			},
			async *openWithCheckpoints() {
				if (position === 0) {
					position = 1;
					yield { kind: "record", value: "write" };
					await checkpointCompleted;
					throw new Error("restart");
				}
				position = 2;
				yield { kind: "record", value: "read" };
			},
			notifyCheckpointComplete() {
				resumeFailure();
			},
		};
		const checkpoints = new FileCheckpointStorage(
			join(directory, "checkpoints"),
			{ streamSpillStates: true },
		);
		const env = new StreamExecutionEnvironment()
			.enableCheckpointing(20, { storage: checkpoints })
			.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
		env.setStateBackend(
			new FileSpillStateBackend({ directory: join(directory, "job-spill") }),
		);
		const descriptor = new ValueStateDescriptor("value");
		let value;
		let verified = false;
		env
			.fromSource(source, "source")
			.keyBy(() => "key")
			.process({
				open(context) {
					value = context.getState(descriptor);
				},
				processElement(record, _context, out) {
					if (record === "write") value.update(new Uint8Array([1, 2, 3]));
					else {
						assert.deepEqual(value.value(), new Uint8Array([1, 2, 3]));
						verified = true;
					}
					out.collect(record);
				},
			})
			.forEach(() => {});
		const originalClone = globalThis.structuredClone;
		let wholeSnapshotCopies = 0;
		globalThis.structuredClone = (value, ...options) => {
			if (
				value instanceof Map &&
				[...value].some(
					([key, state]) =>
						typeof key === "string" &&
						key.startsWith("operator:") &&
						state?.state?.entries instanceof Map,
				)
			) {
				wholeSnapshotCopies++;
			}
			return originalClone(value, ...options);
		};
		try {
			await env.execute("stream-restart");
		} finally {
			globalThis.structuredClone = originalClone;
		}
		assert.equal(wholeSnapshotCopies, 0);
		assert.equal(verified, true);
		assert.deepEqual(restored, [0, 1]);
		assert.equal(
			deserialize(
				await readFile(
					join(directory, "checkpoints", "stream-restart.checkpoint"),
				),
			).manifestVersion,
			5,
		);
	});
});

test("savepoint requests load streamed state before the next checkpoint", async () => {
	await withStores(async (directory) => {
		const checkpoints = new FileCheckpointStorage(
			join(directory, "checkpoints"),
			{ streamSpillStates: true },
		);
		const env = new StreamExecutionEnvironment().enableCheckpointing(20, {
			storage: checkpoints,
		});
		env.setStateBackend(
			new FileSpillStateBackend({ directory: join(directory, "job-spill") }),
		);
		let ready;
		const processed = new Promise((resolve) => {
			ready = resolve;
		});
		let saved;
		env.setSavepointStorage({
			async save(_path, snapshot) {
				saved = snapshot;
			},
			async load() {
				return saved;
			},
		});
		const descriptor = new ValueStateDescriptor("value");
		env
			.fromSource(
				{
					checkpointMode: "request",
					restoreState() {},
					snapshotState() {
						return 1;
					},
					async *openWithCheckpoints(context) {
						yield { kind: "record", value: { key: 1 } };
						await new Promise((resolve) =>
							context.signal.addEventListener("abort", resolve, { once: true }),
						);
						context.signal.throwIfAborted();
					},
				},
				"source",
			)
			.keyBy((record) => record.key)
			.process(() => {
				let state;
				return {
					open(context) {
						state = context.getState(descriptor);
					},
					processElement(record, _context, out) {
						state.update(record.key);
						out.collect(record.key);
					},
				};
			})
			.forEach(() => {
				ready();
			});
		const job = env.submit("stream-savepoint");
		try {
			await Promise.race([
				processed,
				job.completion.then(() => {
					throw new Error("Job ended before processing");
				}),
			]);
			await job.triggerSavepoint("memory://stream");
			assert.ok(
				saved.operators.some((operator) =>
					[...operator.states.values()].some(
						(value) => value?.state?.entries?.size === 1,
					),
				),
			);
		} finally {
			job.cancel(new Error("done"));
			await assert.rejects(job.completion, /done/u);
		}
	});
});
