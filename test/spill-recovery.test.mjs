import assert from "node:assert/strict";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
import {
	checkpointStateHeader,
	cloneRestoredCheckpointStates,
	deferCheckpointStream,
	deferredCheckpointEntries,
} from "../dist/stream/checkpoint-deferred.js";
import { encodeCheckpointStream } from "../dist/stream/checkpoint-stream-format.js";
import { checkpointStreamView } from "../dist/stream/checkpoint-stream-view.js";
import { PendingCheckpointState } from "../dist/stream/checkpoint-pending.js";
import { FileCheckpointStorage } from "../dist/stream/checkpoint-storage.js";
import {
	assertCurrentKeyTokens,
	assertCurrentKeyTokensAsync,
} from "../dist/stream/key-token-compatibility.js";
import {
	FileSpillStateBackend,
	KeyedStateBackend,
	keyedValueToken,
	isOperatorStateSnapshot,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import {
	restoreProcessWindowRuntime,
	windowCheckpoint,
	windowCheckpointAsync,
	windowStateKey,
} from "../dist/stream/window-runtime.js";

function snapshot(count) {
	const backend = new KeyedStateBackend();
	const state = backend.getState(new ValueStateDescriptor("value"));
	for (let key = 0; key < count; key++) {
		backend.setCurrentKey(key);
		state.update({ key });
	}
	return backend.snapshot();
}

test("spill recovery yields, restores values, and observes cancellation", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-spill-recovery-"));
	const spill = new FileSpillStateBackend({ directory });
	const scope = { jobName: "restore", executionId: "restore", operatorId: 1 };
	try {
		const saved = snapshot(1_000);
		let yielded = false;
		setImmediate(() => {
			yielded = true;
		});
		const backend = await KeyedStateBackend.restore(
			saved,
			undefined,
			spill.createStateStorage({ ...scope, storeName: "complete" }),
		);
		assert.equal(yielded, true);
		backend.setCurrentKey(999);
		assert.deepEqual(
			backend.getState(new ValueStateDescriptor("value")).value(),
			{ key: 999 },
		);

		const controller = new AbortController();
		setImmediate(() => controller.abort(new Error("stop restoring")));
		await assert.rejects(
			KeyedStateBackend.restore(
				saved,
				undefined,
				spill.createStateStorage({ ...scope, storeName: "cancelled" }),
				controller.signal,
			),
			/stop restoring/u,
		);

		const invalid = snapshot(2);
		invalid.entries.set("wrong token", { key: 7, values: new Map() });
		await assert.rejects(
			KeyedStateBackend.restore(
				invalid,
				undefined,
				spill.createStateStorage({ ...scope, storeName: "invalid" }),
			),
			/Invalid restored keyed state snapshot/u,
		);
		await assert.rejects(
			KeyedStateBackend.restore(
				{},
				undefined,
				spill.createStateStorage({ ...scope, storeName: "header" }),
			),
			/Invalid restored keyed state snapshot/u,
		);
	} finally {
		spill.cleanupExecution(scope.executionId);
		await rm(directory, { recursive: true, force: true });
	}
});

test("key token validation yields and matches synchronous validation", async () => {
	const saved = new Map();
	for (let key = 0; key < 200_000; key++) saved.set(`number:${key}`, { key });
	let yielded = false;
	setImmediate(() => {
		yielded = true;
	});
	await assertCurrentKeyTokensAsync({ state: { entries: saved } });
	assert.equal(yielded, true);
	const invalid = { timers: new Map([["number:-0", { key: -0 }]]) };
	assert.throws(() => assertCurrentKeyTokens(invalid), /negative-zero/u);
	await assert.rejects(assertCurrentKeyTokensAsync(invalid), /negative-zero/u);
	const controller = new AbortController();
	setImmediate(() => controller.abort(new Error("stop checking")));
	await assert.rejects(
		assertCurrentKeyTokensAsync(saved, controller.signal),
		/stop checking/u,
	);
});

test("window recovery restores global and window state into separate spill stores", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-window-recovery-"));
	const spill = new FileSpillStateBackend({ directory });
	const scope = { jobName: "window", executionId: "window", operatorId: 1 };
	const window = { start: 0, end: 100 };
	const descriptor = new ValueStateDescriptor("count");
	try {
		const global = new KeyedStateBackend();
		const local = new KeyedStateBackend();
		global.setCurrentKey("a");
		global.getState(descriptor).update(3);
		local.setCurrentKey(windowStateKey("a", window));
		local.getState(descriptor).update(7);
		const runtime = await restoreProcessWindowRuntime(
			{
				process(_key, context, _elements, output) {
					output.collect([
						context.globalState().getState(descriptor).value(),
						context.windowState().getState(descriptor).value(),
					]);
				},
			},
			false,
			{ globalState: global.snapshot(), windowState: local.snapshot() },
			(value) => [value],
			new MetricRegistry().rootGroup,
			spill.createStateStorage({ ...scope, storeName: "global" }),
			spill.createStateStorage({ ...scope, storeName: "window" }),
			new AbortController().signal,
		);
		await runtime.open();
		const [record] = await runtime.fire("a", window, 0, 99);
		assert.deepEqual(record.value, [3, 7]);
		await runtime.clear("a", window, 99);
		const [afterClear] = await runtime.fire("a", window, 0, 99);
		assert.deepEqual(afterClear.value, [3, undefined]);
		await runtime.close();
	} finally {
		spill.cleanupExecution(scope.executionId);
		await rm(directory, { recursive: true, force: true });
	}
});

test("window checkpoint validation yields and preserves validation errors", async () => {
	const entries = new Map();
	for (let key = 0; key < 100_000; key++)
		entries.set(`number:${key}`, { key, values: new Map() });
	const globalState = { version: 1, descriptorKinds: new Map(), entries };
	const windowKey = windowStateKey("a", { start: 0, end: 10 });
	const windowState = {
		version: 1,
		descriptorKinds: new Map(),
		entries: new Map([
			[keyedValueToken(windowKey), { key: windowKey, values: new Map() }],
		]),
	};
	const checkpoint = {
		version: 2,
		windows: new Map(),
		currentWatermark: -Infinity,
		globalState,
		windowState,
	};
	let yielded = false;
	setImmediate(() => {
		yielded = true;
	});
	assert.equal(
		await windowCheckpointAsync(checkpoint, new AbortController().signal),
		checkpoint,
	);
	assert.equal(yielded, true);
	assert.equal(windowCheckpoint(checkpoint), checkpoint);
	const controller = new AbortController();
	setImmediate(() => controller.abort(new Error("stop validating windows")));
	await assert.rejects(
		windowCheckpointAsync(checkpoint, controller.signal),
		/stop validating windows/u,
	);
	const invalid = {
		...checkpoint,
		globalState: {
			...globalState,
			entries: new Map([["wrong", { key: 1, values: new Map() }]]),
		},
	};
	await assert.rejects(
		windowCheckpointAsync(invalid, new AbortController().signal),
		/Invalid restored event-time window checkpoint/u,
	);
	const invalidNamespace = {
		...checkpoint,
		globalState: { ...globalState, entries: new Map() },
		windowState: {
			...windowState,
			entries: new Map([["number:1", { key: 1, values: new Map() }]]),
		},
	};
	await assert.rejects(
		windowCheckpointAsync(invalidNamespace, new AbortController().signal),
		/invalid window namespace/u,
	);
});

test("deferred snapshots preserve replacement and reject invalid entries", async () => {
	async function encode(entries, version = 1) {
		const target = new Map();
		const parts = new Map();
		const encoded = await encodeCheckpointStream(
			{
				template: { version, descriptorKinds: new Map(), entries: target },
				sections: [
					{
						entries: target,
						async *read() {
							yield* entries;
						},
						close() {},
					},
				],
			},
			async (bytes, digest) => {
				parts.set(digest, bytes);
			},
		);
		return () =>
			deferCheckpointStream(encoded.bytes, encoded.parts, (digest) =>
				parts.get(digest),
			);
	}
	const open = await encode([["number:1", { key: 1, values: new Map() }]]);
	const state = open();
	assert.ok(deferredCheckpointEntries(state));
	assert.equal(checkpointStateHeader(null), null);
	assert.equal(deferredCheckpointEntries(42), undefined);
	state.entries = new Map([["replacement", 1]]);
	assert.equal(deferredCheckpointEntries(state), undefined);
	const cloned = cloneRestoredCheckpointStates(
		new Map([
			["operator:1", state],
			["ordinary", 2],
		]),
	);
	assert.deepEqual(
		cloned.get("operator:1").entries,
		new Map([["replacement", 1]]),
	);
	assert.equal(cloned.get("ordinary"), 2);

	const duplicate = (
		await encode([
			["a", 1],
			["a", 2],
		])
	)();
	assert.throws(() => duplicate.entries, /Invalid checkpoint stream entry/u);
	assert.throws(() => duplicate.entries, /Invalid checkpoint stream entry/u);
	const invalid = await encode([], 2);
	assert.throws(invalid, /Invalid streamed keyed state/u);
});

test("operator state detection stops at the first keyed entry", async () => {
	const entries = new Map();
	const parts = new Map();
	const encoded = await encodeCheckpointStream(
		{
			template: { version: 1, descriptorKinds: new Map(), entries },
			sections: [
				{
					entries,
					async *read() {
						yield [
							"number:1",
							{ key: 1, values: new Map([["v", "x".repeat(1_100_000)]]) },
						];
						yield ["number:2", { key: 2, values: new Map() }];
					},
					close() {},
				},
			],
		},
		async (bytes, digest) => parts.set(digest, bytes),
	);
	assert.equal(encoded.parts.length, 2);
	let reads = 0;
	const restored = deferCheckpointStream(
		encoded.bytes,
		encoded.parts,
		(digest) => {
			reads++;
			return parts.get(digest);
		},
	);
	assert.equal(isOperatorStateSnapshot(restored), false);
	assert.equal(reads, 1);
	assert.ok(deferredCheckpointEntries(restored));
});

test("file recovery pins streamed parts until the attempt releases them", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-recovery-pins-"));
	const storage = new FileCheckpointStorage(directory, {
		streamSpillStates: true,
	});
	let recovery;
	try {
		const state = {
			version: 1,
			state: snapshot(100),
			timers: new Map(),
			currentWatermark: -Infinity,
		};
		await storage.save({
			jobName: "pinned",
			graphSignature: "graph",
			checkpointId: 1n,
			states: new Map([
				[
					"operator:1",
					new PendingCheckpointState(undefined, checkpointStreamView(state)),
				],
			]),
			pendingSinkCommits: new Map(),
		});
		recovery = await storage.openRecovery("pinned");
		const restored = recovery.snapshot.states.get("operator:1");
		assert.ok(deferredCheckpointEntries(restored.state));
		const chunkDirectory = join(directory, "pinned.checkpoint.chunks");
		const names = await readdir(chunkDirectory);
		assert.ok(names.some((name) => name.startsWith(".restore-")));
		for (const name of names) {
			if (/^[a-f0-9]{64}\.bin$/u.test(name))
				await rm(join(chunkDirectory, name));
		}
		assert.equal(restored.state.entries.size, 100);
		await recovery.close();
		recovery = undefined;
		assert.equal(
			(await readdir(chunkDirectory)).some((name) =>
				name.startsWith(".restore-"),
			),
			false,
		);
	} finally {
		await recovery?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("local jobs restore streamed keyed state directly into spill storage", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-local-recovery-"));
	const storage = new FileCheckpointStorage(join(directory, "checkpoints"), {
		streamSpillStates: true,
	});
	const original = KeyedStateBackend.restore;
	let deferredRestores = 0;
	try {
		KeyedStateBackend.restore = async function (state, ...args) {
			if (deferredCheckpointEntries(state)) deferredRestores++;
			return original.call(this, state, ...args);
		};
		const records = [{ key: "a", value: 1 }];
		let position = 0;
		const source = {
			supportsRestore: true,
			checkpointMode: "end",
			restoreState(state) {
				position = state?.position ?? 0;
			},
			snapshotState() {
				return { position };
			},
			*open() {
				while (position < records.length) yield records[position++];
			},
		};
		const values = [];
		const execute = () => {
			const env = new StreamExecutionEnvironment();
			env.setStateBackend(
				new FileSpillStateBackend({ directory: join(directory, "state") }),
			);
			env.enableCheckpointing(1_000, { storage });
			const descriptor = new ValueStateDescriptor("sum");
			env
				.fromCheckpointableSource(source)
				.keyBy((record) => record.key)
				.process(() => {
					let sum;
					return {
						open(context) {
							sum = context.getState(descriptor);
						},
						processElement(record, _context, output) {
							sum.update((sum.value() ?? 0) + record.value);
							output.collect(sum.value());
						},
					};
				})
				.forEach((value) => {
					values.push(value);
				});
			return env.execute("local-recovery");
		};
		await execute();
		records.push({ key: "a", value: 2 });
		await execute();
		assert.deepEqual(values, [1, 3]);
		assert.equal(deferredRestores, 1);
	} finally {
		KeyedStateBackend.restore = original;
		await rm(directory, { recursive: true, force: true });
	}
});
