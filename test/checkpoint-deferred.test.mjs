import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	checkpointStateHeader,
	cloneRestoredCheckpointStates,
	deferCheckpointStream,
	deferredCheckpointEntries,
} from "../dist/stream/checkpoint-deferred.js";
import {
	decodeCheckpointStream,
	encodeCheckpointStream,
} from "../dist/stream/checkpoint-stream-format.js";
import { checkpointStreamView } from "../dist/stream/checkpoint-stream-view.js";
import { FileSpillStateBackend } from "../dist/stream/file-spill-state.js";
import { assertCurrentKeyTokensAsync } from "../dist/stream/key-token-compatibility.js";
import {
	KeyedStateBackend,
	keyedValueToken,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";
import { WorkerCheckpointClient } from "../dist/stream/worker-checkpoint.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import {
	restoreProcessWindowRuntime,
	windowStateKey,
} from "../dist/stream/window-runtime.js";

test("streamed recovery restores keyed values to files without materializing the snapshot", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-deferred-"));
	const client = new WorkerCheckpointClient(1, 2, { async send() {} });
	const backend = new FileSpillStateBackend({ directory });
	const scope = {
		jobName: "job",
		executionId: "run",
		operatorId: 1,
		storeName: "keyed-state",
	};
	try {
		const entries = new Map();
		const header = {
			version: 1,
			descriptorKinds: new Map([["value", "value"]]),
			entries,
		};
		const transferId = randomUUID();
		const encoded = await encodeCheckpointStream(
			{
				template: {
					version: 1,
					state: header,
					timers: new Map(),
					currentWatermark: -Infinity,
				},
				sections: [
					{
						entries,
						async *read() {
							for (const key of ["a", "b"])
								yield [
									keyedValueToken(key),
									{ key, values: new Map([["value", { key }]]) },
								];
						},
						close() {},
					},
				],
			},
			(bytes, digest) => client.streamSpool.put(transferId, digest, bytes),
		);
		const snapshot = await client.restoreRecoverySnapshot(
			{
				jobName: "job",
				graphSignature: "graph",
				checkpointId: 1n,
				states: new Map([["operator:1", undefined]]),
				pendingSinkCommits: new Map(),
			},
			new Map([
				[
					"operator:1",
					{ transferId, root: encoded.bytes, parts: encoded.parts },
				],
			]),
		);
		const state = snapshot.states.get("operator:1").state;
		assert.ok(deferredCheckpointEntries(state));
		assert.equal(checkpointStateHeader(state).entries.size, 0);
		await assertCurrentKeyTokensAsync(snapshot.states.get("operator:1"));
		const parts = new Map();
		const forwarded = await encodeCheckpointStream(
			checkpointStreamView(snapshot.states.get("operator:1")),
			async (bytes, digest) => {
				parts.set(digest, bytes);
			},
		);
		const decoded = await decodeCheckpointStream(
			forwarded.bytes,
			forwarded.parts,
			async (digest) => parts.get(digest),
		);
		assert.deepEqual(
			decoded.state.entries.get(keyedValueToken("b")).values.get("value"),
			{ key: "b" },
		);
		assert.ok(deferredCheckpointEntries(state));
		const storage = backend.createStateStorage(scope);
		const restored = await KeyedStateBackend.restore(state, undefined, storage);
		assert.ok(deferredCheckpointEntries(state));
		const value = restored.getState(new ValueStateDescriptor("value"));
		restored.setCurrentKey("a");
		assert.deepEqual(value.value(), { key: "a" });
		const copy = cloneRestoredCheckpointStates(snapshot.states).get(
			"operator:1",
		);
		assert.deepEqual(
			copy.state.entries.get(keyedValueToken("b")).values.get("value"),
			{ key: "b" },
		);
		copy.state.entries.get(keyedValueToken("a")).values.get("value").key =
			"changed";
		assert.equal(
			state.entries.get(keyedValueToken("a")).values.get("value").key,
			"a",
		);
		assert.equal(value.value().key, "a");
		assert.deepEqual(
			structuredClone(state)
				.entries.get(keyedValueToken("a"))
				.values.get("value"),
			{ key: "a" },
		);
	} finally {
		backend.cleanupExecution("run");
		client.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("window recovery streams both keyed stores without materializing either", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-deferred-window-"));
	const spill = new FileSpillStateBackend({ directory });
	const scope = { jobName: "window", executionId: "window", operatorId: 1 };
	const descriptor = new ValueStateDescriptor("count");
	const window = { start: 0, end: 100 };
	try {
		const global = new KeyedStateBackend();
		const local = new KeyedStateBackend();
		global.setCurrentKey("a");
		global.getState(descriptor).update(3);
		local.setCurrentKey(windowStateKey("a", window));
		local.getState(descriptor).update(7);
		const parts = new Map();
		const encoded = await encodeCheckpointStream(
			checkpointStreamView({
				globalState: global.snapshot(),
				windowState: local.snapshot(),
			}),
			async (bytes, digest) => {
				parts.set(digest, bytes);
			},
		);
		const saved = deferCheckpointStream(
			encoded.bytes,
			encoded.parts,
			(digest) => parts.get(digest),
		);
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
			saved,
			(value) => [value],
			new MetricRegistry().rootGroup,
			spill.createStateStorage({ ...scope, storeName: "global" }),
			spill.createStateStorage({ ...scope, storeName: "window" }),
			new AbortController().signal,
		);
		assert.ok(deferredCheckpointEntries(saved.globalState));
		assert.ok(deferredCheckpointEntries(saved.windowState));
		await runtime.open();
		assert.deepEqual((await runtime.fire("a", window, 0, 99))[0].value, [3, 7]);
		await runtime.close();
	} finally {
		spill.cleanupExecution(scope.executionId);
		await rm(directory, { recursive: true, force: true });
	}
});
