import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FileSpillStateBackend,
	KeyedStateBackend,
	ListStateDescriptor,
	MapStateDescriptor,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";

test("spill snapshots own their values and restore one value at a time", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-spill-snapshot-"));
	const backend = new FileSpillStateBackend({ directory });
	const scope = {
		jobName: "snapshot",
		executionId: "snapshot-1",
		operatorId: 1,
		storeName: "keyed-state",
	};
	const clone = globalThis.structuredClone;
	try {
		const storage = backend.createStateStorage(scope);
		const keyed = new KeyedStateBackend(undefined, undefined, storage);
		const valueDescriptor = new ValueStateDescriptor("value");
		const listDescriptor = new ListStateDescriptor("list");
		const mapDescriptor = new MapStateDescriptor("map");
		const value = keyed.getState(valueDescriptor);
		const list = keyed.getListState(listDescriptor);
		const map = keyed.getMapState(mapDescriptor);
		keyed.setCurrentKey("a");
		value.update({ bytes: new Uint8Array([1, 2, 3]) });
		list.add({ n: 4 });
		map.put("entry", { n: 5 });
		keyed.setCurrentKey("b");
		value.update({ bytes: new Uint8Array([6, 7, 8]) });

		let copies = 0;
		globalThis.structuredClone = (...args) => {
			copies++;
			return clone(...args);
		};
		const snapshot = keyed.snapshot();
		assert.equal(copies, 0);
		const restored = new KeyedStateBackend(
			snapshot,
			undefined,
			backend.createStateStorage({ ...scope, storeName: "restored" }),
		);
		assert.equal(copies, 0);
		globalThis.structuredClone = clone;

		keyed.setCurrentKey("a");
		value.update({ bytes: new Uint8Array([9]) });
		const restoredValue = restored.getState(valueDescriptor);
		const restoredList = restored.getListState(listDescriptor);
		const restoredMap = restored.getMapState(mapDescriptor);
		const entries = [...snapshot.entries.values()];
		entries[0].values.get("value").bytes[0] = 99;
		entries[0].values.get("list")[0].n = 99;
		for (const entry of entries[0].values.get("map").values())
			entry.value.n = 99;
		restored.setCurrentKey("a");
		assert.deepEqual(restoredValue.value().bytes, new Uint8Array([1, 2, 3]));
		assert.deepEqual(restoredList.get(), [{ n: 4 }]);
		assert.deepEqual(restoredMap.get("entry"), { n: 5 });
		restored.setCurrentKey("b");
		assert.deepEqual(restoredValue.value().bytes, new Uint8Array([6, 7, 8]));
	} finally {
		globalThis.structuredClone = clone;
		backend.cleanupExecution(scope.executionId);
		await rm(directory, { recursive: true, force: true });
	}
});

test("custom stores retain snapshot isolation when reads share references", () => {
	const values = new Map();
	const storage = {
		read: (key, name) => values.get(`${key}/${name}`),
		write: (key, name, value) => values.set(`${key}/${name}`, value),
		delete: (key, name) => values.delete(`${key}/${name}`),
	};
	const keyed = new KeyedStateBackend(undefined, undefined, storage);
	const state = keyed.getState(new ValueStateDescriptor("value"));
	keyed.setCurrentKey("a");
	state.update({ nested: [1] });
	const snapshot = keyed.snapshot();
	for (const value of values.values()) value.nested.push(2);
	assert.deepEqual([...snapshot.entries.values()][0].values.get("value"), {
		nested: [1],
	});
});

test("custom stores with snapshot reads receive independent restored values", () => {
	const original = new KeyedStateBackend();
	const state = original.getState(new ValueStateDescriptor("value"));
	original.setCurrentKey("a");
	state.update({ nested: [1] });
	const snapshot = original.snapshot();
	const values = new Map();
	const storage = {
		read: (key, name) => values.get(`${key}/${name}`),
		readSnapshot: (key, name) => structuredClone(values.get(`${key}/${name}`)),
		write: (key, name, value) => values.set(`${key}/${name}`, value),
		delete: (key, name) => values.delete(`${key}/${name}`),
	};
	const restored = new KeyedStateBackend(snapshot, undefined, storage);
	[...snapshot.entries.values()][0].values.get("value").nested.push(2);
	restored.setCurrentKey("a");
	assert.deepEqual(
		restored.getState(new ValueStateDescriptor("value")).value(),
		{
			nested: [1],
		},
	);
});

test("snapshots without a descriptor kind use the regular read path", () => {
	const original = new KeyedStateBackend();
	const state = original.getState(new ValueStateDescriptor("value"));
	original.setCurrentKey("a");
	state.update({ n: 1 });
	const snapshot = original.snapshot();
	snapshot.descriptorKinds.clear();
	const values = new Map();
	const storage = {
		read: (key, name) => values.get(`${key}/${name}`),
		readSnapshot() {
			throw new Error("Missing descriptor kind");
		},
		write: (key, name, value) => values.set(`${key}/${name}`, value),
		delete: (key, name) => values.delete(`${key}/${name}`),
	};
	const restored = new KeyedStateBackend(snapshot, undefined, storage);
	assert.deepEqual(
		[...restored.snapshot().entries.values()][0].values.get("value"),
		{ n: 1 },
	);
});

test("small spill reads have independent array buffers", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-spill-buffers-"));
	const backend = new FileSpillStateBackend({ directory });
	try {
		const storage = backend.createStateStorage({
			jobName: "buffers",
			executionId: "buffers-1",
			operatorId: 1,
			storeName: "keyed-state",
		});
		storage.write("a", "value", new Uint8Array([1, 2, 3]));
		const first = storage.readSnapshot("a", "value", "value");
		const second = storage.readSnapshot("a", "value", "value");
		assert.notEqual(first.buffer, second.buffer);
		new Uint8Array(first.buffer).fill(0);
		assert.deepEqual(second, new Uint8Array([1, 2, 3]));
		assert.deepEqual(
			storage.readSnapshot("a", "value", "value"),
			new Uint8Array([1, 2, 3]),
		);
	} finally {
		backend.cleanupExecution("buffers-1");
		await rm(directory, { recursive: true, force: true });
	}
});
