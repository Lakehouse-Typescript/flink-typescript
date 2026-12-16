import assert from "node:assert/strict";
import fs from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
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

async function withStorage(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-spill-capture-"));
	const spill = new FileSpillStateBackend({ directory });
	const scope = {
		jobName: "capture",
		executionId: "capture",
		operatorId: 1,
		storeName: "state",
	};
	try {
		await run(spill.createStateStorage(scope), spill, scope);
	} finally {
		spill.cleanupExecution(scope.executionId);
		await rm(directory, { recursive: true, force: true });
	}
}

test("spill captures yield and retain values across overlapping mutations", async () => {
	await withStorage(async (storage) => {
		const backend = new KeyedStateBackend(undefined, undefined, storage);
		const value = backend.getState(new ValueStateDescriptor("value"));
		const list = backend.getListState(new ListStateDescriptor("list"));
		const map = backend.getMapState(new MapStateDescriptor("map"));
		for (let key = 0; key < 300; key++) {
			backend.setCurrentKey(key);
			value.update({ key });
			list.add(key);
			map.put("items", [key]);
		}
		const expected = backend.snapshot();
		assert.equal(backend.supportsBatchedSnapshots, true);
		let yielded = false;
		setImmediate(() => {
			yielded = true;
		});
		const first = backend.snapshotAsync();
		backend.setCurrentKey(299);
		value.update({ key: -1 });
		list.add(-1);
		map.appendToList("items", -1);
		const secondExpected = backend.snapshot();
		const second = backend.snapshotAsync();
		value.clear();
		list.clear();
		map.remove("items");
		backend.clearKey(298);
		assert.deepEqual(await first, expected);
		assert.deepEqual(await second, secondExpected);
		assert.equal(yielded, true);
		assert.equal(value.value(), undefined);
		assert.deepEqual(list.get(), []);
		assert.equal(map.isEmpty(), true);
	});
});

test("spill views preserve each mutation form and release their retained values", async () => {
	await withStorage(async (storage, spill, scope) => {
		storage.write("k", "value", 1);
		storage.append("k", "list", [1]);
		const map = storage.mapState;
		map.put("k", "map", "a", { key: "a", value: [1] });
		const view = storage.beginSnapshot(
			new Map([
				[
					"k",
					new Map([
						["value", "value"],
						["list", "list"],
						["map", "map"],
					]),
				],
			]),
		);
		assert.equal(view.isCurrent("k", "value"), true);
		storage.write("k", "value", 2);
		storage.append("k", "list", [2]);
		map.append("k", "map", "a", "a", [2]);
		map.put("k", "map", "b", { key: "b", value: 2 });
		map.delete("k", "map", "a");
		map.write("k", "map", new Map());
		storage.delete("k", "value");
		assert.equal(view.isCurrent("k", "value"), false);
		assert.throws(() => view.isCurrent("k", "missing"), /not requested/u);
		assert.throws(() => view.read("k", "missing", "value"), /not requested/u);
		assert.equal(view.read("k", "value", "value"), 1);
		assert.deepEqual(view.read("k", "list", "list"), [1]);
		assert.deepEqual(
			view.read("k", "map", "map"),
			new Map([["a", { key: "a", value: [1] }]]),
		);
		assert.throws(() => view.read("k", "value", "value"), /not requested/u);
		view.close();
		view.close();
		assert.throws(() => view.isCurrent("k", "list"), /closed/u);
		assert.throws(() => view.read("k", "list", "list"), /closed/u);
		const invalidated = storage.beginSnapshot(new Map());
		spill.createStateStorage(scope);
		assert.throws(() => invalidated.read("k", "value", "value"), /closed/u);
		assert.throws(() => storage.beginSnapshot(new Map()), /opened again/u);
	});
});

test("spill views preserve changed files without reading their values into memory", async () => {
	await withStorage(async (storage) => {
		storage.append("key", "list", [new Uint8Array(2 * 1024 * 1024).fill(7)]);
		const original = storage.readSnapshot;
		let reads = 0;
		storage.readSnapshot = (...args) => {
			reads++;
			return original.apply(storage, args);
		};
		const view = storage.beginSnapshot(
			new Map([["key", new Map([["list", "list"]])]]),
		);
		storage.append("key", "list", [99]);
		assert.equal(reads, 0);
		assert.equal(view.isCurrent("key", "list"), false);
		const saved = view.read("key", "list", "list");
		assert.equal(saved.length, 1);
		assert.equal(saved[0][0], 7);
		assert.equal(storage.read("key", "list").at(-1), 99);
		view.close();
	});
});

test("spill snapshots decode appended frames independently", async () => {
	await withStorage(async (storage) => {
		storage.append("key", "list", [new Uint8Array([0])]);
		for (let index = 1; index < 100; index++) {
			storage.append("key", "list", [new Uint8Array([index])]);
		}
		const view = storage.beginSnapshot(
			new Map([["key", new Map([["list", "list"]])]]),
		);
		const original = fs.readFileSync;
		fs.readFileSync = () => {
			throw new Error("whole-file read");
		};
		syncBuiltinESMExports();
		let values;
		try {
			values = view.read("key", "list", "list");
		} finally {
			fs.readFileSync = original;
			syncBuiltinESMExports();
			view.close();
		}
		assert.deepEqual(
			values.map((value) => value[0]),
			Array.from({ length: 100 }, (_, index) => index),
		);
		assert.notEqual(values[0].buffer, values[1].buffer);
	});
});

test("spill snapshots copy files when hard links are unavailable", async () => {
	await withStorage(async (storage) => {
		storage.write("key", "value", 1);
		storage.mapState.put("key", "map", "a", { key: "a", value: 1 });
		const view = storage.beginSnapshot(
			new Map([
				[
					"key",
					new Map([
						["value", "value"],
						["map", "map"],
					]),
				],
			]),
		);
		const original = fs.linkSync;
		fs.linkSync = () => {
			throw Object.assign(new Error("unsupported"), { code: "EPERM" });
		};
		syncBuiltinESMExports();
		try {
			storage.write("key", "value", 2);
			storage.mapState.put("key", "map", "a", { key: "a", value: 2 });
		} finally {
			fs.linkSync = original;
			syncBuiltinESMExports();
		}
		assert.equal(view.read("key", "value", "value"), 1);
		assert.deepEqual(view.read("key", "map", "map").get("a"), {
			key: "a",
			value: 1,
		});
		view.close();
	});
});

test("spill checkpoint TTL cleanup preserves newer writes", async () => {
	await withStorage(async (storage) => {
		const originalNow = Date.now;
		let now = 100;
		Date.now = () => now;
		try {
			const backend = new KeyedStateBackend(undefined, undefined, storage);
			const value = backend.getState(
				new ValueStateDescriptor("value").enableTimeToLive({
					ttlMs: 10,
					visibility: "return-expired-if-not-cleaned-up",
				}),
			);
			const list = backend.getListState(
				new ListStateDescriptor("list").enableTimeToLive({ ttlMs: 10 }),
			);
			for (let key = 0; key < 260; key++) {
				backend.setCurrentKey(key);
				value.update(key);
				list.add(key);
			}
			now = 105;
			for (let key = 0; key < 260; key++) {
				backend.setCurrentKey(key);
				list.add(-key);
			}
			now = 110;
			const pending = backend.snapshotAsync();
			backend.setCurrentKey(259);
			value.update(999);
			list.add(999);
			const snapshot = await pending;
			assert.equal(snapshot.entries.size, 260);
			assert.equal(value.value(), 999);
			assert.deepEqual(list.get(), [-259, 999]);
			backend.setCurrentKey(0);
			assert.equal(value.value(), undefined);
			assert.deepEqual(list.get(), [-0]);
		} finally {
			Date.now = originalNow;
		}
	});
});

test("aborting a spill capture leaves later writes and captures usable", async () => {
	await withStorage(async (storage) => {
		const backend = new KeyedStateBackend(undefined, undefined, storage);
		const value = backend.getState(new ValueStateDescriptor("value"));
		for (let key = 0; key < 260; key++) {
			backend.setCurrentKey(key);
			value.update(key);
		}
		const controller = new AbortController();
		const pending = backend.snapshotAsync(controller.signal);
		value.update(-1);
		controller.abort(new Error("stop spill capture"));
		await assert.rejects(pending, /stop spill capture/u);
		value.update(-2);
		assert.deepEqual(await backend.snapshotAsync(), backend.snapshot());
	});
});

test("large spilled lists and maps yield while preserving their original values", async () => {
	await withStorage(async (storage) => {
		for (let index = 0; index < 150; index++) {
			storage.append("key", "list", [index]);
			storage.mapState.put("key", "map", String(index), {
				key: index,
				value: index,
			});
		}
		const view = storage.beginSnapshot(
			new Map([
				[
					"key",
					new Map([
						["list", "list"],
						["map", "map"],
					]),
				],
			]),
		);
		try {
			let changed = false;
			setImmediate(() => {
				storage.append("key", "list", [999]);
				storage.mapState.delete("key", "map", "0");
				storage.mapState.put("key", "map", "new", { key: 999, value: 999 });
				changed = true;
			});
			const list = await view.readAsync("key", "list", "list");
			assert.equal(changed, true);
			assert.equal(list.isCurrent(), false);
			assert.deepEqual(
				list.value,
				Array.from({ length: 150 }, (_, i) => i),
			);
			const map = await view.readAsync("key", "map", "map");
			assert.equal(map.isCurrent(), false);
			assert.deepEqual(
				[...map.value.keys()],
				Array.from({ length: 150 }, (_, i) => String(i)),
			);
		} finally {
			view.close();
		}
	});
});

test("cooperative spill reads track writes until the caller resumes", async () => {
	await withStorage(async (storage) => {
		storage.append("key", "list", [1]);
		const view = storage.beginSnapshot(
			new Map([["key", new Map([["list", "list"]])]]),
		);
		try {
			const read = await view.readAsync("key", "list", "list");
			assert.equal(read.isCurrent(), true);
			storage.append("key", "list", [2]);
			assert.equal(read.isCurrent(), false);
		} finally {
			view.close();
		}
	});
});

test("cooperative spill reads reject overlap, cancellation and closed views", async () => {
	await withStorage(async (storage) => {
		for (let index = 0; index < 150; index++)
			storage.append("key", "list", [index]);
		const requested = new Map([["key", new Map([["list", "list"]])]]);
		const view = storage.beginSnapshot(requested);
		const controller = new AbortController();
		const pending = view.readAsync("key", "list", "list", controller.signal);
		assert.throws(() => view.read("key", "list", "list"), /being read/u);
		await assert.rejects(view.readAsync("key", "list", "list"), /being read/u);
		controller.abort(new Error("stop reading"));
		await assert.rejects(pending, /stop reading/u);
		assert.equal(view.read("key", "list", "list").length, 150);
		view.close();
		const closing = storage.beginSnapshot(requested);
		const read = closing.readAsync("key", "list", "list");
		closing.close();
		await assert.rejects(read, /closed/u);
	});
});

test("cooperative collection snapshots preserve newer TTL writes", async () => {
	await withStorage(async (storage) => {
		const originalNow = Date.now;
		let now = 100;
		Date.now = () => now;
		try {
			const backend = new KeyedStateBackend(undefined, undefined, storage);
			const list = backend.getListState(
				new ListStateDescriptor("list").enableTimeToLive({ ttlMs: 10 }),
			);
			const value = backend.getState(new ValueStateDescriptor("value"));
			backend.setCurrentKey(0);
			for (let index = 0; index < 150; index++) list.add(index);
			now = 105;
			list.add(-1);
			for (let key = 0; key < 256; key++) {
				backend.setCurrentKey(key);
				value.update(key);
			}
			now = 110;
			setImmediate(() => {
				backend.setCurrentKey(0);
				list.add(999);
			});
			const snapshot = await backend.snapshotAsync();
			assert.deepEqual(snapshot.entries.get("number:0").values.get("list"), [
				{ timestamp: 105, value: -1 },
			]);
			backend.setCurrentKey(0);
			assert.deepEqual(list.get(), [-1, 999]);
		} finally {
			Date.now = originalNow;
		}
	});
});
