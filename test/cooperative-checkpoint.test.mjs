import assert from "node:assert/strict";
import test from "node:test";
import { keyedProcessTransform } from "../dist/stream/keyed-process-function.js";
import {
	KeyedStateBackend,
	ListStateDescriptor,
	MapStateDescriptor,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";

function populatedState() {
	const backend = new KeyedStateBackend();
	const value = backend.getState(new ValueStateDescriptor("value"));
	const list = backend.getListState(new ListStateDescriptor("list"));
	const map = backend.getMapState(new MapStateDescriptor("map"));
	for (let key = 0; key < 600; key++) {
		backend.setCurrentKey(key);
		value.update({ key });
		list.add({ key });
		map.put("items", [key]);
	}
	backend.clearCurrentKey();
	return { backend, value, list, map };
}

test("large collections yield and preserve overlapping captures across writes", async () => {
	const backend = new KeyedStateBackend();
	const list = backend.getListState(new ListStateDescriptor("list"));
	const map = backend.getMapState(new MapStateDescriptor("map"));
	backend.setCurrentKey("only");
	list.addAll(Array.from({ length: 1_024 }, (_, n) => ({ n })));
	map.putAll(Array.from({ length: 1_024 }, (_, n) => [n, [n]]));
	assert.equal(backend.supportsBatchedSnapshots, true);
	const expected = backend.snapshot();
	let yielded = false;
	setImmediate(() => {
		yielded = true;
	});
	const first = backend.snapshotAsync();
	for (let n = 0; n < 50; n++) {
		list.add({ n: -n });
		map.appendToList(0, -n);
		map.put(-n - 1, [n]);
	}
	const secondExpected = backend.snapshot();
	const second = backend.snapshotAsync();
	list.add({ n: 9999 });
	map.appendToList(0, 9999);
	map.remove(1);
	assert.deepEqual(await first, expected);
	assert.deepEqual(await second, secondExpected);
	assert.equal(yielded, true);
	assert.equal(list.get().length, 1_075);
	assert.equal(map.get(0).at(-1), 9999);
});

test("large TTL collections expire at the barrier without erasing later writes", async () => {
	const original = Date.now;
	let now = 100;
	Date.now = () => now;
	try {
		const populate = () => {
			const backend = new KeyedStateBackend();
			const ttl = { ttlMs: 10 };
			const list = backend.getListState(
				new ListStateDescriptor("list").enableTimeToLive(ttl),
			);
			const map = backend.getMapState(
				new MapStateDescriptor("map").enableTimeToLive(ttl),
			);
			backend.setCurrentKey("only");
			now = 100;
			list.addAll(Array.from({ length: 512 }, (_, n) => n));
			map.putAll(Array.from({ length: 512 }, (_, n) => [n, n]));
			now = 105;
			list.addAll(Array.from({ length: 512 }, (_, n) => n + 512));
			map.putAll(Array.from({ length: 512 }, (_, n) => [n + 512, n + 512]));
			now = 110;
			return { backend, list, map };
		};
		const expected = populate().backend.snapshot();
		const { backend, list, map } = populate();
		const pending = backend.snapshotAsync();
		list.add(9999);
		map.put(0, 9999);
		assert.deepEqual(await pending, expected);
		assert.equal(list.get().at(-1), 9999);
		assert.equal(map.get(0), 9999);
	} finally {
		Date.now = original;
	}
});

test("large collection capture can be cancelled and state remains writable", async () => {
	const backend = new KeyedStateBackend();
	const list = backend.getListState(new ListStateDescriptor("list"));
	backend.setCurrentKey(1);
	list.addAll(Array.from({ length: 1_024 }, (_, n) => n));
	const controller = new AbortController();
	const pending = backend.snapshotAsync(controller.signal);
	controller.abort(new Error("stop collection copy"));
	await assert.rejects(pending, /stop collection copy/u);
	list.add(1024);
	assert.equal(list.get().at(-1), 1024);
	assert.deepEqual(await backend.snapshotAsync(), backend.snapshot());
});

test("restored collections retain sparse arrays and shared references", async () => {
	const backend = new KeyedStateBackend();
	const list = backend.getListState(new ListStateDescriptor("list"));
	const map = backend.getMapState(new MapStateDescriptor("map"));
	backend.setCurrentKey(1);
	list.addAll(Array.from({ length: 1_024 }, (_, n) => n));
	map.putAll(Array.from({ length: 1_024 }, (_, n) => [n, n]));
	const saved = backend.snapshot();
	const values = saved.entries.get("number:1").values;
	const savedList = values.get("list");
	delete savedList[5];
	savedList.extra = "kept";
	const savedMap = values.get("map");
	const shared = { nested: new Set([new Date(0)]) };
	savedMap.get("number:0").value = shared;
	savedMap.get("number:1023").value = shared;
	const restored = new KeyedStateBackend(saved);
	const expected = restored.snapshot();
	const pending = restored.snapshotAsync();
	restored.setCurrentKey(1);
	restored.getMapState(new MapStateDescriptor("map")).put(1023, "later");
	const actual = await pending;
	assert.deepEqual(actual, expected);
	const actualValues = actual.entries.get("number:1").values;
	assert.equal(5 in actualValues.get("list"), false);
	assert.equal(actualValues.get("list").extra, "kept");
	const actualMap = actualValues.get("map");
	assert.equal(
		actualMap.get("number:0").value,
		actualMap.get("number:1023").value,
	);
});

test("restored independent collections can be copied in batches", async () => {
	const backend = new KeyedStateBackend();
	const list = backend.getListState(new ListStateDescriptor("list"));
	backend.setCurrentKey(1);
	list.addAll(
		Array.from({ length: 1_024 }, (_, n) => ({
			map: new Map([[n, new Set([n])]]),
			bytes: new Uint8Array([n % 256]),
			date: new Date(n),
			pattern: /value/gu,
		})),
	);
	const restored = new KeyedStateBackend(backend.snapshot());
	assert.deepEqual(await restored.snapshotAsync(), restored.snapshot());
});

test("batched snapshots yield and preserve the barrier across concurrent changes", async () => {
	const { backend, value, list, map } = populatedState();
	const expected = backend.snapshot();
	let yielded = false;
	setImmediate(() => {
		yielded = true;
	});
	const first = backend.snapshotAsync();
	backend.setCurrentKey(599);
	value.update({ key: -1 });
	list.add({ key: -1 });
	map.appendToList("items", -1);
	const secondExpected = backend.snapshot();
	const second = backend.snapshotAsync();
	map.put("other", 42);
	map.remove("items");
	list.update([99]);
	backend.clearKey(0);
	assert.deepEqual(await first, expected);
	assert.deepEqual(await second, secondExpected);
	assert.equal(yielded, true);
	assert.deepEqual(list.get(), [99]);
	assert.equal(map.contains("items"), false);
});

test("aborting a batched snapshot releases copy-on-write state", async () => {
	const { backend, list } = populatedState();
	const controller = new AbortController();
	const snapshot = backend.snapshotAsync(controller.signal);
	controller.abort(new Error("cancel snapshot"));
	await assert.rejects(snapshot, /cancel snapshot/u);
	await assert.rejects(
		backend.snapshotAsync(controller.signal),
		/cancel snapshot/u,
	);
	backend.setCurrentKey(0);
	list.add(1);
	assert.deepEqual(list.get(), [{ key: 0 }, 1]);
});

test("batched snapshots survive interleaved updates, clears, and merges", async () => {
	for (let seed = 1; seed <= 5; seed++) {
		const { backend, value, list, map } = populatedState();
		const expected = backend.snapshot();
		const snapshot = backend.snapshotAsync();
		let random = seed;
		for (let step = 0; step < 100; step++) {
			if (step % 20 === 0)
				await new Promise((resolve) => setImmediate(resolve));
			random = (Math.imul(random, 1664525) + 1013904223) >>> 0;
			const key = random % 600;
			backend.setCurrentKey(key);
			switch (random % 7) {
				case 0:
					value.update({ step });
					break;
				case 1:
					list.add(step);
					break;
				case 2:
					map.appendToList("items", step);
					break;
				case 3:
					map.put("other", step);
					break;
				case 4:
					map.remove("items");
					break;
				case 5:
					backend.clearKey(key);
					break;
				case 6:
					backend.mergeKeys(key, [(key + 1) % 600]);
					break;
			}
		}
		assert.deepEqual(await snapshot, expected);
	}
});

test("batched snapshots apply TTL at the barrier without removing later writes", async () => {
	const original = Date.now;
	let now = 100;
	Date.now = () => now;
	try {
		const backend = new KeyedStateBackend();
		const state = backend.getState(
			new ValueStateDescriptor("ttl").enableTimeToLive({ ttlMs: 10 }),
		);
		for (let key = 0; key < 600; key++) {
			backend.setCurrentKey(key);
			state.update(key);
		}
		now = 110;
		const pending = backend.snapshotAsync();
		backend.setCurrentKey(599);
		state.update(999);
		const snapshot = await pending;
		assert.equal(snapshot.entries.size, 0);
		assert.equal(state.value(), 999);
		assert.equal(backend.snapshot().entries.size, 1);
	} finally {
		Date.now = original;
	}
});

test("an extension failure preserves the error while a snapshot is cancelled", async () => {
	const controller = new AbortController();
	let state;
	const transform = keyedProcessTransform(
		(value) => value,
		{
			open(runtime) {
				state = runtime.getState(new ValueStateDescriptor("value"));
			},
			processElement(value) {
				state.update(value);
			},
		},
		() => 1,
		undefined,
		{
			restore: () => undefined,
			snapshot() {
				controller.abort(new Error("cancel copy"));
				throw new Error("extension failed");
			},
		},
	);
	const input = (async function* () {
		for (let value = 0; value < 600; value++) yield { value };
		yield { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	})();
	await assert.rejects(async () => {
		for await (const _ of transform(input, {
			signal: controller.signal,
			restoredState: new Map(),
		})) {
			// Drain records until the checkpoint fails.
		}
	}, /extension failed/u);
	await new Promise((resolve) => setImmediate(resolve));
});
