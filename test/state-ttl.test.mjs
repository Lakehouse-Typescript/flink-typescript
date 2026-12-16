import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
import {
	FileSpillStateBackend,
	isKeyedStateSnapshot,
	isOperatorStateSnapshot,
	KeyedStateBackend,
	ListStateDescriptor,
	MapStateDescriptor,
	OperatorStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";
import { rescaleKeyedProcessState } from "../dist/stream/keyed-process-function.js";
import { rescaleWindowState } from "../dist/stream/state-rescaling.js";
import {
	cleanExpiredStateTtl,
	mergeStateTtlConfigurations,
	migrateStateTtl,
	resolveStateTtl,
} from "../dist/stream/state-ttl.js";

function withClock(run) {
	const original = Date.now;
	let now = 100;
	Date.now = () => now;
	try {
		return run((time) => {
			now = time;
		});
	} finally {
		Date.now = original;
	}
}

function descriptors(config = { ttlMs: 10 }) {
	return [
		new ValueStateDescriptor("value", { n: 0 }).enableTimeToLive(config),
		new ListStateDescriptor("list").enableTimeToLive(config),
		new MapStateDescriptor("map").enableTimeToLive(config),
	];
}

function handles(backend, [value, list, map]) {
	return [
		backend.getState(value),
		backend.getListState(list),
		backend.getMapState(map),
	];
}

function exercise(backend, setTime) {
	const [value, list, map] = handles(backend, descriptors());
	backend.setCurrentKey("a");
	assert.deepEqual(value.value(), { n: 0 });
	value.update({ n: 1 });
	list.add({ n: 1 });
	map.put(["a"], { n: 1 });
	setTime(105);
	list.addAll([{ n: 2 }, { n: 3 }]);
	map.putAll([
		[["b"], { n: 2 }],
		[["c"], { n: 3 }],
	]);
	setTime(110);
	assert.deepEqual(value.value(), { n: 0 });
	assert.deepEqual(list.get(), [{ n: 2 }, { n: 3 }]);
	assert.deepEqual(
		[...map.entries()],
		[
			[["b"], { n: 2 }],
			[["c"], { n: 3 }],
		],
	);
	assert.equal(map.contains(["a"]), false);
	assert.deepEqual([...map.keys()], [["b"], ["c"]]);
	assert.deepEqual([...map.values()], [{ n: 2 }, { n: 3 }]);
	assert.deepEqual(
		[...map.entriesWhere((_, v) => v.n === 3)],
		[[["c"], { n: 3 }]],
	);
	backend.setCurrentKey("b");
	assert.equal(list.isEmpty(), true);
	assert.equal(map.isEmpty(), true);
	list.update([4, 5]);
	map.appendToList("items", 1);
	map.appendToList("items", 2);
	assert.deepEqual(map.get("items"), [1, 2]);
	map.put("not-list", 3);
	assert.throws(() => map.appendToList("not-list", 4), /not a list/u);
	map.put("undefined", undefined);
	assert.equal(map.contains("undefined"), true);
	assert.throws(() => map.appendToList("undefined", 1), /not a list/u);
	value.update(undefined);
	list.clear();
	map.remove("not-list");
	setTime(120);
	const snapshot = backend.snapshot();
	assert.ok(isKeyedStateSnapshot(snapshot));
	assert.deepEqual([...snapshot.ttlConfigurations.keys()].sort(), [
		"list",
		"map",
		"value",
	]);
	assert.equal(snapshot.entries.size, 0);
	assert.equal(map.isEmpty(), true);
}

test("keyed TTL expires values and collection entries on heap", () => {
	withClock((setTime) => exercise(new KeyedStateBackend(), setTime));
});

test("keyed TTL works with file spill and restored snapshots", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-ttl-"));
	const spill = new FileSpillStateBackend({ directory });
	const scope = {
		jobName: "ttl",
		executionId: "ttl-1",
		operatorId: 1,
		storeName: "state",
	};
	try {
		withClock((setTime) =>
			exercise(
				new KeyedStateBackend(
					undefined,
					undefined,
					spill.createStateStorage(scope),
				),
				setTime,
			),
		);
		withClock((setTime) => {
			const backend = new KeyedStateBackend(
				undefined,
				undefined,
				spill.createStateStorage({ ...scope, storeName: "before" }),
			);
			const [value, list, map] = handles(backend, descriptors());
			backend.setCurrentKey("a");
			value.update(1);
			list.addAll([2, 3]);
			map.put("x", 4);
			const snapshot = backend.snapshot();
			const restored = new KeyedStateBackend(
				snapshot,
				undefined,
				spill.createStateStorage({ ...scope, storeName: "after" }),
			);
			const [rv, rl, rm] = handles(restored, descriptors());
			restored.setCurrentKey("a");
			setTime(109);
			assert.equal(rv.value(), 1);
			assert.deepEqual(rl.get(), [2, 3]);
			assert.equal(rm.get("x"), 4);
			setTime(110);
			assert.deepEqual(rv.value(), { n: 0 });
			assert.deepEqual(rl.get(), []);
			assert.equal(rm.get("x"), undefined);
		});
	} finally {
		spill.cleanupExecution(scope.executionId);
		await rm(directory, { recursive: true, force: true });
	}
});

test("read refresh and expired visibility apply independently to entries", () => {
	withClock((setTime) => {
		const backend = new KeyedStateBackend();
		const [value, list, map] = handles(
			backend,
			descriptors({
				ttlMs: 10,
				updateOnRead: true,
				visibility: "return-expired-if-not-cleaned-up",
			}),
		);
		backend.setCurrentKey("a");
		value.update(1);
		list.add(2);
		map.put("x", 3);
		setTime(109);
		assert.equal(value.value(), 1);
		assert.deepEqual(list.get(), [2]);
		assert.equal(map.get("x"), 3);
		setTime(118);
		assert.equal(map.contains("x"), true);
		setTime(119);
		assert.equal(value.value(), 1);
		assert.deepEqual(list.get(), [2]);
		setTime(128);
		assert.equal(map.get("x"), 3);
		assert.deepEqual(value.value(), { n: 0 });
		assert.deepEqual(list.get(), []);
		assert.equal(map.contains("x"), false);
	});
});

test("appending starts a fresh list after its map entry expires", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-ttl-append-"));
	const spill = new FileSpillStateBackend({ directory });
	try {
		for (const storage of [
			undefined,
			spill.createStateStorage({
				jobName: "ttl",
				executionId: "ttl-append",
				operatorId: 1,
				storeName: "state",
			}),
		]) {
			withClock((setTime) => {
				const backend = new KeyedStateBackend(undefined, undefined, storage);
				const map = backend.getMapState(
					new MapStateDescriptor("lists").enableTimeToLive({
						ttlMs: 10,
						updateOnRead: true,
						visibility: "return-expired-if-not-cleaned-up",
					}),
				);
				backend.setCurrentKey("a");
				map.appendToList("items", 1);
				setTime(109);
				map.appendToList("items", 2);
				assert.deepEqual(map.get("items"), [1, 2]);
				setTime(119);
				map.appendToList("items", 3);
				assert.deepEqual(map.get("items"), [3]);
			});
		}
	} finally {
		spill.cleanupExecution("ttl-append");
		await rm(directory, { recursive: true, force: true });
	}
});

test("TTL representation migrates when enabling or disabling on restore", () => {
	withClock((setTime) => {
		const original = new KeyedStateBackend();
		const [value, list, map] = handles(original, [
			new ValueStateDescriptor("value"),
			new ListStateDescriptor("list"),
			new MapStateDescriptor("map"),
		]);
		original.setCurrentKey("a");
		value.update(1);
		list.addAll([2, 3]);
		map.put("x", 4);
		setTime(200);
		const enabled = new KeyedStateBackend(original.snapshot());
		const [ev, el, em] = handles(enabled, descriptors());
		enabled.setCurrentKey("a");
		assert.equal(ev.value(), 1);
		assert.deepEqual(el.get(), [2, 3]);
		assert.equal(em.get("x"), 4);
		const snapshot = enabled.snapshot();
		const disabled = new KeyedStateBackend(snapshot);
		const [dv, dl, dm] = handles(disabled, [
			new ValueStateDescriptor("value"),
			new ListStateDescriptor("list"),
			new MapStateDescriptor("map"),
		]);
		disabled.setCurrentKey("a");
		setTime(500);
		assert.equal(dv.value(), 1);
		assert.deepEqual(dl.get(), [2, 3]);
		assert.equal(dm.get("x"), 4);
		assert.equal(disabled.snapshot().ttlConfigurations, undefined);
		assert.deepEqual(
			new KeyedStateBackend(snapshot).snapshot().ttlConfigurations,
			snapshot.ttlConfigurations,
		);
	});
});

test("TTL validates configuration and rejects conflicting descriptors and operator state", () => {
	for (const config of [
		undefined,
		{},
		{ ttlMs: 0 },
		{ ttlMs: 1.5 },
		{ ttlMs: Infinity },
		{ ttlMs: 1, updateOnRead: 1 },
		{ ttlMs: 1, visibility: "always" },
	]) {
		assert.throws(() => new ValueStateDescriptor("x").enableTimeToLive(config));
	}
	const backend = new KeyedStateBackend();
	backend.getState(
		new ValueStateDescriptor("x").enableTimeToLive({ ttlMs: 10 }),
	);
	backend.getState(
		new ValueStateDescriptor("x").enableTimeToLive({ ttlMs: 10 }),
	);
	assert.throws(
		() => backend.getState(new ValueStateDescriptor("x")),
		/inconsistent TTL/u,
	);
	assert.throws(
		() =>
			backend.getState(
				new ValueStateDescriptor("x").enableTimeToLive({ ttlMs: 11 }),
			),
		/inconsistent TTL/u,
	);
	const operator = new OperatorStateBackend();
	for (const [method, descriptor] of [
		["getState", new ValueStateDescriptor("v")],
		["getListState", new ListStateDescriptor("l")],
		["getUnionListState", new ListStateDescriptor("u")],
		["getMapState", new MapStateDescriptor("m")],
		["getBroadcastState", new MapStateDescriptor("b")],
	]) {
		descriptor.enableTimeToLive({ ttlMs: 10 });
		assert.throws(() => operator[method](descriptor), /keyed state only/u);
	}
	const snapshot = backend.snapshot();
	assert.equal(
		isOperatorStateSnapshot({
			...snapshot,
			entries: new Map(),
			ttlConfigurations: new Map([["x", resolveStateTtl({ ttlMs: 10 })]]),
		}),
		false,
	);
	assert.equal(
		isKeyedStateSnapshot({ ...snapshot, ttlConfigurations: [] }),
		false,
	);
	assert.equal(
		isKeyedStateSnapshot({
			...snapshot,
			ttlConfigurations: new Map([["unknown", resolveStateTtl({ ttlMs: 10 })]]),
		}),
		false,
	);
});

test("rescaling preserves TTL representation and detects conflicting subtasks", () => {
	withClock((setTime) => {
		const backend = new KeyedStateBackend();
		const [value] = handles(backend, descriptors());
		backend.setCurrentKey("a");
		value.update(42);
		const state = backend.snapshot();
		const process = {
			version: 1,
			state,
			timers: new Map(),
			currentWatermark: 0,
		};
		const results = rescaleKeyedProcessState(
			new Map([[undefined, process]]),
			1,
			2,
		);
		setTime(109);
		let found = false;
		for (const result of results.values()) {
			assert.deepEqual(result.state.ttlConfigurations, state.ttlConfigurations);
			const restored = new KeyedStateBackend(result.state);
			const [rv] = handles(restored, descriptors());
			restored.setCurrentKey("a");
			if (rv.value() === 42) found = true;
			setTime(110);
			assert.deepEqual(rv.value(), { n: 0 });
			setTime(109);
		}
		assert.equal(found, true);
		const modes = new Map();
		mergeStateTtlConfigurations(modes, state);
		assert.throws(
			() =>
				mergeStateTtlConfigurations(modes, {
					descriptorKinds: state.descriptorKinds,
				}),
			/inconsistent TTL/u,
		);
	});
});

test("invalid stored TTL values fail clearly", () => {
	const config = resolveStateTtl({ ttlMs: 10 });
	assert.throws(
		() => cleanExpiredStateTtl("value", {}, config, 100),
		/Invalid state TTL/u,
	);
	assert.throws(
		() => cleanExpiredStateTtl("list", {}, config, 100),
		/Invalid state TTL/u,
	);
	assert.throws(
		() => migrateStateTtl("map", [], false, 100),
		/Invalid state TTL/u,
	);
	assert.throws(
		() => migrateStateTtl("value", { value: 1 }, false, 100),
		/Invalid state TTL/u,
	);
});

test("window rescaling retains TTL for global and window-scoped state", () => {
	withClock((setTime) => {
		const global = new KeyedStateBackend();
		const window = new KeyedStateBackend();
		const descriptor = new ValueStateDescriptor("count").enableTimeToLive({
			ttlMs: 10,
		});
		const globalValue = global.getState(descriptor);
		const windowValue = window.getState(descriptor);
		global.setCurrentKey("a");
		window.setCurrentKey({ key: "a", start: 0, end: 10 });
		globalValue.update(1);
		windowValue.update(2);
		const checkpoint = {
			version: 2,
			windows: new Map(),
			currentWatermark: 0,
			globalState: global.snapshot(),
			windowState: window.snapshot(),
		};
		const results = rescaleWindowState({
			states: new Map([[undefined, checkpoint]]),
			oldParallelism: 1,
			newParallelism: 2,
		});
		let found = false;
		for (const result of results.values()) {
			assert.deepEqual(
				result.globalState.ttlConfigurations,
				new Map([["count", resolveStateTtl({ ttlMs: 10 })]]),
			);
			assert.deepEqual(
				result.windowState.ttlConfigurations,
				new Map([["count", resolveStateTtl({ ttlMs: 10 })]]),
			);
			const restored = new KeyedStateBackend(result.windowState);
			const count = restored.getState(descriptor);
			for (const entry of result.windowState.entries.values()) {
				restored.setCurrentKey(entry.key);
				assert.equal(count.value(), 2);
				setTime(110);
				assert.equal(count.value(), undefined);
				found = true;
			}
		}
		assert.equal(found, true);
	});
});

test("apply to keyed state configures TTL even when there are no keys", async () => {
	const backend = new KeyedStateBackend();
	const descriptor = new ListStateDescriptor("list").enableTimeToLive({
		ttlMs: 1000,
	});
	await backend.applyToKeyedState(descriptor, () => assert.fail("no keys"));
	assert.deepEqual(
		backend.snapshot().ttlConfigurations,
		new Map([["list", resolveStateTtl({ ttlMs: 1000 })]]),
	);
});

test("restored TTL is cleaned and merged before descriptors are opened", () => {
	withClock((setTime) => {
		const original = new KeyedStateBackend();
		const [value, list, map] = handles(original, descriptors());
		original.setCurrentKey("target");
		value.update(1);
		list.add(1);
		map.put("same", 1);
		setTime(105);
		original.setCurrentKey("source");
		value.update(2);
		list.add(2);
		map.put("same", 2);
		const snapshot = original.snapshot();
		setTime(110);
		const cleaned = new KeyedStateBackend(snapshot).snapshot();
		assert.deepEqual(
			[...cleaned.entries.values()].map((entry) => entry.key),
			["source"],
		);
		const restored = new KeyedStateBackend(snapshot);
		restored.mergeKeys("target", ["source"]);
		const [rv, rl, rm] = handles(restored, descriptors());
		restored.setCurrentKey("target");
		assert.equal(rv.value(), 2);
		assert.deepEqual(rl.get(), [2]);
		assert.equal(rm.get("same"), 2);
		setTime(115);
		assert.deepEqual(rv.value(), { n: 0 });
	});
});

test("snapshot TTL policies are validated and can be changed on restore", () => {
	withClock((setTime) => {
		const original = new KeyedStateBackend();
		const value = original.getState(
			new ValueStateDescriptor("value").enableTimeToLive({ ttlMs: 10 }),
		);
		original.setCurrentKey("a");
		value.update(1);
		const snapshot = original.snapshot();
		assert.equal(
			isKeyedStateSnapshot({
				...snapshot,
				ttlConfigurations: new Map([["value", { ttlMs: 0 }]]),
			}),
			false,
		);
		const restored = new KeyedStateBackend(snapshot);
		const changed = restored.getState(
			new ValueStateDescriptor("value").enableTimeToLive({ ttlMs: 100 }),
		);
		restored.setCurrentKey("a");
		setTime(120);
		assert.equal(changed.value(), 1);
		assert.equal(restored.snapshot().ttlConfigurations.get("value").ttlMs, 100);
	});
});

test("TTL checkpoint cleanup uses one detached spill read per state", () => {
	withClock((setTime) => {
		const values = new Map();
		let reads = 0;
		let snapshots = 0;
		const storage = {
			read(key, name) {
				reads++;
				return values.get(`${key}/${name}`);
			},
			readSnapshot(key, name) {
				snapshots++;
				return structuredClone(values.get(`${key}/${name}`));
			},
			write(key, name, value) {
				values.set(`${key}/${name}`, value);
			},
			delete(key, name) {
				values.delete(`${key}/${name}`);
			},
		};
		const backend = new KeyedStateBackend(undefined, undefined, storage);
		const list = backend.getListState(
			new ListStateDescriptor("list").enableTimeToLive({ ttlMs: 10 }),
		);
		backend.setCurrentKey("a");
		list.add({ n: 1 });
		setTime(105);
		list.add({ n: 2 });
		setTime(110);
		reads = 0;
		const snapshot = backend.snapshot();
		assert.equal(reads, 0);
		assert.equal(snapshots, 1);
		for (const value of values.values()) value[0].value.n = 99;
		assert.equal(
			[...snapshot.entries.values()][0].values.get("list")[0].value.n,
			2,
		);
	});
});

test("public keyed process functions expire state independently per key", async () => {
	const original = Date.now;
	let now = 100;
	Date.now = () => now;
	try {
		const env = new StreamExecutionEnvironment();
		const descriptor = new ValueStateDescriptor("count", 0).enableTimeToLive({
			ttlMs: 10,
		});
		const results = [];
		env
			.fromElements(
				{ key: "a", time: 100 },
				{ key: "b", time: 105 },
				{ key: "a", time: 110 },
				{ key: "b", time: 110 },
			)
			.keyBy((record) => record.key)
			.process(() => {
				let count;
				return {
					open(context) {
						count = context.getState(descriptor);
					},
					processElement(record, _context, output) {
						now = record.time;
						const next = count.value() + 1;
						count.update(next);
						output.collect([record.key, next]);
					},
				};
			})
			.forEach((value) => {
				results.push(value);
			});
		await env.execute();
		assert.deepEqual(results, [
			["a", 1],
			["b", 1],
			["a", 1],
			["b", 2],
		]);
	} finally {
		Date.now = original;
	}
});
