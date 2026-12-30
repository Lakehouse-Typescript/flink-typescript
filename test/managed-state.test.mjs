import assert from "node:assert/strict";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FileSpillStateBackend,
	isKeyedStateSnapshot,
	isOperatorStateSnapshot,
	KeyedStateBackend,
	keyedValueToken,
	ListStateDescriptor,
	MapStateDescriptor,
	OperatorStateBackend,
	rescaleOperatorState,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";

async function filesUnder(directory) {
	const files = [];
	const visit = async (current) => {
		let entries;
		try {
			entries = await readdir(current, { withFileTypes: true });
		} catch (error) {
			if (error.code === "ENOENT") return;
			throw error;
		}
		for (const entry of entries) {
			const path = join(current, entry.name);
			if (entry.isDirectory()) await visit(path);
			else files.push(path);
		}
	};
	await visit(directory);
	return files;
}

async function withTempDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-state-spill-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("value, list, and map state support their complete keyed lifecycle", () => {
	const backend = new KeyedStateBackend();
	assert.ok(backend.getMetricGroup());
	const count = backend.getState(
		new ValueStateDescriptor("count", { value: 1 }),
	);
	const items = backend.getListState(new ListStateDescriptor("items"));
	const attributes = backend.getMapState(new MapStateDescriptor("attributes"));

	assert.throws(() => count.value(), /keyed callback/u);
	assert.throws(() => items.add("x"), /keyed callback/u);
	assert.throws(() => attributes.put("x", 1), /keyed callback/u);

	backend.setCurrentKey("user-a");
	assert.deepEqual(count.value(), { value: 1 });
	const defaultValue = count.value();
	defaultValue.value = 9;
	assert.deepEqual(count.value(), { value: 1 });
	count.update({ value: 2 });
	const changed = { value: 3 };
	count.update(changed);
	changed.value = 4;
	assert.deepEqual(count.value(), { value: 3 });

	assert.equal(items.isEmpty(), true);
	items.add("first");
	items.addAll(["second", "third"]);
	assert.deepEqual(items.get(), ["first", "second", "third"]);
	assert.equal(items.isEmpty(), false);
	items.update(["replacement"]);
	assert.deepEqual(items.get(), ["replacement"]);
	items.update([]);
	assert.deepEqual(items.get(), []);
	items.addAll([]);
	items.clear();
	assert.equal(items.isEmpty(), true);

	assert.equal(attributes.isEmpty(), true);
	assert.equal(attributes.get("missing"), undefined);
	assert.equal(attributes.contains("missing"), false);
	assert.deepEqual([...attributes.entries()], []);
	assert.deepEqual([...attributes.keys()], []);
	assert.deepEqual([...attributes.values()], []);
	attributes.put("color", "blue");
	attributes.putAll([
		["size", 3],
		["shape", "round"],
	]);
	assert.equal(attributes.contains("color"), true);
	assert.equal(attributes.get("color"), "blue");
	assert.deepEqual(
		[...attributes.entries()],
		[
			["color", "blue"],
			["size", 3],
			["shape", "round"],
		],
	);
	assert.deepEqual([...attributes.keys()], ["color", "size", "shape"]);
	assert.deepEqual([...attributes.values()], ["blue", 3, "round"]);
	attributes.remove("color");
	assert.equal(attributes.contains("color"), false);
	attributes.remove("size");
	attributes.remove("shape");
	assert.equal(attributes.isEmpty(), true);
	attributes.put("temporary", true);
	attributes.clear();
	assert.equal(attributes.isEmpty(), true);

	backend.clearCurrentKey();
	assert.throws(() => count.clear(), /keyed callback/u);
	assert.throws(() => items.clear(), /keyed callback/u);
	assert.throws(() => attributes.clear(), /keyed callback/u);
});

test("file spill storage keeps managed state on disk and restores snapshots", async () => {
	await withTempDirectory(async (directory) => {
		const backend = new FileSpillStateBackend({ directory });
		const scope = {
			jobName: "spilled-state",
			executionId: "spilled-state-1",
			operatorId: 4,
			subtaskIndex: 0,
			storeName: "keyed-state",
		};
		const storage = backend.createStateStorage(scope);
		const keyed = new KeyedStateBackend(undefined, undefined, storage);
		const total = keyed.getState(new ValueStateDescriptor("total", 0));
		const items = keyed.getListState(new ListStateDescriptor("items"));
		const metadata = keyed.getMapState(new MapStateDescriptor("metadata"));

		keyed.setCurrentKey("source");
		total.update(4);
		items.addAll(["first", "second"]);
		metadata.putAll([
			["region", "west"],
			["active", true],
		]);
		assert.ok((await filesUnder(directory)).length >= 3);
		const beforeMerge = keyed.snapshot();

		keyed.setCurrentKey("target");
		items.add("target");
		keyed.mergeKeys("target", ["source"]);
		keyed.setCurrentKey("target");
		assert.deepEqual(items.get(), ["target", "first", "second"]);
		assert.equal(total.value(), 4);
		assert.equal(metadata.get("region"), "west");

		const snapshot = keyed.snapshot();
		const restored = new KeyedStateBackend(
			beforeMerge,
			undefined,
			backend.createStateStorage({ ...scope, storeName: "restored-state" }),
		);
		const restoredTotal = restored.getState(
			new ValueStateDescriptor("total", 0),
		);
		const restoredItems = restored.getListState(
			new ListStateDescriptor("items"),
		);
		const restoredMetadata = restored.getMapState(
			new MapStateDescriptor("metadata"),
		);
		restored.setCurrentKey("source");
		assert.equal(restoredTotal.value(), 4);
		assert.deepEqual(restoredItems.get(), ["first", "second"]);
		assert.equal(restoredMetadata.get("active"), true);

		const restoredMerge = new KeyedStateBackend(
			snapshot,
			undefined,
			backend.createStateStorage({ ...scope, storeName: "restored-merge" }),
		);
		const restoredMergeItems = restoredMerge.getListState(
			new ListStateDescriptor("items"),
		);
		restoredMerge.setCurrentKey("target");
		assert.deepEqual(restoredMergeItems.get(), ["target", "first", "second"]);
		restoredMerge.setCurrentKey("source");
		assert.deepEqual(restoredMergeItems.get(), []);

		const operatorStorage = backend.createStateStorage({
			...scope,
			storeName: "operator-state",
		});
		const operator = new OperatorStateBackend(undefined, operatorStorage);
		const operatorCount = operator.getState(
			new ValueStateDescriptor("count", 0),
		);
		operatorCount.update(7);
		operator.getListState(new ListStateDescriptor("events")).add("opened");
		operator
			.getMapState(new MapStateDescriptor("attributes"))
			.put("region", "north");
		const operatorSnapshot = operator.snapshot();
		const restoredOperator = new OperatorStateBackend(
			operatorSnapshot,
			backend.createStateStorage({ ...scope, storeName: "operator-restore" }),
		);
		assert.equal(
			restoredOperator.getState(new ValueStateDescriptor("count")).value(),
			7,
		);
		assert.deepEqual(
			restoredOperator.getListState(new ListStateDescriptor("events")).get(),
			["opened"],
		);
		assert.equal(
			restoredOperator
				.getMapState(new MapStateDescriptor("attributes"))
				.get("region"),
			"north",
		);

		backend.cleanupExecution(scope.executionId);
		assert.deepEqual(await filesUnder(directory), []);
	});
});

test("file spill storage isolates and cleans up concurrent executions", async () => {
	await withTempDirectory(async (directory) => {
		const backend = new FileSpillStateBackend({ directory });
		const sharedScope = {
			jobName: "shared-spill-job",
			executionId: "shared-spill-job-1",
			operatorId: 2,
			storeName: "keyed-state",
		};
		const first = backend.createStateStorage({
			...sharedScope,
			storageExecutionId: "shared-spill-job-1-run-a",
		});
		const second = backend.createStateStorage({
			...sharedScope,
			storageExecutionId: "shared-spill-job-1-run-b",
		});

		first.write("key-token", "count", 3);
		second.write("key-token", "count", 8);
		assert.equal(first.read("key-token", "count"), 3);
		assert.equal(second.read("key-token", "count"), 8);

		backend.cleanupExecution(
			sharedScope.executionId,
			"shared-spill-job-1-run-a",
		);
		assert.throws(() => first.read("key-token", "count"), /was closed/u);
		assert.equal(second.read("key-token", "count"), 8);
		assert.equal(
			(await filesUnder(directory)).filter((file) => !file.endsWith(".owner"))
				.length,
			1,
		);

		backend.cleanupExecution(
			sharedScope.executionId,
			"shared-spill-job-1-run-b",
		);
		assert.deepEqual(await filesUnder(directory), []);
	});
});

test("file spill storage validates its directory and task scope", async () => {
	assert.throws(
		() => new FileSpillStateBackend({ directory: " " }),
		/must not be empty/u,
	);
	await withTempDirectory(async (directory) => {
		const backend = new FileSpillStateBackend({ directory });
		assert.throws(
			() =>
				backend.createStateStorage({
					jobName: "spill-validation",
					executionId: "spill-validation-1",
					operatorId: -1,
					storeName: "state",
				}),
			/operator ID/u,
		);
		assert.throws(
			() =>
				backend.createStateStorage({
					jobName: "spill-validation",
					executionId: "spill-validation-1",
					operatorId: 1,
					subtaskIndex: -1,
					storeName: "state",
				}),
			/subtask index/u,
		);
		assert.throws(
			() =>
				backend.createStateStorage({
					jobName: "spill-validation",
					executionId: "spill-validation-1",
					operatorId: 1,
					workerIndex: -1,
					storeName: "state",
				}),
			/worker index/u,
		);
		assert.throws(
			() =>
				backend.createStateStorage({
					jobName: "spill-validation",
					executionId: "spill-validation-1",
					operatorId: 1,
					storeName: " ",
				}),
			/scope names/u,
		);
	});
});

test("keyed state is isolated by key and restores a cloned snapshot", () => {
	const backend = new KeyedStateBackend();
	const state = backend.getState(new ValueStateDescriptor("value"));
	backend.setCurrentKey({ tenant: 1, user: "a" });
	state.update({ values: ["saved"] });
	const snapshot = backend.snapshot();
	backend.setCurrentKey({ user: "a", tenant: 1 });
	assert.deepEqual(state.value(), { values: ["saved"] });
	backend.setCurrentKey({ tenant: 1, user: "b" });
	assert.equal(state.value(), undefined);

	const restored = new KeyedStateBackend(snapshot);
	const restoredState = restored.getState(new ValueStateDescriptor("value"));
	restored.setCurrentKey({ tenant: 1, user: "a" });
	assert.deepEqual(restoredState.value(), { values: ["saved"] });
	assert.equal(isKeyedStateSnapshot(snapshot), true);
	assert.equal(
		isKeyedStateSnapshot({
			version: 1,
			entries: [],
			descriptorKinds: new Map(),
		}),
		false,
	);
	assert.throws(
		() => new KeyedStateBackend({ version: 2 }),
		/Invalid restored keyed state/u,
	);
});

test("state reads and snapshots are copies that share nothing with state", () => {
	const backend = new KeyedStateBackend();
	const list = backend.getListState(new ListStateDescriptor("list"));
	const objects = backend.getListState(new ListStateDescriptor("objects"));
	const map = backend.getMapState(new MapStateDescriptor("map"));
	const value = backend.getState(new ValueStateDescriptor("value"));
	const count = backend.getState(new ValueStateDescriptor("count"));
	backend.setCurrentKey("k");
	list.addAll([1, "two", null]);
	objects.add({ n: 1 });
	map.put("a", 1);
	map.put("b", { n: 2 });
	value.update({ n: 3 });
	count.update(7);

	const primitives = list.get();
	assert.notEqual(primitives, list.get());
	primitives[0] = 0;
	primitives.push(4);
	assert.deepEqual(list.get(), [1, "two", null]);
	const copied = objects.get();
	copied[0].n = 9;
	assert.deepEqual(objects.get(), [{ n: 1 }]);
	const keys = map.keys();
	assert.notEqual(keys, map.keys());
	keys.push("c");
	assert.deepEqual(map.keys(), ["a", "b"]);
	const values = map.values();
	values[0] = 0;
	values[1].n = 9;
	assert.deepEqual(map.values(), [1, { n: 2 }]);

	const snapshot = backend.snapshot();
	const saved = snapshot.entries.get(keyedValueToken("k"));
	assert.equal(saved.key, "k");
	assert.equal(saved.values.get("count"), 7);
	saved.values.get("value").n = 9;
	saved.values.get("list").push(4);
	saved.values.get("map").get(keyedValueToken("b")).value.n = 9;
	snapshot.descriptorKinds.set("value", "list");
	assert.deepEqual(value.value(), { n: 3 });
	assert.deepEqual(list.get(), [1, "two", null]);
	assert.deepEqual(map.get("b"), { n: 2 });
	assert.deepEqual(backend.snapshot().descriptorKinds.get("value"), "value");
	value.update({ n: 4 });
	objects.add({ n: 5 });
	assert.deepEqual(saved.values.get("objects"), [{ n: 1 }]);

	// A restored list that is not an array still reads as a copy.
	const restored = new KeyedStateBackend({
		version: 1,
		entries: new Map([
			[
				keyedValueToken("k"),
				{ key: "k", values: new Map([["list", { not: "a list" }]]) },
			],
		]),
		descriptorKinds: new Map([["list", "list"]]),
	});
	const restoredList = restored.getListState(new ListStateDescriptor("list"));
	restored.setCurrentKey("k");
	const read = restoredList.get();
	read.not = "changed";
	assert.deepEqual(restoredList.get(), { not: "a list" });
});

test("state descriptors validate names and reject descriptor type changes", () => {
	assert.throws(() => new ValueStateDescriptor("  "), /must not be empty/u);
	assert.throws(() => new ListStateDescriptor(""), /must not be empty/u);
	assert.throws(() => new MapStateDescriptor("\n"), /must not be empty/u);

	const backend = new KeyedStateBackend();
	backend.getState(new ValueStateDescriptor("shared"));
	assert.throws(
		() => backend.getListState(new ListStateDescriptor("shared")),
		/restored as value and requested as list/u,
	);
	const operator = new OperatorStateBackend();
	operator.getState(new ValueStateDescriptor("operator-value")).update(3);
	assert.equal(
		operator.getState(new ValueStateDescriptor("operator-value")).value(),
		3,
	);
	assert.equal(operator.snapshot().version, 1);
});

test("operator list state redistributes with even-split and union semantics", () => {
	const split = new ListStateDescriptor("split-items");
	const union = new ListStateDescriptor("all-items");
	const first = new OperatorStateBackend();
	first.getListState(split).addAll(["a", "b", "c"]);
	first.getUnionListState(union).addAll(["first-a", "first-b"]);
	const second = new OperatorStateBackend();
	second.getListState(split).addAll(["d", "e", "f"]);
	second.getUnionListState(union).add("second-a");

	const rescaled = rescaleOperatorState(
		new Map([
			[0, first.snapshot()],
			[1, second.snapshot()],
		]),
		2,
		3,
	);
	assert.deepEqual([...rescaled.keys()], [0, 1, 2]);
	const restored = [...rescaled.values()].map(
		(state) => new OperatorStateBackend(state),
	);
	assert.deepEqual(
		restored.map((backend) => backend.getListState(split).get()),
		[
			["a", "d"],
			["b", "e"],
			["c", "f"],
		],
	);
	assert.deepEqual(
		restored.map((backend) => backend.getUnionListState(union).get()),
		[
			["first-a", "first-b", "second-a"],
			["first-a", "first-b", "second-a"],
			["first-a", "first-b", "second-a"],
		],
	);

	const valueState = new OperatorStateBackend();
	valueState.getState(new ValueStateDescriptor("local-value")).update(1);
	assert.throws(
		() =>
			rescaleOperatorState(new Map([[undefined, valueState.snapshot()]]), 1, 2),
		/cannot be redistributed/u,
	);
	assert.throws(
		() => rescaleOperatorState(new Map(), 1, 2),
		/every saved subtask/u,
	);
});

test("operator state rescaling validates snapshots and preserves legacy list state", () => {
	const descriptor = new ListStateDescriptor("items");
	const saved = new OperatorStateBackend();
	saved.getListState(descriptor).add("legacy-item");
	const currentSnapshot = saved.snapshot();
	const legacySnapshot = {
		version: currentSnapshot.version,
		entries: currentSnapshot.entries,
		descriptorKinds: currentSnapshot.descriptorKinds,
	};
	const legacyRestored = new OperatorStateBackend(legacySnapshot);
	assert.deepEqual(legacyRestored.getListState(descriptor).get(), [
		"legacy-item",
	]);
	assert.throws(
		() => legacyRestored.getUnionListState(descriptor),
		/requested with union/u,
	);
	const legacyRescaled = rescaleOperatorState(
		new Map([[undefined, legacySnapshot]]),
		1,
		2,
	);
	assert.deepEqual(
		new OperatorStateBackend(legacyRescaled.get(0))
			.getListState(descriptor)
			.get(),
		["legacy-item"],
	);
	assert.deepEqual(
		new OperatorStateBackend(legacyRescaled.get(1))
			.getListState(descriptor)
			.get(),
		[],
	);

	assert.throws(
		() => new OperatorStateBackend({ version: 2 }),
		/Invalid restored operator/u,
	);
	assert.throws(
		() =>
			new OperatorStateBackend({
				...currentSnapshot,
				listStateRedistributions: new Map([["missing", "union"]]),
			}),
		/Invalid restored operator/u,
	);
	assert.throws(
		() => rescaleOperatorState(new Map(), 0, 1),
		/positive safe integer/u,
	);
	assert.throws(
		() => rescaleOperatorState(new Map([[undefined, currentSnapshot]]), 1, 0),
		/positive safe integer/u,
	);
	assert.throws(
		() => rescaleOperatorState(new Map([[undefined, { version: 2 }]]), 1, 2),
		/valid state snapshot/u,
	);
	assert.throws(
		() =>
			rescaleOperatorState(
				new Map([
					[undefined, currentSnapshot],
					[1, currentSnapshot],
				]),
				2,
				3,
			),
		/invalid saved subtask index/u,
	);

	const split = new OperatorStateBackend();
	split.getListState(new ListStateDescriptor("shared"));
	const union = new OperatorStateBackend();
	union.getUnionListState(new ListStateDescriptor("shared"));
	assert.throws(
		() =>
			rescaleOperatorState(
				new Map([
					[0, split.snapshot()],
					[1, union.snapshot()],
				]),
				2,
				3,
			),
		/inconsistent redistribution modes/u,
	);
	const listKind = new OperatorStateBackend();
	listKind.getListState(new ListStateDescriptor("shared-kind"));
	const valueKind = new OperatorStateBackend();
	valueKind.getState(new ValueStateDescriptor("shared-kind"));
	assert.throws(
		() =>
			rescaleOperatorState(
				new Map([
					[0, listKind.snapshot()],
					[1, valueKind.snapshot()],
				]),
				2,
				3,
			),
		/inconsistent descriptor kinds/u,
	);

	const emptyUnion = new OperatorStateBackend();
	emptyUnion.getUnionListState(new ListStateDescriptor("empty-union"));
	const emptyUnionRescaled = rescaleOperatorState(
		new Map([[undefined, emptyUnion.snapshot()]]),
		1,
		2,
	);
	assert.equal(emptyUnionRescaled.size, 2);

	const invalidList = {
		version: 1,
		entries: new Map([
			[
				"undefined",
				{
					key: undefined,
					values: new Map([["items", "invalid"]]),
				},
			],
		]),
		descriptorKinds: new Map([["items", "list"]]),
	};
	assert.throws(
		() => rescaleOperatorState(new Map([[undefined, invalidList]]), 1, 2),
		/list state items is invalid/u,
	);
	const noDescriptor = {
		version: 1,
		entries: new Map([
			[
				"undefined",
				{
					key: undefined,
					values: new Map([["orphan", ["value"]]]),
				},
			],
		]),
		descriptorKinds: new Map(),
	};
	assert.throws(
		() => rescaleOperatorState(new Map([[undefined, noDescriptor]]), 1, 2),
		/has no descriptor/u,
	);
	const invalidMap = {
		version: 1,
		entries: new Map([
			[
				"undefined",
				{
					key: undefined,
					values: new Map([["attributes", "invalid"]]),
				},
			],
		]),
		descriptorKinds: new Map([["attributes", "map"]]),
	};
	assert.throws(
		() => rescaleOperatorState(new Map([[undefined, invalidMap]]), 1, 2),
		/map state attributes is invalid/u,
	);
});

test("value state clears undefined values and map state validates restored contents", () => {
	const backend = new KeyedStateBackend();
	const value = backend.getState(new ValueStateDescriptor("value"));
	backend.setCurrentKey("present");
	value.update(1);
	value.update(undefined);
	assert.equal(value.value(), undefined);
	backend.setCurrentKey("missing");
	value.clear();
	assert.equal(backend.snapshot().entries.size, 0);

	const invalidMapSnapshot = {
		version: 1,
		entries: new Map([
			[
				'string:"user"',
				{
					key: "user",
					values: new Map([["attributes", []]]),
				},
			],
		]),
		descriptorKinds: new Map([["attributes", "map"]]),
	};
	const restored = new KeyedStateBackend(invalidMapSnapshot);
	const attributes = restored.getMapState(new MapStateDescriptor("attributes"));
	restored.setCurrentKey("user");
	assert.throws(
		() => attributes.contains("color"),
		/Restored MapState attributes is invalid/u,
	);
});

test("removing the final MapState value removes its empty keyed entry", () => {
	const backend = new KeyedStateBackend();
	const attributes = backend.getMapState(new MapStateDescriptor("attributes"));
	backend.setCurrentKey("temporary-user");

	attributes.put("color", "blue");
	attributes.remove("color");

	assert.equal(attributes.isEmpty(), true);
	assert.equal(backend.snapshot().entries.size, 0);
	attributes.remove("missing");
	assert.equal(backend.snapshot().entries.size, 0);
});

test("key merge combines list state and keyed state callbacks visit stored keys", async () => {
	const backend = new KeyedStateBackend();
	const itemsDescriptor = new ListStateDescriptor("items");
	const totalDescriptor = new ValueStateDescriptor("total", 0);
	const labelsDescriptor = new MapStateDescriptor("labels");
	const items = backend.getListState(itemsDescriptor);
	const total = backend.getState(totalDescriptor);
	const labels = backend.getMapState(labelsDescriptor);
	backend.setCurrentKey("source");
	items.add("source");
	total.update(7);
	labels.put("owner", "source");
	backend.setCurrentKey("target");
	items.add("target");
	total.update(0);
	labels.put("owner", "target");

	backend.mergeKeys("target", ["target", "missing", "source"]);
	backend.setCurrentKey("target");
	assert.deepEqual(items.get(), ["target", "source"]);
	assert.equal(total.value(), 0);
	assert.equal(labels.get("owner"), "target");
	backend.setCurrentKey("source");
	assert.equal(items.get().length, 0);

	const visited = [];
	await backend.applyToKeyedState(
		new ListStateDescriptor("items"),
		(key, state) => {
			visited.push(key);
			state.add(`visited:${key}`);
		},
	);
	await backend.applyToKeyedState(totalDescriptor, (key, state) => {
		assert.equal(key, "target");
		state.update((state.value() ?? 0) + 1);
	});
	await backend.applyToKeyedState(labelsDescriptor, (key, state) => {
		state.put("visited", key);
	});
	assert.deepEqual(visited, ["target"]);
	backend.setCurrentKey("target");
	assert.deepEqual(items.get(), ["target", "source", "visited:target"]);
	assert.equal(total.value(), 1);
	assert.equal(labels.get("visited"), "target");

	const visitation = new KeyedStateBackend();
	const visitedState = visitation.getState(new ValueStateDescriptor("visited"));
	visitation.setCurrentKey("first");
	visitedState.update(true);
	visitation.setCurrentKey("second");
	visitedState.update(true);
	await visitation.applyToKeyedState(
		new ValueStateDescriptor("visited"),
		(key) => {
			if (key === "first") visitation.clearKey("second");
		},
	);

	const unsupported = new KeyedStateBackend({
		version: 1,
		entries: new Map([
			[
				keyedValueToken("key"),
				{
					key: "key",
					values: new Map([["unsupported", 1]]),
				},
			],
		]),
		descriptorKinds: new Map([["unsupported", "value"]]),
	});
	const unsupportedState = unsupported.getState(
		new ValueStateDescriptor("unsupported"),
	);
	await assert.rejects(
		unsupported.applyToKeyedState(
			{ name: "unsupported", kind: "value" },
			() => {},
		),
		/Unsupported keyed state descriptor/u,
	);
	assert.throws(() => unsupportedState.value(), /keyed callback/u);

	await assert.rejects(
		backend.applyToKeyedState(itemsDescriptor, () => {
			throw new Error("keyed callback failed");
		}),
		/keyed callback failed/u,
	);
	assert.throws(() => items.get(), /keyed callback/u);

	const malformed = new KeyedStateBackend({
		version: 1,
		entries: new Map([
			[
				keyedValueToken("target"),
				{
					key: "target",
					values: new Map([["items", ["target"]]]),
				},
			],
			[
				keyedValueToken("source"),
				{
					key: "source",
					values: new Map([["items", "invalid"]]),
				},
			],
		]),
		descriptorKinds: new Map([["items", "list"]]),
	});
	assert.throws(
		() => malformed.mergeKeys("target", ["source"]),
		/cannot be merged/u,
	);

	const newlyCreatedTarget = new KeyedStateBackend();
	const sourceItems = newlyCreatedTarget.getListState(itemsDescriptor);
	newlyCreatedTarget.setCurrentKey("source");
	sourceItems.add("moved");
	newlyCreatedTarget.mergeKeys("new-target", ["source"]);
	newlyCreatedTarget.setCurrentKey("new-target");
	assert.deepEqual(sourceItems.get(), ["moved"]);
});

test("operator broadcast state restores and resizes consistently", () => {
	const descriptor = new MapStateDescriptor("rules");
	const first = new OperatorStateBackend();
	first.getBroadcastState(descriptor).put("region", { enabled: true });
	const second = new OperatorStateBackend(first.snapshot());
	const resized = rescaleOperatorState(
		new Map([
			[0, first.snapshot()],
			[1, second.snapshot()],
		]),
		2,
		3,
	);
	assert.equal(resized.size, 3);
	for (const snapshot of resized.values()) {
		const restored = new OperatorStateBackend(snapshot);
		assert.deepEqual(restored.getBroadcastState(descriptor).get("region"), {
			enabled: true,
		});
		assert.throws(() => restored.getMapState(descriptor), /broadcast state/u);
	}

	const plain = new OperatorStateBackend();
	plain.getMapState(descriptor).put("region", { enabled: true });
	assert.throws(
		() => plain.getBroadcastState(descriptor),
		/regular map state/u,
	);
	assert.throws(
		() =>
			rescaleOperatorState(
				new Map([
					[0, first.snapshot()],
					[1, plain.snapshot()],
				]),
				2,
				3,
			),
		/inconsistent broadcast modes/u,
	);
	assert.throws(
		() => rescaleOperatorState(new Map([[undefined, plain.snapshot()]]), 1, 2),
		/map state rules cannot be redistributed/u,
	);
	const restoredPlain = new OperatorStateBackend(plain.snapshot());
	assert.throws(
		() => restoredPlain.getBroadcastState(descriptor),
		/regular map state/u,
	);

	const differingBroadcast = new OperatorStateBackend();
	differingBroadcast.getBroadcastState(descriptor).put("other", true);
	assert.throws(
		() =>
			rescaleOperatorState(
				new Map([
					[0, first.snapshot()],
					[1, differingBroadcast.snapshot()],
				]),
				2,
				3,
			),
		/differs between saved subtasks/u,
	);

	const malformedBroadcast = {
		version: 1,
		entries: new Map([
			[
				"undefined",
				{
					key: undefined,
					values: new Map([
						["rules", new Map([["invalid", { key: "valid", value: true }]])],
					]),
				},
			],
		]),
		descriptorKinds: new Map([["rules", "map"]]),
		broadcastStateNames: new Set(["rules"]),
	};
	assert.throws(
		() =>
			rescaleOperatorState(new Map([[undefined, malformedBroadcast]]), 1, 2),
		/invalid entry/u,
	);
	const malformedBroadcastValue = {
		version: 1,
		entries: new Map([
			[
				"undefined",
				{
					key: undefined,
					values: new Map([["rules", []]]),
				},
			],
		]),
		descriptorKinds: new Map([["rules", "map"]]),
		broadcastStateNames: new Set(["rules"]),
	};
	assert.throws(
		() =>
			rescaleOperatorState(
				new Map([[undefined, malformedBroadcastValue]]),
				1,
				2,
			),
		/Broadcast state rules is invalid/u,
	);

	const emptyMapSnapshot = {
		version: 1,
		entries: new Map([
			[
				"undefined",
				{
					key: undefined,
					values: new Map([["empty", new Map()]]),
				},
			],
		]),
		descriptorKinds: new Map([["empty", "map"]]),
	};
	assert.equal(
		rescaleOperatorState(new Map([[undefined, emptyMapSnapshot]]), 1, 2).size,
		2,
	);

	const malformedMetadata = {
		version: 1,
		entries: new Map(),
		descriptorKinds: new Map(),
		listStateRedistributions: [],
	};
	assert.equal(isOperatorStateSnapshot(malformedMetadata), false);
	assert.equal(
		isOperatorStateSnapshot({
			version: 1,
			entries: new Map(),
			descriptorKinds: new Map(),
			broadcastStateNames: new Set(["missing"]),
		}),
		false,
	);
	assert.equal(
		isOperatorStateSnapshot({
			version: 1,
			entries: new Map([
				[
					keyedValueToken("user"),
					{
						key: "user",
						values: new Map(),
					},
				],
			]),
			descriptorKinds: new Map(),
		}),
		false,
	);

	const valueState = new OperatorStateBackend();
	valueState.getState(new ValueStateDescriptor("scalar", 0)).update(1);
	assert.throws(
		() =>
			rescaleOperatorState(new Map([[undefined, valueState.snapshot()]]), 1, 2),
		/cannot be redistributed/u,
	);
});

test("key tokens are stable for supported values and reject unsafe keys", () => {
	assert.equal(keyedValueToken(undefined), "undefined");
	assert.equal(keyedValueToken(null), "null");
	assert.equal(keyedValueToken(true), "boolean:true");
	assert.equal(keyedValueToken("x"), 'string:"x"');
	assert.equal(keyedValueToken(4n), "bigint:4");
	assert.equal(keyedValueToken(Number.NaN), "number:NaN");
	assert.equal(keyedValueToken(Number.POSITIVE_INFINITY), "number:+Infinity");
	assert.equal(keyedValueToken(Number.NEGATIVE_INFINITY), "number:-Infinity");
	assert.equal(keyedValueToken(-0), "number:0");
	assert.equal(keyedValueToken(-0), keyedValueToken(0));
	assert.equal(keyedValueToken(new Date(0)), "date:1970-01-01T00:00:00.000Z");
	assert.equal(keyedValueToken(new Date(Number.NaN)), "date:invalid");
	assert.equal(
		keyedValueToken({ b: 2, a: 1 }),
		keyedValueToken({ a: 1, b: 2 }),
	);
	assert.equal(
		keyedValueToken(new Set([2, 1])),
		keyedValueToken(new Set([1, 2])),
	);
	assert.equal(
		keyedValueToken(
			new Map([
				["b", 2],
				["a", 1],
			]),
		),
		keyedValueToken(
			new Map([
				["a", 1],
				["b", 2],
			]),
		),
	);
	assert.equal(keyedValueToken([1, "a"]), 'array:[number:1,string:"a"]');
	assert.throws(() => keyedValueToken(Symbol("x")), /deterministic cloneable/u);
	assert.throws(() => keyedValueToken(() => 1), /deterministic cloneable/u);
	assert.throws(
		() => keyedValueToken(new Set([Symbol("x")])),
		/cloneable values/u,
	);
	const cyclic = {};
	cyclic.self = cyclic;
	assert.throws(() => keyedValueToken(cyclic), /must not contain cycles/u);
	assert.throws(
		() => keyedValueToken(/x/),
		/plain objects or supported collections/u,
	);
	assert.equal(
		keyedValueToken(Object.assign(Object.create(null), { a: 1 })),
		'object:{"a":number:1}',
	);
});

test("snapshot validation rejects mismatched tokens and invalid descriptors", () => {
	assert.equal(
		isOperatorStateSnapshot({
			version: 1,
			entries: new Map(),
			descriptorKinds: new Map(),
			broadcastStateNames: [],
		}),
		false,
	);

	const invalidEntry = {
		version: 1,
		entries: new Map([['string:"right"', { key: "wrong", values: new Map() }]]),
		descriptorKinds: new Map(),
	};
	const invalidDescriptor = {
		version: 1,
		entries: new Map(),
		descriptorKinds: new Map([[" ", "value"]]),
	};
	const uncloneableEntryKey = {
		version: 1,
		entries: new Map([["invalid", { key: Symbol("bad"), values: new Map() }]]),
		descriptorKinds: new Map(),
	};
	assert.equal(isKeyedStateSnapshot(invalidEntry), false);
	assert.equal(isKeyedStateSnapshot(invalidDescriptor), false);
	assert.equal(isKeyedStateSnapshot(uncloneableEntryKey), false);
	assert.equal(isKeyedStateSnapshot(null), false);
	assert.equal(
		isKeyedStateSnapshot({
			version: 1,
			entries: new Map([['string:"user"', { key: "user", values: [] }]]),
			descriptorKinds: new Map(),
		}),
		false,
	);
});

test("map state entriesWhere passes copies to the predicate on every backend", async () => {
	await withTempDirectory(async (directory) => {
		const spill = new FileSpillStateBackend({ directory });
		const backends = [
			new KeyedStateBackend(),
			new KeyedStateBackend(
				undefined,
				undefined,
				spill.createStateStorage({
					jobName: "entries-where",
					executionId: "entries-where-1",
					operatorId: 1,
					storeName: "keyed",
				}),
			),
		];
		const results = backends.map((backend) => {
			backend.setCurrentKey("user");
			const sessions = backend.getMapState(new MapStateDescriptor("sessions"));
			sessions.put("a", { end: 10 });
			sessions.put("b", { end: 20 });
			const matched = [
				...sessions.entriesWhere((_key, value) => {
					// A predicate that changes its argument must not change state.
					value.end += 100;
					return value.end > 115;
				}),
			];
			return { matched, stored: [...sessions.entries()] };
		});
		for (const { matched, stored } of results) {
			assert.deepEqual(matched, [["b", { end: 120 }]]);
			assert.deepEqual(stored, [
				["a", { end: 10 }],
				["b", { end: 20 }],
			]);
		}
		spill.cleanupExecution("entries-where-1");
	});
});

/**
 * Wraps spill storage to count the calls the runtime makes, by method name,
 * and the items it passes to appends. With `append: false` it leaves out the
 * optional append methods, as a custom storage might.
 */
function countingStorage(storage, { append = true } = {}) {
	const calls = new Map();
	let appendedItems = 0;
	const count =
		(name, call) =>
		(...args) => {
			calls.set(name, (calls.get(name) ?? 0) + 1);
			if (name.endsWith("append")) appendedItems += args.at(-1).length;
			return call(...args);
		};
	const methods = (target, names, prefix) =>
		Object.fromEntries(
			names
				.filter((name) => append || name !== "append")
				.map((name) => [
					name,
					count(`${prefix}${name}`, target[name].bind(target)),
				]),
		);
	return {
		storage: {
			...methods(storage, ["read", "write", "delete", "append"], ""),
			mapState: methods(
				storage.mapState,
				Object.keys(storage.mapState),
				"map.",
			),
		},
		calls,
		appendedItems: () => appendedItems,
		reset() {
			calls.clear();
			appendedItems = 0;
		},
	};
}

/**
 * Adds to list state and to lists in map state for a few keys, the same way
 * on each backend, and returns the state handles.
 */
function appendToLists(backends, reset, appendCount) {
	const handles = backends.map((backend) => ({
		backend,
		items: backend.getListState(new ListStateDescriptor("items")),
		buffers: backend.getMapState(new MapStateDescriptor("buffers")),
	}));
	for (const { backend, buffers } of handles) {
		backend.setCurrentKey("user");
		buffers.put("written", [{ at: -1 }]);
		buffers.put("scalar", 1);
	}
	reset();
	for (let index = 0; index < appendCount; index += 1) {
		for (const { backend, items, buffers } of handles) {
			backend.setCurrentKey(index % 2 === 0 ? "user" : ["other", index % 3]);
			items.add({ index });
			buffers.appendToList(index % 5, { index });
			buffers.appendToList("written", index);
		}
	}
	for (const { backend, items, buffers } of handles) {
		backend.setCurrentKey("user");
		items.addAll(["last", "batch"]);
		items.addAll([]);
		assert.throws(
			() => buffers.appendToList("scalar", 2),
			/MapState buffers list append requires array values/u,
		);
	}
	return handles;
}

/** Checks that each backend reads back and checkpoints as the first one. */
function assertSameLists(handles) {
	for (const key of ["user", ["other", 0], ["other", 2]]) {
		const [expected, ...actual] = handles.map(({ backend, items, buffers }) => {
			backend.setCurrentKey(key);
			return { items: items.get(), buffers: [...buffers.entries()] };
		});
		for (const state of actual) assert.deepEqual(state, expected);
	}
	const [expected, ...actual] = handles.map(({ backend }) =>
		backend.snapshot(),
	);
	for (const snapshot of actual) assert.deepEqual(snapshot, expected);
	return expected;
}

test("spilled list appends write only the new items and checkpoint like heap state", async () => {
	await withTempDirectory(async (directory) => {
		const spill = new FileSpillStateBackend({ directory });
		const scope = {
			jobName: "spill-appends",
			executionId: "spill-appends-1",
			operatorId: 1,
			storeName: "keyed",
		};
		const counted = countingStorage(spill.createStateStorage(scope));
		const spilled = new KeyedStateBackend(
			undefined,
			undefined,
			counted.storage,
		);
		const heap = new KeyedStateBackend();
		const appendCount = 1_000;
		const handles = appendToLists([heap, spilled], counted.reset, appendCount);
		// Each append hands storage only its new items and reads nothing back,
		// so its cost does not grow with the list.
		assert.deepEqual(
			[...counted.calls].toSorted(([left], [right]) =>
				left.localeCompare(right),
			),
			[
				["append", appendCount + 1],
				["map.append", appendCount * 2 + 1],
			],
		);
		assert.equal(counted.appendedItems(), appendCount * 3 + 3);

		// Spilled appends read back and checkpoint exactly as heap state does,
		// and restored lists keep their items ahead of later appends.
		const snapshot = assertSameLists(handles);
		const restored = new KeyedStateBackend(
			snapshot,
			undefined,
			spill.createStateStorage({ ...scope, storeName: "restored" }),
		);
		for (const backend of [heap, restored]) {
			backend.setCurrentKey("user");
			backend.getListState(new ListStateDescriptor("items")).add("after");
			backend
				.getMapState(new MapStateDescriptor("buffers"))
				.appendToList("written", "after");
		}
		assert.deepEqual(restored.snapshot(), heap.snapshot());
		spill.cleanupExecution(scope.executionId);
	});
});

test("spill storage without append support adds to lists by rewriting them", async () => {
	await withTempDirectory(async (directory) => {
		const spill = new FileSpillStateBackend({ directory });
		const counted = countingStorage(
			spill.createStateStorage({
				jobName: "spill-rewrites",
				executionId: "spill-rewrites-1",
				operatorId: 1,
				storeName: "keyed",
			}),
			{ append: false },
		);
		const handles = appendToLists(
			[
				new KeyedStateBackend(),
				new KeyedStateBackend(undefined, undefined, counted.storage),
			],
			counted.reset,
			20,
		);
		assert.equal(counted.calls.has("append"), false);
		// Each add writes the whole list, and each append reads and rewrites
		// the whole map entry.
		assert.equal(counted.calls.get("write"), 21);
		assert.equal(counted.calls.get("map.get"), 41);
		assert.equal(counted.calls.get("map.put"), 40);
		assertSameLists(handles);
		spill.cleanupExecution("spill-rewrites-1");
	});
});

test("keyed values isolate flat tuples and data fields across updates, snapshots and restore", () => {
	const backend = new KeyedStateBackend();
	const descriptor = new ValueStateDescriptor("rides");
	const state = backend.getState(descriptor);
	const key = ["東京", 9007199254740993n];
	backend.setCurrentKey(key);
	const input = {
		city: "東京",
		id: key[1],
		fare: 10,
		["__proto__"]: true,
		missing: undefined,
		zero: -0,
	};
	const stored = structuredClone(input);
	state.update(input);
	input.fare = 99;
	const output = state.value();
	assert.deepEqual(output, stored);
	assert.equal(Object.getPrototypeOf(output), Object.prototype);
	output.fare = 100;
	assert.deepEqual(state.value(), stored);
	const snapshot = backend.snapshot();
	const tuple = [0, undefined, 1n, "Mühle", null, true, NaN];
	state.update(tuple);
	tuple[0] = 99;
	const first = state.value();
	assert.deepEqual(first, [0, undefined, 1n, "Mühle", null, true, NaN]);
	first[0] = 11;
	assert.equal(state.value()[0], 0);
	const restored = new KeyedStateBackend(snapshot);
	restored.setCurrentKey(["東京", 9007199254740993n]);
	assert.deepEqual(restored.getState(descriptor).value(), stored);
});

test("keyed value copies read accessors once and retain nested and sparse clone behavior", () => {
	const backend = new KeyedStateBackend();
	const value = backend.getState(new ValueStateDescriptor("rides"));
	backend.setCurrentKey("city");
	let reads = 0;
	value.update({
		fare: 2,
		get revision() {
			return ++reads;
		},
	});
	assert.deepEqual(value.value(), { fare: 2, revision: 1 });
	assert.equal(reads, 1);
	const shared = { id: 4n };
	const sparse = Object.assign(new Array(3), {
		1: shared,
		2: shared,
		kind: "trip",
	});
	value.update(sparse);
	shared.id = 9n;
	const copy = value.value();
	assert.equal(0 in copy, false);
	assert.equal(copy.kind, "trip");
	assert.equal(copy[1], copy[2]);
	assert.equal(copy[1].id, 4n);
	assert.throws(() => value.update(new Proxy({ id: 1 }, {})), {
		name: "DataCloneError",
	});
	assert.throws(() => value.update({ id: Symbol("trip") }), {
		name: "DataCloneError",
	});
	assert.deepEqual(value.value(), copy);
});
