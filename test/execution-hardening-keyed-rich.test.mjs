import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	ListStateDescriptor,
	MapStateDescriptor,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
} from "../dist/index.js";

class MemorySavepointStorage {
	snapshots = new Map();

	async load(path) {
		const value = this.snapshots.get(path);
		return value === undefined ? undefined : structuredClone(value);
	}

	async save(path, snapshot) {
		this.snapshots.set(path, structuredClone(snapshot));
	}
}

const count = new ValueStateDescriptor("count");

function countingMap() {
	let counter;
	return {
		open(context) {
			counter = context.getState(count);
		},
		map(value) {
			const next = (counter.value() ?? 0) + 1;
			counter.update(next);
			return `${value}:${next}`;
		},
	};
}

function sinkValues(result, index = 0) {
	return result.sinks[index]?.value.map(({ value }) => value);
}

test("keyed rich map state is scoped to the current key", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements("a", "b", "a", "b")
		.keyBy((value) => value)
		.mapRich(countingMap)
		.sinkTo(collectSink());
	const result = await environment.execute("keyed-rich-map");
	assert.deepEqual(sinkValues(result), ["a:1", "b:1", "a:2", "b:2"]);
});

test("keyed rich flat map and filter keep list and map state per key", async () => {
	const history = new ListStateDescriptor("history");
	const seen = new MapStateDescriptor("seen");
	const environment = new StreamExecutionEnvironment();
	const input = environment.fromElements(
		{ key: "a", value: 1 },
		{ key: "b", value: 1 },
		{ key: "a", value: 1 },
		{ key: "a", value: 2 },
	);
	input
		.keyBy((record) => record.key)
		.flatMapRich(() => {
			let values;
			return {
				open(context) {
					values = context.getListState(history);
				},
				flatMap(record) {
					values.add(record.value);
					return [`${record.key}=${[...values.get()].join(",")}`];
				},
			};
		})
		.sinkTo(collectSink(), "history");
	input
		.keyBy((record) => record.key)
		.filterRich(() => {
			let firstSeen;
			return {
				open(context) {
					firstSeen = context.getMapState(seen);
				},
				filter(record) {
					if (firstSeen.contains(record.value)) return false;
					firstSeen.put(record.value, true);
					return true;
				},
			};
		})
		.sinkTo(collectSink(), "distinct");
	const result = await environment.execute("keyed-rich-collections");
	assert.deepEqual(sinkValues(result, 0), ["a=1", "b=1", "a=1,1", "a=1,1,2"]);
	assert.deepEqual(
		sinkValues(result, 1).map(({ key, value }) => `${key}${value}`),
		["a1", "b1", "a2"],
	);
});

test("unkeyed rich functions keep operator state shared by the subtask", async () => {
	const unionNames = new ListStateDescriptor("union-names");
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements("a", "b", "a", "b")
		.mapRich(() => {
			const base = countingMap();
			return {
				...base,
				open(context) {
					assert.equal(typeof context.getUnionListState, "function");
					context.getUnionListState(unionNames);
					base.open(context);
				},
			};
		})
		.sinkTo(collectSink());
	const result = await environment.execute("operator-rich-map");
	assert.deepEqual(sinkValues(result), ["a:1", "b:2", "a:3", "b:4"]);
});

test("keyed rich state survives a savepoint restore that rescales the operator", async () => {
	const savepoints = new MemorySavepointStorage();
	const keys = ["k0", "k1", "k2", "k3", "k4", "k5"];
	const build = (values, parallelism, storage) => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(60_000, { storage });
		environment.setSavepointStorage(savepoints);
		environment
			.fromCollection(values)
			.uid("source")
			.keyBy((value) => value)
			.setParallelism(parallelism)
			.mapRich(countingMap)
			.uid("counter")
			.sinkTo(collectSink());
		return environment;
	};

	const firstStorage = new MemoryCheckpointStorage();
	const first = build(keys, 1, firstStorage);
	assert.deepEqual(
		sinkValues(await first.execute("keyed-rich-rescale")),
		keys.map((key) => `${key}:1`),
	);
	await first.createSavepoint("memory://keyed-rich", "keyed-rich-rescale");

	const restored = build([...keys, ...keys], 2, new MemoryCheckpointStorage());
	restored.restoreFromSavepoint("memory://keyed-rich");
	const replay = await restored.execute("keyed-rich-rescale");
	assert.deepEqual(
		sinkValues(replay).sort(),
		keys.map((key) => `${key}:2`),
	);
});

test("keyed rich functions reject operator state saved before keyed state scoping", async () => {
	const storage = new MemoryCheckpointStorage();
	const build = () => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(60_000, { storage });
		environment
			.fromElements("a")
			.keyBy((value) => value)
			.mapRich(countingMap, "Legacy Counter")
			.sinkTo(collectSink());
		return environment;
	};
	const first = build();
	await first.execute("legacy-keyed-rich");
	const saved = await storage.load("legacy-keyed-rich");
	const states = new Map(saved.states);
	const legacyOperatorState = {
		version: 1,
		entries: new Map([
			["undefined", { key: undefined, values: new Map([["count", 3]]) }],
		]),
		descriptorKinds: new Map([["count", "value"]]),
	};
	for (const key of states.keys()) {
		if (key.startsWith("operator:")) states.set(key, legacyOperatorState);
	}
	await storage.save({ ...saved, states });
	await assert.rejects(
		build().execute("legacy-keyed-rich"),
		/Operator Legacy Counter has operator state from a checkpoint taken before keyed rich functions used keyed state/u,
	);
});
