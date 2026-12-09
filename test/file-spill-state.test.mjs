import assert from "node:assert/strict";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { deserialize, serialize } from "node:v8";
import test from "node:test";
import {
	FileSpillStateBackend,
	MemoryCheckpointStorage,
	collectSink,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
	WatermarkStrategy,
} from "../dist/index.js";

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

function filesUnderSync(directory) {
	const files = [];
	let entries;
	try {
		entries = readdirSync(directory, { withFileTypes: true });
	} catch (error) {
		if (error.code === "ENOENT") return files;
		throw error;
	}
	for (const entry of entries) {
		const path = join(directory, entry.name);
		if (entry.isDirectory()) files.push(...filesUnderSync(path));
		else files.push(path);
	}
	return files;
}

async function withTempDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-file-state-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("environment spills keyed and operator state while checkpointing stays authoritative", async () => {
	await withTempDirectory(async (directory) => {
		const env = new StreamExecutionEnvironment();
		env.setStateBackend(new FileSpillStateBackend({ directory }));
		const checkpoints = new MemoryCheckpointStorage();
		env.enableCheckpointing(1, { storage: checkpoints });
		const input = env.fromElements(
			{ key: "a", value: 2 },
			{ key: "a", value: 3 },
		);
		const keyedTotal = new ValueStateDescriptor("file-keyed-total", 0);
		const operatorTotal = new ValueStateDescriptor("file-operator-total", 0);
		const keyedValues = [];
		const operatorValues = [];

		input
			.keyBy((record) => record.key)
			.process(() => {
				let total;
				return {
					open(context) {
						total = context.getState(keyedTotal);
					},
					processElement(record, _context, output) {
						total.update((total.value() ?? 0) + record.value);
						output.collect(total.value());
					},
				};
			})
			.forEach(async (value) => {
				keyedValues.push(value);
				assert.ok((await filesUnder(directory)).length > 0);
			});

		input
			.process(() => {
				let total;
				return {
					open(context) {
						total = context.getState(operatorTotal);
					},
					processElement(record, _context, output) {
						total.update((total.value() ?? 0) + record.value);
						output.collect(total.value());
					},
				};
			})
			.forEach(async (value) => {
				operatorValues.push(value);
				assert.ok((await filesUnder(directory)).length > 0);
			});

		await env.execute("state-spill-checkpoint");
		assert.deepEqual(keyedValues, [2, 5]);
		assert.deepEqual(operatorValues, [2, 5]);
		assert.deepEqual(await filesUnder(directory), []);

		const snapshot = await checkpoints.load("state-spill-checkpoint");
		assert.ok(snapshot);
		const savedValues = [...snapshot.states.values()].flatMap((state) => {
			const backendState =
				state?.state?.entries instanceof Map
					? state.state
					: state?.entries instanceof Map
						? state
						: undefined;
			return backendState
				? [...backendState.entries.values()].flatMap((entry) => [
						...entry.values.values(),
					])
				: [];
		});
		assert.ok(savedValues.includes(5));
	});
});

test("process-window managed state uses the configured spill backend", async () => {
	await withTempDirectory(async (directory) => {
		const env = new StreamExecutionEnvironment();
		env.setStateBackend(new FileSpillStateBackend({ directory }));
		const windowCount = new ValueStateDescriptor("file-window-count", 0);
		let spillFilesDuringWindow = 0;
		env
			.fromElements({ key: "a", value: 1, timestamp: 10 })
			.assignTimestampsAndWatermarks(
				(record) => record.timestamp,
				WatermarkStrategy.forMonotonousTimestamps(),
			)
			.keyBy((record) => record.key)
			.windowTumbling(100)
			.process(() => ({
				process(_key, context, records, output) {
					const state = context.windowState().getState(windowCount);
					state.update((state.value() ?? 0) + [...records].length);
					spillFilesDuringWindow = filesUnderSync(directory).length;
					output.collect(state.value());
				},
			}))
			.sinkTo(collectSink());

		const result = await env.execute("window-state-spill");
		assert.ok(spillFilesDuringWindow > 0);
		assert.deepEqual(
			result.sinks[0].value.map((record) => record.value),
			[1],
		);
		assert.deepEqual(await filesUnder(directory), []);
	});
});

test("file spill value and map storage preserve entries and metadata", async () => {
	await withTempDirectory(async (directory) => {
		const backend = new FileSpillStateBackend({ directory });
		const storage = backend.createStateStorage({
			jobName: "direct-spill",
			executionId: "direct-spill-1",
			operatorId: 1,
			storeName: "state",
		});
		const map = storage.mapState;
		assert.ok(map);

		storage.write("user", "count", 4);
		assert.equal(storage.read("user", "count"), 4);
		storage.delete("user", "count");
		assert.throws(() => storage.read("user", "count"), /ENOENT/u);

		assert.equal(map.size("user", "labels"), 0);
		assert.deepEqual([...map.read("user", "labels")], []);
		map.put("user", "labels", "first", { key: "first", value: "A" });
		map.put("user", "labels", "second", { key: "second", value: "B" });
		assert.equal(map.size("user", "labels"), 2);
		assert.equal(map.has("user", "labels", "second"), true);
		assert.deepEqual(map.get("user", "labels", "first"), {
			key: "first",
			value: "A",
		});
		map.put("user", "labels", "first", { key: "first", value: "updated" });
		assert.equal(map.size("user", "labels"), 2);
		assert.deepEqual(
			[...map.read("user", "labels")],
			[
				["first", { key: "first", value: "updated" }],
				["second", { key: "second", value: "B" }],
			],
		);
		assert.equal(map.delete("user", "labels", "missing"), false);
		assert.equal(map.delete("user", "labels", "first"), true);
		assert.equal(map.size("user", "labels"), 1);
		map.write(
			"user",
			"labels",
			new Map([["only", { key: "only", value: "C" }]]),
		);
		assert.deepEqual(
			[...map.read("user", "labels")],
			[["only", { key: "only", value: "C" }]],
		);
		map.write("user", "labels", new Map());
		assert.equal(map.size("user", "labels"), 0);
	});
});

test("file spill map metadata is rebuilt and malformed entries are rejected", async () => {
	await withTempDirectory(async (directory) => {
		const backend = new FileSpillStateBackend({ directory });
		const storage = backend.createStateStorage({
			jobName: "spill-map-recovery",
			executionId: "spill-map-recovery-1",
			operatorId: 1,
			storeName: "state",
		});
		const map = storage.mapState;
		assert.ok(map);
		map.write(
			"user",
			"recoverable",
			new Map([
				["first", { key: "first", value: 1 }],
				["second", { key: "second", value: 2 }],
			]),
		);
		const files = await filesUnder(directory);
		const countPath = files.find((path) => basename(path) === "_count");
		assert.ok(countPath);
		await rm(countPath);
		assert.equal(map.size("user", "recoverable"), 2);
		assert.deepEqual(
			[...map.read("user", "recoverable").keys()],
			["first", "second"],
		);

		await writeFile(countPath, "{");
		assert.throws(
			() => map.size("user", "recoverable"),
			/File spill MapState metadata is invalid/u,
		);

		map.write(
			"user",
			"invalid-token",
			new Map([["wanted", { key: "wanted", value: 3 }]]),
		);
		const entryPath = (await filesUnder(directory)).find(
			(path) => path.endsWith(".bin") && path.includes(".map/"),
		);
		assert.ok(entryPath);
		const saved = deserialize(await readFile(entryPath));
		await writeFile(
			entryPath,
			serialize({ ...saved, mapKeyToken: "different-token" }),
		);
		assert.throws(
			() => map.read("user", "invalid-token"),
			/invalid key token/u,
		);
	});
});
