import assert from "node:assert/strict";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import fs, { readdirSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { basename, join, sep } from "node:path";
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

// A spill file holds a value in each frame: its serialized length in 6
// bytes, then the serialized value.
function readFirstFrame(bytes) {
	return deserialize(bytes.subarray(6, 6 + bytes.readUIntLE(0, 6)));
}

function encodeFrame(value) {
	const payload = serialize(value);
	const header = Buffer.alloc(6);
	header.writeUIntLE(payload.length, 0, 6);
	return Buffer.concat([header, payload]);
}

async function withTempDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-file-state-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("spill cleanup leaves an owner file that is still being written", async () => {
	await withTempDirectory(async (directory) => {
		const starting = join(directory, "a".repeat(64));
		const abandoned = join(directory, "b".repeat(64));
		fs.mkdirSync(starting);
		fs.mkdirSync(abandoned);
		await writeFile(join(starting, ".owner"), '{"pid":');
		await writeFile(join(abandoned, ".owner"), '{"pid":2147483647}');
		const backend = new FileSpillStateBackend({ directory });
		try {
			backend.createStateStorage({
				jobName: "cleanup-race",
				executionId: "cleanup-race",
				operatorId: 1,
				storeName: "state",
			});
			assert.equal(fs.existsSync(starting), true);
			assert.equal(fs.existsSync(abandoned), false);
			await writeFile(
				join(starting, ".owner"),
				JSON.stringify({ pid: process.pid }),
			);
		} finally {
			backend.cleanupExecution("cleanup-race");
		}
	});
});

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

test("file spill state creates its owner file without following a link", {
	skip: process.platform === "win32",
}, async () => {
	await withTempDirectory(async (directory) => {
		const spill = join(directory, "spill");
		const backend = new FileSpillStateBackend({ directory: spill });
		const scope = {
			jobName: "owner-link",
			executionId: "owner-link-1",
			operatorId: 1,
			storeName: "first",
		};
		backend.createStateStorage(scope);
		const [executionDirectory] = readdirSync(spill).filter(
			(entry) => !entry.startsWith("."),
		);
		const ownerPath = join(spill, executionDirectory, ".owner");
		const outside = join(directory, "outside-owner");
		await rm(ownerPath);
		fs.symlinkSync(outside, ownerPath);

		backend.createStateStorage({ ...scope, storeName: "second" });

		assert.equal(fs.existsSync(outside), false, "the link target stays absent");
		assert.equal(fs.lstatSync(ownerPath).isSymbolicLink(), true);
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
		await writeFile(countPath, JSON.stringify({ size: -1, nextOrder: 0 }));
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
			(path) => path.endsWith(".bin") && path.includes(`.map${sep}`),
		);
		assert.ok(entryPath);
		const saved = readFirstFrame(await readFile(entryPath));
		await writeFile(
			entryPath,
			encodeFrame({ ...saved, mapKeyToken: "different-token" }),
		);
		assert.throws(
			() => map.read("user", "invalid-token"),
			/invalid key token/u,
		);
	});
});

function openSpillStorage(directory, name) {
	return new FileSpillStateBackend({ directory }).createStateStorage({
		jobName: name,
		executionId: `${name}-1`,
		operatorId: 1,
		storeName: "state",
	});
}

test("file spill appends extend stored arrays until a write replaces them", async () => {
	await withTempDirectory(async (directory) => {
		const storage = openSpillStorage(directory, "spill-appends");
		const map = storage.mapState;

		storage.append("user", "list", [1]);
		storage.append("user", "list", [2, 3]);
		assert.deepEqual(storage.read("user", "list"), [1, 2, 3]);
		storage.write("user", "list", ["replaced"]);
		storage.append("user", "list", ["more"]);
		assert.deepEqual(storage.read("user", "list"), ["replaced", "more"]);
		storage.delete("user", "list");
		assert.throws(() => storage.read("user", "list"), /ENOENT/u);
		storage.write("user", "count", 1);
		storage.append("user", "count", [2]);
		assert.throws(
			() => storage.read("user", "count"),
			/appended to a value that is not an array/u,
		);

		assert.equal(map.append("user", "buffers", "new", "new", [1]), true);
		assert.equal(map.append("user", "buffers", "new", "new", [2, 3]), true);
		map.put("user", "buffers", "written", { key: "written", value: ["a"] });
		assert.equal(
			map.append("user", "buffers", "written", "written", ["b"]),
			true,
		);
		assert.equal(
			map.append("user", "buffers", "written", "written", ["c"]),
			true,
		);
		map.put("user", "buffers", "scalar", { key: "scalar", value: 5 });
		assert.equal(map.append("user", "buffers", "scalar", "scalar", [6]), false);
		assert.equal(map.size("user", "buffers"), 3);
		assert.deepEqual(
			[...map.read("user", "buffers")],
			[
				["new", { key: "new", value: [1, 2, 3] }],
				["written", { key: "written", value: ["a", "b", "c"] }],
				["scalar", { key: "scalar", value: 5 }],
			],
		);
		map.put("user", "buffers", "new", { key: "new", value: ["reset"] });
		assert.deepEqual(map.get("user", "buffers", "new"), {
			key: "new",
			value: ["reset"],
		});
		assert.equal(map.delete("user", "buffers", "written"), true);
		assert.equal(map.size("user", "buffers"), 2);
		// Rebuilt metadata reads only the first frame of appended entries.
		assert.equal(map.append("user", "buffers", "new", "new", ["again"]), true);
		const countPath = (await filesUnder(directory)).find(
			(path) => basename(path) === "_count",
		);
		await rm(countPath);
		assert.equal(map.size("user", "buffers"), 2);
		assert.deepEqual(map.get("user", "buffers", "new").value, [
			"reset",
			"again",
		]);
	});
});

test("file spill rejects truncated state files and colliding appends", async () => {
	await withTempDirectory(async (directory) => {
		const storage = openSpillStorage(directory, "spill-truncated");
		const map = storage.mapState;
		storage.append("user", "list", [1]);
		storage.append("user", "list", [2]);
		const [listPath] = await filesUnder(directory).then((files) =>
			files.filter((path) => path.endsWith(".bin") && !path.includes(".map")),
		);
		const listBytes = await readFile(listPath);
		await writeFile(listPath, listBytes.subarray(0, listBytes.length - 1));
		assert.throws(() => storage.read("user", "list"), /truncated/u);
		await writeFile(listPath, listBytes.subarray(0, 3));
		assert.throws(() => storage.read("user", "list"), /truncated/u);

		map.append("user", "buffers", "window", "window", [1]);
		const [entryPath] = await filesUnder(directory).then((files) =>
			files.filter(
				(path) => path.endsWith(".bin") && path.includes(`.map${sep}`),
			),
		);
		const entryBytes = await readFile(entryPath);
		await writeFile(entryPath, entryBytes.subarray(0, 10));
		assert.throws(
			() => map.append("user", "buffers", "window", "window", [2]),
			/truncated/u,
		);
		await writeFile(
			entryPath,
			encodeFrame({ ...readFirstFrame(entryBytes), mapKeyToken: "other" }),
		);
		assert.throws(
			() => map.append("user", "buffers", "window", "window", [2]),
			/key token collision/u,
		);
		await writeFile(entryPath, encodeFrame({ mapKeyToken: "window" }));
		assert.throws(
			() => map.append("user", "buffers", "window", "window", [2]),
			/MapState entry is invalid/u,
		);
	});
});

test("file spill map metadata rebuild rejects duplicate entry ordering", async () => {
	await withTempDirectory(async (directory) => {
		const storage = openSpillStorage(directory, "spill-duplicate-order");
		const map = storage.mapState;
		map.write(
			"user",
			"ordered",
			new Map([
				["first", { key: "first", value: 1 }],
				["second", { key: "second", value: 2 }],
			]),
		);
		const files = await filesUnder(directory);
		const countPath = files.find((path) => basename(path) === "_count");
		const entries = files.filter(
			(path) => path.includes(`.map${sep}`) && path.endsWith(".bin"),
		);
		assert.ok(countPath);
		assert.equal(entries.length, 2);
		const first = readFirstFrame(await readFile(entries[0]));
		const second = readFirstFrame(await readFile(entries[1]));
		await writeFile(entries[1], encodeFrame({ ...second, order: first.order }));
		await rm(countPath);

		assert.throws(
			() => map.read("user", "ordered"),
			/entry order is duplicated/u,
		);
	});
});

test("file spill map updates roll back when metadata replacement fails", async () => {
	await withTempDirectory(async (directory) => {
		const storage = openSpillStorage(directory, "spill-map-rollback");
		const map = storage.mapState;
		map.put("user", "rollback", "seed", { key: "seed", value: 0 });
		assert.equal(map.delete("user", "rollback", "seed"), true);

		const originalRename = fs.renameSync;
		const failure = new Error("map metadata rename failed");
		fs.renameSync = function renameWithMetadataFailure(from, to, ...options) {
			if (basename(to) === "_count") throw failure;
			return originalRename.call(this, from, to, ...options);
		};
		syncBuiltinESMExports();
		try {
			assert.throws(
				() => map.put("user", "rollback", "new", { key: "new", value: 1 }),
				(error) => error === failure,
			);
		} finally {
			fs.renameSync = originalRename;
			syncBuiltinESMExports();
		}
		assert.equal(map.size("user", "rollback"), 0);
		assert.equal(map.get("user", "rollback", "new"), undefined);

		map.put("user", "rollback", "kept", { key: "kept", value: 2 });
		fs.renameSync = function renameWithMetadataFailure(from, to, ...options) {
			if (basename(to) === "_count") throw failure;
			return originalRename.call(this, from, to, ...options);
		};
		syncBuiltinESMExports();
		try {
			assert.throws(
				() => map.delete("user", "rollback", "kept"),
				(error) => error === failure,
			);
		} finally {
			fs.renameSync = originalRename;
			syncBuiltinESMExports();
		}
		assert.deepEqual(map.get("user", "rollback", "kept"), {
			key: "kept",
			value: 2,
		});
	});
});

test("file spill appends truncate a frame when writing it fails", async () => {
	await withTempDirectory(async (directory) => {
		const storage = openSpillStorage(directory, "spill-append-rollback");
		storage.append("user", "list", [1]);
		const originalWrite = fs.writeSync;
		const failure = new Error("spill append write failed");
		let writes = 0;
		fs.writeSync = function writePartialFrame(
			fileDescriptor,
			buffer,
			offset,
			_length,
			position,
		) {
			writes += 1;
			if (writes === 1) {
				return originalWrite.call(
					this,
					fileDescriptor,
					buffer,
					offset,
					1,
					position,
				);
			}
			throw failure;
		};
		syncBuiltinESMExports();
		try {
			assert.throws(
				() => storage.append("user", "list", [2]),
				(error) => error === failure,
			);
		} finally {
			fs.writeSync = originalWrite;
			syncBuiltinESMExports();
		}
		assert.deepEqual(storage.read("user", "list"), [1]);
	});
});

test("file spill appends read the same bytes however long the list is", async () => {
	await withTempDirectory(async (directory) => {
		const storage = openSpillStorage(directory, "spill-append-reads");
		const map = storage.mapState;
		// Count the bytes the storage reads from its files, through the
		// node:fs functions its module imports.
		const original = { readSync: fs.readSync, readFileSync: fs.readFileSync };
		let bytesRead = 0;
		fs.readSync = (...args) => {
			const count = original.readSync(...args);
			bytesRead += count;
			return count;
		};
		fs.readFileSync = (...args) => {
			const bytes = original.readFileSync(...args);
			bytesRead += bytes.length;
			return bytes;
		};
		syncBuiltinESMExports();
		const appendBatch = (first) => {
			bytesRead = 0;
			for (let index = first; index < first + 100; index += 1) {
				storage.append("user", "list", [{ index }]);
				map.append("user", "buffers", "window", "window", [{ index }]);
			}
			return bytesRead;
		};
		let early;
		let late;
		try {
			appendBatch(0);
			early = appendBatch(100);
			for (let first = 200; first < 2_000; first += 100) appendBatch(first);
			late = appendBatch(2_000);
		} finally {
			Object.assign(fs, original);
			syncBuiltinESMExports();
		}
		// List appends read nothing; map appends read only the entry's key.
		assert.ok(early > 0 && early < 100 * 200, `read ${early} bytes`);
		assert.equal(late, early);
		assert.equal(storage.read("user", "list").length, 2_100);
		assert.equal(map.get("user", "buffers", "window").value.length, 2_100);
	});
});
