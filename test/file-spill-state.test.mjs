import assert from "node:assert/strict";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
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
