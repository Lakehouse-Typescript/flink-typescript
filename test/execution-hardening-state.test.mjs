import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FileSpillStateBackend,
	ListStateDescriptor,
	MapStateDescriptor,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
} from "../dist/index.js";

const keys = Array.from({ length: 8 }, (_, index) => `k${index}`);
const firstRun = keys.map((key) => ({ key, round: 1 }));
const secondRun = keys.map((key) => ({ key, round: 2 }));

const count = new ValueStateDescriptor("count");
const rounds = new ListStateDescriptor("rounds");
const seen = new MapStateDescriptor("seen");

function describeState(key, countState, roundState, seenState) {
	return {
		key,
		count: countState.value(),
		rounds: [...roundState.get()],
		seen: [...seenState.keys()].sort(),
	};
}

async function withSpillDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-spill-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

function spillEnvironment(directory, storage) {
	return new StreamExecutionEnvironment()
		.setStateBackend(new FileSpillStateBackend({ directory }))
		.enableCheckpointing({ intervalMs: 60_000, storage });
}

function expectedSecondRun() {
	return keys.map((key) => ({
		key,
		count: 2,
		rounds: [1, 2],
		seen: ["round-1", "round-2"],
	}));
}

function byKey(left, right) {
	return left.key.localeCompare(right.key);
}

test("parallel keyed process functions restore spilled value, list, and map state for every key", async () => {
	await withSpillDirectory(async (directory) => {
		const storage = new MemoryCheckpointStorage();
		const run = async (records) => {
			const output = [];
			const environment = spillEnvironment(directory, storage);
			environment
				.fromCollection(records)
				.keyBy((record) => record.key)
				.setParallelism(2)
				.process(() => {
					let countState;
					let roundState;
					let seenState;
					return {
						open(context) {
							countState = context.getState(count);
							roundState = context.getListState(rounds);
							seenState = context.getMapState(seen);
						},
						processElement(record, context, out) {
							countState.update((countState.value() ?? 0) + 1);
							roundState.add(record.round);
							seenState.put(`round-${record.round}`, true);
							out.collect(
								describeState(context.key, countState, roundState, seenState),
							);
						},
					};
				})
				.forEach((value) => {
					output.push(value);
				});
			await environment.execute("spill-keyed-process");
			return output.sort(byKey);
		};

		assert.equal((await run(firstRun)).length, keys.length);
		assert.deepEqual(
			await run([...firstRun, ...secondRun]),
			expectedSecondRun(),
		);
	});
});

test("parallel keyed co-process functions restore spilled state for every key", async () => {
	await withSpillDirectory(async (directory) => {
		const storage = new MemoryCheckpointStorage();
		const run = async (records) => {
			const output = [];
			const environment = spillEnvironment(directory, storage);
			const first = environment.fromCollection(records);
			const second = environment.fromCollection([]);
			first
				.connect(second)
				.keyBy(
					(record) => record.key,
					(record) => record.key,
				)
				.process(() => {
					let countState;
					let roundState;
					let seenState;
					return {
						open(context) {
							countState = context.getState(count);
							roundState = context.getListState(rounds);
							seenState = context.getMapState(seen);
						},
						processElement1(record, context, out) {
							countState.update((countState.value() ?? 0) + 1);
							roundState.add(record.round);
							seenState.put(`round-${record.round}`, true);
							out.collect(
								describeState(
									context.getCurrentKey(),
									countState,
									roundState,
									seenState,
								),
							);
						},
						processElement2() {},
					};
				})
				.setParallelism(2)
				.forEach((value) => {
					output.push(value);
				});
			await environment.execute("spill-keyed-co-process");
			return output.sort(byKey);
		};

		assert.equal((await run(firstRun)).length, keys.length);
		assert.deepEqual(
			await run([...firstRun, ...secondRun]),
			expectedSecondRun(),
		);
	});
});
