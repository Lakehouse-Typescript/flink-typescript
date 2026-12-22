import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { deserialize } from "node:v8";
import {
	FileCheckpointStorage,
	FileSpillStateBackend,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
} from "../dist/index.js";
import { PendingCheckpointState } from "../dist/stream/checkpoint-pending.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import { createSinkRegistration } from "../dist/stream/sink-runtime.js";

for (const hook of [undefined, "prepareCheckpoint", "commitCheckpoint"]) {
	test(`parallel sink ${hook ?? "without hooks"} handles streamed state`, async () => {
		const registry = new MetricRegistry();
		const entries = new Map();
		const snapshot = { entries };
		let reads = 0;
		let closes = 0;
		const pending = new PendingCheckpointState(undefined, {
			template: snapshot,
			sections: [
				{
					entries,
					async *read() {
						reads++;
						yield ["key", 42];
					},
					close() {
						closes++;
					},
				},
			],
		});
		const barrier = {
			kind: "checkpoint",
			checkpointId: 1n,
			states: new Map([["operator:1", pending]]),
		};
		let acknowledgements = 0;
		const context = {
			executionId: "parallel-streaming",
			jobName: "parallel-streaming",
			sinkName: "parallel-sink",
			signal: new AbortController().signal,
			restoredState: new Map(),
			checkpointingEnabled: true,
			metricGroup: registry.rootGroup,
			getMetricGroup: () => registry.rootGroup,
			async acknowledgeCheckpoint(received) {
				acknowledgements++;
				const state = received.states.get("operator:1");
				if (hook) {
					assert.equal(state, snapshot);
					assert.equal(entries.get("key"), 42);
					assert.equal(reads, 1);
				} else {
					assert.equal(state, pending);
					assert.ok(pending.availableStream);
					assert.equal(reads, 0);
					assert.ok(pending.takeStream());
					pending.close();
				}
			},
		};
		const registration = createSinkRegistration(
			4,
			3,
			{
				name: "parallel-sink",
				createWriter: () => ({
					async write(records) {
						for await (const _record of records) {
						}
					},
					...(hook === "prepareCheckpoint" && {
						async prepareCheckpoint(received) {
							assert.equal(received.states.get("operator:1"), snapshot);
						},
					}),
					...(hook === "commitCheckpoint" && { async commitCheckpoint() {} }),
				}),
			},
			"parallel-sink",
		);
		registration.setParallelism(2);
		await registration.initialize(context);
		await registration.open(context);
		try {
			const input = () =>
				(async function* () {
					yield barrier;
				})();
			await registration.writeParallel([input(), input()], context);
			assert.equal(acknowledgements, 1);
			assert.equal(closes, 1);
		} finally {
			await registration.close(context);
		}
	});
}

test("parallel sinks keep local spill checkpoints streamed to disk", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-parallel-sink-"));
	try {
		const checkpoints = new FileCheckpointStorage(
			join(directory, "checkpoints"),
			{
				streamSpillStates: true,
			},
		);
		const descriptor = new ValueStateDescriptor("value");
		const output = [];
		const restored = [];
		const createEnvironment = () => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(20, {
				storage: checkpoints,
			});
			env.setStateBackend(
				new FileSpillStateBackend({ directory: join(directory, "spill") }),
			);
			env
				.fromElements(1, 2, 3, 4)
				.keyBy((value) => value)
				.process(() => {
					let state;
					return {
						open(context) {
							state = context.getState(descriptor);
						},
						processElement(value, _context, out) {
							state.update(value);
							out.collect(value);
						},
					};
				})
				.sinkTo({
					stateKey: "output",
					createWriter: () => ({
						restoreState(context) {
							const previous = context.restoredState.get("output");
							if (previous) restored.push(previous.writer);
							return { writer: context.subtaskIndex };
						},
						async write(records) {
							for await (const record of records) output.push(record.value);
						},
					}),
				})
				.setParallelism(2);
			return env;
		};
		await createEnvironment().execute("parallel-stream");
		assert.deepEqual(output.sort(), [1, 2, 3, 4]);
		const manifest = deserialize(
			await readFile(
				join(directory, "checkpoints", "parallel-stream.checkpoint"),
			),
		);
		assert.equal(manifest.formatVersion, 6);
		assert.equal(manifest.manifestVersion, 5);
		const saved = await checkpoints.load("parallel-stream");
		assert.deepEqual(
			[...saved.states.get("output").writers.values()],
			[{ writer: 0 }, { writer: 1 }],
		);
		await createEnvironment().execute("parallel-stream");
		assert.deepEqual(restored, [0, 1]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
