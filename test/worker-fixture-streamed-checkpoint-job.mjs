import { existsSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import {
	FileCheckpointStorage,
	FileSpillStateBackend,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
} from "../dist/index.js";
import { deferredCheckpointEntries } from "../dist/stream/checkpoint-deferred.js";
import { KeyedStateBackend } from "../dist/stream/managed-state.js";

export function createStreamExecutionEnvironment(runtime) {
	const directory = process.env.FLINK_TYPESCRIPT_STREAM_CHECKPOINT_DIRECTORY;
	const streamedRestart =
		process.env.FLINK_TYPESCRIPT_STREAM_RESTART === "stream";
	if (streamedRestart) {
		const restore = KeyedStateBackend.restore;
		KeyedStateBackend.restore = async function (snapshot, ...args) {
			const deferred = deferredCheckpointEntries(snapshot);
			const restored = await restore.call(this, snapshot, ...args);
			if (snapshot !== undefined) {
				if (!deferred || !deferredCheckpointEntries(snapshot))
					throw new Error(
						"Keyed recovery materialized before writing to spill storage",
					);
				writeFileSync(
					join(directory, `direct-restore-${runtime.workerIndex}`),
					"restored",
				);
			}
			return restored;
		};
	}
	const env = new StreamExecutionEnvironment().enableCheckpointing(20, {
		storage: new FileCheckpointStorage(join(directory, "checkpoints"), {
			streamSpillStates: true,
		}),
	});
	if (process.env.FLINK_TYPESCRIPT_STREAM_RESTART)
		env.setRestartStrategy({ maxAttempts: 1, delayMs: 10 });
	env.setStateBackend(
		new FileSpillStateBackend({ directory: join(directory, "spill") }),
	);
	const descriptor = new ValueStateDescriptor("value");
	let source;
	if (streamedRestart) {
		let position = 0;
		source = env.fromSource(
			{
				checkpointMode: "request",
				supportsRestore: true,
				restoreState(state) {
					position = state ? Number(state.nextValue - 1n) : 0;
				},
				snapshotState() {
					return { splitFrom: 1n, nextValue: BigInt(position + 1) };
				},
				notifyCheckpointComplete() {
					writeFileSync(join(directory, "ready"), "checkpoint complete");
				},
				async *open(context) {
					while (position < 64) {
						const failed = join(directory, "failed");
						if (position === 32 && !existsSync(failed)) {
							while (!existsSync(join(directory, "ready"))) {
								context.signal.throwIfAborted();
								await new Promise((resolve) => setTimeout(resolve, 5));
							}
							writeFileSync(failed, "after checkpoint", { flag: "wx" });
							throw new Error("restart after streamed checkpoint");
						}
						yield BigInt(++position);
					}
				},
			},
			"gated",
		);
	} else source = env.fromSequence(1n, 64n).setParallelism(2);
	const records = source
		.map(async (value) => {
			await new Promise((resolve) => setTimeout(resolve, 1));
			return value;
		})
		.setParallelism(2)
		.keyBy((value) => Number(value))
		.setParallelism(2)
		.process(() => {
			let state;
			return {
				open(context) {
					state = context.getState(descriptor);
				},
				processElement(value, _context, out) {
					state.update(new Uint8Array(8192).fill(Number(value)));
					out.collect(value);
				},
			};
		})
		.setParallelism(2);
	if (process.env.FLINK_TYPESCRIPT_STREAM_RESTART === "1") {
		records
			.sinkTo({
				createWriter: () => ({
					prepareCheckpoint() {
						return undefined;
					},
					commitCheckpoint() {
						const failed = join(directory, "failed");
						if (runtime.workerIndex === 1 && !existsSync(failed)) {
							writeFileSync(failed, "after checkpoint", { flag: "wx" });
							throw new Error("restart after checkpoint");
						}
					},
					async write(input) {
						for await (const _record of input) {
						}
					},
				}),
			})
			.setParallelism(2);
		return env;
	}
	for (
		let index = 0;
		index < (process.env.FLINK_TYPESCRIPT_STREAM_FANOUT ? 2 : 1);
		index++
	) {
		records.forEach(() => {}, `sink-${index}`);
	}
	return env;
}
