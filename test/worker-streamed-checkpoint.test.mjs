import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { deserialize } from "node:v8";
import { FileCheckpointStorage } from "../dist/index.js";
import {
	runRemoteWorkerModule,
	startRemoteWorkerGroup,
} from "../dist/stream/remote-worker.js";
import { submitWorkerGroup } from "../dist/stream/worker-process.js";

const job = new URL(
	"./worker-fixture-streamed-checkpoint-job.mjs",
	import.meta.url,
);
const workers = [
	{ id: "first", slots: 1 },
	{ id: "second", slots: 1 },
];

for (const remote of [false, true]) {
	for (const { fanout, restart } of [
		{ fanout: false, restart: false },
		{ fanout: true, restart: false },
		{ fanout: false, restart: true },
		{ fanout: false, restart: "stream" },
	]) {
		test(`${remote ? "remote" : "local"} workers stream spill checkpoints${fanout ? " with fan-out" : restart === "stream" ? " and streamed restart" : restart ? " and restart" : ""}`, {
			timeout: 120000,
		}, async () => {
			const directory = await mkdtemp(join(tmpdir(), "flink-worker-stream-"));
			const previousDirectory =
				process.env.FLINK_TYPESCRIPT_STREAM_CHECKPOINT_DIRECTORY;
			const previousFanout = process.env.FLINK_TYPESCRIPT_STREAM_FANOUT;
			const previousRestart = process.env.FLINK_TYPESCRIPT_STREAM_RESTART;
			process.env.FLINK_TYPESCRIPT_STREAM_CHECKPOINT_DIRECTORY = directory;
			if (fanout) process.env.FLINK_TYPESCRIPT_STREAM_FANOUT = "1";
			else delete process.env.FLINK_TYPESCRIPT_STREAM_FANOUT;
			if (restart)
				process.env.FLINK_TYPESCRIPT_STREAM_RESTART =
					restart === "stream" ? "stream" : "1";
			else delete process.env.FLINK_TYPESCRIPT_STREAM_RESTART;
			try {
				if (remote) {
					const group = await startRemoteWorkerGroup(workers, {
						jobName: "streamed",
						...(restart === "stream" && { maxFrameBytes: 64 * 1024 }),
					});
					const runs = workers.map(({ id }) =>
						runRemoteWorkerModule(job, {
							endpoint: group.endpoint,
							workerId: id,
						}),
					);
					try {
						await Promise.all([group.completion, ...runs]);
					} finally {
						group.close();
						await Promise.allSettled(runs);
					}
				} else await submitWorkerGroup(job, workers, "streamed").completion;
				const checkpointDirectory = join(directory, "checkpoints");
				const manifest = deserialize(
					await readFile(join(checkpointDirectory, "streamed.checkpoint")),
				);
				assert.equal(manifest.formatVersion, 6);
				assert.equal(manifest.manifestVersion, restart === true ? 3 : 5);
				if (restart)
					assert.equal(
						await readFile(join(directory, "failed"), "utf8"),
						"after checkpoint",
					);
				if (restart === "stream") {
					for (const workerIndex of [0, 1])
						assert.equal(
							await readFile(
								join(directory, `direct-restore-${workerIndex}`),
								"utf8",
							),
							"restored",
						);
				}
				const snapshot = await new FileCheckpointStorage(
					checkpointDirectory,
				).load("streamed");
				const keyed = [...snapshot.states.values()]
					.map((state) => state?.state)
					.filter((state) => state?.entries instanceof Map);
				const expected = new Set();
				for (const [key, state] of snapshot.states) {
					if (!key.startsWith("source:")) continue;
					for (let value = state.splitFrom; value < state.nextValue; value++)
						expected.add(Number(value));
				}
				const actual = new Set();
				for (const state of keyed) {
					for (const [token, entry] of state.entries) {
						assert.equal(token, `number:${entry.key}`);
						assert.ok(!actual.has(entry.key));
						actual.add(entry.key);
						const value = entry.values.get("value");
						assert.equal(value.length, 8192);
						assert.ok(value.every((byte) => byte === (entry.key & 255)));
					}
				}
				assert.ok(expected.size > 0);
				assert.deepEqual(actual, expected);
			} finally {
				if (previousDirectory === undefined)
					delete process.env.FLINK_TYPESCRIPT_STREAM_CHECKPOINT_DIRECTORY;
				else
					process.env.FLINK_TYPESCRIPT_STREAM_CHECKPOINT_DIRECTORY =
						previousDirectory;
				if (previousFanout === undefined)
					delete process.env.FLINK_TYPESCRIPT_STREAM_FANOUT;
				else process.env.FLINK_TYPESCRIPT_STREAM_FANOUT = previousFanout;
				if (previousRestart === undefined)
					delete process.env.FLINK_TYPESCRIPT_STREAM_RESTART;
				else process.env.FLINK_TYPESCRIPT_STREAM_RESTART = previousRestart;
				await rm(directory, { recursive: true, force: true });
			}
		});
	}
}
