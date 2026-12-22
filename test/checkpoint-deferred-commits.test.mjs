import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { CheckpointCoordinator } from "../dist/stream/checkpoint-coordinator.js";
import {
	FileCheckpointStorage,
	MemoryCheckpointStorage,
} from "../dist/stream/checkpoint-storage.js";

const barrier = (checkpointId) => ({
	kind: "checkpoint",
	checkpointId,
	states: new Map(),
});
const context = () => ({
	executionId: "execution",
	jobName: "deferred",
	sinkName: "sink",
	signal: new AbortController().signal,
	restoredState: new Map(),
});

for (const storageKind of ["memory", "file"]) {
	test(`timed-out sink commits survive a crash in ${storageKind} storage`, async () => {
		const directory = await mkdtemp(join(tmpdir(), "deferred-commits-"));
		try {
			const storage =
				storageKind === "file"
					? new FileCheckpointStorage(directory)
					: new MemoryCheckpointStorage();
			const published = new Set();
			const attempts = [];
			let crash = true;
			const first = {
				id: 1,
				stateKey: "sink:first",
				async commitCheckpoint(checkpoint, value) {
					const token = `${checkpoint.checkpointId}/${value}`;
					attempts.push(token);
					published.add(token);
					return { last: checkpoint.checkpointId };
				},
			};
			const second = {
				id: 2,
				stateKey: "sink:second",
				async commitCheckpoint(checkpoint, value) {
					const token = `${checkpoint.checkpointId}/${value}`;
					if (checkpoint.checkpointId === 2n && crash) {
						crash = false;
						throw new Error("interrupted commit");
					}
					attempts.push(token);
					published.add(token);
				},
			};
			const coordinator = new CheckpointCoordinator(
				"deferred",
				"graph",
				storage,
				[first, second],
			);
			const early1 = coordinator.acknowledge(
				first,
				barrier(1n),
				"a",
				context(),
			);
			assert.equal(await coordinator.abortCheckpoint(1n), true);
			await early1;
			await coordinator.acknowledge(second, barrier(1n), "b", context());
			const early2 = coordinator.acknowledge(
				first,
				barrier(2n),
				"c",
				context(),
			);
			assert.equal(await coordinator.abortCheckpoint(2n), true);
			await early2;
			await coordinator.acknowledge(second, barrier(2n), "d", context());
			await assert.rejects(
				Promise.all([
					coordinator.acknowledge(first, barrier(3n), "e", context()),
					coordinator.acknowledge(second, barrier(3n), "f", context()),
				]),
				/interrupted commit/u,
			);
			const prepared = await storage.load("deferred");
			assert.deepEqual(
				prepared.pendingSinkCommitBatches.map(
					({ checkpointId }) => checkpointId,
				),
				[1n, 2n],
			);
			assert.deepEqual(
				[...prepared.pendingSinkCommitBatches[0].commits],
				[
					[1, "a"],
					[2, "b"],
				],
			);
			const reopened =
				storageKind === "file" ? new FileCheckpointStorage(directory) : storage;
			const recovery = new CheckpointCoordinator(
				"deferred",
				"graph",
				reopened,
				[first, second],
				prepared,
			);
			const states = await recovery.recover(
				prepared,
				[first, second],
				new Map([
					[1, context()],
					[2, context()],
				]),
			);
			assert.deepEqual(states.get("sink:first"), { last: 3n });
			assert.deepEqual([...published].sort(), [
				"1/a",
				"1/b",
				"2/c",
				"2/d",
				"3/e",
				"3/f",
			]);
			assert.equal(attempts.filter((token) => token === "1/a").length, 2);
			const completed = await reopened.load("deferred");
			assert.equal(completed.pendingSinkCommits.size, 0);
			assert.equal(completed.pendingSinkCommitBatches, undefined);
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}
