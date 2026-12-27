import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	CheckpointStorageError,
	isCheckpointStorageError as fromRoot,
	FileCheckpointStorage,
	InvalidCheckpointFileError,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";
import {
	IncompleteIcebergSinkCheckpointHistoryError,
	isCheckpointStorageError,
} from "flink-typescript/errors";
import { CheckpointCoordinator } from "../dist/stream/checkpoint-coordinator.js";
import { callCheckpointStorage } from "../dist/stream/checkpoint-storage.js";

// Checkpoint storage failures reach the job with the job name, the
// operation, and the checkpoint, and keep the storage's error as the cause.

function checkpointedValues(values) {
	let position = 0;
	return {
		supportsRestore: true,
		restoreState(state) {
			position = state ?? 0;
		},
		open() {
			return (async function* () {
				while (position < values.length) {
					await new Promise((resolve) => setTimeout(resolve, 2));
					yield values[position++];
				}
			})();
		},
		snapshotState() {
			return position;
		},
	};
}

function committingSink() {
	return {
		name: "committing",
		stateKey: "committing",
		async write(records) {
			for await (const _record of records);
		},
		prepareCheckpoint(barrier) {
			return String(barrier.checkpointId);
		},
		commitCheckpoint() {},
	};
}

function assertStorageError(error, expected) {
	assert.ok(error instanceof CheckpointStorageError, String(error));
	assert.equal(error.name, "CheckpointStorageError");
	assert.equal(error.jobName, expected.jobName);
	assert.ok(isCheckpointStorageError(error));
	assert.ok(isCheckpointStorageError(error, "load", "save"));
	assert.ok(isCheckpointStorageError(error, expected.operation));
	assert.equal(
		isCheckpointStorageError(
			error,
			expected.operation === "save" ? "load" : "save",
		),
		false,
	);
	assert.equal(error.operation, expected.operation);
	assert.equal(error.checkpointId, expected.checkpointId);
	assert.equal(error.phase, expected.phase);
	assert.equal(error.cause, expected.cause);
	assert.match(error.message, expected.message);
	return true;
}

test("a failed checkpoint save names the checkpoint and its phase", async () => {
	const boom = new Error("boom");
	const inner = new MemoryCheckpointStorage();
	const storage = {
		load: (jobName) => inner.load(jobName),
		async save(snapshot) {
			if (snapshot.checkpointId === 2n) throw boom;
			await inner.save(snapshot);
		},
	};
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 5,
		storage,
	});
	env
		.fromSource(checkpointedValues([1, 2, 3, 4, 5, 6]), "values")
		.forEach(() => {});
	await assert.rejects(env.execute("failing-save"), (error) =>
		assertStorageError(error, {
			jobName: "failing-save",
			operation: "save",
			checkpointId: 2n,
			phase: "complete",
			cause: boom,
			message:
				/^Checkpoint storage could not save checkpoint 2 of job failing-save: boom$/u,
		}),
	);

	// Before sink commits, the checkpoint is saved in the prepared phase.
	const prepared = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 5,
		storage: {
			load: async () => undefined,
			async save() {
				throw "disk full";
			},
		},
	});
	prepared
		.fromSource(checkpointedValues([1, 2, 3]), "values")
		.sinkTo(committingSink());
	await assert.rejects(prepared.execute("failing-prepared-save"), (error) =>
		assertStorageError(error, {
			jobName: "failing-prepared-save",
			operation: "save",
			checkpointId: 1n,
			phase: "prepared",
			cause: "disk full",
			message:
				/checkpoint 1 before its sink commits of job failing-prepared-save: disk full$/u,
		}),
	);
});

test("a failed checkpoint load names the job and keeps damaged-file errors", async () => {
	const unreachable = new Error("storage unreachable");
	const env = new StreamExecutionEnvironment()
		.enableCheckpointing({
			intervalMs: 5,
			storage: {
				async load() {
					throw unreachable;
				},
				async save() {},
			},
		})
		.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	env.fromSource(checkpointedValues([1]), "values").forEach(() => {});
	await assert.rejects(env.execute("failing-load"), (error) =>
		assertStorageError(error, {
			jobName: "failing-load",
			operation: "load",
			checkpointId: undefined,
			phase: undefined,
			cause: unreachable,
			message:
				/^Checkpoint storage could not load the newest checkpoint of job failing-load: storage unreachable$/u,
		}),
	);

	// A damaged checkpoint file still fails with InvalidCheckpointFileError.
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-storage-error-"));
	try {
		await writeFile(join(directory, "damaged.checkpoint"), "not a checkpoint");
		const damaged = new StreamExecutionEnvironment().enableCheckpointing({
			intervalMs: 5,
			storage: new FileCheckpointStorage(directory),
		});
		damaged.fromSource(checkpointedValues([1]), "values").forEach(() => {});
		await assert.rejects(
			damaged.execute("damaged"),
			(error) => error instanceof InvalidCheckpointFileError,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("savepoint creation and restore report checkpoint storage failures", async () => {
	const unreachable = new Error("storage unreachable");
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 5,
		storage: {
			async load() {
				throw unreachable;
			},
			async save() {
				throw unreachable;
			},
		},
	});
	env.fromCollection([1]).forEach(() => {});
	await assert.rejects(
		env.createSavepoint("memory://none", "offline"),
		(error) =>
			assertStorageError(error, {
				jobName: "offline",
				operation: "load",
				checkpointId: undefined,
				phase: undefined,
				cause: unreachable,
				message: /could not load the newest checkpoint of job offline/u,
			}),
	);

	const savepoints = new Map();
	const savepointStorage = {
		async load(path) {
			return savepoints.get(path);
		},
		async save(path, snapshot) {
			savepoints.set(path, snapshot);
		},
	};
	const first = new StreamExecutionEnvironment()
		.enableCheckpointing(5)
		.setSavepointStorage(savepointStorage);
	first
		.fromSource(checkpointedValues([1, 2]), "values")
		.uid("values")
		.forEach(() => {});
	await first.execute("savepoint-source");
	const path = await first.createSavepoint(
		"memory://saved",
		"savepoint-source",
	);
	const savedId = savepoints.get(path).checkpointId;

	const restored = new StreamExecutionEnvironment()
		.enableCheckpointing({
			intervalMs: 5,
			storage: {
				load: async () => undefined,
				async save() {
					throw unreachable;
				},
			},
		})
		.setSavepointStorage(savepointStorage)
		.restoreFromSavepoint(path);
	restored
		.fromSource(checkpointedValues([1, 2]), "values")
		.uid("values")
		.forEach(() => {});
	await assert.rejects(restored.execute("restored-job"), (error) =>
		assertStorageError(error, {
			jobName: "restored-job",
			operation: "save",
			checkpointId: savedId,
			phase: "complete",
			cause: unreachable,
			message: new RegExp(`could not save checkpoint ${savedId} of job`, "u"),
		}),
	);
});

test("a failed load of carried state names the checkpoint it reads", async () => {
	const unreachable = new Error("storage unreachable");
	const inner = new MemoryCheckpointStorage();
	const storage = {
		async load() {
			throw unreachable;
		},
		save: (snapshot) => inner.save(snapshot),
	};
	const first = { id: 1, stateKey: "sink:first" };
	const second = { id: 2, stateKey: "sink:second" };
	const coordinator = new CheckpointCoordinator(
		"carried",
		"graph-v1",
		storage,
		[first, second],
	);
	const context = {
		executionId: "carried-1",
		jobName: "carried",
		sinkName: "sink",
		signal: new AbortController().signal,
		restoredState: new Map(),
	};
	const barrier = (checkpointId, states) => ({
		kind: "checkpoint",
		checkpointId,
		states,
	});
	await Promise.all([
		coordinator.acknowledge(
			first,
			barrier(1n, new Map([["operator:1", 1]])),
			undefined,
			context,
		),
		coordinator.acknowledge(
			second,
			barrier(1n, new Map([["operator:2", 2]])),
			undefined,
			context,
		),
	]);
	// operator:2 finished, so checkpoint 2 reads its value back from storage.
	coordinator.finishSink(second.id);
	await assert.rejects(
		coordinator.acknowledge(
			first,
			barrier(2n, new Map([["operator:1", 3]])),
			undefined,
			context,
		),
		(error) =>
			assertStorageError(error, {
				jobName: "carried",
				operation: "load",
				checkpointId: 1n,
				phase: undefined,
				cause: unreachable,
				message: /could not load checkpoint 1 of job carried/u,
			}),
	);
});

test("storage errors that already name the checkpoint are not wrapped again", async () => {
	const named = new CheckpointStorageError({
		jobName: "nested",
		operation: "save",
		checkpointId: 9n,
		phase: "complete",
		cause: new Error("inner"),
	});
	await assert.rejects(
		callCheckpointStorage(
			async () => {
				throw named;
			},
			{ jobName: "outer", operation: "save", checkpointId: 9n },
		),
		(error) => error === named,
	);
	assert.equal(
		await callCheckpointStorage(async () => "loaded", {
			jobName: "outer",
			operation: "load",
		}),
		"loaded",
	);
});

test("incomplete sink history carries the job and sink identities", () => {
	const error = new IncompleteIcebergSinkCheckpointHistoryError(
		"daily",
		"orders",
	);
	assert.equal(error.jobId, "daily");
	assert.equal(error.sinkId, "orders");
	assert.equal(isCheckpointStorageError(error, "load"), false);
});

test("public entry points share the checkpoint guard", () => {
	assert.equal(fromRoot, isCheckpointStorageError);
});
