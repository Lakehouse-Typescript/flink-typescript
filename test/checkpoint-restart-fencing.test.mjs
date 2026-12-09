import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FileCheckpointStorage,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";

// A restarted attempt must not load checkpoint storage while a save of the
// failed attempt is still in flight, and must not reuse its checkpoint IDs.

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * A replayable source that counts up to `total`; its state is the next
 * value. Each attempt reads with its own cursor.
 */
function countingSource(total, record) {
	let start = 0;
	let cursor = { position: 0 };
	return {
		supportsRestore: true,
		restoreState(state) {
			start = state ?? 0;
		},
		open() {
			record.attempts += 1;
			const own = { position: start };
			cursor = own;
			return (async function* () {
				while (own.position < total) {
					await sleep(2);
					yield own.position++;
				}
			})();
		},
		snapshotState() {
			return cursor.position;
		},
	};
}

/** A transactional sink whose commits are idempotent per checkpoint ID. */
function transactionalSink(record) {
	const committedIds = new Set();
	let buffer = [];
	return {
		name: "transactions",
		stateKey: "transactions",
		committed: [],
		open() {
			buffer = [];
		},
		async write(records) {
			for await (const { value } of records) buffer.push(value);
		},
		prepareCheckpoint(barrier) {
			record.barriers.push([record.attempts, barrier.checkpointId]);
			const values = buffer;
			buffer = [];
			return { id: String(barrier.checkpointId), values };
		},
		commitCheckpoint(_barrier, committable) {
			if (committedIds.has(committable.id)) return;
			committedIds.add(committable.id);
			this.committed.push(...committable.values);
		},
	};
}

/**
 * Wraps a checkpoint storage: the save of the completed `heldCheckpoint` in
 * the first attempt waits `holdMs`, long enough for that checkpoint to
 * expire and fail the attempt. Records each load and each landed save.
 */
function slowSaveStorage(inner, record, heldCheckpoint, holdMs) {
	let held = false;
	let inFlight = 0;
	return {
		loads: [],
		landed: [],
		async load(jobName) {
			const snapshot = await inner.load(jobName);
			this.loads.push({
				checkpointId: snapshot?.checkpointId,
				savesInFlight: inFlight,
			});
			return snapshot;
		},
		async save(snapshot) {
			inFlight += 1;
			try {
				if (
					!held &&
					record.attempts === 1 &&
					snapshot.checkpointId === heldCheckpoint &&
					snapshot.pendingSinkCommits.size === 0
				) {
					held = true;
					await sleep(holdMs);
				}
				await inner.save(snapshot);
				this.landed.push(snapshot.checkpointId);
			} finally {
				inFlight -= 1;
			}
		},
	};
}

function assertExactlyOnce(values, total) {
	assert.deepEqual(
		[...values].sort((left, right) => left - right),
		Array.from({ length: total }, (_, index) => index),
	);
}

function assertNonDecreasing(checkpointIds) {
	for (let index = 1; index < checkpointIds.length; index += 1) {
		assert.ok(
			checkpointIds[index] >= checkpointIds[index - 1],
			`storage went back from checkpoint ${checkpointIds[index - 1]} ` +
				`to ${checkpointIds[index]}: ${checkpointIds.join(", ")}`,
		);
	}
}

/**
 * Runs a job whose first attempt fails while its save of checkpoint 2 is
 * still in flight: the save takes `holdMs`, so the checkpoint expires after
 * `timeoutMs` and fails the attempt.
 */
async function runWithLateSave(
	inner,
	jobName,
	{ intervalMs = 20, timeoutMs, holdMs },
) {
	const total = 150;
	const record = { attempts: 0, barriers: [] };
	const storage = slowSaveStorage(inner, record, 2n, holdMs);
	const sink = transactionalSink(record);
	const env = new StreamExecutionEnvironment()
		.enableCheckpointing({
			intervalMs,
			storage,
			checkpointTimeoutMs: timeoutMs,
		})
		// A busy machine may expire later checkpoints too; each expiry costs
		// one restart, and the assertions below hold however many it takes.
		.setRestartStrategy({ maxAttempts: 10, delayMs: 0 });
	env.fromSource(countingSource(total, record), "counter").sinkTo(sink);

	await env.execute(jobName);

	assert.ok(record.attempts >= 2);
	assert.deepEqual(
		storage.loads.filter(({ savesInFlight }) => savesInFlight > 0),
		[],
		"no attempt loads storage while a checkpoint save is in flight",
	);
	// The restarted attempt resumes from the checkpoint the failed one saved.
	assert.equal(storage.loads[1].checkpointId, 2n);
	assertNonDecreasing(storage.landed);
	assertExactlyOnce(sink.committed, total);
	return storage;
}

test("a restart loads checkpoint storage only after the failed attempt's save settles", {
	timeout: 20_000,
}, async () => {
	await runWithLateSave(new MemoryCheckpointStorage(), "late-save-fencing", {
		timeoutMs: 300,
		holdMs: 1_000,
	});
});

test("checkpoint IDs keep increasing across restarts", {
	timeout: 20_000,
}, async () => {
	const total = 60;
	const record = { attempts: 0, barriers: [] };
	const sink = transactionalSink(record);
	// The first attempt fails after its source and sink took checkpoint 3,
	// before the checkpoint was stored.
	const inner = new MemoryCheckpointStorage();
	const storage = {
		load: (jobName) => inner.load(jobName),
		async save(snapshot) {
			if (record.attempts === 1 && snapshot.checkpointId === 3n) {
				throw new Error("storage rejected checkpoint 3");
			}
			await inner.save(snapshot);
		},
	};
	const env = new StreamExecutionEnvironment()
		.enableCheckpointing({ intervalMs: 10, storage })
		.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	env.fromSource(countingSource(total, record), "counter").sinkTo(sink);

	await env.execute("checkpoint-ids-across-restarts");

	assert.equal(record.attempts, 2);
	const first = record.barriers.filter(([attempt]) => attempt === 1);
	const second = record.barriers.filter(([attempt]) => attempt === 2);
	assert.deepEqual(
		first.map(([, checkpointId]) => checkpointId),
		[1n, 2n, 3n],
	);
	assert.ok(second.length > 0);
	assert.ok(
		second.every(([, checkpointId]) => checkpointId > 3n),
		`the second attempt reused a checkpoint ID: ${second.map(([, id]) => id)}`,
	);
	assertExactlyOnce(sink.committed, total);
});

test("a restart waits for a slow FileCheckpointStorage save of the failed attempt", {
	timeout: 30_000,
}, async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-late-save-"));
	try {
		const storage = await runWithLateSave(
			new FileCheckpointStorage(directory),
			"late-file-save-fencing",
			// File saves sync to disk, which a busy machine slows down.
			{ intervalMs: 50, timeoutMs: 2_000, holdMs: 4_000 },
		);
		const stored = await new FileCheckpointStorage(directory).load(
			"late-file-save-fencing",
		);
		assert.equal(stored?.checkpointId, storage.landed.at(-1));
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("cancelling a job stops waiting for a hung checkpoint save", {
	timeout: 20_000,
}, async () => {
	const record = { attempts: 0, barriers: [] };
	let saveStarted;
	const started = new Promise((resolve) => {
		saveStarted = resolve;
	});
	const storage = {
		async load() {
			return undefined;
		},
		save() {
			saveStarted();
			return new Promise(() => {});
		},
	};
	const stop = new AbortController();
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 10,
		storage,
		checkpointTimeoutMs: 50,
	});
	env
		.fromSource(countingSource(1_000, record), "counter")
		.sinkTo(transactionalSink(record));
	const outcome = env.execute("hung-save", { signal: stop.signal }).then(
		() => "finished",
		(error) => error,
	);
	await started;
	// The checkpoint expires and fails the job, which then waits for the
	// save; cancelling ends that wait.
	assert.equal(
		await Promise.race([outcome, sleep(300).then(() => "waiting")]),
		"waiting",
	);
	stop.abort(new Error("cancelled while a save hangs"));
	const error = await outcome;
	assert.ok(error instanceof Error);
	assert.match(error.message, /Checkpoint 1 expired/u);
});
