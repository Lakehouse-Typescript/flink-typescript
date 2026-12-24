import assert from "node:assert/strict";
import {
	existsSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { PendingCheckpointState } from "../dist/stream/checkpoint-pending.js";
import { submitWorkerGroup } from "../dist/stream/worker-process.js";
import { WorkerRecoveryStorage } from "../dist/stream/worker-recovery-storage.js";
import {
	runRemoteWorkerModule,
	startRemoteWorkerGroup,
} from "../dist/stream/remote-worker.js";
import { keyCount, recordsPerKey } from "./worker-fixture-restart-job.mjs";

const job = new URL("./worker-fixture-restart-job.mjs", import.meta.url);
const workers = [
	{ id: "first", slots: 1 },
	{ id: "second", slots: 1 },
];

test("recovery storage selects the newest checkpoint and saves in order", async () => {
	const older = { checkpointId: 1n };
	const newer = { checkpointId: 2n };
	const events = [];
	const storage = {
		async load() {
			return older;
		},
		async save(snapshot) {
			events.push(["storage", snapshot]);
		},
	};
	const checkpoints = {
		async storeRecoverySnapshot(snapshot) {
			events.push(["supervisor", snapshot]);
		},
	};
	const recovery = new WorkerRecoveryStorage(storage, checkpoints, newer);
	assert.equal(await recovery.load("job"), newer);
	assert.equal(
		await new WorkerRecoveryStorage(storage, checkpoints, undefined).load(
			"job",
		),
		older,
	);
	assert.equal(
		await new WorkerRecoveryStorage(storage, checkpoints, older).load("job"),
		older,
	);
	assert.equal(
		await new WorkerRecoveryStorage(
			{ ...storage, async load() {} },
			checkpoints,
			newer,
		).load("job"),
		newer,
	);
	await recovery.save(newer);
	assert.deepEqual(events, [
		["storage", newer],
		["supervisor", newer],
	]);
});

test("recovery storage propagates save failures before publishing a checkpoint", async () => {
	let published = false;
	const storage = {
		async load() {
			return undefined;
		},
		async save() {
			throw new Error("storage failed");
		},
	};
	const checkpoints = {
		async storeRecoverySnapshot() {
			published = true;
		},
	};
	await assert.rejects(
		new WorkerRecoveryStorage(storage, checkpoints, undefined).save({
			checkpointId: 1n,
		}),
		/storage failed/u,
	);
	assert.equal(published, false);
	await assert.rejects(
		new WorkerRecoveryStorage(storage, {}, undefined).save({
			checkpointId: 1n,
		}),
		/recovery storage is unavailable/u,
	);
	await assert.rejects(
		new WorkerRecoveryStorage(
			{ ...storage, async save() {} },
			{
				async storeRecoverySnapshot() {
					throw new Error("supervisor failed");
				},
			},
			undefined,
		).save({ checkpointId: 1n }),
		/supervisor failed/u,
	);
});

test("recovery storage shares a materialized snapshot with both stores", async () => {
	const entries = new Map();
	let closes = 0;
	const pending = new PendingCheckpointState(undefined, {
		template: { entries },
		sections: [
			{
				entries,
				async *read() {
					yield ["key", 42];
				},
				close() {
					closes++;
				},
			},
		],
	});
	const snapshot = {
		jobName: "job",
		graphSignature: "graph",
		checkpointId: 1n,
		states: new Map([["operator:1", pending]]),
		pendingSinkCommits: new Map(),
	};
	const saved = [];
	const recovery = new WorkerRecoveryStorage(
		{
			async save(value) {
				saved.push(value);
			},
			async load() {},
		},
		{
			async storeRecoverySnapshot(value) {
				saved.push(value);
			},
		},
		undefined,
	);
	await recovery.save(snapshot);
	assert.equal(saved[0], saved[1]);
	assert.deepEqual(saved[0].states.get("operator:1"), {
		entries: new Map([["key", 42]]),
	});
	assert.equal(closes, 1);
});

function verifyCommits(directory) {
	assert.equal(readFileSync(join(directory, "failed"), "utf8"), "after commit");
	const counts = new Map();
	for (const file of readdirSync(directory).filter((name) =>
		name.startsWith("committed-"),
	)) {
		for (const { key, count } of JSON.parse(
			readFileSync(join(directory, file), "utf8"),
		)) {
			if (!counts.has(key)) counts.set(key, []);
			counts.get(key).push(count);
		}
	}
	assert.equal(counts.size, keyCount);
	const expected = Array.from(
		{ length: recordsPerKey },
		(_, index) => index + 1,
	);
	for (const values of counts.values())
		assert.deepEqual(
			values.sort((a, b) => a - b),
			expected,
		);
}

async function withDirectory(run) {
	const directory = mkdtempSync(join(tmpdir(), "flink-group-restart-"));
	const previous = process.env.FLINK_TYPESCRIPT_RESTART_DIRECTORY;
	const previousCrash = process.env.FLINK_TYPESCRIPT_RESTART_CRASH;
	process.env.FLINK_TYPESCRIPT_RESTART_DIRECTORY = directory;
	try {
		await run(directory);
	} finally {
		if (previous === undefined)
			delete process.env.FLINK_TYPESCRIPT_RESTART_DIRECTORY;
		else process.env.FLINK_TYPESCRIPT_RESTART_DIRECTORY = previous;
		if (previousCrash === undefined)
			delete process.env.FLINK_TYPESCRIPT_RESTART_CRASH;
		else process.env.FLINK_TYPESCRIPT_RESTART_CRASH = previousCrash;
		rmSync(directory, { recursive: true, force: true });
	}
}

test("a local group restores its checkpoint after the leader process exits", {
	timeout: 30000,
}, async () => {
	await withDirectory(async (directory) => {
		process.env.FLINK_TYPESCRIPT_RESTART_CRASH = "1";
		const group = submitWorkerGroup(job, workers, "restart");
		await group.completion;
		verifyCommits(directory);
	});
});

test("remote workers rejoin the relay and restore a checkpoint after failure", {
	timeout: 30000,
}, async () => {
	await withDirectory(async (directory) => {
		delete process.env.FLINK_TYPESCRIPT_RESTART_CRASH;
		const group = await startRemoteWorkerGroup(workers);
		const runs = workers.map(({ id }) =>
			runRemoteWorkerModule(job, {
				endpoint: group.endpoint,
				workerId: id,
			}),
		);
		try {
			await Promise.all([group.completion, ...runs]);
			verifyCommits(directory);
		} finally {
			group.close();
			await Promise.allSettled(runs);
		}
	});
});

const startJob = new URL(
	"./worker-fixture-restart-start-job.mjs",
	import.meta.url,
);

test("a group replays sources from the beginning before its first checkpoint", {
	timeout: 30000,
}, async () => {
	await withDirectory(async (directory) => {
		const { workers: results } = await submitWorkerGroup(startJob, workers)
			.completion;
		assert.equal(readFileSync(join(directory, "failed"), "utf8"), "failure\n");
		const sums = results.flatMap(({ result }) =>
			result.sinks.flatMap(({ value }) => value),
		);
		assert.equal(
			sums.reduce((sum, value) => sum + value, 0),
			21,
		);
	});
});

test("a group stops after its configured restart attempts", {
	timeout: 30000,
}, async () => {
	await withDirectory(async (directory) => {
		process.env.FLINK_TYPESCRIPT_RESTART_ALWAYS = "1";
		try {
			await assert.rejects(
				submitWorkerGroup(startJob, workers).completion,
				/failure before checkpoint/u,
			);
			assert.equal(
				readFileSync(join(directory, "failed"), "utf8"),
				"failure\n".repeat(3),
			);
		} finally {
			delete process.env.FLINK_TYPESCRIPT_RESTART_ALWAYS;
		}
	});
});

test("cancelling during a restart delay stops the group", {
	timeout: 30000,
}, async () => {
	await withDirectory(async (directory) => {
		process.env.FLINK_TYPESCRIPT_RESTART_DELAY = "10000";
		try {
			const group = submitWorkerGroup(startJob, workers);
			const rejected = assert.rejects(group.completion, /stop during delay/u);
			const deadline = Date.now() + 15000;
			while (!existsSync(join(directory, "failed")) && Date.now() < deadline) {
				await new Promise((resolve) => setTimeout(resolve, 10));
			}
			assert.ok(existsSync(join(directory, "failed")));
			while (!group.attempt.coordinator.settled && Date.now() < deadline) {
				await new Promise((resolve) => setTimeout(resolve, 10));
			}
			assert.ok(
				group.attempt.coordinator.settled,
				"the failed attempt should have ended",
			);
			group.cancel(new Error("stop during delay"));
			await rejected;
			assert.equal(
				readFileSync(join(directory, "failed"), "utf8"),
				"failure\n",
			);
		} finally {
			delete process.env.FLINK_TYPESCRIPT_RESTART_DELAY;
		}
	});
});

test("a remote group accepts a replacement for a disconnected worker", {
	timeout: 30000,
}, async () => {
	await withDirectory(async (directory) => {
		writeFileSync(join(directory, "failed"), "failure\n");
		process.env.FLINK_TYPESCRIPT_RESTART_SLOW = "1";
		const group = await startRemoteWorkerGroup(workers);
		void group.completion.catch(() => {});
		const first = runRemoteWorkerModule(startJob, {
			endpoint: group.endpoint,
			workerId: "first",
		});
		const second = runRemoteWorkerModule(startJob, {
			endpoint: group.endpoint,
			workerId: "second",
		});
		void first.catch(() => {});
		const disconnected = assert.rejects(second);
		let replacement;
		try {
			const deadline = Date.now() + 10000;
			while (
				!group.coordinator.configuredRestartStrategy &&
				Date.now() < deadline
			) {
				await new Promise((resolve) => setTimeout(resolve, 10));
			}
			assert.ok(group.coordinator.configuredRestartStrategy);
			group.workerChannels.get(1).close(new Error("connection lost"));
			await disconnected;
			replacement = runRemoteWorkerModule(startJob, {
				endpoint: group.endpoint,
				workerId: "second",
			});
			const [result] = await Promise.all([
				group.completion,
				first,
				replacement,
			]);
			const sums = result.workers.flatMap(({ result: worker }) =>
				worker.sinks.flatMap(({ value }) => value),
			);
			assert.equal(
				sums.reduce((sum, value) => sum + value, 0),
				21,
			);
		} finally {
			group.close();
			await Promise.allSettled([first, second, replacement].filter(Boolean));
			delete process.env.FLINK_TYPESCRIPT_RESTART_SLOW;
		}
	});
});

test("local and remote groups retry a failure during recovery startup", {
	timeout: 120000,
}, async () => {
	for (const remote of [false, true]) {
		await withDirectory(async (directory) => {
			process.env.FLINK_TYPESCRIPT_RESTART_FAIL_START = "1";
			const previousAlways = process.env.FLINK_TYPESCRIPT_RESTART_ALWAYS;
			const previousDelay = process.env.FLINK_TYPESCRIPT_RESTART_DELAY;
			delete process.env.FLINK_TYPESCRIPT_RESTART_ALWAYS;
			delete process.env.FLINK_TYPESCRIPT_RESTART_DELAY;
			try {
				let result;
				if (remote) {
					const group = await startRemoteWorkerGroup(workers);
					const runs = workers.map(({ id }) =>
						runRemoteWorkerModule(startJob, {
							endpoint: group.endpoint,
							workerId: id,
						}),
					);
					try {
						[result] = await Promise.all([group.completion, ...runs]);
					} finally {
						group.close();
						await Promise.allSettled(runs);
					}
				} else {
					result = await submitWorkerGroup(startJob, workers).completion;
				}
				assert.equal(
					readFileSync(join(directory, "startup-failed"), "utf8"),
					"failed",
				);
				const sums = result.workers.flatMap(({ result: worker }) =>
					worker.sinks.flatMap(({ value }) => value),
				);
				assert.equal(
					sums.reduce((sum, value) => sum + value, 0),
					21,
				);
			} finally {
				delete process.env.FLINK_TYPESCRIPT_RESTART_FAIL_START;
				if (previousAlways !== undefined)
					process.env.FLINK_TYPESCRIPT_RESTART_ALWAYS = previousAlways;
				if (previousDelay !== undefined)
					process.env.FLINK_TYPESCRIPT_RESTART_DELAY = previousDelay;
			}
		});
	}
});
