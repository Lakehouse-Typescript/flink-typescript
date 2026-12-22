import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { EventEmitter } from "node:events";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
	RunningWorkerGroup,
	RunningWorkerJob,
	submitJobModule,
	submitWorkerGroup,
} from "../dist/stream/worker-process.js";

const sinkFailureJob = new URL(
	"./worker-fixture-sink-failure-job.mjs",
	import.meta.url,
);

/** Run `start` while recording every worker process it forks. */
function recordForks(start) {
	const children = [];
	const originalFork = childProcess.fork;
	childProcess.fork = (...args) => {
		const child = originalFork(...args);
		children.push(child);
		return child;
	};
	syncBuiltinESMExports();
	try {
		return { handle: start(), children };
	} finally {
		childProcess.fork = originalFork;
		syncBuiltinESMExports();
	}
}

function hasExited(child) {
	return child.exitCode !== null || child.signalCode !== null;
}

function waitForExit(child, timeoutMs = 4_000) {
	if (hasExited(child)) return Promise.resolve();
	return new Promise((resolve, reject) => {
		const timer = setTimeout(() => {
			child.kill("SIGKILL");
			reject(new Error(`worker process ${child.pid} is still running`));
		}, timeoutMs);
		child.once("exit", () => {
			clearTimeout(timer);
			resolve();
		});
	});
}

test("a sink failure during a cross-worker exchange fails the group with the sink's error", async () => {
	const { handle: group, children } = recordForks(() =>
		submitWorkerGroup(
			sinkFailureJob,
			[
				{ id: "worker-a", slots: 2 },
				{ id: "worker-b", slots: 2 },
			],
			"sink-failure-in-flight",
		),
	);
	assert.equal(children.length, 2);
	await assert.rejects(group.completion, (error) => {
		assert.equal(error.message, "sink write failed on worker 1");
		return true;
	});
	await Promise.all(children.map((child) => waitForExit(child)));
	assert.ok(children.every(hasExited), "no worker process may remain");
	assert.deepEqual(
		children.map((child) => child.signalCode),
		[null, null],
		"workers stop on their own after the failure",
	);
});

const hungJob = new URL("./worker-fixture-hung-job.mjs", import.meta.url);
const fastEscalation = { cancelTimeoutMs: 200, killTimeoutMs: 200 };

/**
 * Start hung workers and wait until every sink hangs, so cancellation reaches
 * a running job instead of one that is still starting.
 */
async function startHung(start, workerCount) {
	const directory = mkdtempSync(join(tmpdir(), "flink-hung-"));
	const marker = join(directory, "hung");
	process.env.FLINK_TYPESCRIPT_HUNG_MARKER = marker;
	let started;
	try {
		started = recordForks(start);
	} finally {
		delete process.env.FLINK_TYPESCRIPT_HUNG_MARKER;
	}
	// Worker startup can take longer when the machine is running other suites.
	const deadline = Date.now() + 30_000;
	void started.handle.completion.catch(() => {});
	try {
		while (hungWorkers(marker) < workerCount) {
			if (started.children.some(hasExited)) {
				throw new Error("a worker exited before its sink started");
			}
			if (Date.now() > deadline) {
				throw new Error("hung workers did not start");
			}
			await new Promise((resolve) => setTimeout(resolve, 10));
		}
	} catch (error) {
		for (const child of started.children) child.kill("SIGKILL");
		throw error;
	} finally {
		rmSync(directory, { recursive: true, force: true });
	}
	return started;
}

function hungWorkers(marker) {
	try {
		return readFileSync(marker, "utf8").split("\n").filter(Boolean).length;
	} catch {
		return 0;
	}
}

test("local groups detect a worker that stops sending heartbeats", {
	skip: process.platform === "win32",
}, async () => {
	const { handle: group, children } = await startHung(
		() =>
			submitWorkerGroup(
				hungJob,
				[{ id: "hung", slots: 1 }],
				"heartbeat-group",
				{
					...fastEscalation,
					heartbeatIntervalMs: 100,
					heartbeatTimeoutMs: 1_500,
				},
			),
		1,
	);
	try {
		assert.equal(children[0].kill("SIGSTOP"), true);
		await assert.rejects(group.completion, /no heartbeat or messages/u);
	} finally {
		group.close();
		await Promise.all(children.map((child) => waitForExit(child)));
	}
});

test("awaiting cancellation waits for local worker exit", async () => {
	for (const groupMode of [false, true]) {
		const { handle, children } = await startHung(
			() =>
				groupMode
					? submitWorkerGroup(
							hungJob,
							[{ id: "hung", slots: 1 }],
							"cancel-group",
							fastEscalation,
						)
					: submitJobModule(hungJob, "cancel-job", fastEscalation),
			1,
		);
		await handle.cancel(new Error("stop"));
		assert.ok(children.every(hasExited));
		await assert.rejects(handle.completion, /stop/u);
	}
});

test("a busy worker exits after its parent is killed", {
	skip: process.platform === "win32",
}, async () => {
	const directory = mkdtempSync(join(tmpdir(), "flink-busy-"));
	const marker = join(directory, "ready");
	const parent = childProcess.spawn(
		process.execPath,
		[
			fileURLToPath(
				new URL("./worker-fixture-busy-parent.mjs", import.meta.url),
			),
		],
		{
			env: { ...process.env, FLINK_TYPESCRIPT_BUSY_MARKER: marker },
			stdio: ["ignore", "pipe", "inherit"],
		},
	);
	let pid;
	try {
		pid = await new Promise((resolve, reject) => {
			parent.stdout.once("data", (data) =>
				resolve(Number(data.toString().trim())),
			);
			parent.once("error", reject);
			parent.once("exit", () =>
				reject(new Error("Parent exited before reporting its worker")),
			);
		});
		const deadline = Date.now() + 10_000;
		while (Date.now() < deadline) {
			try {
				readFileSync(marker);
				break;
			} catch {}
			await new Promise((resolve) => setTimeout(resolve, 20));
		}
		assert.doesNotThrow(() => readFileSync(marker));
		parent.kill("SIGKILL");
		await new Promise((resolve) => parent.once("exit", resolve));
		const stoppedBy = Date.now() + 5_000;
		while (workerRunning(pid) && Date.now() < stoppedBy)
			await new Promise((resolve) => setTimeout(resolve, 20));
		assert.equal(workerRunning(pid), false);
	} finally {
		parent.kill("SIGKILL");
		if (pid && workerRunning(pid)) process.kill(pid, "SIGKILL");
		rmSync(directory, { recursive: true, force: true });
	}
});

function workerRunning(pid) {
	if (!isAlive(pid)) return false;
	if (process.platform === "linux") {
		try {
			const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
			return stat[stat.lastIndexOf(")") + 2] !== "Z";
		} catch {
			return false;
		}
	}
	return true;
}

test("cancelling a hung worker group escalates to SIGTERM and settles", async () => {
	const { handle: group, children } = await startHung(
		() =>
			submitWorkerGroup(
				hungJob,
				[{ id: "hung", slots: 1 }],
				"hung-group",
				fastEscalation,
			),
		1,
	);
	group.cancel(new Error("user cancel"));
	const started = Date.now();
	await assert.rejects(
		group.completion,
		/user cancel \(worker group did not stop within 200 ms of cancellation\)/u,
	);
	assert.ok(Date.now() - started < 2_000);
	await Promise.all(children.map((child) => waitForExit(child)));
	assert.equal(children[0].signalCode, "SIGTERM");
});

test("a worker that ignores SIGTERM is killed after the kill timeout", async () => {
	const { handle: group, children } = await startHung(
		() =>
			submitWorkerGroup(
				hungJob,
				[{ id: "stubborn", slots: 1 }],
				"stubborn-group",
				fastEscalation,
			),
		1,
	);
	group.cancel("stop now");
	await assert.rejects(group.completion, /stop now/u);
	await Promise.all(children.map((child) => waitForExit(child)));
	// Windows has no SIGTERM handler to ignore: the first signal ends the
	// process, so escalation never needs SIGKILL there.
	assert.equal(
		children[0].signalCode,
		process.platform === "win32" ? "SIGTERM" : "SIGKILL",
	);
});

test("cancelling a hung single-process job terminates it with a clear error", async () => {
	const abort = new AbortController();
	const { handle: job, children } = await startHung(
		() =>
			submitJobModule(hungJob, "hung-job", {
				...fastEscalation,
				signal: abort.signal,
			}),
		1,
	);
	abort.abort(new Error("operator stop"));
	await assert.rejects(
		job.completion,
		/Worker did not stop within 200 ms after "operator stop" and was terminated \(signal SIGTERM\)/u,
	);
	await waitForExit(children[0]);
});

test("closing a worker group or job kills its processes immediately", async () => {
	const { handle: group, children } = recordForks(() =>
		submitWorkerGroup(
			hungJob,
			[
				{ id: "close-a", slots: 1 },
				{ id: "close-b", slots: 1 },
			],
			"closed-group",
		),
	);
	group.close(new Error("hard stop"));
	await assert.rejects(group.completion, /hard stop/u);
	await Promise.all(children.map((child) => waitForExit(child, 1_000)));
	assert.deepEqual(
		children.map((child) => child.signalCode),
		["SIGKILL", "SIGKILL"],
	);

	const { handle: job, children: jobChildren } = recordForks(() =>
		submitJobModule(hungJob, "closed-job"),
	);
	job.close();
	await assert.rejects(job.completion, /Worker job closed/u);
	await waitForExit(jobChildren[0], 1_000);
	group.close();
	job.close();
});

test("worker processes do not outlive their parent", async () => {
	for (const mode of ["exit", "kill"]) {
		const parent = childProcess.spawn(
			process.execPath,
			[
				fileURLToPath(new URL("./worker-fixture-parent.mjs", import.meta.url)),
				mode,
			],
			{ stdio: ["ignore", "pipe", "inherit"] },
		);
		const pids = await new Promise((resolve, reject) => {
			let output = "";
			const timer = setTimeout(() => {
				parent.kill("SIGKILL");
				reject(new Error("the parent did not report its workers"));
			}, 4_000);
			parent.stdout.on("data", (chunk) => {
				output += chunk;
				if (!output.includes("\n")) return;
				clearTimeout(timer);
				resolve(JSON.parse(output));
			});
		});
		assert.equal(pids.length, 2);
		if (mode === "kill") parent.kill("SIGKILL");
		const deadline = Date.now() + 4_000;
		while (pids.some(isAlive) && Date.now() < deadline) {
			await new Promise((resolve) => setTimeout(resolve, 20));
		}
		const survivors = pids.filter(isAlive);
		for (const pid of survivors) process.kill(pid, "SIGKILL");
		assert.deepEqual(survivors, [], `${mode}: workers outlived the parent`);
	}
});

function isAlive(pid) {
	try {
		process.kill(pid, 0);
		return true;
	} catch {
		return false;
	}
}

class ExitingChild extends EventEmitter {
	connected = true;
	exitCode = null;
	signalCode = null;
	sent = [];

	send(message, callback) {
		this.sent.push(message);
		callback?.();
	}

	disconnect() {
		this.connected = false;
	}

	kill() {}
}

test("a failure delivered between a child's exit and close wins over the exit", async () => {
	const workers = [
		{ id: "late-0", slots: 1 },
		{ id: "late-1", slots: 1 },
	];
	const children = [new ExitingChild(), new ExitingChild()];
	const group = new RunningWorkerGroup(children, workers);
	// 'exit' can fire before the last IPC messages are read; 'close' cannot.
	children[1].exitCode = 1;
	children[1].emit("exit", 1, null);
	children[1].emit("message", {
		type: "failed",
		error: { name: "Error", message: "sink write failed on worker 1" },
	});
	children[1].emit("close", 1, null);
	await assert.rejects(
		group.completion,
		/^Error: sink write failed on worker 1$/u,
	);
	group.close();

	const child = new ExitingChild();
	const job = new RunningWorkerJob(child);
	child.exitCode = 1;
	child.emit("exit", 1, null);
	child.emit("message", {
		type: "failed",
		error: { name: "Error", message: "job failed late" },
	});
	child.emit("close", 1, null);
	await assert.rejects(job.completion, /^Error: job failed late$/u);
	job.close();
});
