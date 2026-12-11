import assert from "node:assert/strict";
import test from "node:test";
import { Worker } from "node:worker_threads";
import { fileURLToPath } from "node:url";

test("worker entry loads a job in an isolated thread and completes its run", async () => {
	const jobModule = fileURLToPath(
		new URL("./worker-entry-job.mjs", import.meta.url),
	);
	const worker = new Worker(
		new URL("../dist/stream/worker-entry.js", import.meta.url),
		{
			argv: [jobModule, "entry-job"],
		},
	);
	const messages = [];
	worker.on("message", (message) => messages.push(message));
	await new Promise((resolve, reject) => {
		worker.once("error", reject);
		worker.once("exit", (code) =>
			code === 0 ? resolve() : reject(new Error(`worker exited ${code}`)),
		);
	});
	assert.deepEqual(messages, [
		{
			kind: "submitted",
			jobName: "entry-job",
			workerIndex: 0,
			workerCount: 1,
			runtimeMatches: true,
		},
	]);
});

test("worker entry handles schedules, queued controls, RPC messages, and failures", async () => {
	const jobModule = fileURLToPath(
		new URL("./worker-entry-control-job.mjs", import.meta.url),
	);
	const entryUrl = new URL("../dist/stream/worker-entry.js", import.meta.url)
		.href;
	const bootstrap = `
    const { parentPort } = require('node:worker_threads');
    process.connected = true;
    process.send = (message, callback) => {
      parentPort.postMessage({ kind: 'ipc', message });
      callback?.();
      return true;
    };
    process.disconnect = () => { process.connected = false; parentPort.close(); };
    parentPort.on('message', (message) => process.emit('message', message));
    import(${JSON.stringify(entryUrl)}).then(() => {
      setImmediate(() => {
        process.emit('message', { type: 'exchange-ack', deliveryId: 1 });
        process.emit('message', { type: 'checkpoint-trigger', checkpointId: 1n });
        process.emit('message', { type: 'savepoint', requestId: 'queued', path: '/tmp/queued' });
        process.emit('message', { type: 'schedule', schedule: { tasks: [], workerLoads: [] } });
      });
    });
  `;
	const worker = new Worker(bootstrap, {
		eval: true,
		argv: [jobModule, "controlled-job", "0", "2", "worker-0"],
	});
	const messages = [];
	const exited = new Promise((resolve, reject) => {
		worker.once("error", reject);
		worker.once("exit", (code) =>
			code === 0 ? resolve() : reject(new Error(`worker exited ${code}`)),
		);
	});
	const finished = new Promise((resolve, reject) => {
		worker.on("message", (message) => {
			messages.push(message);
			if (message.kind === "ipc" && message.message.type === "ready") {
				worker.postMessage({
					type: "schedule",
					schedule: { tasks: [], workerLoads: [] },
				});
			}
			if (message.kind === "submitted") {
				worker.postMessage({ type: "cancel", reason: "requested stop" });
				worker.postMessage({
					type: "savepoint",
					requestId: "bad",
					path: "/bad",
				});
				worker.postMessage({
					type: "savepoint",
					requestId: "string",
					path: "/string",
				});
				worker.postMessage(null);
				worker.postMessage({ type: "unexpected-control" });
			}
			if (message.kind === "ipc" && message.message.type === "completed")
				resolve();
		});
		worker.once("error", reject);
	});
	await finished;
	await exited;
	assert.ok(
		messages.some(
			({ kind, message }) => kind === "ipc" && message.type === "plan",
		),
	);
	assert.ok(
		messages.some(
			({ kind, workerId, runtimeMatches }) =>
				kind === "submitted" && workerId === "worker-0" && runtimeMatches,
		),
	);
	assert.ok(
		messages.some(
			({ kind, message }) =>
				kind === "ipc" &&
				message.type === "savepoint-completed" &&
				message.requestId === "queued",
		),
	);
	assert.ok(
		messages.some(
			({ kind, message }) =>
				kind === "ipc" &&
				message.type === "savepoint-failed" &&
				message.error.message === "savepoint refused",
		),
	);
	assert.ok(
		messages.some(
			({ kind, message }) =>
				kind === "ipc" &&
				message.type === "savepoint-failed" &&
				message.requestId === "string" &&
				message.error.name === "Error" &&
				message.error.message === "string savepoint failure",
		),
	);
	assert.ok(
		messages.some(
			({ kind, message }) =>
				kind === "ipc" &&
				message.type === "failed" &&
				message.error.message.includes("schedule twice"),
		),
	);
	assert.ok(messages.some(({ kind }) => kind === "cancelled"));

	const invalidModule = fileURLToPath(
		new URL("./worker-entry-invalid-job.mjs", import.meta.url),
	);
	const invalidBootstrap = `
    const { parentPort } = require('node:worker_threads');
    process.connected = true;
    process.send = (message, callback) => { parentPort.postMessage(message); callback?.(); return true; };
    process.disconnect = () => { process.connected = false; parentPort.close(); };
    import(${JSON.stringify(entryUrl)});
  `;
	const invalid = new Worker(invalidBootstrap, {
		eval: true,
		argv: [invalidModule, "invalid-job"],
	});
	const invalidExited = new Promise((resolve, reject) => {
		invalid.once("error", reject);
		invalid.once("exit", (code) =>
			code === 1
				? resolve()
				: reject(new Error(`invalid worker exited ${code}`)),
		);
	});
	const failure = new Promise((resolve, reject) => {
		invalid.on("message", (message) => {
			if (message.type === "failed") resolve(message);
		});
		invalid.once("error", reject);
	});
	const invalidFailure = await failure;
	assert.match(invalidFailure.error.message, /must export/u);
	await invalidExited;
});

test("worker entry reports checkpoint failures and cancels after a parent disconnect", async () => {
	const jobModule = fileURLToPath(
		new URL("./worker-entry-control-job.mjs", import.meta.url),
	);
	const entryUrl = new URL("../dist/stream/worker-entry.js", import.meta.url)
		.href;
	const bootstrap = `
    const { parentPort } = require('node:worker_threads');
    process.connected = true;
    process.send = (message, callback) => { parentPort.postMessage({ kind: 'ipc', message }); callback?.(); return true; };
    process.disconnect = () => { process.connected = false; parentPort.close(); };
    parentPort.on('message', (message) => process.emit('message', message));
    import(${JSON.stringify(entryUrl)});
  `;
	const checkpointWorker = new Worker(bootstrap, {
		eval: true,
		argv: [jobModule, "checkpoint-handler-failure", "1", "2", "worker-1"],
	});
	const checkpointMessages = [];
	// A worker that reported a coordination failure must not also report
	// completion, even when its job ignores cancellation and finishes.
	const checkpointExit = new Promise((resolve, reject) => {
		checkpointWorker.once("error", reject);
		checkpointWorker.once("exit", (code) =>
			code === 1 ? resolve() : reject(new Error(`worker exited ${code}`)),
		);
	});
	checkpointWorker.on("message", (message) => {
		checkpointMessages.push(message);
		if (message.kind === "ipc" && message.message.type === "ready") {
			checkpointWorker.postMessage({
				type: "watermark-alignment-report",
				operation: { kind: "finish", participantId: "remote-participant" },
			});
		}
		if (message.kind === "ipc" && message.message.type === "plan") {
			checkpointWorker.postMessage({
				type: "schedule",
				schedule: { tasks: [], workerLoads: [] },
			});
		}
		if (message.kind === "submitted") {
			checkpointWorker.postMessage({
				type: "watermark-alignment-report",
				operation: { kind: "finish", participantId: "remote-participant" },
			});
		}
	});
	await checkpointExit;
	assert.ok(
		checkpointMessages.some(
			({ kind, message }) =>
				kind === "ipc" &&
				message.type === "failed" &&
				message.error.message.includes(
					"Only worker 0 coordinates watermark alignment",
				),
		),
	);
	assert.ok(checkpointMessages.some(({ kind }) => kind === "cancelled"));
	assert.equal(
		checkpointMessages.some(
			({ kind, message }) => kind === "ipc" && message.type === "completed",
		),
		false,
	);

	const disconnectBootstrap = `
    const { parentPort } = require('node:worker_threads');
    process.connected = true;
    process.send = (message, callback) => { parentPort.postMessage({ kind: 'ipc', message }); callback?.(); return true; };
    process.disconnect = () => { process.connected = false; parentPort.close(); };
    parentPort.on('message', (message) => {
      process.emit('message', message);
      if (message.type === 'schedule') process.emit('disconnect');
    });
    import(${JSON.stringify(entryUrl)});
  `;
	const disconnectedWorker = new Worker(disconnectBootstrap, {
		eval: true,
		argv: [jobModule, "disconnect-before-submit", "0", "2", "worker-0"],
	});
	const disconnectMessages = [];
	const disconnectExit = new Promise((resolve, reject) => {
		disconnectedWorker.once("error", reject);
		disconnectedWorker.once("exit", (code) =>
			code === 0 ? resolve() : reject(new Error(`worker exited ${code}`)),
		);
	});
	disconnectedWorker.on("message", (message) => {
		disconnectMessages.push(message);
		if (message.kind === "ipc" && message.message.type === "ready") {
			disconnectedWorker.postMessage({
				type: "schedule",
				schedule: { tasks: [], workerLoads: [] },
			});
		}
	});
	await disconnectExit;
	assert.ok(disconnectMessages.some(({ kind }) => kind === "cancelled"));
	assert.ok(
		disconnectMessages.some(
			({ kind, message }) => kind === "ipc" && message.type === "completed",
		),
	);

	const lateDisconnectBootstrap = `
    const { parentPort } = require('node:worker_threads');
    process.connected = true;
    process.send = (message, callback) => { parentPort.postMessage({ kind: 'ipc', message }); callback?.(); return true; };
    process.disconnect = () => { process.connected = false; parentPort.close(); };
    parentPort.on('message', (message) => {
      if (message.type === 'disconnect-now') process.emit('disconnect');
      else process.emit('message', message);
    });
    import(${JSON.stringify(entryUrl)});
  `;
	const lateDisconnect = new Worker(lateDisconnectBootstrap, {
		eval: true,
		argv: [jobModule, "disconnect-after-submit", "0", "1"],
	});
	const lateDisconnectMessages = [];
	const lateDisconnectExit = new Promise((resolve, reject) => {
		lateDisconnect.once("error", reject);
		lateDisconnect.once("exit", (code) =>
			code === 0 ? resolve() : reject(new Error(`worker exited ${code}`)),
		);
	});
	lateDisconnect.on("message", (message) => {
		lateDisconnectMessages.push(message);
		if (message.kind === "submitted") {
			lateDisconnect.postMessage({ type: "disconnect-now" });
		}
	});
	await lateDisconnectExit;
	assert.ok(lateDisconnectMessages.some(({ kind }) => kind === "cancelled"));
	assert.ok(
		lateDisconnectMessages.some(
			({ kind, message }) => kind === "ipc" && message.type === "completed",
		),
	);
});

test("worker entry rejects a parent disconnect before receiving its schedule", async () => {
	const jobModule = fileURLToPath(
		new URL("./worker-entry-control-job.mjs", import.meta.url),
	);
	const entryUrl = new URL("../dist/stream/worker-entry.js", import.meta.url)
		.href;
	const bootstrap = `
    const { parentPort } = require('node:worker_threads');
    process.connected = true;
    process.send = (message, callback) => { parentPort.postMessage(message); callback?.(); return true; };
    process.disconnect = () => { process.connected = false; parentPort.close(); };
    import(${JSON.stringify(entryUrl)}).then(() => {
      setImmediate(() => process.emit('disconnect'));
    });
  `;
	const worker = new Worker(bootstrap, {
		eval: true,
		argv: [jobModule, "disconnect-before-schedule", "0", "2", "worker-0"],
	});
	const messages = [];
	const exit = new Promise((resolve, reject) => {
		worker.once("error", reject);
		worker.once("exit", (code) =>
			code === 1 ? resolve() : reject(new Error(`worker exited ${code}`)),
		);
	});
	worker.on("message", (message) => messages.push(message));
	await exit;
	assert.ok(
		messages.some(
			(message) =>
				message.type === "failed" &&
				message.error.message === "Worker parent disconnected",
		),
	);
});

test("worker entry keeps shutdown local when failure reporting cannot use IPC", async () => {
	const entryUrl = new URL("../dist/stream/worker-entry.js", import.meta.url)
		.href;
	const bootstrap = `
    const { parentPort } = require('node:worker_threads');
    process.connected = true;
    process.send = (_message, callback) => { callback?.(new Error('IPC send failed')); return false; };
    process.disconnect = () => { process.connected = false; parentPort.close(); };
    import(${JSON.stringify(entryUrl)});
  `;
	const worker = new Worker(bootstrap, { eval: true, argv: [] });
	await new Promise((resolve, reject) => {
		worker.once("error", reject);
		worker.once("exit", (code) =>
			code === 1 ? resolve() : reject(new Error(`worker exited ${code}`)),
		);
	});
});

test("worker entry handles synchronous IPC send failures", async () => {
	const entryUrl = new URL("../dist/stream/worker-entry.js", import.meta.url)
		.href;
	for (const code of ["EPIPE", "OTHER"]) {
		const bootstrap = `
      const { parentPort } = require('node:worker_threads');
      process.connected = true;
      process.send = () => { throw Object.assign(new Error('IPC send failed'), { code: ${JSON.stringify(code)} }); };
      process.disconnect = () => { process.connected = false; parentPort.close(); };
      import(${JSON.stringify(entryUrl)});
    `;
		const worker = new Worker(bootstrap, { eval: true, argv: [] });
		await new Promise((resolve, reject) => {
			worker.once("error", reject);
			worker.once("exit", (exitCode) =>
				exitCode === 1
					? resolve()
					: reject(new Error(`worker exited ${exitCode}`)),
			);
		});
	}
});

test("worker entry rejects invalid worker indexes", async () => {
	const jobModule = fileURLToPath(
		new URL("./worker-entry-job.mjs", import.meta.url),
	);
	const worker = new Worker(
		new URL("../dist/stream/worker-entry.js", import.meta.url),
		{
			argv: [jobModule, "entry-job", "-1"],
		},
	);
	const failure = await new Promise((resolve, reject) => {
		worker.once("error", resolve);
		worker.once("exit", (code) =>
			code === 0
				? reject(new Error("worker unexpectedly accepted an invalid index"))
				: undefined,
		);
	});
	assert.match(
		failure.message,
		/Worker index must be a non-negative safe integer/u,
	);
});

test("a worker process whose parent disconnects at once exits without an unhandled IPC error", async () => {
	const { fork } = await import("node:child_process");
	const jobModule = fileURLToPath(
		new URL("./worker-entry-job.mjs", import.meta.url),
	);
	const child = fork(
		fileURLToPath(new URL("../dist/stream/worker-entry.js", import.meta.url)),
		[jobModule, "disconnect-before-ready"],
		{ stdio: ["ignore", "ignore", "pipe", "ipc"] },
	);
	let stderr = "";
	child.stderr.setEncoding("utf8");
	child.stderr.on("data", (chunk) => {
		stderr += chunk;
	});
	const exited = new Promise((resolve) => child.once("exit", resolve));
	// The worker sends "ready" while it starts; the channel is already closed.
	child.disconnect();
	const timer = setTimeout(() => child.kill("SIGKILL"), 10_000);
	await exited;
	clearTimeout(timer);
	assert.doesNotMatch(
		stderr,
		/Unhandled 'error' event|ERR_IPC_CHANNEL_CLOSED|EPIPE/u,
	);
});
