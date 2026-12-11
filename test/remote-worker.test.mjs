import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { Server, Socket, connect, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
	runRemoteWorkerModule,
	RunningRemoteWorkerGroup,
	startRemoteWorkerGroup,
} from "../dist/stream/remote-worker.js";
import { WorkerSocketChannel } from "../dist/stream/worker-network.js";
import { WorkerGroupCoordinator } from "../dist/stream/worker-group-coordinator.js";

const workers = [{ id: "remote-0", slots: 1 }];
const modulePath = fileURLToPath(
	new URL("./worker-entry-control-job.mjs", import.meta.url),
);
const sourceRequestModulePath = fileURLToPath(
	new URL("./worker-entry-source-request-job.mjs", import.meta.url),
);
const checkpointReportModulePath = fileURLToPath(
	new URL("./worker-entry-checkpoint-report-job.mjs", import.meta.url),
);
const cancellableModulePath = fileURLToPath(
	new URL("./worker-entry-cancellable-job.mjs", import.meta.url),
);

async function connectedGroup(options = {}) {
	const group = await startRemoteWorkerGroup(workers, {
		token: "shared-secret",
		...options,
	});
	return group;
}

async function waitForConnected(group) {
	const until = Date.now() + 2000;
	while (group.workerChannels.size === 0 && Date.now() < until) {
		await new Promise((resolve) => setTimeout(resolve, 1));
	}
	assert.equal(group.workerChannels.size, 1, "remote worker should register");
}

/** Reply to a registration as a relay: JSON first, then structured frames. */
function assign(channel, assignment) {
	const sent = channel.send(assignment);
	channel.markAuthenticated();
	return sent;
}

function waitForMessage(channel, type) {
	return new Promise((resolve) => {
		const remove = channel.onMessage((message) => {
			if (message.type === type) {
				remove();
				resolve(message);
			}
		});
	});
}

test("remote worker groups validate topology, endpoints, and connection options", async () => {
	await assert.rejects(
		startRemoteWorkerGroup([], {}),
		/At least one remote worker/u,
	);
	await assert.rejects(startRemoteWorkerGroup([null]), /Worker IDs/u);
	await assert.rejects(
		startRemoteWorkerGroup([{ id: " ", slots: 1 }]),
		/Worker IDs/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup([
			{ id: "dup", slots: 1 },
			{ id: "dup", slots: 1 },
		]),
		/duplicated/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup([{ id: "bad", slots: 0 }]),
		/positive safe integer/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup(workers, { jobName: " " }),
		/Job name/u,
	);
	await assert.rejects(startRemoteWorkerGroup(workers, { host: " " }), /host/u);
	await assert.rejects(
		startRemoteWorkerGroup(workers, { advertiseHost: " " }),
		/advertised host/u,
	);
	await assert.rejects(startRemoteWorkerGroup(workers, { port: -1 }), /port/u);
	await assert.rejects(
		startRemoteWorkerGroup(workers, { port: 65536 }),
		/port/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup(workers, { host: "192.0.2.1" }),
		/TLS/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup(workers, { host: "0.0.0.0", tls: {} }),
		/advertiseHost/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup(workers, { token: " " }),
		/token/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup(workers, { token: "x".repeat(513) }),
		/token/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup(workers, { maxFrameBytes: 0 }),
		/frame size/u,
	);
	const aborted = new AbortController();
	aborted.abort(new Error("remote start aborted"));
	await assert.rejects(
		startRemoteWorkerGroup(workers, { signal: aborted.signal }),
		/remote start aborted/u,
	);

	const endpoint = {
		host: "127.0.0.1",
		port: 1,
		token: "token",
		tls: false,
		maxFrameBytes: 10,
	};
	await assert.rejects(
		runRemoteWorkerModule(modulePath, { endpoint, workerId: " " }),
		/Worker ID/u,
	);
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint: { ...endpoint, port: 0 },
			workerId: "w",
		}),
		/endpoint/u,
	);
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint: { ...endpoint, tls: "no" },
			workerId: "w",
		}),
		/endpoint/u,
	);
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint,
			workerId: "w",
			signal: aborted.signal,
		}),
		/remote start aborted/u,
	);
	const connectAbort = new Error("remote connection aborted");
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint,
			workerId: "w",
			signal: {
				aborted: true,
				reason: connectAbort,
				throwIfAborted() {},
				addEventListener() {},
				removeEventListener() {},
			},
		}),
		(error) => error === connectAbort,
	);
});

test("remote workers register, receive savepoints, schedule, and complete over TCP", async () => {
	const group = await connectedGroup({ jobName: "remote-job" });
	const workerRun = runRemoteWorkerModule(
		new URL("./worker-entry-control-job.mjs", import.meta.url).href,
		{
			endpoint: group.endpoint,
			workerId: "remote-0",
		},
	);
	await waitForConnected(group);
	await assert.rejects(group.triggerSavepoint("/bad"), /savepoint refused/u);
	const savepoint = group.triggerSavepoint("/tmp/remote-savepoint");
	assert.equal(await savepoint, "/tmp/remote-savepoint");
	const result = await workerRun;
	assert.equal(result.jobName, "remote-job");
	const completion = await group.completion;
	assert.equal(completion.workers[0].workerId, "remote-0");
	assert.equal(completion.workers[0].result.jobName, "remote-job");
});

/**
 * A throwaway self-signed certificate for 127.0.0.1 and localhost, made with
 * the openssl command, or undefined when openssl is not installed.
 */
function selfSignedCertificate(commonName = "localhost") {
	const directory = mkdtempSync(join(tmpdir(), "flink-tls-"));
	try {
		execFileSync(
			"openssl",
			[
				"req",
				"-x509",
				"-newkey",
				"ec",
				"-pkeyopt",
				"ec_paramgen_curve:prime256v1",
				"-nodes",
				"-keyout",
				join(directory, "key.pem"),
				"-out",
				join(directory, "cert.pem"),
				"-days",
				"1",
				"-subj",
				`/CN=${commonName}`,
				"-addext",
				"subjectAltName=DNS:localhost,IP:127.0.0.1",
			],
			{ stdio: "ignore" },
		);
		return {
			key: readFileSync(join(directory, "key.pem")),
			cert: readFileSync(join(directory, "cert.pem")),
		};
	} catch {
		return undefined;
	} finally {
		rmSync(directory, { recursive: true, force: true });
	}
}

test("remote workers complete a job over a verified TLS connection", async (t) => {
	const credentials = selfSignedCertificate();
	if (!credentials) {
		t.skip("openssl is not installed");
		return;
	}
	const group = await connectedGroup({
		jobName: "tls-job",
		tls: { key: credentials.key, cert: credentials.cert },
	});
	assert.equal(group.endpoint.tls, true);
	const jobUrl = new URL("./worker-entry-control-job.mjs", import.meta.url)
		.href;

	// A worker that does not trust the relay's certificate never connects.
	await assert.rejects(
		runRemoteWorkerModule(jobUrl, {
			endpoint: group.endpoint,
			workerId: "remote-0",
		}),
		/self[- ]signed certificate/u,
	);
	assert.equal(group.workerChannels.size, 0);

	const workerRun = runRemoteWorkerModule(jobUrl, {
		endpoint: group.endpoint,
		workerId: "remote-0",
		tls: { ca: credentials.cert },
	});
	await waitForConnected(group);
	const savepoint = group.triggerSavepoint("/tmp/remote-tls-savepoint");
	assert.equal(await savepoint, "/tmp/remote-tls-savepoint");
	const result = await workerRun;
	assert.equal(result.jobName, "tls-job");
	const completion = await group.completion;
	assert.equal(completion.workers[0].result.jobName, "tls-job");
});

test("remote workers can each have their own registration token", async () => {
	const pair = [
		{ id: "remote-0", slots: 1 },
		{ id: "remote-1", slots: 1 },
	];
	await assert.rejects(
		startRemoteWorkerGroup(pair, { workerTokens: { other: "secret" } }),
		/^Error: A registration token is given for unknown worker other$/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup(pair, { workerTokens: { "remote-0": " " } }),
		/^TypeError: Registration token of worker remote-0 must contain 1 to 512 characters$/u,
	);
	await assert.rejects(
		startRemoteWorkerGroup(pair, { workerTokens: "secret" }),
		/^TypeError: Remote worker tokens must map worker IDs to tokens$/u,
	);
	const group = await startRemoteWorkerGroup(pair, {
		token: "shared-secret",
		workerTokens: { "remote-0": "secret-0" },
	});
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint: group.endpoint,
			workerId: "remote-0",
			token: "x".repeat(513),
		}),
		/^TypeError: Remote worker token must contain 1 to 512 characters$/u,
	);
	// The shared token does not register a worker that has its own token,
	// and one worker's token does not register another worker.
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint: group.endpoint,
			workerId: "remote-0",
		}),
		/^Error: Worker identity or registration token is invalid$/u,
	);
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint: group.endpoint,
			workerId: "remote-1",
			token: "secret-0",
		}),
		/^Error: Worker identity or registration token is invalid$/u,
	);
	const results = await Promise.all([
		runRemoteWorkerModule(modulePath, {
			endpoint: group.endpoint,
			workerId: "remote-0",
			token: "secret-0",
		}),
		runRemoteWorkerModule(modulePath, {
			endpoint: group.endpoint,
			workerId: "remote-1",
		}),
	]);
	assert.deepEqual(
		results.map(({ jobName }) => jobName),
		["typescript-flink-job", "typescript-flink-job"],
	);
	const completion = await group.completion;
	assert.deepEqual(
		completion.workers.map(({ workerId }) => workerId),
		["remote-0", "remote-1"],
	);
});

test("a relay can require TLS client certificates from its workers", async (t) => {
	const relay = selfSignedCertificate();
	const worker = selfSignedCertificate("remote-0");
	const stranger = selfSignedCertificate("stranger");
	if (!relay || !worker || !stranger) {
		t.skip("openssl is not installed");
		return;
	}
	const group = await connectedGroup({
		jobName: "mutual-tls-job",
		tls: {
			key: relay.key,
			cert: relay.cert,
			ca: worker.cert,
			requestCert: true,
			rejectUnauthorized: true,
		},
	});
	const jobUrl = new URL("./worker-entry-control-job.mjs", import.meta.url);
	// A worker without a client certificate fails its handshake.
	await assert.rejects(
		runRemoteWorkerModule(jobUrl, {
			endpoint: group.endpoint,
			workerId: "remote-0",
			tls: { ca: relay.cert },
		}),
		{ code: "ERR_SSL_TLSV13_ALERT_CERTIFICATE_REQUIRED" },
	);
	// The relay closes a connection whose certificate it does not trust.
	await assert.rejects(
		runRemoteWorkerModule(jobUrl, {
			endpoint: group.endpoint,
			workerId: "remote-0",
			tls: { ca: relay.cert, key: stranger.key, cert: stranger.cert },
			connectTimeoutMs: 300,
		}),
		/(closed|reset) the connection.* before assigning this worker/u,
	);
	assert.equal(group.workerChannels.size, 0);

	const result = await runRemoteWorkerModule(jobUrl, {
		endpoint: group.endpoint,
		workerId: "remote-0",
		tls: { ca: relay.cert, key: worker.key, cert: worker.cert },
	});
	assert.equal(result.jobName, "mutual-tls-job");
	const completion = await group.completion;
	assert.equal(completion.workers[0].result.jobName, "mutual-tls-job");
});

test("remote group cancellation closes an unregistered group and accepts generated defaults", async () => {
	const group = await startRemoteWorkerGroup(workers);
	assert.equal(group.endpoint.host, "127.0.0.1");
	assert.ok(group.endpoint.token.length > 0);
	assert.equal(group.endpoint.tls, false);
	const completion = assert.rejects(
		group.completion,
		/Stream execution cancelled/u,
	);
	group.cancel();
	await completion;
});

test("remote group cancellation is relayed after a worker registers", async () => {
	const startedKey = Symbol.for(
		"flink-ts.remote-worker.cancellable-job.started",
	);
	delete globalThis[startedKey];
	const group = await connectedGroup({ jobName: "cancel-connected" });
	const workerRun = runRemoteWorkerModule(cancellableModulePath, {
		endpoint: group.endpoint,
		workerId: "remote-0",
	});
	await waitForConnected(group);
	const deadline = Date.now() + 5_000;
	while (!globalThis[startedKey] && Date.now() < deadline) {
		await new Promise((resolve) => setTimeout(resolve, 1));
	}
	assert.equal(
		globalThis[startedKey],
		true,
		"the remote job should be running",
	);
	const completion = assert.rejects(
		group.completion,
		/connected worker cancelled/u,
	);
	const workerFailure = assert.rejects(
		workerRun,
		/connected worker cancelled/u,
	);
	group.cancel(new Error("connected worker cancelled"));
	await completion;
	await workerFailure;
});

test("remote worker cancellation reaches an assigned running job", async () => {
	const startedKey = Symbol.for(
		"flink-ts.remote-worker.cancellable-job.started",
	);
	delete globalThis[startedKey];
	const group = await connectedGroup({ jobName: "cancel-running" });
	const abort = new AbortController();
	const reason = new Error("running job cancelled");
	const completion = assert.rejects(group.completion, /running job cancelled/u);
	const workerRun = runRemoteWorkerModule(cancellableModulePath, {
		endpoint: group.endpoint,
		workerId: "remote-0",
		signal: abort.signal,
	});
	await waitForConnected(group);
	const deadline = Date.now() + 2000;
	while (!globalThis[startedKey] && Date.now() < deadline) {
		await new Promise((resolve) => setTimeout(resolve, 1));
	}
	assert.equal(
		globalThis[startedKey],
		true,
		"the worker job should have started",
	);
	abort.abort(reason);
	await assert.rejects(workerRun, (error) => error === reason);
	await completion;
});

test("remote workers accept source delivery and completion controls", async () => {
	const startedKey = Symbol.for(
		"flink-ts.remote-worker.cancellable-job.started",
	);
	const requestKey = Symbol.for(
		"flink-ts.remote-worker.source-request.received",
	);
	const deliveryKey = Symbol.for(
		"flink-ts.remote-worker.source-delivery.received",
	);
	const finishedKey = Symbol.for(
		"flink-ts.remote-worker.source-reader-finished",
	);
	delete globalThis[startedKey];
	delete globalThis[requestKey];
	delete globalThis[deliveryKey];
	delete globalThis[finishedKey];
	const group = await connectedGroup({ jobName: "source-controls" });
	const abort = new AbortController();
	const reason = new Error("source controls complete");
	const completion = assert.rejects(
		group.completion,
		/source controls complete/u,
	);
	const workerRun = runRemoteWorkerModule(cancellableModulePath, {
		endpoint: group.endpoint,
		workerId: "remote-0",
		signal: abort.signal,
	});
	await waitForConnected(group);
	const deadline = Date.now() + 2000;
	while (!globalThis[startedKey] && Date.now() < deadline) {
		await new Promise((resolve) => setTimeout(resolve, 1));
	}
	assert.equal(
		globalThis[startedKey],
		true,
		"the worker job should have started",
	);

	const channel = group.workerChannels.get(0);
	assert.ok(channel);
	for (const message of [
		{
			type: "source-split-request",
			requestId: 100,
			sourceId: 7,
			sourceWorker: 0,
			sourceSubtask: 0,
			action: { kind: "split-request" },
		},
		{
			type: "source-split-delivery",
			deliveryId: 101,
			sourceId: 7,
			sourceWorker: 0,
			targetWorker: 0,
			targetSubtask: 0,
			action: { kind: "no-more" },
		},
		{
			type: "source-split-delivery-result",
			deliveryId: 101,
			sourceWorker: 0,
			targetWorker: 0,
		},
		{
			type: "source-reader-finished",
			sourceId: 7,
			sourceWorker: 0,
			sourceSubtask: 0,
		},
	]) {
		await channel.send(message);
	}
	const controlsDeadline = Date.now() + 2000;
	while (
		(!globalThis[requestKey] ||
			globalThis[deliveryKey] !== "no-more" ||
			!globalThis[finishedKey]) &&
		Date.now() < controlsDeadline
	) {
		await new Promise((resolve) => setTimeout(resolve, 1));
	}
	assert.equal(globalThis[requestKey], true);
	assert.equal(globalThis[deliveryKey], "no-more");
	assert.equal(globalThis[finishedKey], true);
	abort.abort(reason);
	await assert.rejects(workerRun, (error) => error === reason);
	await completion;
});

test("remote groups cover TLS setup, post-bind abort, and closed socket cleanup", async () => {
	const tlsGroup = await startRemoteWorkerGroup(workers, { tls: {} });
	assert.equal(tlsGroup.endpoint.tls, true);
	const tlsCompletion = assert.rejects(
		tlsGroup.completion,
		/TLS group closed/u,
	);
	tlsGroup.close(new Error("TLS group closed"));
	await tlsCompletion;

	const abort = new AbortController();
	const group = await startRemoteWorkerGroup(workers, { signal: abort.signal });
	const completion = assert.rejects(group.completion, /remote group aborted/u);
	abort.abort(new Error("remote group aborted"));
	await completion;
	let destroyed = false;
	group.acceptSocket({
		destroy() {
			destroyed = true;
		},
	});
	assert.equal(destroyed, true);

	const preAborted = new AbortController();
	const abortReason = new Error("constructor received an aborted signal");
	preAborted.abort(abortReason);
	const directGroup = new RunningRemoteWorkerGroup(
		createServer(),
		new WorkerGroupCoordinator(workers),
		workers,
		{
			host: "127.0.0.1",
			port: 1,
			token: "token",
			tls: false,
			maxFrameBytes: 10,
		},
		{
			token: "token",
			jobName: "direct-group",
			registrationTimeoutMs: 60_000,
			heartbeatIntervalMs: 5_000,
			heartbeatTimeoutMs: 30_000,
		},
		preAborted.signal,
	);
	await assert.rejects(
		directGroup.completion,
		(error) => error === abortReason,
	);
	directGroup.close(abortReason);
});

test("remote group startup reports an occupied listening port", async () => {
	const occupied = createServer();
	await new Promise((resolve, reject) => {
		occupied.once("error", reject);
		occupied.listen(0, "127.0.0.1", resolve);
	});
	const address = occupied.address();
	assert.ok(address && typeof address !== "string");
	try {
		await assert.rejects(
			startRemoteWorkerGroup(workers, { port: address.port }),
			/address already in use/u,
		);
	} finally {
		await new Promise((resolve) => occupied.close(resolve));
	}
});

test("remote group buffers connections accepted before startup finishes", async () => {
	const originalListen = Server.prototype.listen;
	const earlySocket = new Socket();
	let emitted = false;
	Server.prototype.listen = function (...args) {
		if (!emitted) {
			emitted = true;
			this.emit("connection", earlySocket);
		}
		return originalListen.apply(this, args);
	};

	let group;
	try {
		group = await startRemoteWorkerGroup(workers);
	} finally {
		Server.prototype.listen = originalListen;
	}
	assert.equal(emitted, true);
	assert.equal(group.channels.size, 1);
	const completion = assert.rejects(
		group.completion,
		/early connection cleaned up/u,
	);
	group.close(new Error("early connection cleaned up"));
	await completion;
});

test("remote group cleans up after listen throws synchronously", async () => {
	const originalListen = Server.prototype.listen;
	const listenError = new Error("synchronous listen failure");
	let destroyed = false;
	Server.prototype.listen = function () {
		const socket = new Socket();
		socket.destroy = () => {
			destroyed = true;
		};
		this.emit("connection", socket);
		throw listenError;
	};
	try {
		await assert.rejects(
			startRemoteWorkerGroup(workers),
			(error) => error === listenError,
		);
	} finally {
		Server.prototype.listen = originalListen;
	}
	assert.equal(destroyed, true);
});

test("remote group stops if cancellation arrives just after bind", async () => {
	let aborted = false;
	let reads = 0;
	const reason = new Error("post-bind abort");
	let destroyed = false;
	const originalListen = Server.prototype.listen;
	Server.prototype.listen = function (...args) {
		const socket = new Socket();
		socket.destroy = () => {
			destroyed = true;
		};
		this.emit("connection", socket);
		return originalListen.apply(this, args);
	};
	const signal = {
		get aborted() {
			reads += 1;
			if (reads >= 3) aborted = true;
			return aborted;
		},
		reason,
		addEventListener() {},
		removeEventListener() {},
		throwIfAborted() {
			if (aborted) throw reason;
		},
	};
	try {
		await assert.rejects(
			startRemoteWorkerGroup(workers, { signal }),
			/post-bind abort/u,
		);
	} finally {
		Server.prototype.listen = originalListen;
	}
	assert.equal(destroyed, true);
});

test("remote group aborts while its listener is binding", async () => {
	let aborted = false;
	let reads = 0;
	const reason = new Error("listener binding aborted");
	const signal = {
		get aborted() {
			reads += 1;
			if (reads >= 2) aborted = true;
			return aborted;
		},
		reason,
		addEventListener() {},
		removeEventListener() {},
		throwIfAborted() {
			if (aborted) throw reason;
		},
	};
	await assert.rejects(
		startRemoteWorkerGroup(workers, { signal }),
		(error) => error === reason,
	);
});

test("remote relay accepts worker exchange messages and routes source requests", async () => {
	const group = await connectedGroup();
	const completion = assert.rejects(group.completion, /exchange cleanup/u);
	const socket = connect(group.endpoint.port, group.endpoint.host);
	const channel = new WorkerSocketChannel(socket, {
		initiallyAuthenticated: false,
	});
	let resolveAssignment;
	let resolveRequest;
	const assigned = new Promise((resolve) => {
		resolveAssignment = resolve;
	});
	const request = new Promise((resolve) => {
		resolveRequest = resolve;
	});
	channel.onMessage((message) => {
		if (message.type === "remote-assigned") {
			channel.markAuthenticated();
			resolveAssignment(message);
		}
		if (message.type === "source-split-request") resolveRequest(message);
	});
	await new Promise((resolve, reject) => {
		socket.once("connect", resolve);
		socket.once("error", reject);
	});
	try {
		await channel.send({
			type: "remote-register",
			protocolVersion: 2,
			workerId: "remote-0",
			token: group.endpoint.token,
		});
		assert.equal((await assigned).workerIndex, 0);
		const sourceRequest = {
			type: "source-split-request",
			requestId: 1,
			sourceId: 7,
			sourceWorker: 0,
			sourceSubtask: 0,
			action: { kind: "split-request" },
		};
		await channel.send(sourceRequest);
		assert.deepEqual(await request, sourceRequest);

		for (const message of [
			{
				type: "source-split-request-result",
				requestId: 2,
				sourceWorker: 0,
				targetWorker: 0,
			},
			{
				type: "source-split-delivery",
				deliveryId: 3,
				sourceId: 7,
				sourceWorker: 0,
				targetWorker: 0,
				targetSubtask: 0,
				action: { kind: "no-more" },
			},
			{
				type: "source-split-delivery-result",
				deliveryId: 4,
				sourceWorker: 0,
				targetWorker: 0,
			},
			{
				type: "source-reader-finished",
				sourceId: 7,
				sourceWorker: 0,
				sourceSubtask: 0,
			},
		]) {
			const echoed = waitForMessage(channel, message.type);
			await channel.send(message);
			assert.deepEqual(await echoed, message);
		}

		const delivery = waitForMessage(channel, "exchange-deliver");
		await channel.send({
			type: "exchange-publish",
			deliveryId: 5,
			sourceWorker: 0,
			sourceSubtask: 0,
			targetWorker: 0,
			exchangeId: "remote-relay",
			targetSubtask: 0,
			payload: { kind: "end" },
		});
		assert.equal((await delivery).deliveryId, 5);
		const acknowledgement = waitForMessage(channel, "exchange-ack");
		await channel.send({
			type: "exchange-consumed",
			deliveryId: 5,
			sourceWorker: 0,
		});
		assert.equal((await acknowledgement).deliveryId, 5);
	} finally {
		const close = new Promise((resolve) => channel.onClose(resolve));
		group.close(new Error("exchange cleanup"));
		await close;
		await channel.close();
		await completion;
	}
});

test("remote worker source requests round-trip through the exchange coordinator", async () => {
	const remoteWorkers = [
		{ id: "remote-0", slots: 1 },
		{ id: "remote-1", slots: 1 },
	];
	const group = await startRemoteWorkerGroup(remoteWorkers, {
		token: "shared-secret",
	});
	const completion = assert.rejects(group.completion, /source relay cleanup/u);
	const socket = connect(group.endpoint.port, group.endpoint.host);
	const channel = new WorkerSocketChannel(socket, {
		initiallyAuthenticated: false,
	});
	let resolveAssignment;
	let resolveRequest;
	const assigned = new Promise((resolve) => {
		resolveAssignment = resolve;
	});
	const sourceRequest = new Promise((resolve) => {
		resolveRequest = resolve;
	});
	channel.onMessage(async (message) => {
		if (message.type === "remote-assigned") {
			channel.markAuthenticated();
			resolveAssignment(message);
		} else if (message.type === "source-split-request") {
			resolveRequest(message);
		}
	});
	await new Promise((resolve, reject) => {
		socket.once("connect", resolve);
		socket.once("error", reject);
	});
	try {
		await channel.send({
			type: "remote-register",
			protocolVersion: 2,
			workerId: "remote-0",
			token: group.endpoint.token,
		});
		assert.equal((await assigned).workerIndex, 0);
		await channel.send({ type: "ready" });
		await channel.send({ type: "plan", plan: { nodes: [], sinks: [] } });

		const workerRun = runRemoteWorkerModule(sourceRequestModulePath, {
			endpoint: group.endpoint,
			workerId: "remote-1",
		});
		const request = await sourceRequest;
		await channel.send({ type: "checkpoint-recovered" });
		await channel.send({
			type: "source-split-request-result",
			requestId: request.requestId,
			sourceWorker: 0,
			targetWorker: request.sourceWorker,
		});
		const result = await workerRun;
		assert.equal(request.sourceWorker, 1);
		assert.equal(request.sourceId, 7);
		assert.equal(result.executionId, "source-request");
	} finally {
		const closed = new Promise((resolve) => channel.onClose(resolve));
		group.close(new Error("source relay cleanup"));
		await closed;
		await completion;
	}
});

test("remote workers relay checkpoint reports and cancel on coordinator handler errors", async () => {
	let channel;
	let resolveReport;
	const reported = new Promise((resolve) => {
		resolveReport = resolve;
	});
	const server = createServer((socket) => {
		channel = new WorkerSocketChannel(socket, {
			initiallyAuthenticated: false,
		});
		channel.onMessage(async (message) => {
			if (message.type === "remote-register") {
				await assign(channel, {
					type: "remote-assigned",
					workerIndex: 1,
					workerCount: 2,
					jobName: "remote-checkpoint-report",
				});
			} else if (message.type === "plan") {
				await channel.send({
					type: "schedule",
					schedule: { tasks: [], workerLoads: [] },
				});
			} else if (message.type === "watermark-alignment-report") {
				resolveReport(message);
				await channel.send({
					type: "watermark-alignment-report",
					operation: {
						kind: "status",
						participantId: "worker-1:0",
						status: "active",
					},
				});
			}
		});
	});
	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(0, "127.0.0.1", resolve);
	});
	const address = server.address();
	assert.ok(address && typeof address !== "string");
	const workerRun = runRemoteWorkerModule(checkpointReportModulePath, {
		endpoint: {
			host: "127.0.0.1",
			port: address.port,
			token: "remote-checkpoint-token",
			tls: false,
			maxFrameBytes: 1024,
		},
		workerId: "remote-1",
	});
	try {
		await assert.rejects(
			workerRun,
			/Only worker 0 coordinates watermark alignment/u,
		);
		assert.deepEqual(await reported, {
			type: "watermark-alignment-report",
			operation: {
				kind: "status",
				participantId: "worker-1:0",
				status: "active",
			},
		});
	} finally {
		channel?.close();
		await new Promise((resolve) => server.close(resolve));
	}
});

test("remote registration rejects bad credentials and duplicate worker IDs", async () => {
	const group = await connectedGroup({ jobName: "remote-job" });
	for (const token of [{ unexpected: true }, "x".repeat(513), "wrong"]) {
		const socket = connect(group.endpoint.port, group.endpoint.host);
		await new Promise((resolve, reject) => {
			socket.once("connect", resolve);
			socket.once("error", reject);
		});
		const channel = new WorkerSocketChannel(socket, {
			initiallyAuthenticated: false,
		});
		const rejection = waitForMessage(channel, "remote-rejected");
		await channel.send({
			type: "remote-register",
			protocolVersion: 2,
			workerId: "remote-0",
			token,
		});
		assert.match(
			(await rejection).reason,
			token === "wrong"
				? /identity or registration token/u
				: /registration message is invalid/u,
		);
		channel.close();
	}
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint: { ...group.endpoint, token: "wrong-secret" },
			workerId: "remote-0",
		}),
		/identity or registration token/u,
	);

	const first = runRemoteWorkerModule(modulePath, {
		endpoint: group.endpoint,
		workerId: "remote-0",
	});
	await waitForConnected(group);
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint: group.endpoint,
			workerId: "remote-0",
		}),
		/already connected/u,
	);
	assert.equal((await first).jobName, "remote-job");
	await group.completion;
});

test("remote relay rejects unregistered and incompatible clients and closes cleanly", async () => {
	const group = await connectedGroup();
	const socket = connect(group.endpoint.port, group.endpoint.host);
	await new Promise((resolve, reject) => {
		socket.once("connect", resolve);
		socket.once("error", reject);
	});
	const channel = new WorkerSocketChannel(socket, {
		initiallyAuthenticated: false,
	});
	const rejection = new Promise((resolve) => {
		channel.onMessage((message) => {
			if (message.type === "remote-rejected") resolve(message);
		});
	});
	await channel.send({ type: "ready" });
	assert.match((await rejection).reason, /Register a worker/u);
	channel.close();
	const unregisteredCompletion = assert.rejects(
		group.completion,
		/unregistered cleanup/u,
	);
	group.close(new Error("unregistered cleanup"));
	await unregisteredCompletion;

	const timedOutGroup = await connectedGroup();
	const rejectedSocket = connect(
		timedOutGroup.endpoint.port,
		timedOutGroup.endpoint.host,
	);
	await new Promise((resolve, reject) => {
		rejectedSocket.once("connect", resolve);
		rejectedSocket.once("error", reject);
	});
	const rejectedChannel = new WorkerSocketChannel(rejectedSocket, {
		initiallyAuthenticated: false,
	});
	const versionRejection = new Promise((resolve) => {
		rejectedChannel.onMessage((message) => {
			if (message.type === "remote-rejected") resolve(message);
		});
	});
	await rejectedChannel.send({
		type: "remote-register",
		protocolVersion: 3,
		workerId: "remote-0",
		token: "shared-secret",
	});
	assert.match((await versionRejection).reason, /protocol version/u);
	rejectedChannel.close();
	timedOutGroup.close("test cleanup");
	await assert.rejects(timedOutGroup.completion, /test cleanup/u);
});

test("remote relay rejects oversized frames before worker registration", async () => {
	const group = await connectedGroup({ maxFrameBytes: 1024 * 1024 });
	const socket = connect(group.endpoint.port, group.endpoint.host);
	await new Promise((resolve, reject) => {
		socket.once("connect", resolve);
		socket.once("error", reject);
	});
	const closed = new Promise((resolve) => socket.once("close", resolve));
	const header = Buffer.alloc(5);
	header.writeUInt32BE(16 * 1024 + 1);
	header.writeUInt8(1, 4);
	socket.write(header);
	const wasClosed = await Promise.race([
		closed.then(() => true),
		new Promise((resolve) => setTimeout(() => resolve(false), 2000)),
	]);
	assert.equal(wasClosed, true);
	const completion = assert.rejects(
		group.completion,
		/pre-registration cleanup/u,
	);
	group.close(new Error("pre-registration cleanup"));
	await completion;
});

test("remote relay fails workers that send an invalid client protocol message", async () => {
	const group = await connectedGroup();
	const socket = connect(group.endpoint.port, group.endpoint.host);
	await new Promise((resolve, reject) => {
		socket.once("connect", resolve);
		socket.once("error", reject);
	});
	const channel = new WorkerSocketChannel(socket, {
		initiallyAuthenticated: false,
	});
	const assignment = new Promise((resolve) => {
		channel.onMessage((message) => {
			if (message.type === "remote-assigned") {
				channel.markAuthenticated();
				resolve(message);
			}
		});
	});
	await channel.send({
		type: "remote-register",
		protocolVersion: 2,
		workerId: "remote-0",
		token: "shared-secret",
	});
	assert.equal((await assignment).workerCount, 1);
	const failed = assert.rejects(group.completion, /invalid protocol message/u);
	await channel.send(42);
	await failed;
	channel.close();
});

test("remote worker rejects malformed coordinator assignments", async () => {
	const server = createServer((socket) => {
		const channel = new WorkerSocketChannel(socket, {
			initiallyAuthenticated: false,
		});
		channel.onMessage(async (message) => {
			if (message.type === "remote-register") {
				await assign(channel, {
					type: "remote-assigned",
					workerIndex: 0,
					workerCount: 0,
					jobName: "",
				});
			}
		});
	});
	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(0, "127.0.0.1", resolve);
	});
	const address = server.address();
	assert.ok(address && typeof address !== "string");
	try {
		await assert.rejects(
			runRemoteWorkerModule(modulePath, {
				endpoint: {
					host: "127.0.0.1",
					port: address.port,
					token: "token",
					tls: false,
					maxFrameBytes: 1024,
				},
				workerId: "remote-0",
			}),
			/invalid or duplicate worker assignment/u,
		);
	} finally {
		await new Promise((resolve) => server.close(resolve));
	}
});

test("remote worker rejects an empty coordinator rejection reason", async () => {
	const server = createServer((socket) => {
		const channel = new WorkerSocketChannel(socket, {
			initiallyAuthenticated: false,
		});
		channel.onMessage(async (message) => {
			if (message.type === "remote-register") {
				await channel.send({ type: "remote-rejected", reason: " " });
			}
		});
	});
	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(0, "127.0.0.1", resolve);
	});
	const address = server.address();
	assert.ok(address && typeof address !== "string");
	try {
		await assert.rejects(
			runRemoteWorkerModule(modulePath, {
				endpoint: {
					host: "127.0.0.1",
					port: address.port,
					token: "token",
					tls: false,
					maxFrameBytes: 1024,
				},
				workerId: "remote-0",
			}),
			/invalid worker rejection/u,
		);
	} finally {
		await new Promise((resolve) => server.close(resolve));
	}
});

test("remote worker rejects invalid coordinator messages and duplicate schedules", async () => {
	for (const scenario of [
		"invalid-message",
		"invalid-value",
		"duplicate-schedule",
	]) {
		let channel;
		const server = createServer((socket) => {
			channel = new WorkerSocketChannel(socket, {
				initiallyAuthenticated: false,
			});
			channel.onMessage(async (message) => {
				if (message.type === "remote-register") {
					await assign(channel, {
						type: "remote-assigned",
						workerIndex: 0,
						workerCount: 1,
						jobName: scenario,
					});
				} else if (
					message.type === "ready" &&
					scenario.startsWith("invalid-")
				) {
					await channel.send(
						scenario === "invalid-value"
							? 42
							: {
									type: "unexpected-coordinator-message",
								},
					);
				} else if (
					message.type === "plan" &&
					scenario === "duplicate-schedule"
				) {
					await channel.send({ type: "schedule", schedule: { tasks: [] } });
					await channel.send({ type: "schedule", schedule: { tasks: [] } });
				}
			});
		});
		await new Promise((resolve, reject) => {
			server.once("error", reject);
			server.listen(0, "127.0.0.1", resolve);
		});
		const address = server.address();
		assert.ok(address && typeof address !== "string");
		try {
			await assert.rejects(
				runRemoteWorkerModule(modulePath, {
					endpoint: {
						host: "127.0.0.1",
						port: address.port,
						token: "token",
						tls: false,
						maxFrameBytes: 1024,
					},
					workerId: "remote-0",
				}),
				scenario.startsWith("invalid-")
					? /invalid protocol message/u
					: /schedule twice/u,
			);
		} finally {
			channel?.close();
			await new Promise((resolve) => server.close(resolve));
		}
	}
});

test("remote worker surfaces connection failures and malformed rejection payloads", async () => {
	await assert.rejects(
		runRemoteWorkerModule(modulePath, {
			endpoint: {
				host: "127.0.0.1",
				port: 1,
				token: "token",
				tls: false,
				maxFrameBytes: 1024,
			},
			workerId: "remote-0",
			connectTimeoutMs: 200,
		}),
		(error) => {
			assert.match(
				error.message,
				/^Could not register worker remote-0 with remote worker relay 127\.0\.0\.1:1 within 200 ms \(\d+ attempts\): connect ECONNREFUSED/u,
			);
			assert.equal(error.cause.code, "ECONNREFUSED");
			return true;
		},
	);
});

test("remote worker fails at once when its registration does not fit a frame", async () => {
	const group = await connectedGroup();
	try {
		await assert.rejects(
			runRemoteWorkerModule(modulePath, {
				endpoint: group.endpoint,
				workerId: "x".repeat(20_000),
			}),
			/^RangeError: Worker message is \d+ bytes; maximum frame size is 16384$/u,
		);
	} finally {
		const completion = assert.rejects(group.completion, /oversized cleanup/u);
		group.close(new Error("oversized cleanup"));
		await completion;
	}
});

test("remote worker cancellation stops registration retries", async () => {
	const abort = new AbortController();
	const reason = new Error("stopped while retrying");
	const pending = runRemoteWorkerModule(modulePath, {
		endpoint: {
			host: "127.0.0.1",
			port: 1,
			token: "token",
			tls: false,
			maxFrameBytes: 1024,
		},
		workerId: "remote-0",
		signal: abort.signal,
	});
	setTimeout(() => abort.abort(reason), 100);
	await assert.rejects(pending, (error) => error === reason);
});

test("remote worker cancellation closes a connection before assignment", async () => {
	const server = createServer((socket) => {
		const channel = new WorkerSocketChannel(socket, {
			initiallyAuthenticated: false,
		});
		channel.onMessage(() => {});
	});
	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(0, "127.0.0.1", resolve);
	});
	const address = server.address();
	assert.ok(address && typeof address !== "string");
	const abort = new AbortController();
	const pending = runRemoteWorkerModule(modulePath, {
		endpoint: {
			host: "127.0.0.1",
			port: address.port,
			token: "token",
			tls: false,
			maxFrameBytes: 1024,
		},
		workerId: "remote-0",
		signal: abort.signal,
	});
	const timer = setTimeout(
		() => abort.abort("client aborted before assignment"),
		10,
	);
	try {
		await assert.rejects(pending, /client aborted before assignment/u);
	} finally {
		clearTimeout(timer);
		await new Promise((resolve) => server.close(resolve));
	}
});

test("remote worker handles cancellation just after connecting", async () => {
	const group = await connectedGroup();
	const reason = new Error("remote worker aborted after connecting");
	let reads = 0;
	const signal = {
		get aborted() {
			reads += 1;
			return reads >= 2;
		},
		reason,
		throwIfAborted() {},
		addEventListener() {},
		removeEventListener() {},
	};
	try {
		await assert.rejects(
			runRemoteWorkerModule(modulePath, {
				endpoint: group.endpoint,
				workerId: "remote-0",
				signal,
			}),
			(error) => error === reason,
		);
	} finally {
		const completion = assert.rejects(group.completion, /group closed/u);
		group.close(new Error("group closed"));
		await completion;
	}
});

test("remote worker cancellation interrupts an unfinished TLS handshake", async () => {
	let acceptedSocket;
	const server = createServer((socket) => {
		acceptedSocket = socket;
	});
	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(0, "127.0.0.1", resolve);
	});
	const address = server.address();
	assert.ok(address && typeof address !== "string");
	const abort = new AbortController();
	const pending = runRemoteWorkerModule(modulePath, {
		endpoint: {
			host: "127.0.0.1",
			port: address.port,
			token: "token",
			tls: true,
			maxFrameBytes: 1024,
		},
		workerId: "remote-0",
		signal: abort.signal,
	});
	await new Promise((resolve) => {
		const poll = () => {
			if (acceptedSocket) resolve();
			else setImmediate(poll);
		};
		poll();
	});
	abort.abort(new Error("TLS handshake cancelled"));
	try {
		await assert.rejects(pending, /TLS handshake cancelled/u);
	} finally {
		acceptedSocket?.destroy();
		await new Promise((resolve) => server.close(resolve));
	}
});

test("remote worker registration timeout closes a socket without a worker message", async () => {
	const group = await connectedGroup();
	const originalSetTimeout = globalThis.setTimeout;
	// Shorten only the relay's registration deadline for the next connection.
	globalThis.setTimeout = (callback, delay, ...args) => {
		if (delay !== 5_000) return originalSetTimeout(callback, delay, ...args);
		globalThis.setTimeout = originalSetTimeout;
		return originalSetTimeout(callback, 0, ...args);
	};
	const socket = connect(group.endpoint.port, group.endpoint.host);
	try {
		await new Promise((resolve, reject) => {
			socket.once("connect", resolve);
			socket.once("error", reject);
		});
		// Read the relay's rejection so the end of the stream is seen.
		socket.resume();
		await new Promise((resolve) => socket.once("close", resolve));
	} finally {
		globalThis.setTimeout = originalSetTimeout;
		socket.destroy();
		const completion = assert.rejects(group.completion, /timeout cleanup/u);
		group.close(new Error("timeout cleanup"));
		await completion;
	}
});

test("remote worker runs queued savepoint controls after scheduling", async () => {
	const savepointResults = [];
	let resolveSavepoints;
	const receivedSavepoints = new Promise((resolve) => {
		resolveSavepoints = resolve;
	});
	const server = createServer((socket) => {
		const channel = new WorkerSocketChannel(socket, {
			initiallyAuthenticated: false,
		});
		channel.onMessage(async (message) => {
			if (message.type === "remote-register") {
				await assign(channel, {
					type: "remote-assigned",
					workerIndex: 0,
					workerCount: 1,
					jobName: "queued-controls",
				});
			} else if (message.type === "plan") {
				await channel.send({
					type: "savepoint",
					requestId: "good",
					path: "/good",
				});
				await channel.send({
					type: "savepoint",
					requestId: "bad",
					path: "/bad",
				});
				await channel.send({
					type: "savepoint",
					requestId: "string",
					path: "/string",
				});
				await channel.send({ type: "schedule", schedule: { tasks: [] } });
			} else if (
				message.type === "savepoint-completed" ||
				message.type === "savepoint-failed"
			) {
				savepointResults.push(message);
				if (savepointResults.length === 3) resolveSavepoints(savepointResults);
			}
		});
	});
	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(0, "127.0.0.1", resolve);
	});
	const address = server.address();
	assert.ok(address && typeof address !== "string");
	try {
		const result = await runRemoteWorkerModule(modulePath, {
			endpoint: {
				host: "127.0.0.1",
				port: address.port,
				token: "token",
				tls: false,
				maxFrameBytes: 1024,
			},
			workerId: "remote-0",
		});
		assert.equal(result.jobName, "queued-controls");
		const results = await receivedSavepoints;
		assert.deepEqual(
			results.map(({ type, requestId }) => [type, requestId]).sort(),
			[
				["savepoint-completed", "good"],
				["savepoint-failed", "bad"],
				["savepoint-failed", "string"],
			],
		);
		assert.match(
			results.find(({ requestId }) => requestId === "bad").error.message,
			/savepoint refused/u,
		);
		assert.deepEqual(
			results.find(({ requestId }) => requestId === "string").error,
			{
				name: "Error",
				message: "string savepoint failure",
			},
		);
	} finally {
		await new Promise((resolve) => server.close(resolve));
	}
});

test("remote worker handles controls while its job is running", async () => {
	let channel;
	const savepointResults = [];
	let resolveSavepoints;
	const savepointResult = new Promise((resolve) => {
		resolveSavepoints = resolve;
	});
	const server = createServer((socket) => {
		channel = new WorkerSocketChannel(socket, {
			initiallyAuthenticated: false,
		});
		channel.onMessage(async (message) => {
			if (message.type === "remote-register") {
				await assign(channel, {
					type: "remote-assigned",
					workerIndex: 0,
					workerCount: 1,
					jobName: "active-controls",
				});
			} else if (message.type === "plan") {
				await channel.send({ type: "schedule", schedule: { tasks: [] } });
				setTimeout(() => {
					void channel.send({
						type: "savepoint",
						requestId: "active",
						path: "/active",
					});
					void channel.send({
						type: "savepoint",
						requestId: "active-failed",
						path: "/bad",
					});
					void channel.send({ type: "cancel", reason: "active cancel" });
				}, 25);
			} else if (
				message.type === "savepoint-completed" ||
				message.type === "savepoint-failed"
			) {
				savepointResults.push(message);
				if (savepointResults.length === 2) resolveSavepoints(savepointResults);
			}
		});
	});
	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(0, "127.0.0.1", resolve);
	});
	const address = server.address();
	assert.ok(address && typeof address !== "string");
	try {
		const [result, savepoints] = await Promise.all([
			runRemoteWorkerModule(modulePath, {
				endpoint: {
					host: "127.0.0.1",
					port: address.port,
					token: "token",
					tls: false,
					maxFrameBytes: 1024,
				},
				workerId: "remote-0",
			}),
			savepointResult,
		]);
		assert.equal(result.jobName, "active-controls");
		assert.deepEqual(
			savepoints.map(({ type, requestId }) => [type, requestId]).sort(),
			[
				["savepoint-completed", "active"],
				["savepoint-failed", "active-failed"],
			],
		);
	} finally {
		channel?.close();
		await new Promise((resolve) => server.close(resolve));
	}
});

test("remote worker reports modules that do not export an execution environment", async () => {
	const group = await connectedGroup({ jobName: "invalid-module" });
	const workerRun = runRemoteWorkerModule(
		new URL("./worker-entry-invalid-job.mjs", import.meta.url),
		{ endpoint: group.endpoint, workerId: "remote-0" },
	);
	const workerFailure = assert.rejects(
		workerRun,
		/Job module must export a StreamExecutionEnvironment/u,
	);
	const groupFailure = assert.rejects(
		group.completion,
		/Job module must export a StreamExecutionEnvironment/u,
	);
	await Promise.all([workerFailure, groupFailure]);
});

test("remote worker keeps its failure when the coordinator closes first", async () => {
	const group = await connectedGroup({ jobName: "coordinator-closed-first" });
	const workerRun = runRemoteWorkerModule(
		new URL("./worker-entry-delayed-invalid-job.mjs", import.meta.url),
		{ endpoint: group.endpoint, workerId: "remote-0" },
	);
	const workerFailure = assert.rejects(
		workerRun,
		/Job module must export a StreamExecutionEnvironment factory or instance/u,
	);
	const groupFailure = assert.rejects(group.completion, /coordinator closed/u);
	await waitForConnected(group);
	group.close(new Error("coordinator closed"));
	await Promise.all([workerFailure, groupFailure]);
});

test("remote worker preserves module failures that cannot fit a protocol frame", async () => {
	const group = await connectedGroup({
		jobName: "oversized-failure",
		maxFrameBytes: 256,
	});
	const workerRun = runRemoteWorkerModule(
		new URL("./worker-entry-large-failure.mjs", import.meta.url),
		{ endpoint: group.endpoint, workerId: "remote-0" },
	);
	const workerFailure = assert.rejects(
		workerRun,
		(error) => error.message === "x".repeat(1024),
	);
	const groupFailure = assert.rejects(group.completion, /disconnected/u);
	await Promise.all([workerFailure, groupFailure]);
});

test("remote relay handles pre-bind cancellation", async () => {
	const abort = new AbortController();
	const pending = startRemoteWorkerGroup(workers, { signal: abort.signal });
	abort.abort(new Error("listen aborted"));
	await assert.rejects(pending, /listen aborted/u);
});
