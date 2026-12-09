import assert from "node:assert/strict";
import { connect } from "node:net";
import test from "node:test";
import { deserialize, serialize } from "node:v8";
import {
	runRemoteWorkerModule,
	startRemoteWorkerGroup,
} from "../dist/stream/remote-worker.js";
import { WorkerSocketChannel } from "../dist/stream/worker-network.js";

const workers = [{ id: "remote-a", slots: 1 }];
const jobModule = new URL("./worker-entry-control-job.mjs", import.meta.url);

function openSocket(endpoint) {
	return new Promise((resolve, reject) => {
		const socket = connect(endpoint.port, endpoint.host);
		socket.once("connect", () => resolve(socket));
		socket.once("error", reject);
	});
}

/** Resolve with how long the socket stayed open, or reject after `limitMs`. */
function socketLifetime(socket, limitMs = 2_000) {
	const started = Date.now();
	return new Promise((resolve, reject) => {
		const timer = setTimeout(() => {
			socket.destroy();
			reject(new Error(`socket still open after ${limitMs} ms`));
		}, limitMs);
		socket.on("error", () => {});
		socket.once("close", () => {
			clearTimeout(timer);
			resolve(Date.now() - started);
		});
	});
}

function frame(value, kind) {
	const payload =
		kind === 1 ? Buffer.from(JSON.stringify(value)) : serialize(value);
	const header = Buffer.alloc(5);
	header.writeUInt32BE(payload.byteLength);
	header.writeUInt8(kind, 4);
	return Buffer.concat([header, payload]);
}

async function closeGroup(group) {
	const settled = group.completion.catch(() => {});
	group.close(new Error("test finished"));
	await settled;
}

test("a remote group fails when its workers do not register in time", async () => {
	await assert.rejects(
		startRemoteWorkerGroup(workers, { registrationTimeoutMs: 0 }),
		/registration timeout must be a positive safe integer/u,
	);
	const group = await startRemoteWorkerGroup(
		[...workers, { id: "remote-b", slots: 1 }],
		{ registrationTimeoutMs: 50 },
	);
	const started = Date.now();
	await assert.rejects(
		group.completion,
		/Remote workers did not register within 50 ms: remote-a, remote-b/u,
	);
	assert.ok(Date.now() - started < 1_000);
});

test("a remote group drops a registered worker that stops sending heartbeats", async () => {
	await assert.rejects(
		startRemoteWorkerGroup(workers, {
			heartbeatIntervalMs: 50,
			heartbeatTimeoutMs: 50,
		}),
		/must be greater than the heartbeat interval/u,
	);
	const group = await startRemoteWorkerGroup(workers, {
		heartbeatIntervalMs: 10,
		heartbeatTimeoutMs: 60,
	});
	assert.equal(group.endpoint.heartbeatIntervalMs, 10);
	assert.equal(group.endpoint.heartbeatTimeoutMs, 60);
	// A peer whose process is frozen: it registers, then never writes again.
	const socket = await openSocket(group.endpoint);
	const channel = new WorkerSocketChannel(socket, {
		initiallyAuthenticated: false,
	});
	const assigned = new Promise((resolve) =>
		channel.onMessage((message) => {
			if (message.type !== "remote-assigned") return;
			channel.markAuthenticated();
			resolve(message);
		}),
	);
	await channel.send({
		type: "remote-register",
		protocolVersion: 2,
		workerId: "remote-a",
		token: group.endpoint.token,
	});
	assert.equal((await assigned).workerIndex, 0);
	await assert.rejects(
		group.completion,
		/Remote worker remote-a disconnected: .*sent nothing for 60 ms/u,
	);
	channel.close();
});

test("a TLS relay bounds handshakes and counts them as unauthenticated connections", async () => {
	const group = await startRemoteWorkerGroup(workers, {
		tls: { handshakeTimeout: 100 },
		maxUnauthenticatedConnections: 1,
	});
	assert.equal(group.server.maxConnections, 2);
	// The first connection never starts its TLS handshake.
	const stalled = await openSocket(group.endpoint);
	const stalledLifetime = socketLifetime(stalled);
	// While it waits, a second connection is over the limit and is dropped.
	const extra = await openSocket(group.endpoint);
	assert.ok((await socketLifetime(extra, 500)) < 100);
	const lifetime = await stalledLifetime;
	assert.ok(lifetime >= 50 && lifetime < 1_000, `${lifetime} ms`);
	// Once the stalled handshake is gone, a new connection is admitted.
	const next = await openSocket(group.endpoint);
	assert.ok((await socketLifetime(next)) >= 50);
	await closeGroup(group);
});

test("remote workers need TLS to reach a relay outside loopback", async () => {
	await assert.rejects(
		startRemoteWorkerGroup(workers, { advertiseHost: "10.1.2.3" }),
		/TLS settings are required when binding or advertising outside loopback/u,
	);
	const group = await startRemoteWorkerGroup(workers, {
		advertiseHost: "127.0.0.5",
	});
	assert.equal(group.endpoint.host, "127.0.0.5");
	await closeGroup(group);

	const endpoint = {
		host: "192.0.2.10",
		port: 9,
		token: "token",
		tls: false,
		maxFrameBytes: 1024,
	};
	await assert.rejects(
		runRemoteWorkerModule(jobModule, { endpoint, workerId: "remote-a" }),
		/Refusing a plaintext connection to remote worker relay 192\.0\.2\.10/u,
	);
	// An explicit opt-in on a trusted network skips the refusal and connects.
	await assert.rejects(
		runRemoteWorkerModule(jobModule, {
			endpoint,
			workerId: "remote-a",
			allowInsecure: true,
			connectTimeoutMs: 50,
		}),
		(error) => !/Refusing a plaintext/u.test(error.message),
	);
});

test("a relay never decodes structured frames before a worker registers", async () => {
	const group = await startRemoteWorkerGroup(workers);
	const structured = await openSocket(group.endpoint);
	const structuredClosed = socketLifetime(structured);
	structured.write(
		frame(
			{
				type: "remote-register",
				protocolVersion: 2,
				workerId: "remote-a",
				token: group.endpoint.token,
			},
			2,
		),
	);
	await structuredClosed;

	// A version 1 peer gets a rejection it can decode, naming both versions.
	const legacy = await openSocket(group.endpoint);
	const legacyClosed = socketLifetime(legacy);
	const chunks = [];
	legacy.on("data", (chunk) => chunks.push(chunk));
	const legacyPayload = serialize({
		type: "remote-register",
		protocolVersion: 1,
		workerId: "remote-a",
		token: group.endpoint.token,
	});
	const legacyHeader = Buffer.alloc(4);
	legacyHeader.writeUInt32BE(legacyPayload.byteLength);
	legacy.write(Buffer.concat([legacyHeader, legacyPayload]));
	await legacyClosed;
	const reply = Buffer.concat(chunks);
	assert.match(
		deserialize(reply.subarray(4, 4 + reply.readUInt32BE(0))).reason,
		/protocol version 1 is not supported; this relay requires version 2/u,
	);

	// A newer peer is told which version the relay speaks.
	const newer = await openSocket(group.endpoint);
	const channel = new WorkerSocketChannel(newer, {
		initiallyAuthenticated: false,
	});
	const rejected = new Promise((resolve) =>
		channel.onMessage((message) => resolve(message)),
	);
	await channel.send({
		type: "remote-register",
		protocolVersion: 3,
		workerId: "remote-a",
		token: group.endpoint.token,
	});
	assert.match(
		(await rejected).reason,
		/Worker protocol version 3 is not supported; this relay requires version 2/u,
	);
	channel.close();

	// The group still accepts its real worker afterwards.
	const run = runRemoteWorkerModule(jobModule, {
		endpoint: group.endpoint,
		workerId: "remote-a",
	});
	await group.completion;
	await run;
});
