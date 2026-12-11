import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { connect, createServer } from "node:net";
import test from "node:test";
import { deserialize, serialize } from "node:v8";
import {
	RelayAdmission,
	relayTlsServerOptions,
	runRemoteWorkerModule,
	startRemoteWorkerGroup,
} from "../dist/stream/remote-worker.js";
import { WorkerSocketChannel } from "../dist/stream/worker-network.js";

const workers = [{ id: "remote-a", slots: 1 }];
const jobModule = new URL("./worker-entry-control-job.mjs", import.meta.url);

/** Open a TCP connection, optionally from another loopback address. */
function openSocket(endpoint, localAddress) {
	return new Promise((resolve, reject) => {
		const socket = connect({
			host: endpoint.host,
			port: endpoint.port,
			...(localAddress && { localAddress }),
		});
		socket.once("connect", () => resolve(socket));
		socket.once("error", reject);
	});
}

/** Resolve true once the socket closes, or false if it is still open. */
function closesWithin(socket, limitMs) {
	return new Promise((resolve) => {
		if (socket.destroyed) {
			resolve(true);
			return;
		}
		const timer = setTimeout(() => resolve(false), limitMs);
		socket.on("error", () => {});
		socket.once("close", () => {
			clearTimeout(timer);
			resolve(true);
		});
	});
}

/** Start a plain TCP server; resolves with it and its port. */
async function listenOnLoopback(onConnection) {
	const server = createServer(onConnection);
	await new Promise((resolve, reject) => {
		server.once("error", reject);
		server.listen(0, "127.0.0.1", resolve);
	});
	return { server, port: server.address().port };
}

/** Send a registration frame on a raw socket and resolve with the reply. */
function register(socket, workerId, token) {
	const channel = new WorkerSocketChannel(socket, {
		initiallyAuthenticated: false,
	});
	const reply = new Promise((resolve, reject) => {
		channel.onMessage((message) => {
			if (message.type === "remote-assigned") channel.markAuthenticated();
			resolve(message);
		});
		channel.onClose(reject);
	});
	void channel.send({
		type: "remote-register",
		protocolVersion: 2,
		workerId,
		token,
	});
	return { channel, reply };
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

function admissionSocket(remoteAddress) {
	const socket = new EventEmitter();
	socket.remoteAddress = remoteAddress;
	socket.destroyed = false;
	socket.destroy = () => {
		if (socket.destroyed) return;
		socket.destroyed = true;
		socket.emit("close");
	};
	return socket;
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
		tls: { handshakeTimeout: 500 },
		maxUnauthenticatedConnections: 1,
	});
	assert.equal(group.server.maxConnections, 2);
	// A connection that never starts its TLS handshake is dropped in time.
	const stalled = await openSocket(group.endpoint);
	const lifetime = await socketLifetime(stalled);
	assert.ok(lifetime >= 250 && lifetime < 2_000, `${lifetime} ms`);
	// A handshake in progress holds the only waiting slot, so a newer
	// connection takes the slot and the older one is closed.
	const older = await openSocket(group.endpoint);
	const olderLifetime = socketLifetime(older);
	const newer = await openSocket(group.endpoint);
	const newerLifetime = socketLifetime(newer);
	assert.ok((await olderLifetime) < 250);
	assert.ok((await newerLifetime) >= 250);
	await closeGroup(group);
});

test("an undefined TLS handshake timeout keeps the relay's default", () => {
	assert.equal(relayTlsServerOptions({}).handshakeTimeout, 10_000);
	assert.equal(
		relayTlsServerOptions({ handshakeTimeout: undefined }).handshakeTimeout,
		10_000,
	);
	assert.equal(
		relayTlsServerOptions({ handshakeTimeout: 500 }).handshakeTimeout,
		500,
	);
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

test("remote workers reject tls options for a plaintext relay and empty module paths", async () => {
	const endpoint = {
		host: "127.0.0.1",
		port: 9,
		token: "token",
		tls: false,
		maxFrameBytes: 1024,
	};
	// Without this check the worker silently connected without TLS.
	await assert.rejects(
		runRemoteWorkerModule(jobModule, {
			endpoint,
			workerId: "remote-a",
			tls: { ca: "certificate" },
		}),
		/tls options were given for a plaintext relay endpoint/u,
	);
	await assert.rejects(
		runRemoteWorkerModule(" ", { endpoint, workerId: "remote-a" }),
		/Job module path must not be empty/u,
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

test("idle connections that never register cannot lock a worker out of the relay", {
	timeout: 20_000,
}, async () => {
	const group = await startRemoteWorkerGroup(workers, {
		registrationTimeoutMs: 5_000,
	});
	// As many idle connections as the relay lets wait for registration.
	const idle = [];
	for (let index = 0; index < 16; index += 1) {
		idle.push(await openSocket(group.endpoint));
	}
	try {
		const result = await runRemoteWorkerModule(jobModule, {
			endpoint: group.endpoint,
			workerId: "remote-a",
		});
		assert.equal(result.jobName, "typescript-flink-job");
		await group.completion;
		// The relay made room by closing the oldest idle connections.
		assert.equal(await closesWithin(idle[0], 1_000), true);
	} finally {
		for (const socket of idle) socket.destroy();
		await closeGroup(group);
	}
});

test("relay admission keeps waiting capacity balanced across peer addresses", () => {
	const admission = new RelayAdmission(4);
	const early = admissionSocket("127.0.0.1");
	const flooding = [];
	admission.admit(early);

	for (let index = 0; index < 12; index += 1) {
		const address = index % 2 === 0 ? "127.0.0.2" : "127.0.0.3";
		const socket = admissionSocket(address);
		flooding.push(socket);
		admission.admit(socket);

		const waiting = [early, ...flooding].filter(({ destroyed }) => !destroyed);
		assert.ok(waiting.length <= 4);
		assert.equal(early.destroyed, false);
		for (const floodingAddress of ["127.0.0.2", "127.0.0.3"]) {
			assert.ok(
				waiting.filter(({ remoteAddress }) => remoteAddress === floodingAddress)
					.length <= 2,
			);
		}
	}

	assert.ok(admission.evictedConnections > 0);
	for (const socket of [early, ...flooding]) socket.destroy();
});

test("connections from one address cannot crowd out connections from another", {
	timeout: 20_000,
}, async (t) => {
	const group = await startRemoteWorkerGroup(workers, {
		maxUnauthenticatedConnections: 4,
	});
	const flood = [];
	let early;
	try {
		early = await openSocket(group.endpoint, "127.0.0.1");
		for (let index = 0; index < 12; index += 1) {
			const localAddress = index % 2 === 0 ? "127.0.0.2" : "127.0.0.3";
			try {
				flood.push(await openSocket(group.endpoint, localAddress));
			} catch (error) {
				if (error.code === "EADDRNOTAVAIL") {
					t.skip(
						"this platform cannot bind alternate loopback source addresses",
					);
					return;
				}
				throw error;
			}
		}
		// Each flooding address keeps at most its share of the waiting slots,
		// and the busiest address loses its oldest connection first.
		const closed = await Promise.all(
			flood.map((socket) => closesWithin(socket, 500)),
		);
		const open = closed.filter((wasClosed) => !wasClosed).length;
		assert.ok(open <= 3, `${open} flooding connections open`);
		assert.equal(early.destroyed, false);
		const { channel, reply } = register(
			early,
			"remote-a",
			group.endpoint.token,
		);
		assert.equal((await reply).type, "remote-assigned");
		channel.close();
	} finally {
		for (const socket of flood) socket.destroy();
		early?.destroy();
		await closeGroup(group);
	}
});

test("a remote worker retries until a relay starts listening", {
	timeout: 20_000,
}, async () => {
	const { server, port } = await listenOnLoopback(() => {});
	await new Promise((resolve) => server.close(resolve));
	const run = runRemoteWorkerModule(jobModule, {
		endpoint: {
			host: "127.0.0.1",
			port,
			token: "late-relay",
			tls: false,
			maxFrameBytes: 1024 * 1024,
		},
		workerId: "remote-a",
		connectTimeoutMs: 10_000,
	});
	await new Promise((resolve) => setTimeout(resolve, 200));
	const group = await startRemoteWorkerGroup(workers, {
		port,
		token: "late-relay",
	});
	assert.equal((await run).jobName, "typescript-flink-job");
	await group.completion;
});

test("a remote worker retries a connection the relay closes before assigning it", {
	timeout: 20_000,
}, async () => {
	const group = await startRemoteWorkerGroup(workers);
	let connections = 0;
	// Closes the first connection, then forwards later ones to the relay.
	const { server, port } = await listenOnLoopback((socket) => {
		connections += 1;
		if (connections === 1) {
			socket.destroy();
			return;
		}
		const upstream = connect(group.endpoint.port, group.endpoint.host);
		socket.pipe(upstream).pipe(socket);
		socket.on("error", () => upstream.destroy());
		upstream.on("error", () => socket.destroy());
	});
	try {
		const result = await runRemoteWorkerModule(jobModule, {
			endpoint: { ...group.endpoint, port },
			workerId: "remote-a",
		});
		assert.equal(result.jobName, "typescript-flink-job");
		assert.equal(connections, 2);
		await group.completion;
	} finally {
		server.close();
	}
});

test("a remote worker gives up at its connect deadline and names the cause", {
	timeout: 20_000,
}, async () => {
	let connections = 0;
	const { server, port } = await listenOnLoopback((socket) => {
		connections += 1;
		socket.destroy();
	});
	const started = Date.now();
	try {
		const error = await runRemoteWorkerModule(jobModule, {
			endpoint: {
				host: "127.0.0.1",
				port,
				token: "token",
				tls: false,
				maxFrameBytes: 1024,
			},
			workerId: "remote-a",
			connectTimeoutMs: 400,
		}).then(
			() => assert.fail("registration should fail"),
			(failure) => failure,
		);
		assert.ok(Date.now() - started < 2_000);
		assert.ok(connections > 1, `${connections} connections`);
		assert.match(
			error.message,
			new RegExp(
				`^Could not register worker remote-a with remote worker relay 127\\.0\\.0\\.1:${port} ` +
					`within 400 ms \\(${connections} attempts\\): `,
				"u",
			),
		);
		assert.match(
			error.message,
			/(closed|reset) the connection .*before assigning this worker\. A relay does this without a reason when too many connections are waiting to register/u,
		);
		assert.doesNotMatch(error.message, /accepts this worker/u);
	} finally {
		server.close();
	}
});

test("a remote worker explains a relay that resets its connection", {
	timeout: 20_000,
}, async () => {
	let connections = 0;
	const { server, port } = await listenOnLoopback((socket) => {
		connections += 1;
		socket.once("data", () => socket.resetAndDestroy());
	});
	try {
		await assert.rejects(
			runRemoteWorkerModule(jobModule, {
				endpoint: {
					host: "127.0.0.1",
					port,
					token: "token",
					tls: false,
					maxFrameBytes: 1024,
				},
				workerId: "remote-a",
				connectTimeoutMs: 400,
			}),
			(error) => {
				assert.match(
					error.message,
					/: Remote worker relay reset the connection \(read ECONNRESET\) before assigning this worker\. /u,
				);
				assert.equal(error.cause.cause.code, "ECONNRESET");
				return true;
			},
		);
		assert.ok(connections > 1, `${connections} connections`);
	} finally {
		server.close();
	}
});

test("a relay reports connections it closed to stay within its waiting limit", {
	timeout: 20_000,
}, async () => {
	const group = await startRemoteWorkerGroup(workers, {
		maxUnauthenticatedConnections: 2,
		registrationTimeoutMs: 1_000,
	});
	// With two slots one address may hold one, so each new connection
	// closes the one before it.
	const sockets = [];
	for (let index = 0; index < 5; index += 1) {
		sockets.push(await openSocket(group.endpoint));
	}
	try {
		await assert.rejects(
			group.completion,
			/^Error: Remote workers did not register within 1000 ms: remote-a; the relay closed 4 connections waiting to register because too many were waiting$/u,
		);
	} finally {
		for (const socket of sockets) socket.destroy();
	}
});

test("a relay tells a connection that does not register in time why it closes", {
	timeout: 20_000,
}, async () => {
	const group = await startRemoteWorkerGroup(workers);
	const originalSetTimeout = globalThis.setTimeout;
	// Shorten only the relay's registration deadline for the next connection.
	globalThis.setTimeout = (callback, delay, ...args) => {
		if (delay !== 5_000) return originalSetTimeout(callback, delay, ...args);
		globalThis.setTimeout = originalSetTimeout;
		return originalSetTimeout(callback, 0, ...args);
	};
	try {
		const channel = new WorkerSocketChannel(await openSocket(group.endpoint), {
			initiallyAuthenticated: false,
		});
		const rejection = new Promise((resolve) => {
			channel.onMessage(resolve);
			channel.onClose(() => resolve("closed without a reason"));
		});
		assert.deepEqual(await rejection, {
			type: "remote-rejected",
			reason: "Remote worker did not register within 5000 ms of connecting",
		});
		channel.close();
	} finally {
		globalThis.setTimeout = originalSetTimeout;
		await closeGroup(group);
	}
});

test("a remote worker does not retry a relay's explicit rejection", {
	timeout: 20_000,
}, async () => {
	const group = await startRemoteWorkerGroup(workers, { token: "right" });
	let connections = 0;
	group.server.on("connection", () => {
		connections += 1;
	});
	await assert.rejects(
		runRemoteWorkerModule(jobModule, {
			endpoint: { ...group.endpoint, token: "wrong" },
			workerId: "remote-a",
		}),
		/^Error: Worker identity or registration token is invalid$/u,
	);
	assert.equal(connections, 1);
	await closeGroup(group);
});
