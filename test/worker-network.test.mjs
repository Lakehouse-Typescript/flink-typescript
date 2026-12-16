import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import test from "node:test";
import { Duplex, PassThrough } from "node:stream";
import { deserialize, serialize } from "node:v8";
import { WorkerSocketChannel } from "../dist/stream/worker-network.js";

function frame(value, kind = 2) {
	const payload =
		kind === 1 ? Buffer.from(JSON.stringify(value)) : serialize(value);
	const header = Buffer.alloc(5);
	header.writeUInt32BE(payload.byteLength);
	header.writeUInt8(kind, 4);
	return Buffer.concat([header, payload]);
}

function tick() {
	return new Promise((resolve) => setImmediate(resolve));
}

class LinkedSocket extends Duplex {
	peer;

	_read() {}

	_write(chunk, _encoding, callback) {
		this.peer.push(Buffer.from(chunk));
		callback();
	}

	_destroy(error, callback) {
		callback(error);
	}
}

test("worker socket channels send messages and read fragmented or coalesced frames", async () => {
	const leftSocket = new LinkedSocket();
	const rightSocket = new LinkedSocket();
	leftSocket.peer = rightSocket;
	rightSocket.peer = leftSocket;
	const left = new WorkerSocketChannel(leftSocket);
	const right = new WorkerSocketChannel(rightSocket);
	const received = [];
	right.onMessage((message) => received.push(message));
	await left.send({ type: "record", value: 1 });
	await left.send({ type: "record", value: 2 });
	await tick();
	assert.deepEqual(received, [
		{ type: "record", value: 1 },
		{ type: "record", value: 2 },
	]);

	const inputSocket = new PassThrough();
	const input = new WorkerSocketChannel(inputSocket);
	const framed = [];
	input.onMessage((message) => framed.push(message));
	const first = frame({ id: 1 });
	const second = frame({ id: 2 });
	inputSocket.push(first.subarray(0, 2));
	inputSocket.push(first.subarray(2, 7));
	inputSocket.push(Buffer.concat([first.subarray(7), second]));
	await tick();
	assert.deepEqual(framed, [{ id: 1 }, { id: 2 }]);
	assert.deepEqual(deserialize(serialize({ compatible: true })), {
		compatible: true,
	});
	left.close();
	right.close();
	input.close();
});

test("worker socket channels deliver the final frame before graceful close", async () => {
	const leftSocket = new LinkedSocket();
	const rightSocket = new LinkedSocket();
	leftSocket.peer = rightSocket;
	rightSocket.peer = leftSocket;
	const left = new WorkerSocketChannel(leftSocket);
	const right = new WorkerSocketChannel(rightSocket);
	let received;
	right.onMessage((message) => {
		received = message;
	});

	await left.send({ type: "failed", error: "job cancelled" });
	left.closeGracefully();
	await tick();

	assert.deepEqual(received, { type: "failed", error: "job cancelled" });
	left.close();
	right.close();
});

test("worker socket channels validate frames, listener lifecycle, and close errors", async () => {
	assert.throws(
		() => new WorkerSocketChannel(new PassThrough(), { maxFrameBytes: 0 }),
		/positive safe integer/u,
	);
	assert.throws(
		() => new WorkerSocketChannel(new PassThrough(), { maxFrameBytes: 1.5 }),
		/positive safe integer/u,
	);
	assert.throws(
		() =>
			new WorkerSocketChannel(new PassThrough(), {
				maxFrameBytes: 8,
				maxUnauthenticatedFrameBytes: 9,
			}),
		/no greater than the maximum frame size/u,
	);

	const socket = new PassThrough();
	const channel = new WorkerSocketChannel(socket, { maxFrameBytes: 8 });
	const closes = [];
	const removeClose = channel.onClose((error) => closes.push(error.message));
	await assert.rejects(
		channel.send({ tooLarge: "payload" }),
		/maximum frame size/u,
	);
	await assert.rejects(
		channel.send(() => {}),
		/could not be cloned/u,
	);
	const firstListener = () => {};
	const removeMessage = channel.onMessage(firstListener);
	removeMessage();
	socket.push(Buffer.from([0, 0, 0, 0, 2]));
	await tick();
	assert.deepEqual(closes, ["Worker message frame has invalid size 0"]);
	assert.throws(
		() => channel.onMessage(() => {}),
		/Worker message frame has invalid size 0/u,
	);
	let closedImmediately;
	const removeClosedListener = channel.onClose((error) => {
		closedImmediately = error.message;
	});
	assert.equal(closedImmediately, "Worker message frame has invalid size 0");
	removeClosedListener();
	removeClose();
});

test("worker socket channels cap frames until authentication succeeds", async () => {
	const rejectedSocket = new PassThrough();
	const rejected = new WorkerSocketChannel(rejectedSocket, {
		maxFrameBytes: 1024,
		maxUnauthenticatedFrameBytes: 4,
		initiallyAuthenticated: false,
	});
	const close = new Promise((resolve) => rejected.onClose(resolve));
	const messages = [];
	rejected.onMessage((message) => messages.push(message));
	const header = Buffer.alloc(5);
	header.writeUInt32BE(5);
	header.writeUInt8(1, 4);
	rejectedSocket.push(header);
	assert.match((await close).message, /invalid size 5/u);
	assert.deepEqual(messages, []);

	const acceptedSocket = new PassThrough();
	const accepted = new WorkerSocketChannel(acceptedSocket, {
		maxFrameBytes: 1024,
		maxUnauthenticatedFrameBytes: 4,
		initiallyAuthenticated: false,
	});
	const received = new Promise((resolve) => accepted.onMessage(resolve));
	accepted.markAuthenticated();
	acceptedSocket.push(frame({ value: "registered" }));
	assert.deepEqual(await received, { value: "registered" });
	accepted.close();
});

test("worker socket channels surface decode, write, and listener failures", async () => {
	const decodeSocket = new PassThrough();
	const decode = new WorkerSocketChannel(decodeSocket);
	const decodeFailure = new Promise((resolve) =>
		decode.onClose((error) => resolve(error)),
	);
	decodeSocket.push(Buffer.from([0, 0, 0, 1, 2, 255]));
	assert.match(
		(await decodeFailure).message,
		/Could not decode worker message/u,
	);

	class StallingSocket extends Duplex {
		_read() {}
		_write(_chunk, _encoding, _callback) {}
		_destroy(error, callback) {
			callback(error);
		}
	}
	const stallingSocket = new StallingSocket();
	const stalling = new WorkerSocketChannel(stallingSocket);
	const pendingWrite = stalling.send({ value: 1 });
	const failure = new Error("link lost");
	stalling.close(failure);
	await assert.rejects(pendingWrite, /link lost/u);

	const throwingSocket = new PassThrough();
	throwingSocket.write = () => {
		throw new Error("write threw");
	};
	const throwing = new WorkerSocketChannel(throwingSocket);
	await assert.rejects(throwing.send({ value: 2 }), /write threw/u);

	const closeNotifications = [];
	const notificationChannel = new WorkerSocketChannel(new PassThrough());
	notificationChannel.onClose(() => {
		throw new Error("listener threw");
	});
	notificationChannel.onClose(() => closeNotifications.push("continued"));
	notificationChannel.close(new Error("close after listener registration"));
	assert.deepEqual(closeNotifications, ["continued"]);

	const listenerSocket = new PassThrough();
	const listenerChannel = new WorkerSocketChannel(listenerSocket);
	const listenerFailure = new Promise((resolve) =>
		listenerChannel.onClose((error) => resolve(error)),
	);
	listenerChannel.onMessage(() => {
		throw new Error("consumer failed");
	});
	listenerSocket.push(frame({ value: 3 }));
	assert.match((await listenerFailure).message, /consumer failed/u);

	const stringFailureSocket = new PassThrough();
	const stringFailureChannel = new WorkerSocketChannel(stringFailureSocket);
	const stringFailure = new Promise((resolve) =>
		stringFailureChannel.onClose(resolve),
	);
	stringFailureChannel.onMessage(() => {
		throw "consumer rejected";
	});
	stringFailureSocket.push(frame({ value: 4 }));
	assert.match((await stringFailure).message, /consumer rejected/u);
});

test("worker socket channels reject socket write callback errors", async () => {
	class CallbackErrorSocket extends EventEmitter {
		cork() {}
		uncork() {}

		write(_frame, callback) {
			callback?.(new Error("write callback failed"));
			return true;
		}

		destroy() {}
	}

	const socket = new CallbackErrorSocket();
	const channel = new WorkerSocketChannel(socket);
	await assert.rejects(channel.send({ value: 6 }), /write callback failed/u);
});

test("worker socket channels reject writes that finish after close", async () => {
	class DelayedWriteSocket extends EventEmitter {
		callback;
		destroyed = false;
		cork() {}
		uncork() {}

		write(_frame, callback) {
			if (callback) this.callback = callback;
			return true;
		}

		destroy() {
			this.destroyed = true;
		}
	}

	const socket = new DelayedWriteSocket();
	const channel = new WorkerSocketChannel(socket);
	const write = channel.send({ value: 5 });
	channel.close(new Error("closed before write callback"));
	socket.callback(null);
	await assert.rejects(write, /closed before write callback/u);
	assert.equal(socket.destroyed, true);
});

test("worker socket channels ignore empty data chunks", () => {
	const socket = new PassThrough();
	const channel = new WorkerSocketChannel(socket);
	const closed = [];
	channel.onClose((error) => closed.push(error));
	socket.emit("data", Buffer.alloc(0));
	assert.deepEqual(closed, []);
	channel.close();
});

function linkedPair(leftOptions = {}, rightOptions = {}) {
	const leftSocket = new LinkedSocket();
	const rightSocket = new LinkedSocket();
	leftSocket.peer = rightSocket;
	rightSocket.peer = leftSocket;
	return [
		new WorkerSocketChannel(leftSocket, leftOptions),
		new WorkerSocketChannel(rightSocket, rightOptions),
	];
}

test("worker socket channels exchange JSON registration frames before authentication", async () => {
	const [left, right] = linkedPair(
		{ initiallyAuthenticated: false },
		{ initiallyAuthenticated: false },
	);
	const received = [];
	right.onMessage((message) => {
		received.push(message);
		// Registration listeners run synchronously, so the switch applies
		// before the structured frame that follows in the same chunk.
		if (message.type === "register") right.markAuthenticated();
	});
	const registration = left.send({ type: "register", workerId: "w" });
	left.markAuthenticated();
	await registration;
	await left.send({ type: "structured", value: 10n });
	await tick();
	assert.deepEqual(received, [
		{ type: "register", workerId: "w" },
		{ type: "structured", value: 10n },
	]);
	left.close();
	right.close();

	const [jsonSender, jsonReceiver] = linkedPair({
		initiallyAuthenticated: false,
	});
	await assert.rejects(jsonSender.send({ value: 1n }), /BigInt/u);
	await assert.rejects(
		jsonSender.send(undefined),
		/Registration messages must be JSON values/u,
	);
	jsonSender.close();
	jsonReceiver.close();
});

test("worker socket channels reject frames that do not match the authentication state", async () => {
	const legacyKind = frame({ value: 1 }, 1);
	legacyKind.writeUInt8(0xff, 4);
	const cases = [
		[false, frame({ value: 1 }), /structured frame before authentication/u],
		[true, frame({ value: 1 }, 1), /registration frame after authentication/u],
		[
			false,
			frame([1, 2], 1),
			/registration frames must contain a JSON object/u,
		],
		[false, Buffer.from([0, 0, 0, 1, 1, 0x7b]), /Could not decode/u],
		[false, Buffer.from([0, 0, 0, 0, 0]), /invalid size 0/u],
		[true, Buffer.from([0, 0, 0, 1, 0, 0]), /invalid size 1/u],
		[true, Buffer.from([0, 0, 0, 1, 7, 0]), /unknown kind 7/u],
		[true, legacyKind, /protocol version 1/u],
	];
	for (const [authenticated, bytes, expected] of cases) {
		const socket = new PassThrough();
		const channel = new WorkerSocketChannel(socket, {
			initiallyAuthenticated: authenticated,
		});
		const closed = new Promise((resolve) => channel.onClose(resolve));
		channel.onMessage(() => {});
		socket.push(bytes);
		assert.match((await closed).message, expected);
	}

	const throwingSocket = new PassThrough();
	const throwing = new WorkerSocketChannel(throwingSocket, {
		initiallyAuthenticated: false,
	});
	const throwingClosed = new Promise((resolve) => throwing.onClose(resolve));
	throwing.onMessage(() => {
		throw new Error("registration listener failed");
	});
	throwingSocket.push(frame({ type: "register" }, 1));
	assert.match((await throwingClosed).message, /registration listener failed/u);

	const rejectingSocket = new PassThrough();
	const rejecting = new WorkerSocketChannel(rejectingSocket, {
		initiallyAuthenticated: false,
	});
	const rejectingClosed = new Promise((resolve) => rejecting.onClose(resolve));
	rejecting.onMessage(async () => {
		throw new Error("async registration listener failed");
	});
	rejectingSocket.push(frame({ type: "register" }, 1));
	assert.match(
		(await rejectingClosed).message,
		/async registration listener failed/u,
	);
});

test("worker socket channels answer protocol version 1 peers in their framing", async () => {
	const socket = new PassThrough();
	const written = [];
	socket.write = (chunk, callback) => {
		written.push(Buffer.from(chunk));
		callback?.();
		return true;
	};
	const channel = new WorkerSocketChannel(socket, {
		initiallyAuthenticated: false,
		legacyPeerRejection: { type: "remote-rejected", reason: "upgrade" },
	});
	const closed = new Promise((resolve) => channel.onClose(resolve));
	const legacyPayload = serialize({ type: "remote-register" });
	const legacyFrame = Buffer.alloc(4 + legacyPayload.byteLength);
	legacyFrame.writeUInt32BE(legacyPayload.byteLength);
	legacyPayload.copy(legacyFrame, 4);
	socket.push(legacyFrame);
	assert.match((await closed).message, /protocol version 1/u);
	const reply = written[0];
	assert.equal(reply.readUInt32BE(0), reply.byteLength - 4);
	assert.deepEqual(deserialize(reply.subarray(4)), {
		type: "remote-rejected",
		reason: "upgrade",
	});
	socket.destroy();
});

test("worker socket channels exchange heartbeats and close silent peers", async (t) => {
	// Fake sockets do not keep the event loop alive as real sockets do, and
	// the channel's own timers are unreferenced.
	const keepAlive = setInterval(() => {}, 1_000);
	t.after(() => clearInterval(keepAlive));
	assert.throws(
		() => new WorkerSocketChannel(new PassThrough(), { heartbeatTimeoutMs: 5 }),
		/requires a heartbeat interval/u,
	);
	assert.throws(
		() =>
			new WorkerSocketChannel(new PassThrough(), { heartbeatIntervalMs: 0 }),
		/heartbeat interval must be a positive safe integer/u,
	);
	assert.throws(
		() =>
			new WorkerSocketChannel(new PassThrough(), {
				heartbeatIntervalMs: 10,
				heartbeatTimeoutMs: 10,
			}),
		/greater than the interval/u,
	);

	// Heartbeats keep the pair alive past the timeout. The timeout leaves
	// room for event-loop stalls on a loaded machine.
	const [left, right] = linkedPair(
		{ heartbeatIntervalMs: 20, heartbeatTimeoutMs: 300 },
		{ heartbeatIntervalMs: 20, heartbeatTimeoutMs: 300 },
	);
	const received = [];
	right.onMessage((message) => received.push(message));
	await new Promise((resolve) => setTimeout(resolve, 450));
	await left.send({ type: "still-alive" });
	await tick();
	assert.deepEqual(received, [{ type: "still-alive" }]);
	left.close();
	right.close();

	const silentSocket = new Duplex({
		read() {},
		write(_chunk, _encoding, callback) {
			callback();
		},
	});
	const started = performance.now();
	const silent = new WorkerSocketChannel(silentSocket, {
		heartbeatIntervalMs: 5,
	});
	const closed = await new Promise((resolve) => silent.onClose(resolve));
	assert.match(closed.message, /sent nothing for 30 ms/u);
	assert.ok(performance.now() - started >= 25);

	const pendingSocket = new PassThrough();
	const pending = new WorkerSocketChannel(pendingSocket, {
		initiallyAuthenticated: false,
		heartbeatIntervalMs: 5,
		heartbeatTimeoutMs: 10,
	});
	await new Promise((resolve) => setTimeout(resolve, 30));
	assert.doesNotThrow(() => pending.onMessage(() => {}));
	pending.close();
});

test("worker socket channels enable keepalive and bound graceful closes", async (t) => {
	// Fake sockets do not keep the event loop alive as real sockets do, and
	// the channel's own timers are unreferenced.
	const keepAlive = setInterval(() => {}, 1_000);
	t.after(() => clearInterval(keepAlive));
	class KeepAliveSocket extends EventEmitter {
		keepAlive = [];
		destroyed = false;
		ended = false;
		setKeepAlive(enable) {
			this.keepAlive.push(enable);
			if (this.keepAlive.length > 1) throw new Error("keepalive failed");
		}
		write(_frame, callback) {
			callback?.();
			return true;
		}
		end() {
			this.ended = true;
		}
		destroy() {
			this.destroyed = true;
			this.emit("close");
		}
	}
	const socket = new KeepAliveSocket();
	const channel = new WorkerSocketChannel(socket);
	assert.deepEqual(socket.keepAlive, [true]);
	assert.doesNotThrow(() => new WorkerSocketChannel(socket));
	channel.closeGracefully(new Error("closing"), 5);
	assert.equal(socket.ended, true);
	assert.equal(socket.destroyed, false);
	await new Promise((resolve) => setTimeout(resolve, 20));
	assert.equal(socket.destroyed, true);
	channel.closeGracefully();
});
