import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import test from "node:test";
import { Duplex, PassThrough } from "node:stream";
import { deserialize, serialize } from "node:v8";
import { WorkerSocketChannel } from "../dist/stream/worker-network.js";

function frame(value) {
	const payload = serialize(value);
	const header = Buffer.alloc(4);
	header.writeUInt32BE(payload.byteLength);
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
	await assert.rejects(channel.send(() => {}));
	const firstListener = () => {};
	const removeMessage = channel.onMessage(firstListener);
	removeMessage();
	socket.push(Buffer.from([0, 0, 0, 0]));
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
	const header = Buffer.alloc(4);
	header.writeUInt32BE(5);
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
	decodeSocket.push(
		Buffer.concat([Buffer.from([0, 0, 0, 1]), Buffer.from([255])]),
	);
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
		write(_frame, callback) {
			callback(new Error("write callback failed"));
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

		write(_frame, callback) {
			this.callback = callback;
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
