import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { access } from "node:fs/promises";
import { Duplex, PassThrough } from "node:stream";
import test from "node:test";
import { serialize } from "node:v8";
import {
	CheckpointTransferReceiver,
	checkpointTransferHeaderBytes,
	isCheckpointTransferMessage,
	maxCheckpointTransferBytes,
} from "../dist/stream/checkpoint-transfer.js";
import { WorkerSocketChannel } from "../dist/stream/worker-network.js";

class LinkedSocket extends Duplex {
	frames = [];
	_read() {}
	_write(chunk, _encoding, callback) {
		this.frames.push(Buffer.from(chunk));
		this.peer.push(Buffer.from(chunk));
		callback();
	}
}

function start(bytes, digest = createHash("sha256").update(bytes).digest()) {
	const header = Buffer.alloc(checkpointTransferHeaderBytes);
	header.writeBigUInt64BE(BigInt(bytes.length));
	digest.copy(header, 8);
	return Buffer.concat([header, bytes.subarray(0, 10)]);
}

function frame(kind, payload) {
	const header = Buffer.alloc(5);
	header.writeUInt32BE(payload.length);
	header[4] = kind;
	return Buffer.concat([header, payload]);
}

test("checkpoint transfers spool bounded frames and preserve message order", async () => {
	const a = new LinkedSocket();
	const b = new LinkedSocket();
	a.peer = b;
	b.peer = a;
	const sender = new WorkerSocketChannel(a, { maxFrameBytes: 1024 });
	const receiver = new WorkerSocketChannel(b, { maxFrameBytes: 1024 });
	const received = [];
	const delivered = new Promise((resolve) =>
		receiver.onMessage((message) => {
			received.push(message);
			if (received.length === 3) resolve();
		}),
	);
	const messages = [
		{
			type: "checkpoint-store-request",
			snapshot: { data: Buffer.alloc(8000, 1) },
		},
		{ type: "checkpoint-snapshot", snapshot: { data: Buffer.alloc(9000, 2) } },
		{ type: "ordinary" },
	];
	try {
		await Promise.all(messages.map((message) => sender.send(message)));
		await delivered;
		assert.deepEqual(received, messages);
		const headers = a.frames.filter((frame) => frame.length === 5);
		assert.ok(headers.some((frame) => frame[4] === 3));
		assert.ok(headers.some((frame) => frame[4] === 4));
		assert.ok(headers.every((frame) => frame.readUInt32BE() <= 1024));
		await assert.rejects(
			sender.send({ type: "ordinary", data: Buffer.alloc(2000) }),
			/maximum frame size/u,
		);
	} finally {
		sender.close();
		receiver.close();
	}
});

test("only checkpoint messages can use transfer frames", () => {
	for (const type of [
		"checkpoint-store-request",
		"checkpoint-snapshot",
		"checkpoint-ack-request",
		"checkpoint-commit-request",
		"checkpoint-commit-result",
	])
		assert.equal(isCheckpointTransferMessage({ type }), true);
	assert.equal(
		isCheckpointTransferMessage({ type: "schedule", recoverySnapshot: {} }),
		true,
	);
	assert.equal(isCheckpointTransferMessage({ type: "schedule" }), false);
	for (const type of ["exchange-publish", "exchange-deliver"]) {
		assert.equal(
			isCheckpointTransferMessage({
				type,
				payload: { kind: "element", element: { kind: "checkpoint" } },
			}),
			true,
		);
		for (const payload of [
			undefined,
			null,
			1,
			{ kind: "batch" },
			{ kind: "element", element: 1 },
			{ kind: "element", element: { value: 1 } },
		])
			assert.equal(isCheckpointTransferMessage({ type, payload }), false);
	}
	for (const value of [null, 1, {}, { type: "ordinary" }])
		assert.equal(isCheckpointTransferMessage(value), false);
});

test("checkpoint transfer receiver rejects invalid and corrupt data and removes its spool", async () => {
	const bytes = serialize({ type: "checkpoint-snapshot", snapshot: { a: 1 } });
	const receiver = new CheckpointTransferReceiver();
	await assert.rejects(
		receiver.part(Buffer.from([1])),
		/Invalid checkpoint transfer part/u,
	);
	await assert.rejects(
		receiver.start(Buffer.alloc(2)),
		/Invalid checkpoint transfer start/u,
	);
	const tooLarge = start(bytes);
	tooLarge.writeBigUInt64BE(BigInt(maxCheckpointTransferBytes) + 1n);
	await assert.rejects(
		receiver.start(tooLarge),
		/Invalid checkpoint transfer size/u,
	);
	await receiver.start(start(bytes, Buffer.alloc(32)));
	const directory = receiver.transfer.directory;
	await assert.rejects(
		receiver.start(start(bytes)),
		/Invalid checkpoint transfer start/u,
	);
	await assert.rejects(
		receiver.part(Buffer.alloc(bytes.length)),
		/exceeds its declared size/u,
	);
	await assert.rejects(receiver.part(bytes.subarray(10)), /checksum mismatch/u);
	await assert.rejects(access(directory));
	await receiver.close();
});

test("checkpoint fragment frames require authentication and valid ordering", async () => {
	const socket = new PassThrough();
	const channel = new WorkerSocketChannel(socket, { maxFrameBytes: 1024 });
	const failure = new Promise((resolve) => channel.onClose(resolve));
	const header = Buffer.alloc(5);
	header.writeUInt32BE(1);
	header[4] = 4;
	socket.push(Buffer.concat([header, Buffer.from([1])]));
	assert.match((await failure).message, /Invalid checkpoint transfer part/u);

	const unauthenticated = new PassThrough();
	const pending = new WorkerSocketChannel(unauthenticated, {
		initiallyAuthenticated: false,
	});
	const rejected = new Promise((resolve) => pending.onClose(resolve));
	unauthenticated.push(Buffer.concat([header, Buffer.from([1])]));
	assert.match((await rejected).message, /before authentication/u);
});

test("checkpoint transfers reject interleaved and non-checkpoint messages", async () => {
	for (const interleaved of [true, false]) {
		const socket = new PassThrough();
		const channel = new WorkerSocketChannel(socket, { maxFrameBytes: 1024 });
		const failure = new Promise((resolve) => channel.onClose(resolve));
		const bytes = serialize({ type: "ordinary", data: Buffer.alloc(100) });
		socket.push(frame(3, start(bytes)));
		socket.push(
			interleaved
				? frame(2, serialize({ type: "ordinary" }))
				: frame(4, bytes.subarray(10)),
		);
		assert.match(
			(await failure).message,
			interleaved
				? /during a checkpoint transfer/u
				: /Invalid checkpoint transfer message/u,
		);
	}
});
