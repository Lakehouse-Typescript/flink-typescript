import type { Duplex } from "node:stream";
import { createHash } from "node:crypto";
import { deserialize, serialize } from "node:v8";
import {
	CheckpointTransferReceiver,
	checkpointTransferHeaderBytes,
	checkpointTransferPartBytes,
	isCheckpointTransferMessage,
	maxCheckpointTransferBytes,
} from "./checkpoint-transfer.js";
import type { StreamCheckpointBarrier } from "./types.js";

const defaultMaxFrameBytes = 64 * 1024 * 1024;
const defaultHeartbeatTimeoutFactor = 6;
const defaultGracefulCloseTimeoutMs = 5_000;
const frameHeaderBytes = 5;

/** Version of the framed worker network protocol spoken by this build. */
export const WORKER_NETWORK_PROTOCOL_VERSION = 4;

/**
 * Frame kinds. Every frame is a 4-byte big-endian payload length, one kind
 * byte, and the payload. Protocol version 1 frames had no kind byte, so their
 * fifth byte is the v8 serializer's version tag (0xff).
 */
const heartbeatFrame = 0;
const jsonFrame = 1;
const structuredFrame = 2;
const checkpointStartFrame = 3;
const checkpointPartFrame = 4;
const legacyStructuredFrameTag = 0xff;

/** Options for a {@link WorkerSocketChannel}. */
export interface WorkerSocketChannelOptions {
	/** Largest frame payload, in bytes, once authenticated. Defaults to 64 MiB. */
	readonly maxFrameBytes?: number;
	/**
	 * Largest frame payload, in bytes, before authentication. Defaults to
	 * `maxFrameBytes` and must not exceed it.
	 */
	readonly maxUnauthenticatedFrameBytes?: number;
	/**
	 * Unauthenticated channels exchange only JSON frames. Structured (v8)
	 * frames are accepted after `markAuthenticated()`. Defaults to `true`.
	 */
	readonly initiallyAuthenticated?: boolean;
	/** Send a heartbeat this often once authenticated. Disabled when omitted. */
	readonly heartbeatIntervalMs?: number;
	/**
	 * Close the channel when an authenticated peer sends nothing for this
	 * long. Defaults to six heartbeat intervals.
	 */
	readonly heartbeatTimeoutMs?: number;
	/**
	 * Message sent in protocol version 1 framing to a peer that speaks only
	 * that version, before the channel closes.
	 */
	readonly legacyPeerRejection?: unknown;
}

/** Carries structured worker messages over a framed byte stream. */
export class WorkerSocketChannel<TMessage> {
	private readonly maxFrameBytes: number;
	private readonly maxUnauthenticatedFrameBytes: number;
	private readonly heartbeatIntervalMs: number | undefined;
	private readonly heartbeatTimeoutMs: number | undefined;
	private readonly legacyPeerRejection: unknown;
	private authenticated: boolean;
	private readonly messageListeners = new Set<
		(message: TMessage) => void | Promise<void>
	>();
	private readonly closeListeners = new Set<(error: Error) => void>();
	private readonly pendingWrites = new Set<{
		readonly reject: (error: Error) => void;
	}>();
	private closing: Error | undefined;
	private readonly sends = new Set<Promise<void>>();
	private outgoingTransfer: Promise<void> | undefined;
	private incomingTransfer: Promise<void> | undefined;
	private readonly checkpointReceiver = new CheckpointTransferReceiver();
	private receivingFragment = false;
	private chunks: Buffer[] = [];
	private chunkOffset = 0;
	private bufferedBytes = 0;
	private closed = false;
	private failure: Error | undefined;
	private heartbeatTimer: NodeJS.Timeout | undefined;
	private lastReceivedAt = performance.now();

	/**
	 * Start reading frames from `socket` and enable TCP keepalive on it. An
	 * authenticated channel starts its heartbeat at once.
	 *
	 * @throws RangeError if a frame size or heartbeat setting is invalid.
	 */
	constructor(
		private readonly socket: Duplex,
		options: WorkerSocketChannelOptions = {},
	) {
		this.maxFrameBytes = options.maxFrameBytes ?? defaultMaxFrameBytes;
		if (!Number.isSafeInteger(this.maxFrameBytes) || this.maxFrameBytes < 1) {
			throw new RangeError(
				"Maximum worker frame size must be a positive safe integer",
			);
		}
		this.maxUnauthenticatedFrameBytes =
			options.maxUnauthenticatedFrameBytes ?? this.maxFrameBytes;
		if (
			!Number.isSafeInteger(this.maxUnauthenticatedFrameBytes) ||
			this.maxUnauthenticatedFrameBytes < 1 ||
			this.maxUnauthenticatedFrameBytes > this.maxFrameBytes
		) {
			throw new RangeError(
				"Maximum unauthenticated worker frame size must be a positive safe integer no greater than the maximum frame size",
			);
		}
		[this.heartbeatIntervalMs, this.heartbeatTimeoutMs] =
			resolveHeartbeat(options);
		this.legacyPeerRejection = options.legacyPeerRejection;
		this.authenticated = options.initiallyAuthenticated ?? true;
		enableKeepAlive(socket);
		socket.on("data", (chunk: Buffer) => this.read(chunk));
		socket.on("error", (error: Error) => this.fail(error));
		socket.on("close", () =>
			this.fail(new Error("Worker network connection closed")),
		);
		if (this.authenticated) this.startHeartbeat();
	}

	/**
	 * Call `listener` with each decoded message, and return a function that
	 * removes it. A listener that throws or rejects closes the channel.
	 *
	 * @throws The channel's failure if it is already closed.
	 */
	onMessage(listener: (message: TMessage) => void | Promise<void>): () => void {
		if (this.closed) {
			throw this.failure!;
		}
		this.messageListeners.add(listener);
		return () => this.messageListeners.delete(listener);
	}

	/**
	 * Call `listener` once with the reason when the channel closes, at once if
	 * it is already closed, and return a function that removes it.
	 */
	onClose(listener: (error: Error) => void): () => void {
		if (this.closed) {
			try {
				listener(this.failure!);
			} catch {
				// Close notifications must not interrupt channel cleanup.
			}
			return () => {};
		}
		this.closeListeners.add(listener);
		return () => this.closeListeners.delete(listener);
	}

	/** Switch from JSON registration frames to structured frames. */
	markAuthenticated(): void {
		if (this.closed) throw this.failure!;
		this.authenticated = true;
		this.startHeartbeat();
	}

	/**
	 * Send one message. Before authentication the message is encoded as JSON;
	 * afterwards it uses the v8 structured serializer.
	 */
	send(message: TMessage): Promise<void> {
		if (this.closing) return Promise.reject(this.closing);
		const sent = this.sendAccepted(message);
		this.sends.add(sent);
		const done = () => {
			this.sends.delete(sent);
		};
		void sent.then(done, done);
		return sent;
	}

	private sendAccepted(message: TMessage): Promise<void> {
		if (this.closed) {
			return Promise.reject(this.failure!);
		}
		if (this.outgoingTransfer)
			return this.outgoingTransfer.then(() => this.sendAccepted(message));
		let payload: Buffer;
		try {
			payload = this.authenticated ? serialize(message) : encodeJson(message);
		} catch (error) {
			return Promise.reject(asError(error));
		}
		const limit = this.authenticated
			? this.maxFrameBytes
			: this.maxUnauthenticatedFrameBytes;
		if (payload.byteLength === 0 || payload.byteLength > limit) {
			if (
				this.authenticated &&
				limit > checkpointTransferHeaderBytes &&
				payload.byteLength <= maxCheckpointTransferBytes &&
				isCheckpointTransferMessage(message)
			) {
				const transfer = this.sendCheckpointTransfer(payload);
				this.outgoingTransfer = transfer;
				void transfer.then(
					() => {
						this.outgoingTransfer = undefined;
					},
					(error: unknown) => {
						this.outgoingTransfer = undefined;
						this.close(error);
					},
				);
				return transfer;
			}
			return Promise.reject(
				new WorkerFrameSizeError(
					payload.byteLength,
					limit,
					this.authenticated
						? "; raise maxFrameBytes to send larger messages"
						: "",
				),
			);
		}
		return this.writeFrame(
			this.authenticated ? structuredFrame : jsonFrame,
			payload,
		);
	}

	private async sendCheckpointTransfer(payload: Buffer): Promise<void> {
		const partBytes = Math.min(this.maxFrameBytes, checkpointTransferPartBytes);
		const header = Buffer.allocUnsafe(checkpointTransferHeaderBytes);
		header.writeBigUInt64BE(BigInt(payload.length));
		createHash("sha256").update(payload).digest().copy(header, 8);
		const firstBytes = partBytes - header.length;
		await this.writeFrame(
			checkpointStartFrame,
			Buffer.concat([header, payload.subarray(0, firstBytes)]),
		);
		for (let offset = firstBytes; offset < payload.length; offset += partBytes)
			await this.writeFrame(
				checkpointPartFrame,
				payload.subarray(offset, offset + partBytes),
			);
	}

	/**
	 * Close the channel at once with `error`: reject pending sends, notify the
	 * close listeners, and destroy the socket. Does nothing if already closed.
	 */
	close(error: unknown = new Error("Worker network connection closed")): void {
		if (this.closed) return;
		this.fail(asError(error));
		this.socket.destroy();
	}

	/**
	 * Finish sending queued frames, then close. The socket is destroyed if the
	 * peer has not closed its side within `timeoutMs`.
	 */
	closeGracefully(
		error: unknown = new Error("Worker network connection closed"),
		timeoutMs = defaultGracefulCloseTimeoutMs,
	): void {
		if (this.closed || this.closing) return;
		const reason = asError(error);
		this.closing = reason;
		const socket = this.socket;
		const timer = setTimeout(() => {
			if (!this.closed) this.fail(reason);
			socket.destroy();
		}, timeoutMs);
		timer.unref?.();
		socket.once("close", () => clearTimeout(timer));
		const finish = () => {
			if (this.closed) return;
			this.fail(reason);
			socket.end();
		};
		if (!this.sends.size) finish();
		else void Promise.allSettled(this.sends).then(finish);
	}

	private writeFrame(kind: number, payload: Buffer): Promise<void> {
		const header = Buffer.allocUnsafe(frameHeaderBytes);
		header.writeUInt32BE(payload.byteLength, 0);
		header.writeUInt8(kind, 4);
		return new Promise<void>((resolve, reject) => {
			const pending = { reject: (error: Error) => reject(error) };
			this.pendingWrites.add(pending);
			let corked = false;
			try {
				this.socket.cork();
				corked = true;
				this.socket.write(header);
				this.socket.write(payload, (error?: Error | null) => {
					this.pendingWrites.delete(pending);
					if (error) reject(error);
					else if (this.closed) {
						reject(this.failure!);
					} else resolve();
				});
				this.socket.uncork();
				corked = false;
			} catch (error) {
				if (corked) {
					try {
						this.socket.uncork();
					} catch {
						// Preserve the write error after releasing the cork.
					}
				}
				this.pendingWrites.delete(pending);
				reject(asError(error));
			}
		});
	}

	private startHeartbeat(): void {
		if (this.heartbeatIntervalMs === undefined || this.heartbeatTimer) return;
		this.lastReceivedAt = performance.now();
		this.heartbeatTimer = setInterval(
			() => this.beat(),
			this.heartbeatIntervalMs,
		);
		this.heartbeatTimer.unref();
	}

	private beat(): void {
		const silentMs = performance.now() - this.lastReceivedAt;
		if (silentMs >= this.heartbeatTimeoutMs!) {
			this.close(
				new Error(
					`Worker network peer sent nothing for ${this.heartbeatTimeoutMs} ms; ` +
						"the connection is considered dead",
				),
			);
			return;
		}
		void this.writeFrame(heartbeatFrame, Buffer.alloc(0)).catch(() => {});
	}

	private read(chunk: Buffer): void {
		if (this.closed || chunk.byteLength === 0) return;
		this.lastReceivedAt = performance.now();
		this.chunks.push(chunk);
		this.bufferedBytes += chunk.byteLength;
		this.drainFrames();
	}

	private drainFrames(): void {
		while (
			!this.closed &&
			!this.receivingFragment &&
			this.bufferedBytes >= frameHeaderBytes
		) {
			const header = this.peekHeader();
			const length = header.readUInt32BE(0);
			const kind = header.readUInt8(4);
			const problem = this.validateFrame(kind, length);
			if (problem) {
				this.rejectFrame(kind, problem);
				return;
			}
			if (
				this.checkpointReceiver.active &&
				kind !== checkpointPartFrame &&
				kind !== heartbeatFrame
			) {
				this.close(
					new Error("Worker sent a message during a checkpoint transfer"),
				);
				return;
			}
			if (this.bufferedBytes < length + frameHeaderBytes) return;
			this.readBytes(frameHeaderBytes);
			const payload = this.readBytes(length);
			if (kind === checkpointStartFrame || kind === checkpointPartFrame) {
				this.receiveCheckpointFragment(kind, payload);
			} else if (kind !== heartbeatFrame) this.receiveFrame(kind, payload);
		}
	}

	private receiveCheckpointFragment(kind: number, payload: Buffer): void {
		this.receivingFragment = true;
		this.socket.pause();
		const task =
			kind === checkpointStartFrame
				? this.checkpointReceiver.start(payload)
				: this.checkpointReceiver.part(payload);
		this.incomingTransfer = task.then((bytes) => {
			if (bytes && !this.closed)
				this.receiveFrame(structuredFrame, bytes, true);
		});
		void this.incomingTransfer.then(
			() => {
				this.receivingFragment = false;
				if (this.closed) return;
				this.drainFrames();
				if (!this.receivingFragment) this.socket.resume();
			},
			(error: unknown) => this.close(error),
		);
	}

	private validateFrame(kind: number, length: number): string | undefined {
		if (kind === legacyStructuredFrameTag) {
			return (
				"Worker peer uses network protocol version 1; this worker requires " +
				`protocol version ${WORKER_NETWORK_PROTOCOL_VERSION}`
			);
		}
		if (kind === heartbeatFrame) {
			return this.authenticated && length === 0
				? undefined
				: `Worker message frame has invalid size ${length}`;
		}
		if (
			kind !== jsonFrame &&
			kind !== structuredFrame &&
			kind !== checkpointStartFrame &&
			kind !== checkpointPartFrame
		) {
			return `Worker message frame has unknown kind ${kind}`;
		}
		if (this.authenticated !== (kind !== jsonFrame)) {
			return this.authenticated
				? "Worker peer sent a registration frame after authentication"
				: "Worker peer sent a structured frame before authentication";
		}
		const maxFrameBytes = this.authenticated
			? this.maxFrameBytes
			: this.maxUnauthenticatedFrameBytes;
		if (length === 0 || length > maxFrameBytes) {
			return `Worker message frame has invalid size ${length}`;
		}
		return undefined;
	}

	private rejectFrame(kind: number, problem: string): void {
		const error = new Error(problem);
		if (
			kind === legacyStructuredFrameTag &&
			this.legacyPeerRejection !== undefined
		) {
			const payload = serialize(this.legacyPeerRejection);
			const frame = Buffer.allocUnsafe(payload.byteLength + 4);
			frame.writeUInt32BE(payload.byteLength, 0);
			payload.copy(frame, 4);
			this.socket.write(frame);
			this.closeGracefully(error);
			return;
		}
		this.close(error);
	}

	private receiveFrame(
		kind: number,
		payload: Buffer,
		checkpointOnly = false,
	): void {
		let message: TMessage;
		try {
			message =
				kind === jsonFrame
					? decodeJson<TMessage>(payload)
					: (deserialize(payload) as TMessage);
		} catch (error) {
			this.close(
				new Error(`Could not decode worker message: ${asError(error).message}`),
			);
			return;
		}
		if (checkpointOnly && !isCheckpointTransferMessage(message)) {
			this.close(new Error("Invalid checkpoint transfer message"));
			return;
		}
		if (kind === jsonFrame) {
			// Registration frames are dispatched synchronously so a listener can
			// authenticate the channel before the next frame is decoded.
			for (const listener of this.messageListeners) {
				try {
					void Promise.resolve(listener(message)).catch((error) =>
						this.close(error),
					);
				} catch (error) {
					this.close(error);
				}
			}
			return;
		}
		for (const listener of this.messageListeners) {
			void Promise.resolve()
				.then(() => listener(message))
				.catch((error) => this.close(error));
		}
	}

	private peekHeader(): Buffer {
		const header = Buffer.allocUnsafe(frameHeaderBytes);
		let bytesRead = 0;
		let chunkIndex = 0;
		let offset = this.chunkOffset;
		while (bytesRead < frameHeaderBytes) {
			const chunk = this.chunks[chunkIndex]!;
			const available = chunk.byteLength - offset;
			const count = Math.min(frameHeaderBytes - bytesRead, available);
			chunk.copy(header, bytesRead, offset, offset + count);
			bytesRead += count;
			chunkIndex += 1;
			offset = 0;
		}
		return header;
	}

	private readBytes(length: number): Buffer {
		if (length === 0) return Buffer.alloc(0);
		const first = this.chunks[0]!;
		const firstAvailable = first.byteLength - this.chunkOffset;
		let result: Buffer;
		if (firstAvailable >= length) {
			result = first.subarray(this.chunkOffset, this.chunkOffset + length);
			this.chunkOffset += length;
			if (this.chunkOffset === first.byteLength) {
				this.chunks.shift();
				this.chunkOffset = 0;
			}
		} else {
			result = Buffer.allocUnsafe(length);
			let bytesRead = 0;
			while (bytesRead < length) {
				const chunk = this.chunks[0]!;
				const available = chunk.byteLength - this.chunkOffset;
				const count = Math.min(length - bytesRead, available);
				chunk.copy(
					result,
					bytesRead,
					this.chunkOffset,
					this.chunkOffset + count,
				);
				bytesRead += count;
				this.chunkOffset += count;
				if (this.chunkOffset === chunk.byteLength) {
					this.chunks.shift();
					this.chunkOffset = 0;
				}
			}
		}
		this.bufferedBytes -= length;
		return result;
	}

	private fail(error: Error): void {
		if (this.closed) return;
		this.closed = true;
		this.failure = error;
		// A fragment may still be creating or writing its temporary file.
		void Promise.resolve(this.incomingTransfer)
			.catch(() => {})
			.then(() => this.checkpointReceiver.close())
			.catch(() => {});
		clearInterval(this.heartbeatTimer);
		this.chunks = [];
		this.chunkOffset = 0;
		this.bufferedBytes = 0;
		for (const pending of this.pendingWrites) pending.reject(error);
		this.pendingWrites.clear();
		for (const listener of this.closeListeners) {
			try {
				listener(error);
			} catch {
				// Close notifications must not interrupt channel cleanup.
			}
		}
		this.closeListeners.clear();
		this.messageListeners.clear();
	}
}

/**
 * @internal Rejects a message that is larger than a channel's frame limit.
 * Nothing of the message has been written when it is thrown.
 */
export class WorkerFrameSizeError extends RangeError {
	constructor(
		readonly messageBytes: number,
		readonly maxFrameBytes: number,
		hint = "",
	) {
		super(
			`Worker message is ${messageBytes} bytes; maximum frame size is ` +
				`${maxFrameBytes}${hint}`,
		);
	}
}

/**
 * @internal Explains checkpoint state that does not fit a frame. It names
 * the checkpoint, the largest states the barrier carries, with the
 * operator behind each where `describeStateKey` knows it, and the
 * `maxFrameBytes` option that raises the limit.
 */
export function oversizedCheckpointError(
	frameError: WorkerFrameSizeError,
	barrier: StreamCheckpointBarrier,
	route: string,
	describeStateKey?: (stateKey: string) => string | undefined,
): RangeError {
	const largest = [...barrier.states]
		.map(([stateKey, state]) => ({ stateKey, bytes: encodedSize(state) }))
		.sort((left, right) => right.bytes - left.bytes)
		.slice(0, 3)
		.map(({ stateKey, bytes }) => {
			const operator = describeStateKey?.(stateKey);
			return `${stateKey}${operator === undefined ? "" : ` of ${operator}`}, ${bytes} bytes`;
		});
	return new RangeError(
		`Checkpoint ${barrier.checkpointId} state does not fit a worker network frame: ` +
			`${route} is ${frameError.messageBytes} bytes, over the maxFrameBytes ` +
			`limit of ${frameError.maxFrameBytes} bytes. ` +
			(largest.length === 0 ? "" : `Largest states: ${largest.join("; ")}. `) +
			"Raise maxFrameBytes in the startRemoteWorkerGroup() options to send " +
			"larger checkpoint state between workers.",
		{ cause: frameError },
	);
}

function encodedSize(value: unknown): number {
	try {
		return serialize(value).byteLength;
	} catch {
		return 0;
	}
}

function resolveHeartbeat(
	options: WorkerSocketChannelOptions,
): [number | undefined, number | undefined] {
	const interval = options.heartbeatIntervalMs;
	if (interval === undefined) {
		if (options.heartbeatTimeoutMs !== undefined) {
			throw new RangeError(
				"A worker heartbeat timeout requires a heartbeat interval",
			);
		}
		return [undefined, undefined];
	}
	if (!Number.isSafeInteger(interval) || interval < 1) {
		throw new RangeError(
			"Worker heartbeat interval must be a positive safe integer",
		);
	}
	const timeout =
		options.heartbeatTimeoutMs ?? interval * defaultHeartbeatTimeoutFactor;
	if (!Number.isSafeInteger(timeout) || timeout <= interval) {
		throw new RangeError(
			"Worker heartbeat timeout must be a safe integer greater than the interval",
		);
	}
	return [interval, timeout];
}

function enableKeepAlive(socket: Duplex): void {
	const keepAlive = (socket as { setKeepAlive?: (enable: boolean) => void })
		.setKeepAlive;
	if (typeof keepAlive !== "function") return;
	try {
		keepAlive.call(socket, true);
	} catch {
		// Keepalive is advisory; heartbeats still detect silent peers.
	}
}

function encodeJson(message: unknown): Buffer {
	const text = JSON.stringify(message);
	if (text === undefined) {
		throw new TypeError("Registration messages must be JSON values");
	}
	return Buffer.from(text, "utf8");
}

function decodeJson<TMessage>(payload: Buffer): TMessage {
	const value: unknown = JSON.parse(payload.toString("utf8"));
	if (!value || typeof value !== "object" || Array.isArray(value)) {
		throw new TypeError("registration frames must contain a JSON object");
	}
	return value as TMessage;
}

function asError(error: unknown): Error {
	return error instanceof Error ? error : new Error(String(error));
}
