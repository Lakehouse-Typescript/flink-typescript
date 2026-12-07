import type { Duplex } from "node:stream";
import { deserialize, serialize } from "node:v8";

const defaultMaxFrameBytes = 64 * 1024 * 1024;

export interface WorkerSocketChannelOptions {
	readonly maxFrameBytes?: number;
	readonly maxUnauthenticatedFrameBytes?: number;
	readonly initiallyAuthenticated?: boolean;
}

/** Carries structured worker messages over a framed byte stream. */
export class WorkerSocketChannel<TMessage> {
	private readonly maxFrameBytes: number;
	private readonly maxUnauthenticatedFrameBytes: number;
	private authenticated: boolean;
	private readonly messageListeners = new Set<
		(message: TMessage) => void | Promise<void>
	>();
	private readonly closeListeners = new Set<(error: Error) => void>();
	private readonly pendingWrites = new Set<{
		readonly reject: (error: Error) => void;
	}>();
	private chunks: Buffer[] = [];
	private chunkOffset = 0;
	private bufferedBytes = 0;
	private closed = false;
	private failure: Error | undefined;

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
		this.authenticated = options.initiallyAuthenticated ?? true;
		socket.on("data", (chunk: Buffer) => this.read(chunk));
		socket.on("error", (error: Error) => this.fail(error));
		socket.on("close", () =>
			this.fail(new Error("Worker network connection closed")),
		);
	}

	onMessage(listener: (message: TMessage) => void | Promise<void>): () => void {
		if (this.closed) {
			throw this.failure!;
		}
		this.messageListeners.add(listener);
		return () => this.messageListeners.delete(listener);
	}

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

	markAuthenticated(): void {
		if (this.closed) throw this.failure!;
		this.authenticated = true;
	}

	send(message: TMessage): Promise<void> {
		if (this.closed) {
			return Promise.reject(this.failure!);
		}
		let payload: Buffer;
		try {
			payload = serialize(message);
		} catch (error) {
			return Promise.reject(asError(error));
		}
		if (payload.byteLength === 0 || payload.byteLength > this.maxFrameBytes) {
			return Promise.reject(
				new RangeError(
					`Worker message is ${payload.byteLength} bytes; maximum frame size is ` +
						`${this.maxFrameBytes}`,
				),
			);
		}
		const frame = Buffer.allocUnsafe(payload.byteLength + 4);
		frame.writeUInt32BE(payload.byteLength, 0);
		payload.copy(frame, 4);
		return new Promise<void>((resolve, reject) => {
			const pending = { reject: (error: Error) => reject(error) };
			this.pendingWrites.add(pending);
			try {
				this.socket.write(frame, (error?: Error | null) => {
					this.pendingWrites.delete(pending);
					if (error) reject(error);
					else if (this.closed) {
						reject(this.failure!);
					} else resolve();
				});
			} catch (error) {
				this.pendingWrites.delete(pending);
				reject(asError(error));
			}
		});
	}

	close(error: unknown = new Error("Worker network connection closed")): void {
		if (this.closed) return;
		this.fail(asError(error));
		this.socket.destroy();
	}

	closeGracefully(
		error: unknown = new Error("Worker network connection closed"),
	): void {
		if (this.closed) return;
		this.fail(asError(error));
		this.socket.end();
	}

	private read(chunk: Buffer): void {
		if (this.closed || chunk.byteLength === 0) return;
		this.chunks.push(chunk);
		this.bufferedBytes += chunk.byteLength;
		while (this.bufferedBytes >= 4) {
			const length = this.peekUInt32BE();
			const maxFrameBytes = this.authenticated
				? this.maxFrameBytes
				: this.maxUnauthenticatedFrameBytes;
			if (length === 0 || length > maxFrameBytes) {
				this.fail(new Error(`Worker message frame has invalid size ${length}`));
				this.socket.destroy();
				return;
			}
			if (this.bufferedBytes < length + 4) return;
			this.readBytes(4);
			let message: TMessage;
			try {
				message = deserialize(this.readBytes(length)) as TMessage;
			} catch (error) {
				this.fail(
					new Error(
						`Could not decode worker message: ${asError(error).message}`,
					),
				);
				this.socket.destroy();
				return;
			}
			for (const listener of this.messageListeners) {
				void Promise.resolve()
					.then(() => listener(message))
					.catch((error) => this.close(error));
			}
		}
	}

	private peekUInt32BE(): number {
		const header = Buffer.allocUnsafe(4);
		let bytesRead = 0;
		let chunkIndex = 0;
		let offset = this.chunkOffset;
		while (bytesRead < 4) {
			const chunk = this.chunks[chunkIndex]!;
			const available = chunk.byteLength - offset;
			const count = Math.min(4 - bytesRead, available);
			chunk.copy(header, bytesRead, offset, offset + count);
			bytesRead += count;
			chunkIndex += 1;
			offset = 0;
		}
		return header.readUInt32BE(0);
	}

	private readBytes(length: number): Buffer {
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

function asError(error: unknown): Error {
	return error instanceof Error ? error : new Error(String(error));
}
