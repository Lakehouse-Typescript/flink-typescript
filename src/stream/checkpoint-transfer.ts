import { createHash } from "node:crypto";
import { appendFile, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export const checkpointTransferHeaderBytes = 40;
export const maxCheckpointTransferBytes = 1024 * 1024 * 1024;
export const checkpointTransferPartBytes = 1024 * 1024;

/** Only checkpoint traffic may exceed the normal network frame limit. */
export function isCheckpointTransferMessage(message: unknown): boolean {
	if (!message || typeof message !== "object" || !("type" in message))
		return false;
	switch (message.type) {
		case "checkpoint-stream-part-request":
		case "checkpoint-store-request":
		case "checkpoint-snapshot":
		case "checkpoint-ack-request":
		case "checkpoint-commit-request":
		case "checkpoint-commit-result":
			return true;
		case "schedule":
			return (
				"recoverySnapshot" in message && message.recoverySnapshot !== undefined
			);
		case "exchange-publish":
		case "exchange-deliver": {
			if (
				!("payload" in message) ||
				!message.payload ||
				typeof message.payload !== "object"
			)
				return false;
			const payload = message.payload as { kind?: unknown; element?: unknown };
			return (
				payload.kind === "element" &&
				!!payload.element &&
				typeof payload.element === "object" &&
				(payload.element as { kind?: unknown }).kind === "checkpoint"
			);
		}
		default:
			return false;
	}
}

/** Receives one checkpoint transfer at a time, using a private temporary file. */
export class CheckpointTransferReceiver {
	private transfer:
		| {
				readonly directory: string;
				readonly path: string;
				readonly length: number;
				readonly digest: Buffer;
				readonly hash: ReturnType<typeof createHash>;
				received: number;
		  }
		| undefined;

	get active(): boolean {
		return this.transfer !== undefined;
	}

	async start(payload: Buffer): Promise<Buffer | undefined> {
		if (this.transfer || payload.length <= checkpointTransferHeaderBytes)
			throw new Error("Invalid checkpoint transfer start");
		const length = payload.readBigUInt64BE(0);
		if (
			length > BigInt(maxCheckpointTransferBytes) ||
			length <= BigInt(payload.length - checkpointTransferHeaderBytes)
		)
			throw new Error("Invalid checkpoint transfer size");
		const directory = await mkdtemp(
			join(tmpdir(), "flink-checkpoint-transfer-"),
		);
		this.transfer = {
			directory,
			path: join(directory, "checkpoint.bin"),
			length: Number(length),
			digest: Buffer.from(payload.subarray(8, checkpointTransferHeaderBytes)),
			hash: createHash("sha256"),
			received: 0,
		};
		return this.write(payload.subarray(checkpointTransferHeaderBytes), true);
	}

	async part(payload: Buffer): Promise<Buffer | undefined> {
		if (!this.transfer || !payload.length)
			throw new Error("Invalid checkpoint transfer part");
		return this.write(payload, false);
	}

	async close(): Promise<void> {
		const transfer = this.transfer;
		this.transfer = undefined;
		if (transfer)
			await rm(transfer.directory, { recursive: true, force: true });
	}

	private async write(
		payload: Buffer,
		first: boolean,
	): Promise<Buffer | undefined> {
		const transfer = this.transfer!;
		if (transfer.received + payload.length > transfer.length)
			throw new Error("Checkpoint transfer exceeds its declared size");
		if (first)
			await writeFile(transfer.path, payload, { flag: "wx", mode: 0o600 });
		else await appendFile(transfer.path, payload);
		transfer.hash.update(payload);
		transfer.received += payload.length;
		if (transfer.received !== transfer.length) return undefined;
		try {
			if (!transfer.hash.digest().equals(transfer.digest))
				throw new Error("Checkpoint transfer checksum mismatch");
			return await readFile(transfer.path);
		} finally {
			await this.close();
		}
	}
}
