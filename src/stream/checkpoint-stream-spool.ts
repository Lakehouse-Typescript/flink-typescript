import { randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { link, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { contentDigest } from "./checkpoint-file-io.js";
import {
	PendingCheckpointState,
	type CheckpointStreamPlan,
} from "./checkpoint-pending.js";
import { openCheckpointStream } from "./checkpoint-stream-format.js";
import { deferCheckpointStream } from "./checkpoint-deferred.js";
import type { StreamCheckpointBarrier } from "./types.js";

export const checkpointStreamDirectoryPrefix = "flink-checkpoint-stream-";

export interface TransferredCheckpointState {
	readonly transferId: string;
	readonly root: Uint8Array;
	readonly parts: readonly string[];
}

export type TransferredCheckpointBarrier = StreamCheckpointBarrier & {
	readonly streamedStates?: ReadonlyMap<string, TransferredCheckpointState>;
};

/** Holds checkpoint parts until the receiving worker consumes the state. */
export class CheckpointStreamSpool {
	private directory: string | undefined;
	private closed = false;

	/** Keeps the parts below `root`, or in the system's temporary directory. */
	constructor(private readonly root?: string) {}

	/** Opens a replayable recovery view, retained until the spool closes. */
	defer(state: TransferredCheckpointState): unknown {
		this.assertOpen();
		validateTransfer(state.transferId);
		return deferCheckpointStream(state.root, state.parts, (digest) => {
			this.assertOpen();
			validateTransfer(state.transferId, digest);
			if (!this.directory) throw new Error("Missing checkpoint stream parts");
			const bytes = readFileSync(
				join(this.directory, state.transferId, digest),
			);
			if (contentDigest(bytes) !== digest)
				throw new Error("Invalid checkpoint part digest");
			return bytes;
		});
	}

	async put(
		transferId: string,
		digest: string,
		bytes: Uint8Array,
	): Promise<void> {
		this.assertOpen();
		validateTransfer(transferId, digest);
		if (contentDigest(bytes) !== digest)
			throw new Error("Invalid checkpoint part digest");
		this.directory ??= this.createDirectory();
		const directory = join(this.directory, transferId);
		mkdirSync(directory, { recursive: true, mode: 0o700 });
		const temporary = join(directory, `${digest}.${randomUUID()}.tmp`);
		try {
			await writeFile(temporary, bytes, {
				flag: "wx",
				mode: 0o600,
			});
			try {
				await link(temporary, join(directory, digest));
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
			}
		} finally {
			await rm(temporary, { force: true });
		}
	}

	private createDirectory(): string {
		if (this.root) mkdirSync(this.root, { recursive: true, mode: 0o700 });
		return mkdtempSync(
			join(this.root ?? tmpdir(), checkpointStreamDirectoryPrefix),
		);
	}

	open(
		state: TransferredCheckpointState,
		onClose?: () => void,
	): PendingCheckpointState<unknown> {
		return new PendingCheckpointState(
			undefined,
			this.plan(state, () => {
				this.release(state.transferId);
				onClose?.();
			}),
		);
	}

	/** Opens a view whose files remain available until explicitly released. */
	plan(
		state: TransferredCheckpointState,
		close: () => void = () => {},
	): CheckpointStreamPlan<unknown> {
		this.assertOpen();
		validateTransfer(state.transferId);
		const directory = this.directory && join(this.directory, state.transferId);
		return openCheckpointStream(
			state.root,
			state.parts,
			async (digest) => {
				validateTransfer(state.transferId, digest);
				if (!directory) throw new Error("Missing checkpoint stream parts");
				const bytes = await readFile(join(directory, digest));
				if (contentDigest(bytes) !== digest)
					throw new Error("Invalid checkpoint part digest");
				return bytes;
			},
			close,
		);
	}

	async read(transferId: string, digest: string): Promise<Uint8Array> {
		this.assertOpen();
		validateTransfer(transferId, digest);
		if (!this.directory) throw new Error("Missing checkpoint stream parts");
		const bytes = await readFile(join(this.directory, transferId, digest));
		if (contentDigest(bytes) !== digest)
			throw new Error("Invalid checkpoint part digest");
		return bytes;
	}

	release(transferId: string): void {
		validateTransfer(transferId);
		if (this.directory)
			rmSync(join(this.directory, transferId), {
				recursive: true,
				force: true,
			});
	}

	close(): void {
		if (this.closed) return;
		this.closed = true;
		if (this.directory)
			rmSync(this.directory, { recursive: true, force: true });
		this.directory = undefined;
	}

	private assertOpen(): void {
		if (this.closed) throw new Error("Checkpoint stream spool is closed");
	}
}

function validateTransfer(transferId: string, digest?: string): void {
	if (
		!/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/u.test(
			transferId,
		) ||
		(digest !== undefined && !/^[a-f0-9]{64}$/u.test(digest))
	)
		throw new Error("Invalid checkpoint stream reference");
}
