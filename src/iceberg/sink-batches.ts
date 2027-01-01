import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdtemp, mkdir, open, rm } from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import { join } from "node:path";
import { deserialize } from "node:v8";
import type { AppendRows } from "./sink-rows.js";
import {
	serializeCheckpointRow,
	stableSerialize,
	compareStrings,
} from "./sink-rows.js";

interface InMemoryCheckpointBatch<T extends object> {
	readonly kind: "memory";
	readonly rows: readonly T[];
	readonly recordCount: number;
}

interface SpilledCheckpointBatch {
	readonly kind: "spilled";
	readonly writers: readonly {
		readonly bucket: number;
		readonly path: string;
		readonly rowCount: number;
	}[];
	readonly recordCount: number;
}

export type CheckpointBatch<T extends object> =
	| InMemoryCheckpointBatch<T>
	| SpilledCheckpointBatch;

interface CheckpointWriterBatch<T extends object> {
	readonly writerId?: string;
	readonly rows: () => AppendRows<T>;
	readonly rowCount: number;
	readonly hashFormatVersion: 3 | 4;
}

interface SpilledWriterFile {
	readonly path: string;
	handle: FileHandle | undefined;
	rowCount: number;
}

/**
 * Buffers one checkpoint's rows. Every row is snapshotted with `v8.serialize`
 * when it arrives, whether it stays in memory or spills to disk, so staged
 * rows have the same plain-data shape at any batch size.
 */
export class CheckpointBatchBuffer<T extends object> {
	private rows: Buffer[] = [];
	private directory: string | undefined;
	private readonly writers = new Map<number, SpilledWriterFile>();
	private rowCount = 0;
	private taken = false;

	constructor(
		private readonly maxInMemoryRecords: number,
		private readonly writerParallelism: number,
		private readonly temporaryDirectory: string,
	) {}

	get size(): number {
		return this.rowCount;
	}

	async append(row: T): Promise<void> {
		if (this.taken) {
			throw new Error("Iceberg checkpoint batch has already been prepared");
		}
		if (!Number.isSafeInteger(this.rowCount + 1)) {
			throw new RangeError("Iceberg checkpoint batch is too large");
		}
		const payload = serializeCheckpointRow(row);
		if (!this.directory && this.rows.length < this.maxInMemoryRecords) {
			this.rows.push(payload);
			this.rowCount += 1;
			return;
		}
		if (!this.directory) await this.startSpilling();
		await this.writeSpilledRow(payload);
		this.rowCount += 1;
	}

	async take(): Promise<CheckpointBatch<T>> {
		if (this.taken) {
			throw new Error("Iceberg checkpoint batch has already been prepared");
		}
		this.taken = true;
		if (!this.directory) {
			const rows = this.rows.map((payload) => deserialize(payload) as T);
			this.rows = [];
			return { kind: "memory", rows, recordCount: this.rowCount };
		}
		await this.closeWriterFiles();
		const spilledRowCount = [...this.writers.values()].reduce(
			(total, writer) => total + writer.rowCount,
			0,
		);
		if (spilledRowCount !== this.rowCount) {
			throw new Error(
				"Iceberg checkpoint spill row count does not match input",
			);
		}
		return {
			kind: "spilled",
			writers: [...this.writers.entries()].map(([bucket, writer]) => ({
				bucket,
				path: writer.path,
				rowCount: writer.rowCount,
			})),
			recordCount: this.rowCount,
		};
	}

	async dispose(): Promise<void> {
		try {
			await this.closeWriterFiles();
		} finally {
			this.rows = [];
			if (this.directory) {
				const directory = this.directory;
				this.directory = undefined;
				await rm(directory, { force: true, recursive: true });
			}
		}
	}

	private async startSpilling(): Promise<void> {
		await mkdir(this.temporaryDirectory, { recursive: true });
		this.directory = await mkdtemp(
			join(this.temporaryDirectory, "flink-iceberg-sink-"),
		);
		const payloads = this.rows;
		this.rows = [];
		for (const payload of payloads) await this.writeSpilledRow(payload);
	}

	private async writeSpilledRow(payload: Buffer): Promise<void> {
		// Route the row's plain-data snapshot, the same value later staged.
		const bucket =
			this.writerParallelism === 1
				? 0
				: writerBucketFor(deserialize(payload) as T, this.writerParallelism);
		let writer = this.writers.get(bucket);
		if (!writer) {
			const path = join(this.directory!, `writer-${bucket}.bin`);
			writer = {
				path,
				handle: await open(path, "ax", 0o600),
				rowCount: 0,
			};
			this.writers.set(bucket, writer);
		}
		if (payload.byteLength > 0xffff_ffff) {
			throw new RangeError(
				"Iceberg checkpoint row exceeds the spill format limit",
			);
		}
		const frame = Buffer.allocUnsafe(payload.byteLength + 4);
		frame.writeUInt32BE(payload.byteLength, 0);
		frame.set(payload, 4);
		await writer.handle!.writeFile(frame);
		writer.rowCount += 1;
	}

	private async closeWriterFiles(): Promise<void> {
		let firstError: unknown;
		for (const writer of this.writers.values()) {
			const handle = writer.handle;
			writer.handle = undefined;
			if (handle) {
				try {
					await handle.close();
				} catch (error) {
					firstError ??= error;
				}
			}
		}
		if (firstError !== undefined) throw firstError;
	}
}

export function checkpointWriterBatches<T extends object>(
	batch: CheckpointBatch<T>,
	writerParallelism: number,
): readonly CheckpointWriterBatch<T>[] {
	if (batch.kind === "spilled") {
		return batch.writers.map((writer) => ({
			...(writerParallelism > 1 && {
				writerId: `writers-${writerParallelism}-${writer.bucket}`,
			}),
			rows: () => readSpilledRows<T>(writer.path),
			rowCount: writer.rowCount,
			hashFormatVersion: 4,
		}));
	}
	if (writerParallelism === 1) {
		return [
			{
				rows: () => batch.rows,
				rowCount: batch.rows.length,
				hashFormatVersion: 3,
			},
		];
	}
	const orderedRows = batch.rows
		.map((row) => ({ row, key: stableSerialize(row) }))
		.sort((left, right) => compareStrings(left.key, right.key))
		.map(({ row }) => row);
	const writerCount = Math.min(writerParallelism, orderedRows.length);
	const batches = Array.from({ length: writerCount }, () => [] as T[]);
	for (const [index, row] of orderedRows.entries()) {
		batches[index % writerCount]?.push(row);
	}
	return batches.map((rows, index) => ({
		writerId: `writers-${writerParallelism}-${index}`,
		rows: () => rows,
		rowCount: rows.length,
		hashFormatVersion: 3,
	}));
}

function writerBucketFor(row: object, writerParallelism: number): number {
	const digest = createHash("sha256").update(stableSerialize(row)).digest();
	return digest.readUInt32BE(0) % writerParallelism;
}

async function* readSpilledRows<T>(
	path: string,
): AsyncGenerator<T, void, unknown> {
	const stream = createReadStream(path);
	const header = Buffer.allocUnsafe(4);
	let headerBytes = 0;
	let remaining = 0;
	const parts: Buffer[] = [];
	try {
		for await (const chunk of stream) {
			let offset = 0;
			while (offset < chunk.length) {
				if (remaining === 0) {
					if (headerBytes === 0 && chunk.length - offset >= 4) {
						remaining = chunk.readUInt32BE(offset);
						offset += 4;
					} else {
						const count = chunk.copy(
							header,
							headerBytes,
							offset,
							offset + 4 - headerBytes,
						);
						offset += count;
						headerBytes += count;
						if (headerBytes < 4) break;
						remaining = header.readUInt32BE(0);
						headerBytes = 0;
					}
				}
				// Keep slices until the whole row arrives, then copy at most once.
				const end = Math.min(offset + remaining, chunk.length);
				const part = chunk.subarray(offset, end);
				remaining -= end - offset;
				offset = end;
				if (remaining > 0) {
					if (part.length > 0) parts.push(part);
					break;
				}
				if (parts.length === 0) {
					yield deserialize(part) as T;
				} else {
					parts.push(part);
					const payload = Buffer.concat(parts);
					parts.length = 0;
					yield deserialize(payload) as T;
				}
			}
		}
		if (headerBytes > 0 || remaining > 0) {
			throw new Error("Iceberg checkpoint spill ended with an incomplete row");
		}
	} finally {
		stream.destroy();
	}
}
