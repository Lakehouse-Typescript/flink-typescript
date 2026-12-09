import type { SinkContext, StreamRecord, StreamSink } from "../stream/types.js";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdtemp, mkdir, open, rm } from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { deserialize, serialize } from "node:v8";
import {
	FLINK_CHECKPOINT_SUMMARY,
	IncompleteIcebergSinkCheckpointHistoryError,
	icebergSinkCheckpointSummary,
	icebergSinkStateKey,
	icebergSinkWapId,
	isIcebergSinkWapIdForCheckpoint,
	isIcebergSinkCheckpoint,
	readIcebergSinkWapEvidence,
	readIcebergSinkCheckpoint,
	readIcebergSinkWapAncestry,
} from "./checkpoint.js";
import type {
	IcebergCheckpointMetadata,
	IcebergSnapshotMetadata,
	IcebergSinkCheckpoint,
} from "./checkpoint.js";

type AppendRows<T> =
	| Iterable<T, unknown, unknown>
	| AsyncIterable<T, unknown, unknown>;

export interface IcebergAppendTarget<T extends object, TOptions, TResult> {
	append(rows: AppendRows<T>, options?: TOptions): Promise<TResult>;
}

export function icebergAppendSink<T extends object, TOptions, TResult>(
	table: IcebergAppendTarget<T, TOptions, TResult>,
	options?: TOptions,
): StreamSink<T, TResult> {
	return {
		name: "Iceberg Append Sink",
		async write(records, context) {
			assertAppendSinkCheckpointingDisabled(context, "icebergAppendSink");
			return table.append(valuesOnly(records, context.signal), options);
		},
	};
}

export interface RestIcebergAppendCatalog<
	T extends object,
	TIdentifier,
	TOptions,
	TResult,
> {
	append(
		identifier: TIdentifier,
		rows: AppendRows<T>,
		options?: TOptions,
	): Promise<TResult>;
}

export function restIcebergAppendSink<
	T extends object,
	TIdentifier,
	TOptions,
	TResult,
>(
	catalog: RestIcebergAppendCatalog<T, TIdentifier, TOptions, TResult>,
	identifier: TIdentifier,
	options?: TOptions,
): StreamSink<T, TResult> {
	return {
		name: "REST Iceberg Append Sink",
		async write(records, context) {
			assertAppendSinkCheckpointingDisabled(context, "restIcebergAppendSink");
			return catalog.append(
				identifier,
				valuesOnly(records, context.signal),
				options,
			);
		},
	};
}

function assertAppendSinkCheckpointingDisabled(
	context: SinkContext,
	sinkName: string,
): void {
	if (context.checkpointingEnabled) {
		throw new Error(
			`${sinkName} requires a checkpointed Iceberg sink when graph checkpointing is enabled`,
		);
	}
}

export interface IcebergCheckpointAppendControls {
	readonly branch?: string;
	readonly signal?: AbortSignal;
	readonly snapshotSummary?: Readonly<Record<string, string>>;
	readonly retries?: number;
	readonly stageOnly?: boolean;
	readonly wapId?: string;
}

export interface IcebergCheckpointedAppendOptions<
	TWriteOptions extends IcebergCheckpointAppendControls,
> {
	readonly jobId: string;
	readonly sinkId: string;
	readonly branch?: string;
	/** Memory batch size before spill; also controls non-checkpoint append batches. */
	readonly checkpointEveryRecords?: number;
	/** Directory used to spill large checkpoint batches; defaults to the OS temp directory. */
	readonly temporaryDirectory?: string;
	/** Number of concurrent local Iceberg writers for each checkpoint batch. */
	readonly writerParallelism?: number;
	readonly retries?: number;
	/** Allow a new sink ID to start when retained snapshot ancestry is incomplete. */
	readonly allowFreshStartWithIncompleteHistory?: boolean;
	readonly snapshotSummary?: Readonly<Record<string, string>>;
	readonly writeOptions?: Omit<
		TWriteOptions,
		keyof IcebergCheckpointAppendControls
	>;
}

export interface IcebergCheckpointedSinkResult {
	readonly jobId: string;
	readonly sinkId: string;
	readonly checkpointId: bigint | undefined;
	readonly recordsCommitted: bigint;
}

export interface LocalIcebergCheckpointedAppendTarget<
	T extends object,
	TWriteOptions extends IcebergCheckpointAppendControls,
> {
	readonly metadata: IcebergCheckpointMetadata;
	refresh(): Promise<LocalIcebergCheckpointedAppendTarget<T, TWriteOptions>>;
	transaction(
		work: (transaction: {
			readonly table: {
				readonly metadata: IcebergCheckpointMetadata;
				append(rows: AppendRows<T>, options?: TWriteOptions): Promise<unknown>;
				cherryPick(
					snapshotId: bigint,
					options?: {
						readonly branch?: string;
						readonly signal?: AbortSignal;
						readonly retries?: number;
					},
				): Promise<unknown>;
			};
		}) => void | Promise<void>,
		options?: { readonly signal?: AbortSignal },
	): Promise<unknown>;
	cherryPick(
		snapshotId: bigint,
		options?: {
			readonly branch?: string;
			readonly signal?: AbortSignal;
			readonly retries?: number;
		},
	): Promise<LocalIcebergCheckpointedAppendTarget<T, TWriteOptions>>;
}

export function icebergCheckpointedAppendSink<
	T extends object,
	TWriteOptions extends IcebergCheckpointAppendControls,
>(
	table: LocalIcebergCheckpointedAppendTarget<T, TWriteOptions>,
	options: IcebergCheckpointedAppendOptions<TWriteOptions>,
): StreamSink<T, IcebergCheckpointedSinkResult> {
	const settings = checkpointSettings(options);
	const stateKey = icebergSinkStateKey(
		settings.jobId,
		settings.sinkId,
		settings.branch,
	);

	return createCheckpointedSink({
		name: "Iceberg Checkpointed Append Sink",
		stateKey,
		...settings,
		loadCheckpoint: async (signal, context) => {
			const fresh = await table.refresh();
			signal.throwIfAborted();
			return readIcebergSinkCheckpoint(
				fresh.metadata,
				settings.branch,
				settings.jobId,
				settings.sinkId,
				{
					rejectIncompleteHistory:
						!context.restoredState.has(stateKey) &&
						!context.hasPendingCheckpointCommit &&
						!settings.allowFreshStartWithIncompleteHistory,
				},
			);
		},
		stageBatch: async (batch, next, context) => {
			const writers = checkpointWriterBatches(
				batch,
				settings.writerParallelism,
			);
			return Promise.all(
				writers.map((writerBatch) =>
					stageWapAppend(
						async () => (await table.refresh()).metadata,
						async (wapId, batchHash) => {
							const fresh = await table.refresh();
							await fresh.transaction(
								async (transaction) => {
									await transaction.table.append(
										writerBatch.rows(),
										appendOptions(
											options,
											settings.branch,
											context.signal,
											next,
											{ stageOnly: true, wapId, batchHash },
										),
									);
								},
								{ signal: context.signal },
							);
						},
						writerBatch.rows,
						writerBatch.rowCount,
						writerBatch.hashFormatVersion,
						next,
						settings,
						context,
						writerBatch.writerId,
					),
				),
			);
		},
		commitStagedBatch: (staged, previous, next, context) => {
			const loadMetadata = async () => (await table.refresh()).metadata;
			const [single] = staged;
			if (
				single &&
				staged.length === 1 &&
				isIcebergSinkWapIdForCheckpoint(
					single.wapId,
					next,
					settings.branch,
					false,
				)
			) {
				return commitWapAppend(
					loadMetadata,
					async (snapshotId) => {
						const fresh = await table.refresh();
						await fresh.cherryPick(snapshotId, {
							branch: settings.branch,
							signal: context.signal,
							retries: settings.retries,
						});
					},
					single,
					previous,
					next,
					settings,
					context,
				);
			}
			return commitWapAppendGroup(
				loadMetadata,
				async (snapshotIds) => {
					let lastError: unknown;
					for (let attempt = 0; attempt <= settings.retries; attempt += 1) {
						context.signal.throwIfAborted();
						try {
							const fresh = await table.refresh();
							await fresh.transaction(
								async (transaction) => {
									const current = readSinkCheckpointForCommit(
										transaction.table.metadata,
										settings,
										previous,
										context,
										attempt === 0,
									);
									if (
										checkpointAlreadyCommitted(current, previous, next, {
											metadata: transaction.table.metadata,
											staged,
											settings,
											context,
										})
									) {
										return;
									}
									for (const snapshotId of snapshotIds) {
										await transaction.table.cherryPick(snapshotId, {
											branch: settings.branch,
											signal: context.signal,
											retries: 0,
										});
									}
								},
								{ signal: context.signal },
							);
							return;
						} catch (error) {
							if (!isRetryableCommitError(error)) {
								throw error;
							}
							lastError = error;
							if (attempt < settings.retries) {
								await waitToRetry(context.signal, attempt);
							}
						}
					}
					throw lastError;
				},
				staged,
				previous,
				next,
				settings,
				context,
			);
		},
		commitBatch: async (rows, previous, next, context) => {
			let committed = next;
			for (let attempt = 0; ; attempt += 1) {
				context.signal.throwIfAborted();
				try {
					const fresh = await table.refresh();
					context.signal.throwIfAborted();
					await fresh.transaction(
						async (transaction) => {
							const current = readSinkCheckpointForCommit(
								transaction.table.metadata,
								settings,
								previous,
								context,
								attempt === 0,
							);
							const recovered = checkpointAlreadyCommitted(
								current,
								previous,
								next,
							);
							if (recovered) {
								committed = recovered;
								return;
							}
							await transaction.table.append(
								rows,
								appendOptions(options, settings.branch, context.signal, next),
							);
						},
						{ signal: context.signal },
					);
					return committed;
				} catch (error) {
					if (!isRetryableCommitError(error) || attempt === settings.retries) {
						throw error;
					}
					await waitToRetry(context.signal, attempt);
				}
			}
		},
	});
}

export interface RestIcebergCheckpointedAppendCatalog<
	T extends object,
	TIdentifier,
	TWriteOptions extends IcebergCheckpointAppendControls,
> {
	loadTableMetadata(
		identifier: TIdentifier,
		options?: {
			readonly signal?: AbortSignal;
			readonly snapshots?: "all";
		},
	): Promise<{ readonly metadata: IcebergCheckpointMetadata }>;
	transaction(
		identifier: TIdentifier,
		work: (transaction: {
			readonly table: {
				readonly metadata: IcebergCheckpointMetadata;
			};
			append(rows: AppendRows<T>, options?: TWriteOptions): Promise<void>;
			cherryPick?(
				snapshotId: bigint,
				options?: {
					readonly branch?: string;
					readonly signal?: AbortSignal;
					readonly retries?: number;
				},
			): Promise<unknown>;
		}) => void | Promise<void>,
		options?: {
			readonly signal?: AbortSignal;
			readonly retries?: number;
		},
	): Promise<unknown>;
	cherryPick(
		identifier: TIdentifier,
		snapshotId: bigint,
		options?: {
			readonly branch?: string;
			readonly signal?: AbortSignal;
			readonly retries?: number;
		},
	): Promise<unknown>;
}

export function restIcebergCheckpointedAppendSink<
	T extends object,
	TIdentifier,
	TWriteOptions extends IcebergCheckpointAppendControls,
>(
	catalog: RestIcebergCheckpointedAppendCatalog<T, TIdentifier, TWriteOptions>,
	identifier: TIdentifier,
	options: IcebergCheckpointedAppendOptions<TWriteOptions>,
): StreamSink<T, IcebergCheckpointedSinkResult> {
	const settings = checkpointSettings(options);
	const stateKey = icebergSinkStateKey(
		settings.jobId,
		settings.sinkId,
		settings.branch,
	);

	return createCheckpointedSink({
		name: "REST Iceberg Checkpointed Append Sink",
		stateKey,
		...settings,
		loadCheckpoint: async (signal, context) => {
			const table = await catalog.loadTableMetadata(identifier, {
				signal,
				snapshots: "all",
			});
			return readIcebergSinkCheckpoint(
				table.metadata,
				settings.branch,
				settings.jobId,
				settings.sinkId,
				{
					rejectIncompleteHistory:
						!context.restoredState.has(stateKey) &&
						!context.hasPendingCheckpointCommit &&
						!settings.allowFreshStartWithIncompleteHistory,
				},
			);
		},
		stageBatch: async (batch, next, context) => {
			const writers = checkpointWriterBatches(
				batch,
				settings.writerParallelism,
			);
			return Promise.all(
				writers.map((writerBatch) =>
					stageWapAppend(
						async () =>
							(
								await catalog.loadTableMetadata(identifier, {
									signal: context.signal,
									snapshots: "all",
								})
							).metadata,
						async (wapId, batchHash) => {
							await catalog.transaction(
								identifier,
								async (transaction) => {
									await transaction.append(
										writerBatch.rows(),
										appendOptions(
											options,
											settings.branch,
											context.signal,
											next,
											{ stageOnly: true, wapId, batchHash },
										),
									);
								},
								{ signal: context.signal, retries: 0 },
							);
						},
						writerBatch.rows,
						writerBatch.rowCount,
						writerBatch.hashFormatVersion,
						next,
						settings,
						context,
						writerBatch.writerId,
					),
				),
			);
		},
		commitStagedBatch: (staged, previous, next, context) => {
			const loadMetadata = async () =>
				(
					await catalog.loadTableMetadata(identifier, {
						signal: context.signal,
						snapshots: "all",
					})
				).metadata;
			const [single] = staged;
			if (
				single &&
				staged.length === 1 &&
				isIcebergSinkWapIdForCheckpoint(
					single.wapId,
					next,
					settings.branch,
					false,
				)
			) {
				return commitWapAppend(
					loadMetadata,
					async (snapshotId) => {
						await catalog.cherryPick(identifier, snapshotId, {
							branch: settings.branch,
							signal: context.signal,
							retries: settings.retries,
						});
					},
					single,
					previous,
					next,
					settings,
					context,
				);
			}
			return commitWapAppendGroup(
				loadMetadata,
				async (snapshotIds) => {
					for (let attempt = 0; ; attempt += 1) {
						context.signal.throwIfAborted();
						try {
							await catalog.transaction(
								identifier,
								async (transaction) => {
									const current = readSinkCheckpointForCommit(
										transaction.table.metadata,
										settings,
										previous,
										context,
										attempt === 0,
									);
									if (
										checkpointAlreadyCommitted(current, previous, next, {
											metadata: transaction.table.metadata,
											staged,
											settings,
											context,
										})
									) {
										return;
									}
									if (!transaction.cherryPick) {
										throw new Error(
											"REST grouped Iceberg publication requires transactional cherry-pick support",
										);
									}
									for (const snapshotId of snapshotIds) {
										await transaction.cherryPick(snapshotId, {
											branch: settings.branch,
											signal: context.signal,
											retries: 0,
										});
									}
								},
								{ signal: context.signal, retries: 0 },
							);
							return;
						} catch (error) {
							if (
								!isRetryableCommitError(error) ||
								attempt === settings.retries
							) {
								throw error;
							}
							await waitToRetry(context.signal, attempt);
						}
					}
				},
				staged,
				previous,
				next,
				settings,
				context,
			);
		},
		commitBatch: async (rows, previous, next, context) => {
			let committed = next;
			for (let attempt = 0; ; attempt += 1) {
				context.signal.throwIfAborted();
				try {
					await catalog.transaction(
						identifier,
						async (transaction) => {
							const current = readSinkCheckpointForCommit(
								transaction.table.metadata,
								settings,
								previous,
								context,
								attempt === 0,
							);
							const recovered = checkpointAlreadyCommitted(
								current,
								previous,
								next,
							);
							if (recovered) {
								committed = recovered;
								return;
							}
							await transaction.append(
								rows,
								appendOptions(options, settings.branch, context.signal, next),
							);
						},
						{ signal: context.signal, retries: 0 },
					);
					return committed;
				} catch (error) {
					if (!isRetryableCommitError(error) || attempt === settings.retries) {
						throw error;
					}
					await waitToRetry(context.signal, attempt);
				}
			}
		},
	});
}

interface CheckpointedSinkSettings<T extends object> {
	readonly name: string;
	readonly stateKey: string;
	readonly jobId: string;
	readonly sinkId: string;
	readonly branch: string;
	readonly checkpointEveryRecords: number;
	readonly temporaryDirectory: string;
	readonly writerParallelism: number;
	readonly retries: number;
	readonly allowFreshStartWithIncompleteHistory: boolean;
	readonly loadCheckpoint: (
		signal: AbortSignal,
		context: SinkContext,
	) => Promise<IcebergSinkCheckpoint | undefined>;
	readonly stageBatch: (
		batch: CheckpointBatch<T>,
		next: IcebergSinkCheckpoint,
		context: SinkContext,
	) => Promise<readonly StagedIcebergAppend[]>;
	readonly commitStagedBatch: (
		staged: readonly StagedIcebergAppend[],
		previous: IcebergSinkCheckpoint | undefined,
		next: IcebergSinkCheckpoint,
		context: SinkContext,
	) => Promise<IcebergSinkCheckpoint>;
	readonly commitBatch: (
		rows: readonly T[],
		previous: IcebergSinkCheckpoint | undefined,
		next: IcebergSinkCheckpoint,
		context: SinkContext,
	) => Promise<IcebergSinkCheckpoint>;
}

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

type CheckpointBatch<T extends object> =
	| InMemoryCheckpointBatch<T>
	| SpilledCheckpointBatch;

interface CheckpointWriterBatch<T extends object> {
	readonly writerId?: string;
	readonly rows: () => AppendRows<T>;
	readonly rowCount: number;
	readonly hashFormatVersion: 3 | 4;
}

interface StagedIcebergAppend {
	readonly snapshotId: bigint;
	readonly wapId: string;
	readonly batchHash: string;
	readonly rowCount: number;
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
class CheckpointBatchBuffer<T extends object> {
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

type CheckpointedAppendSettings = Pick<
	CheckpointedSinkSettings<object>,
	| "jobId"
	| "sinkId"
	| "branch"
	| "retries"
	| "writerParallelism"
	| "temporaryDirectory"
	| "allowFreshStartWithIncompleteHistory"
>;

function createCheckpointedSink<T extends object>(
	settings: Omit<CheckpointedSinkSettings<T>, "stageBatch" | "commitBatch"> & {
		readonly stageBatch: (
			batch: CheckpointBatch<T>,
			next: IcebergSinkCheckpoint,
			context: SinkContext,
		) => Promise<readonly StagedIcebergAppend[]>;
		readonly commitBatch: (
			rows: readonly T[],
			previous: IcebergSinkCheckpoint | undefined,
			next: IcebergSinkCheckpoint,
			context: SinkContext,
		) => Promise<IcebergSinkCheckpoint>;
	},
): StreamSink<T, IcebergCheckpointedSinkResult> {
	const activeExecutions = new WeakMap<
		SinkContext,
		{
			batch: CheckpointBatchBuffer<T>;
			checkpoint: IcebergSinkCheckpoint | undefined;
		}
	>();
	return {
		name: settings.name,
		stateKey: settings.stateKey,
		async restoreState(context) {
			const checkpoint = await settings.loadCheckpoint(context.signal, context);
			const restored = context.restoredState.get(settings.stateKey);
			const restoredCheckpoint =
				restored === undefined
					? undefined
					: validateRestoredCheckpoint(
							restored,
							settings.jobId,
							settings.sinkId,
						);
			if (
				context.checkpointingEnabled &&
				restoredCheckpoint &&
				!checkpoint &&
				!context.hasPendingCheckpointCommit
			) {
				throw new IncompleteIcebergSinkCheckpointHistoryError(
					settings.jobId,
					settings.sinkId,
				);
			}
			if (
				context.checkpointingEnabled &&
				checkpoint &&
				(context.restoredCheckpointId === undefined ||
					checkpoint.checkpointId > context.restoredCheckpointId)
			) {
				throw new Error(
					`Iceberg sink checkpoint ${checkpoint.checkpointId} has no matching ` +
						"source and operator checkpoint; restore the job checkpoint or use a new sink ID",
				);
			}
			if (checkpoint && restoredCheckpoint) {
				if (checkpoint.checkpointId < restoredCheckpoint.checkpointId) {
					throw new Error(
						"Iceberg sink progress is behind the restored graph checkpoint",
					);
				}
				if (checkpoint.recordsCommitted < restoredCheckpoint.recordsCommitted) {
					throw new Error(
						"Iceberg sink record progress is behind the restored graph checkpoint",
					);
				}
				if (
					checkpoint.checkpointId === restoredCheckpoint.checkpointId &&
					checkpoint.recordsCommitted !== restoredCheckpoint.recordsCommitted
				) {
					throw new Error(
						"Iceberg sink progress conflicts with the restored graph checkpoint",
					);
				}
			}
			return checkpoint ?? restoredCheckpoint;
		},
		async prepareCheckpoint(barrier, context) {
			if (!context.checkpointingEnabled) {
				return undefined;
			}
			const active = activeExecutions.get(context);
			if (!active) {
				throw new Error("Iceberg sink checkpoint arrived before sink startup");
			}
			const pendingBatch = active.batch;
			active.batch = new CheckpointBatchBuffer(
				settings.checkpointEveryRecords,
				settings.writerParallelism,
				settings.temporaryDirectory,
			);
			let batch: CheckpointBatch<T> | undefined;
			try {
				batch = await pendingBatch.take();
				const next =
					batch.recordCount === 0
						? undefined
						: checkpointAtBarrier(
								settings.jobId,
								settings.sinkId,
								barrier.checkpointId,
								active.checkpoint,
								batch.recordCount,
							);
				const staged = next
					? await settings.stageBatch(batch, next, context)
					: undefined;
				return {
					staged,
					previous: active.checkpoint,
					next,
				};
			} finally {
				await pendingBatch.dispose();
			}
		},
		async commitCheckpoint(barrier, committable, context) {
			const prepared = checkpointCommittable(committable);
			if (!prepared.next) {
				return prepared.previous;
			}
			if (prepared.next.checkpointId !== barrier.checkpointId) {
				throw new Error(
					"Iceberg sink committable has a different checkpoint ID",
				);
			}
			const checkpoint = await settings.commitStagedBatch(
				prepared.staged!,
				prepared.previous,
				prepared.next,
				context,
			);
			const active = activeExecutions.get(context);
			if (active) {
				active.checkpoint = checkpoint;
			}
			return checkpoint;
		},
		async write(records, context) {
			const restored = context.restoredState.get(settings.stateKey);
			const previous =
				restored === undefined
					? undefined
					: validateRestoredCheckpoint(
							restored,
							settings.jobId,
							settings.sinkId,
						);
			if (!context.checkpointingEnabled && previous) {
				throw new Error(
					"Resuming Iceberg sink progress requires graph checkpointing; " +
						"restore the matching graph checkpoint",
				);
			}
			if (context.checkpointingEnabled) {
				const active = {
					batch: new CheckpointBatchBuffer<T>(
						settings.checkpointEveryRecords,
						settings.writerParallelism,
						settings.temporaryDirectory,
					),
					checkpoint: previous,
				};
				activeExecutions.set(context, active);
				try {
					for await (const record of records) {
						context.signal.throwIfAborted();
						await active.batch.append(record.value);
					}
					if (active.batch.size > 0) {
						throw new Error(
							"Iceberg sink finished with rows outside a checkpoint",
						);
					}
					return {
						jobId: settings.jobId,
						sinkId: settings.sinkId,
						checkpointId: active.checkpoint?.checkpointId,
						recordsCommitted: active.checkpoint?.recordsCommitted ?? 0n,
					};
				} finally {
					await active.batch.dispose();
				}
			}

			const batch: T[] = [];
			let checkpoint = previous;

			for await (const record of records) {
				context.signal.throwIfAborted();
				batch.push(snapshotCheckpointRow(record.value));
				if (batch.length === settings.checkpointEveryRecords) {
					checkpoint = await settings.commitBatch(
						batch,
						checkpoint,
						nextCheckpoint(
							settings.jobId,
							settings.sinkId,
							checkpoint,
							batch.length,
						),
						context,
					);
					batch.length = 0;
				}
			}

			if (batch.length > 0) {
				checkpoint = await settings.commitBatch(
					batch,
					checkpoint,
					nextCheckpoint(
						settings.jobId,
						settings.sinkId,
						checkpoint,
						batch.length,
					),
					context,
				);
			}
			return {
				jobId: settings.jobId,
				sinkId: settings.sinkId,
				checkpointId: checkpoint?.checkpointId,
				recordsCommitted: checkpoint?.recordsCommitted ?? 0n,
			};
		},
	};
}

interface IcebergCheckpointCommittable {
	readonly staged: readonly StagedIcebergAppend[] | undefined;
	readonly previous: IcebergSinkCheckpoint | undefined;
	readonly next: IcebergSinkCheckpoint | undefined;
}

function checkpointAtBarrier(
	jobId: string,
	sinkId: string,
	checkpointId: bigint,
	previous: IcebergSinkCheckpoint | undefined,
	batchLength: number,
): IcebergSinkCheckpoint {
	return {
		jobId,
		sinkId,
		checkpointId,
		recordsCommitted: previousRecordsCommitted(previous) + BigInt(batchLength),
	};
}

function previousRecordsCommitted(
	previous: IcebergSinkCheckpoint | undefined,
): bigint {
	return previous === undefined ? 0n : previous.recordsCommitted;
}

function previousCheckpointId(
	previous: IcebergSinkCheckpoint | undefined,
): bigint {
	return previous === undefined ? 0n : previous.checkpointId;
}

function checkpointCommittable(value: unknown): IcebergCheckpointCommittable {
	if (!value || typeof value !== "object") {
		throw new Error("Invalid Iceberg sink checkpoint committable");
	}
	const committable = value as Partial<IcebergCheckpointCommittable>;
	if (
		(committable.staged !== undefined &&
			(!Array.isArray(committable.staged) ||
				committable.staged.length === 0 ||
				!committable.staged.every(isStagedIcebergAppend))) ||
		(committable.previous !== undefined &&
			!isIcebergSinkCheckpoint(committable.previous)) ||
		(committable.next !== undefined &&
			!isIcebergSinkCheckpoint(committable.next)) ||
		(committable.next === undefined) !== (committable.staged === undefined)
	) {
		throw new Error("Invalid Iceberg sink checkpoint committable");
	}
	return {
		staged: committable.staged,
		previous: committable.previous,
		next: committable.next,
	};
}

function isStagedIcebergAppend(value: unknown): value is StagedIcebergAppend {
	if (!value || typeof value !== "object") {
		return false;
	}
	const staged = value as Partial<StagedIcebergAppend>;
	return (
		typeof staged.snapshotId === "bigint" &&
		staged.snapshotId > 0n &&
		typeof staged.wapId === "string" &&
		staged.wapId.length > 0 &&
		typeof staged.batchHash === "string" &&
		/^[0-9a-f]{64}$/u.test(staged.batchHash) &&
		Number.isSafeInteger(staged.rowCount) &&
		staged.rowCount! > 0
	);
}

function checkpointSettings<
	TWriteOptions extends IcebergCheckpointAppendControls,
>(options: IcebergCheckpointedAppendOptions<TWriteOptions>) {
	if (!options.jobId || !options.sinkId) {
		throw new TypeError("Iceberg checkpointed sinks require jobId and sinkId");
	}
	const checkpointEveryRecords = options.checkpointEveryRecords ?? 1_000;
	if (
		!Number.isSafeInteger(checkpointEveryRecords) ||
		checkpointEveryRecords < 1
	) {
		throw new RangeError(
			"checkpointEveryRecords must be a positive safe integer",
		);
	}
	const retries = options.retries ?? 3;
	if (!Number.isSafeInteger(retries) || retries < 0) {
		throw new RangeError("retries must be a non-negative safe integer");
	}
	const branch = options.branch ?? "main";
	if (!branch) {
		throw new TypeError("Iceberg checkpointed sinks require a branch name");
	}
	const writerParallelism = options.writerParallelism ?? 1;
	if (!Number.isSafeInteger(writerParallelism) || writerParallelism < 1) {
		throw new RangeError("writerParallelism must be a positive safe integer");
	}
	const temporaryDirectory = options.temporaryDirectory ?? tmpdir();
	if (typeof temporaryDirectory !== "string" || !temporaryDirectory.trim()) {
		throw new TypeError("Iceberg temporary directory must not be empty");
	}
	const allowFreshStartWithIncompleteHistory =
		options.allowFreshStartWithIncompleteHistory ?? false;
	if (typeof allowFreshStartWithIncompleteHistory !== "boolean") {
		throw new TypeError(
			"allowFreshStartWithIncompleteHistory must be a boolean",
		);
	}
	return {
		jobId: options.jobId,
		sinkId: options.sinkId,
		branch,
		checkpointEveryRecords,
		temporaryDirectory: resolve(temporaryDirectory),
		writerParallelism,
		retries,
		allowFreshStartWithIncompleteHistory,
	};
}

function checkpointWriterBatches<T extends object>(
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

/**
 * Snapshot a sink row as plain data, as the structured clone algorithm with
 * Node's `v8` serializer does: class instances become plain objects with
 * their own enumerable properties, and prototype getters and methods vanish.
 */
function serializeCheckpointRow(row: object): Buffer {
	try {
		return serialize(row);
	} catch (cause) {
		throw new TypeError(
			"Iceberg sink rows must contain only structured-cloneable values",
			{ cause },
		);
	}
}

function snapshotCheckpointRow<T extends object>(row: T): T {
	return deserialize(serializeCheckpointRow(row)) as T;
}

async function* readSpilledRows<T>(
	path: string,
): AsyncGenerator<T, void, unknown> {
	const stream = createReadStream(path);
	let pending = Buffer.alloc(0);
	try {
		for await (const chunk of stream) {
			pending =
				pending.length === 0
					? Buffer.from(chunk)
					: Buffer.concat([pending, chunk]);
			let offset = 0;
			while (pending.length - offset >= 4) {
				const rowLength = pending.readUInt32BE(offset);
				const frameEnd = offset + 4 + rowLength;
				if (frameEnd > pending.length) break;
				yield deserialize(pending.subarray(offset + 4, frameEnd)) as T;
				offset = frameEnd;
			}
			pending = Buffer.from(pending.subarray(offset));
		}
		if (pending.length > 0) {
			throw new Error("Iceberg checkpoint spill ended with an incomplete row");
		}
	} finally {
		stream.destroy();
	}
}

function appendOptions<TWriteOptions extends IcebergCheckpointAppendControls>(
	options: IcebergCheckpointedAppendOptions<TWriteOptions>,
	branch: string,
	signal: AbortSignal,
	checkpoint: IcebergSinkCheckpoint,
	staged?: {
		readonly stageOnly: true;
		readonly wapId: string;
		readonly batchHash: string;
	},
): TWriteOptions {
	const snapshotSummary = {
		...options.snapshotSummary,
		...(staged && {
			[FLINK_CHECKPOINT_SUMMARY.batchHash]: staged.batchHash,
		}),
	};
	return {
		...options.writeOptions,
		branch,
		signal,
		retries: 0,
		snapshotSummary: icebergSinkCheckpointSummary(checkpoint, snapshotSummary),
		...(staged && { stageOnly: true, wapId: staged.wapId }),
	} as TWriteOptions;
}

async function stageWapAppend<T extends object>(
	loadMetadata: () => Promise<IcebergCheckpointMetadata>,
	write: (wapId: string, batchHash: string) => Promise<void>,
	rows: () => AppendRows<T>,
	rowCount: number,
	hashFormatVersion: 3 | 4,
	next: IcebergSinkCheckpoint,
	settings: CheckpointedAppendSettings,
	context: SinkContext,
	writerId?: string,
): Promise<StagedIcebergAppend> {
	const evidence = await hashBatch(rows(), hashFormatVersion, context.signal);
	if (evidence.rowCount !== rowCount) {
		throw new Error(
			"Iceberg checkpoint spill row count changed before staging",
		);
	}
	const batchHash = evidence.hash;
	const wapId = icebergSinkWapId(next, settings.branch, writerId, {
		batchHash,
		rowCount,
		formatVersion: hashFormatVersion,
	});
	let lastError: unknown;
	for (let attempt = 0; attempt <= settings.retries; attempt += 1) {
		context.signal.throwIfAborted();
		const metadata = await loadMetadata();
		const existing = findWapSnapshot(metadata, wapId);
		if (existing) {
			return stagedAppendFromSnapshot(
				existing,
				wapId,
				batchHash,
				next,
				rowCount,
			);
		}

		try {
			await write(wapId, batchHash);
			const written = findWapSnapshot(await loadMetadata(), wapId);
			if (!written) {
				throw new Error(`Iceberg did not retain staged WAP snapshot ${wapId}`);
			}
			return stagedAppendFromSnapshot(
				written,
				wapId,
				batchHash,
				next,
				rowCount,
			);
		} catch (error) {
			const recovered = await loadMetadata().then(
				(latest) => findWapSnapshot(latest, wapId),
				() => undefined,
			);
			if (recovered) {
				return stagedAppendFromSnapshot(
					recovered,
					wapId,
					batchHash,
					next,
					rowCount,
				);
			}
			if (!isRetryableCommitError(error)) {
				throw error;
			}
			lastError = error;
			if (attempt < settings.retries) {
				await waitToRetry(context.signal, attempt);
			}
		}
	}
	throw lastError;
}

async function commitWapAppend(
	loadMetadata: () => Promise<IcebergCheckpointMetadata>,
	publish: (snapshotId: bigint) => Promise<void>,
	staged: StagedIcebergAppend,
	previous: IcebergSinkCheckpoint | undefined,
	next: IcebergSinkCheckpoint,
	settings: CheckpointedAppendSettings,
	context: SinkContext,
): Promise<IcebergSinkCheckpoint> {
	const metadata = await loadMetadata();
	const current = readSinkCheckpointForCommit(
		metadata,
		settings,
		previous,
		context,
		true,
	);
	const recovered = checkpointAlreadyCommitted(current, previous, next, {
		metadata,
		staged: [staged],
		settings,
		context,
	});
	if (recovered) {
		return recovered;
	}

	const snapshot = findWapSnapshot(metadata, staged.wapId);
	if (!snapshot) {
		throw new Error(`Iceberg staged WAP snapshot ${staged.wapId} is missing`);
	}
	const batchLength = Number(
		next.recordsCommitted - previousRecordsCommitted(previous),
	);
	stagedAppendFromSnapshot(
		snapshot,
		staged.wapId,
		staged.batchHash,
		next,
		batchLength,
	);
	const snapshotId = icebergSnapshotId(snapshot["snapshot-id"]);

	try {
		context.signal.throwIfAborted();
		await publish(snapshotId);
	} catch (error) {
		const committed = await loadMetadata()
			.then((latest) =>
				checkpointAlreadyCommitted(
					readSinkCheckpointForCommit(
						latest,
						settings,
						previous,
						context,
						false,
					),
					previous,
					next,
					{
						metadata: latest,
						staged: [staged],
						settings,
						context,
					},
				),
			)
			.catch(() => undefined);
		if (committed) {
			return committed;
		}
		throw error;
	}

	const published = await loadMetadata();
	const committed = checkpointAlreadyCommitted(
		readSinkCheckpointForCommit(published, settings, previous, context, false),
		previous,
		next,
		{
			metadata: published,
			staged: [staged],
			settings,
			context,
		},
	);
	if (!committed) {
		throw new Error(`Iceberg did not publish checkpoint ${next.checkpointId}`);
	}
	return committed;
}

async function commitWapAppendGroup(
	loadMetadata: () => Promise<IcebergCheckpointMetadata>,
	publish: (snapshotIds: readonly bigint[]) => Promise<void>,
	staged: readonly StagedIcebergAppend[],
	previous: IcebergSinkCheckpoint | undefined,
	next: IcebergSinkCheckpoint,
	settings: CheckpointedAppendSettings,
	context: SinkContext,
): Promise<IcebergSinkCheckpoint> {
	const wapIds = new Set<string>();
	const snapshotIds = new Set<bigint>();
	let stagedRows = 0n;
	for (const append of staged) {
		if (
			!isIcebergSinkWapIdForCheckpoint(
				append.wapId,
				next,
				settings.branch,
				true,
			) ||
			wapIds.has(append.wapId)
		) {
			throw new Error("Iceberg staged appends have invalid writer IDs");
		}
		if (snapshotIds.has(append.snapshotId)) {
			throw new Error("Iceberg staged writers share a snapshot ID");
		}
		wapIds.add(append.wapId);
		snapshotIds.add(append.snapshotId);
		stagedRows += BigInt(append.rowCount);
	}
	if (
		stagedRows !==
		next.recordsCommitted - previousRecordsCommitted(previous)
	) {
		throw new Error("Iceberg staged writers do not cover the checkpoint batch");
	}

	const metadata = await loadMetadata();
	const current = readSinkCheckpointForCommit(
		metadata,
		settings,
		previous,
		context,
		true,
	);
	const recovered = checkpointAlreadyCommitted(current, previous, next, {
		metadata,
		staged,
		settings,
		context,
	});
	if (recovered) {
		return recovered;
	}

	for (const append of staged) {
		const snapshot = findWapSnapshot(metadata, append.wapId);
		if (!snapshot) {
			throw new Error(`Iceberg staged WAP snapshot ${append.wapId} is missing`);
		}
		const verified = stagedAppendFromSnapshot(
			snapshot,
			append.wapId,
			append.batchHash,
			next,
			append.rowCount,
		);
		if (verified.snapshotId !== append.snapshotId) {
			throw new Error(`Iceberg staged WAP snapshot ${append.wapId} changed`);
		}
	}

	try {
		context.signal.throwIfAborted();
		await publish(staged.map(({ snapshotId }) => snapshotId));
	} catch (error) {
		const committed = await loadMetadata()
			.then((latest) =>
				checkpointAlreadyCommitted(
					readSinkCheckpointForCommit(
						latest,
						settings,
						previous,
						context,
						false,
					),
					previous,
					next,
					{
						metadata: latest,
						staged,
						settings,
						context,
					},
				),
			)
			.catch(() => undefined);
		if (committed) {
			return committed;
		}
		throw error;
	}

	const published = await loadMetadata();
	const committed = checkpointAlreadyCommitted(
		readSinkCheckpointForCommit(published, settings, previous, context, false),
		previous,
		next,
		{
			metadata: published,
			staged,
			settings,
			context,
		},
	);
	if (!committed) {
		throw new Error(`Iceberg did not publish checkpoint ${next.checkpointId}`);
	}
	return committed;
}

function stagedAppendFromSnapshot(
	snapshot: IcebergSnapshotMetadata,
	wapId: string,
	batchHash: string,
	next: IcebergSinkCheckpoint,
	batchLength: number,
): StagedIcebergAppend {
	const summary = snapshot.summary;
	if (
		summary?.["wap.id"] !== wapId ||
		summary[FLINK_CHECKPOINT_SUMMARY.jobId] !== next.jobId ||
		summary[FLINK_CHECKPOINT_SUMMARY.sinkId] !== next.sinkId ||
		summary[FLINK_CHECKPOINT_SUMMARY.checkpointId] !==
			next.checkpointId.toString() ||
		summary[FLINK_CHECKPOINT_SUMMARY.recordsCommitted] !==
			next.recordsCommitted.toString() ||
		summary[FLINK_CHECKPOINT_SUMMARY.version] !== "1" ||
		summary[FLINK_CHECKPOINT_SUMMARY.batchHash] !== batchHash ||
		summary["added-records"] !== String(batchLength)
	) {
		throw new Error(
			`Iceberg staged WAP snapshot ${wapId} does not match its batch`,
		);
	}
	return {
		snapshotId: icebergSnapshotId(snapshot["snapshot-id"]),
		wapId,
		batchHash,
		rowCount: batchLength,
	};
}

function findWapSnapshot(
	metadata: IcebergCheckpointMetadata,
	wapId: string,
): IcebergSnapshotMetadata | undefined {
	let match: IcebergSnapshotMetadata | undefined;
	for (const snapshot of metadata.snapshots ?? []) {
		if (snapshot.summary?.["wap.id"] !== wapId) {
			continue;
		}
		if (match) {
			throw new Error(`Iceberg metadata has duplicate staged WAP ID ${wapId}`);
		}
		match = snapshot;
	}
	return match;
}

function icebergSnapshotId(value: bigint | number | string): bigint {
	if (typeof value === "number" && !Number.isSafeInteger(value)) {
		throw new Error("Iceberg staged snapshot ID is not a safe integer");
	}
	let id: bigint;
	try {
		id = BigInt(value);
	} catch (cause) {
		throw new Error("Invalid Iceberg staged snapshot ID", { cause });
	}
	if (id < 1n) {
		throw new Error("Iceberg staged snapshot ID must be positive");
	}
	return id;
}

async function hashBatch<T extends object>(
	rows: AppendRows<T>,
	formatVersion: 3 | 4,
	signal: AbortSignal,
): Promise<{ readonly hash: string; readonly rowCount: number }> {
	if (formatVersion === 3) {
		const rowHashes: string[] = [];
		for await (const row of rows) {
			signal.throwIfAborted();
			rowHashes.push(
				createHash("sha256").update(stableSerialize(row)).digest("hex"),
			);
		}
		rowHashes.sort(compareStrings);
		const hash = createHash("sha256");
		for (const rowHash of rowHashes) hash.update(rowHash).update("\n");
		return { hash: hash.digest("hex"), rowCount: rowHashes.length };
	}

	const modulus = 1n << 256n;
	const mask = modulus - 1n;
	let sum = 0n;
	let xor = 0n;
	let count = 0n;
	for await (const row of rows) {
		signal.throwIfAborted();
		const rowHash = BigInt(
			`0x${createHash("sha256").update(stableSerialize(row)).digest("hex")}`,
		);
		sum = (sum + rowHash) & mask;
		xor ^= rowHash;
		count += 1n;
	}
	if (count === 0n) {
		throw new Error("Iceberg checkpoint batches must contain at least one row");
	}
	const hash = createHash("sha256")
		.update(
			`v4:${count}:${sum.toString(16).padStart(64, "0")}:${xor.toString(16).padStart(64, "0")}`,
		)
		.digest("hex");
	return { hash, rowCount: Number(count) };
}

function stableSerialize(
	value: unknown,
	ancestors = new Set<object>(),
): string {
	if (value === null) {
		return "null";
	}
	if (value === undefined) {
		return "undefined";
	}
	switch (typeof value) {
		case "boolean":
			return value ? "boolean:true" : "boolean:false";
		case "string":
			return `string:${JSON.stringify(value)}`;
		case "bigint":
			return `bigint:${value.toString()}`;
		case "number":
			if (Number.isNaN(value)) {
				return "number:NaN";
			}
			if (value === Number.POSITIVE_INFINITY) {
				return "number:+Infinity";
			}
			if (value === Number.NEGATIVE_INFINITY) {
				return "number:-Infinity";
			}
			return `number:${Object.is(value, -0) ? "-0" : value.toString()}`;
		case "object":
			return stableSerializeObject(value, ancestors);
		default:
			throw new TypeError(
				`Iceberg checkpoint rows cannot contain ${typeof value}`,
			);
	}
}

function stableSerializeObject(value: object, ancestors: Set<object>): string {
	if (ancestors.has(value)) {
		throw new TypeError(
			"Iceberg checkpoint rows cannot contain circular values",
		);
	}
	ancestors.add(value);
	try {
		if (value instanceof Date) {
			if (Number.isNaN(value.getTime())) {
				throw new TypeError(
					"Iceberg checkpoint rows cannot contain invalid dates",
				);
			}
			return `date:${value.toISOString()}`;
		}
		if (ArrayBuffer.isView(value)) {
			const bytes = new Uint8Array(
				value.buffer,
				value.byteOffset,
				value.byteLength,
			);
			const type = value.constructor.name;
			return `view:${type}:${Array.from(bytes).join(",")}`;
		}
		if (value instanceof ArrayBuffer) {
			return `array-buffer:${Array.from(new Uint8Array(value)).join(",")}`;
		}
		if (Array.isArray(value)) {
			const entries = value.map((item) => stableSerialize(item, ancestors));
			return `array:${JSON.stringify(entries)}`;
		}
		if (value instanceof Map) {
			const entries = [...value]
				.map(([key, entry]) =>
					JSON.stringify([
						stableSerialize(key, ancestors),
						stableSerialize(entry, ancestors),
					]),
				)
				.sort(compareStrings);
			return `map:${JSON.stringify(entries)}`;
		}
		if (value instanceof Set) {
			const entries = [...value]
				.map((entry) => stableSerialize(entry, ancestors))
				.sort(compareStrings);
			return `set:${JSON.stringify(entries)}`;
		}
		const prototype = Object.getPrototypeOf(value) as {
			readonly constructor?: { readonly name?: string };
		} | null;
		const type =
			prototype === null
				? "null-prototype"
				: prototype === Object.prototype
					? "object"
					: (prototype.constructor?.name ?? "object");
		const fields = Object.keys(value)
			.sort(compareStrings)
			.map(
				(key) =>
					[
						key,
						stableSerialize((value as Record<string, unknown>)[key], ancestors),
					] as const,
			);
		return `object:${JSON.stringify([type, fields])}`;
	} finally {
		ancestors.delete(value);
	}
}

function compareStrings(left: string, right: string): number {
	return left < right ? -1 : 1;
}

function nextCheckpoint(
	jobId: string,
	sinkId: string,
	previous: IcebergSinkCheckpoint | undefined,
	batchLength: number,
): IcebergSinkCheckpoint {
	return {
		jobId,
		sinkId,
		checkpointId: previousCheckpointId(previous) + 1n,
		recordsCommitted: previousRecordsCommitted(previous) + BigInt(batchLength),
	};
}

function validateRestoredCheckpoint(
	value: unknown,
	jobId: string,
	sinkId: string,
): IcebergSinkCheckpoint {
	if (
		!isIcebergSinkCheckpoint(value) ||
		value.jobId !== jobId ||
		value.sinkId !== sinkId ||
		value.checkpointId < 1n ||
		value.recordsCommitted < 1n
	) {
		throw new Error("Invalid restored Iceberg sink checkpoint state");
	}
	return value;
}

function readSinkCheckpointForCommit(
	metadata: IcebergCheckpointMetadata,
	settings: CheckpointedAppendSettings,
	previous: IcebergSinkCheckpoint | undefined,
	context: SinkContext,
	allowIncompleteHistory: boolean,
): IcebergSinkCheckpoint | undefined {
	try {
		return readIcebergSinkCheckpoint(
			metadata,
			settings.branch,
			settings.jobId,
			settings.sinkId,
			{ rejectIncompleteHistory: true },
		);
	} catch (error) {
		if (!(error instanceof IncompleteIcebergSinkCheckpointHistoryError)) {
			throw error;
		}
		if (context.hasPendingCheckpointCommit || !allowIncompleteHistory) {
			throw error;
		}
		if (previous || settings.allowFreshStartWithIncompleteHistory) {
			return previous;
		}
		throw error;
	}
}

function checkpointAlreadyCommitted(
	current: IcebergSinkCheckpoint | undefined,
	previous: IcebergSinkCheckpoint | undefined,
	next: IcebergSinkCheckpoint,
	proof?: {
		readonly metadata: IcebergCheckpointMetadata;
		readonly staged: readonly StagedIcebergAppend[];
		readonly settings: CheckpointedAppendSettings;
		readonly context: SinkContext;
	},
): IcebergSinkCheckpoint | undefined {
	if (current && current.checkpointId >= next.checkpointId) {
		if (current.recordsCommitted < next.recordsCommitted) {
			throw new Error(
				`Iceberg checkpoint ${current.checkpointId} is missing committed records`,
			);
		}
		if (proof) {
			assertPublishedWapWriterSet(
				proof.metadata,
				proof.staged,
				previous,
				next,
				proof.settings,
				proof.context,
			);
		}
		return current;
	}
	if (previous) {
		if (
			!current ||
			current.checkpointId !== previous.checkpointId ||
			current.recordsCommitted !== previous.recordsCommitted
		) {
			throw new Error(
				`Iceberg table checkpoint for job ${next.jobId} and sink ${next.sinkId} ` +
					"changed while this batch was being written",
			);
		}
	} else if (current) {
		throw new Error(
			`Iceberg table already has a checkpoint for job ${next.jobId} and sink ` +
				`${next.sinkId}, but this execution has no restored checkpoint state`,
		);
	}
	return undefined;
}

function assertPublishedWapWriterSet(
	metadata: IcebergCheckpointMetadata,
	staged: readonly StagedIcebergAppend[],
	previous: IcebergSinkCheckpoint | undefined,
	next: IcebergSinkCheckpoint,
	settings: CheckpointedAppendSettings,
	context: SinkContext,
): void {
	const expected = new Map(staged.map((append) => [append.wapId, append]));
	const actual = new Set<string>();
	const snapshotsById = new Map(
		metadata.snapshots!.map((snapshot) => [
			icebergSnapshotId(snapshot["snapshot-id"]),
			snapshot,
		]),
	);
	const ancestry = readIcebergSinkWapAncestry(
		metadata,
		settings.branch,
		settings.jobId,
		settings.sinkId,
		{
			...(previous && { stopAtCheckpointId: previous.checkpointId }),
			allowIncompleteHistory:
				!context.hasPendingCheckpointCommit &&
				settings.allowFreshStartWithIncompleteHistory,
		},
	);

	for (const publishedSnapshot of ancestry) {
		const summary = publishedSnapshot.summary;
		const wapId = summary?.["published-wap-id"] ?? summary?.["wap.id"];
		if (
			!wapId ||
			(!isIcebergSinkWapIdForCheckpoint(wapId, next, settings.branch, false) &&
				!isIcebergSinkWapIdForCheckpoint(wapId, next, settings.branch, true))
		) {
			continue;
		}
		const append = expected.get(wapId);
		if (!append) {
			throw new Error(`Iceberg published an unexpected WAP writer ${wapId}`);
		}
		if (actual.has(wapId)) {
			throw new Error(`Iceberg published WAP writer ${wapId} more than once`);
		}

		let sourceSnapshot: IcebergSnapshotMetadata | undefined;
		if (summary?.["published-wap-id"] === wapId) {
			const sourceSnapshotId = summary["source-snapshot-id"];
			if (sourceSnapshotId === undefined) {
				throw new Error(
					`Iceberg published WAP writer ${wapId} without a source snapshot`,
				);
			}
			const sourceId = icebergSnapshotId(sourceSnapshotId);
			if (sourceId !== append.snapshotId) {
				throw new Error(
					`Iceberg published WAP writer ${wapId} from a different snapshot`,
				);
			}
			sourceSnapshot = snapshotsById.get(sourceId);
		} else {
			const publishedId = icebergSnapshotId(publishedSnapshot["snapshot-id"]);
			if (publishedId !== append.snapshotId) {
				throw new Error(
					`Iceberg published WAP writer ${wapId} from a different snapshot`,
				);
			}
			sourceSnapshot = publishedSnapshot;
		}
		if (sourceSnapshot) {
			stagedAppendFromSnapshot(
				sourceSnapshot,
				wapId,
				append.batchHash,
				next,
				append.rowCount,
			);
		} else {
			const evidence = readIcebergSinkWapEvidence(wapId);
			if (
				evidence?.batchHash !== append.batchHash ||
				evidence.rowCount !== append.rowCount
			) {
				throw new Error(
					`Iceberg published WAP writer ${wapId} does not prove its staged batch`,
				);
			}
		}
		actual.add(wapId);
	}

	for (const wapId of expected.keys()) {
		if (!actual.has(wapId)) {
			throw new Error(`Iceberg has not published expected WAP writer ${wapId}`);
		}
	}
}

function isRetryableCommitError(error: unknown): boolean {
	if (!error || typeof error !== "object") {
		return false;
	}
	const candidate = error as {
		readonly icebergCode?: unknown;
		readonly code?: unknown;
		readonly status?: unknown;
	};
	return (
		candidate.icebergCode === "COMMIT_CONFLICT" ||
		candidate.icebergCode === "COMMIT_STATE_UNKNOWN" ||
		candidate.code === "COMMIT_CONFLICT" ||
		candidate.code === "COMMIT_STATE_UNKNOWN" ||
		candidate.status === 409
	);
}

async function waitToRetry(
	signal: AbortSignal,
	attempt: number,
): Promise<void> {
	signal.throwIfAborted();
	const delayMs = Math.min(25 * 2 ** attempt, 1_000);
	await new Promise<void>((resolve, reject) => {
		const onAbort = () => {
			clearTimeout(timer);
			reject(signal.reason);
		};
		const timer = setTimeout(() => {
			signal.removeEventListener("abort", onAbort);
			resolve();
		}, delayMs);
		signal.addEventListener("abort", onAbort, { once: true });
		if (signal.aborted) {
			onAbort();
		}
	});
	signal.throwIfAborted();
}

async function* valuesOnly<T extends object>(
	records: AsyncIterable<StreamRecord<T>>,
	signal: AbortSignal,
): AsyncGenerator<T, void, unknown> {
	for await (const { value } of records) {
		signal.throwIfAborted();
		yield value;
	}
}
