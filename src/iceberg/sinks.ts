import type { SinkContext, StreamRecord, StreamSink } from "../stream/types.js";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import {
	FLINK_CHECKPOINT_SUMMARY,
	IncompleteIcebergSinkCheckpointHistoryError,
	icebergSinkCheckpointSummary,
	icebergSinkStateKey,
	isIcebergSinkWapIdForCheckpoint,
	isIcebergSinkCheckpoint,
	readIcebergSinkCheckpoint,
} from "./checkpoint.js";
import type {
	IcebergCheckpointMetadata,
	IcebergSinkCheckpoint,
} from "./checkpoint.js";
import type { AppendRows } from "./sink-rows.js";
import { snapshotCheckpointRow } from "./sink-rows.js";
import type { CheckpointBatch } from "./sink-batches.js";
import {
	CheckpointBatchBuffer,
	checkpointWriterBatches,
} from "./sink-batches.js";
import {
	withCommitRetries,
	previousRecordsCommitted,
	stageWapAppend,
	commitWapAppend,
	commitWapAppendGroup,
	readSinkCheckpointForCommit,
	checkpointAlreadyCommitted,
} from "./sink-wap.js";
import type {
	CheckpointedAppendSettings,
	StagedIcebergAppend,
} from "./sink-wap.js";

/** A table handle that {@link icebergAppendSink} appends to. */
export interface IcebergAppendTarget<T extends object, TOptions, TResult> {
	/** Append rows with the given write options. */
	append(rows: AppendRows<T>, options?: TOptions): Promise<TResult>;
}

/**
 * Append a bounded stream to a table handle with a single `table.append()`
 * call that reads the rows as they arrive. The sink's result is the result
 * of `append()`. The sink is not coordinated with checkpoints, so writing
 * fails when checkpointing is enabled; use
 * {@link icebergCheckpointedAppendSink} instead. It runs at parallelism 1.
 */
export function icebergAppendSink<T extends object, TOptions, TResult>(
	table: IcebergAppendTarget<T, TOptions, TResult>,
	options?: TOptions,
): StreamSink<T, TResult> {
	return {
		name: "Iceberg Append Sink",
		deliveryGuarantee: "at-least-once",
		async write(records, context) {
			assertAppendSinkCheckpointingDisabled(context, "icebergAppendSink");
			return table.append(valuesOnly(records, context.signal), options);
		},
	};
}

/** A REST catalog that {@link restIcebergAppendSink} appends through. */
export interface RestIcebergAppendCatalog<
	T extends object,
	TIdentifier,
	TOptions,
	TResult,
> {
	/** Append rows to the identified table with the given write options. */
	append(
		identifier: TIdentifier,
		rows: AppendRows<T>,
		options?: TOptions,
	): Promise<TResult>;
}

/** A REST catalog that loads tables for {@link restIcebergAppendSink}. */
export interface RestIcebergAppendTableLoader<
	T extends object,
	TIdentifier,
	TOptions,
	TResult,
> {
	loadTable(
		identifier: TIdentifier,
		options?: { readonly signal?: AbortSignal },
	): Promise<IcebergAppendTarget<T, TOptions, TResult>>;
}

/**
 * Append a bounded stream to a REST catalog table as rows arrive. Like
 * {@link icebergAppendSink}, it fails when checkpointing is enabled; use
 * {@link restIcebergCheckpointedAppendSink} instead.
 */
export function restIcebergAppendSink<
	T extends object,
	TIdentifier,
	TOptions,
	TResult,
>(
	catalog:
		| RestIcebergAppendCatalog<T, TIdentifier, TOptions, TResult>
		| RestIcebergAppendTableLoader<T, TIdentifier, TOptions, TResult>,
	identifier: TIdentifier,
	options?: TOptions,
): StreamSink<T, TResult> {
	return {
		name: "REST Iceberg Append Sink",
		deliveryGuarantee: "at-least-once",
		async write(records, context) {
			assertAppendSinkCheckpointingDisabled(context, "restIcebergAppendSink");
			if ("append" in catalog) {
				return catalog.append(
					identifier,
					valuesOnly(records, context.signal),
					options,
				);
			}
			const table = await catalog.loadTable(identifier, {
				signal: context.signal,
			});
			return table.append(valuesOnly(records, context.signal), options);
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

/**
 * Write options that the checkpointed sinks set on every append, so the
 * table's write options must accept them. `writeOptions` cannot set them.
 */
export interface IcebergCheckpointAppendControls {
	/** Branch to commit to: the sink's `branch`. */
	readonly branch?: string;
	/** The job's cancellation signal. */
	readonly signal?: AbortSignal;
	/** Snapshot summary properties, including the sink's progress. */
	readonly snapshotSummary?: Readonly<Record<string, string>>;
	/** Catalog commit retries. The sink passes 0 and retries commits itself. */
	readonly retries?: number;
	/** Stage the append as an unpublished write-audit-publish snapshot. */
	readonly stageOnly?: boolean;
	/** Write-audit-publish ID of the staged snapshot. */
	readonly wapId?: string;
}

/** Options for the checkpointed Iceberg append sinks. */
export interface IcebergCheckpointedAppendOptions<
	TWriteOptions extends IcebergCheckpointAppendControls,
> {
	/**
	 * Stable ID of the job, recorded with the sink's progress in the table.
	 * Reuse it on recovery. With checkpointing, a run that restores no
	 * checkpoint fails if the table already holds progress for this `jobId`
	 * and `sinkId`.
	 */
	readonly jobId: string;
	/** Stable ID of this sink within the job. Reuse it on recovery. */
	readonly sinkId: string;
	/** Branch to publish to. Defaults to `"main"`. Reuse it on recovery. */
	readonly branch?: string;
	/** Memory batch size before spill; also controls non-checkpoint append batches. */
	readonly checkpointEveryRecords?: number;
	/** Directory used to spill large checkpoint batches; defaults to the OS temp directory. */
	readonly temporaryDirectory?: string;
	/**
	 * Number of Iceberg writers that stage each checkpoint batch concurrently,
	 * each as its own snapshot. Rows are split among them by a hash of the
	 * row. Defaults to 1.
	 */
	readonly writerParallelism?: number;
	/**
	 * Times to retry a staging or publishing commit that fails with a commit
	 * conflict or an unknown commit state. Defaults to 3.
	 */
	readonly retries?: number;
	/** Allow a new sink ID to start when retained snapshot ancestry is incomplete. */
	readonly allowFreshStartWithIncompleteHistory?: boolean;
	/** Extra summary properties for every snapshot the sink writes. */
	readonly snapshotSummary?: Readonly<Record<string, string>>;
	/**
	 * Other write options for every append, such as `maxRowsPerFile` or
	 * `partitionWriter`.
	 */
	readonly writeOptions?: Omit<
		TWriteOptions,
		keyof IcebergCheckpointAppendControls
	>;
}

/** Result of a checkpointed Iceberg sink when its input ends. */
export interface IcebergCheckpointedSinkResult {
	/** The `jobId` option the sink was created with. */
	readonly jobId: string;
	/** The `sinkId` option the sink was created with. */
	readonly sinkId: string;
	/**
	 * Last checkpoint the sink published, or `undefined` if it has published
	 * none. Without checkpointing, each batch the sink appends counts as a
	 * checkpoint.
	 */
	readonly checkpointId: bigint | undefined;
	/** Rows the sink has published, counting progress restored from a checkpoint. */
	readonly recordsCommitted: bigint;
}

/**
 * A table handle that {@link icebergCheckpointedAppendSink} writes to, such
 * as a `LocalTable` from iceberg-typescript.
 */
export interface LocalIcebergCheckpointedAppendTarget<
	T extends object,
	TWriteOptions extends IcebergCheckpointAppendControls,
> {
	/**
	 * Table metadata with its snapshots and refs. The sink reads it from the
	 * handle that `refresh()` returns.
	 */
	readonly metadata: IcebergCheckpointMetadata;
	/** Load the latest table metadata into a new handle. */
	refresh(): Promise<LocalIcebergCheckpointedAppendTarget<T, TWriteOptions>>;
	/**
	 * Run `work` in one table transaction. The sink stages appends with it,
	 * and publishes several writers' snapshots together.
	 */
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
	/** Publish a staged snapshot to a branch, for a checkpoint with one writer. */
	cherryPick(
		snapshotId: bigint,
		options?: {
			readonly branch?: string;
			readonly signal?: AbortSignal;
			readonly retries?: number;
		},
	): Promise<LocalIcebergCheckpointedAppendTarget<T, TWriteOptions>>;
}

/**
 * Append a stream to an Iceberg table handle exactly once, in step with job
 * checkpoints.
 *
 * At each checkpoint barrier, the sink stages the rows it received since the
 * previous barrier as unpublished write-audit-publish (WAP) snapshots, one
 * per writer. Once the checkpoint that records them is saved, it publishes
 * them to the branch in one commit, with the checkpoint ID and cumulative
 * row count in the snapshot summary. Recovery and retries read that
 * progress back from the table to finish or verify a publication instead of
 * appending twice. Rows become visible when their checkpoint completes; the
 * final checkpoint at the end of the input publishes the rest.
 *
 * Without checkpointing, the sink appends a snapshot for every
 * `checkpointEveryRecords` rows as they arrive, and one for the rest at the
 * end. It runs at parallelism 1.
 *
 * @throws TypeError if `jobId`, `sinkId`, `branch`, or `temporaryDirectory`
 * is empty, or `allowFreshStartWithIncompleteHistory` is not a boolean.
 * @throws RangeError if `checkpointEveryRecords` or `writerParallelism` is
 * not a positive safe integer, or `retries` is not a non-negative one.
 * @example
 * ```ts
 * const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
 * env.fromElements({ customer_id: 'a', amount: 12 }).sinkTo(
 *   icebergCheckpointedAppendSink(table, { jobId: 'purchases', sinkId: 'purchase-table' }),
 * );
 * await env.execute('purchases');
 * ```
 */
export function icebergCheckpointedAppendSink<
	T extends object,
	TWriteOptions extends IcebergCheckpointAppendControls,
>(
	table: LocalIcebergCheckpointedAppendTarget<T, TWriteOptions>,
	options: IcebergCheckpointedAppendOptions<TWriteOptions>,
): StreamSink<T, IcebergCheckpointedSinkResult> {
	return checkpointedAppendSink(
		"Iceberg Checkpointed Append Sink",
		localCheckpointedAppendTable(table),
		options,
	);
}

function localCheckpointedAppendTable<
	T extends object,
	TWriteOptions extends IcebergCheckpointAppendControls,
>(
	table: LocalIcebergCheckpointedAppendTarget<T, TWriteOptions>,
): CheckpointedAppendTable<T, TWriteOptions> {
	return {
		loadMetadata: async () => (await table.refresh()).metadata,
		async transaction(work, signal) {
			const fresh = await table.refresh();
			signal.throwIfAborted();
			await fresh.transaction(
				(transaction) =>
					work({
						get metadata() {
							return transaction.table.metadata;
						},
						append: (rows, appendOptions) =>
							transaction.table.append(rows, appendOptions),
						cherryPick: (snapshotId, cherryPickOptions) =>
							transaction.table.cherryPick(snapshotId, cherryPickOptions),
					}),
				{ signal },
			);
		},
		async cherryPick(snapshotId, cherryPickOptions) {
			const fresh = await table.refresh();
			await fresh.cherryPick(snapshotId, cherryPickOptions);
		},
	};
}

/** A REST catalog that {@link restIcebergCheckpointedAppendSink} writes through. */
export interface RestIcebergCheckpointedAppendCatalog<
	T extends object,
	TIdentifier,
	TWriteOptions extends IcebergCheckpointAppendControls,
> {
	/** Load the table's metadata. The sink always asks for all snapshots. */
	loadTableMetadata(
		identifier: TIdentifier,
		options?: {
			readonly signal?: AbortSignal;
			readonly snapshots?: "all";
		},
	): Promise<{ readonly metadata: IcebergCheckpointMetadata }>;
	/**
	 * Run `work` in one table transaction. The sink passes `retries: 0` and
	 * retries itself. The transaction's `cherryPick` is needed only to
	 * publish several writers' snapshots together.
	 */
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
	/** Publish a staged snapshot to a branch, for a checkpoint with one writer. */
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

/**
 * Append a stream to a REST catalog table exactly once, in step with job
 * checkpoints. It stages, publishes, and recovers like
 * {@link icebergCheckpointedAppendSink}. Publishing several writers'
 * snapshots together, as `writerParallelism` above 1 can require, fails
 * unless the catalog's transaction provides `cherryPick()`.
 *
 * @throws TypeError if `jobId`, `sinkId`, `branch`, or `temporaryDirectory`
 * is empty, or `allowFreshStartWithIncompleteHistory` is not a boolean.
 * @throws RangeError if `checkpointEveryRecords` or `writerParallelism` is
 * not a positive safe integer, or `retries` is not a non-negative one.
 */
export function restIcebergCheckpointedAppendSink<
	T extends object,
	TIdentifier,
	TWriteOptions extends IcebergCheckpointAppendControls,
>(
	catalog: RestIcebergCheckpointedAppendCatalog<T, TIdentifier, TWriteOptions>,
	identifier: TIdentifier,
	options: IcebergCheckpointedAppendOptions<TWriteOptions>,
): StreamSink<T, IcebergCheckpointedSinkResult> {
	return checkpointedAppendSink(
		"REST Iceberg Checkpointed Append Sink",
		restCheckpointedAppendTable(catalog, identifier),
		options,
	);
}

function restCheckpointedAppendTable<
	T extends object,
	TIdentifier,
	TWriteOptions extends IcebergCheckpointAppendControls,
>(
	catalog: RestIcebergCheckpointedAppendCatalog<T, TIdentifier, TWriteOptions>,
	identifier: TIdentifier,
): CheckpointedAppendTable<T, TWriteOptions> {
	return {
		loadMetadata: async (signal) =>
			(
				await catalog.loadTableMetadata(identifier, {
					signal,
					snapshots: "all",
				})
			).metadata,
		async transaction(work, signal) {
			await catalog.transaction(
				identifier,
				(transaction) =>
					work({
						get metadata() {
							return transaction.table.metadata;
						},
						append: (rows, appendOptions) =>
							transaction.append(rows, appendOptions),
						...(transaction.cherryPick && {
							cherryPick: (
								snapshotId: bigint,
								cherryPickOptions: IcebergCherryPickOptions,
							) => transaction.cherryPick!(snapshotId, cherryPickOptions),
						}),
					}),
				{ signal, retries: 0 },
			);
		},
		async cherryPick(snapshotId, cherryPickOptions) {
			await catalog.cherryPick(identifier, snapshotId, cherryPickOptions);
		},
	};
}

/** Table operations shared by the local and REST checkpointed append sinks. */
interface CheckpointedAppendTable<T extends object, TWriteOptions> {
	/** Load the current table metadata with every retained snapshot. */
	loadMetadata(signal: AbortSignal): Promise<IcebergCheckpointMetadata>;
	/** Run `work` in one table transaction without catalog retries. */
	transaction(
		work: (
			transaction: CheckpointedAppendTransaction<T, TWriteOptions>,
		) => Promise<void>,
		signal: AbortSignal,
	): Promise<void>;
	/** Publish one staged snapshot to a branch. */
	cherryPick(
		snapshotId: bigint,
		options: IcebergCherryPickOptions,
	): Promise<void>;
}

interface CheckpointedAppendTransaction<T extends object, TWriteOptions> {
	readonly metadata: IcebergCheckpointMetadata;
	append(rows: AppendRows<T>, options: TWriteOptions): Promise<unknown>;
	/** Missing when the catalog can't cherry-pick inside a transaction. */
	readonly cherryPick?: (
		snapshotId: bigint,
		options: IcebergCherryPickOptions,
	) => Promise<unknown>;
}

interface IcebergCherryPickOptions {
	readonly branch: string;
	readonly signal: AbortSignal;
	readonly retries: number;
}

function checkpointedAppendSink<
	T extends object,
	TWriteOptions extends IcebergCheckpointAppendControls,
>(
	name: string,
	table: CheckpointedAppendTable<T, TWriteOptions>,
	options: IcebergCheckpointedAppendOptions<TWriteOptions>,
): StreamSink<T, IcebergCheckpointedSinkResult> {
	const settings = checkpointSettings(options);
	const stateKey = icebergSinkStateKey(
		settings.jobId,
		settings.sinkId,
		settings.branch,
	);

	return createCheckpointedSink({
		name,
		stateKey,
		...settings,
		loadCheckpoint: async (signal, context) => {
			const metadata = await table.loadMetadata(signal);
			signal.throwIfAborted();
			return readIcebergSinkCheckpoint(
				metadata,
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
		stageBatch: async (batch, next, context) =>
			Promise.all(
				checkpointWriterBatches(batch, settings.writerParallelism).map(
					(writerBatch) =>
						stageWapAppend(
							() => table.loadMetadata(context.signal),
							(wapId, batchHash) =>
								table.transaction(async (transaction) => {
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
								}, context.signal),
							writerBatch.rows,
							writerBatch.rowCount,
							writerBatch.hashFormatVersion,
							next,
							settings,
							context,
							writerBatch.writerId,
						),
				),
			),
		commitStagedBatch: (staged, previous, next, context) =>
			commitStagedAppends(table, settings, staged, previous, next, context),
		commitBatch: (rows, previous, next, context) =>
			commitAppendBatch(
				table,
				options,
				settings,
				rows,
				previous,
				next,
				context,
			),
	});
}

/** Publish the snapshots staged for one checkpoint. */
function commitStagedAppends<T extends object, TWriteOptions>(
	table: CheckpointedAppendTable<T, TWriteOptions>,
	settings: CheckpointedAppendSettings,
	staged: readonly StagedIcebergAppend[],
	previous: IcebergSinkCheckpoint | undefined,
	next: IcebergSinkCheckpoint,
	context: SinkContext,
): Promise<IcebergSinkCheckpoint> {
	const loadMetadata = () => table.loadMetadata(context.signal);
	const [single] = staged;
	if (
		single &&
		staged.length === 1 &&
		isIcebergSinkWapIdForCheckpoint(single.wapId, next, settings.branch, false)
	) {
		return commitWapAppend(
			loadMetadata,
			(snapshotId) =>
				table.cherryPick(snapshotId, {
					branch: settings.branch,
					signal: context.signal,
					retries: settings.retries,
				}),
			single,
			previous,
			next,
			settings,
			context,
		);
	}
	return commitWapAppendGroup(
		loadMetadata,
		(snapshotIds) =>
			withCommitRetries(settings.retries, context.signal, (attempt) =>
				table.transaction(async (transaction) => {
					const current = readSinkCheckpointForCommit(
						transaction.metadata,
						settings,
						previous,
						context,
						attempt === 0,
						staged,
					);
					if (
						checkpointAlreadyCommitted(current, previous, next, {
							metadata: transaction.metadata,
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
				}, context.signal),
			),
		staged,
		previous,
		next,
		settings,
		context,
	);
}

/** Append one batch directly, for sinks that run without graph checkpoints. */
async function commitAppendBatch<
	T extends object,
	TWriteOptions extends IcebergCheckpointAppendControls,
>(
	table: CheckpointedAppendTable<T, TWriteOptions>,
	options: IcebergCheckpointedAppendOptions<TWriteOptions>,
	settings: CheckpointedAppendSettings,
	rows: readonly T[],
	previous: IcebergSinkCheckpoint | undefined,
	next: IcebergSinkCheckpoint,
	context: SinkContext,
): Promise<IcebergSinkCheckpoint> {
	let committed = next;
	await withCommitRetries(settings.retries, context.signal, (attempt) =>
		table.transaction(async (transaction) => {
			const current = readSinkCheckpointForCommit(
				transaction.metadata,
				settings,
				previous,
				context,
				attempt === 0,
			);
			// Only a retry can find its own batch committed: the earlier attempt
			// committed and only its response was lost. Progress found on a
			// first attempt belongs to someone else, such as an earlier run with
			// the same IDs, and must not be read as this batch.
			if (attempt > 0 && sameSinkCheckpoint(current, next)) {
				committed = current!;
				return;
			}
			if (!sameSinkCheckpoint(current, previous)) {
				throw uncheckpointedProgressError(current, previous, next);
			}
			await transaction.append(
				rows,
				appendOptions(options, settings.branch, context.signal, next),
			);
		}, context.signal),
	);
	return committed;
}

function sameSinkCheckpoint(
	left: IcebergSinkCheckpoint | undefined,
	right: IcebergSinkCheckpoint | undefined,
): boolean {
	return left === undefined || right === undefined
		? left === right
		: left.checkpointId === right.checkpointId &&
				left.recordsCommitted === right.recordsCommitted;
}

function uncheckpointedProgressError(
	current: IcebergSinkCheckpoint | undefined,
	previous: IcebergSinkCheckpoint | undefined,
	next: IcebergSinkCheckpoint,
): Error {
	if (previous) {
		return new Error(
			`Iceberg table checkpoint for job ${next.jobId} and sink ${next.sinkId} ` +
				"changed while this batch was being written",
		);
	}
	return new Error(
		`Iceberg table already has progress for job ${next.jobId} and sink ` +
			`${next.sinkId} at checkpoint ${current?.checkpointId}. A run without ` +
			"graph checkpointing starts from the beginning, so it cannot continue " +
			"that progress: use a new sinkId, or enable checkpointing and restore " +
			"the job's checkpoint",
	);
}

interface CheckpointedSinkSettings<T extends object>
	extends CheckpointedAppendSettings {
	readonly name: string;
	readonly stateKey: string;
	readonly checkpointEveryRecords: number;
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

interface ActiveCheckpointedWrite<T extends object> {
	batch: CheckpointBatchBuffer<T>;
	/** Progress of the last checkpoint committed to the table. */
	checkpoint: IcebergSinkCheckpoint | undefined;
	/**
	 * Progress of the last checkpoint staged. It is ahead of `checkpoint` while
	 * a commit is outstanding, which lasts past the next barrier when a
	 * checkpoint expires and the next one commits its staged rows.
	 */
	staged: IcebergSinkCheckpoint | undefined;
}

function createCheckpointedSink<T extends object>(
	settings: CheckpointedSinkSettings<T>,
): StreamSink<T, IcebergCheckpointedSinkResult> {
	const activeExecutions = new WeakMap<
		SinkContext,
		ActiveCheckpointedWrite<T>
	>();
	return {
		name: settings.name,
		stateKey: settings.stateKey,
		deliveryGuarantee: "exactly-once",
		restoreState: (context) => restoreCheckpointedSinkState(settings, context),
		async prepareCheckpoint(barrier, context) {
			if (!context.checkpointingEnabled) {
				return undefined;
			}
			const active = activeExecutions.get(context);
			if (!active) {
				throw new Error("Iceberg sink checkpoint arrived before sink startup");
			}
			const pendingBatch = active.batch;
			const previous = active.staged;
			active.batch = newCheckpointBatchBuffer(settings);
			try {
				const batch = await pendingBatch.take();
				const next =
					batch.recordCount === 0
						? undefined
						: checkpointAtBarrier(
								settings.jobId,
								settings.sinkId,
								barrier.checkpointId,
								previous,
								batch.recordCount,
							);
				const staged = next
					? await settings.stageBatch(batch, next, context)
					: undefined;
				if (next) active.staged = next;
				return { staged, previous, next };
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
			const previous = restoredSinkCheckpoint(settings, context);
			if (!context.checkpointingEnabled) {
				if (previous) {
					throw new Error(
						"Resuming Iceberg sink progress requires graph checkpointing; " +
							"restore the matching graph checkpoint",
					);
				}
				return writeUncheckpointedBatches(settings, records, context);
			}
			const active: ActiveCheckpointedWrite<T> = {
				batch: newCheckpointBatchBuffer(settings),
				checkpoint: previous,
				staged: previous,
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
				return checkpointedSinkResult(settings, active.checkpoint);
			} finally {
				await active.batch.dispose();
			}
		},
	};
}

function newCheckpointBatchBuffer<T extends object>(
	settings: CheckpointedSinkSettings<T>,
): CheckpointBatchBuffer<T> {
	return new CheckpointBatchBuffer<T>(
		settings.checkpointEveryRecords,
		settings.writerParallelism,
		settings.temporaryDirectory,
	);
}

function restoredSinkCheckpoint<T extends object>(
	settings: CheckpointedSinkSettings<T>,
	context: SinkContext,
): IcebergSinkCheckpoint | undefined {
	const restored = context.restoredState.get(settings.stateKey);
	return restored === undefined
		? undefined
		: validateRestoredCheckpoint(restored, settings.jobId, settings.sinkId);
}

function checkpointedSinkResult(
	settings: Pick<CheckpointedAppendSettings, "jobId" | "sinkId">,
	checkpoint: IcebergSinkCheckpoint | undefined,
): IcebergCheckpointedSinkResult {
	return {
		jobId: settings.jobId,
		sinkId: settings.sinkId,
		checkpointId: checkpoint?.checkpointId,
		recordsCommitted: checkpoint?.recordsCommitted ?? 0n,
	};
}

/**
 * Read the sink progress stored in the table and check that it agrees with
 * the progress in the restored graph checkpoint.
 */
async function restoreCheckpointedSinkState<T extends object>(
	settings: CheckpointedSinkSettings<T>,
	context: SinkContext,
): Promise<IcebergSinkCheckpoint | undefined> {
	const checkpoint = await settings.loadCheckpoint(context.signal, context);
	const restoredCheckpoint = restoredSinkCheckpoint(settings, context);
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
}

/** Commit rows in batches of checkpointEveryRecords as they arrive. */
async function writeUncheckpointedBatches<T extends object>(
	settings: CheckpointedSinkSettings<T>,
	records: AsyncIterable<StreamRecord<T>>,
	context: SinkContext,
): Promise<IcebergCheckpointedSinkResult> {
	const batch: T[] = [];
	let checkpoint: IcebergSinkCheckpoint | undefined;
	const commit = async () => {
		checkpoint = await settings.commitBatch(
			batch,
			checkpoint,
			nextCheckpoint(settings.jobId, settings.sinkId, checkpoint, batch.length),
			context,
		);
	};

	for await (const record of records) {
		context.signal.throwIfAborted();
		batch.push(snapshotCheckpointRow(record.value));
		if (batch.length === settings.checkpointEveryRecords) {
			await commit();
			batch.length = 0;
		}
	}
	if (batch.length > 0) {
		await commit();
	}
	return checkpointedSinkResult(settings, checkpoint);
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

async function* valuesOnly<T extends object>(
	records: AsyncIterable<StreamRecord<T>>,
	signal: AbortSignal,
): AsyncGenerator<T, void, unknown> {
	for await (const { value } of records) {
		signal.throwIfAborted();
		yield value;
	}
}
