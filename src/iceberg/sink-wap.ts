import type { SinkContext } from "../stream/types.js";
import {
	FLINK_CHECKPOINT_SUMMARY,
	IncompleteIcebergSinkCheckpointHistoryError,
	icebergSinkWapId,
	isIcebergSinkWapIdForCheckpoint,
	readIcebergSinkWapEvidence,
	readIcebergSinkCheckpoint,
	readIcebergSinkWapAncestry,
} from "./checkpoint.js";
import type {
	IcebergCheckpointMetadata,
	IcebergSnapshotMetadata,
	IcebergSinkCheckpoint,
} from "./checkpoint.js";
import type { AppendRows } from "./sink-rows.js";
import { hashBatch } from "./sink-rows.js";

/** Run a commit attempt, retrying retryable catalog failures. */
export async function withCommitRetries<R>(
	retries: number,
	signal: AbortSignal,
	attempt: (attempt: number) => Promise<R>,
): Promise<R> {
	for (let index = 0; ; index += 1) {
		signal.throwIfAborted();
		try {
			return await attempt(index);
		} catch (error) {
			if (!isRetryableCommitError(error) || index === retries) {
				throw error;
			}
			await waitToRetry(signal, index);
		}
	}
}

/** Validated sink options that staging and publication read. */
export interface CheckpointedAppendSettings {
	readonly jobId: string;
	readonly sinkId: string;
	readonly branch: string;
	readonly temporaryDirectory: string;
	readonly writerParallelism: number;
	readonly retries: number;
	readonly allowFreshStartWithIncompleteHistory: boolean;
}

export interface StagedIcebergAppend {
	readonly snapshotId: bigint;
	readonly wapId: string;
	readonly batchHash: string;
	readonly rowCount: number;
}

export function previousRecordsCommitted(
	previous: IcebergSinkCheckpoint | undefined,
): bigint {
	return previous === undefined ? 0n : previous.recordsCommitted;
}

export async function stageWapAppend<T extends object>(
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
	// The writers of one batch commit to the same table, and one of them wins
	// each round, so a writer can lose to each of its siblings once. Those
	// rounds come on top of the configured retries.
	const siblings = settings.writerParallelism - 1;
	const retries = settings.retries + siblings;
	let lastError: unknown;
	for (let attempt = 0; attempt <= retries; attempt += 1) {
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
			if (attempt < retries) {
				await waitToRetry(context.signal, Math.max(0, attempt - siblings));
			}
		}
	}
	throw lastError;
}

export async function commitWapAppend(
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
		[staged],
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
						[staged],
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
		readSinkCheckpointForCommit(published, settings, previous, context, false, [
			staged,
		]),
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

export async function commitWapAppendGroup(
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
		staged,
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
						staged,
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
		readSinkCheckpointForCommit(
			published,
			settings,
			previous,
			context,
			false,
			staged,
		),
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

/**
 * Read the sink progress that a commit builds on. Expired ancestry fails the
 * read, with two exceptions: the first commit attempt outside recovery, when
 * the sink has progress or may start fresh; and `staged` writers of a fresh
 * sink's first checkpoint whose staging point is still retained (see
 * `freshStartHistoryCoversStaging`).
 */
export function readSinkCheckpointForCommit(
	metadata: IcebergCheckpointMetadata,
	settings: CheckpointedAppendSettings,
	previous: IcebergSinkCheckpoint | undefined,
	context: SinkContext,
	allowIncompleteHistory: boolean,
	staged?: readonly StagedIcebergAppend[],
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
		if (
			staged &&
			freshStartHistoryCoversStaging(metadata, staged, previous, settings)
		) {
			// No sink progress is retained, and none of this checkpoint's
			// writers was published after its staging point.
			return undefined;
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

export function checkpointAlreadyCommitted(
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
	const readAncestry = (allowIncompleteHistory: boolean) =>
		readIcebergSinkWapAncestry(
			metadata,
			settings.branch,
			settings.jobId,
			settings.sinkId,
			{
				...(previous && { stopAtCheckpointId: previous.checkpointId }),
				allowIncompleteHistory,
			},
		);
	let ancestry: readonly IcebergSnapshotMetadata[];
	try {
		// The writer checks below prove the batch even if its predecessor expired.
		ancestry = readAncestry(
			previous !== undefined ||
				(!context.hasPendingCheckpointCommit &&
					settings.allowFreshStartWithIncompleteHistory),
		);
	} catch (error) {
		if (
			!(error instanceof IncompleteIcebergSinkCheckpointHistoryError) ||
			!freshStartHistoryCoversStaging(metadata, staged, previous, settings)
		) {
			throw error;
		}
		ancestry = readAncestry(true);
	}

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

/**
 * Whether the retained branch history is enough to tell if the first
 * checkpoint of a fresh sink was published. A staged snapshot can only be
 * published on top of the snapshot it was staged on, so while the branch
 * ancestry still reaches the parent of every staged snapshot, expired history
 * beyond it cannot hide a publication. The expired history itself holds no
 * earlier progress for the sink: that is what
 * `allowFreshStartWithIncompleteHistory` asserts. A recovery, or a retry
 * after an unknown outcome, can then replay the commit or recognize it by its
 * WAP IDs without the expired history.
 */
function freshStartHistoryCoversStaging(
	metadata: IcebergCheckpointMetadata,
	staged: readonly StagedIcebergAppend[],
	previous: IcebergSinkCheckpoint | undefined,
	settings: CheckpointedAppendSettings,
): boolean {
	if (previous || !settings.allowFreshStartWithIncompleteHistory) {
		return false;
	}
	const stagingParents = new Set<string>();
	for (const append of staged) {
		const snapshot = metadata.snapshots?.find(
			(candidate) =>
				String(candidate["snapshot-id"]) === String(append.snapshotId),
		);
		const parent =
			snapshot?.summary?.["wap.id"] === append.wapId
				? snapshot["parent-snapshot-id"]
				: undefined;
		if (parent === undefined || parent === null) {
			// The staged snapshot expired, or the branch was empty when it was
			// staged; either way the retained history proves nothing.
			return false;
		}
		stagingParents.add(String(parent));
	}
	const retained = readIcebergSinkWapAncestry(
		metadata,
		settings.branch,
		settings.jobId,
		settings.sinkId,
		{ allowIncompleteHistory: true },
	);
	for (const snapshot of retained) {
		stagingParents.delete(String(snapshot["snapshot-id"]));
	}
	return stagingParents.size === 0;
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
