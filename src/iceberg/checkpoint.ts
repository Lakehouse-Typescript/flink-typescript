/** Snapshot summary keys in which the checkpointed sinks record their progress. */
export const FLINK_CHECKPOINT_SUMMARY = {
	/** The sink's job ID. */
	jobId: "flink.job-id",
	/** The sink's ID. */
	sinkId: "flink.sink-id",
	/** The checkpoint that the snapshot publishes. */
	checkpointId: "flink.max-committed-checkpoint-id",
	/** Rows the sink has published up to and including this snapshot. */
	recordsCommitted: "flink.typescript.records-committed",
	/** SHA-256 hash of a staged batch's rows, in hexadecimal. */
	batchHash: "flink.typescript.batch-sha256",
	/** Version of the progress format; the sinks write `"1"`. */
	version: "flink.typescript.checkpoint-version",
} as const;

const LEGACY_FLINK_WAP_PREFIX = "flink-typescript:v1:";
const FLINK_WAP_V2_PREFIX = "flink-typescript:v2:";
const FLINK_WAP_V3_PREFIX = "flink-typescript:v3:";
const FLINK_WAP_V4_PREFIX = "flink-typescript:v4:";
const FLINK_WAP_MARKER = /^flink-typescript:v\d+:/u;

export interface IcebergSinkWapEvidence {
	readonly batchHash: string;
	readonly rowCount: number;
	readonly formatVersion?: 3 | 4;
}

/** The parts of an Iceberg snapshot that the sink checkpoint functions read. */
export interface IcebergSnapshotMetadata {
	/** The snapshot's ID. */
	readonly "snapshot-id": bigint | number | string;
	/** The parent snapshot; absent or `null` for a snapshot without one. */
	readonly "parent-snapshot-id"?: bigint | number | string | null;
	/** Snapshot summary properties, where the sinks record their progress. */
	readonly summary?: Readonly<Record<string, string>>;
}

/** The parts of Iceberg table metadata that the sink checkpoint functions read. */
export interface IcebergCheckpointMetadata {
	/** Head of the `main` branch; absent, `null`, or -1 when it has none. */
	readonly "current-snapshot-id"?: bigint | number | string | null;
	/** Branch heads by name, read for branches other than `main`. */
	readonly refs?: Readonly<
		Record<string, { readonly "snapshot-id": bigint | number | string }>
	>;
	/** Retained snapshots, through which branch ancestry is followed. */
	readonly snapshots?: readonly IcebergSnapshotMetadata[];
}

/** Progress of a checkpointed Iceberg sink. */
export interface IcebergSinkCheckpoint {
	/** The sink's job ID, from its `jobId` option. */
	readonly jobId: string;
	/** The sink's ID within the job, from its `sinkId` option. */
	readonly sinkId: string;
	/** The last checkpoint the sink published. */
	readonly checkpointId: bigint;
	/** Rows the sink has published up to and including that checkpoint. */
	readonly recordsCommitted: bigint;
}

/** Options for {@link readIcebergSinkCheckpoint}. */
export interface ReadIcebergSinkCheckpointOptions {
	/** Fail when expired ancestry prevents checking all prior sink progress. */
	readonly rejectIncompleteHistory?: boolean;
}

export interface IcebergSinkWapAncestryOptions {
	/** Stop after reaching the previously committed checkpoint, when known. */
	readonly stopAtCheckpointId?: bigint;
	/** Return the retained prefix if older ancestry has expired. */
	readonly allowIncompleteHistory?: boolean;
}

/**
 * Thrown when a branch's retained ancestry ends at an expired snapshot
 * before it shows any progress of a sink, so the sink cannot tell what it
 * published before. Restore the matching job checkpoint, or set
 * `allowFreshStartWithIncompleteHistory` to start a new sink identity.
 */
export class IncompleteIcebergSinkCheckpointHistoryError extends Error {
	/** Create the error for the sink with these job and sink IDs. */
	constructor(jobId: string, sinkId: string) {
		super(
			`Iceberg checkpoint history for job ${jobId} and sink ${sinkId} ` +
				"is incomplete; restore a matching graph checkpoint or mark a new " +
				"sink identity as a fresh start",
		);
		this.name = "IncompleteIcebergSinkCheckpointHistoryError";
	}
}

interface ParsedIcebergWapId extends IcebergSinkCheckpoint {
	readonly branch: string;
	readonly writerId?: string;
	readonly batchHash?: string;
	readonly rowCount?: number;
}

/**
 * Return the key under which a checkpointed sink with these IDs keeps its
 * progress in job checkpoint state. `branch` defaults to `"main"`, which
 * adds nothing to the key.
 */
export function icebergSinkStateKey(
	jobId: string,
	sinkId: string,
	branch = "main",
): string {
	const key = `flink-typescript:${encodeURIComponent(jobId)}:${encodeURIComponent(sinkId)}`;
	return branch === "main" ? key : `${key}:${encodeURIComponent(branch)}`;
}

export function icebergSinkWapId(
	checkpoint: IcebergSinkCheckpoint,
	branch = "main",
	writerId?: string,
	evidence?: IcebergSinkWapEvidence,
): string {
	if (writerId !== undefined && writerId.length === 0) {
		throw new TypeError("Iceberg sink writer ID must be non-empty");
	}
	if (
		evidence !== undefined &&
		(!/^[0-9a-f]{64}$/u.test(evidence.batchHash) ||
			!Number.isSafeInteger(evidence.rowCount) ||
			evidence.rowCount < 1 ||
			(evidence.formatVersion !== undefined &&
				evidence.formatVersion !== 3 &&
				evidence.formatVersion !== 4))
	) {
		throw new TypeError(
			"Iceberg sink WAP evidence requires a SHA-256 hash and positive row count",
		);
	}
	const prefix =
		evidence === undefined
			? FLINK_WAP_V2_PREFIX
			: evidence.formatVersion === 4
				? FLINK_WAP_V4_PREFIX
				: FLINK_WAP_V3_PREFIX;
	return (
		prefix +
		[
			encodeURIComponent(checkpoint.jobId),
			encodeURIComponent(checkpoint.sinkId),
			encodeURIComponent(branch),
			checkpoint.checkpointId.toString(),
			checkpoint.recordsCommitted.toString(),
			...(evidence === undefined
				? []
				: [evidence.batchHash, String(evidence.rowCount)]),
			...(writerId === undefined ? [] : [encodeURIComponent(writerId)]),
		].join(":")
	);
}

export function readIcebergSinkWapEvidence(
	value: string,
): IcebergSinkWapEvidence | undefined {
	const parsed = parseIcebergWapId(value);
	if (parsed?.batchHash === undefined || parsed.rowCount === undefined) {
		return undefined;
	}
	return { batchHash: parsed.batchHash, rowCount: parsed.rowCount };
}

export function isIcebergSinkWapIdForCheckpoint(
	value: string,
	checkpoint: IcebergSinkCheckpoint,
	branch: string,
	hasWriterId: boolean,
): boolean {
	const parsed = parseIcebergWapId(value);
	return (
		parsed !== undefined &&
		parsed.jobId === checkpoint.jobId &&
		parsed.sinkId === checkpoint.sinkId &&
		parsed.branch === branch &&
		parsed.checkpointId === checkpoint.checkpointId &&
		parsed.recordsCommitted === checkpoint.recordsCommitted &&
		(parsed.writerId !== undefined) === hasWriterId
	);
}

/**
 * Return the latest progress of a checkpointed sink on `branch`, or
 * `undefined` when the retained ancestry of the branch head holds none.
 *
 * @throws IncompleteIcebergSinkCheckpointHistoryError if
 * `rejectIncompleteHistory` is set and the ancestry ends at an expired
 * snapshot before any progress of the sink.
 * @throws Error if the metadata is inconsistent, for example a missing
 * branch head snapshot or an ancestry cycle, or the progress is malformed.
 */
export function readIcebergSinkCheckpoint(
	metadata: IcebergCheckpointMetadata,
	branch: string,
	jobId: string,
	sinkId: string,
	options: ReadIcebergSinkCheckpointOptions = {},
): IcebergSinkCheckpoint | undefined {
	const snapshots = new Map<bigint, IcebergSnapshotMetadata>();
	for (const snapshot of metadata.snapshots ?? []) {
		const id = snapshotId(snapshot["snapshot-id"]);
		if (snapshots.has(id)) {
			throw new Error(`Iceberg metadata contains duplicate snapshot ID ${id}`);
		}
		snapshots.set(id, snapshot);
	}

	let current = branchHead(metadata, branch);
	const visited = new Set<bigint>();
	while (current !== undefined) {
		if (visited.has(current)) {
			throw new Error(
				`Iceberg snapshot ancestry contains a cycle at ${current}`,
			);
		}
		visited.add(current);
		const snapshot = snapshots.get(current);
		if (!snapshot) {
			throw new Error(
				`Iceberg checkpoint ancestry is missing snapshot ${current}; ` +
					"keep snapshots used by active jobs",
			);
		}
		const summary = snapshot.summary;
		const wapId = summary?.["published-wap-id"] ?? summary?.["wap.id"];
		const hasFlinkWapId = wapId !== undefined && FLINK_WAP_MARKER.test(wapId);
		const wapCheckpoint = checkpointFromWapId(wapId, jobId, sinkId, branch);
		if (wapCheckpoint) {
			return wapCheckpoint;
		}
		if (
			!hasFlinkWapId &&
			summary?.[FLINK_CHECKPOINT_SUMMARY.jobId] === jobId &&
			summary[FLINK_CHECKPOINT_SUMMARY.sinkId] === sinkId &&
			summary[FLINK_CHECKPOINT_SUMMARY.checkpointId] !== undefined
		) {
			if (summary[FLINK_CHECKPOINT_SUMMARY.version] !== "1") {
				throw new Error(
					`Iceberg sink checkpoint for job ${jobId} and sink ${sinkId} ` +
						"uses a checkpoint format without a TypeScript replay offset",
				);
			}
			const checkpointId = decimalBigInt(
				summary[FLINK_CHECKPOINT_SUMMARY.checkpointId],
				"checkpoint ID",
			);
			const recordsCommitted = decimalBigInt(
				summary[FLINK_CHECKPOINT_SUMMARY.recordsCommitted],
				"committed record count",
			);
			if (checkpointId === 0n || recordsCommitted === 0n) {
				throw new Error("Iceberg sink checkpoint progress must be positive");
			}
			return {
				jobId,
				sinkId,
				checkpointId,
				recordsCommitted,
			};
		}

		const parent = snapshot["parent-snapshot-id"];
		if (parent === undefined || parent === null) {
			return undefined;
		}
		current = snapshotId(parent);
		if (!snapshots.has(current)) {
			if (options.rejectIncompleteHistory) {
				throw new IncompleteIcebergSinkCheckpointHistoryError(jobId, sinkId);
			}
			return undefined;
		}
	}
	return undefined;
}

/** Read the selected branch ancestry needed to verify a checkpoint's WAP set. */
export function readIcebergSinkWapAncestry(
	metadata: IcebergCheckpointMetadata,
	branch: string,
	jobId: string,
	sinkId: string,
	options: IcebergSinkWapAncestryOptions = {},
): readonly IcebergSnapshotMetadata[] {
	const snapshots = new Map<bigint, IcebergSnapshotMetadata>();
	for (const snapshot of metadata.snapshots ?? []) {
		const id = snapshotId(snapshot["snapshot-id"]);
		if (snapshots.has(id)) {
			throw new Error(`Iceberg metadata contains duplicate snapshot ID ${id}`);
		}
		snapshots.set(id, snapshot);
	}

	let current = branchHead(metadata, branch);
	const visited = new Set<bigint>();
	const ancestry: IcebergSnapshotMetadata[] = [];
	while (current !== undefined) {
		if (visited.has(current)) {
			throw new Error(
				`Iceberg snapshot ancestry contains a cycle at ${current}`,
			);
		}
		visited.add(current);
		const snapshot = snapshots.get(current);
		if (!snapshot) {
			throw new Error(
				`Iceberg checkpoint ancestry is missing snapshot ${current}; ` +
					"keep snapshots used by active jobs",
			);
		}
		ancestry.push(snapshot);
		if (
			options.stopAtCheckpointId !== undefined &&
			snapshotContainsCheckpoint(
				snapshot,
				branch,
				jobId,
				sinkId,
				options.stopAtCheckpointId,
			)
		) {
			return ancestry;
		}
		const parent = snapshot["parent-snapshot-id"];
		if (parent === undefined || parent === null) {
			return ancestry;
		}
		current = snapshotId(parent);
		if (!snapshots.has(current)) {
			if (options.allowIncompleteHistory) {
				return ancestry;
			}
			throw new IncompleteIcebergSinkCheckpointHistoryError(jobId, sinkId);
		}
	}
	return ancestry;
}

function snapshotContainsCheckpoint(
	snapshot: IcebergSnapshotMetadata,
	branch: string,
	jobId: string,
	sinkId: string,
	checkpointId: bigint,
): boolean {
	const summary = snapshot.summary;
	if (!summary) {
		return false;
	}
	const markers = [summary["published-wap-id"], summary["wap.id"]];
	for (const marker of markers) {
		if (marker === undefined) {
			continue;
		}
		const parsed = parseIcebergWapId(marker);
		if (
			parsed?.jobId === jobId &&
			parsed.sinkId === sinkId &&
			parsed.branch === branch &&
			parsed.checkpointId === checkpointId
		) {
			return true;
		}
	}
	return (
		summary[FLINK_CHECKPOINT_SUMMARY.jobId] === jobId &&
		summary[FLINK_CHECKPOINT_SUMMARY.sinkId] === sinkId &&
		summary[FLINK_CHECKPOINT_SUMMARY.checkpointId] === checkpointId.toString()
	);
}

function checkpointFromWapId(
	value: string | undefined,
	jobId: string,
	sinkId: string,
	branch: string,
): IcebergSinkCheckpoint | undefined {
	if (value === undefined) {
		return undefined;
	}
	const parsed = parseIcebergWapId(value);
	if (!parsed) {
		return undefined;
	}
	if (
		parsed.jobId !== jobId ||
		parsed.sinkId !== sinkId ||
		parsed.branch !== branch
	) {
		return undefined;
	}
	return {
		jobId,
		sinkId,
		checkpointId: parsed.checkpointId,
		recordsCommitted: parsed.recordsCommitted,
	};
}

function parseIcebergWapId(value: string): ParsedIcebergWapId | undefined {
	const prefix = value.startsWith(FLINK_WAP_V4_PREFIX)
		? FLINK_WAP_V4_PREFIX
		: value.startsWith(FLINK_WAP_V3_PREFIX)
			? FLINK_WAP_V3_PREFIX
			: value.startsWith(FLINK_WAP_V2_PREFIX)
				? FLINK_WAP_V2_PREFIX
				: value.startsWith(LEGACY_FLINK_WAP_PREFIX)
					? LEGACY_FLINK_WAP_PREFIX
					: undefined;
	if (!prefix) {
		return undefined;
	}
	const parts = value.slice(prefix.length).split(":");
	const hasBatchEvidence =
		prefix === FLINK_WAP_V3_PREFIX || prefix === FLINK_WAP_V4_PREFIX;
	if (
		hasBatchEvidence
			? parts.length !== 7 && parts.length !== 8
			: parts.length !== 5 && parts.length !== 6
	) {
		throw new Error("Invalid Flink Iceberg WAP ID");
	}
	let jobId: string;
	let sinkId: string;
	let branch: string;
	let writerId: string | undefined;
	let batchHash: string | undefined;
	let rowCount: number | undefined;
	try {
		jobId = decodeURIComponent(parts[0]!);
		sinkId = decodeURIComponent(parts[1]!);
		branch = decodeURIComponent(parts[2]!);
		if (hasBatchEvidence) {
			batchHash = parts[5];
			const rawRowCount = parts[6];
			if (!batchHash || !/^[0-9a-f]{64}$/u.test(batchHash)) {
				throw new Error("invalid batch hash");
			}
			if (!rawRowCount || !/^[1-9]\d*$/u.test(rawRowCount)) {
				throw new Error("invalid row count");
			}
			rowCount = Number(rawRowCount);
			if (!Number.isSafeInteger(rowCount)) {
				throw new Error("unsafe row count");
			}
		}
		const writerIndex = hasBatchEvidence ? 7 : 5;
		if (
			(hasBatchEvidence && parts.length === 8) ||
			(!hasBatchEvidence && parts.length === 6)
		) {
			writerId = decodeURIComponent(parts[writerIndex] ?? "");
			if (!writerId) {
				throw new Error("empty writer ID");
			}
		}
	} catch (cause) {
		throw new Error("Invalid Flink Iceberg WAP ID", { cause });
	}
	const checkpointId = decimalBigInt(parts[3], "checkpoint ID");
	const recordsCommitted = decimalBigInt(parts[4], "committed record count");
	if (checkpointId === 0n || recordsCommitted === 0n) {
		throw new Error("Iceberg sink checkpoint progress must be positive");
	}
	return {
		jobId,
		sinkId,
		branch,
		checkpointId,
		recordsCommitted,
		...(writerId !== undefined && { writerId }),
		...(batchHash !== undefined && { batchHash }),
		...(rowCount !== undefined && { rowCount }),
	};
}

export function icebergSinkCheckpointSummary(
	checkpoint: IcebergSinkCheckpoint,
	extra: Readonly<Record<string, string>> = {},
): Readonly<Record<string, string>> {
	return {
		...extra,
		[FLINK_CHECKPOINT_SUMMARY.jobId]: checkpoint.jobId,
		[FLINK_CHECKPOINT_SUMMARY.sinkId]: checkpoint.sinkId,
		[FLINK_CHECKPOINT_SUMMARY.checkpointId]: checkpoint.checkpointId.toString(),
		[FLINK_CHECKPOINT_SUMMARY.recordsCommitted]:
			checkpoint.recordsCommitted.toString(),
		[FLINK_CHECKPOINT_SUMMARY.version]: "1",
	};
}

export function isIcebergSinkCheckpoint(
	value: unknown,
): value is IcebergSinkCheckpoint {
	if (!value || typeof value !== "object") {
		return false;
	}
	const checkpoint = value as Partial<IcebergSinkCheckpoint>;
	return (
		typeof checkpoint.jobId === "string" &&
		typeof checkpoint.sinkId === "string" &&
		typeof checkpoint.checkpointId === "bigint" &&
		typeof checkpoint.recordsCommitted === "bigint"
	);
}

function branchHead(
	metadata: IcebergCheckpointMetadata,
	branch: string,
): bigint | undefined {
	const value =
		branch === "main"
			? metadata["current-snapshot-id"]
			: metadata.refs?.[branch]?.["snapshot-id"];
	if (
		value === undefined ||
		value === null ||
		value === -1 ||
		value === -1n ||
		value === "-1"
	) {
		return undefined;
	}
	return snapshotId(value);
}

function snapshotId(value: bigint | number | string): bigint {
	if (typeof value === "number" && !Number.isSafeInteger(value)) {
		throw new Error("Iceberg snapshot ID is not a safe integer");
	}
	try {
		const id = BigInt(value);
		if (id < 0n) {
			throw new Error("negative snapshot ID");
		}
		return id;
	} catch (cause) {
		throw new Error(`Invalid Iceberg snapshot ID ${String(value)}`, { cause });
	}
}

function decimalBigInt(value: string | undefined, label: string): bigint {
	if (!value || !/^(0|[1-9]\d*)$/u.test(value)) {
		throw new Error(`Invalid Iceberg sink ${label}`);
	}
	return BigInt(value);
}
