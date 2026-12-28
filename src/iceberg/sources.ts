import type {
	CheckpointableStreamSource,
	ParallelCheckpointableStreamSource,
	SourceContext,
	StreamInput,
	StreamSourceEvent,
	StreamSource,
} from "../stream/types.js";
import { createHash } from "node:crypto";
import { mergeAsyncIterables, withAbort } from "../stream/async-iterable.js";
import { validateParallelism } from "../stream/local-exchange.js";

/**
 * Options for {@link icebergTableSource}: the table's scan options, plus
 * `taskGroupConcurrency`. The source applies a `limit` scan option itself,
 * across all of its readers.
 */
export type IcebergTableSourceOptions<TScanOptions extends object = object> =
	TScanOptions & {
		/**
		 * Number of cost-planned Iceberg task groups each source reader scans
		 * at once. Defaults to 1. Values above 1 need a table with
		 * `iterateTaskGroups()`.
		 */
		readonly taskGroupConcurrency?: number;
	};

/**
 * Where a continuous Iceberg source starts the first time it runs:
 *
 * - `"latest"` includes the current branch head.
 * - `"latest-exclusive"` starts after the current branch head.
 * - `"earliest"` starts from the oldest snapshot retained on the branch.
 * - `{ snapshotId, inclusive }` starts after the given snapshot, or at it
 *   when `inclusive` is `true`. The snapshot must be an ancestor of the
 *   branch head.
 */
export type IcebergContinuousStartingStrategy =
	| "latest"
	| "latest-exclusive"
	| "earliest"
	| {
			readonly snapshotId: bigint | number | string;
			/** Whether to include the given snapshot. Defaults to `false`. */
			readonly inclusive?: boolean;
	  };

/** Polling and scan options for continuous Iceberg sources. */
export interface IcebergContinuousAppendOptions<
	TScanOptions extends object = object,
> {
	/**
	 * Branch to follow. Defaults to `"main"`. Recovery fails if the
	 * checkpoint was taken on another branch.
	 */
	readonly branch?: string;
	/**
	 * Milliseconds to wait before polling again when no new snapshot has
	 * arrived. Defaults to 1000; must be from 1 to 2147483647.
	 */
	readonly pollIntervalMs?: number;
	/**
	 * Most new snapshots that one scan reads. The source can take a
	 * checkpoint after each scan. Defaults to 10.
	 */
	readonly maxSnapshotsPerPoll?: number;
	/**
	 * Where the first run starts. Defaults to `"latest"`. Recovery resumes
	 * from the checkpoint instead.
	 */
	readonly startingStrategy?: IcebergContinuousStartingStrategy;
	/**
	 * Extra options for each scan, such as a column selection. The
	 * source sets the snapshot range, branch, and signal itself.
	 */
	readonly scanOptions?: TScanOptions;
}

/** Changelog scans must finish each snapshot range before advancing its checkpoint. */
export type IcebergContinuousChangelogOptions<
	TScanOptions extends object = object,
> = IcebergContinuousAppendOptions<
	TScanOptions & {
		readonly limit?: never;
		readonly branch?: never;
		readonly signal?: never;
		readonly fromSnapshotExclusive?: never;
		readonly fromSnapshotInclusive?: never;
		readonly toSnapshot?: never;
	}
>;

interface IcebergSourceSnapshot {
	readonly "snapshot-id": bigint | number | string;
	readonly "parent-snapshot-id"?: bigint | number | string | null;
}

interface IcebergSourceMetadata {
	readonly "current-snapshot-id"?: bigint | number | string | null;
	readonly refs?: Readonly<
		Record<
			string,
			{
				readonly "snapshot-id": bigint | number | string;
				readonly type?: string;
			}
		>
	>;
	readonly snapshots?: readonly IcebergSourceSnapshot[];
}

interface IcebergScanBounds {
	readonly branch?: string;
	readonly fromSnapshotExclusive?: bigint;
	readonly fromSnapshotInclusive?: bigint;
	readonly toSnapshot?: bigint;
	readonly signal?: AbortSignal;
}

interface IcebergReadView<T> {
	readonly metadata: IcebergSourceMetadata;
	scan(options: IcebergScanBounds): AsyncIterable<T>;
}

interface IcebergContinuousSourceState {
	readonly mode?: "changelog";
	readonly version: 1;
	readonly branch: string;
	readonly snapshotId: bigint | null;
	readonly inclusiveFrom: bigint | null;
}

/**
 * Poll an Iceberg table for append snapshots and checkpoint at scan boundaries.
 *
 * Each poll calls `table.refresh({ signal })` with the job's signal, and reads
 * the appends of new snapshots on the branch with `scanAppends()`. A
 * checkpoint can complete once the source has fixed its start position,
 * while it waits for new snapshots, and after each scan; a checkpoint
 * requested during a scan waits for the scan to end. Recovery resumes after
 * the last checkpointed snapshot range. The source runs at parallelism 1
 * and never ends unless the job is cancelled or fails.
 *
 * @throws Error if `branch` is empty or `startingStrategy` is invalid.
 * @throws RangeError if `pollIntervalMs` or `maxSnapshotsPerPoll` is out of
 * range.
 */
export function icebergTableContinuousAppendSource<
	T extends object,
	TScanOptions extends object,
>(
	table: {
		readonly metadata: IcebergSourceMetadata;
		refresh(options?: { readonly signal?: AbortSignal }): Promise<{
			readonly metadata: IcebergSourceMetadata;
			scanAppends(options?: TScanOptions & IcebergScanBounds): AsyncIterable<T>;
		}>;
	},
	options: IcebergContinuousAppendOptions<TScanOptions> = {},
): StreamSource<T> {
	const settings = continuousSettings(options);
	return continuousSource(async (signal) => {
		const fresh = await table.refresh({ signal });
		return {
			metadata: fresh.metadata,
			scan: (bounds) =>
				fresh.scanAppends({
					...options.scanOptions,
					...bounds,
				} as TScanOptions & IcebergScanBounds),
		};
	}, settings);
}

/**
 * Poll a REST catalog table for append snapshots and checkpoint at scan boundaries.
 *
 * Each poll loads the table with all snapshots, then reads the appends of
 * new snapshots on the branch with `catalog.scanAppends()`. Checkpoints and
 * recovery work as in {@link icebergTableContinuousAppendSource}.
 *
 * @throws Error if `branch` is empty or `startingStrategy` is invalid.
 * @throws RangeError if `pollIntervalMs` or `maxSnapshotsPerPoll` is out of
 * range.
 */
export function restIcebergContinuousAppendSource<
	T extends object,
	TIdentifier,
	TScanOptions extends object,
>(
	catalog: {
		loadTable(
			identifier: TIdentifier,
			options?: { readonly snapshots?: "all"; readonly signal?: AbortSignal },
		): Promise<{ readonly metadata: IcebergSourceMetadata }>;
		scanAppends(
			identifier: TIdentifier,
			options?: TScanOptions & IcebergScanBounds,
		): AsyncIterable<T>;
	},
	identifier: TIdentifier,
	options: IcebergContinuousAppendOptions<TScanOptions> = {},
): StreamSource<T> {
	const settings = continuousSettings(options);
	return continuousSource(async (signal) => {
		const fresh = await catalog.loadTable(identifier, {
			snapshots: "all",
			signal,
		});
		return {
			metadata: fresh.metadata,
			scan: (bounds) =>
				catalog.scanAppends(identifier, {
					...options.scanOptions,
					...bounds,
				} as TScanOptions & IcebergScanBounds),
		};
	}, settings);
}

function changelogSettings<T extends object>(
	options: IcebergContinuousChangelogOptions<T>,
) {
	const settings = continuousSettings(options);
	const scanOptions = { ...options.scanOptions };
	for (const key of [
		"limit",
		"branch",
		"signal",
		"fromSnapshotExclusive",
		"fromSnapshotInclusive",
		"toSnapshot",
	] as const) {
		if (scanOptions[key] !== undefined) {
			throw new Error(
				`Continuous Iceberg changelog scans manage ${key} automatically`,
			);
		}
	}
	return { settings, scanOptions };
}

/**
 * Follow inserts, deletes and update images returned by a table's scanChanges().
 * The source checkpoints completed snapshot ranges. An interrupted range is
 * replayed in full when a job restores its last completed checkpoint.
 */
export function icebergTableContinuousChangelogSource<
	T extends object,
	TScanOptions extends object,
>(
	table: {
		refresh(options?: { readonly signal?: AbortSignal }): Promise<{
			readonly metadata: IcebergSourceMetadata;
			scanChanges(options?: TScanOptions & IcebergScanBounds): AsyncIterable<T>;
		}>;
	},
	options: IcebergContinuousChangelogOptions<TScanOptions> = {},
): StreamSource<T> {
	const { settings, scanOptions } = changelogSettings(options);
	return continuousSource(
		async (signal) => {
			const fresh = await table.refresh({ signal });
			return {
				metadata: fresh.metadata,
				scan: (bounds) =>
					fresh.scanChanges({ ...scanOptions, ...bounds } as TScanOptions &
						IcebergScanBounds),
			};
		},
		settings,
		"changelog",
	);
}

/**
 * Follow a REST table's row changes. Each poll loads the branch's full
 * snapshot history and pins the scan to its selected upper snapshot.
 */
export function restIcebergContinuousChangelogSource<
	T extends object,
	TIdentifier,
	TScanOptions extends object,
>(
	catalog: {
		loadTable(
			identifier: TIdentifier,
			options?: { readonly snapshots?: "all"; readonly signal?: AbortSignal },
		): Promise<{ readonly metadata: IcebergSourceMetadata }>;
		scanChanges(
			identifier: TIdentifier,
			options?: TScanOptions & IcebergScanBounds,
		): AsyncIterable<T>;
	},
	identifier: TIdentifier,
	options: IcebergContinuousChangelogOptions<TScanOptions> = {},
): StreamSource<T> {
	const { settings, scanOptions } = changelogSettings(options);
	return continuousSource(
		async (signal) => {
			const fresh = await catalog.loadTable(identifier, {
				snapshots: "all",
				signal,
			});
			return {
				metadata: fresh.metadata,
				scan: (bounds) =>
					catalog.scanChanges(identifier, {
						...scanOptions,
						...bounds,
					} as TScanOptions & IcebergScanBounds),
			};
		},
		settings,
		"changelog",
	);
}

interface ContinuousSettings {
	readonly branch: string;
	readonly pollIntervalMs: number;
	readonly maxSnapshotsPerPoll: number;
	readonly startingStrategy: IcebergContinuousStartingStrategy;
}

function continuousSettings<TScanOptions extends object>(
	options: IcebergContinuousAppendOptions<TScanOptions>,
): ContinuousSettings {
	const branch = options.branch ?? "main";
	if (!branch) {
		throw new Error("Iceberg source branch must be non-empty");
	}
	const pollIntervalMs = options.pollIntervalMs ?? 1_000;
	if (
		!Number.isSafeInteger(pollIntervalMs) ||
		pollIntervalMs < 1 ||
		pollIntervalMs > 2_147_483_647
	) {
		throw new RangeError(
			"Iceberg source pollIntervalMs must be an integer from 1 to 2147483647",
		);
	}
	const maxSnapshotsPerPoll = options.maxSnapshotsPerPoll ?? 10;
	if (!Number.isSafeInteger(maxSnapshotsPerPoll) || maxSnapshotsPerPoll < 1) {
		throw new RangeError(
			"Iceberg source maxSnapshotsPerPoll must be a positive safe integer",
		);
	}
	const startingStrategy = options.startingStrategy ?? "latest";
	if (
		typeof startingStrategy === "string"
			? !["latest", "latest-exclusive", "earliest"].includes(startingStrategy)
			: !startingStrategy ||
				(typeof startingStrategy.snapshotId !== "bigint" &&
					typeof startingStrategy.snapshotId !== "number" &&
					typeof startingStrategy.snapshotId !== "string") ||
				(startingStrategy.inclusive !== undefined &&
					typeof startingStrategy.inclusive !== "boolean")
	) {
		throw new Error("Invalid Iceberg continuous source startingStrategy");
	}
	return {
		branch,
		pollIntervalMs,
		maxSnapshotsPerPoll,
		startingStrategy,
	};
}

function continuousSource<T>(
	loadView: (signal: AbortSignal) => Promise<IcebergReadView<T>>,
	settings: ContinuousSettings,
	mode: "append" | "changelog" = "append",
): StreamSource<T> {
	let state: IcebergContinuousSourceState | undefined;
	return {
		supportsRestore: true,
		async restoreState(restored) {
			if (restored === undefined) {
				state = undefined;
				return;
			}
			if (
				!isContinuousState(restored) ||
				(restored.mode ?? "append") !== mode
			) {
				throw new Error("Invalid restored continuous Iceberg source state");
			}
			if (restored.branch !== settings.branch) {
				throw new Error(
					`Restored Iceberg source branch ${restored.branch} does not match ` +
						settings.branch,
				);
			}
			state = restored;
		},
		snapshotState() {
			if (!state) {
				throw new Error("Continuous Iceberg source has no checkpoint position");
			}
			return state;
		},
		openWithCheckpoints(context) {
			if (!context.checkpointingEnabled) {
				state = undefined;
			}
			return (async function* (): AsyncGenerator<StreamSourceEvent<T>> {
				const initialView = await loadView(context.signal);
				context.signal.throwIfAborted();
				if (!state) {
					state = initialContinuousState(initialView.metadata, settings);
					if (mode === "changelog") state = { ...state, mode };
				}
				snapshotsAfter(initialView.metadata, state, settings.branch);
				yield { kind: "checkpoint" };

				while (true) {
					context.signal.throwIfAborted();
					const view = await loadView(context.signal);
					context.signal.throwIfAborted();
					if (
						settings.startingStrategy === "earliest" &&
						state!.snapshotId === null &&
						state!.inclusiveFrom === null
					) {
						const earliest = earliestRetainedSnapshotId(
							view.metadata,
							settings.branch,
						);
						if (earliest !== undefined) {
							state = { ...state!, inclusiveFrom: earliest };
						}
					}
					const pending = snapshotsAfter(
						view.metadata,
						state!,
						settings.branch,
					);
					if (pending.length === 0) {
						await waitForPoll(context.signal, settings.pollIntervalMs);
						continue;
					}

					const batch = pending.slice(0, settings.maxSnapshotsPerPoll);
					const last = batch.at(-1)!;
					const bounds: IcebergScanBounds = {
						branch: settings.branch,
						toSnapshot: last.id,
						signal: context.signal,
						...(state!.inclusiveFrom !== null
							? { fromSnapshotInclusive: state!.inclusiveFrom }
							: state!.snapshotId !== null
								? { fromSnapshotExclusive: state!.snapshotId }
								: {}),
					};
					for await (const row of view.scan(bounds)) {
						context.signal.throwIfAborted();
						yield { kind: "record", value: row };
					}

					context.signal.throwIfAborted();
					state = {
						...state!,
						snapshotId: last.id,
						inclusiveFrom: null,
					};
					yield { kind: "checkpoint" };
				}
			})();
		},
	};
}

function initialContinuousState(
	metadata: IcebergSourceMetadata,
	settings: ContinuousSettings,
): IcebergContinuousSourceState {
	const strategy = settings.startingStrategy;
	if (strategy === "latest" || strategy === "latest-exclusive") {
		const head = icebergBranchHead(metadata, settings.branch);
		const state: IcebergContinuousSourceState = {
			version: 1,
			branch: settings.branch,
			snapshotId: strategy === "latest-exclusive" ? (head ?? null) : null,
			inclusiveFrom: strategy === "latest" ? (head ?? null) : null,
		};
		return state;
	}
	if (strategy === "earliest") {
		const earliest = earliestRetainedSnapshotId(metadata, settings.branch);
		return {
			version: 1,
			branch: settings.branch,
			snapshotId: null,
			inclusiveFrom: earliest ?? null,
		};
	}

	const snapshotId = parseIcebergSourceSnapshotId(
		strategy.snapshotId,
		"starting snapshot ID",
	);
	const state: IcebergContinuousSourceState = {
		version: 1,
		branch: settings.branch,
		snapshotId: strategy.inclusive ? null : snapshotId,
		inclusiveFrom: strategy.inclusive ? snapshotId : null,
	};
	snapshotsAfter(metadata, state, settings.branch);
	return state;
}

function earliestRetainedSnapshotId(
	metadata: IcebergSourceMetadata,
	branch: string,
): bigint | undefined {
	const head = icebergBranchHead(metadata, branch);
	if (head === undefined) return undefined;
	const snapshots = new Map<bigint, bigint | undefined>();
	for (const snapshot of metadata.snapshots ?? []) {
		const id = parseIcebergSourceSnapshotId(
			snapshot["snapshot-id"],
			"snapshot ID",
		);
		if (snapshots.has(id)) {
			throw new Error(`Iceberg metadata contains duplicate snapshot ID ${id}`);
		}
		const parent = snapshot["parent-snapshot-id"];
		snapshots.set(
			id,
			parent === undefined || parent === null
				? undefined
				: parseIcebergSourceSnapshotId(parent, "parent snapshot ID"),
		);
	}

	const visited = new Set<bigint>();
	let current = head;
	while (true) {
		if (visited.has(current)) {
			throw new Error(
				`Iceberg snapshot ancestry contains a cycle at ${current}`,
			);
		}
		visited.add(current);
		const parent = snapshots.get(current);
		if (parent === undefined && !snapshots.has(current)) {
			throw new Error(
				`Iceberg branch ${branch} references missing snapshot ${current}`,
			);
		}
		if (parent === undefined || !snapshots.has(parent)) return current;
		current = parent;
	}
}

interface IcebergSourceSnapshotWithId {
	readonly id: bigint;
	readonly parentId: bigint | undefined;
}

function snapshotsAfter(
	metadata: IcebergSourceMetadata,
	state: IcebergContinuousSourceState,
	branch: string,
): IcebergSourceSnapshotWithId[] {
	const head = icebergBranchHead(metadata, branch);
	if (head === undefined) {
		if (state.snapshotId !== null || state.inclusiveFrom !== null) {
			throw new Error(`Iceberg branch ${branch} has no snapshot`);
		}
		return [];
	}
	const snapshots = new Map<bigint, IcebergSourceSnapshotWithId>();
	for (const snapshot of metadata.snapshots ?? []) {
		const id = parseIcebergSourceSnapshotId(
			snapshot["snapshot-id"],
			"snapshot ID",
		);
		if (snapshots.has(id)) {
			throw new Error(`Iceberg metadata contains duplicate snapshot ID ${id}`);
		}
		const parentValue = snapshot["parent-snapshot-id"];
		snapshots.set(id, {
			id,
			parentId:
				parentValue === undefined || parentValue === null
					? undefined
					: parseIcebergSourceSnapshotId(parentValue, "parent snapshot ID"),
		});
	}

	const inclusiveFrom = state.inclusiveFrom;
	const exclusiveFrom = state.snapshotId;
	const lower = inclusiveFrom ?? exclusiveFrom;
	const includeLower = inclusiveFrom !== null;
	const path: IcebergSourceSnapshotWithId[] = [];
	const visited = new Set<bigint>();
	let current: bigint | undefined = head;
	let lowerFound = lower === null;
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
				`Iceberg snapshot ancestry is missing snapshot ${current}; ` +
					"keep snapshots used by active jobs",
			);
		}
		if (current === lower) {
			lowerFound = true;
			if (includeLower) {
				path.push(snapshot);
			}
			break;
		}
		path.push(snapshot);
		current = snapshot.parentId;
	}
	if (!lowerFound) {
		throw new Error(
			`Iceberg source snapshot ${lower} is not an ancestor on branch ${branch}`,
		);
	}
	return path.reverse();
}

function icebergBranchHead(
	metadata: IcebergSourceMetadata,
	branch: string,
): bigint | undefined {
	if (branch === "main") {
		const value = metadata["current-snapshot-id"];
		return value === undefined ||
			value === null ||
			value === -1 ||
			value === -1n ||
			value === "-1"
			? undefined
			: parseIcebergSourceSnapshotId(value, "current snapshot ID");
	}
	const ref = metadata.refs?.[branch];
	if (ref?.type !== "branch") {
		throw new Error(`Iceberg branch ${branch} does not exist`);
	}
	return parseIcebergSourceSnapshotId(ref["snapshot-id"], "branch snapshot ID");
}

function parseIcebergSourceSnapshotId(
	value: bigint | number | string,
	label: string,
): bigint {
	if (typeof value === "number" && !Number.isSafeInteger(value)) {
		throw new Error(`Iceberg ${label} is not a safe integer`);
	}
	let id: bigint;
	try {
		id = BigInt(value);
	} catch (cause) {
		throw new Error(`Invalid Iceberg ${label}`, { cause });
	}
	if (id < 0n) {
		throw new Error(`Iceberg ${label} must be non-negative`);
	}
	return id;
}

function isContinuousState(
	value: unknown,
): value is IcebergContinuousSourceState {
	if (!value || typeof value !== "object") {
		return false;
	}
	const state = value as Partial<IcebergContinuousSourceState>;
	return (
		state.version === 1 &&
		(state.mode === undefined || state.mode === "changelog") &&
		typeof state.branch === "string" &&
		(state.snapshotId === null ||
			(typeof state.snapshotId === "bigint" && state.snapshotId >= 0n)) &&
		(state.inclusiveFrom === null ||
			(typeof state.inclusiveFrom === "bigint" && state.inclusiveFrom >= 0n)) &&
		(state.snapshotId === null || state.inclusiveFrom === null)
	);
}

function waitForPoll(signal: AbortSignal, intervalMs: number): Promise<void> {
	signal.throwIfAborted();
	return new Promise((resolve, reject) => {
		const finish = () => {
			signal.removeEventListener("abort", abort);
			resolve();
		};
		const timer = setTimeout(finish, intervalMs);
		const abort = () => {
			clearTimeout(timer);
			signal.removeEventListener("abort", abort);
			reject(signal.reason ?? new Error("Iceberg source polling aborted"));
		};
		signal.addEventListener("abort", abort, { once: true });
		if (signal.aborted) {
			abort();
		}
	});
}

/**
 * Turn a function that returns rows into a bounded source. The source can
 * checkpoint only after it has emitted every row, and recovery from that
 * checkpoint emits nothing; a restart before then reads every row again.
 * It runs at parallelism 1.
 */
export function icebergSource<T>(
	createRows: (
		context: SourceContext,
	) => StreamInput<T> | Promise<StreamInput<T>>,
): StreamSource<T> {
	return boundedCheckpointSource(createRows);
}

/**
 * Turn a function that returns an Iceberg scan into a bounded source.
 * Checkpoints and restarts work as in {@link icebergSource}.
 */
export function icebergScanSource<T>(
	createScan: (context: SourceContext) => AsyncIterable<T>,
): StreamSource<T> {
	return boundedCheckpointSource(createScan);
}

/**
 * Read a bounded scan of an Iceberg table handle, divided among the
 * source's parallel readers by task group.
 *
 * The source plans the table's task groups for one snapshot with
 * `iterateTaskGroups()`, gives each reader every n-th group, and reads them
 * with `scan()`, passing the job's signal. With checkpointing enabled, a
 * reader can checkpoint after each group, or each wave of
 * `taskGroupConcurrency` groups, at any parallelism; recovery skips the
 * groups the checkpoint records as completed and reads the rest again,
 * also at a new parallelism.
 *
 * Opening the source fails when parallelism or `taskGroupConcurrency` is
 * above 1 and the table has no `iterateTaskGroups()`, and when readers on
 * several workers start fresh without the `snapshotId` scan option. Without
 * `iterateTaskGroups()`, the source checkpoints only when the scan ends.
 *
 * @throws RangeError if `taskGroupConcurrency` is not a positive safe integer.
 * @example
 * ```ts
 * const rows = env
 *   .fromSource(icebergTableSource(table, { taskGroupConcurrency: 2 }))
 *   .setParallelism(4);
 * ```
 */
export function icebergTableSource<T extends object, TOptions extends object>(
	table: {
		scan(
			options?: TOptions & { readonly signal?: AbortSignal },
			tasks?: readonly never[],
		): AsyncIterable<T>;
		iterateTaskGroups?(
			options?: TOptions & { readonly signal?: AbortSignal },
		): AsyncIterable<readonly unknown[]>;
	},
	options?: IcebergTableSourceOptions<TOptions>,
): ParallelCheckpointableStreamSource<T> {
	const taskGroupConcurrency = validateTaskGroupConcurrency(
		options?.taskGroupConcurrency ?? 1,
	);
	const scanOptions = { ...options } as TOptions & {
		taskGroupConcurrency?: number;
	};
	delete scanOptions.taskGroupConcurrency;
	const source: IcebergSplitSource<T, TOptions> = {
		table,
		scanOptions,
		taskGroupConcurrency,
	};

	const bounded = boundedCheckpointSource((context) => {
		const settings = {
			...scanOptions,
			signal: context.signal,
		} as TOptions & { readonly signal?: AbortSignal };
		if (taskGroupConcurrency === 1) {
			return table.scan(settings);
		}
		if (!table.iterateTaskGroups) {
			throw new Error(
				"Iceberg taskGroupConcurrency requires a table with iterateTaskGroups()",
			);
		}
		return scanIcebergTaskGroups(
			table as IcebergTaskGroupScanTable<T, TOptions>,
			settings,
			taskGroupConcurrency,
			context.signal,
		);
	});
	return {
		...(table.iterateTaskGroups
			? singleReaderIcebergTableSource(source, bounded)
			: bounded),
		rescaleSubtaskStates: (oldParallelism, newParallelism, states, context) =>
			rescaleIcebergSplitStates(
				source,
				oldParallelism,
				newParallelism,
				states,
				context,
			),
		createSubtaskSources: (parallelism, context, restoredSubtaskStates) =>
			createIcebergSubtaskSources(
				source,
				parallelism,
				context,
				restoredSubtaskStates,
			),
	};
}

/**
 * Run a table scan at parallelism 1 as the single reader of a parallel scan,
 * so that checkpoints complete between task groups instead of only after the
 * scan. Without checkpointing, it runs the ordinary scan of `plainScan`.
 */
function singleReaderIcebergTableSource<
	T extends object,
	TOptions extends object,
>(
	source: IcebergSplitSource<T, TOptions>,
	plainScan: CheckpointableStreamSource<T>,
): CheckpointableStreamSource<T> {
	// The restored reader state; `true` is the finished state that earlier
	// versions saved when this source only checkpointed at the end.
	let restored: unknown;
	let reader: CheckpointableStreamSource<T> | undefined;
	return {
		supportsRestore: true,
		open: plainScan.open!,
		restoreState(state) {
			if (state !== undefined && state !== true) {
				parseIcebergSplitSourceState(state);
			}
			restored = state;
			reader = undefined;
		},
		snapshotState(context, checkpointId) {
			return reader ? reader.snapshotState(context, checkpointId) : restored;
		},
		async openWithCheckpoints(context) {
			if (!context.checkpointingEnabled) {
				return icebergRecordEvents(await plainScan.open!(context));
			}
			if (restored === true) {
				return [];
			}
			// The graph reads this source directly only on a single worker;
			// readers on several workers go through createSubtaskSources.
			const readerContext: SourceContext = { ...context };
			delete (readerContext as { workerRuntime?: unknown }).workerRuntime;
			[reader] = await createIcebergSubtaskSources(source, 1, readerContext, [
				restored,
			]);
			return reader!.openWithCheckpoints!(context);
		},
	};
}

async function* icebergRecordEvents<T>(
	rows: StreamInput<T>,
): AsyncGenerator<StreamSourceEvent<T>> {
	for await (const value of rows) {
		yield { kind: "record", value };
	}
}

type IcebergSplitScanTable<T, TOptions extends object> = Pick<
	IcebergTaskGroupScanTable<T, TOptions>,
	"scan"
> &
	Partial<Pick<IcebergTaskGroupScanTable<T, TOptions>, "iterateTaskGroups">>;

/** A bounded table scan that can be split into task groups across readers. */
interface IcebergSplitSource<T, TOptions extends object> {
	readonly table: IcebergSplitScanTable<T, TOptions>;
	/** Scan options without source-only settings such as taskGroupConcurrency. */
	readonly scanOptions: TOptions;
	readonly taskGroupConcurrency: number;
}

/** Reader states from a checkpoint, merged for redistribution. */
interface CollectedIcebergSplitStates {
	readonly completedGroups: Map<number, string>;
	readonly legacyStates: ReadonlyMap<
		number | undefined,
		LegacyIcebergSplitSourceState
	>;
	readonly snapshotId: bigint | null | undefined;
	readonly rowsEmitted: bigint;
	readonly allFinished: boolean;
}

async function rescaleIcebergSplitStates<
	T extends object,
	TOptions extends object,
>(
	source: IcebergSplitSource<T, TOptions>,
	oldParallelism: number,
	newParallelism: number,
	states: ReadonlyMap<number | undefined, unknown>,
	context: SourceContext,
): Promise<ReadonlyMap<number | undefined, unknown>> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error(
			"Iceberg source rescaling requires state from every saved reader",
		);
	}
	const collected = collectIcebergSplitStates(states, oldParallelism);
	const { completedGroups, legacyStates } = collected;
	let snapshotId = collected.snapshotId;
	if (legacyStates.size > 0) {
		if (legacyStates.size !== states.size) {
			throw new Error(
				"Iceberg split checkpoint mixes incompatible reader state versions",
			);
		}
		if (!source.table.iterateTaskGroups) {
			throw new Error(
				"Rescaling this Iceberg savepoint requires table.iterateTaskGroups()",
			);
		}
		const taskGroups = await planIcebergTaskGroups(
			source.table as IcebergTaskGroupScanTable<T, TOptions>,
			source.scanOptions,
			snapshotId ?? null,
			context.signal,
		);
		const plannedSnapshotId =
			snapshotId ?? icebergTaskGroupSnapshotId(taskGroups);
		for (const [subtaskIndex, state] of legacyStates) {
			addLegacyCompletedGroups(
				completedGroups,
				state,
				subtaskIndex ?? 0,
				oldParallelism,
				taskGroups,
				plannedSnapshotId,
			);
		}
		snapshotId = plannedSnapshotId;
	}

	const targetGroups = completedGroupsByReader(completedGroups, newParallelism);
	const result = new Map<number | undefined, unknown>();
	for (let index = 0; index < newParallelism; index += 1) {
		result.set(index, {
			version: 2,
			snapshotId: snapshotId ?? null,
			completedGroups: targetGroups[index]!,
			rowsEmitted: index === 0 ? collected.rowsEmitted : 0n,
			finished: collected.allFinished,
		} satisfies IcebergSplitSourceState);
	}
	return result;
}

function collectIcebergSplitStates(
	states: ReadonlyMap<number | undefined, unknown>,
	parallelism: number,
): CollectedIcebergSplitStates {
	const completedGroups = new Map<number, string>();
	const legacyStates = new Map<
		number | undefined,
		LegacyIcebergSplitSourceState
	>();
	let snapshotId: bigint | null | undefined;
	let rowsEmitted = 0n;
	let allFinished = states.size > 0;
	for (const [subtaskIndex, value] of states) {
		validateIcebergSourceSubtaskIndex(subtaskIndex, parallelism);
		if (value === true || value === false) {
			if (parallelism !== 1) {
				throw new Error("Invalid single-reader Iceberg source checkpoint");
			}
			allFinished &&= value;
			continue;
		}
		const state = parseIcebergSplitSourceState(value);
		if (snapshotId === undefined) {
			snapshotId = state.snapshotId;
		} else if (snapshotId !== state.snapshotId) {
			throw new Error("Iceberg split checkpoints refer to different snapshots");
		}
		rowsEmitted += state.rowsEmitted;
		allFinished &&= state.finished;
		if (state.version === 1) {
			legacyStates.set(subtaskIndex, state);
		} else {
			addSavedCompletedGroups(
				completedGroups,
				state.completedGroups,
				subtaskIndex ?? 0,
				parallelism,
			);
		}
	}
	return {
		completedGroups,
		legacyStates,
		snapshotId,
		rowsEmitted,
		allFinished,
	};
}

/** Add a saved reader's completed groups, checking they belong to that reader. */
function addSavedCompletedGroups(
	completedGroups: Map<number, string>,
	saved: ReadonlyMap<number, string>,
	reader: number,
	parallelism: number,
): void {
	for (const [index, hash] of saved) {
		if (completedGroups.get(index) !== undefined) {
			throw new Error(
				`Iceberg task group ${index} appears in multiple reader states`,
			);
		}
		if (index % parallelism !== reader) {
			throw new Error(
				`Iceberg task group ${index} is stored under the wrong saved reader`,
			);
		}
		completedGroups.set(index, hash);
	}
}

/** Mark the groups a version 1 reader state had read as completed. */
function addLegacyCompletedGroups(
	completedGroups: Map<number, string>,
	state: LegacyIcebergSplitSourceState,
	reader: number,
	parallelism: number,
	taskGroups: readonly (readonly unknown[])[],
	snapshotId: bigint | null,
): void {
	const assignment = taskGroups
		.map((group, index) => ({ group, index }))
		.filter(({ index }) => index % parallelism === reader);
	validateLegacyIcebergSplitSourcePosition(
		state,
		assignment.map(({ group }) => group),
		snapshotId,
	);
	for (const { group, index } of assignment.slice(0, state.nextGroup)) {
		completedGroups.set(index, icebergTaskGroupHash(group));
	}
}

function completedGroupsByReader(
	completedGroups: ReadonlyMap<number, string>,
	parallelism: number,
): Map<number, string>[] {
	const byReader = Array.from(
		{ length: parallelism },
		() => new Map<number, string>(),
	);
	for (const [index, hash] of completedGroups) {
		byReader[index % parallelism]!.set(index, hash);
	}
	return byReader;
}

async function planIcebergTaskGroups<T, TOptions extends object>(
	table: IcebergTaskGroupScanTable<T, TOptions>,
	scanOptions: TOptions,
	snapshotId: bigint | null,
	signal: AbortSignal,
): Promise<(readonly unknown[])[]> {
	const planningOptions =
		snapshotId === null
			? scanOptions
			: pinIcebergScanSnapshot(table, scanOptions, snapshotId);
	const taskGroups: (readonly unknown[])[] = [];
	for await (const group of table.iterateTaskGroups({
		...planningOptions,
		signal,
	} as TOptions & { readonly signal?: AbortSignal })) {
		signal.throwIfAborted();
		taskGroups.push(group);
	}
	return taskGroups;
}

/** Restored reader states of one source, checked to share one snapshot. */
interface RestoredIcebergSplitStates {
	readonly states: readonly (SavedIcebergSplitSourceState | undefined)[];
	readonly snapshotId: bigint | null;
	/** Rows emitted by all readers before the checkpoint. */
	readonly savedRows: bigint;
}

function readRestoredIcebergSplitStates(
	restoredSubtaskStates: readonly unknown[],
): RestoredIcebergSplitStates {
	const states = restoredSubtaskStates.map((state) =>
		state === undefined ? undefined : parseIcebergSplitSourceState(state),
	);
	const restoredSnapshotIds = new Set(
		states
			.filter(
				(state): state is SavedIcebergSplitSourceState => state !== undefined,
			)
			.map((state) => state.snapshotId?.toString() ?? "none"),
	);
	if (restoredSnapshotIds.size > 1) {
		throw new Error("Iceberg split checkpoints refer to different snapshots");
	}
	return {
		states,
		snapshotId: states.find((state) => state !== undefined)?.snapshotId ?? null,
		savedRows: states.reduce(
			(total, state) => total + (state?.rowsEmitted ?? 0n),
			0n,
		),
	};
}

/** The workers that run this source's readers, and this worker's position. */
function icebergSourceWorkers(context: SourceContext): {
	readonly count: number;
	readonly localIndex: number;
} {
	const workerRuntime = context.workerRuntime;
	const workerIndex = workerRuntime?.workerIndex ?? 0;
	const activeWorkerIndexes = workerRuntime?.schedule
		? [
				...new Set(
					workerRuntime.schedule.tasks
						.filter(
							(task) =>
								task.kind === "operator" && task.id === context.operatorId,
						)
						.map((task) =>
							workerRuntime.schedule!.workerLoads.findIndex(
								({ workerId: scheduledWorkerId }) =>
									scheduledWorkerId === task.workerId,
							),
						),
				),
			].sort((left, right) => left - right)
		: [workerIndex];
	const localIndex = activeWorkerIndexes.indexOf(workerIndex);
	if (localIndex < 0) {
		throw new Error("Iceberg source worker has no assigned reader subtasks");
	}
	return { count: activeWorkerIndexes.length, localIndex };
}

function icebergSharedRowLimit(
	requestedLimit: bigint | undefined,
	savedRows: bigint,
	workers: { readonly count: number; readonly localIndex: number },
): IcebergSharedRowLimit {
	if (requestedLimit !== undefined && savedRows > requestedLimit) {
		throw new Error("Iceberg split checkpoint exceeds the scan row limit");
	}
	// Every worker restores every reader's state, so `savedRows` is the
	// job-wide count. Split the rows still allowed across the workers.
	const rowLimit: IcebergSharedRowLimit = {
		remaining:
			requestedLimit === undefined
				? undefined
				: divideIcebergRowLimit(
						requestedLimit - savedRows,
						workers.count,
						workers.localIndex,
					),
		stopController: new AbortController(),
	};
	if (rowLimit.remaining === 0n) {
		rowLimit.stopController.abort(new Error("Iceberg scan row limit reached"));
	}
	return rowLimit;
}

async function createIcebergSubtaskSources<
	T extends object,
	TOptions extends object,
>(
	source: IcebergSplitSource<T, TOptions>,
	parallelism: number,
	context: SourceContext,
	restoredSubtaskStates: readonly unknown[],
): Promise<CheckpointableStreamSource<T>[]> {
	validateParallelism(parallelism);
	const restored = readRestoredIcebergSplitStates(restoredSubtaskStates);
	const restoredStates = restored.states;
	const requestedLimit = icebergSourceRowLimit(source.scanOptions);
	const workers = icebergSourceWorkers(context);
	const rowLimit = icebergSharedRowLimit(
		requestedLimit,
		restored.savedRows,
		workers,
	);
	const table = source.table as IcebergTaskGroupScanTable<T, TOptions>;
	const idleSource = (state: IcebergSplitSourceState) =>
		createIcebergTaskGroupSubtaskSource(
			table,
			[],
			source.scanOptions,
			source.taskGroupConcurrency,
			rowLimit,
			state,
			[],
		);

	if (
		restoredStates.length > 0 &&
		restoredStates.every((state) => state?.finished === true)
	) {
		return restoredStates.map((state) =>
			idleSource(upgradeIcebergSplitSourceState(state!)),
		);
	}
	if (rowLimit.remaining === 0n) {
		return Array.from({ length: parallelism }, (_, index) =>
			idleSource(
				restoredStates[index]
					? {
							...upgradeIcebergSplitSourceState(restoredStates[index]!),
							finished: true,
						}
					: initialIcebergSplitSourceState(
							restored.snapshotId,
							new Map(),
							0n,
							true,
						),
			),
		);
	}
	if (!source.table.iterateTaskGroups) {
		throw new Error(
			"Iceberg source parallelism requires a table with iterateTaskGroups()",
		);
	}
	if (
		workers.count > 1 &&
		restoredStates.every((state) => state === undefined) &&
		!hasPinnedIcebergSnapshot(source.scanOptions)
	) {
		// Each worker plans on its own table handle. Without an agreed
		// snapshot, task group numbers can differ between workers.
		throw new Error(
			"Iceberg source readers on several workers require the snapshotId " +
				"scan option so every worker plans the same task groups",
		);
	}

	const taskGroups = await planIcebergTaskGroups(
		table,
		source.scanOptions,
		restored.snapshotId,
		context.signal,
	);
	const plannedSnapshotId =
		restored.snapshotId ?? icebergTaskGroupSnapshotId(taskGroups);
	const groupHashes = taskGroups.map(icebergTaskGroupHash);
	const scanSettings =
		plannedSnapshotId === null
			? source.scanOptions
			: pinIcebergScanSnapshot(table, source.scanOptions, plannedSnapshotId);
	const completedGroups = restoredCompletedGroups(
		restoredStates,
		taskGroups,
		groupHashes,
		plannedSnapshotId,
		parallelism,
	);
	const completedBySubtask = completedGroupsByReader(
		completedGroups,
		parallelism,
	);
	const assignments = Array.from(
		{ length: parallelism },
		() => [] as IcebergPlannedTaskGroup[],
	);
	for (const [index, group] of taskGroups.entries()) {
		if (completedGroups.has(index)) {
			continue;
		}
		assignments[index % parallelism]!.push({
			index,
			hash: groupHashes[index]!,
			group,
		});
	}

	return assignments.map((groups, subtaskIndex) =>
		createIcebergTaskGroupSubtaskSource(
			table,
			groups,
			scanSettings,
			source.taskGroupConcurrency,
			rowLimit,
			initialIcebergSplitSourceState(
				plannedSnapshotId,
				completedBySubtask[subtaskIndex]!,
				restoredStates[subtaskIndex]?.rowsEmitted ?? 0n,
				groups.length === 0,
			),
			groupHashes,
		),
	);
}

/** Merge the completed groups of every restored reader, checking positions. */
function restoredCompletedGroups(
	restoredStates: readonly (SavedIcebergSplitSourceState | undefined)[],
	taskGroups: readonly (readonly unknown[])[],
	groupHashes: readonly string[],
	snapshotId: bigint | null,
	parallelism: number,
): Map<number, string> {
	const completedGroups = new Map<number, string>();
	for (const [subtaskIndex, saved] of restoredStates.entries()) {
		if (!saved) {
			continue;
		}
		if (saved.version === 2) {
			validateIcebergSplitSourcePosition(saved, groupHashes, snapshotId);
			addSavedCompletedGroups(
				completedGroups,
				saved.completedGroups,
				subtaskIndex,
				parallelism,
			);
		} else {
			addLegacyCompletedGroups(
				completedGroups,
				saved,
				subtaskIndex,
				parallelism,
				taskGroups,
				snapshotId,
			);
		}
	}
	return completedGroups;
}

interface LegacyIcebergSplitSourceState {
	readonly version: 1;
	readonly snapshotId: bigint | null;
	readonly nextGroup: number;
	readonly prefixHash: string;
	readonly rowsEmitted: bigint;
	readonly finished: boolean;
}

interface IcebergSplitSourceState {
	readonly version: 2;
	readonly snapshotId: bigint | null;
	readonly completedGroups: ReadonlyMap<number, string>;
	readonly rowsEmitted: bigint;
	readonly finished: boolean;
}

type SavedIcebergSplitSourceState =
	| LegacyIcebergSplitSourceState
	| IcebergSplitSourceState;

interface IcebergPlannedTaskGroup {
	readonly index: number;
	readonly hash: string;
	readonly group: readonly unknown[];
}

interface IcebergSharedRowLimit {
	remaining: bigint | undefined;
	readonly stopController: AbortController;
}

function initialIcebergSplitSourceState(
	snapshotId: bigint | null,
	completedGroups: ReadonlyMap<number, string>,
	rowsEmitted = 0n,
	finished = false,
): IcebergSplitSourceState {
	return {
		version: 2,
		snapshotId,
		completedGroups: new Map(completedGroups),
		rowsEmitted,
		finished,
	};
}

function parseIcebergSplitSourceState(
	value: unknown,
): SavedIcebergSplitSourceState {
	if (!isIcebergSplitSourceState(value)) {
		throw new Error("Invalid restored Iceberg split source state");
	}
	return value;
}

function isIcebergSplitSourceState(
	value: unknown,
): value is SavedIcebergSplitSourceState {
	if (!value || typeof value !== "object") {
		return false;
	}
	const state = value as
		| Partial<IcebergSplitSourceState>
		| Partial<LegacyIcebergSplitSourceState>;
	const validCommon =
		(state.snapshotId === null ||
			(typeof state.snapshotId === "bigint" && state.snapshotId >= 0n)) &&
		typeof state.rowsEmitted === "bigint" &&
		state.rowsEmitted >= 0n &&
		typeof state.finished === "boolean";
	if (!validCommon) {
		return false;
	}
	if (state.version === 1) {
		return (
			Number.isSafeInteger(state.nextGroup) &&
			state.nextGroup! >= 0 &&
			typeof state.prefixHash === "string" &&
			/^[0-9a-f]{64}$/u.test(state.prefixHash)
		);
	}
	if (state.version !== 2 || !(state.completedGroups instanceof Map)) {
		return false;
	}
	return [...state.completedGroups].every(
		([index, hash]) =>
			Number.isSafeInteger(index) &&
			index >= 0 &&
			typeof hash === "string" &&
			/^[0-9a-f]{64}$/u.test(hash),
	);
}

function validateIcebergSplitSourcePosition(
	state: IcebergSplitSourceState,
	groupHashes: readonly string[],
	snapshotId: bigint | null,
): void {
	if (state.snapshotId !== snapshotId) {
		throw new Error(
			"Iceberg split checkpoint does not match the planned snapshot",
		);
	}
	for (const [index, hash] of state.completedGroups) {
		if (index >= groupHashes.length || groupHashes[index] !== hash) {
			throw new Error(
				`Iceberg task groups changed before restored group ${index}`,
			);
		}
	}
}

function validateLegacyIcebergSplitSourcePosition(
	state: LegacyIcebergSplitSourceState,
	groups: readonly (readonly unknown[])[],
	snapshotId: bigint | null,
): void {
	if (state.snapshotId !== snapshotId || state.nextGroup > groups.length) {
		throw new Error(
			"Iceberg split checkpoint does not match the planned snapshot",
		);
	}
	if (state.finished) {
		return;
	}
	let expected = initialIcebergTaskGroupHash(snapshotId);
	for (const group of groups.slice(0, state.nextGroup)) {
		expected = advanceIcebergTaskGroupHash(expected, group);
	}
	if (state.prefixHash !== expected) {
		throw new Error(
			"Iceberg task groups changed before the restored source position",
		);
	}
}

function upgradeIcebergSplitSourceState(
	state: SavedIcebergSplitSourceState,
): IcebergSplitSourceState {
	return state.version === 2
		? state
		: initialIcebergSplitSourceState(
				state.snapshotId,
				new Map(),
				state.rowsEmitted,
				state.finished,
			);
}

function validateIcebergSourceSubtaskIndex(
	subtaskIndex: number | undefined,
	parallelism: number,
): void {
	if (
		(parallelism === 1 && subtaskIndex !== undefined && subtaskIndex !== 0) ||
		(parallelism > 1 &&
			(subtaskIndex === undefined ||
				!Number.isSafeInteger(subtaskIndex) ||
				subtaskIndex < 0 ||
				subtaskIndex >= parallelism))
	) {
		throw new Error(
			"Iceberg source checkpoint has an invalid saved subtask index",
		);
	}
}

function initialIcebergTaskGroupHash(snapshotId: bigint | null): string {
	return createHash("sha256")
		.update(`iceberg-task-groups:v1:${snapshotId?.toString() ?? "empty"}`)
		.digest("hex");
}

function advanceIcebergTaskGroupHash(
	previous: string,
	group: readonly unknown[],
): string {
	return createHash("sha256")
		.update(previous)
		.update(icebergTaskGroupHash(group))
		.digest("hex");
}

function icebergTaskGroupHash(group: readonly unknown[]): string {
	const tasks = group.map((task) => {
		if (!task || typeof task !== "object") {
			throw new Error("Iceberg task group contains an invalid task");
		}
		const value = task as {
			readonly file?: { readonly path?: unknown; readonly filePath?: unknown };
			readonly range?: { readonly start?: unknown; readonly length?: unknown };
			readonly deletes?: readonly {
				readonly file?: {
					readonly path?: unknown;
					readonly filePath?: unknown;
				};
			}[];
			readonly specId?: unknown;
		};
		const path = value.file?.path ?? value.file?.filePath;
		if (typeof path !== "string" || path.length === 0) {
			throw new Error("Iceberg scan task does not contain a file path");
		}
		const deletes = (value.deletes ?? [])
			.map((deleteFile) => {
				const deletePath = deleteFile.file?.path ?? deleteFile.file?.filePath;
				return typeof deletePath === "string" ? deletePath : "";
			})
			.sort();
		return JSON.stringify([
			path,
			value.range?.start === undefined ? "" : String(value.range.start),
			value.range?.length === undefined ? "" : String(value.range.length),
			value.specId === undefined ? "" : String(value.specId),
			deletes,
		]);
	});
	return createHash("sha256").update(JSON.stringify(tasks)).digest("hex");
}

function icebergTaskGroupSnapshotId(
	groups: readonly (readonly unknown[])[],
): bigint | null {
	let found: bigint | undefined;
	for (const group of groups) {
		for (const task of group) {
			if (!task || typeof task !== "object") {
				continue;
			}
			const value = task as {
				readonly snapshotId?: unknown;
				readonly scanContext?: { readonly snapshotId?: unknown };
			};
			const raw = value.scanContext?.snapshotId ?? value.snapshotId;
			if (raw === undefined || raw === null) {
				continue;
			}
			let snapshotId: bigint;
			try {
				if (typeof raw === "number" && !Number.isSafeInteger(raw)) {
					throw new Error("unsafe numeric snapshot ID");
				}
				snapshotId = BigInt(raw as bigint | number | string);
			} catch (cause) {
				throw new Error("Invalid Iceberg task snapshot ID", { cause });
			}
			if (snapshotId < 0n) {
				throw new Error("Iceberg task snapshot ID must be nonnegative");
			}
			if (found !== undefined && found !== snapshotId) {
				throw new Error("Iceberg task groups span multiple snapshots");
			}
			found = snapshotId;
		}
	}
	return found ?? null;
}

function hasPinnedIcebergSnapshot(options: object): boolean {
	const snapshotId = (options as { readonly snapshotId?: unknown }).snapshotId;
	return snapshotId !== undefined && snapshotId !== null;
}

/**
 * Whether a scan with these options reads the table's current schema. Iceberg
 * reads a chosen snapshot, time, or tag with the schema of that snapshot, but
 * the table itself and its branches with the current one.
 */
function scansCurrentIcebergSchema(table: object, options: object): boolean {
	const { asOf, ref } = options as {
		readonly asOf?: unknown;
		readonly ref?: unknown;
	};
	if (hasPinnedIcebergSnapshot(options) || asOf != null) return false;
	if (ref == null || ref === "main") return true;
	const { metadata } = table as {
		readonly metadata?: {
			readonly refs?: Readonly<Record<string, { readonly type?: unknown }>>;
		};
	};
	return metadata?.refs?.[String(ref)]?.type === "branch";
}

/**
 * Point a scan at one snapshot, so that planning, reading, and recovery agree
 * on it, without changing the schema that the original options read with.
 */
function pinIcebergScanSnapshot<TOptions extends object>(
	table: object,
	options: TOptions,
	snapshotId: bigint,
): TOptions {
	const pinned = { ...options } as TOptions & {
		asOf?: unknown;
		ref?: unknown;
		snapshotId?: unknown;
		useSnapshotSchema?: unknown;
	};
	if (
		pinned.useSnapshotSchema === undefined &&
		scansCurrentIcebergSchema(table, options)
	) {
		pinned.useSnapshotSchema = false;
	}
	delete pinned.asOf;
	delete pinned.ref;
	pinned.snapshotId = snapshotId;
	return pinned as TOptions;
}

interface IcebergTaskGroupScanTable<T, TOptions extends object> {
	scan(
		options?: TOptions & { readonly signal?: AbortSignal },
		tasks?: readonly never[],
	): AsyncIterable<T>;
	iterateTaskGroups(
		options?: TOptions & { readonly signal?: AbortSignal },
	): AsyncIterable<readonly unknown[]>;
}

function createIcebergTaskGroupSubtaskSource<
	T extends object,
	TOptions extends object,
>(
	table: IcebergTaskGroupScanTable<T, TOptions>,
	groups: readonly IcebergPlannedTaskGroup[],
	options: TOptions,
	concurrency: number,
	rowLimit: IcebergSharedRowLimit,
	initialState: IcebergSplitSourceState,
	allGroupHashes: readonly string[],
): CheckpointableStreamSource<T> {
	let state = initialState;
	return {
		supportsRestore: true,
		restoreState(restored) {
			if (restored === undefined) {
				state = initialState;
				return;
			}
			const next = parseIcebergSplitSourceState(restored);
			if (next.version !== 2) {
				throw new Error(
					"Iceberg split source state requires an upgrade checkpoint",
				);
			}
			if (next.snapshotId !== initialState.snapshotId) {
				throw new Error(
					"Iceberg split checkpoint does not match the planned snapshot",
				);
			}
			if (!next.finished) {
				validateIcebergSplitSourcePosition(
					next,
					allGroupHashes,
					initialState.snapshotId,
				);
			}
			state = next;
		},
		snapshotState() {
			return state;
		},
		openWithCheckpoints(context) {
			return (async function* (): AsyncGenerator<StreamSourceEvent<T>> {
				if (state.finished) {
					return;
				}
				if (rowLimit.remaining === 0n) {
					state = { ...state, finished: true };
					return;
				}

				const taskOptions = withoutIcebergSourceRowLimit(options);
				const signal = AbortSignal.any([
					context.signal,
					rowLimit.stopController.signal,
				]);
				const scanOptions = {
					...taskOptions,
					signal,
				} as TOptions & { readonly signal?: AbortSignal };
				let nextGroup = 0;
				const completedGroups = new Map(state.completedGroups);
				let rowsEmitted = state.rowsEmitted;

				while (nextGroup < groups.length) {
					context.signal.throwIfAborted();
					if (rowLimit.remaining === 0n) {
						state = { ...state, rowsEmitted, finished: true };
						return;
					}
					const waveEnd = Math.min(nextGroup + concurrency, groups.length);
					const wave = groups.slice(nextGroup, waveEnd);
					const reads = wave.map((tasks) =>
						withAbort(
							table.scan(scanOptions, tasks.group as readonly never[]),
							signal,
						),
					);
					let stoppedAtLimit = false;
					try {
						for await (const row of mergeAsyncIterables(reads)) {
							context.signal.throwIfAborted();
							if (rowLimit.remaining !== undefined) {
								if (rowLimit.remaining === 0n) {
									rowLimit.stopController.abort(
										new Error("Iceberg scan row limit reached"),
									);
									stoppedAtLimit = true;
									break;
								}
								rowLimit.remaining -= 1n;
								if (rowLimit.remaining === 0n) {
									rowLimit.stopController.abort(
										new Error("Iceberg scan row limit reached"),
									);
								}
							}
							rowsEmitted += 1n;
							yield { kind: "record", value: row };
						}
					} catch (error) {
						if (context.signal.aborted) {
							context.signal.throwIfAborted();
						}
						if (rowLimit.stopController.signal.aborted) {
							stoppedAtLimit = true;
						} else {
							throw error;
						}
					}

					if (stoppedAtLimit || rowLimit.remaining === 0n) {
						state = { ...state, rowsEmitted, finished: true };
						return;
					}

					for (const taskGroup of wave) {
						completedGroups.set(taskGroup.index, taskGroup.hash);
					}
					nextGroup = waveEnd;
					state = {
						version: 2,
						snapshotId: initialState.snapshotId,
						completedGroups: new Map(completedGroups),
						rowsEmitted,
						finished: nextGroup === groups.length,
					};
					if (!state.finished) {
						yield { kind: "checkpoint" };
					}
				}

				state = {
					version: 2,
					snapshotId: initialState.snapshotId,
					completedGroups: new Map(completedGroups),
					rowsEmitted,
					finished: true,
				};
			})();
		},
	};
}

function withoutIcebergSourceRowLimit<TOptions extends object>(
	options: TOptions,
): TOptions {
	const result = { ...options } as TOptions & { limit?: unknown };
	delete result.limit;
	return result as TOptions;
}

function validateTaskGroupConcurrency(value: number): number {
	if (!Number.isSafeInteger(value) || value < 1) {
		throw new RangeError(
			"Iceberg taskGroupConcurrency must be a positive safe integer",
		);
	}
	return value;
}

function scanIcebergTaskGroups<T extends object, TOptions extends object>(
	table: IcebergTaskGroupScanTable<T, TOptions>,
	options: TOptions & { readonly signal?: AbortSignal },
	concurrency: number,
	signal: AbortSignal,
): AsyncIterable<T> {
	const limit = icebergSourceRowLimit(options);
	if (limit === 0n) {
		return (async function* (): AsyncGenerator<T, void, unknown> {})();
	}

	return (async function* (): AsyncGenerator<T, void, unknown> {
		const groups = table.iterateTaskGroups(options)[Symbol.asyncIterator]();
		let planningFinished = false;
		let emittedRows = 0n;
		try {
			while (!planningFinished) {
				signal.throwIfAborted();
				const wave: (readonly unknown[])[] = [];
				while (wave.length < concurrency) {
					const next = await groups.next();
					signal.throwIfAborted();
					if (next.done) {
						planningFinished = true;
						break;
					}
					wave.push(next.value);
				}
				if (wave.length === 0) {
					return;
				}

				const reads = wave.map((tasks) =>
					table.scan(options, tasks as readonly never[]),
				);
				for await (const row of mergeAsyncIterables(reads)) {
					signal.throwIfAborted();
					if (limit !== undefined && emittedRows >= limit) {
						return;
					}
					emittedRows += 1n;
					yield row;
				}
			}
		} finally {
			if (!planningFinished) {
				try {
					await groups.return?.();
				} catch {
					// Preserve the original scan or cancellation failure.
				}
			}
		}
	})();
}

function icebergSourceRowLimit(options: object): bigint | undefined {
	const limit = (options as { readonly limit?: unknown }).limit;
	if (limit === undefined) {
		return undefined;
	}
	if (typeof limit === "bigint") {
		if (limit < 0n || limit > 9_223_372_036_854_775_807n) {
			throw new RangeError("Iceberg scan limit must be a nonnegative int64");
		}
		return limit;
	}
	if (typeof limit === "number" && Number.isSafeInteger(limit) && limit >= 0) {
		return BigInt(limit);
	}
	throw new RangeError(
		"Iceberg scan limit must be a nonnegative safe integer or bigint",
	);
}

function divideIcebergRowLimit(
	limit: bigint,
	workerCount: number,
	workerIndex: number,
): bigint {
	const count = BigInt(workerCount);
	const base = limit / count;
	const remainder = limit % count;
	return base + (BigInt(workerIndex) < remainder ? 1n : 0n);
}

/**
 * Read a bounded scan of a REST catalog table with `catalog.scan()`, passing
 * `options` and the job's signal. The source can checkpoint only after the
 * scan ends, so a restart before then reads every row again. To checkpoint
 * during the scan, open a table handle and use {@link icebergTableSource}.
 * It runs at parallelism 1.
 */
export function restIcebergSource<T extends object, TIdentifier, TOptions>(
	catalog: {
		scan(
			identifier: TIdentifier,
			options?: TOptions & { readonly signal?: AbortSignal },
		): AsyncIterable<T>;
	},
	identifier: TIdentifier,
	options?: TOptions,
): StreamSource<T> {
	return boundedCheckpointSource((context) =>
		catalog.scan(identifier, {
			...options,
			signal: context.signal,
		} as TOptions & { readonly signal?: AbortSignal }),
	);
}

/**
 * Read the rows appended within a snapshot range of a table handle with
 * `table.scanAppends()`, passing `options`, such as `fromSnapshotExclusive`
 * and `toSnapshot`, and the job's signal. The source can checkpoint only
 * after the scan ends, so a restart before then reads every row again. It
 * runs at parallelism 1.
 */
export function icebergTableAppendSource<
	T extends object,
	TOptions extends object,
>(
	table: {
		scanAppends(
			options?: TOptions & { readonly signal?: AbortSignal },
		): AsyncIterable<T>;
	},
	options?: TOptions,
): StreamSource<T> {
	return boundedCheckpointSource((context) =>
		table.scanAppends({
			...options,
			signal: context.signal,
		} as TOptions & { readonly signal?: AbortSignal }),
	);
}

/**
 * Read the row changes within a snapshot range of a table handle with
 * `table.scanChanges()`, passing `options` and the job's signal.
 * Checkpoints and restarts work as in {@link icebergTableAppendSource}.
 */
export function icebergTableChangelogSource<
	T extends object,
	TOptions extends object,
>(
	table: {
		scanChanges(
			options?: TOptions & { readonly signal?: AbortSignal },
		): AsyncIterable<T>;
	},
	options?: TOptions,
): StreamSource<T> {
	return boundedCheckpointSource((context) =>
		table.scanChanges({
			...options,
			signal: context.signal,
		} as TOptions & { readonly signal?: AbortSignal }),
	);
}

/**
 * Read the rows appended within a snapshot range of a REST catalog table
 * with `catalog.scanAppends()`, passing `options` and the job's signal.
 * Checkpoints and restarts work as in {@link icebergTableAppendSource}.
 */
export function restIcebergAppendSource<
	T extends object,
	TIdentifier,
	TOptions extends object,
>(
	catalog: {
		scanAppends(
			identifier: TIdentifier,
			options?: TOptions & { readonly signal?: AbortSignal },
		): AsyncIterable<T>;
	},
	identifier: TIdentifier,
	options?: TOptions,
): StreamSource<T> {
	return boundedCheckpointSource((context) =>
		catalog.scanAppends(identifier, {
			...options,
			signal: context.signal,
		} as TOptions & { readonly signal?: AbortSignal }),
	);
}

/**
 * Read the row changes within a snapshot range of a REST catalog table
 * with `catalog.scanChanges()`, passing `options` and the job's signal.
 * Checkpoints and restarts work as in {@link icebergTableAppendSource}.
 */
export function restIcebergChangelogSource<
	T extends object,
	TIdentifier,
	TOptions extends object,
>(
	catalog: {
		scanChanges(
			identifier: TIdentifier,
			options?: TOptions & { readonly signal?: AbortSignal },
		): AsyncIterable<T>;
	},
	identifier: TIdentifier,
	options?: TOptions,
): StreamSource<T> {
	return boundedCheckpointSource((context) =>
		catalog.scanChanges(identifier, {
			...options,
			signal: context.signal,
		} as TOptions & { readonly signal?: AbortSignal }),
	);
}

function boundedCheckpointSource<T>(
	open: (context: SourceContext) => StreamInput<T> | Promise<StreamInput<T>>,
): CheckpointableStreamSource<T> {
	let completed = false;
	return {
		checkpointMode: "end",
		open(context) {
			if (!context.checkpointingEnabled) {
				completed = false;
			}
			return completed ? [] : open(context);
		},
		snapshotState() {
			return true;
		},
		restoreState(state) {
			if (state !== undefined && state !== true) {
				throw new Error("Invalid restored bounded Iceberg source state");
			}
			completed = state === true;
		},
	};
}
