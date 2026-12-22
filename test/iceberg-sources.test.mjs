import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { collectSink, StreamExecutionEnvironment } from "../dist/index.js";
import {
	icebergScanSource,
	icebergSource,
	icebergTableAppendSource,
	icebergTableChangelogSource,
	icebergTableContinuousAppendSource,
	icebergTableSource,
	restIcebergAppendSource,
	restIcebergChangelogSource,
	restIcebergContinuousAppendSource,
	restIcebergSource,
} from "../dist/iceberg/index.js";

function sourceContext(overrides = {}) {
	return {
		executionId: "iceberg-source-1",
		jobName: "iceberg-source-test",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: false,
		...overrides,
	};
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

function snapshot(id, parent = null) {
	return { "snapshot-id": BigInt(id), "parent-snapshot-id": parent };
}

function task(path, snapshotId = 9n) {
	return {
		file: { path },
		range: { start: 0, length: 100 },
		specId: 2,
		deletes: [{ file: { path: `${path}.delete` } }],
		scanContext: { snapshotId },
	};
}

function taskGroupHash(group) {
	const encoded = group.map((entry) =>
		JSON.stringify([
			entry.file.path,
			String(entry.range.start),
			String(entry.range.length),
			String(entry.specId),
			entry.deletes.map(({ file }) => file.path).sort(),
		]),
	);
	return createHash("sha256").update(JSON.stringify(encoded)).digest("hex");
}

function taskGroupTable(groups, calls = []) {
	return {
		scan(options, tasks) {
			calls.push({ options, tasks });
			return (async function* () {
				for (const entry of tasks ?? []) yield { file: entry.file.path };
			})();
		},
		async *iterateTaskGroups(options) {
			calls.push({ planned: options });
			yield* groups;
		},
	};
}

test("bounded Iceberg source adapters pass options and checkpoint completion state", async () => {
	const calls = [];
	const context = sourceContext();
	const sources = [
		icebergSource((source) => {
			calls.push(["iterable", source.signal]);
			return [{ id: 1 }];
		}),
		icebergScanSource((source) => {
			calls.push(["scan", source.signal]);
			return (async function* () {
				yield { id: 2 };
			})();
		}),
		icebergTableAppendSource(
			{
				scanAppends(options) {
					calls.push(["appends", options]);
					return [{ id: 3 }];
				},
			},
			{ branch: "archive" },
		),
		icebergTableChangelogSource(
			{
				scanChanges(options) {
					calls.push(["changes", options]);
					return [{ id: 4 }];
				},
			},
			{ mode: "incremental" },
		),
		restIcebergSource(
			{
				scan(identifier, options) {
					calls.push(["rest-scan", identifier, options]);
					return [{ id: 5 }];
				},
			},
			["db", "events"],
			{ snapshotId: 10 },
		),
		restIcebergAppendSource(
			{
				scanAppends(identifier, options) {
					calls.push(["rest-appends", identifier, options]);
					return [{ id: 6 }];
				},
			},
			"db.events",
			{ branch: "feature" },
		),
		restIcebergChangelogSource(
			{
				scanChanges(identifier, options) {
					calls.push(["rest-changes", identifier, options]);
					return [{ id: 7 }];
				},
			},
			"db.events",
			{ since: "token" },
		),
	];
	const values = [];
	for (const source of sources)
		values.push(await collect(source.open(context)));
	assert.deepEqual(
		values.map((rows) => rows[0]?.id),
		[1, 2, 3, 4, 5, 6, 7],
	);
	assert.deepEqual(calls.slice(0, 2), [
		["iterable", context.signal],
		["scan", context.signal],
	]);
	assert.equal(calls[2]?.[1].branch, "archive");
	assert.equal(calls[2]?.[1].signal, context.signal);
	assert.equal(calls[3]?.[1].mode, "incremental");
	assert.deepEqual(calls[4]?.[1], ["db", "events"]);
	assert.deepEqual(calls[4]?.[2], { snapshotId: 10, signal: context.signal });
	assert.deepEqual(calls[5]?.slice(1), [
		"db.events",
		{ branch: "feature", signal: context.signal },
	]);
	assert.equal(calls[6]?.[2].since, "token");

	const bounded = sources[0];
	assert.equal(await bounded.snapshotState(context), true);
	await bounded.restoreState(true, context);
	const checkpointContext = sourceContext({ checkpointingEnabled: true });
	assert.deepEqual(await collect(bounded.open(checkpointContext)), []);
	await bounded.restoreState(undefined, context);
	assert.deepEqual(await collect(bounded.open(checkpointContext)), [{ id: 1 }]);
	assert.throws(
		() => bounded.restoreState(false, context),
		/Invalid restored bounded Iceberg source state/u,
	);
});

test("table scan source forwards options and supports task group concurrency", async () => {
	const calls = [];
	const table = {
		scan(options, tasks) {
			calls.push({ options, tasks });
			return (async function* () {
				yield { id: tasks ? tasks[0]?.file.path : "ordinary" };
			})();
		},
		async *iterateTaskGroups(options) {
			calls.push({ planned: options });
			yield [{ file: { path: "file-a" }, snapshotId: 9n }];
			yield [{ file: { path: "file-b" }, snapshotId: 9n }];
		},
	};
	const sequential = icebergTableSource(table, {
		branch: "archive",
		taskGroupConcurrency: 1,
		limit: 2,
	});
	assert.deepEqual(await collect(sequential.open(sourceContext())), [
		{ id: "ordinary" },
	]);
	assert.deepEqual(calls[0]?.options, {
		branch: "archive",
		limit: 2,
		signal: calls[0]?.options.signal,
	});
	assert.equal(calls[0]?.options.taskGroupConcurrency, undefined);

	calls.length = 0;
	const concurrent = icebergTableSource(table, {
		branch: "archive",
		taskGroupConcurrency: 2,
		limit: 2,
	});
	assert.deepEqual(await collect(concurrent.open(sourceContext())), [
		{ id: "file-a" },
		{ id: "file-b" },
	]);
	assert.deepEqual(
		calls.filter(({ tasks }) => tasks).map(({ tasks }) => tasks[0]?.file.path),
		["file-a", "file-b"],
	);
	assert.equal(calls.find(({ tasks }) => tasks)?.options.limit, 2);

	const noGroups = icebergTableSource(
		{ scan: () => [] },
		{ taskGroupConcurrency: 2 },
	);
	assert.throws(() => noGroups.open(sourceContext()), /iterateTaskGroups/u);
	for (const taskGroupConcurrency of [0, -1, 1.5]) {
		assert.throws(
			() => icebergTableSource(table, { taskGroupConcurrency }),
			RangeError,
		);
	}
});

test("task group scans await planner cleanup after reaching a row limit", async () => {
	let releaseCleanup;
	let cleanupStartedResolve;
	let cleanupFinished = false;
	const cleanupGate = new Promise((resolve) => {
		releaseCleanup = resolve;
	});
	const cleanupStarted = new Promise((resolve) => {
		cleanupStartedResolve = resolve;
	});
	const table = {
		scan() {
			return (async function* () {
				yield { id: 1 };
				yield { id: 2 };
			})();
		},
		iterateTaskGroups() {
			let emitted = 0;
			return {
				[Symbol.asyncIterator]() {
					return this;
				},
				async next() {
					if (emitted === 2) return { value: undefined, done: true };
					emitted += 1;
					return { value: [{ file: `file-${emitted}` }], done: false };
				},
				async return() {
					cleanupStartedResolve();
					await cleanupGate;
					cleanupFinished = true;
					return { value: undefined, done: true };
				},
			};
		},
	};
	const source = icebergTableSource(table, {
		limit: 1,
		taskGroupConcurrency: 2,
	});
	const iterator = source.open(sourceContext())[Symbol.asyncIterator]();

	assert.deepEqual(await iterator.next(), { value: { id: 1 }, done: false });
	const finish = iterator.next();
	await cleanupStarted;
	assert.equal(cleanupFinished, false);
	const completedBeforeCleanup = await Promise.race([
		finish.then(() => true),
		new Promise((resolve) => setTimeout(() => resolve(false), 5)),
	]);
	assert.equal(completedBeforeCleanup, false);
	releaseCleanup();
	assert.deepEqual(await finish, { value: undefined, done: true });
	assert.equal(cleanupFinished, true);
});

test("task group scan failures remain primary when planner cleanup also fails", async () => {
	const scanFailure = new Error("task scan failed");
	let cleanupCalls = 0;
	const table = {
		scan() {
			// biome-ignore lint/correctness/useYield: the scan fails before its first row.
			return (async function* () {
				throw scanFailure;
			})();
		},
		iterateTaskGroups() {
			let emitted = 0;
			return {
				[Symbol.asyncIterator]() {
					return this;
				},
				async next() {
					if (emitted === 2) return { value: undefined, done: true };
					emitted += 1;
					return {
						value: [{ file: { path: `file-${emitted}` } }],
						done: false,
					};
				},
				async return() {
					cleanupCalls += 1;
					throw new Error("planner cleanup failed");
				},
			};
		},
	};
	const source = icebergTableSource(table, { taskGroupConcurrency: 2 });

	await assert.rejects(
		collect(source.open(sourceContext())),
		(error) => error === scanFailure,
	);
	assert.equal(cleanupCalls, 1);
});

test("continuous Iceberg sources scan bounded snapshot batches and checkpoint their position", async () => {
	const scans = [];
	const metadata = {
		"current-snapshot-id": 2n,
		snapshots: [snapshot(1), snapshot(2, 1n)],
	};
	const table = {
		metadata,
		async refresh({ signal }) {
			assert.ok(signal instanceof AbortSignal);
			return {
				metadata,
				async *scanAppends(bounds) {
					scans.push(bounds);
					yield { snapshot: bounds.toSnapshot };
				},
			};
		},
	};
	const source = icebergTableContinuousAppendSource(table, {
		startingStrategy: "earliest",
		maxSnapshotsPerPoll: 1,
		pollIntervalMs: 1,
		scanOptions: { projection: ["id"] },
	});
	const controller = new AbortController();
	const context = sourceContext({
		signal: controller.signal,
		checkpointingEnabled: true,
		checkpointIntervalMs: 1,
	});
	await assert.rejects(
		Promise.resolve().then(() => source.snapshotState(context)),
		/no checkpoint position/u,
	);
	await source.restoreState(undefined, context);
	const iterator = source.openWithCheckpoints(context)[Symbol.asyncIterator]();
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	assert.deepEqual(await iterator.next(), {
		value: { kind: "record", value: { snapshot: 1n } },
		done: false,
	});
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	assert.deepEqual(await iterator.next(), {
		value: { kind: "record", value: { snapshot: 2n } },
		done: false,
	});
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	assert.deepEqual(scans, [
		{
			projection: ["id"],
			branch: "main",
			toSnapshot: 1n,
			fromSnapshotInclusive: 1n,
			signal: controller.signal,
		},
		{
			projection: ["id"],
			branch: "main",
			toSnapshot: 2n,
			fromSnapshotExclusive: 1n,
			signal: controller.signal,
		},
	]);
	assert.deepEqual(source.snapshotState(), {
		version: 1,
		branch: "main",
		snapshotId: 2n,
		inclusiveFrom: null,
	});
	controller.abort(new Error("stop polling"));
	await assert.rejects(iterator.next(), /stop polling/u);
});

test("REST continuous source loads all snapshots and scans the selected branch", async () => {
	const calls = [];
	const metadata = {
		refs: { archive: { "snapshot-id": 2n, type: "branch" } },
		snapshots: [snapshot(1), snapshot(2, 1n)],
	};
	const catalog = {
		async loadTable(identifier, options) {
			calls.push(["load", identifier, options]);
			return { metadata };
		},
		async *scanAppends(identifier, options) {
			calls.push(["scan", identifier, options]);
			yield { snapshotId: options.toSnapshot };
		},
	};
	const source = restIcebergContinuousAppendSource(catalog, "db.events", {
		branch: "archive",
		startingStrategy: "earliest",
		scanOptions: { projection: ["id"] },
	});
	const context = sourceContext({ checkpointingEnabled: true });
	const iterator = source.openWithCheckpoints(context)[Symbol.asyncIterator]();
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	assert.deepEqual(await iterator.next(), {
		value: { kind: "record", value: { snapshotId: 2n } },
		done: false,
	});
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	assert.deepEqual(source.snapshotState(), {
		version: 1,
		branch: "archive",
		snapshotId: 2n,
		inclusiveFrom: null,
	});
	assert.deepEqual(calls[0], [
		"load",
		"db.events",
		{
			snapshots: "all",
			signal: context.signal,
		},
	]);
	assert.deepEqual(calls[2], [
		"scan",
		"db.events",
		{
			projection: ["id"],
			branch: "archive",
			toSnapshot: 2n,
			fromSnapshotInclusive: 1n,
			signal: context.signal,
		},
	]);
	assert.equal(calls.filter(([kind]) => kind === "load").length, 2);
	await iterator.return();
});

test("continuous source waits between empty polls and stops promptly on abort", async () => {
	let refreshes = 0;
	const metadata = {
		"current-snapshot-id": 1n,
		snapshots: [snapshot(1)],
	};
	const table = {
		metadata,
		async refresh() {
			refreshes += 1;
			return { metadata, scanAppends: async function* () {} };
		},
	};
	const source = icebergTableContinuousAppendSource(table, {
		startingStrategy: "latest-exclusive",
		pollIntervalMs: 60_000,
	});
	const controller = new AbortController();
	const iterator = source
		.openWithCheckpoints(
			sourceContext({
				signal: controller.signal,
				checkpointingEnabled: true,
			}),
		)
		[Symbol.asyncIterator]();
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});

	const waiting = iterator.next();
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(refreshes, 2);
	controller.abort(new Error("stop empty poll"));
	await assert.rejects(waiting, /stop empty poll/u);
});

test("continuous source reports a fallback error when cancellation has no reason", async () => {
	let abort;
	const signal = {
		aborted: false,
		reason: undefined,
		throwIfAborted() {},
		addEventListener(_type, listener) {
			abort = listener;
		},
		removeEventListener() {},
	};
	const metadata = {
		"current-snapshot-id": 1n,
		snapshots: [snapshot(1)],
	};
	const table = {
		metadata,
		async refresh() {
			return { metadata, scanAppends: async function* () {} };
		},
	};
	const source = icebergTableContinuousAppendSource(table, {
		startingStrategy: "latest-exclusive",
		pollIntervalMs: 60_000,
	});
	const iterator = source
		.openWithCheckpoints(
			sourceContext({
				signal,
				checkpointingEnabled: true,
			}),
		)
		[Symbol.asyncIterator]();
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});

	const waiting = iterator.next();
	signal.aborted = true;
	abort?.();
	await assert.rejects(waiting, /Iceberg source polling aborted/u);
});

test("continuous sources validate empty heads, restored positions, and state ranges", async () => {
	const metadata = { "current-snapshot-id": -1n, snapshots: [] };
	const table = {
		metadata,
		async refresh() {
			return { metadata, scanAppends: async function* () {} };
		},
	};
	const empty = icebergTableContinuousAppendSource(table, {
		startingStrategy: "earliest",
		pollIntervalMs: 1,
	});
	const controller = new AbortController();
	const iterator = empty
		.openWithCheckpoints(
			sourceContext({
				signal: controller.signal,
				checkpointingEnabled: true,
			}),
		)
		[Symbol.asyncIterator]();
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	assert.deepEqual(empty.snapshotState(), {
		version: 1,
		branch: "main",
		snapshotId: null,
		inclusiveFrom: null,
	});
	const waiting = iterator.next();
	await new Promise((resolve) => setTimeout(resolve, 5));
	controller.abort(new Error("empty table wait stopped"));
	await assert.rejects(waiting, /empty table wait stopped/u);

	const missingPosition = icebergTableContinuousAppendSource(table, {
		startingStrategy: "earliest",
	});
	await missingPosition.restoreState({
		version: 1,
		branch: "main",
		snapshotId: 1n,
		inclusiveFrom: null,
	});
	await assert.rejects(
		missingPosition
			.openWithCheckpoints(sourceContext({ checkpointingEnabled: true }))
			[Symbol.asyncIterator]()
			.next(),
		/branch main has no snapshot/u,
	);

	const invalidRestore = icebergTableContinuousAppendSource(table);
	for (const state of [
		{ version: 1, branch: "main", snapshotId: -1n, inclusiveFrom: null },
		{ version: 1, branch: "main", snapshotId: 1n, inclusiveFrom: 1n },
	]) {
		await assert.rejects(
			invalidRestore.restoreState(state),
			/Invalid restored/u,
		);
	}
	const invalidStartingId = icebergTableContinuousAppendSource(table, {
		startingStrategy: { snapshotId: "not-a-snapshot" },
	});
	await assert.rejects(
		invalidStartingId
			.openWithCheckpoints(sourceContext())
			[Symbol.asyncIterator]()
			.next(),
		/Invalid Iceberg starting snapshot ID/u,
	);
	const unsafeStartingId = icebergTableContinuousAppendSource(table, {
		startingStrategy: { snapshotId: Number.MAX_SAFE_INTEGER + 1 },
	});
	await assert.rejects(
		unsafeStartingId
			.openWithCheckpoints(sourceContext({ checkpointingEnabled: true }))
			[Symbol.asyncIterator]()
			.next(),
		/not a safe integer/u,
	);
});

test("continuous source strategies choose inclusive, exclusive, latest, and earliest starts", async () => {
	const metadata = {
		"current-snapshot-id": 2n,
		snapshots: [snapshot(1), snapshot(2, 1n)],
	};
	const table = {
		metadata,
		async refresh() {
			return { metadata, scanAppends: async function* () {} };
		},
	};
	for (const [strategy, expected] of [
		["latest", { snapshotId: null, inclusiveFrom: 2n }],
		["latest-exclusive", { snapshotId: 2n, inclusiveFrom: null }],
		["earliest", { snapshotId: null, inclusiveFrom: 1n }],
		[
			{ snapshotId: 1n, inclusive: true },
			{ snapshotId: null, inclusiveFrom: 1n },
		],
		[
			{ snapshotId: 1n, inclusive: false },
			{ snapshotId: 1n, inclusiveFrom: null },
		],
	]) {
		const source = icebergTableContinuousAppendSource(table, {
			startingStrategy: strategy,
		});
		const context = sourceContext({ checkpointingEnabled: true });
		const iterator = source
			.openWithCheckpoints(context)
			[Symbol.asyncIterator]();
		assert.deepEqual(await iterator.next(), {
			value: { kind: "checkpoint" },
			done: false,
		});
		assert.deepEqual(source.snapshotState(), {
			version: 1,
			branch: "main",
			...expected,
		});
		await iterator.return();
	}

	const emptyTable = {
		metadata: { "current-snapshot-id": -1n },
		async refresh() {
			return { metadata: this.metadata, scanAppends: async function* () {} };
		},
	};
	for (const strategy of ["latest", "latest-exclusive"]) {
		const source = icebergTableContinuousAppendSource(emptyTable, {
			startingStrategy: strategy,
		});
		const iterator = source
			.openWithCheckpoints(sourceContext({ checkpointingEnabled: true }))
			[Symbol.asyncIterator]();
		assert.deepEqual(await iterator.next(), {
			value: { kind: "checkpoint" },
			done: false,
		});
		assert.deepEqual(source.snapshotState(), {
			version: 1,
			branch: "main",
			snapshotId: null,
			inclusiveFrom: null,
		});
		await iterator.return();
	}
});

test("continuous sources preserve inclusive and exclusive snapshot boundaries", async () => {
	const scans = [];
	const metadata = {
		"current-snapshot-id": 3n,
		snapshots: [{ "snapshot-id": 1n }, snapshot(2, 1n), snapshot(3, 2n)],
	};
	const table = {
		metadata,
		async refresh() {
			return {
				metadata,
				// biome-ignore lint/correctness/useYield: an empty append scan.
				async *scanAppends(bounds) {
					scans.push(bounds);
				},
			};
		},
	};

	for (const [startingStrategy, expectedBounds] of [
		[
			{ snapshotId: 1n, inclusive: true },
			{ fromSnapshotInclusive: 1n, toSnapshot: 3n },
		],
		[
			{ snapshotId: 1n, inclusive: false },
			{ fromSnapshotExclusive: 1n, toSnapshot: 3n },
		],
	]) {
		scans.length = 0;
		const source = icebergTableContinuousAppendSource(table, {
			startingStrategy,
		});
		const iterator = source
			.openWithCheckpoints(sourceContext({ checkpointingEnabled: true }))
			[Symbol.asyncIterator]();

		assert.deepEqual(await iterator.next(), {
			value: { kind: "checkpoint" },
			done: false,
		});
		assert.deepEqual(await iterator.next(), {
			value: { kind: "checkpoint" },
			done: false,
		});
		assert.equal(scans.length, 1);
		assert.deepEqual(
			Object.fromEntries(
				Object.entries(scans[0]).filter(
					([key]) => key !== "signal" && key !== "branch",
				),
			),
			expectedBounds,
		);
		await iterator.return();
	}
});

test("continuous sources validate settings, checkpoint positions, and snapshot ancestry", async () => {
	const tableFor = (metadata) => ({
		metadata,
		async refresh() {
			return { metadata, scanAppends: async function* () {} };
		},
	});
	const metadata = {
		"current-snapshot-id": 2n,
		snapshots: [snapshot(1), snapshot(2, 1n)],
	};
	const table = tableFor(metadata);
	for (const options of [
		{ branch: "" },
		{ pollIntervalMs: 0 },
		{ pollIntervalMs: 2_147_483_648 },
		{ pollIntervalMs: 1.5 },
		{ maxSnapshotsPerPoll: 0 },
		{ startingStrategy: "unknown" },
		{ startingStrategy: { snapshotId: true } },
		{ startingStrategy: { snapshotId: 1n, inclusive: "yes" } },
	]) {
		assert.throws(
			() => icebergTableContinuousAppendSource(table, options),
			/Iceberg (continuous )?source/u,
		);
	}

	const source = icebergTableContinuousAppendSource(table, {
		branch: "archive",
	});
	assert.throws(() => source.snapshotState(), /no checkpoint position/u);
	await assert.rejects(source.restoreState(null), /Invalid restored/u);
	await assert.rejects(
		source.restoreState({ version: 1 }),
		/Invalid restored/u,
	);
	await assert.rejects(
		source.restoreState({
			version: 1,
			branch: "main",
			snapshotId: 1n,
			inclusiveFrom: null,
		}),
		/does not match/u,
	);

	const invalidStart = icebergTableContinuousAppendSource(table, {
		startingStrategy: { snapshotId: -1n },
	});
	await assert.rejects(
		invalidStart
			.openWithCheckpoints(sourceContext({ checkpointingEnabled: true }))
			[Symbol.asyncIterator]()
			.next(),
		/must be non-negative/u,
	);

	const branchMissing = icebergTableContinuousAppendSource(table, {
		branch: "tag-ref",
	});
	await assert.rejects(
		branchMissing
			.openWithCheckpoints(sourceContext())
			[Symbol.asyncIterator]()
			.next(),
		/branch tag-ref does not exist/u,
	);

	const ancestryCases = [
		[{ "current-snapshot-id": 3n }, "earliest", /missing snapshot 3/u],
		[
			{
				"current-snapshot-id": 1n,
				snapshots: [snapshot(1, 2n), snapshot(2, 1n)],
			},
			"earliest",
			/cycle/u,
		],
		[
			{
				"current-snapshot-id": 2n,
				snapshots: [snapshot(1), snapshot(2)],
			},
			{ snapshotId: 1n, inclusive: false },
			/not an ancestor/u,
		],
		[
			{
				"current-snapshot-id": 2n,
				snapshots: [snapshot(2), snapshot(2)],
			},
			"earliest",
			/duplicate snapshot ID/u,
		],
	];
	for (const [badMetadata, startingStrategy, error] of ancestryCases) {
		const badSource = icebergTableContinuousAppendSource(
			tableFor(badMetadata),
			{ startingStrategy },
		);
		await assert.rejects(
			badSource
				.openWithCheckpoints(sourceContext())
				[Symbol.asyncIterator]()
				.next(),
			error,
		);
	}
	const retainedSnapshotSource = icebergTableContinuousAppendSource(
		tableFor({
			"current-snapshot-id": 3n,
			snapshots: [snapshot(3, 2n)],
		}),
		{ startingStrategy: "earliest" },
	);
	const retainedSnapshotIterator = retainedSnapshotSource
		.openWithCheckpoints(sourceContext())
		[Symbol.asyncIterator]();
	assert.deepEqual(await retainedSnapshotIterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	assert.deepEqual(retainedSnapshotSource.snapshotState(), {
		version: 1,
		branch: "main",
		snapshotId: null,
		inclusiveFrom: 3n,
	});
	await retainedSnapshotIterator.return();
});

test("parallel task scans enforce row limits across readers and preserve snapshot identity", async () => {
	const groups = [
		[task("file-a")],
		[task("file-b")],
		[task("file-c")],
		[task("file-d")],
	];
	const calls = [];
	const table = {
		scan(options, tasks) {
			calls.push({ options, tasks });
			const file = tasks[0].file.path;
			return (async function* () {
				yield { file, row: 1 };
				yield { file, row: 2 };
			})();
		},
		async *iterateTaskGroups(options) {
			calls.push({ planned: options });
			yield* groups;
		},
	};
	const source = icebergTableSource(table, {
		asOf: 5n,
		ref: "archive",
		limit: 2,
		taskGroupConcurrency: 2,
	});
	const context = sourceContext();
	const readers = await source.createSubtaskSources(2, context, [
		undefined,
		undefined,
	]);
	const output = await Promise.all(
		readers.map((reader) => collect(reader.openWithCheckpoints(context))),
	);
	const rows = output
		.flat()
		.filter(({ kind }) => kind === "record")
		.map(({ value }) => value);
	assert.equal(rows.length, 2);
	assert.equal(
		readers.every((reader) => reader.snapshotState().finished),
		true,
	);

	const bigintLimited = icebergTableSource(table, {
		limit: 2n,
		taskGroupConcurrency: 2,
	});
	const bigintReaders = await bigintLimited.createSubtaskSources(2, context, [
		undefined,
		undefined,
	]);
	const bigintRows = (
		await Promise.all(
			bigintReaders.map((reader) =>
				collect(reader.openWithCheckpoints(context)),
			),
		)
	)
		.flat()
		.filter(({ kind }) => kind === "record");
	assert.equal(bigintRows.length, 2);
	assert.ok(
		calls
			.filter(({ tasks }) => tasks)
			.every(({ options: scanOptions }) => {
				assert.equal(scanOptions.limit, undefined);
				assert.equal(scanOptions.snapshotId, 9n);
				assert.equal(scanOptions.asOf, undefined);
				assert.equal(scanOptions.ref, undefined);
				return true;
			}),
	);

	for (const limit of [
		-1,
		1.5,
		Number.MAX_SAFE_INTEGER + 1,
		-1n,
		9_223_372_036_854_775_808n,
	]) {
		const invalid = icebergTableSource(table, {
			limit,
			taskGroupConcurrency: 2,
		});
		assert.throws(() => invalid.open(context), /scan limit/u);
	}
});

test("parallel table scans plan task groups, emit checkpoints, and restore completed groups", async () => {
	const groups = [[task("file-a")], [task("file-b")], [task("file-c")]];
	const calls = [];
	const table = taskGroupTable(groups, calls);
	const source = icebergTableSource(table, {
		taskGroupConcurrency: 1,
		asOf: 9n,
		ref: "archive",
	});
	const context = sourceContext({ checkpointingEnabled: true });
	const subtasks = await source.createSubtaskSources(2, context, [
		undefined,
		undefined,
	]);
	assert.equal(subtasks.length, 2);
	const first = subtasks[0];
	const iterator = first.openWithCheckpoints(context)[Symbol.asyncIterator]();
	assert.deepEqual(await iterator.next(), {
		value: { kind: "record", value: { file: "file-a" } },
		done: false,
	});
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	const saved = first.snapshotState();
	assert.equal(saved.snapshotId, 9n);
	assert.deepEqual([...saved.completedGroups.keys()], [0]);
	assert.equal(calls.find(({ options }) => options)?.options.snapshotId, 9n);
	assert.equal(calls.find(({ options }) => options)?.options.asOf, undefined);
	assert.equal(calls.find(({ options }) => options)?.options.ref, undefined);
	await iterator.return();

	const resumed = await source.createSubtaskSources(2, context, [
		saved,
		undefined,
	]);
	assert.deepEqual(await collect(resumed[0].openWithCheckpoints(context)), [
		{ kind: "record", value: { file: "file-c" } },
	]);
	const allRows = [];
	const freshSubtasks = await source.createSubtaskSources(2, context, [
		undefined,
		undefined,
	]);
	for (const subtaskSource of freshSubtasks) {
		allRows.push(
			...(await collect(subtaskSource.openWithCheckpoints(context))),
		);
	}
	assert.deepEqual(
		allRows
			.filter(({ kind }) => kind === "record")
			.map(({ value }) => value.file)
			.sort(),
		["file-a", "file-b", "file-c"],
	);
});

test("parallel table scans restore legacy prefixes and reject invalid planned tasks", async () => {
	const groups = [[task("file-a")], [task("file-b")], [task("file-c")]];
	const table = taskGroupTable(groups);
	const source = icebergTableSource(table);
	const context = sourceContext();
	const initial = createHash("sha256")
		.update("iceberg-task-groups:v1:9")
		.digest("hex");
	const firstPrefix = createHash("sha256")
		.update(initial)
		.update(taskGroupHash(groups[0]))
		.digest("hex");
	const restored = await source.createSubtaskSources(2, context, [
		{
			version: 1,
			snapshotId: 9n,
			nextGroup: 1,
			prefixHash: firstPrefix,
			rowsEmitted: 1n,
			finished: false,
		},
		{
			version: 1,
			snapshotId: 9n,
			nextGroup: 0,
			prefixHash: initial,
			rowsEmitted: 2n,
			finished: false,
		},
	]);
	const rows0 = await collect(restored[0].openWithCheckpoints(context));
	const rows1 = await collect(restored[1].openWithCheckpoints(context));
	assert.deepEqual(
		rows0
			.filter(({ kind }) => kind === "record")
			.map(({ value }) => value.file),
		["file-c"],
	);
	assert.deepEqual(
		rows1
			.filter(({ kind }) => kind === "record")
			.map(({ value }) => value.file),
		["file-b"],
	);

	const wrongPrefix = icebergTableSource(taskGroupTable(groups));
	await assert.rejects(
		wrongPrefix.createSubtaskSources(2, context, [
			{
				version: 1,
				snapshotId: 9n,
				nextGroup: 1,
				prefixHash: initial,
				rowsEmitted: 0n,
				finished: false,
			},
			undefined,
		]),
		/task groups changed before the restored source position/u,
	);

	const wrongSnapshot = icebergTableSource(taskGroupTable(groups));
	await assert.rejects(
		wrongSnapshot.createSubtaskSources(2, context, [
			{
				version: 2,
				snapshotId: null,
				completedGroups: new Map(),
				rowsEmitted: 0n,
				finished: false,
			},
			undefined,
		]),
		/planned snapshot/u,
	);

	const outOfRangeLegacy = icebergTableSource(taskGroupTable(groups));
	await assert.rejects(
		outOfRangeLegacy.createSubtaskSources(2, context, [
			{
				version: 1,
				snapshotId: 9n,
				nextGroup: 3,
				prefixHash: initial,
				rowsEmitted: 0n,
				finished: false,
			},
			undefined,
		]),
		/does not match the planned snapshot/u,
	);

	const finishedLegacy = await source.createSubtaskSources(2, context, [
		{
			version: 1,
			snapshotId: 9n,
			nextGroup: 0,
			prefixHash: initial,
			rowsEmitted: 0n,
			finished: true,
		},
		{
			version: 1,
			snapshotId: 9n,
			nextGroup: 0,
			prefixHash: initial,
			rowsEmitted: 0n,
			finished: false,
		},
	]);
	assert.equal(finishedLegacy.length, 2);

	for (const [badGroup, expected] of [
		[[null], /contains an invalid task/u],
		[[{ file: {}, snapshotId: 9n }], /does not contain a file path/u],
		[[{ file: { path: "bad" }, snapshotId: -1n }], /must be nonnegative/u],
		[
			[{ file: { path: "bad" }, snapshotId: Number.NaN }],
			/Invalid Iceberg task snapshot ID/u,
		],
		[
			[{ file: { path: "bad" }, snapshotId: Number.MAX_SAFE_INTEGER + 1 }],
			/Invalid Iceberg task snapshot ID/u,
		],
		[
			[
				{ file: { path: "a" }, snapshotId: 9n },
				{ file: { path: "b" }, snapshotId: 10n },
			],
			/span multiple snapshots/u,
		],
	]) {
		const invalid = icebergTableSource(taskGroupTable([badGroup]));
		await assert.rejects(
			invalid.createSubtaskSources(1, context, [undefined]),
			expected,
		);
	}
});

test("parallel source task identity accepts optional file and delete metadata", async () => {
	const groups = [
		[
			{
				file: { filePath: "data-a.parquet" },
				deletes: [{ file: { filePath: "delete-a.parquet" } }, { file: {} }],
			},
			{
				file: { path: "data-b.parquet" },
				range: { start: 10 },
			},
		],
	];
	const table = {
		scan(_options, plannedTasks) {
			return (async function* () {
				yield* plannedTasks.map(({ file }) => ({
					path: file.path ?? file.filePath,
				}));
			})();
		},
		async *iterateTaskGroups() {
			yield* groups;
		},
	};
	const source = icebergTableSource(table, { taskGroupConcurrency: 1 });
	const context = sourceContext({ checkpointingEnabled: true });
	const [reader] = await source.createSubtaskSources(1, context, [undefined]);
	const rows = (await collect(reader.openWithCheckpoints(context)))
		.filter(({ kind }) => kind === "record")
		.map(({ value }) => value);

	assert.deepEqual(rows, [
		{ path: "data-a.parquet" },
		{ path: "data-b.parquet" },
	]);
	assert.equal(reader.snapshotState().snapshotId, null);
	assert.equal(reader.snapshotState().finished, true);
});

test("parallel task readers validate restored snapshots and completed groups", async () => {
	const groups = [[task("file-a")], [task("file-b")]];
	const source = icebergTableSource(taskGroupTable(groups), {
		taskGroupConcurrency: 2,
	});
	const context = sourceContext();
	const [reader] = await source.createSubtaskSources(1, context, [undefined]);
	assert.ok(reader);

	const initial = reader.snapshotState();
	reader.restoreState(undefined);
	assert.deepEqual(reader.snapshotState(), initial);
	reader.restoreState({ ...initial, finished: false });
	assert.deepEqual(reader.snapshotState(), { ...initial, finished: false });
	assert.throws(
		() =>
			reader.restoreState({
				version: 1,
				snapshotId: 9n,
				nextGroup: 0,
				prefixHash: createHash("sha256").update("legacy").digest("hex"),
				rowsEmitted: 0n,
				finished: false,
			}),
		/requires an upgrade checkpoint/u,
	);
	assert.throws(
		() => reader.restoreState({ ...initial, snapshotId: 10n }),
		/planned snapshot/u,
	);
	assert.throws(
		() =>
			reader.restoreState({
				version: 3,
				snapshotId: 9n,
				completedGroups: new Map(),
				rowsEmitted: 0n,
				finished: false,
			}),
		/Invalid restored Iceberg split source state/u,
	);
	assert.throws(
		() =>
			reader.restoreState({
				...initial,
				completedGroups: new Map([[0, "0".repeat(64)]]),
			}),
		/task groups changed/u,
	);
});

test("parallel task restore rejects conflicting snapshots and row limits", async () => {
	const source = icebergTableSource(taskGroupTable([[task("file-a")]]), {
		limit: 3,
	});
	const saved = {
		version: 2,
		snapshotId: 9n,
		completedGroups: new Map(),
		rowsEmitted: 1n,
		finished: false,
	};

	await assert.rejects(
		source.createSubtaskSources(2, sourceContext(), [
			saved,
			{ ...saved, snapshotId: 10n },
		]),
		/different snapshots/u,
	);
	await assert.rejects(
		source.createSubtaskSources(1, sourceContext(), [
			{ ...saved, rowsEmitted: 4n },
		]),
		/exceeds the scan row limit/u,
	);
});

test("parallel task readers stop scans when the execution signal aborts", async () => {
	const controller = new AbortController();
	const reason = new Error("stop parallel scan");
	const table = {
		scan(options) {
			return (async function* () {
				await new Promise((_resolve, reject) => {
					options.signal.addEventListener(
						"abort",
						() => {
							reject(options.signal.reason);
						},
						{ once: true },
					);
				});
				yield { unreachable: true };
			})();
		},
		async *iterateTaskGroups() {
			yield [task("file-a")];
			yield [task("file-b")];
		},
	};
	const source = icebergTableSource(table, { taskGroupConcurrency: 2 });
	const context = sourceContext({
		signal: controller.signal,
		checkpointingEnabled: true,
	});
	const [reader] = await source.createSubtaskSources(1, context, [undefined]);
	assert.ok(reader);
	const pending = reader
		.openWithCheckpoints(context)
		[Symbol.asyncIterator]()
		.next();
	controller.abort(reason);

	await assert.rejects(pending, (error) => error === reason);
});

test("parallel table scan restores finished and row-limited readers without replanning", async () => {
	const calls = [];
	const table = taskGroupTable([[task("file-a")], [task("file-b")]], calls);
	const source = icebergTableSource(table, {
		limit: 0,
		taskGroupConcurrency: 2,
	});
	const finishedState = {
		version: 2,
		snapshotId: 9n,
		completedGroups: new Map(),
		rowsEmitted: 0n,
		finished: true,
	};
	const subtasks = await source.createSubtaskSources(2, sourceContext(), [
		finishedState,
		finishedState,
	]);
	assert.equal(calls.length, 0);
	assert.deepEqual(
		await collect(subtasks[0].openWithCheckpoints(sourceContext())),
		[],
	);
	assert.deepEqual(
		await collect(subtasks[1].openWithCheckpoints(sourceContext())),
		[],
	);

	const noRows = await source.createSubtaskSources(2, sourceContext(), [
		undefined,
		undefined,
	]);
	assert.equal(calls.length, 0);
	assert.equal(noRows[0].snapshotState().finished, true);

	const partiallyReadToLimit = {
		version: 2,
		snapshotId: 9n,
		completedGroups: new Map(),
		rowsEmitted: 1n,
		finished: false,
	};
	const restoredAtLimit = await icebergTableSource(table, {
		limit: 1,
		taskGroupConcurrency: 2,
	}).createSubtaskSources(2, sourceContext(), [
		partiallyReadToLimit,
		undefined,
	]);
	assert.equal(calls.length, 0);
	assert.deepEqual(
		restoredAtLimit.map((reader) => reader.snapshotState()),
		[
			{ ...partiallyReadToLimit, finished: true },
			{
				version: 2,
				snapshotId: 9n,
				completedGroups: new Map(),
				rowsEmitted: 0n,
				finished: true,
			},
		],
	);
	assert.deepEqual(
		await collect(restoredAtLimit[0].openWithCheckpoints(sourceContext())),
		[],
	);
	assert.deepEqual(
		await collect(restoredAtLimit[1].openWithCheckpoints(sourceContext())),
		[],
	);

	const invalid = icebergTableSource(taskGroupTable([[task("file-a")]]));
	for (const restoredState of [null, { version: 3 }]) {
		await assert.rejects(
			invalid.createSubtaskSources(1, sourceContext(), [restoredState]),
			/Invalid restored Iceberg split source state/u,
		);
	}
	await assert.rejects(
		invalid.createSubtaskSources(0, sourceContext(), []),
		/Operator parallelism must be an integer/u,
	);
});

test("parallel table scans enforce task group identity and reader ownership", async () => {
	const groups = [[task("file-a")], [task("file-b")]];
	const source = icebergTableSource(taskGroupTable(groups));
	const context = sourceContext();
	const hashes = groups.map(taskGroupHash);
	const valid0 = {
		version: 2,
		snapshotId: 9n,
		completedGroups: new Map([[0, hashes[0]]]),
		rowsEmitted: 1n,
		finished: false,
	};
	const valid1 = {
		version: 2,
		snapshotId: 9n,
		completedGroups: new Map([[1, hashes[1]]]),
		rowsEmitted: 2n,
		finished: false,
	};
	const rescaled = await source.rescaleSubtaskStates(
		2,
		3,
		new Map([
			[0, valid0],
			[1, valid1],
		]),
		context,
	);
	assert.equal(rescaled.size, 3);
	assert.equal(
		[...rescaled.values()].reduce((sum, state) => sum + state.rowsEmitted, 0n),
		3n,
	);
	assert.equal(rescaled.get(0).completedGroups.has(0), true);
	assert.equal(rescaled.get(1).completedGroups.has(1), true);

	const singleReaderState = await source.rescaleSubtaskStates(
		1,
		2,
		new Map([
			[
				undefined,
				{
					version: 2,
					snapshotId: 9n,
					completedGroups: new Map([[0, hashes[0]]]),
					rowsEmitted: 1n,
					finished: false,
				},
			],
		]),
		context,
	);
	assert.equal(singleReaderState.get(0).completedGroups.has(0), true);

	await assert.rejects(
		source.rescaleSubtaskStates(
			2,
			3,
			new Map([
				[undefined, valid0],
				[1, valid1],
			]),
			context,
		),
		/invalid saved subtask index/u,
	);
	await assert.rejects(
		source.rescaleSubtaskStates(
			2,
			3,
			new Map([
				[0, valid0],
				[1, { ...valid1, snapshotId: 10n }],
			]),
			context,
		),
		/different snapshots/u,
	);
	await assert.rejects(
		source.rescaleSubtaskStates(
			2,
			3,
			new Map([
				[0, { ...valid0, completedGroups: new Map([[0, "bad"]]) }],
				[1, valid1],
			]),
			context,
		),
		/Invalid restored Iceberg split source state/u,
	);
	await assert.rejects(
		source.rescaleSubtaskStates(
			2,
			3,
			new Map([
				[0, { ...valid0, completedGroups: new Map([[1, hashes[1]]]) }],
				[1, valid1],
			]),
			context,
		),
		/wrong saved reader/u,
	);

	const legacyHash = createHash("sha256")
		.update("iceberg-task-groups:v1:9")
		.digest("hex");
	const legacy = {
		version: 1,
		snapshotId: 9n,
		nextGroup: 0,
		prefixHash: legacyHash,
		rowsEmitted: 0n,
		finished: false,
	};
	await assert.rejects(
		source.rescaleSubtaskStates(
			2,
			3,
			new Map([
				[0, legacy],
				[1, { ...legacy, snapshotId: 10n }],
			]),
			context,
		),
		/different snapshots/u,
	);
	const upgraded = await source.rescaleSubtaskStates(
		2,
		1,
		new Map([
			[0, legacy],
			[1, legacy],
		]),
		context,
	);
	assert.equal(upgraded.size, 1);
	assert.equal([...upgraded.values()][0].snapshotId, 9n);

	const migratedPrefix = createHash("sha256")
		.update(legacyHash)
		.update(taskGroupHash(groups[0]))
		.digest("hex");
	const rescaledPrefix = await source.rescaleSubtaskStates(
		2,
		3,
		new Map([
			[
				0,
				{
					...legacy,
					nextGroup: 1,
					prefixHash: migratedPrefix,
					rowsEmitted: 1n,
				},
			],
			[1, legacy],
		]),
		context,
	);
	assert.equal(
		[...rescaledPrefix.values()].reduce(
			(count, state) => count + state.completedGroups.size,
			0,
		),
		1,
	);

	await assert.rejects(
		source.rescaleSubtaskStates(2, 2, new Map([[0, valid0]]), context),
		/every saved reader/u,
	);
	await assert.rejects(
		source.rescaleSubtaskStates(
			2,
			2,
			new Map([
				[0, legacy],
				[1, valid1],
			]),
			context,
		),
		/mixes incompatible reader state versions/u,
	);
	await assert.rejects(
		source.rescaleSubtaskStates(
			2,
			2,
			new Map([
				[0, { ...valid0, completedGroups: new Map([[0, hashes[0]]]) }],
				[1, { ...valid1, completedGroups: new Map([[0, hashes[0]]]) }],
			]),
			context,
		),
		/appears in multiple reader states/u,
	);

	await assert.rejects(
		source.createSubtaskSources(2, context, [valid0, valid0]),
		/appears in multiple reader states/u,
	);
	await assert.rejects(
		source.createSubtaskSources(2, context, [
			{ ...valid0, completedGroups: new Map() },
			valid0,
		]),
		/wrong saved reader/u,
	);

	const oneReader = icebergTableSource(taskGroupTable([]));
	const finished = await oneReader.rescaleSubtaskStates(
		1,
		2,
		new Map([[0, true]]),
		context,
	);
	assert.equal(
		[...finished.values()].every((state) => state.finished),
		true,
	);
	await assert.rejects(
		oneReader.rescaleSubtaskStates(
			2,
			1,
			new Map([
				[0, true],
				[1, false],
			]),
			context,
		),
		/Invalid single-reader/u,
	);
});

test("parallel task sources finish empty readers and migrate empty legacy state", async () => {
	const source = icebergTableSource(taskGroupTable([[task("file-a")]]));
	const readers = await source.createSubtaskSources(2, sourceContext(), [
		undefined,
		undefined,
	]);
	assert.equal(readers[0].snapshotState().finished, false);
	assert.equal(readers[1].snapshotState().finished, true);

	const completedLegacy = await source.createSubtaskSources(
		1,
		sourceContext(),
		[
			{
				version: 1,
				snapshotId: 9n,
				nextGroup: 1,
				prefixHash: createHash("sha256")
					.update("iceberg-task-groups:v1:9")
					.digest("hex"),
				rowsEmitted: 1n,
				finished: true,
			},
		],
	);
	assert.equal(completedLegacy[0].snapshotState().version, 2);
	assert.equal(completedLegacy[0].snapshotState().finished, true);

	const emptySource = icebergTableSource(taskGroupTable([]));
	const emptyPrefixHash = createHash("sha256")
		.update("iceberg-task-groups:v1:empty")
		.digest("hex");
	const restored = await emptySource.rescaleSubtaskStates(
		1,
		2,
		new Map([
			[
				undefined,
				{
					version: 1,
					snapshotId: null,
					nextGroup: 0,
					prefixHash: emptyPrefixHash,
					rowsEmitted: 0n,
					finished: false,
				},
			],
		]),
		sourceContext(),
	);
	assert.equal(restored.size, 2);
	assert.equal(
		[...restored.values()].every((state) => state.snapshotId === null),
		true,
	);
});

test("parallel table sources validate planning support and skip zero-limit planning", async () => {
	const noPlannerCalls = [];
	const scanOnlyTable = {
		scan() {
			throw new Error("zero row limit must not scan");
		},
	};
	const unsupported = icebergTableSource(scanOnlyTable, {
		taskGroupConcurrency: 2,
	});
	assert.throws(
		() => unsupported.open(sourceContext()),
		/requires a table with iterateTaskGroups/u,
	);
	await assert.rejects(
		unsupported.rescaleSubtaskStates(
			1,
			1,
			new Map([
				[
					undefined,
					{
						version: 1,
						snapshotId: null,
						nextGroup: 0,
						prefixHash: createHash("sha256")
							.update("iceberg-task-groups:v1:none")
							.digest("hex"),
						rowsEmitted: 0n,
						finished: false,
					},
				],
			]),
			sourceContext(),
		),
		/requires table\.iterateTaskGroups/u,
	);
	await assert.rejects(
		unsupported.createSubtaskSources(2, sourceContext(), [
			undefined,
			undefined,
		]),
		/requires a table with iterateTaskGroups/u,
	);

	const scheduled = icebergTableSource(taskGroupTable([[task("file-a")]]), {
		limit: 5,
		snapshotId: 9n,
	});
	await assert.rejects(
		scheduled.createSubtaskSources(
			2,
			sourceContext({
				operatorId: 5,
				workerRuntime: {
					workerIndex: 1,
					workerCount: 2,
					schedule: {
						tasks: [{ kind: "operator", id: 99, workerId: "worker-0" }],
						workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
					},
				},
			}),
			[undefined, undefined],
		),
		/no assigned reader subtasks/u,
	);

	const scheduledWorkers = {
		workerIndex: 1,
		workerCount: 2,
		schedule: {
			tasks: [
				{ kind: "operator", id: 5, subtaskIndex: 0, workerId: "worker-0" },
				{ kind: "operator", id: 5, subtaskIndex: 1, workerId: "worker-1" },
			],
			workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
		},
	};
	const distributedReaders = await scheduled.createSubtaskSources(
		2,
		sourceContext({ operatorId: 5, workerRuntime: scheduledWorkers }),
		[undefined, undefined],
	);
	const coordinatorReaders = await scheduled.createSubtaskSources(
		2,
		sourceContext({
			operatorId: 5,
			workerRuntime: { ...scheduledWorkers, workerIndex: 0 },
		}),
		[undefined, undefined],
	);
	assert.deepEqual(
		await collect(coordinatorReaders[0].openWithCheckpoints(sourceContext())),
		[{ kind: "record", value: { file: "file-a" } }],
	);
	assert.deepEqual(
		await collect(distributedReaders[0].openWithCheckpoints(sourceContext())),
		[{ kind: "record", value: { file: "file-a" } }],
	);
	assert.deepEqual(
		await collect(distributedReaders[1].openWithCheckpoints(sourceContext())),
		[],
	);

	const zeroLimit = icebergTableSource(
		{
			...scanOnlyTable,
			async *iterateTaskGroups(options) {
				noPlannerCalls.push(options);
				yield [task("unused")];
			},
		},
		{ limit: 0, taskGroupConcurrency: 2 },
	);
	assert.deepEqual(await collect(zeroLimit.open(sourceContext())), []);
	assert.deepEqual(noPlannerCalls, []);
	const zeroLimitReaders = await zeroLimit.createSubtaskSources(
		1,
		sourceContext(),
		[undefined],
	);
	const unfinishedAtZeroLimit = zeroLimitReaders[0];
	assert.ok(unfinishedAtZeroLimit);
	unfinishedAtZeroLimit.restoreState({
		...unfinishedAtZeroLimit.snapshotState(),
		finished: false,
	});
	assert.deepEqual(
		await collect(unfinishedAtZeroLimit.openWithCheckpoints(sourceContext())),
		[],
	);
	assert.equal(unfinishedAtZeroLimit.snapshotState().finished, true);

	for (const taskGroupConcurrency of [
		0,
		-1,
		1.5,
		Number.MAX_SAFE_INTEGER + 1,
	]) {
		assert.throws(
			() => icebergTableSource(scanOnlyTable, { taskGroupConcurrency }),
			/taskGroupConcurrency/u,
		);
	}
});

function twoWorkerContext(workerIndex) {
	return sourceContext({
		operatorId: 5,
		workerRuntime: {
			workerIndex,
			workerCount: 2,
			schedule: {
				tasks: [
					{ kind: "operator", id: 5, subtaskIndex: 0, workerId: "worker-0" },
					{ kind: "operator", id: 5, subtaskIndex: 1, workerId: "worker-1" },
				],
				workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
			},
		},
	});
}

test("distributed parallel scans restore the job-wide row limit budget", async () => {
	const table = {
		scan(_options, tasks) {
			const file = tasks[0].file.path;
			return (async function* () {
				for (let row = 0; row < 50; row += 1) yield { file, row };
			})();
		},
		async *iterateTaskGroups() {
			yield [task("file-a")];
			yield [task("file-b")];
			yield [task("file-c")];
			yield [task("file-d")];
		},
	};
	const source = icebergTableSource(table, { limit: 100, snapshotId: 9n });
	const saved = {
		version: 2,
		snapshotId: 9n,
		completedGroups: new Map(),
		rowsEmitted: 30n,
		finished: false,
	};

	// Each worker restores both readers' states (60 rows in total) and may
	// emit only its share of the 40 rows left under the limit.
	let emitted = 60;
	for (const workerIndex of [0, 1]) {
		const readers = await source.createSubtaskSources(
			2,
			twoWorkerContext(workerIndex),
			[saved, saved],
		);
		const reader = readers[workerIndex];
		const rows = (await collect(reader.openWithCheckpoints(sourceContext())))
			.filter(({ kind }) => kind === "record")
			.map(({ value }) => value);
		assert.equal(rows.length, 20);
		assert.equal(reader.snapshotState().rowsEmitted, 50n);
		emitted += rows.length;
	}
	assert.equal(emitted, 100);

	await assert.rejects(
		source.createSubtaskSources(2, twoWorkerContext(0), [
			{ ...saved, rowsEmitted: 60n },
			{ ...saved, rowsEmitted: 41n },
		]),
		/exceeds the scan row limit/u,
	);
});

test("distributed parallel scans plan one snapshot when the table changes between worker loads", async () => {
	const pinnedGroups = [[task("file-a")], [task("file-b")], [task("file-c")]];
	let unpinnedLoads = 0;
	const plannedSnapshots = [];
	// Every unpinned load sees a newer snapshot that adds a file in front.
	const table = {
		scan(_options, tasks) {
			const file = tasks[0].file.path;
			return (async function* () {
				yield { file };
			})();
		},
		async *iterateTaskGroups(options) {
			plannedSnapshots.push(options.snapshotId);
			if (options.snapshotId === 9n) {
				yield* pinnedGroups;
				return;
			}
			unpinnedLoads += 1;
			const snapshotId = 9n + BigInt(unpinnedLoads);
			yield [task(`new-${unpinnedLoads}`, snapshotId)];
			for (const [group] of pinnedGroups) {
				yield [task(group.file.path, snapshotId)];
			}
		},
	};

	const unpinned = icebergTableSource(table);
	for (const workerIndex of [0, 1]) {
		await assert.rejects(
			unpinned.createSubtaskSources(2, twoWorkerContext(workerIndex), [
				undefined,
				undefined,
			]),
			/require the snapshotId scan option/u,
		);
	}
	assert.equal(unpinnedLoads, 0);

	const pinned = icebergTableSource(table, { snapshotId: 9n });
	const files = [];
	const states = [];
	for (const workerIndex of [0, 1]) {
		unpinnedLoads += 1; // the table moves on between the workers' loads
		const readers = await pinned.createSubtaskSources(
			2,
			twoWorkerContext(workerIndex),
			[undefined, undefined],
		);
		const reader = readers[workerIndex];
		for (const event of await collect(
			reader.openWithCheckpoints(sourceContext()),
		)) {
			if (event.kind === "record") files.push(event.value.file);
		}
		states.push(reader.snapshotState());
	}
	assert.deepEqual(files.sort(), ["file-a", "file-b", "file-c"]);
	assert.deepEqual(
		states.map(({ snapshotId }) => snapshotId),
		[9n, 9n],
	);

	// After a restore, the checkpointed snapshot pins planning on every worker.
	const restarted = await unpinned.createSubtaskSources(
		2,
		twoWorkerContext(1),
		states.map((state) => ({
			...state,
			completedGroups: new Map(),
			finished: false,
		})),
	);
	assert.equal(restarted[1].snapshotState().snapshotId, 9n);
	assert.deepEqual(plannedSnapshots, [9n, 9n, 9n]);
});

test("parallel task readers stop at shared row limits between groups and after scan cancellation", async () => {
	const context = sourceContext();
	const betweenGroups = icebergTableSource(
		{
			scan(_options, tasks) {
				const file = tasks[0].file.path;
				return (async function* () {
					yield { file };
				})();
			},
			async *iterateTaskGroups() {
				yield [task("file-a")];
				yield [task("file-b")];
				yield [task("file-c")];
				yield [task("file-d")];
			},
		},
		{ limit: 2, taskGroupConcurrency: 1 },
	);
	const readers = await betweenGroups.createSubtaskSources(2, context, [
		undefined,
		undefined,
	]);
	const [first, second] = readers;
	assert.ok(first);
	assert.ok(second);
	const firstIterator = first
		.openWithCheckpoints(context)
		[Symbol.asyncIterator]();
	assert.deepEqual(await firstIterator.next(), {
		value: { kind: "record", value: { file: "file-a" } },
		done: false,
	});
	assert.deepEqual(await firstIterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	const secondRows = await collect(second.openWithCheckpoints(context));
	assert.deepEqual(
		secondRows.filter(({ kind }) => kind === "record"),
		[{ kind: "record", value: { file: "file-b" } }],
	);
	assert.deepEqual(await firstIterator.next(), {
		value: undefined,
		done: true,
	});
	assert.equal(first.snapshotState().finished, true);

	const canceledScan = icebergTableSource(
		{
			scan(options) {
				return (async function* () {
					yield { row: 1 };
					await new Promise((resolve) => {
						options.signal.addEventListener("abort", resolve, { once: true });
					});
				})();
			},
			async *iterateTaskGroups() {
				yield [task("limited")];
			},
		},
		{ limit: 1, taskGroupConcurrency: 1 },
	);
	const [canceledReader] = await canceledScan.createSubtaskSources(1, context, [
		undefined,
	]);
	assert.ok(canceledReader);
	const rows = await collect(canceledReader.openWithCheckpoints(context));
	assert.deepEqual(
		rows.filter(({ kind }) => kind === "record"),
		[{ kind: "record", value: { row: 1 } }],
	);
	assert.equal(canceledReader.snapshotState().finished, true);
});

test("parallel task readers preserve ordinary scan failures", async () => {
	const scanFailure = new Error("parallel table scan failed");
	const source = icebergTableSource(
		{
			scan() {
				// biome-ignore lint/correctness/useYield: the scan fails before its first row.
				return (async function* () {
					throw scanFailure;
				})();
			},
			async *iterateTaskGroups() {
				yield [task("failed")];
			},
		},
		{ taskGroupConcurrency: 1 },
	);
	const [reader] = await source.createSubtaskSources(1, sourceContext(), [
		undefined,
	]);
	assert.ok(reader);
	await assert.rejects(
		collect(reader.openWithCheckpoints(sourceContext())),
		(error) => error === scanFailure,
	);
});

test("parallel Iceberg source integrates with the execution environment", async () => {
	const source = icebergTableSource(
		taskGroupTable([[task("file-a")], [task("file-b")], [task("file-c")]]),
	);
	const environment = new StreamExecutionEnvironment();
	environment.fromSource(source).setParallelism(2).sinkTo(collectSink());
	const result = await environment.execute("iceberg-parallel");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value.file).sort(),
		["file-a", "file-b", "file-c"],
	);
});

function slowTaskGroupTable(groups, delayMs, reads, calls = []) {
	return {
		scan(options, tasks) {
			calls.push({ options, tasks });
			return (async function* () {
				for (const entry of tasks ?? groups.flat()) {
					await new Promise((resolve) => setTimeout(resolve, delayMs));
					reads.push(entry.file.path);
					yield { file: entry.file.path };
				}
			})();
		},
		async *iterateTaskGroups() {
			yield* groups;
		},
	};
}

test("a single-reader table scan completes checkpoints between task groups", {
	timeout: 30_000,
}, async () => {
	const groups = Array.from({ length: 6 }, (_, index) => [
		task(`file-${index}`),
	]);
	const reads = [];
	const environment = new StreamExecutionEnvironment();
	// The scan takes longer than the checkpoint timeout, but every task group
	// finishes well within it.
	environment.enableCheckpointing({ intervalMs: 10, checkpointTimeoutMs: 300 });
	environment.setRestartStrategy({ maxAttempts: 0, delayMs: 0 });
	const completed = [];
	const source = icebergTableSource(slowTaskGroupTable(groups, 80, reads));
	const notify = source.notifyCheckpointComplete;
	source.notifyCheckpointComplete = (checkpointId, context) => {
		completed.push({ checkpointId, readsSoFar: reads.length });
		return notify?.call(source, checkpointId, context);
	};
	environment.fromSource(source).sinkTo(collectSink());
	const result = await environment.execute("iceberg-single-reader-scan");
	const paths = groups.map(([entry]) => entry.file.path);
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value.file),
		paths,
	);
	assert.deepEqual(reads, paths);
	assert.ok(
		completed.some(({ readsSoFar }) => readsSoFar < groups.length),
		"a checkpoint completed while the scan was running",
	);
});

test("a single-reader table scan checkpoints completed task groups and resumes after them", async () => {
	const groups = [[task("file-a")], [task("file-b")], [task("file-c")]];
	const calls = [];
	const source = icebergTableSource(taskGroupTable(groups, calls), {
		ref: "archive",
	});
	const context = sourceContext({ checkpointingEnabled: true });
	await source.restoreState(undefined, context);
	const iterator = (await source.openWithCheckpoints(context))[
		Symbol.asyncIterator
	]();
	assert.deepEqual(await iterator.next(), {
		value: { kind: "record", value: { file: "file-a" } },
		done: false,
	});
	assert.deepEqual(await iterator.next(), {
		value: { kind: "checkpoint" },
		done: false,
	});
	const saved = await source.snapshotState(context, 1n);
	assert.equal(saved.snapshotId, 9n);
	assert.deepEqual([...saved.completedGroups.keys()], [0]);
	assert.equal(saved.finished, false);
	assert.equal(calls.find(({ options }) => options)?.options.snapshotId, 9n);
	assert.equal(calls.find(({ options }) => options)?.options.ref, undefined);
	await iterator.return();

	await source.restoreState(saved, context);
	assert.deepEqual(await source.snapshotState(context), saved);
	const resumed = await collect(await source.openWithCheckpoints(context));
	assert.deepEqual(
		resumed.filter(({ kind }) => kind === "record").map(({ value }) => value),
		[{ file: "file-b" }, { file: "file-c" }],
	);
	const finished = await source.snapshotState(context);
	assert.equal(finished.finished, true);
	assert.deepEqual([...finished.completedGroups.keys()], [0, 1, 2]);

	await source.restoreState(finished, context);
	assert.deepEqual(
		await collect(await source.openWithCheckpoints(context)),
		[],
	);
	// Checkpoints of earlier versions mark a finished scan with `true`.
	await source.restoreState(true, context);
	assert.deepEqual(
		await collect(await source.openWithCheckpoints(context)),
		[],
	);
	assert.equal(await source.snapshotState(context), true);
	await assert.rejects(
		async () => source.restoreState({ version: 9 }, context),
		/Invalid restored Iceberg split source state/u,
	);

	// Without checkpointing, the source reads the table with one ordinary scan.
	const reads = [];
	const plainCalls = [];
	const plain = icebergTableSource(
		slowTaskGroupTable(groups, 0, reads, plainCalls),
	);
	assert.deepEqual(
		await collect(await plain.openWithCheckpoints(sourceContext())),
		[
			{ kind: "record", value: { file: "file-a" } },
			{ kind: "record", value: { file: "file-b" } },
			{ kind: "record", value: { file: "file-c" } },
		],
	);
	assert.deepEqual(
		plainCalls.map(({ tasks }) => tasks),
		[undefined],
	);
});
