import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import test from "node:test";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	collectSink,
	FileCheckpointStorage,
	ListStateDescriptor,
	MemoryCheckpointStorage,
	RunningStreamJob,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";
import { UnsupportedOperatorStateRedistributionError } from "../dist/stream/managed-state.js";
import {
	closeAsyncIteratorWithoutWaiting,
	runWithDetachedCleanups,
} from "../dist/stream/async-iterable.js";

function deferred() {
	let resolve;
	let reject;
	const promise = new Promise((done, fail) => {
		resolve = done;
		reject = fail;
	});
	return { promise, resolve, reject };
}

function checkpointableValues(values) {
	let position = 0;
	return {
		checkpointMode: "end",
		supportsRestore: true,
		async *open() {
			while (position < values.length) {
				const value = values[position++];
				yield value;
			}
		},
		snapshotState() {
			return position;
		},
		restoreState(state) {
			if (state === undefined) {
				position = 0;
			} else if (!Number.isSafeInteger(state) || state < 0) {
				throw new Error("bad position");
			} else {
				position = state;
			}
		},
	};
}

function legacyCheckpointSignature(environment, version) {
	const graph = environment.graph.executionGraph();
	return `${version}:${JSON.stringify({
		nodes: graph.nodes.map((node) => ({
			id: node.id,
			name: node.name,
			uid: node.uid,
			uidIsExplicit: node.uidIsExplicit,
			stateKind: node.stateKind,
			parallelism: node.parallelism,
			...(version === "v8" &&
				node.maxParallelism !== undefined && {
					maxParallelism: node.maxParallelism,
				}),
			parents: node.parents,
			...(node.inputPartitioning && {
				inputPartitioning: node.inputPartitioning,
			}),
			...(node.inputPartitionings && {
				inputPartitionings: node.inputPartitionings,
			}),
		})),
		sinks: graph.sinks.map((sink) => ({
			id: sink.id,
			nodeId: sink.nodeId,
			name: sink.name,
			stateKey: sink.stateKey,
			parallelism: sink.parallelism,
			...(sink.inputPartitioning && {
				inputPartitioning: sink.inputPartitioning,
			}),
		})),
	})}`;
}

class MemorySavepointStorage {
	snapshots = new Map();

	async load(path) {
		const value = this.snapshots.get(path);
		return value === undefined ? undefined : structuredClone(value);
	}

	async save(path, snapshot) {
		this.snapshots.set(path, structuredClone(snapshot));
	}
}

test("checkpoint settings validate intervals and replace storage safely", () => {
	const environment = StreamExecutionEnvironment.getExecutionEnvironment();
	for (const interval of [
		0,
		-1,
		1.5,
		Number.MAX_SAFE_INTEGER + 1,
		2_147_483_648,
	]) {
		assert.throws(() => environment.enableCheckpointing(interval), RangeError);
	}
	assert.throws(
		() => environment.enableCheckpointing({ intervalMs: 0 }),
		RangeError,
	);
	const storage = new MemoryCheckpointStorage();
	assert.equal(environment.enableCheckpointing(5, { storage }), environment);
	assert.equal(
		environment.setCheckpointStorage(new MemoryCheckpointStorage()),
		environment,
	);
	assert.equal(environment.enableCheckpointing({ intervalMs: 7 }), environment);
	assert.throws(
		() => environment.setRestartStrategy({ maxAttempts: -1, delayMs: 0 }),
		RangeError,
	);
	assert.throws(
		() =>
			environment.setRestartStrategy({
				maxAttempts: 1,
				delayMs: 2_147_483_648,
			}),
		RangeError,
	);
	assert.equal(
		environment.setRestartStrategy({ maxAttempts: 1, delayMs: 0 }),
		environment,
	);
});

test("execution rejects inconsistent worker and checkpoint contexts", async () => {
	const environment = new StreamExecutionEnvironment();
	const runtime = ({
		workerIndex = 0,
		workerCount = 2,
		workerId = "worker-0",
		exchangeIndex = workerIndex,
		exchangeCount = workerCount,
		schedule = {},
		checkpointIndex = workerIndex,
		checkpointCount = workerCount,
	} = {}) => ({
		workerIndex,
		workerCount,
		workerId,
		schedule,
		exchange: { workerIndex: exchangeIndex, workerCount: exchangeCount },
		checkpoints: { workerIndex: checkpointIndex, workerCount: checkpointCount },
	});

	for (const invalid of [
		[runtime({ workerIndex: 2 }), /Worker runtime context/u],
		[runtime({ workerId: " " }), /Worker runtime context/u],
		[runtime({ schedule: null }), /Worker runtime context/u],
		[runtime({ checkpointIndex: 1 }), /Worker checkpoint context/u],
	]) {
		await assert.rejects(
			environment.execute("invalid-worker-context", {
				workerRuntime: invalid[0],
			}),
			invalid[1],
		);
	}
});

test("execution preserves write failures and reports close failures after successful writes", async () => {
	const writeFailure = new Error("primary sink write failure");
	let firstClosed = 0;
	const failed = new StreamExecutionEnvironment();
	failed.fromElements(1).sinkTo({
		async write() {
			throw writeFailure;
		},
		async close() {
			firstClosed += 1;
			throw new Error("secondary sink close failure");
		},
	});
	await assert.rejects(
		failed.execute("write-and-close-failure"),
		(error) => error === writeFailure,
	);
	assert.equal(firstClosed, 1);

	const closeFailure = new Error("sink close failure");
	let secondClosed = 0;
	const completed = new StreamExecutionEnvironment();
	completed.fromElements(2).sinkTo({
		async write(records) {
			for await (const _record of records) {
			}
		},
		async close() {
			secondClosed += 1;
			throw closeFailure;
		},
	});
	await assert.rejects(
		completed.execute("close-failure"),
		(error) => error === closeFailure,
	);
	assert.equal(secondClosed, 1);
});

test("legacy keyed checkpoints migrate token hashes before restoring", async () => {
	for (const version of ["v7", "v8"]) {
		const name = `legacy-keyed-${version}`;
		const storage = new MemoryCheckpointStorage();
		const savepointStorage = new MemorySavepointStorage();
		const createEnvironment = () => {
			const environment = new StreamExecutionEnvironment();
			environment.enableCheckpointing(60_000, { storage });
			environment.setSavepointStorage(savepointStorage);
			environment
				.fromElements({ key: "a", value: 1 }, { key: "b", value: 2 })
				.keyBy((value) => value.key)
				.reduce((left, right) => ({
					key: left.key,
					value: left.value + right.value,
				}))
				.sinkTo(collectSink());
			return environment;
		};

		const firstEnvironment = createEnvironment();
		await firstEnvironment.execute(name);
		const saved = await storage.load(name);
		assert.ok(saved?.states.has("operator:2"));
		await storage.save({
			...saved,
			graphSignature: legacyCheckpointSignature(firstEnvironment, version),
		});
		await firstEnvironment.createSavepoint(`memory://${version}`, name);
		const legacySavepoint = await savepointStorage.load(`memory://${version}`);
		const keyedOperator = legacySavepoint?.operators.find(
			({ kind }) => kind === "operator",
		);
		assert.ok(keyedOperator);
		if (version === "v7") {
			assert.equal(keyedOperator.maxParallelism, undefined);
			assert.equal(keyedOperator.keyGroupHashAlgorithm, undefined);
		} else {
			assert.equal(keyedOperator.keyGroupHashAlgorithm, "token-fnv-v1");
		}

		const restored = await createEnvironment().execute(name);
		assert.deepEqual(restored.sinks[0]?.value, []);
		assert.ok((await storage.load(name))?.graphSignature.startsWith("v9:"));
	}
});

test("legacy checkpoint signatures include partitioned connected inputs", async () => {
	for (const version of ["v7", "v8"]) {
		const name = `legacy-connected-${version}`;
		const storage = new MemoryCheckpointStorage();
		const failure = new Error("stop before consuming inputs");
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(60_000, { storage });
		const keyed = environment
			.fromCollection([])
			.keyBy((value) => value)
			.reduce((value) => value);
		keyed
			.rebalance()
			.connect(environment.fromElements("right").shuffle())
			.map(() => ({ map1: (value) => value, map2: (value) => value }))
			.rebalance()
			.sinkTo({
				async createWriter() {
					throw failure;
				},
			});
		await storage.save({
			jobName: name,
			graphSignature: legacyCheckpointSignature(environment, version),
			checkpointId: 1n,
			states: new Map(),
			pendingSinkCommits: new Map(),
		});

		await assert.rejects(
			environment.execute(name),
			(error) => error === failure,
		);
	}
});

test("savepoint restore accepts partitioned topology and legacy keyed metadata", async () => {
	const checkpointStorage = new MemoryCheckpointStorage();
	const savepointStorage = new MemorySavepointStorage();
	const path = "memory://partitioned-keyed-savepoint";
	const createEnvironment = () => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(10, { storage: checkpointStorage });
		environment.setSavepointStorage(savepointStorage);
		environment
			.fromElements("left")
			.rebalance()
			.connect(environment.fromElements("right").shuffle())
			.map(() => ({ map1: (value) => value, map2: (value) => value }))
			.keyBy((value) => value)
			.reduce((value) => value)
			.rebalance()
			.sinkTo(collectSink());
		return environment;
	};

	const initial = createEnvironment();
	await initial.execute("partitioned-keyed-savepoint");
	await initial.createSavepoint(path, "partitioned-keyed-savepoint");
	const saved = savepointStorage.snapshots.get(path);
	for (const graphSignature of [saved.graphSignature, "v8:legacy-savepoint"]) {
		const restorePath = `${path}/${graphSignature.startsWith("v8:") ? "v8" : "v9"}`;
		await savepointStorage.save(restorePath, {
			...saved,
			graphSignature,
			operators: saved.operators.map((operator) => {
				const legacy = { ...operator };
				delete legacy.maxParallelism;
				delete legacy.keyGroupHashAlgorithm;
				return legacy;
			}),
		});

		const restored = createEnvironment();
		restored.restoreFromSavepoint(restorePath);
		const result = await restored.execute("partitioned-keyed-savepoint");
		assert.deepEqual(result.sinks[0]?.value, []);
	}
});

test("partitioned sink edges validate custom routing and keep every record", async () => {
	const environment = new StreamExecutionEnvironment();
	const partitionCounts = [];
	environment
		.fromElements({ id: 1 }, { id: 2 })
		.partitionCustom(
			(_key, partitions) => {
				partitionCounts.push(partitions);
				return 0;
			},
			(value) => value.id,
		)
		.sinkTo(collectSink());

	const result = await environment.execute("partitioned-sink-edge");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value.id),
		[1, 2],
	);
	assert.deepEqual(partitionCounts, [1, 1]);
});

test("re-keying after a keyed filter applies the new key selector", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements(
			{ oldKey: "first", country: "US", amount: 2 },
			{ oldKey: "second", country: "US", amount: 3 },
		)
		.keyBy((value) => value.oldKey)
		.setParallelism(2)
		.filter(() => true)
		.keyBy((value) => value.country)
		.reduce((left, right) => ({
			...right,
			amount: left.amount + right.amount,
		}))
		.sinkTo(collectSink());

	const result = await environment.execute("rekey-after-filter");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value.amount),
		[2, 5],
	);
});

test("mapping a union does not mutate another branch", async () => {
	const environment = new StreamExecutionEnvironment();
	const source = environment.fromElements(1, 2, 3);
	source
		.union(source)
		.map((value) => value * 10)
		.sinkTo(collectSink("mapped"));
	source.sinkTo(collectSink("original"));

	const result = await environment.execute("branch-isolation");
	const mapped = result.sinks.find(({ name }) => name === "mapped");
	const original = result.sinks.find(({ name }) => name === "original");
	assert.deepEqual(
		mapped?.value.map(({ value }) => value).sort((left, right) => left - right),
		[10, 10, 20, 20, 30, 30],
	);
	assert.deepEqual(
		original?.value.map(({ value }) => value),
		[1, 2, 3],
	);
});

test("forward edges keep producer subtasks when a stream has several consumers", async () => {
	const environment = new StreamExecutionEnvironment();
	const counts = { first: [0, 0, 0, 0], second: [0, 0, 0, 0] };
	const parent = environment
		.fromElements(...Array.from({ length: 40 }, (_, index) => index))
		.map((value) => value)
		.setParallelism(4);
	for (const branch of ["first", "second"]) {
		parent
			.mapRich(() => {
				let subtaskIndex = 0;
				return {
					open(context) {
						subtaskIndex = context.subtaskIndex ?? 0;
					},
					map(value) {
						counts[branch][subtaskIndex] += 1;
						return value;
					},
				};
			})
			.setParallelism(4)
			.sinkTo(collectSink());
	}

	await environment.execute("forward-fan-out");
	assert.deepEqual(counts, {
		first: [10, 10, 10, 10],
		second: [10, 10, 10, 10],
	});
});

test("failed jobs settle after upstream source cleanup finishes", async () => {
	let sourceClosed = false;
	async function* values() {
		try {
			for (let value = 0; ; value += 1) {
				yield { key: value % 2, value };
				await new Promise((resolve) => setTimeout(resolve, 1));
			}
		} finally {
			await new Promise((resolve) => setTimeout(resolve, 50));
			sourceClosed = true;
		}
	}
	const failure = new Error("keyed process failed");
	const environment = new StreamExecutionEnvironment();
	environment
		.fromAsyncIterable(values())
		.keyBy((record) => record.key)
		.process({
			processElement(record, _context, output) {
				if (record.value === 3) throw failure;
				output.collect(record.value);
			},
		})
		.sinkTo(collectSink());

	await assert.rejects(
		environment.execute("cleanup-before-settle"),
		(error) => error === failure,
	);
	assert.equal(sourceClosed, true);
});

test("the wait for detached upstream cleanup is bounded", async () => {
	const failure = new Error("operator failed");
	let finished = false;
	const started = Date.now();
	await assert.rejects(
		runWithDetachedCleanups(async () => {
			const stuck = (async function* () {
				// A read that ignores cancellation never lets return() run.
				await new Promise(() => {});
				yield 1;
			})();
			void stuck.next();
			closeAsyncIteratorWithoutWaiting(stuck);
			const slow = (async function* () {
				try {
					yield 1;
				} finally {
					await new Promise((resolve) => setTimeout(resolve, 20));
					finished = true;
				}
			})();
			await slow.next();
			closeAsyncIteratorWithoutWaiting(slow);
			throw failure;
		}, 200),
		(error) => error === failure,
	);
	assert.equal(finished, true);
	assert.ok(Date.now() - started < 2_000);
});

test("keyed process failures cancel idle reads and preserve upstream read errors", async () => {
	const processFailure = new Error("keyed callback failed");
	const idleSource = {
		[Symbol.asyncIterator]() {
			let emitted = false;
			return {
				next() {
					if (!emitted) {
						emitted = true;
						return Promise.resolve({
							value: { key: "a" },
							done: false,
						});
					}
					return new Promise(() => {});
				},
				return() {
					return Promise.resolve({ value: undefined, done: true });
				},
			};
		},
	};
	const idleEnvironment = new StreamExecutionEnvironment();
	idleEnvironment
		.fromAsyncIterable(idleSource)
		.keyBy((value) => value.key)
		.process({
			processElement() {
				throw processFailure;
			},
		})
		.sinkTo(collectSink());
	const idleJob = idleEnvironment.submit("keyed-process-idle-failure");
	const timeout = setTimeout(
		() => idleJob.cancel(new Error("idle-source failure timed out")),
		500,
	);
	try {
		await assert.rejects(
			idleJob.completion,
			(error) => error === processFailure,
		);
	} finally {
		clearTimeout(timeout);
	}

	const upstreamFailure = new Error("upstream read failed");
	const failingSource = {
		[Symbol.asyncIterator]() {
			let reads = 0;
			return {
				next() {
					if (reads++ === 0) {
						return Promise.resolve({
							value: { key: "a" },
							done: false,
						});
					}
					return Promise.reject(upstreamFailure);
				},
				return() {
					return Promise.resolve({ value: undefined, done: true });
				},
			};
		},
	};
	const errorEnvironment = new StreamExecutionEnvironment();
	errorEnvironment
		.fromAsyncIterable(failingSource)
		.keyBy((value) => value.key)
		.process({
			async processElement() {
				await new Promise((resolve) => setTimeout(resolve, 5));
			},
		})
		.sinkTo(collectSink());
	await assert.rejects(
		errorEnvironment.execute("keyed-upstream-read-error"),
		(error) => error === upstreamFailure,
	);
});

test("checkpointable bounded sources round trip their source position", async () => {
	const storage = new MemoryCheckpointStorage();
	const environment = new StreamExecutionEnvironment();
	environment.setCheckpointStorage(storage).enableCheckpointing(10);
	environment
		.fromCheckpointableSource(checkpointableValues([1, 2, 3]))
		.map((value) => value * 10)
		.sinkTo(collectSink());
	const first = await environment.execute("round-trip");
	assert.deepEqual(
		first.sinks[0]?.value.map(({ value }) => value),
		[10, 20, 30],
	);
	const saved = await storage.load("round-trip");
	assert.equal(saved?.checkpointId, 1n);
	assert.equal(saved?.states.get("source:1"), 3);

	const second = await environment.execute("round-trip");
	assert.deepEqual(
		second.sinks[0]?.value.map(({ value }) => value),
		[10, 20, 30],
	);
	assert.equal((await storage.load("round-trip"))?.checkpointId, 2n);
	const restored = new StreamExecutionEnvironment()
		.setCheckpointStorage(storage)
		.enableCheckpointing(10);
	restored
		.fromCheckpointableSource(checkpointableValues([1, 2, 3]))
		.map((value) => value * 10)
		.sinkTo(collectSink());
	assert.deepEqual((await restored.execute("round-trip")).sinks[0]?.value, []);
});

test("collection sources reject invalid restored positions before reading", async () => {
	const storage = new MemoryCheckpointStorage();
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(10, { storage });
	environment.fromElements(1).sinkTo(collectSink());
	await environment.execute("invalid-collection-position");

	const saved = await storage.load("invalid-collection-position");
	assert.ok(saved);
	const states = new Map(saved.states);
	states.set("source:1", -1);
	await storage.save({ ...saved, states });

	const restored = new StreamExecutionEnvironment().enableCheckpointing(10, {
		storage,
	});
	restored.fromElements(1).sinkTo(collectSink());
	await assert.rejects(
		restored.execute("invalid-collection-position"),
		/Invalid restored collection source position/u,
	);
});

test("file checkpoint storage completes graph checkpoints with sink state updates", async () => {
	const directory = await mkdtemp(
		join(tmpdir(), "flink-ts-execution-checkpoint-"),
	);
	try {
		const storage = new FileCheckpointStorage(directory);
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(10, { storage });
		let position = 0;
		let committed = 0;
		environment
			.fromCheckpointableSource({
				checkpointMode: "end",
				supportsRestore: true,
				async *open() {
					if (position === 0) {
						position = 1;
						yield "one row";
					}
				},
				snapshotState() {
					return position;
				},
				restoreState(state) {
					position = state ?? 0;
				},
			})
			.sinkTo({
				stateKey: "sink:progress",
				restoreState(context) {
					committed =
						context.restoredState.get("sink:progress")?.committed ?? 0;
					return { committed };
				},
				prepareCheckpoint() {
					return undefined;
				},
				commitCheckpoint() {
					committed += 1;
					return { committed };
				},
				async write(records) {
					for await (const _record of records) {
					}
				},
			});

		await environment.execute("file-checkpoint-transition");
		const first = await storage.load("file-checkpoint-transition");
		assert.equal(first?.checkpointId, 1n);
		assert.equal(first?.pendingSinkCommits.size, 0);
		assert.equal(first?.states.get("source:1"), 1);
		assert.deepEqual(first?.states.get("sink:progress"), { committed: 1 });

		await environment.execute("file-checkpoint-transition");
		const second = await storage.load("file-checkpoint-transition");
		assert.equal(second?.checkpointId, 2n);
		assert.equal(second?.states.get("source:1"), 1);
		assert.deepEqual(second?.states.get("sink:progress"), { committed: 1 });
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("restart replays a prepared sink commit before resuming the source", async () => {
	const directory = await mkdtemp(
		join(tmpdir(), "flink-ts-checkpoint-recovery-"),
	);
	try {
		const storage = new FileCheckpointStorage(directory);
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(10, { storage });
		environment.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
		let position = 0;
		let sourceOpens = 0;
		let recordsSinceCheckpoint = 0;
		const commitCalls = [];
		const written = [];
		const sink = {
			stateKey: "sink:recovery-progress",
			restoreState(context) {
				return context.restoredState.get("sink:recovery-progress");
			},
			prepareCheckpoint(barrier) {
				if (recordsSinceCheckpoint === 0) return undefined;
				const records = recordsSinceCheckpoint;
				recordsSinceCheckpoint = 0;
				return { checkpointId: barrier.checkpointId, records };
			},
			commitCheckpoint(barrier, committable) {
				if (!committable) return undefined;
				commitCalls.push(barrier.checkpointId);
				if (commitCalls.length === 1) {
					throw new Error("fail after prepared checkpoint");
				}
				return { committedThrough: committable.checkpointId };
			},
			async write(records) {
				const values = [];
				for await (const record of records) {
					values.push(record.value);
					written.push(record.value);
					recordsSinceCheckpoint += 1;
				}
				return values;
			},
		};
		const source = {
			checkpointMode: "end",
			supportsRestore: true,
			async *open() {
				sourceOpens += 1;
				if (position === 0) {
					position = 1;
					yield "once";
				}
			},
			snapshotState() {
				return position;
			},
			restoreState(state) {
				position = state ?? 0;
			},
		};
		environment.fromCheckpointableSource(source).sinkTo(sink);

		const result = await environment.execute("prepared-commit-recovery");
		const completed = await storage.load("prepared-commit-recovery");

		assert.deepEqual(result.sinks[0]?.value, []);
		assert.equal(sourceOpens, 2);
		assert.deepEqual(written, ["once"]);
		assert.deepEqual(commitCalls, [1n, 1n]);
		assert.equal(completed?.checkpointId, 2n);
		assert.equal(completed?.pendingSinkCommits.size, 0);
		assert.equal(completed?.states.get("source:1"), 1);
		assert.deepEqual(completed?.states.get("sink:recovery-progress"), {
			committedThrough: 1n,
		});
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("parallel sink writers receive pending-commit context during recovery", async () => {
	const storage = new MemoryCheckpointStorage();
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(10, { storage });
	environment.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	const stateKey = "sink:parallel-recovery";
	const restoreFlags = [];
	const commitCalls = [];
	let failFirstCommit = true;
	environment
		.fromCheckpointableSource(checkpointableValues([1]))
		.uid("parallel-recovery-source")
		.sinkTo({
			stateKey,
			createWriter(context) {
				const writerIndex = context.subtaskIndex;
				return {
					restoreState(writerContext) {
						restoreFlags.push([
							writerIndex,
							writerContext.hasPendingCheckpointCommit,
						]);
						return writerContext.restoredState.get(stateKey);
					},
					prepareCheckpoint(barrier) {
						return { writerIndex, checkpointId: barrier.checkpointId };
					},
					commitCheckpoint(barrier, committable, writerContext) {
						commitCalls.push([
							barrier.checkpointId,
							writerIndex,
							writerContext.hasPendingCheckpointCommit,
						]);
						if (
							barrier.checkpointId === 1n &&
							writerIndex === 0 &&
							failFirstCommit
						) {
							failFirstCommit = false;
							throw new Error("retry parallel writer commit");
						}
						return { writerIndex, checkpointId: committable.checkpointId };
					},
					async write(records) {
						const values = [];
						for await (const record of records) values.push(record.value);
						return values;
					},
				};
			},
		})
		.setParallelism(2);

	const result = await environment.execute("parallel-writer-recovery");
	assert.deepEqual(result.sinks[0]?.value, [[], []]);
	assert.deepEqual(restoreFlags, [
		[0, false],
		[1, false],
		[0, true],
		[1, true],
	]);
	assert.deepEqual(
		commitCalls.filter(([checkpointId]) => checkpointId === 1n),
		[
			[1n, 0, undefined],
			[1n, 0, true],
			[1n, 1, true],
		],
	);
	const saved = await storage.load("parallel-writer-recovery");
	assert.equal(saved?.checkpointId, 2n);
	assert.equal(saved?.pendingSinkCommits.size, 0);
	assert.equal(saved?.states.get(stateKey)?.parallelism, 2);
});

test("checkpoint restore rejects a different graph before opening the source", async () => {
	const storage = new MemoryCheckpointStorage();
	await storage.save({
		jobName: "graph-mismatch",
		graphSignature: "another-graph",
		checkpointId: 1n,
		states: new Map(),
		pendingSinkCommits: new Map(),
	});
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(10, { storage });
	let sourceOpened = false;
	environment
		.fromSource(() => {
			sourceOpened = true;
			return [1];
		})
		.sinkTo(collectSink());

	await assert.rejects(
		environment.execute("graph-mismatch"),
		/different graph signature/u,
	);
	assert.equal(sourceOpened, false);
});

test("checkpointing rejects un-restorable sources and invalid source event shapes", async () => {
	const unsupported = new StreamExecutionEnvironment();
	unsupported.enableCheckpointing(10);
	unsupported.fromSource(() => [1]).sinkTo(collectSink());
	await assert.rejects(unsupported.execute(), /snapshot and restore support/u);

	const noRestore = new StreamExecutionEnvironment();
	noRestore.enableCheckpointing(10);
	noRestore
		.fromCheckpointableSource({
			supportsRestore: false,
			open: () => [1],
			snapshotState: () => 0,
			restoreState() {},
		})
		.sinkTo(collectSink());
	await assert.rejects(noRestore.execute(), /snapshot and restore support/u);

	const invalidEvent = new StreamExecutionEnvironment();
	invalidEvent.enableCheckpointing(10);
	invalidEvent
		.fromCheckpointableSource({
			supportsRestore: true,
			async *openWithCheckpoints() {
				yield { kind: "invalid", value: 1 };
			},
			snapshotState: () => 0,
			restoreState() {},
		})
		.sinkTo(collectSink());
	await assert.rejects(invalidEvent.execute(), /invalid source event/u);
});

test("checkpoint coordinator wakes another sink when one sink fails at a barrier", async () => {
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(10, {
		storage: new MemoryCheckpointStorage(),
	});
	const source = {
		supportsRestore: true,
		async *openWithCheckpoints() {
			yield { kind: "record", value: 1 };
			yield { kind: "checkpoint" };
		},
		snapshotState: () => 1,
		restoreState() {},
	};
	const failure = new Error("second sink failed");
	const stream = environment.fromCheckpointableSource(source);
	stream.sinkTo(
		{
			async write(records) {
				for await (const row of records) assert.equal(row.value, 1);
			},
		},
		"waiting-sink",
	);
	stream.sinkTo(
		{
			async write(records) {
				for await (const row of records) {
					if (row.value === 1) throw failure;
				}
			},
		},
		"failing-sink",
	);
	let timeout;
	try {
		await assert.rejects(
			Promise.race([
				environment.execute("sink-failure"),
				new Promise((_resolve, reject) => {
					timeout = setTimeout(
						() => reject(new Error("execution hung at checkpoint")),
						500,
					);
				}),
			]),
			(error) => error === failure,
		);
	} finally {
		clearTimeout(timeout);
	}
});

test("central checkpoints align separate sources while one input is idle", async () => {
	const storage = new MemoryCheckpointStorage();
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(10, { storage });

	const source = (label, emitRecord) => {
		let position = 0;
		return {
			supportsRestore: true,
			openWithCheckpoints(context) {
				return (async function* () {
					yield { kind: "checkpoint" };
					if (emitRecord) {
						position = 1;
						yield { kind: "record", value: label };
						yield { kind: "checkpoint" };
					}
					await new Promise((_resolve, reject) => {
						context.signal.addEventListener(
							"abort",
							() => {
								reject(context.signal.reason);
							},
							{ once: true },
						);
					});
				})();
			},
			snapshotState() {
				return position;
			},
			restoreState(state) {
				position = state === undefined ? 0 : state;
			},
		};
	};

	const left = environment.fromCheckpointableSource(source("left", true));
	const right = environment.fromCheckpointableSource(source("right", false));
	left.union(right).sinkTo(collectSink());
	const job = environment.submit("central-source-checkpoints");

	let saved;
	for (let attempt = 0; attempt < 100; attempt += 1) {
		saved = await storage.load("central-source-checkpoints");
		if (saved?.checkpointId === 1n) break;
		await new Promise((resolve) => setTimeout(resolve, 2));
	}

	assert.equal(saved?.checkpointId, 1n);
	assert.equal(saved?.states.get("source:1"), 1);
	assert.equal(saved?.states.get("source:2"), 0);
	job.cancel(new Error("cancel after checkpoint"));
	await assert.rejects(job.completion, /cancel after checkpoint/u);
});

test("execution environments register watermark alignment for source operators", async () => {
	const environment = new StreamExecutionEnvironment();
	environment
		.fromElements({ timestamp: 4 }, { timestamp: 8 })
		.assignTimestampsAndWatermarks(
			({ timestamp }) => timestamp,
			WatermarkStrategy.forMonotonousTimestamps().withWatermarkAlignment(
				"bounded-source-group",
				10,
				1,
			),
		)
		.sinkTo(collectSink());

	const result = await environment.execute("aligned-source");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value.timestamp),
		[4, 8],
	);
	assert.ok(result.metrics);
});

test("checkpoint triggers wait for source safe points after emitted records", async () => {
	const storage = new MemoryCheckpointStorage();
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(500, { storage });
	const recordEmitted = deferred();
	const releaseSafePoint = deferred();
	let position = 0;
	const source = {
		supportsRestore: true,
		openWithCheckpoints(context) {
			return (async function* () {
				yield { kind: "checkpoint" };
				position = 1;
				yield { kind: "record", value: "row-before-safe-point" };
				recordEmitted.resolve();
				await releaseSafePoint.promise;
				yield { kind: "checkpoint" };
				await new Promise((_resolve, reject) => {
					context.signal.addEventListener(
						"abort",
						() => {
							reject(context.signal.reason);
						},
						{ once: true },
					);
				});
			})();
		},
		snapshotState() {
			return position;
		},
		restoreState(state) {
			position = state === undefined ? 0 : state;
		},
	};
	environment.fromCheckpointableSource(source).sinkTo(collectSink());
	const job = environment.submit("source-safe-point");

	await recordEmitted.promise;
	await new Promise((resolve) => setTimeout(resolve, 550));
	assert.equal(await storage.load("source-safe-point"), undefined);
	releaseSafePoint.resolve();

	let saved;
	for (let attempt = 0; attempt < 500; attempt += 1) {
		saved = await storage.load("source-safe-point");
		if (saved?.checkpointId === 1n) break;
		await new Promise((resolve) => setTimeout(resolve, 2));
	}
	assert.equal(saved?.checkpointId, 1n);
	assert.equal(saved?.states.get("source:1"), 1);
	job.cancel(new Error("cancel after safe point"));
	await assert.rejects(job.completion, /cancel after safe point/u);
});

test("fixed delay restart strategy reruns a failed attempt and returns one result", async () => {
	const environment = new StreamExecutionEnvironment();
	environment.setRestartStrategy({ maxAttempts: 1, delayMs: 1 });
	let sourceOpens = 0;
	let writes = 0;
	environment
		.fromSource(() => {
			sourceOpens += 1;
			return [1, 2];
		})
		.sinkTo({
			async write(records) {
				writes += 1;
				const values = [];
				for await (const row of records) values.push(row.value);
				if (writes === 1) throw new Error("retry this attempt");
				return values;
			},
		});
	const result = await environment.execute("restart");
	assert.equal(result.executionId, "restart-1");
	assert.deepEqual(result.sinks[0]?.value, [1, 2]);
	assert.equal(sourceOpens, 2);
	assert.equal(writes, 2);

	const signalled = new StreamExecutionEnvironment();
	signalled.setRestartStrategy({ maxAttempts: 1, delayMs: 1 });
	let attempts = 0;
	signalled.fromElements(1).sinkTo({
		async write(records) {
			attempts += 1;
			if (attempts === 1) throw new Error("retry with caller signal");
			for await (const _record of records) {
			}
		},
	});
	const callerSignal = new AbortController();
	await signalled.execute("restart-with-signal", {
		signal: callerSignal.signal,
	});
	assert.equal(attempts, 2);
});

test("a job that keeps failing runs maxAttempts restarts and then rejects with the last failure", async () => {
	for (const maxAttempts of [0, 1, 2]) {
		const environment = new StreamExecutionEnvironment();
		environment.setRestartStrategy({ maxAttempts, delayMs: 0 });
		let attempts = 0;
		environment.fromElements(1).sinkTo({
			async write() {
				attempts += 1;
				throw new Error(`attempt ${attempts} failed`);
			},
		});
		// `maxAttempts` counts restarts after the first execution.
		await assert.rejects(environment.execute(`restart-limit-${maxAttempts}`), {
			message: `attempt ${maxAttempts + 1} failed`,
		});
		assert.equal(attempts, maxAttempts + 1);
	}
});

test("abort cancels a retry delay and rejects an already aborted execution", async () => {
	const environment = new StreamExecutionEnvironment();
	environment.setRestartStrategy({ maxAttempts: 2, delayMs: 1_000 });
	const failed = deferred();
	environment
		.fromSource(() => [1])
		.sinkTo({
			async write() {
				failed.resolve();
				throw new Error("retry pause");
			},
		});
	const job = environment.submit("cancel-retry");
	assert.ok(job instanceof RunningStreamJob);
	await failed.promise;
	await new Promise((resolve) => setTimeout(resolve, 20));
	job.cancel(new Error("cancel the retry"));
	await assert.rejects(job.completion, /cancel the retry/u);

	const cancelled = new AbortController();
	cancelled.abort(new Error("already cancelled"));
	const next = new StreamExecutionEnvironment();
	next.fromElements(1).sinkTo(collectSink());
	await assert.rejects(
		next.execute("aborted", { signal: cancelled.signal }),
		/already cancelled/u,
	);

	const submitted = new StreamExecutionEnvironment();
	submitted.fromElements(1).sinkTo(collectSink());
	const submittedAbort = new AbortController();
	submittedAbort.abort(new Error("already cancelled submit"));
	const submittedJob = submitted.submit("aborted-submit", {
		signal: submittedAbort.signal,
	});
	await assert.rejects(submittedJob.completion, /already cancelled submit/u);
});

test("retry delay detects an abort that races with listener registration", async () => {
	const reason = new Error("abort during retry listener registration");
	let registrations = 0;
	let aborted = false;
	const signal = {
		get aborted() {
			return aborted;
		},
		reason,
		throwIfAborted() {
			if (aborted) throw reason;
		},
		addEventListener() {
			registrations += 1;
			if (registrations === 2) aborted = true;
		},
		removeEventListener() {},
	};
	const environment = new StreamExecutionEnvironment();
	environment.setRestartStrategy({ maxAttempts: 1, delayMs: 1_000 });
	environment.fromElements(1).sinkTo({
		async write() {
			throw new Error("start retry");
		},
	});

	await assert.rejects(
		environment.execute("retry-abort-race", { signal }),
		(error) => error === reason,
	);
	assert.equal(registrations, 2);
});

test("execution observes cancellation while installing its abort listener", async () => {
	const reason = new Error("aborted during listener registration");
	const signal = {
		aborted: false,
		reason: undefined,
		throwIfAborted() {
			if (this.aborted) throw this.reason;
		},
		addEventListener(_type, listener) {
			this.aborted = true;
			this.reason = reason;
			listener();
		},
		removeEventListener() {},
	};
	const environment = new StreamExecutionEnvironment();
	let sourceOpened = false;
	environment
		.fromSource(() => {
			sourceOpened = true;
			return [1];
		})
		.sinkTo(collectSink());

	await assert.rejects(
		environment.execute("abort-listener-race", { signal }),
		(error) => error === reason,
	);
	assert.equal(sourceOpened, false);
});

test("running jobs reject savepoint requests without checkpointing and after close", async () => {
	const environment = new StreamExecutionEnvironment();
	const sinkStarted = deferred();
	environment.fromElements(1).sinkTo({
		async write(records, context) {
			for await (const _record of records) {
			}
			sinkStarted.resolve();
			await new Promise((resolve) => {
				context.signal.addEventListener("abort", resolve, { once: true });
			});
			context.signal.throwIfAborted();
		},
	});
	const job = environment.submit("savepoint-request-state");
	await sinkStarted.promise;

	await assert.rejects(job.triggerSavepoint(" "), /path must not be empty/u);
	await assert.rejects(job.triggerSavepoint("point"), /Enable checkpointing/u);
	await assert.rejects(
		environment.createSavepoint("point"),
		/running job handle/u,
	);
	assert.throws(
		() => environment.restoreFromSavepoint("point"),
		/while a job is running/u,
	);
	assert.throws(() => environment.submit("duplicate-job"), /already running/u);
	await assert.rejects(
		environment.execute("duplicate-job"),
		/already running/u,
	);

	job.cancel(new Error("stop savepoint request test"));
	await assert.rejects(job.completion, /stop savepoint request test/u);

	const checkpointed = new StreamExecutionEnvironment();
	checkpointed.enableCheckpointing(60_000);
	const checkpointedSinkStarted = deferred();
	checkpointed.fromElements(1).sinkTo({
		async write(records, context) {
			for await (const _record of records) {
			}
			checkpointedSinkStarted.resolve();
			await new Promise((resolve) => {
				context.signal.addEventListener("abort", resolve, { once: true });
			});
			context.signal.throwIfAborted();
		},
	});
	const checkpointedJob = checkpointed.submit("closed-savepoint-request");
	await checkpointedSinkStarted.promise;
	const pendingSavepoint = checkpointedJob.triggerSavepoint("point");
	checkpointedJob.cancel(new Error("stop checkpointed request test"));
	await assert.rejects(
		checkpointedJob.completion,
		/stop checkpointed request test/u,
	);
	await assert.rejects(
		pendingSavepoint,
		/job ended before another checkpoint/u,
	);
	await assert.rejects(
		checkpointedJob.triggerSavepoint("point"),
		/no longer running/u,
	);
});

test("running savepoint requests surface invalid checkpoint state and storage failures", async () => {
	const checkpointStorage = new MemoryCheckpointStorage();
	const first = new StreamExecutionEnvironment();
	first.enableCheckpointing(10, { storage: checkpointStorage });
	first
		.fromCheckpointableSource(checkpointableValues([1]))
		.sinkTo(collectSink());
	await first.execute("savepoint-invalid-state");
	const saved = await checkpointStorage.load("savepoint-invalid-state");
	assert.ok(saved);
	await checkpointStorage.save({
		...saved,
		states: new Map([...saved.states, ["source:0", 1]]),
	});

	const invalidStateRun = new StreamExecutionEnvironment();
	invalidStateRun.enableCheckpointing(10, { storage: checkpointStorage });
	invalidStateRun
		.fromCheckpointableSource(checkpointableValues([1]))
		.sinkTo(collectSink());
	const invalidStateJob = invalidStateRun.submit("savepoint-invalid-state");
	const invalidStateRequest = invalidStateJob.triggerSavepoint("invalid-state");
	await assert.rejects(invalidStateRequest, /Invalid checkpoint state key/u);
	await invalidStateJob.completion;

	const storageFailure = new Error("savepoint storage failed");
	const failedWriteRun = new StreamExecutionEnvironment();
	failedWriteRun.enableCheckpointing(10);
	failedWriteRun.setSavepointStorage({
		async load() {
			return undefined;
		},
		async save() {
			throw storageFailure;
		},
	});
	failedWriteRun
		.fromCheckpointableSource(checkpointableValues([1]))
		.sinkTo(collectSink());
	const failedWriteJob = failedWriteRun.submit("savepoint-storage-failure");
	const failedWriteRequest = failedWriteJob.triggerSavepoint("failed-write");
	await assert.rejects(failedWriteRequest, (error) => error === storageFailure);
	await failedWriteJob.completion;
});

test("savepoints persist and restore checkpointed source and operator state", async () => {
	const checkpointStorage = new MemoryCheckpointStorage();
	const savepointStorage = new MemorySavepointStorage();
	const first = new StreamExecutionEnvironment();
	first.enableCheckpointing(10, { storage: checkpointStorage });
	first.setSavepointStorage(savepointStorage);
	first
		.fromCheckpointableSource(checkpointableValues([1, 2]))
		.uid("source")
		.map((value) => value + 10)
		.uid("map")
		.sinkTo(collectSink(), "records");
	const initial = await first.execute("savepoint-job");
	assert.deepEqual(
		initial.sinks[0]?.value.map(({ value }) => value),
		[11, 12],
	);
	assert.equal(
		await first.createSavepoint("memory://savepoint", "savepoint-job"),
		"memory://savepoint",
	);
	const saved = await savepointStorage.load("memory://savepoint");
	assert.equal(saved?.checkpointId, 1n);
	assert.deepEqual(
		saved?.operators.map(({ uid }) => uid),
		["source", "map"],
	);

	const restoredStorage = new MemoryCheckpointStorage();
	const restored = new StreamExecutionEnvironment();
	restored.enableCheckpointing(10, { storage: restoredStorage });
	restored.setSavepointStorage(savepointStorage);
	restored.restoreFromSavepoint("memory://savepoint");
	restored
		.fromCheckpointableSource(checkpointableValues([1, 2]))
		.uid("source")
		.map((value) => value + 10)
		.uid("map")
		.sinkTo(collectSink(), "records");
	const replay = await restored.execute("savepoint-job");
	assert.deepEqual(replay.sinks[0]?.value, []);
	assert.equal((await restoredStorage.load("savepoint-job"))?.checkpointId, 2n);
});

test("bounded collection and sequence sources redistribute completed readers on restore", async () => {
	for (const sourceKind of ["collection", "sequence"]) {
		for (const oldParallelism of [1, 5]) {
			const checkpointStorage = new MemoryCheckpointStorage();
			const savepointStorage = new MemorySavepointStorage();
			const createEnvironment = (parallelism) => {
				const environment = new StreamExecutionEnvironment();
				environment.enableCheckpointing(10, { storage: checkpointStorage });
				environment.setSavepointStorage(savepointStorage);
				const source =
					sourceKind === "collection"
						? environment.fromCollection(["a", "b", "c", "d"])
						: environment.fromSequence(1n, 4n);
				source.setParallelism(parallelism).uid(`bounded-${sourceKind}`);
				source.sinkTo(collectSink());
				return environment;
			};

			const initial = createEnvironment(oldParallelism);
			const first = await initial.execute(`rescale-${sourceKind}`);
			assert.equal(first.sinks[0]?.value.length, 4);
			await initial.createSavepoint(
				`memory://${sourceKind}`,
				`rescale-${sourceKind}`,
			);

			if (sourceKind === "sequence" && oldParallelism === 5) {
				const saved = savepointStorage.snapshots.get(`memory://${sourceKind}`);
				const source = saved.operators.find(
					({ uid }) => uid === `bounded-${sourceKind}`,
				);
				for (const [subtaskIndex, state] of source.states) {
					source.states.set(subtaskIndex, {
						...state,
						completed: [
							{ from: 2n, to: 2n },
							{ from: 1n, to: 1n },
							{ from: 1n, to: 1n },
						],
					});
				}
			}

			for (const newParallelism of [1, 3]) {
				const restored = createEnvironment(newParallelism);
				restored.restoreFromSavepoint(`memory://${sourceKind}`);
				const replay = await restored.execute(`rescale-${sourceKind}`);
				assert.deepEqual(replay.sinks[0]?.value, []);
			}
		}
	}
});

test("savepoints preserve stateful sink commit progress", async () => {
	const savepointStorage = new MemorySavepointStorage();
	const makeSink = (restoredProgress) => {
		let committed = 0;
		return {
			name: "Stateful Sink",
			stateKey: "sink:progress",
			restoreState(context) {
				committed = context.restoredState.get("sink:progress")?.committed ?? 0;
				restoredProgress.push(committed);
				return { committed };
			},
			prepareCheckpoint() {
				return { committed: committed + 1 };
			},
			commitCheckpoint(_barrier, state) {
				committed = state.committed;
				return { committed };
			},
			async write(records) {
				const values = [];
				for await (const record of records) values.push(record.value);
				return values;
			},
		};
	};

	const first = new StreamExecutionEnvironment();
	first.enableCheckpointing(10);
	first.setSavepointStorage(savepointStorage);
	first
		.fromCheckpointableSource(checkpointableValues([1]))
		.uid("sink-savepoint-source")
		.sinkTo(makeSink([]), "Stateful Sink");
	await first.execute("sink-savepoint");
	await first.createSavepoint("memory://sink-savepoint", "sink-savepoint");
	assert.deepEqual(
		(await savepointStorage.load("memory://sink-savepoint"))?.sinkStates,
		new Map([["sink:progress", { committed: 1 }]]),
	);

	const observedProgress = [];
	const restored = new StreamExecutionEnvironment();
	restored.enableCheckpointing(10);
	restored.setSavepointStorage(savepointStorage);
	restored.restoreFromSavepoint("memory://sink-savepoint");
	restored
		.fromCheckpointableSource(checkpointableValues([1]))
		.uid("sink-savepoint-source")
		.sinkTo(makeSink(observedProgress), "Stateful Sink");
	await restored.execute("sink-savepoint");
	assert.deepEqual(observedProgress, [1]);
});

test("parallel sink checkpoints aggregate writer state and savepoints can rescale it", async () => {
	const savepointStorage = new MemorySavepointStorage();
	const first = new StreamExecutionEnvironment();
	first.enableCheckpointing(10);
	first.setSavepointStorage(savepointStorage);
	const firstWriterStates = [];
	const createParallelSink = (
		_parallelism,
		restoredWriterStates,
		rescaleCalls,
	) => ({
		name: "Parallel Stateful Sink",
		stateKey: "sink:parallel-progress",
		createWriter(context) {
			const writerIndex = context.subtaskIndex;
			let written = 0;
			return {
				restoreState(writerContext) {
					const state = writerContext.restoredState.get(
						"sink:parallel-progress",
					);
					restoredWriterStates.push({ writerIndex, state });
					written = state?.written ?? 0;
					return state;
				},
				prepareCheckpoint() {
					return { writerIndex, written };
				},
				commitCheckpoint(_barrier, committable) {
					return { writerIndex, written: committable.written };
				},
				async write(records) {
					let count = 0;
					for await (const _record of records) {
						count += 1;
						written += 1;
					}
					return count;
				},
			};
		},
		rescaleState(oldParallelism, newParallelism, states, context) {
			assert.ok(context.getMetricGroup());
			rescaleCalls.push({
				oldParallelism,
				newParallelism,
				states: new Map(states),
			});
			const written = [...states.values()].reduce(
				(total, state) => total + state.written,
				0,
			);
			return new Map(
				Array.from({ length: newParallelism }, (_, writerIndex) => [
					writerIndex,
					{ writerIndex, written },
				]),
			);
		},
	});
	first
		.fromCheckpointableSource(checkpointableValues([1, 2, 3, 4]))
		.uid("parallel-sink-source")
		.sinkTo(createParallelSink(2, firstWriterStates, []))
		.setParallelism(2);
	await first.execute("parallel-sink-savepoint");
	await first.createSavepoint(
		"memory://parallel-sink-savepoint",
		"parallel-sink-savepoint",
	);
	const saved = await savepointStorage.load("memory://parallel-sink-savepoint");
	const savedSinkState = saved?.sinkStates.get("sink:parallel-progress");
	assert.equal(savedSinkState?.parallelism, 2);
	assert.deepEqual([...(savedSinkState?.writers.keys() ?? [])], [0, 1]);
	assert.deepEqual(
		[...savedSinkState.writers.values()].map(({ written }) => written),
		[2, 2],
	);

	const restoredWriterStates = [];
	const rescaleCalls = [];
	const restored = new StreamExecutionEnvironment();
	restored.enableCheckpointing(10);
	restored.setSavepointStorage(savepointStorage);
	restored.restoreFromSavepoint("memory://parallel-sink-savepoint");
	restored
		.fromCheckpointableSource(checkpointableValues([1, 2, 3, 4]))
		.uid("parallel-sink-source")
		.sinkTo(createParallelSink(3, restoredWriterStates, rescaleCalls))
		.setParallelism(3);
	await restored.execute("parallel-sink-savepoint");
	assert.equal(rescaleCalls.length, 1);
	assert.equal(rescaleCalls[0]?.oldParallelism, 2);
	assert.equal(rescaleCalls[0]?.newParallelism, 3);
	assert.deepEqual(
		restoredWriterStates.map(({ writerIndex, state }) => [
			writerIndex,
			state.written,
		]),
		[
			[0, 4],
			[1, 4],
			[2, 4],
		],
	);
});

test("savepoint restore can skip parallel sink state when its writer count changes", async () => {
	const savepointStorage = new MemorySavepointStorage();
	const stateKey = "sink:parallel-without-rescaler";
	const createSink = (_parallelism, observedWriterState = []) => ({
		stateKey,
		createWriter(_context) {
			return {
				open(writerContext) {
					observedWriterState.push([
						writerContext.subtaskIndex,
						writerContext.restoredState.get(stateKey),
					]);
				},
				async write(records) {
					const values = [];
					for await (const record of records) values.push(record.value);
					return values;
				},
			};
		},
	});

	const first = new StreamExecutionEnvironment();
	first.enableCheckpointing(10);
	first.setSavepointStorage(savepointStorage);
	first
		.fromCheckpointableSource(checkpointableValues([1]))
		.uid("parallel-sink-without-rescaler-source")
		.sinkTo(createSink(1))
		.setParallelism(1);
	await first.execute("parallel-sink-without-rescaler");
	await first.createSavepoint(
		"memory://parallel-sink-without-rescaler",
		"parallel-sink-without-rescaler",
	);

	const restoredStates = [];
	const restored = new StreamExecutionEnvironment();
	restored.enableCheckpointing(10);
	restored.setSavepointStorage(savepointStorage);
	restored.restoreFromSavepoint("memory://parallel-sink-without-rescaler", {
		allowNonRestoredState: true,
	});
	restored
		.fromCheckpointableSource(checkpointableValues([1]))
		.uid("parallel-sink-without-rescaler-source")
		.sinkTo(createSink(2, restoredStates))
		.setParallelism(2);
	await restored.execute("parallel-sink-without-rescaler");
	assert.deepEqual(restoredStates, [
		[0, undefined],
		[1, undefined],
	]);

	const strict = new StreamExecutionEnvironment();
	strict.enableCheckpointing(10);
	strict.setSavepointStorage(savepointStorage);
	strict.restoreFromSavepoint("memory://parallel-sink-without-rescaler");
	strict
		.fromCheckpointableSource(checkpointableValues([1]))
		.uid("parallel-sink-without-rescaler-source")
		.sinkTo(createSink(2))
		.setParallelism(2);
	await assert.rejects(
		strict.execute("parallel-sink-without-rescaler"),
		/does not support state redistribution/u,
	);
});

test("savepoint restore redistributes keyed reduce state across parallelism changes", async () => {
	const checkpointStorage = new MemoryCheckpointStorage();
	const savepointStorage = new MemorySavepointStorage();
	const receivedTwoRows = deferred();
	const source = (values, pauseAfterRecords) => {
		let position = 0;
		return {
			supportsRestore: true,
			openWithCheckpoints(context) {
				return (async function* () {
					yield { kind: "checkpoint" };
					while (position < values.length) {
						const value = values[position++];
						yield { kind: "record", value };
						yield { kind: "checkpoint" };
						if (position === pauseAfterRecords) {
							await new Promise((resolve) => {
								context.signal.addEventListener("abort", resolve, {
									once: true,
								});
							});
						}
					}
				})();
			},
			snapshotState() {
				return position;
			},
			restoreState(state) {
				position = state === undefined ? 0 : state;
			},
		};
	};
	const values = [
		{ key: "a", amount: 2 },
		{ key: "a", amount: 3 },
		{ key: "a", amount: 3 },
	];
	const first = new StreamExecutionEnvironment();
	first.enableCheckpointing(10, { storage: checkpointStorage });
	first.setSavepointStorage(savepointStorage);
	first
		.fromCheckpointableSource(source(values, 2))
		.uid("source")
		.keyBy(({ key }) => key)
		.setParallelism(1)
		.reduce((previous, current) => ({
			key: previous.key,
			amount: previous.amount + current.amount,
		}))
		.uid("keyed-reduce")
		.sinkTo(
			{
				async write(records) {
					let count = 0;
					for await (const _record of records) {
						count += 1;
						if (count === 2) receivedTwoRows.resolve();
					}
				},
			},
			"records",
		);
	const running = first.submit("rescaled-savepoint");

	await receivedTwoRows.promise;
	assert.equal(
		await running.triggerSavepoint("memory://rescaled-savepoint"),
		"memory://rescaled-savepoint",
	);
	const saved = await savepointStorage.load("memory://rescaled-savepoint");
	const keyedState = saved?.operators.find(({ uid }) => uid === "keyed-reduce");
	assert.equal(keyedState?.parallelism, 1);
	assert.equal(keyedState?.states.get(undefined)?.size, 1);
	running.cancel(new Error("savepoint captured"));
	await assert.rejects(running.completion, /savepoint captured/u);

	const restoredStorage = new MemoryCheckpointStorage();
	const restored = new StreamExecutionEnvironment();
	restored.enableCheckpointing(10, { storage: restoredStorage });
	restored.setSavepointStorage(savepointStorage);
	restored.restoreFromSavepoint("memory://rescaled-savepoint");
	restored
		.fromCheckpointableSource(source(values))
		.uid("source")
		.keyBy(({ key }) => key)
		.setParallelism(2)
		.reduce((previous, current) => ({
			key: previous.key,
			amount: previous.amount + current.amount,
		}))
		.uid("keyed-reduce")
		.sinkTo(collectSink(), "records");

	const result = await restored.execute("rescaled-savepoint");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value.amount),
		[8],
	);
	assert.equal(
		(await restoredStorage.load("rescaled-savepoint"))?.checkpointId,
		saved?.checkpointId + 1n,
	);
});

test("savepoint restore redistributes rich operator list state", async () => {
	const checkpointStorage = new MemoryCheckpointStorage();
	const savepointStorage = new MemorySavepointStorage();
	const sourcePaused = deferred();
	const firstOutput = deferred();
	const source = (values, pauseAfterRecords) => {
		let position = 0;
		return {
			supportsRestore: true,
			openWithCheckpoints(context) {
				return (async function* () {
					yield { kind: "checkpoint" };
					while (position < values.length) {
						const value = values[position++];
						yield { kind: "record", value };
						yield { kind: "checkpoint" };
						if (position === pauseAfterRecords) {
							sourcePaused.resolve();
							await new Promise((resolve) => {
								context.signal.addEventListener("abort", resolve, {
									once: true,
								});
							});
						}
					}
				})();
			},
			snapshotState() {
				return position;
			},
			restoreState(state) {
				position = state === undefined ? 0 : state;
			},
		};
	};
	const seenDescriptor = new ListStateDescriptor("seen-values");
	const configure = (environment, parallelism, pauseAfterRecords) => {
		environment
			.fromCheckpointableSource(source([1, 2], pauseAfterRecords))
			.uid("rich-source")
			.mapRich(() => {
				let seen;
				let subtaskIndex;
				return {
					open(context) {
						seen = context.getListState(seenDescriptor);
						subtaskIndex = context.subtaskIndex;
					},
					map(value) {
						seen.add(value);
						return {
							value,
							seen: [...seen.get()],
							subtaskIndex,
						};
					},
				};
			})
			.uid("rich-list-state")
			.setParallelism(parallelism)
			.sinkTo(
				{
					async write(records) {
						const values = [];
						for await (const record of records) {
							values.push(record.value);
							if (record.value.value === 1) firstOutput.resolve();
						}
						return values;
					},
				},
				"records",
			);
	};

	const first = new StreamExecutionEnvironment();
	first.enableCheckpointing(10, { storage: checkpointStorage });
	first.setSavepointStorage(savepointStorage);
	configure(first, 1, 1);
	const running = first.submit("rescaled-rich-list-state");
	await Promise.all([sourcePaused.promise, firstOutput.promise]);
	await running.triggerSavepoint("memory://rescaled-rich-list-state");
	const saved = await savepointStorage.load(
		"memory://rescaled-rich-list-state",
	);
	const operator = saved?.operators.find(
		({ uid }) => uid === "rich-list-state",
	);
	const operatorSnapshot = operator?.states.get(undefined);
	assert.deepEqual(
		operatorSnapshot?.entries.get("undefined")?.values.get("seen-values"),
		[1],
	);
	running.cancel(new Error("rich operator savepoint captured"));
	await assert.rejects(running.completion, /rich operator savepoint captured/u);

	const restored = new StreamExecutionEnvironment();
	restored.enableCheckpointing(10, { storage: new MemoryCheckpointStorage() });
	restored.setSavepointStorage(savepointStorage);
	restored.restoreFromSavepoint("memory://rescaled-rich-list-state");
	configure(restored, 2);
	const result = await restored.execute("rescaled-rich-list-state");
	assert.deepEqual(result.sinks[0]?.value, [
		{ value: 2, seen: [1, 2], subtaskIndex: 0 },
	]);
});

test("savepoint restore redistributes pending event-time windows across parallelism changes", async () => {
	const checkpointStorage = new MemoryCheckpointStorage();
	const savepointStorage = new MemorySavepointStorage();
	const sourcePaused = deferred();
	const source = (values, pauseAfterRecords) => {
		let position = 0;
		return {
			supportsRestore: true,
			openWithCheckpoints(context) {
				return (async function* () {
					yield { kind: "checkpoint" };
					while (position < values.length) {
						const value = values[position++];
						yield { kind: "record", value };
						yield { kind: "checkpoint" };
						if (position === pauseAfterRecords) {
							sourcePaused.resolve();
							await new Promise((resolve) => {
								context.signal.addEventListener("abort", resolve, {
									once: true,
								});
							});
						}
					}
				})();
			},
			snapshotState() {
				return position;
			},
			restoreState(state) {
				position = state === undefined ? 0 : state;
			},
		};
	};
	const values = [
		{ key: "a", time: 1, value: 2 },
		{ key: "a", time: 2, value: 3 },
	];
	const configure = (environment, parallelism, pauseAfterRecords) =>
		environment
			.fromCheckpointableSource(source(values, pauseAfterRecords))
			.uid("source")
			.assignTimestamps(({ time }) => time)
			.uid("timestamps")
			.withWatermarks(WatermarkStrategy.forBoundedOutOfOrderness(100))
			.uid("watermarks")
			.keyBy(({ key }) => key)
			.windowTumbling(10)
			.setParallelism(parallelism)
			.reduce((previous, current) => ({
				// biome-ignore lint/performance/noAccumulatingSpread: a keyed stream reduce, not Array#reduce.
				...previous,
				value: previous.value + current.value,
			}))
			.uid("window-reduce")
			.sinkTo(collectSink(), "windows");

	const first = new StreamExecutionEnvironment();
	first.enableCheckpointing(10, { storage: checkpointStorage });
	first.setSavepointStorage(savepointStorage);
	configure(first, 1, 1);
	const running = first.submit("rescaled-window-savepoint");

	await sourcePaused.promise;
	assert.equal(
		await running.triggerSavepoint("memory://rescaled-window"),
		"memory://rescaled-window",
	);
	const saved = await savepointStorage.load("memory://rescaled-window");
	const windowState = saved?.operators.find(
		({ uid }) => uid === "window-reduce",
	);
	const savedSubtask = windowState?.states.get(undefined);
	assert.equal(windowState?.parallelism, 1);
	assert.equal(savedSubtask?.windows.size, 1);
	running.cancel(new Error("window savepoint captured"));
	await assert.rejects(running.completion, /window savepoint captured/u);

	const restored = new StreamExecutionEnvironment();
	restored.enableCheckpointing(10, { storage: new MemoryCheckpointStorage() });
	restored.setSavepointStorage(savepointStorage);
	restored.restoreFromSavepoint("memory://rescaled-window");
	configure(restored, 2);

	const result = await restored.execute("rescaled-window-savepoint");
	assert.deepEqual(
		result.sinks[0]?.value.map(({ value }) => value.value),
		[5],
	);
});

test("savepoint restore validates keyed operator max parallelism and can skip its state", async () => {
	const savepointStorage = new MemorySavepointStorage();
	const sourceCheckpointStorage = new MemoryCheckpointStorage();
	const configure = (environment, maxParallelism) => {
		environment
			.fromElements({ key: "a", value: 1 })
			.keyBy(({ key }) => key)
			.reduce((previous, current) => ({
				// biome-ignore lint/performance/noAccumulatingSpread: a keyed stream reduce, not Array#reduce.
				...previous,
				value: previous.value + current.value,
			}))
			.uid("stable-keyed-reduce")
			.setMaxParallelism(maxParallelism)
			.sinkTo(collectSink(), "records");
	};

	const initial = new StreamExecutionEnvironment();
	initial.enableCheckpointing(10, { storage: sourceCheckpointStorage });
	initial.setSavepointStorage(savepointStorage);
	configure(initial, 4);
	await initial.execute("max-parallelism-savepoint");
	await initial.createSavepoint(
		"memory://max-parallelism",
		"max-parallelism-savepoint",
	);

	const strict = new StreamExecutionEnvironment();
	strict.enableCheckpointing(10);
	strict.setSavepointStorage(savepointStorage);
	strict.restoreFromSavepoint("memory://max-parallelism");
	configure(strict, 8);
	await assert.rejects(
		strict.execute("max-parallelism-savepoint"),
		/uses max parallelism 4; this graph uses 8/u,
	);

	const compatible = new StreamExecutionEnvironment();
	compatible.enableCheckpointing(10);
	compatible.setSavepointStorage(savepointStorage);
	compatible.restoreFromSavepoint("memory://max-parallelism", {
		allowNonRestoredState: true,
	});
	configure(compatible, 8);
	const result = await compatible.execute("max-parallelism-savepoint");
	assert.deepEqual(result.sinks[0]?.value, []);
});

test("savepoint restoration handles unsupported and invalid operator rescalers", async () => {
	const savepointStorage = new MemorySavepointStorage();
	const configure = (environment, rescaleState, parallelism = 1) => {
		const source = environment.fromElements({ key: "a" });
		const nodeId = environment.graph.addTransform(
			source.nodeId,
			"custom-state",
			async function* (input) {
				yield* input;
			},
			{ parallelizable: true, rescaleState },
		);
		environment.graph.setUid(nodeId, "custom-state");
		environment.graph.markNodeKeyedStateful(nodeId);
		environment.graph.setParallelism(nodeId, parallelism);
		environment.stream(nodeId).sinkTo(collectSink(), "records");
	};

	const initial = new StreamExecutionEnvironment();
	initial.enableCheckpointing(10);
	initial.setSavepointStorage(savepointStorage);
	configure(initial, ({ states }) => states);
	await initial.execute("operator-rescaler-savepoint");
	await initial.createSavepoint(
		"memory://operator-rescaler",
		"operator-rescaler-savepoint",
	);
	const saved = savepointStorage.snapshots.get("memory://operator-rescaler");
	const operator = saved?.operators.find(({ uid }) => uid === "custom-state");
	assert.ok(operator);
	operator.states = new Map([[undefined, { value: "state" }]]);

	const compatible = new StreamExecutionEnvironment();
	compatible.enableCheckpointing(10);
	compatible.setSavepointStorage(savepointStorage);
	compatible.restoreFromSavepoint("memory://operator-rescaler", {
		allowNonRestoredState: true,
	});
	configure(
		compatible,
		() => {
			throw new UnsupportedOperatorStateRedistributionError("state", "value");
		},
		2,
	);
	assert.deepEqual(
		(await compatible.execute("operator-rescaler-savepoint")).sinks[0]?.value,
		[],
	);

	const invalid = new StreamExecutionEnvironment();
	invalid.enableCheckpointing(10);
	invalid.setSavepointStorage(savepointStorage);
	invalid.restoreFromSavepoint("memory://operator-rescaler");
	configure(invalid, () => new Map([[2, { value: "state" }]]), 2);
	await assert.rejects(
		invalid.execute("operator-rescaler-savepoint"),
		/State rescaler for operator UID custom-state returned invalid subtask index 2/u,
	);

	const unsupportedType = new StreamExecutionEnvironment();
	unsupportedType.enableCheckpointing(10);
	unsupportedType.setSavepointStorage(savepointStorage);
	unsupportedType.restoreFromSavepoint("memory://operator-rescaler", {
		allowNonRestoredState: true,
	});
	configure(
		unsupportedType,
		() => {
			throw new Error("unexpected state redistribution failure");
		},
		2,
	);
	await assert.rejects(
		unsupportedType.execute("operator-rescaler-savepoint"),
		/unexpected state redistribution failure/u,
	);

	const checkpoints = new MemoryCheckpointStorage();
	const legacy = new StreamExecutionEnvironment();
	legacy.enableCheckpointing(10, { storage: checkpoints });
	configure(legacy, () => new Map([[2, { value: "legacy" }]]));
	await checkpoints.save({
		jobName: "legacy-rescaler",
		graphSignature: legacyCheckpointSignature(legacy, "v8"),
		checkpointId: 1n,
		states: new Map([["operator:2", { value: "legacy" }]]),
		pendingSinkCommits: new Map(),
	});
	await assert.rejects(
		legacy.execute("legacy-rescaler"),
		/State rescaler for operator UID custom-state returned invalid subtask index 2/u,
	);
});

test("savepoint configuration reports missing checkpoints, paths, and pending commits", async () => {
	const environment = new StreamExecutionEnvironment();
	await assert.rejects(
		environment.createSavepoint("point"),
		/no completed checkpoint/u,
	);
	assert.throws(
		() => environment.restoreFromSavepoint("  "),
		/path must not be empty/u,
	);

	const storage = new MemoryCheckpointStorage();
	const pending = new StreamExecutionEnvironment();
	pending.enableCheckpointing(10, { storage });
	await storage.save({
		jobName: "pending",
		graphSignature: "graph-v1",
		checkpointId: 1n,
		states: new Map(),
		pendingSinkCommits: new Map([[1, "commit"]]),
	});
	await assert.rejects(
		pending.createSavepoint("point", "pending"),
		/pending sink commits/u,
	);
	assert.throws(
		() => pending.setRestartStrategy({ maxAttempts: 1.5, delayMs: 0 }),
		RangeError,
	);
	assert.throws(
		() => pending.setRestartStrategy({ maxAttempts: 1, delayMs: -1 }),
		RangeError,
	);
});

test("savepoint restore validates operator identity and can skip unmatched state", async () => {
	const makeSavepoint = (operators, sinkStates = new Map()) => ({
		jobName: "restore-validation",
		graphSignature: "older-graph",
		topologySignature: "older-topology",
		checkpointId: 1n,
		operators,
		sinkStates,
	});
	const savedOperator = (uid, kind = "operator", options = {}) => ({
		uid,
		uidIsExplicit: options.explicit ?? true,
		kind,
		parallelism: options.parallelism ?? 1,
		states: new Map([[undefined, { saved: true }]]),
	});
	const savepointStorage = new MemorySavepointStorage();

	const generated = new StreamExecutionEnvironment();
	generated.enableCheckpointing(10);
	generated.setSavepointStorage(savepointStorage);
	savepointStorage.snapshots.set(
		"generated",
		makeSavepoint(
			[savedOperator("old-generated", "operator", { explicit: false })],
			new Map([["orphan-sink", { saved: true }]]),
		),
	);
	generated.restoreFromSavepoint("generated");
	generated.fromElements(1).sinkTo(collectSink());
	await assert.rejects(
		generated.execute("restore-validation"),
		/uses a generated UID/u,
	);

	const compatible = new StreamExecutionEnvironment();
	compatible.enableCheckpointing(10);
	compatible.setSavepointStorage(savepointStorage);
	compatible.restoreFromSavepoint("generated", { allowNonRestoredState: true });
	compatible.fromElements(1).sinkTo(collectSink());
	assert.deepEqual(
		(await compatible.execute("restore-validation")).sinks[0]?.value.map(
			({ value }) => value,
		),
		[1],
	);

	for (const [name, saved, configure, expected] of [
		[
			"missing-explicit",
			makeSavepoint([savedOperator("removed-operator")]),
			(environment) => {
				environment.fromElements(1).sinkTo(collectSink());
			},
			/has no matching operator/u,
		],
		[
			"kind-change",
			makeSavepoint([savedOperator("stable-source", "operator")]),
			(environment) => {
				environment.fromElements(1).uid("stable-source").sinkTo(collectSink());
			},
			/changed from operator to source/u,
		],
		[
			"parallelism-change",
			makeSavepoint([
				savedOperator("stable-map", "operator", { parallelism: 1 }),
			]),
			(environment) => {
				environment
					.fromElements(1)
					.map((value) => value)
					.uid("stable-map")
					.setParallelism(2)
					.sinkTo(collectSink());
			},
			/does not support state redistribution/u,
		],
	]) {
		savepointStorage.snapshots.set(name, saved);
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(10);
		environment.setSavepointStorage(savepointStorage);
		environment.restoreFromSavepoint(name);
		configure(environment);
		await assert.rejects(environment.execute("restore-validation"), expected);
	}

	const orphanSink = new StreamExecutionEnvironment();
	orphanSink.enableCheckpointing(10);
	orphanSink.setSavepointStorage(savepointStorage);
	savepointStorage.snapshots.set(
		"orphan-sink",
		makeSavepoint([], new Map([["removed-sink", { saved: true }]])),
	);
	orphanSink.restoreFromSavepoint("orphan-sink");
	orphanSink.fromElements(1).sinkTo(collectSink());
	await assert.rejects(
		orphanSink.execute("orphan-sink-state"),
		/has no matching sink/u,
	);

	const skippedParallelism = new StreamExecutionEnvironment();
	skippedParallelism.enableCheckpointing(10);
	skippedParallelism.setSavepointStorage(savepointStorage);
	savepointStorage.snapshots.set(
		"skipped-parallelism",
		makeSavepoint([
			savedOperator("stable-map", "operator", { parallelism: 1 }),
		]),
	);
	skippedParallelism.restoreFromSavepoint("skipped-parallelism", {
		allowNonRestoredState: true,
	});
	skippedParallelism
		.fromElements(1)
		.map((value) => value)
		.uid("stable-map")
		.setParallelism(2)
		.sinkTo(collectSink());
	assert.deepEqual(
		(
			await skippedParallelism.execute("skipped-parallelism")
		).sinks[0]?.value.map(({ value }) => value),
		[1],
	);

	const emptyOrphans = new StreamExecutionEnvironment();
	emptyOrphans.enableCheckpointing(10);
	emptyOrphans.setSavepointStorage(savepointStorage);
	savepointStorage.snapshots.set(
		"empty-orphans",
		makeSavepoint([
			{ ...savedOperator("removed-operator"), states: new Map() },
			{ ...savedOperator("stable-source", "operator"), states: new Map() },
		]),
	);
	emptyOrphans.restoreFromSavepoint("empty-orphans");
	emptyOrphans.fromElements(1).uid("stable-source").sinkTo(collectSink());
	assert.deepEqual(
		(await emptyOrphans.execute("empty-orphans")).sinks[0]?.value.map(
			({ value }) => value,
		),
		[1],
	);
});

test("savepoint restore rejects missing files and checkpoint export rejects graph mismatch", async () => {
	const savepointStorage = new MemorySavepointStorage();
	const missing = new StreamExecutionEnvironment();
	missing.enableCheckpointing(10);
	missing.setSavepointStorage(savepointStorage);
	missing.restoreFromSavepoint("not-here");
	missing.fromElements(1).sinkTo(collectSink());
	await assert.rejects(missing.execute("missing-savepoint"), /does not exist/u);

	const checkpointStorage = new MemoryCheckpointStorage();
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(10, { storage: checkpointStorage });
	environment.fromElements(1).sinkTo(collectSink());
	await environment.execute("export-mismatch");
	const saved = await checkpointStorage.load("export-mismatch");
	assert.ok(saved);
	await checkpointStorage.save({ ...saved, graphSignature: "different-graph" });
	await assert.rejects(
		environment.createSavepoint("memory://mismatch", "export-mismatch"),
		/does not match the current graph/u,
	);

	for (const [stateKey, expected] of [
		["operator:0", /Invalid checkpoint state key/u],
		["operator:1:9007199254740993", /Invalid checkpoint state key/u],
		["operator:999", /has no matching graph operator/u],
	]) {
		await checkpointStorage.save({
			...saved,
			states: new Map([[stateKey, { state: true }]]),
		});
		await assert.rejects(
			environment.createSavepoint("memory://invalid", "export-mismatch"),
			expected,
		);
	}
});
