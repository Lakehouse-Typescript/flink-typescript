import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FileCheckpointStorage,
	FileSpillStateBackend,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
	WatermarkStrategy,
} from "../dist/index.js";
import { submitWorkerGroup } from "../dist/worker.js";
import {
	positionSource,
	sleep,
	transactionalSink,
} from "./checkpoint-regression-helpers.mjs";

const range = (length) => Array.from({ length }, (_, index) => index);
const sorted = (values) => [...values].sort((a, b) => a - b);

test("a late source read cannot advance a restored cursor", async () => {
	const { promise, resolve } = Promise.withResolvers();
	const source = positionSource(4, () => promise);
	const oldRead = source.open().next();
	source.restoreState(2);
	const restarted = source.open();
	resolve();
	await oldRead;
	assert.equal(source.snapshotState(), 2);
	assert.equal((await restarted.next()).value, 2);
	await restarted.return();
});

async function withDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-checkpoint-fix-"));
	try {
		return await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

/** Runs `action` with environment variables that worker processes inherit. */
async function withEnvironment(variables, action) {
	const previous = Object.keys(variables).map((name) => [
		name,
		process.env[name],
	]);
	Object.assign(process.env, variables);
	try {
		return await action();
	} finally {
		for (const [name, value] of previous) {
			if (value === undefined) delete process.env[name];
			else process.env[name] = value;
		}
	}
}

test("an expired final checkpoint keeps the records staged at the end of input", async () => {
	const committed = [];
	let stalled = false;
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 20,
		checkpointTimeoutMs: 100,
		tolerableCheckpointFailures: 100,
	});
	env
		.fromSource(
			positionSource(100, () => sleep(1)),
			"numbers",
		)
		.sinkTo(
			transactionalSink(committed, async (_barrier, staged) => {
				if (!staged.includes(99) || stalled) return;
				stalled = true;
				await sleep(250);
			}),
		);
	await env.execute();
	assert.equal(stalled, true);
	assert.deepEqual(committed, range(100));
});

test("a source that ended in an expired checkpoint does not start over after a failure", async () => {
	const first = [];
	const second = [];
	let stalled = false;
	let failed = false;
	const env = new StreamExecutionEnvironment()
		.enableCheckpointing({
			intervalMs: 20,
			checkpointTimeoutMs: 150,
			tolerableCheckpointFailures: 100,
		})
		.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	env
		.fromSource(
			positionSource(10, () => sleep(3)),
			"short",
		)
		.uid("short")
		.sinkTo(
			transactionalSink(
				first,
				async (_barrier, staged) => {
					if (!staged.includes(9) || stalled) return;
					stalled = true;
					await sleep(300);
				},
				"first",
			),
		);
	env
		.fromSource(
			positionSource(100, async (position) => {
				await sleep(10);
				if (position !== 80 || failed) return;
				failed = true;
				throw new Error("fail once");
			}),
			"long",
		)
		.uid("long")
		.sinkTo(transactionalSink(second, undefined, "second"));
	await env.execute();
	assert.equal(failed, true);
	assert.deepEqual(first, range(10));
	assert.deepEqual(second, range(100));
});

test("a union keeps running when one input is late for an expired checkpoint", async () => {
	const committed = [];
	let slow = true;
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 30,
		checkpointTimeoutMs: 100,
		tolerableCheckpointFailures: 100,
		minPauseBetweenCheckpointsMs: 0,
	});
	const first = env.fromSource(
		positionSource(100, () => sleep(5)),
		"first",
	);
	const second = env.fromSource(
		positionSource(100, () => sleep(5)),
		"second",
	);
	first
		.union(
			second.map(async (value) => {
				if (value === 20 && slow) {
					slow = false;
					await sleep(400);
				}
				return value + 100;
			}),
		)
		.sinkTo(transactionalSink(committed));
	await env.execute();
	assert.deepEqual(sorted(committed), range(200));
});

for (const restart of [false, true]) {
	test(`streamed state of an ended union input is stored in later checkpoints${restart ? " and restored" : ""}`, async () => {
		await withDirectory(async (directory) => {
			const total = new ValueStateDescriptor("total");
			const output = [];
			let failed = false;
			const env = new StreamExecutionEnvironment()
				.enableCheckpointing({
					intervalMs: 40,
					storage: new FileCheckpointStorage(join(directory, "checkpoints"), {
						streamSpillStates: true,
					}),
				})
				.setStateBackend(
					new FileSpillStateBackend({ directory: join(directory, "state") }),
				);
			if (restart) env.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
			const counted = (length, delayMs, name) =>
				env
					.fromSource(
						positionSource(length, () => sleep(delayMs)),
						name,
					)
					.uid(name)
					.keyBy((value) => value % 5)
					.process(() => {
						let state;
						return {
							open(context) {
								state = context.getState(total);
							},
							async processElement(value, _context, out) {
								const count = ((await state.value()) ?? 0) + 1;
								await state.update(count);
								out.collect({ name, value, count });
							},
						};
					})
					.uid(`${name}-counts`);
			const records = counted(60, 1, "short").union(
				counted(200, 3, "long").map((record) => {
					if (restart && record.value === 150 && !failed) {
						failed = true;
						throw new Error("fail once");
					}
					return record;
				}),
			);
			if (restart) records.sinkTo(transactionalSink(output));
			else {
				records.forEach((record) => {
					output.push(record);
				});
			}
			await env.execute();
			assert.equal(failed, restart);
			assert.equal(output.length, 260);
			assert.deepEqual(
				output.filter(
					({ value, count }) => count !== Math.floor(value / 5) + 1,
				),
				[],
			);
		});
	});
}

test("watermark alignment does not block checkpoints of a paused source", async () => {
	for (const chained of [false, true]) {
		const env = new StreamExecutionEnvironment()
			.setAutoWatermarkInterval(5)
			.enableCheckpointing({ intervalMs: 50, checkpointTimeoutMs: 5_000 });
		const strategy = WatermarkStrategy.forMonotonousTimestamps()
			.withTimestampAssigner((timestamp) => timestamp)
			.withWatermarkAlignment("group", 50, 5);
		const counts = { fast: 0, slow: 0 };
		const add = (name, timestamps, delayMs) => {
			const source = positionSource(timestamps.length, () =>
				delayMs ? sleep(delayMs) : undefined,
			);
			const stream = chained
				? env
						.fromSource(source, name)
						.withWatermarks(
							strategy.withTimestampAssigner((index) => timestamps[index]),
						)
				: env.fromSource(
						source,
						strategy.withTimestampAssigner((index) => timestamps[index]),
						name,
					);
			stream.forEach(() => {
				counts[name] += 1;
			});
		};
		add("fast", range(1_000), 0);
		add(
			"slow",
			range(100).map((index) => index * 10),
			3,
		);
		await env.execute();
		assert.deepEqual(counts, { fast: 1_000, slow: 100 }, `chained: ${chained}`);
	}
});

test("parallel aligned watermark generators finish while checkpoints run", async () => {
	const env = new StreamExecutionEnvironment()
		.setAutoWatermarkInterval(2)
		.enableCheckpointing(5);
	const strategy = WatermarkStrategy.forMonotonousTimestamps()
		.withTimestampAssigner((timestamp) => timestamp)
		.withWatermarkAlignment("group", 50, 5);
	let fast = 0;
	let slow = 0;
	env
		.fromCollection(range(800))
		.map(async (timestamp) => {
			if (timestamp % 10 === 0) await sleep(0);
			return timestamp;
		})
		.withWatermarks(strategy)
		.setParallelism(3)
		.forEach(() => {
			fast += 1;
		});
	env
		.fromCollection(range(80).map((index) => index * 10))
		.map(async (timestamp) => {
			await sleep(3);
			return timestamp;
		})
		.withWatermarks(strategy)
		.forEach(() => {
			slow += 1;
		});
	await env.execute();
	assert.deepEqual({ fast, slow }, { fast: 800, slow: 80 });
});

test("records of a key keep their order on the way to a parallel reduce", async () => {
	await withDirectory(async (directory) => {
		const output = join(directory, "latest.json");
		await withEnvironment(
			{ FLINK_TYPESCRIPT_REGRESSION_OUTPUT: output },
			async () => {
				const job = new URL(
					"./worker-fixture-key-order-job.mjs",
					import.meta.url,
				);
				const { createStreamExecutionEnvironment } = await import(job);
				const expected = Object.fromEntries(
					range(7).map((key) => [
						key,
						range(200).findLast((value) => value % 7 === key),
					]),
				);
				await createStreamExecutionEnvironment().execute();
				assert.deepEqual(JSON.parse(await readFile(output, "utf8")), expected);
				await submitWorkerGroup(job, [
					{ id: "first", slots: 4 },
					{ id: "second", slots: 4 },
				]).completion;
				assert.deepEqual(JSON.parse(await readFile(output, "utf8")), expected);
			},
		);
	});
});

test("a follower's final checkpoint does not wait for the next interval", async () => {
	await submitWorkerGroup(
		new URL("./worker-fixture-final-checkpoint-job.mjs", import.meta.url),
		[
			{ id: "leader", slots: 1 },
			{ id: "follower", slots: 1 },
		],
	).completion;
});

test("a failed worker group leaves no checkpoint transfer directories", async () => {
	await withDirectory(async (directory) => {
		const temporary = await mkdtemp(join(directory, "tmp-"));
		await withEnvironment(
			{ TMPDIR: temporary, FLINK_TYPESCRIPT_REGRESSION_OUTPUT: directory },
			async () => {
				await submitWorkerGroup(
					new URL("./worker-fixture-spool-cleanup-job.mjs", import.meta.url),
					[
						{ id: "first", slots: 1 },
						{ id: "second", slots: 1 },
					],
				).completion;
			},
		);
		assert.ok((await readdir(directory)).includes("failed"));
		// The last workers exit, and their directories go, after completion.
		let left = await readdir(temporary);
		for (let attempt = 0; left.length > 0 && attempt < 1_000; attempt += 1) {
			await sleep(25);
			left = await readdir(temporary);
		}
		assert.deepEqual(left, []);
	});
});
