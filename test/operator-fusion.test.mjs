import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	MemoryCheckpointStorage,
	OutputTag,
	StreamExecutionEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

// Behaviour tests for operator fusion in running jobs. Chains of map, mapSync
// and timestamp assigners at parallelism 1 run as one fused stream. A union
// or keyed exchange after the chain pulls it through the synchronous fast
// path; a sink pulls it through next(). Both paths must produce the same
// records, timestamps and control elements. The FusedRecordStream contract
// itself is tested in operator-fusion-stream.test.mjs.

const purchases = [
	{ id: 1, amount: 5, at: 10 },
	{ id: 2, amount: 7, at: 20 },
	{ id: 3, amount: 9, at: 30 },
	{ id: 4, amount: 11, at: 40 },
];

function records(result, index = 0) {
	return result.sinks[index].value.map(({ value, timestamp }) => ({
		value,
		timestamp,
	}));
}

function byValue(a, b) {
	return JSON.stringify(a.value).localeCompare(JSON.stringify(b.value));
}

/**
 * Ends `stream` in one of the ways that read a fused chain: a sink reads it
 * with next(); a union and a keyed exchange read it with the fast path.
 */
function finish(environment, stream, reader) {
	switch (reader) {
		case "sink":
			stream.sinkTo(collectSink());
			return;
		case "union":
			stream.union(environment.fromCollection([])).sinkTo(collectSink());
			return;
		case "keyed":
			stream
				.keyBy((value) => JSON.stringify(value))
				.setParallelism(2)
				.map((value) => value)
				.sinkTo(collectSink());
			return;
	}
}

const readers = ["sink", "union", "keyed"];

async function runChain(build, reader, input = purchases) {
	const environment = new StreamExecutionEnvironment();
	finish(environment, build(environment.fromCollection(input)), reader);
	return records(await environment.execute(`fusion-${reader}`)).toSorted(
		byValue,
	);
}

test("a fused chain of asynchronous and synchronous maps gives the same records on every read path", async () => {
	const build = (source) =>
		source
			.map(async (purchase) => ({ ...purchase, amount: purchase.amount * 10 }))
			.mapSync((purchase) => ({ ...purchase, amount: purchase.amount + 1 }))
			.assignTimestampsSync((purchase) => purchase.at)
			.map((purchase) => `${purchase.id}:${purchase.amount}`);
	const expected = [
		{ value: "1:51", timestamp: 10 },
		{ value: "2:71", timestamp: 20 },
		{ value: "3:91", timestamp: 30 },
		{ value: "4:111", timestamp: 40 },
	];
	for (const reader of readers) {
		assert.deepEqual(await runChain(build, reader), expected, reader);
	}
});

test("a fused chain of synchronous stages updates records in place on every read path", async () => {
	const two = (source) =>
		source
			.mapSync((purchase) => purchase.amount)
			.mapSync((amount) => amount * 2);
	const three = (source) =>
		source
			.mapSync((purchase) => purchase.amount)
			.assignTimestampsSync((amount) => amount * 100)
			.mapSync((amount) => amount - 1);
	for (const reader of readers) {
		assert.deepEqual(
			await runChain(two, reader),
			[10, 14, 18, 22].map((value) => ({ value, timestamp: undefined })),
			`two stages, ${reader}`,
		);
		assert.deepEqual(
			await runChain(three, reader),
			[
				{ value: 10, timestamp: 1100 },
				{ value: 4, timestamp: 500 },
				{ value: 6, timestamp: 700 },
				{ value: 8, timestamp: 900 },
			],
			`three stages, ${reader}`,
		);
	}
});

test("two fused in-place stages wait for either stage's promise", async () => {
	const asyncFirst = (source) =>
		source.map(async (purchase) => purchase.amount).map((amount) => amount + 1);
	const asyncSecond = (source) =>
		source
			.map((purchase) => purchase.amount)
			.assignTimestamps(async (amount) => amount * 1000);
	for (const reader of readers) {
		assert.deepEqual(
			await runChain(asyncFirst, reader),
			[10, 12, 6, 8].map((value) => ({ value, timestamp: undefined })),
			`async first stage, ${reader}`,
		);
		assert.deepEqual(
			await runChain(asyncSecond, reader),
			[
				{ value: 11, timestamp: 11_000 },
				{ value: 5, timestamp: 5000 },
				{ value: 7, timestamp: 7000 },
				{ value: 9, timestamp: 9000 },
			],
			`async second stage, ${reader}`,
		);
	}
});

test("filter and flatMap end a fused chain without changing its records", async () => {
	const build = (source) =>
		source
			.assignTimestampsSync((purchase) => purchase.at)
			.mapSync((purchase) => purchase.amount)
			.filter((amount) => amount !== 7)
			.map(async (amount) => amount * 2)
			.mapSync((amount) => amount + 1)
			.flatMap((amount) => [amount, -amount])
			.mapSync((amount) => `${amount}`);
	const expected = [
		{ value: "-11", timestamp: 10 },
		{ value: "-19", timestamp: 30 },
		{ value: "-23", timestamp: 40 },
		{ value: "11", timestamp: 10 },
		{ value: "19", timestamp: 30 },
		{ value: "23", timestamp: 40 },
	];
	for (const reader of readers) {
		assert.deepEqual(await runChain(build, reader), expected, reader);
	}
});

test("an error thrown in the middle of a fused chain fails the job with that error", async () => {
	const failure = new Error("bad purchase");
	const synchronous = (seen) => (source) =>
		source
			.mapSync((purchase) => purchase.amount)
			.mapSync((amount) => {
				if (amount === 9) throw failure;
				return amount;
			})
			.mapSync((amount) => {
				seen.push(amount);
				return amount;
			});
	const asynchronous = (seen) => (source) =>
		source
			.map((purchase) => purchase.amount)
			.map(async (amount) => {
				if (amount === 9) throw failure;
				return amount;
			})
			.map((amount) => {
				seen.push(amount);
				return amount;
			});
	for (const build of [synchronous, asynchronous]) {
		for (const reader of readers) {
			const seen = [];
			await assert.rejects(runChain(build(seen), reader), (error) => {
				assert.equal(error, failure);
				return true;
			});
			// The stage after the failing one never saw the failing record or
			// any record after it.
			assert.ok(!seen.includes(9) && !seen.includes(11), reader);
		}
	}
});

test("aborting a job stops a fused chain that is reading an unbounded source", async () => {
	for (const reader of readers) {
		const controller = new AbortController();
		const reason = new Error(`stop ${reader}`);
		let mapped = 0;
		const environment = new StreamExecutionEnvironment();
		finish(
			environment,
			environment
				.fromSequence(0n, 1n << 60n)
				.mapSync((value) => Number(value))
				.mapSync((value) => {
					mapped += 1;
					if (mapped === 1000) controller.abort(reason);
					return value;
				}),
			reader,
		);
		await assert.rejects(
			environment.execute(`fusion-abort-${reader}`, {
				signal: controller.signal,
			}),
			(error) => {
				assert.equal(error, reason);
				return true;
			},
		);
		const stoppedAt = mapped;
		await new Promise((resolve) => setTimeout(resolve, 20));
		assert.equal(mapped, stoppedAt, `${reader} kept mapping after abort`);
	}
});

test("watermarks pass through a fused chain in order with its records", async () => {
	const environment = new StreamExecutionEnvironment();
	environment.setAutoWatermarkInterval(0);
	environment
		.fromCollection(purchases)
		.assignTimestampsAndWatermarks(
			(purchase) => purchase.at,
			WatermarkStrategy.forGenerator(() => ({
				onEvent(_purchase, timestamp, output) {
					output.emitWatermark(timestamp - 1);
				},
				onPeriodicEmit() {},
			})),
		)
		.mapSync((purchase) => purchase.id)
		.map(async (id) => id * 10)
		.process(() => ({
			processElement(value, context, output) {
				output.collect([value, context.timerService().currentWatermark()]);
			},
		}))
		.sinkTo(collectSink());
	const result = await environment.execute("fusion-watermarks");
	// Each record follows the watermark its source record produced.
	assert.deepEqual(records(result), [
		{ value: [10, Number.NEGATIVE_INFINITY], timestamp: 10 },
		{ value: [20, 9], timestamp: 20 },
		{ value: [30, 19], timestamp: 30 },
		{ value: [40, 29], timestamp: 40 },
	]);
});

test("checkpoint barriers pass through a fused chain to the operators after it", async () => {
	const build = (input) => {
		const environment = new StreamExecutionEnvironment();
		environment.enableCheckpointing(60_000, {
			storage: new MemoryCheckpointStorage(),
		});
		environment.setSavepointStorage(savepoints);
		environment
			.fromCollection(input)
			.uid("purchases")
			.mapSync((purchase) => ({ customer: purchase.id % 2, ...purchase }))
			.map(async (purchase) => purchase)
			.keyBy((purchase) => purchase.customer)
			.reduce((total, purchase) => ({
				...purchase,
				amount: total.amount + purchase.amount,
			}))
			.uid("totals")
			.sinkTo(collectSink());
		return environment;
	};
	const saved = new Map();
	const savepoints = {
		load: async (path) => structuredClone(saved.get(path)),
		save: async (path, snapshot) => {
			saved.set(path, structuredClone(snapshot));
		},
	};
	const first = build(purchases);
	await first.execute("fusion-barriers");
	// The final checkpoint completes only if its barrier crossed the chain and
	// reached the reduce.
	await first.createSavepoint("memory://fusion", "fusion-barriers");
	const restored = build([...purchases, { id: 5, amount: 1, at: 50 }]);
	restored.restoreFromSavepoint("memory://fusion");
	const result = await restored.execute("fusion-barriers");
	assert.deepEqual(
		records(result).map(({ value }) => value),
		[{ customer: 1, id: 5, amount: 15, at: 50 }],
	);
});

test("side outputs bypass a map chain that follows their operator", async () => {
	const rejected = new OutputTag("rejected");
	const environment = new StreamExecutionEnvironment();
	const accepted = environment.fromCollection([3, -1, 4, -5]).process(() => ({
		processElement(value, context, output) {
			if (value < 0) context.output(rejected, value);
			else output.collect(value);
		},
	}));
	accepted
		.mapSync((value) => value * 2)
		.map(async (value) => value + 1)
		.sinkTo(collectSink(), "accepted");
	accepted.getSideOutput(rejected).sinkTo(collectSink(), "rejected");
	const result = await environment.execute("fusion-side-outputs");
	assert.deepEqual(
		records(result, 0).map(({ value }) => value),
		[7, 9],
	);
	assert.deepEqual(
		records(result, 1).map(({ value }) => value),
		[-1, -5],
	);
});
