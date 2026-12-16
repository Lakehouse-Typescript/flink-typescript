import assert from "node:assert/strict";
import test from "node:test";
import { collectSink, StreamExecutionEnvironment } from "../dist/index.js";
import { DataStream } from "../dist/stream/data-stream.js";
import { copyAggregateResult } from "../dist/stream/window-runtime.js";

/** Runs the pipeline that `build` returns and reads its collected values. */
async function run(build) {
	const env = new StreamExecutionEnvironment();
	const sink = build(env).sinkTo(collectSink());
	const result = await env.execute("aggregation-output-copies");
	return sink.valueFrom(result).map(({ value }) => value);
}

/** A downstream map that changes each record it receives in place. */
function bump(record) {
	record.n += 100;
	return record;
}

const records = (...values) => values.map((n) => ({ k: 1, n }));
const amounts = (values) => values.map(({ n }) => n);
const keyed = (env, ...values) =>
	env.fromCollection(records(...values)).keyBy((record) => record.k);

test("keyed reduce output stays independent of its state when changed downstream", async () => {
	const values = await run((env) =>
		keyed(env, 1, 1, 1)
			.reduce((left, right) => ({ k: left.k, n: left.n + right.n }))
			.map(bump),
	);
	assert.deepEqual(amounts(values), [101, 102, 103]);
});

test("keyed reduce keeps emitted results when the reducer updates its state in place", async () => {
	const values = await run((env) =>
		keyed(env, 1, 2, 3).reduce((left, right) => {
			left.n += right.n;
			return left;
		}),
	);
	assert.deepEqual(amounts(values), [1, 3, 6]);
});

test("keyed sum, min, max, minBy, and maxBy output stays independent of their state", async () => {
	const update = (record, n) => ({ ...record, n });
	const cases = [
		[(stream) => stream.sum((record) => record.n, update), [105, 108, 112]],
		[(stream) => stream.min((record) => record.n, update), [105, 103, 103]],
		[(stream) => stream.max((record) => record.n, update), [105, 105, 105]],
		[(stream) => stream.minBy((record) => record.n), [105, 103, 103]],
		[(stream) => stream.maxBy((record) => record.n), [105, 105, 105]],
	];
	for (const [aggregate, expected] of cases) {
		const values = await run((env) => aggregate(keyed(env, 5, 3, 4)).map(bump));
		assert.deepEqual(amounts(values), expected);
	}

	const dates = await run((env) =>
		env
			.fromElements(new Date(5), new Date(3))
			.keyBy(() => 0)
			.max()
			.map((date) => {
				date.setTime(date.getTime() + 100);
				return date;
			}),
	);
	assert.deepEqual(
		dates.map((date) => date.getTime()),
		[105, 105],
	);
});

test("keyed aggregations pass primitive results through unchanged", async () => {
	const values = await run((env) =>
		env
			.fromElements(1, 2, 3)
			.keyBy(() => 0)
			.sum(),
	);
	assert.deepEqual(values, [1, 3, 6]);
});

test("count window reduce output stays independent of the buffered records", async () => {
	const values = await run((env) =>
		keyed(env, 1, 2, 3)
			.countWindow(2, 1)
			.reduce((left, right) => (left.n >= right.n ? left : right))
			.map(bump),
	);
	assert.deepEqual(amounts(values), [101, 102, 103]);
});

test("count window aggregate output stays independent of the buffered records", async () => {
	const values = await run((env) =>
		keyed(env, 1, 2, 3)
			.countWindow(2, 1)
			.aggregate({
				createAccumulator: () => undefined,
				add: (record, best) => (best && best.n >= record.n ? best : record),
				getResult: (best) => best,
				merge: (left) => left,
			})
			.map(bump),
	);
	assert.deepEqual(amounts(values), [101, 102, 103]);
});

test("aggregation results copy plain records directly and other values as clones", () => {
	for (const primitive of [5, "label", 7n, true, null, undefined]) {
		assert.equal(copyAggregateResult(primitive), primitive);
	}
	const copies = [
		{ k: 1, n: 2, label: "a", missing: null },
		{ k: 1, totals: { n: 2 }, seen: new Set([1]) },
		[1, "a", 2n],
		[[1], { n: 2 }],
		new Map([["a", { n: 1 }]]),
		Object.assign(Object.create(null), { n: 1 }),
	];
	for (const value of copies) {
		const copy = copyAggregateResult(value);
		assert.notEqual(copy, value);
		assert.deepEqual(copy, structuredClone(value));
	}
	const nested = copies[1];
	assert.notEqual(copyAggregateResult(nested).totals, nested.totals);
	const rows = copies[3];
	assert.notEqual(copyAggregateResult(rows)[0], rows[0]);
});

test("aggregation copies preserve structured clone behavior for unusual records", () => {
	const symbol = Symbol("metadata");
	const record = { count: 1, [symbol]: { count: 2 } };
	assert.deepEqual(copyAggregateResult(record), structuredClone(record));
	let reads = 0;
	const accessor = {
		get count() {
			return ++reads;
		},
	};
	assert.deepEqual(copyAggregateResult(accessor), { count: 1 });
	assert.equal(reads, 1);
	const array = [1, 2];
	array.extra = { count: 3 };
	const copied = copyAggregateResult(array);
	assert.deepEqual(copied, structuredClone(array));
	assert.notEqual(copied.extra, array.extra);
	const hiddenIndex = [1, 2];
	Object.defineProperty(hiddenIndex, 0, { value: 3, enumerable: false });
	assert.deepEqual(
		copyAggregateResult(hiddenIndex),
		structuredClone(hiddenIndex),
	);
	assert.throws(() => copyAggregateResult({ callback() {} }), {
		name: "DataCloneError",
	});
	assert.throws(() => copyAggregateResult(new Proxy({}, {})), {
		name: "DataCloneError",
	});
	assert.throws(() => copyAggregateResult(symbol), { name: "DataCloneError" });
});

function windowHarness(build) {
	let transform;
	const environment = {
		nextNodeId: 2,
		addTransform(_parentNodeId, _name, registered) {
			transform = registered;
			return this.nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
		markNodeKeyedStateful() {},
	};
	build(new DataStream(environment, 1));
	return (elements) =>
		transform(
			(async function* () {
				yield* elements;
			})(),
			{
				executionId: "aggregation-output-copies",
				jobName: "aggregation-output-copies",
				signal: new AbortController().signal,
				restoredState: new Map(),
			},
		);
}

/**
 * Reads window results as a downstream map would, changing each result in
 * place before the window reads its next input.
 */
async function readAndChange(output) {
	const seen = [];
	for await (const element of output) {
		if ("kind" in element) continue;
		seen.push(structuredClone(element.value));
		if (typeof element.value === "object") element.value.n += 100;
	}
	return seen;
}

/** A window result, then a late record that fires the same window again. */
const lateUpdate = () => [
	{ value: { k: 1, n: 1 }, timestamp: 1 },
	{ kind: "watermark", timestamp: 9 },
	{ value: { k: 1, n: 2 }, timestamp: 2 },
];

test("window reduce results stay independent of the window state that late records update", async () => {
	const transform = windowHarness((stream) =>
		stream
			.keyBy((record) => record.k)
			.windowTumbling(10)
			.allowedLateness(5)
			.reduce((left, right) => ({ k: left.k, n: left.n + right.n })),
	);
	assert.deepEqual(
		amounts(await readAndChange(transform(lateUpdate()))),
		[1, 3],
	);
});

test("window aggregate results stay independent of the accumulator", async () => {
	const transform = windowHarness((stream) =>
		stream
			.keyBy((record) => record.k)
			.windowTumbling(10)
			.allowedLateness(5)
			.aggregate({
				createAccumulator: () => ({ n: 0 }),
				add: (record, total) => {
					total.n += record.n;
					return total;
				},
				getResult: (total) => total,
				merge: (left, right) => ({ n: left.n + right.n }),
			}),
	);
	assert.deepEqual(
		amounts(await readAndChange(transform(lateUpdate()))),
		[1, 3],
	);
});

test("window process functions cannot change the reduced or aggregated state", async () => {
	const changeAndEmit = () => ({
		process(_key, _context, values, out) {
			for (const value of values) {
				value.n += 100;
				out.collect(value.n);
			}
		},
	});
	const reduced = windowHarness((stream) =>
		stream
			.keyBy((record) => record.k)
			.windowTumbling(10)
			.allowedLateness(5)
			.reduce(
				(left, right) => ({ k: left.k, n: left.n + right.n }),
				changeAndEmit,
			),
	);
	assert.deepEqual(await readAndChange(reduced(lateUpdate())), [101, 103]);

	const aggregated = windowHarness((stream) =>
		stream
			.keyBy((record) => record.k)
			.windowTumbling(10)
			.allowedLateness(5)
			.aggregate(
				{
					createAccumulator: () => ({ n: 0 }),
					add: (record, total) => ({ n: total.n + record.n }),
					getResult: (total) => total,
					merge: (left, right) => ({ n: left.n + right.n }),
				},
				changeAndEmit,
			),
	);
	assert.deepEqual(await readAndChange(aggregated(lateUpdate())), [101, 103]);
});
