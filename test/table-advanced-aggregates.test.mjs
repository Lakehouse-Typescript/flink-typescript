import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";
import {
	createOverAccumulator,
	overAccumulatorResult,
	updateOverAccumulator,
} from "../dist/stream/table-aggregation.js";

async function changes(environment, table) {
	const sink = table.toChangelogStream().sinkTo(collectSink());
	return sink.valueFrom(await environment.execute()).map(({ value }) => value);
}

function percentile(values, percentages) {
	if (!values.length) return null;
	const sorted = [...values].sort((a, b) => a - b);
	return percentages.map((percentage) => {
		const position = percentage * (sorted.length - 1);
		const low = Math.floor(position);
		const high = Math.ceil(position);
		return sorted[low] + (sorted[high] - sorted[low]) * (position - low);
	});
}

function reference(rows) {
	const numbers = rows.map(({ x }) => x).filter((x) => x !== null);
	const words = rows.filter(({ word }) => word !== null);
	const bag = new Map();
	for (const { word } of words) bag.set(word, (bag.get(word) ?? 0) + 1);
	const mean = numbers.reduce((sum, x) => sum + x, 0) / numbers.length;
	const squared = numbers.reduce((sum, x) => sum + (x - mean) ** 2, 0);
	const pop = numbers.length ? squared / numbers.length : null;
	const sample = numbers.length > 1 ? squared / (numbers.length - 1) : null;
	const filtered = rows.filter(({ flag, x }) => flag && x !== null);
	const object = (omitNull) =>
		JSON.stringify(
			Object.fromEntries(
				rows
					.filter(({ x }) => !omitNull || x !== null)
					.sort((a, b) => a.id.localeCompare(b.id))
					.map(({ id, x }) => [id, x]),
			),
		);
	let joined = words[0]?.word ?? null;
	for (const { word, sep } of words.slice(1)) {
		joined = joined === null ? word : sep === null ? null : joined + sep + word;
	}
	return {
		n: rows.length,
		first: numbers[0] ?? null,
		last: numbers.at(-1) ?? null,
		pct: percentile(
			rows.flatMap(({ x, w }) =>
				x === null || w <= 0 ? [] : Array(w).fill(x),
			),
			[0, 0.25, 0.5, 0.75, 1],
		),
		vp: pop,
		vs: sample,
		sp: pop === null ? null : Math.sqrt(pop),
		ss: sample === null ? null : Math.sqrt(sample),
		arr: rows.length ? rows.map(({ x }) => x) : null,
		uniq: numbers.length ? [...new Set(numbers)] : null,
		words: joined,
		bag,
		distinct_bag: new Map([...bag.keys()].map((word) => [word, 1])),
		json_arr: JSON.stringify(rows.map(({ x }) => x)),
		json_nonnull: JSON.stringify(numbers),
		json_obj: object(false),
		json_present: object(true),
		filtered: filtered.length
			? filtered.reduce((sum, { x }) => sum + x, 0)
			: null,
	};
}

function assertResult(actual, expected, step) {
	for (const key of ["vp", "vs", "sp", "ss"]) {
		if (expected[key] === null)
			assert.equal(actual[key], null, `${step} ${key}`);
		else {
			assert.equal(typeof actual[key], "number", `${step} ${key}`);
			assert.ok(Math.abs(actual[key] - expected[key]) < 1e-8, `${step} ${key}`);
		}
	}
	const { vp, vs, sp, ss, ...rest } = actual;
	const { vp: _vp, vs: _vs, sp: _sp, ss: _ss, ...expectedRest } = expected;
	assert.deepEqual(rest, expectedRest, `step ${step}`);
}

test("advanced SQL aggregates follow changelog updates and retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const rows = [
		{ id: "a", x: 10, w: 1, word: "A", sep: ",", flag: true },
		{ id: "b", x: 20, w: 2, word: "B", sep: "/", flag: true },
		{ id: "c", x: 30, w: 1, word: "A", sep: "|", flag: false },
		{ id: "d", x: null, w: 1, word: null, sep: null, flag: true },
		{ id: "e", x: 20, w: 0, word: "C", sep: ":", flag: true },
	];
	const operations = [
		...rows.map((row) => ({ kind: "insert", row })),
		...[1, 4, 0, 2, 3].map((index) => ({ kind: "delete", row: rows[index] })),
	];
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(env.fromCollection(operations)),
		{
			columns: Object.keys(rows[0]),
		},
	);
	const result = await changes(
		env,
		tables.sqlQuery(`SELECT COUNT(*) AS n,
			FIRST_VALUE(x) AS first, LAST_VALUE(x) AS last,
			PERCENTILE(x, ARRAY[0, 0.25, 0.5, 0.75, 1], w) AS pct,
			VAR_POP(x) AS vp, VAR_SAMP(x) AS vs, STDDEV_POP(x) AS sp, STDDEV_SAMP(x) AS ss,
			ARRAY_AGG(x) AS arr, ARRAY_AGG(DISTINCT x IGNORE NULLS) AS uniq,
			LISTAGG(word, sep) AS words, COLLECT(word) AS bag, COLLECT(DISTINCT word) AS distinct_bag,
			JSON_ARRAYAGG(x NULL ON NULL) AS json_arr, JSON_ARRAYAGG(x ABSENT ON NULL) AS json_nonnull,
			JSON_OBJECTAGG(KEY id VALUE x) AS json_obj,
			JSON_OBJECTAGG(KEY id VALUE x ABSENT ON NULL) AS json_present,
			SUM(x) FILTER (WHERE flag) AS filtered FROM T`),
	);
	const snapshots = result
		.filter(({ kind }) => kind === "insert" || kind === "update-after")
		.map(({ row }) => row);
	assert.equal(snapshots.length, operations.length + 1);
	const live = [];
	assertResult(snapshots[0], reference(live), 0);
	for (const [index, { kind, row }] of operations.entries()) {
		if (kind === "insert") live.push(row);
		else
			live.splice(
				live.findIndex(({ id }) => id === row.id),
				1,
			);
		assertResult(snapshots[index + 1], reference(live), index + 1);
	}
});

test("typed SUM0 and aggregate validation handle empty groups and invalid inputs", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const input = tables.fromChangelogStream(
		env.fromElements(
			{ kind: "insert", row: { x: null } },
			{ kind: "insert", row: { x: 4n } },
			{ kind: "delete", row: { x: 4n } },
		),
	);
	const result = await changes(
		env,
		input.aggregate({
			groupBy: [],
			aggregates: [{ function: "sum0", column: "x", as: "total" }],
		}),
	);
	assert.deepEqual(
		result.map(({ row }) => row.total),
		[0, 0, 0, 0, 4n, 4n, 0],
	);

	const invalid = new StreamExecutionEnvironment();
	const mixed = TableEnvironment.create(invalid).fromDataStream(
		invalid.fromElements({ x: 1 }, { x: 2n }),
	);
	const sink = mixed
		.aggregate({
			groupBy: [],
			aggregates: [{ function: "sum0", column: "x", as: "total" }],
		})
		.toChangelogStream()
		.sinkTo(collectSink());
	await assert.rejects(
		invalid.execute(),
		(error) =>
			error.cause instanceof TableQueryError ||
			error instanceof TableQueryError,
	);
	assert.ok(sink);
});

test("variance remains stable when large values are retracted", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const rows = [1, 2, 4, 8].map((offset) => ({ x: 1e15 + offset }));
	const operations = [
		...rows.map((row) => ({ kind: "insert", row })),
		...rows.map((row) => ({ kind: "delete", row })),
	];
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(env.fromCollection(operations)),
		{
			columns: ["x"],
		},
	);
	const result = await changes(
		env,
		tables.sqlQuery(`SELECT COUNT(*) AS n,
		VAR_POP(x) AS pop, VAR_SAMP(x) AS sample, STDDEV_POP(x) AS sd FROM T`),
	);
	const snapshots = result.filter(
		({ kind }) => kind === "insert" || kind === "update-after",
	);
	const live = [];
	for (const [index, { kind, row }] of operations.entries()) {
		if (kind === "insert") live.push(row.x);
		else live.splice(live.indexOf(row.x), 1);
		const actual = snapshots[index + 1].row;
		assert.equal(actual.n, live.length);
		if (!live.length) {
			assert.deepEqual(actual, { n: 0, pop: null, sample: null, sd: null });
			continue;
		}
		const shifted = live.map((x) => x - live[0]);
		const mean = shifted.reduce((sum, x) => sum + x, 0) / shifted.length;
		const squared = shifted.reduce((sum, x) => sum + (x - mean) ** 2, 0);
		const pop = squared / shifted.length;
		assert.equal(typeof actual.pop, "number");
		assert.equal(typeof actual.sd, "number");
		assert.ok(
			Math.abs(actual.pop - pop) < 1e-10,
			`population at step ${index}`,
		);
		assert.ok(
			Math.abs(actual.sd - Math.sqrt(pop)) < 1e-10,
			`deviation at step ${index}`,
		);
		if (live.length < 2) assert.equal(actual.sample, null);
		else
			assert.ok(Math.abs(actual.sample - squared / (live.length - 1)) < 1e-10);
	}
});

test("weighted percentiles retain exact ranks beyond safe integer counts", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ x: 0, weight: 9007199254740993n },
			{ x: 100, weight: 9007199254740993n },
		),
		{ columns: ["x", "weight"] },
	);
	const result = await changes(
		env,
		tables.sqlQuery(
			"SELECT PERCENTILE(x, ARRAY[1, 0.5, 0, 0.25], weight) AS pct FROM T",
		),
	);
	assert.deepEqual(result.at(-1).row.pct, [100, 50, 0, 0]);
});

test("weighted percentile ranks match integer quartiles during retractions", () => {
	const percentages = [1, 0.25, 0, 0.75, 0.5];
	const aggregates = [
		{
			function: "percentile",
			column: "x",
			percentage: percentages,
			frequencyColumn: "weight",
			as: "pct",
		},
	];
	const state = createOverAccumulator(aggregates);
	const rows = [
		{ x: 80, weight: (1n << 63n) - 1n },
		{ x: -10, weight: 9007199254740993n },
		{ x: 3.5, weight: (1n << 63n) - 1n },
	];
	const live = [];
	function expected() {
		if (!live.length) return null;
		const sorted = [...live].sort((a, b) => a.x - b.x);
		const total = sorted.reduce((sum, { weight }) => sum + weight, 0n);
		function at(rank) {
			let through = 0n;
			for (const { x, weight } of sorted) {
				through += weight;
				if (rank < through) return x;
			}
			throw new Error("Rank outside input");
		}
		return percentages.map((p) => {
			const rank = BigInt(p * 4) * (total - 1n);
			const lower = rank / 4n;
			const fraction = Number(rank % 4n) / 4;
			return fraction
				? (1 - fraction) * at(lower) + fraction * at(lower + 1n)
				: at(lower);
		});
	}
	for (const row of rows) {
		live.push(row);
		updateOverAccumulator(state, aggregates, row, true, true);
		assert.deepEqual(overAccumulatorResult(state, aggregates).pct, expected());
	}
	for (const row of rows) {
		live.splice(live.indexOf(row), 1);
		updateOverAccumulator(state, aggregates, row, false, true);
		assert.deepEqual(overAccumulatorResult(state, aggregates).pct, expected());
	}
});

test("weighted percentile retains fractional ranks near large integer boundaries", () => {
	const aggregates = [
		{
			function: "percentile",
			column: "x",
			percentage: 0.75,
			frequencyColumn: "weight",
			as: "pct",
		},
	];
	const state = createOverAccumulator(aggregates);
	for (const row of [
		{ x: 0, weight: 3377699720527872n },
		{ x: 100, weight: 1125899906842624n },
	])
		updateOverAccumulator(state, aggregates, row, true, true);
	assert.equal(overAccumulatorResult(state, aggregates).pct, 25);
});

test("sliding OVER frames preserve advanced aggregate values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const rows = [10, 20, 10, 30, null, 10].map((x, index) => ({
		id: index + 1,
		x,
		word: x === null ? null : String(x),
	}));
	tables.createTemporaryView("T", env.fromCollection(rows), {
		columns: ["id", "x", "word"],
	});
	const sink = tables
		.sqlQuery(`SELECT id,
		FIRST_VALUE(x) OVER w AS first, LAST_VALUE(x) OVER w AS last,
		ARRAY_AGG(DISTINCT x IGNORE NULLS) OVER w AS uniq,
		LISTAGG(word, '|') OVER w AS words, PERCENTILE(x, 0.5) OVER w AS median,
		VAR_POP(x) OVER w AS variance FROM T
		WINDOW w AS (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)`)
		.toDataStream()
		.sinkTo(collectSink());
	const result = sink.valueFrom(await env.execute()).map(({ value }) => value);
	assert.equal(result.length, rows.length);
	for (const [index, actual] of result.entries()) {
		const frame = rows.slice(Math.max(0, index - 2), index + 1);
		const values = frame.map(({ x }) => x).filter((x) => x !== null);
		const mean = values.reduce((sum, x) => sum + x, 0) / values.length;
		const variance =
			values.reduce((sum, x) => sum + (x - mean) ** 2, 0) / values.length;
		const { variance: actualVariance, ...rest } = actual;
		assert.ok(Math.abs(actualVariance - variance) < 1e-10);
		assert.deepEqual(rest, {
			id: index + 1,
			first: values[0] ?? null,
			last: values.at(-1) ?? null,
			uniq: values.length ? [...new Set(values)] : null,
			words: values.length ? values.join("|") : null,
			median: percentile(values, [0.5])?.[0] ?? null,
		});
	}
});

test("variance recovers after non-finite values are retracted", () => {
	const aggregates = [
		{ function: "var_pop", column: "x", as: "pop" },
		{ function: "var_samp", column: "x", as: "sample" },
	];
	const state = createOverAccumulator(aggregates);
	for (const x of [2, 4, Infinity, NaN])
		updateOverAccumulator(state, aggregates, { x }, true, true);
	assert.ok(Number.isNaN(overAccumulatorResult(state, aggregates).pop));
	for (const x of [Infinity, NaN])
		updateOverAccumulator(state, aggregates, { x }, false, true);
	assert.deepEqual(overAccumulatorResult(state, aggregates), {
		pop: 1,
		sample: 2,
	});
});

test("variance preserves differences between large integer values", () => {
	const aggregates = [
		{ function: "var_pop", column: "x", as: "pop" },
		{ function: "var_samp", column: "x", as: "sample" },
	];
	const state = createOverAccumulator(aggregates);
	const base = 9007199254740992n;
	for (const x of [base, base + 1n, base + 2n])
		updateOverAccumulator(state, aggregates, { x }, true, true);
	assert.ok(
		Math.abs(overAccumulatorResult(state, aggregates).pop - 2 / 3) < 1e-12,
	);
	assert.equal(overAccumulatorResult(state, aggregates).sample, 1);
	updateOverAccumulator(state, aggregates, { x: base }, false, true);
	assert.equal(overAccumulatorResult(state, aggregates).pop, 0.25);
	assert.equal(overAccumulatorResult(state, aggregates).sample, 0.5);
	const mixed = createOverAccumulator(aggregates);
	for (const x of [Number(base), base + 1n])
		updateOverAccumulator(mixed, aggregates, { x }, true, true);
	assert.equal(overAccumulatorResult(mixed, aggregates).pop, 0.25);
});

test("distinct array state restored from older counts remains retractable", () => {
	const aggregates = [
		{ function: "array_agg", column: "x", distinct: true, as: "values" },
	];
	const state = createOverAccumulator(aggregates);
	for (const x of [10, 20, 10])
		updateOverAccumulator(state, aggregates, { x }, true, true);
	const value = state.values[0];
	const counts = new Map();
	value.arrayAggItems = value.arrayAggItems
		.filter(({ distinctToken }) => {
			const count = counts.get(distinctToken) ?? 0;
			counts.set(distinctToken, count + 1);
			return count === 0;
		})
		.map(({ token, distinctToken, value: item }) => ({
			token,
			distinctToken,
			value: item,
		}));
	value.arrayAggDistinctCounts = counts;
	delete value.arrayAggDistinctFirst;
	delete value.arrayAggNextOrdinal;
	assert.deepEqual(overAccumulatorResult(state, aggregates).values, [10, 20]);
	updateOverAccumulator(state, aggregates, { x: 10 }, false, true);
	assert.deepEqual(overAccumulatorResult(state, aggregates).values, [10, 20]);
	updateOverAccumulator(state, aggregates, { x: 10 }, false, true);
	updateOverAccumulator(state, aggregates, { x: 10 }, true, true);
	assert.deepEqual(overAccumulatorResult(state, aggregates).values, [20, 10]);
});

test("distinct arrays follow remaining occurrences across repeated restores", () => {
	const aggregates = [
		{ function: "array_agg", column: "x", distinct: true, as: "values" },
	];
	let state = createOverAccumulator(aggregates);
	const live = [];
	let seed = 47031;
	function random(max) {
		seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
		return Math.floor((seed / 0x100000000) * max);
	}
	for (let step = 0; step < 1500; step++) {
		if (live.length && (live.length >= 40 || random(2) === 0)) {
			const x = live[random(live.length)];
			live.splice(live.indexOf(x), 1);
			updateOverAccumulator(state, aggregates, { x }, false, true);
		} else {
			const x = [null, 0, 1, 2, 3, 4][random(6)];
			live.push(x);
			updateOverAccumulator(state, aggregates, { x }, true, true);
		}
		if (step % 47 === 0) state = structuredClone(state);
		assert.deepEqual(
			overAccumulatorResult(state, aggregates).values,
			live.length ? [...new Set(live)] : null,
			`step ${step}`,
		);
	}
});

test("append-only distinct arrays retain one occurrence per value", () => {
	const aggregates = [
		{ function: "array_agg", column: "x", distinct: true, as: "values" },
	];
	const state = createOverAccumulator(aggregates);
	for (let index = 0; index < 1000; index++)
		updateOverAccumulator(state, aggregates, { x: index % 3 }, true, false);
	assert.equal(state.values[0].arrayAggItems.length, 3);
	assert.deepEqual(overAccumulatorResult(state, aggregates).values, [0, 1, 2]);
	assert.throws(
		() => updateOverAccumulator(state, aggregates, { x: 0 }, false, true),
		/append-only ARRAY_AGG/u,
	);
});

test("distinct array savepoints restore and rescale with retractions", async () => {
	const directory = await mkdtemp(join(tmpdir(), "distinct-array-"));
	try {
		const path = join(directory, "distinct.savepoint");
		const change = (kind, x) => ({ kind, row: { k: "a", x } });
		const initial = [10, 20, 10].map((x) => change("insert", x));
		const later = [
			change("delete", 10),
			change("insert", 30),
			change("delete", 20),
		];
		function build(records, parallelism) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const source = env.fromCollection(records).uid("events");
			const table = TableEnvironment.create(env)
				.fromChangelogStream(source)
				.aggregate({
					groupBy: ["k"],
					aggregates: [
						{
							function: "array_agg",
							column: "x",
							distinct: true,
							as: "values",
						},
					],
					uid: "distinct-array",
					parallelism,
				});
			return { env, table };
		}
		const first = build(initial, 2);
		await changes(first.env, first.table);
		await first.env.createSavepoint(path);
		const restored = build([...initial, ...later], 3);
		restored.env.restoreFromSavepoint(path);
		const output = await changes(restored.env, restored.table);
		assert.deepEqual(
			output
				.filter(({ kind }) => kind === "update-after")
				.map(({ row }) => row.values),
			[
				[20, 10],
				[20, 10, 30],
				[10, 30],
			],
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("append-only distinct array savepoints continue retaining unique values", async () => {
	const directory = await mkdtemp(join(tmpdir(), "distinct-append-"));
	try {
		const path = join(directory, "distinct.savepoint");
		function build(values) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const source = env
				.fromCollection(values.map((x) => ({ x })))
				.uid("events");
			const table = TableEnvironment.create(env)
				.fromDataStream(source)
				.aggregate({
					groupBy: [],
					aggregates: [
						{
							function: "array_agg",
							column: "x",
							distinct: true,
							as: "values",
						},
					],
					uid: "distinct-array",
				});
			return { env, table };
		}
		const initial = build([10, 20, 10]);
		await changes(initial.env, initial.table);
		await initial.env.createSavepoint(path);
		const restored = build([10, 20, 10, 20, 30]);
		restored.env.restoreFromSavepoint(path);
		assert.deepEqual(await changes(restored.env, restored.table), [
			{ kind: "update-before", row: { values: [10, 20] } },
			{ kind: "update-after", row: { values: [10, 20] } },
			{ kind: "update-before", row: { values: [10, 20] } },
			{ kind: "update-after", row: { values: [10, 20, 30] } },
		]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
