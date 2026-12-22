import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";
import { JavaRandom } from "../dist/stream/table-random.js";

const vectors = JSON.parse(
	readFileSync(
		new URL("./fixtures/java-random/vectors.json", import.meta.url),
		"utf8",
	),
);
const vector = (seed) => vectors.find((entry) => entry.seed === String(seed));

test("seeded random values match Java for signed seeds and bounded integers", () => {
	for (const { seed, doubles, integers } of vectors) {
		const random = new JavaRandom(BigInt(seed));
		assert.deepEqual(
			doubles.map(() => random.nextDouble()),
			doubles,
			seed,
		);
		for (const [bound, expected] of Object.entries(integers)) {
			const bounded = new JavaRandom(BigInt(seed));
			assert.deepEqual(
				expected.map(() => bounded.nextInt(Number(bound))),
				expected,
				`${seed}, ${bound}`,
			);
		}
	}
	for (const bound of [0, -1, 1.5, 2147483648, NaN, Infinity])
		assert.throws(() => new JavaRandom(0).nextInt(bound), RangeError);
});

test("SQL random functions preserve literal sequences and evaluate row seeds separately", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const seeds = [42, 42, 0, -1, -2147483648, 2147483647, null];
	tables.createTemporaryView(
		"T",
		env.fromCollection(seeds.map((seed, id) => ({ id, seed, bound: 3 }))),
		{ columns: ["id", "seed", "bound"] },
	);
	const sink = tables
		.sqlQuery(`SELECT id, RAND(42) AS literal, RAND_INTEGER(42, 1073741825) AS bounded,
			RAND(seed) AS dynamic, RAND_INTEGER(seed, bound) AS dynamic_bound FROM T`)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await env.execute())
		.map(({ value }) => value)
		.sort((left, right) => left.id - right.id);
	assert.deepEqual(
		rows,
		seeds.map((seed, id) => ({
			id,
			literal: vector(42).doubles[id],
			bounded: vector(42).integers["1073741825"][id],
			dynamic: seed === null ? null : vector(seed).doubles[0],
			dynamic_bound: seed === null ? null : vector(seed).integers["3"][0],
		})),
	);
});

test("SQL random functions validate bounds and produce values in range without a seed", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromCollection(Array.from({ length: 20 }, (_, id) => ({ id }))),
		{
			columns: ["id"],
		},
	);
	const sink = tables
		.sqlQuery(
			"SELECT RAND() AS r, RAND_INTEGER(7) AS n, RAND(NULL) AS nil FROM T",
		)
		.toDataStream()
		.sinkTo(collectSink());
	for (const { value } of sink.valueFrom(await env.execute())) {
		assert.ok(value.r >= 0 && value.r < 1);
		assert.ok(Number.isInteger(value.n) && value.n >= 0 && value.n < 7);
		assert.equal(value.nil, null);
	}
	for (const expression of [
		"RAND_INTEGER(0)",
		"RAND_INTEGER(42, -1)",
		"RAND(1.5)",
		"RAND_INTEGER(2147483648)",
	]) {
		await assert.rejects(
			async () => {
				const invalid = new StreamExecutionEnvironment();
				TableEnvironment.create(invalid)
					.sqlQuery(`SELECT ${expression} AS value`)
					.toDataStream()
					.sinkTo(collectSink());
				await invalid.execute();
			},
			TableQueryError,
			expression,
		);
	}
});
