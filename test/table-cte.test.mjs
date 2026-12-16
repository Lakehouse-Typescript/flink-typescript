import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

test("WITH definitions share their input and resolve earlier names", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let reads = 0;
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 1 }, { id: 2 }, { id: 3 }).mapSync((row) => {
			reads++;
			return row;
		}),
		{ columns: ["id"] },
	);
	const sink = tables
		.sqlQuery(`
		WITH a(n) AS (SELECT id FROM T WHERE id > 1),
		     b AS (SELECT n FROM a WHERE n < 3)
		SELECT n FROM a UNION ALL SELECT n FROM b
	`)
		.toDataStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		sink
			.valueFrom(result)
			.map(({ value }) => value.n)
			.sort(),
		[2, 2, 3],
	);
	assert.equal(reads, 3);
});

test("nested WITH names shadow outer names and stay within their scope", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("x", env.fromElements({ n: 9 }), {
		columns: ["n"],
	});
	const sink = tables
		.sqlQuery(`
		WITH x AS (SELECT 1 AS n)
		SELECT a.n AS outer_n, b.n AS inner_n FROM x a
		JOIN (WITH x AS (SELECT 2 AS n) SELECT 1 AS id, n FROM x) b ON a.n = b.id
	`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const registered = tables
		.sqlQuery("SELECT n FROM x")
		.toDataStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		sink.valueFrom(result).map(({ value }) => value.row),
		[{ outer_n: 1, inner_n: 2 }],
	);
	assert.deepEqual(
		registered.valueFrom(result).map(({ value }) => value),
		[{ n: 9 }],
	);
});

test("WITH validates names, column counts and recursive declarations", () => {
	const tables = TableEnvironment.create(new StreamExecutionEnvironment());
	for (const sql of [
		"WITH x AS (SELECT 1 AS n), X AS (SELECT 2 AS n) SELECT n FROM x",
		"WITH x(a, b) AS (SELECT 1 AS n) SELECT a FROM x",
		"WITH RECURSIVE x AS (SELECT 1 AS n) SELECT n FROM x",
		"WITH x AS (SELECT 1 AS n) SELECT n FROM missing",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});
