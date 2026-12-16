import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

test("BETWEEN predicates use inclusive bounds and SQL null logic", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromCollection([null, -2, 0, 1, 2, 3, 4].map((x, id) => ({ id, x }))),
		{ columns: ["id", "x"] },
	);
	const cases = [
		["x BETWEEN -2 AND 1", [1, 2, 3]],
		["x NOT BETWEEN 0 AND 2", [1, 5, 6]],
		["(x + 1) BETWEEN 1 AND 3 AND id > 2", [3, 4]],
		["NOT (x BETWEEN NULL AND 2)", [5, 6]],
		["x NOT BETWEEN 2 AND NULL", [1, 2, 3]],
		["x BETWEEN 3 AND 1 OR x IS NULL", [0]],
		["(x) BETWEEN -2 AND (1 + 1)", [1, 2, 3, 4]],
	];
	const sinks = cases.map(([predicate]) =>
		tables
			.sqlQuery(`SELECT id FROM T WHERE ${predicate}`)
			.toDataStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [predicate, expected]] of cases.entries())
		assert.deepEqual(
			sinks[index]
				.valueFrom(result)
				.map(({ value }) => value.id)
				.sort((a, b) => a - b),
			expected,
			predicate,
		);
	for (const predicate of [
		"x BETWEEN 1",
		"x NOT BETWEEN 1 OR 2",
		"x BETWEEN 1 AND",
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT id FROM T WHERE ${predicate}`),
			TableQueryError,
		);
});

test("BETWEEN works in grouped and correlated predicates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ k: 1 }, { k: 1 }, { k: 2 }),
		{
			columns: ["k"],
		},
	);
	const sinks = [
		"SELECT k, COUNT(*) AS n FROM T GROUP BY k HAVING COUNT(*) BETWEEN 2 AND 3",
		"SELECT a.k FROM T a WHERE EXISTS (SELECT 1 FROM T b WHERE b.k BETWEEN a.k AND a.k + 1 AND b.k = 2)",
	].map((sql) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	const materialize = (sink) => {
		const counts = new Map();
		for (const {
			value: { kind, row },
		} of sink.valueFrom(result)) {
			const key = JSON.stringify(row);
			const delta = kind === "insert" || kind === "update-after" ? 1 : -1;
			counts.set(key, (counts.get(key) ?? 0) + delta);
		}
		return [...counts]
			.flatMap(([key, count]) => Array(count).fill(JSON.parse(key)))
			.sort((a, b) => a.k - b.k);
	};
	assert.deepEqual(materialize(sinks[0]), [{ k: 1, n: 2 }]);
	assert.deepEqual(materialize(sinks[1]), [{ k: 1 }, { k: 1 }, { k: 2 }]);
});
