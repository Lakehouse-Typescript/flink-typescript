import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function materialize(changes) {
	const counts = new Map();
	for (const { kind, row } of changes) {
		const key = JSON.stringify(row);
		const count = counts.get(key) ?? 0;
		if (kind === "insert" || kind === "update-after")
			counts.set(key, count + 1);
		else {
			assert.ok(count > 0, `Missing row ${key}`);
			if (count === 1) counts.delete(key);
			else counts.set(key, count - 1);
		}
	}
	return [...counts].flatMap(([key, count]) =>
		Array(count).fill(JSON.parse(key)),
	);
}

test("ordered predicate subqueries apply limits within each correlated scope", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 1 }, { id: 2 }, { id: 3 }),
		{ columns: ["id"] },
	);
	tables.createTemporaryView(
		"U",
		env.fromElements(
			{ team: 1, id: 1, score: 9 },
			{ team: 1, id: 2, score: 4 },
			{ team: 2, id: 2, score: 3 },
			{ team: 2, id: 3, score: 8 },
		),
		{ columns: ["team", "id", "score"] },
	);
	const cases = [
		[
			"SELECT t.id FROM T t WHERE t.id IN (SELECT u.id FROM U u WHERE u.team = t.id ORDER BY u.score DESC LIMIT 1)",
			[1],
		],
		[
			"SELECT t.id FROM T t WHERE t.id IN (SELECT u.id FROM U u WHERE u.team = t.id ORDER BY u.score DESC LIMIT 1 OFFSET 1)",
			[2],
		],
		[
			"SELECT t.id FROM T t WHERE EXISTS (SELECT u.id FROM U u WHERE u.team = t.id ORDER BY u.score DESC OFFSET 1 ROW FETCH NEXT 1 ROW ONLY)",
			[1, 2],
		],
		[
			"SELECT t.id FROM T t WHERE NOT EXISTS (SELECT * FROM U u WHERE u.team = t.id LIMIT 0)",
			[1, 2, 3],
		],
		[
			"SELECT t.id FROM T t WHERE t.id IN (SELECT u.id AS n FROM U u ORDER BY score * -1, n FETCH FIRST 2 ROWS ONLY)",
			[1, 3],
		],
		[
			"SELECT t.id FROM T t WHERE t.id IN (SELECT u.team AS n FROM U u GROUP BY u.team ORDER BY SUM(u.score) DESC LIMIT 1)",
			[1],
		],
		[
			"SELECT t.id FROM T t WHERE t.id IN (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 ORDER BY 1 DESC LIMIT 1)",
			[3],
		],
		[
			"SELECT t.id FROM T t WHERE t.id IN ((SELECT 1 UNION ALL SELECT 2 ORDER BY 1 DESC LIMIT 1) UNION ALL SELECT 3)",
			[2, 3],
		],
		[
			"SELECT t.id FROM T t WHERE EXISTS (SELECT * FROM U u ORDER BY 1 OFFSET 3 ROWS)",
			[1, 2, 3],
		],
		[
			"SELECT t.id FROM T t WHERE EXISTS (SELECT 1 FROM U u ORDER BY COUNT(*) LIMIT 1)",
			[1, 2, 3],
		],
		[
			"SELECT t.id FROM T t WHERE t.id IN (SELECT DISTINCT u.team AS n FROM U u ORDER BY u.team DESC LIMIT 1)",
			[2],
		],
		[
			"SELECT t.id FROM T t WHERE EXISTS (SELECT u.id FROM U u WHERE u.team = t.id ORDER BY t.id + u.score OFFSET 1 ROW)",
			[1, 2],
		],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries()) {
		const rows = materialize(
			sinks[index].valueFrom(result).map(({ value }) => value),
		);
		assert.deepEqual(rows.map(({ id }) => id).sort(), expected, sql);
	}
});

test("ordered subqueries track changing top rows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1 }, { id: 2 }), {
		columns: ["id"],
	});
	tables.createTemporaryView(
		"U",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { id: 1, score: 5 } },
				{ kind: "insert", row: { id: 2, score: 10 } },
				{ kind: "delete", row: { id: 2, score: 10 } },
			),
		),
		{ columns: ["id", "score"] },
	);
	const sink = tables
		.sqlQuery(
			"SELECT id FROM T WHERE id IN (SELECT id FROM U ORDER BY score DESC LIMIT 1)",
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const rows = materialize(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
	);
	assert.deepEqual(rows, [{ id: 1 }]);
});

test("ordered subqueries validate expressions and limits", () => {
	const tables = TableEnvironment.create(new StreamExecutionEnvironment());
	for (const sql of [
		"SELECT 1 WHERE EXISTS (SELECT 1 ORDER BY 0)",
		"SELECT 1 WHERE EXISTS (SELECT 1 ORDER BY 2)",
		"SELECT 1 WHERE EXISTS (SELECT 1 ORDER BY 1 NULLS MIDDLE)",
		"SELECT 1 WHERE EXISTS (SELECT 1 FETCH FIRST 2 ROWS WITH TIES)",
		"SELECT 1 WHERE EXISTS (SELECT 1 LIMIT 9007199254740992)",
		"SELECT 1 WHERE EXISTS (SELECT x FROM (VALUES (1)) v(x) ORDER BY SUM(x))",
		"SELECT 1 WHERE EXISTS (SELECT DISTINCT x FROM (VALUES (1, 2)) v(x, y) ORDER BY y)",
		"SELECT 1 WHERE EXISTS (SELECT 1 UNION SELECT 2 ORDER BY missing)",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});
