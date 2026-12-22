import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
} from "../dist/index.js";

function materialize(changes) {
	const rows = new Map();
	for (const { kind, row } of changes) {
		const key = JSON.stringify(row);
		const count =
			(rows.get(key)?.count ?? 0) +
			(kind === "insert" || kind === "update-after" ? 1 : -1);
		assert.ok(count >= 0);
		rows.set(key, { row, count });
	}
	return [...rows.values()].flatMap(({ row, count }) => Array(count).fill(row));
}

test("SQL retains numeric types through expressions and aggregates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"V",
		env.fromElements({ k: "a", d: 1.5 }, { k: "a", d: 2.5 }),
	);
	tables.createTemporaryView(
		"D",
		env.fromElements({ k: "a", d: 2 }, { k: "a", d: 4 }),
		{
			columns: ["k", "d"],
			columnTypes: { d: "DOUBLE" },
		},
	);
	tables.createTemporaryView("I", env.fromElements({ d: 2 }, { d: 4 }), {
		columns: ["d"],
		columnTypes: { d: "INT" },
	});
	const cases = [
		["SELECT k, SUM(d)/8 AS n FROM V GROUP BY k", [{ k: "a", n: 0.5 }]],
		["SELECT k, SUM(d)/8 AS n FROM D GROUP BY k", [{ k: "a", n: 0.75 }]],
		["SELECT (d*2)/4 AS n FROM D", [{ n: 1 }, { n: 2 }]],
		["SELECT SUM(CAST(d AS DOUBLE))/8 AS n FROM I", [{ n: 0.75 }]],
		["SELECT SUM(d)/8 AS n FROM I", [{ n: 0 }]],
		["SELECT d/8 AS n FROM (SELECT d FROM D) x", [{ n: 0.25 }, { n: 0.5 }]],
		["SELECT n/4 AS q FROM (SELECT d*2 AS n FROM D) x", [{ q: 1 }, { q: 2 }]],
		["SELECT n/8 AS q FROM (SELECT SUM(d) AS n FROM D) x", [{ q: 0.75 }]],
		["SELECT SUM(d)/8 AS n FROM D HAVING SUM(d)/8 > 0.5", [{ n: 0.75 }]],
	];
	const sinks = cases.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, expected]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			expected,
			sql,
		);
});

test("SQL updates floating aggregate types after retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"V",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { d: 1.5 } },
				{ kind: "insert", row: { d: 2 } },
				{ kind: "delete", row: { d: 1.5 } },
			),
		),
		{ columns: ["d"] },
	);
	const sink = tables
		.sqlQuery("SELECT SUM(d)/8 AS n FROM V")
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		[{ n: 0.25 }],
	);
});

test("view numeric types are validated", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	assert.throws(
		() =>
			tables.createTemporaryView("A", env.fromElements({ d: 1 }), {
				columns: ["d"],
				columnTypes: { other: "DOUBLE" },
			}),
		TypeError,
	);
	assert.throws(
		() =>
			tables.createTemporaryView("B", env.fromElements({ d: 1 }), {
				columnTypes: { d: "STRING" },
			}),
		TypeError,
	);
});
