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

async function collect(env, table, changes = false) {
	const sink = (
		changes ? table.toChangelogStream() : table.toDataStream()
	).sinkTo(collectSink());
	return sink.valueFrom(await env.execute()).map(({ value }) => value);
}

test("aggregate filters apply independently to grouped changes and HAVING", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ k: "a", x: 2, flag: true },
			{ k: "a", x: 2, flag: true },
			{ k: "a", x: 5, flag: false },
			{ k: "a", x: 9, flag: null },
			{ k: "b", x: 8, flag: true },
		),
		{ columns: ["k", "x", "flag"] },
	);
	const rows = await collect(
		env,
		tables.sqlQuery(`
		SELECT k, COUNT(*) FILTER (WHERE flag) AS yes,
		  SUM(x) FILTER (WHERE flag = TRUE) AS total,
		  COUNT(DISTINCT x) FILTER (WHERE flag IS NOT NULL AND flag) AS d,
		  SUM(x) FILTER (WHERE flag) + COUNT(*) FILTER (WHERE NOT flag) AS combined
		FROM T GROUP BY k
		HAVING COUNT(*) FILTER (WHERE flag) > 0 AND COUNT(*) FILTER (WHERE NOT flag) > 0
	`),
		true,
	);
	let current;
	for (const change of rows) {
		if (change.kind === "insert" || change.kind === "update-after")
			current = change.row;
		if (change.kind === "delete") current = undefined;
	}
	assert.deepEqual(current, { k: "a", yes: 2, total: 4, d: 1, combined: 5 });
});

test("filtered aggregates preserve empty groups and retract matching values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const input = tables.fromChangelogStream(
		env.fromElements(
			{ kind: "insert", row: { k: "a", x: 4, flag: true } },
			{ kind: "insert", row: { k: "a", x: 4, flag: false } },
			{ kind: "delete", row: { k: "a", x: 4, flag: true } },
		),
	);
	tables.createTemporaryView("T", input, { columns: ["k", "x", "flag"] });
	const rows = await collect(
		env,
		tables.sqlQuery(`SELECT k,
		COUNT(*) FILTER (WHERE flag) AS n, SUM(x) FILTER (WHERE flag) AS s,
		MIN(x) FILTER (WHERE flag) AS lo FROM T GROUP BY k`),
		true,
	);
	assert.deepEqual(rows.at(-1), {
		kind: "update-after",
		row: { k: "a", n: 0, s: null, lo: null },
	});
});

test("window filters can use window bounds and preserve groups", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ t: 1, x: 2 }, { t: 4, x: 5 }, { t: 11, x: 7 }),
		{ columns: ["t", "x"] },
	);
	const rows = await collect(
		env,
		tables.sqlQuery(`SELECT window_start AS s,
		COUNT(*) FILTER (WHERE window_start = 0) AS n,
		SUM(x) FILTER (WHERE x > 3) AS total
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_start, window_end`),
	);
	assert.deepEqual(
		rows.sort((a, b) => a.s - b.s),
		[
			{ s: 0, n: 2, total: 5 },
			{ s: 10, n: 0, total: 7 },
		],
	);
});

test("fixed window filters use input rows for incremental aggregation", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ t: 1, x: 2, flag: true },
			{ t: 4, x: 5, flag: false },
			{ t: 6, x: 7, flag: null },
			{ t: 11, x: 9, flag: true },
		),
		{ columns: ["t", "x", "flag"] },
	);
	const rows = await collect(
		env,
		tables.sqlQuery(`SELECT window_start AS s,
		COUNT(*) FILTER (WHERE flag) AS n, SUM(x) FILTER (WHERE x > 3) AS total
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_start, window_end`),
	);
	assert.deepEqual(
		rows.sort((a, b) => a.s - b.s),
		[
			{ s: 0, n: 1, total: 12 },
			{ s: 10, n: 1, total: 9 },
		],
	);
});

test("window filters resolve qualified input and window columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ t: 1, flag: true },
			{ t: 4, flag: false },
			{ t: 11, flag: true },
		),
		{ columns: ["t", "flag"] },
	);
	const rows = await collect(
		env,
		tables.sqlQuery(`SELECT window_start AS s,
		COUNT(*) FILTER (WHERE T.flag AND T.window_start = 0) AS n
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_start, window_end`),
	);
	assert.deepEqual(
		rows.sort((a, b) => a.s - b.s),
		[
			{ s: 0, n: 1 },
			{ s: 10, n: 0 },
		],
	);
});

test("filters resolve joined columns and grouped scalar subqueries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ k: "a", x: 2 }, { k: "a", x: 3 }),
		{ columns: ["k", "x"] },
	);
	tables.createTemporaryView("B", env.fromElements({ k: "a", flag: true }), {
		columns: ["k", "flag"],
	});
	const joined = await collect(
		env,
		tables.sqlQuery(`SELECT a.k, SUM(a.x) FILTER (WHERE b.flag) AS n
		FROM A a JOIN B b ON a.k = b.k GROUP BY a.k`),
		true,
	);
	assert.deepEqual(joined.at(-1).row, { k: "a", n: 5 });
	const scalar = await collect(
		env,
		tables.sqlQuery(`SELECT (SELECT COUNT(*) FILTER (WHERE flag) FROM B) AS n`),
		true,
	);
	assert.deepEqual(scalar.at(-1).row, { n: 1 });
});

test("scalar filter subqueries are evaluated before grouped and window aggregates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ k: "a", t: 1, x: 2 },
			{ k: "a", t: 4, x: 5 },
			{ k: "b", t: 11, x: 9 },
		),
		{ columns: ["k", "t", "x"] },
	);
	tables.createTemporaryView("B", env.fromElements({ x: 3 }), {
		columns: ["x"],
	});
	const finalRows = (changes, key) => {
		const rows = new Map();
		for (const { kind, row } of changes) {
			if (kind === "delete") rows.delete(row[key]);
			else if (kind !== "update-before") rows.set(row[key], row);
		}
		return [...rows.values()].sort((a, b) =>
			String(a[key]).localeCompare(String(b[key])),
		);
	};
	const grouped = await collect(
		env,
		tables.sqlQuery(`SELECT k, COUNT(*) AS n FROM T GROUP BY k
		HAVING COUNT(*) FILTER (WHERE x > (SELECT MAX(x) FROM B)) > 0`),
		true,
	);
	assert.deepEqual(finalRows(grouped, "k"), [
		{ k: "a", n: 2 },
		{ k: "b", n: 1 },
	]);
	const windowed = await collect(
		env,
		tables.sqlQuery(`SELECT window_start AS s,
		COUNT(*) FILTER (WHERE x > (SELECT MAX(x) FROM B)) AS n
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_start, window_end`),
		true,
	);
	assert.deepEqual(finalRows(windowed, "s"), [
		{ s: 0, n: 1 },
		{ s: 10, n: 1 },
	]);
});

test("aggregate filters evaluate membership and existence subqueries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ x: 2 }, { x: 5 }, { x: 9 }),
		{ columns: ["x"] },
	);
	tables.createTemporaryView("B", env.fromElements({ x: 5 }, { x: null }), {
		columns: ["x"],
	});
	const changes = await collect(
		env,
		tables.sqlQuery(
			`SELECT COUNT(*) FILTER (WHERE x IN (SELECT x FROM B)) AS present,
		COUNT(*) FILTER (WHERE x NOT IN (SELECT x FROM B)) AS absent,
		COUNT(*) FILTER (WHERE EXISTS (SELECT x FROM B b WHERE b.x > t.x)) AS smaller,
		SUM(CASE WHEN x IN (SELECT x FROM B) THEN x ELSE 0 END) AS via_case
		FROM T t`,
			{ subquery: { uid: "filter-subqueries" } },
		),
		true,
	);
	const final = changes
		.filter(({ kind }) => kind === "insert" || kind === "update-after")
		.at(-1);
	assert.deepEqual(final?.row, {
		present: 1,
		absent: 0,
		smaller: 1,
		via_case: 5,
	});
});

test("aggregate filter definitions are checked on savepoint restore", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-filter-"));
	try {
		const path = join(directory, "filter.savepoint");
		const build = (condition, records) => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"T",
				env.fromCollection(records).uid("source"),
			);
			const table = tables.sqlQuery(
				`SELECT k, SUM(x) FILTER (WHERE ${condition}) AS n FROM T GROUP BY k`,
				{ aggregate: { uid: "filtered" } },
			);
			return { env, table };
		};
		const records = [{ k: "a", x: 1 }];
		const initial = build("x > 0", records);
		await collect(initial.env, initial.table, true);
		await initial.env.createSavepoint(path);
		const later = [...records, { k: "a", x: 2 }];
		const restored = build("x > 0", later);
		restored.env.restoreFromSavepoint(path);
		await collect(restored.env, restored.table, true);
		const changed = build("x < 0", later);
		changed.env.restoreFromSavepoint(path);
		await assert.rejects(
			collect(changed.env, changed.table, true),
			/different definition/u,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("OVER filters respect frame retractions, distinct and expression projections", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, x: 1, flag: true },
			{ id: 2, x: 2, flag: false },
			{ id: 3, x: 1, flag: true },
			{ id: 4, x: 3, flag: true },
		),
		{ columns: ["id", "x", "flag"] },
	);
	const rows = await collect(
		env,
		tables.sqlQuery(`SELECT id,
		SUM(DISTINCT x) FILTER (WHERE flag) OVER w AS s,
		COUNT(DISTINCT x) FILTER (WHERE flag) OVER w AS d,
		COUNT(*) FILTER (WHERE NOT flag) OVER w + 10 AS n
		FROM T WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)`),
	);
	assert.deepEqual(
		rows.sort((a, b) => a.id - b.id),
		[
			{ id: 1, s: 1, d: 1, n: 10 },
			{ id: 2, s: 1, d: 1, n: 11 },
			{ id: 3, s: 1, d: 1, n: 11 },
			{ id: 4, s: 4, d: 2, n: 10 },
		],
	);
});

test("aggregate filters validate syntax and column references", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ x: 1 }), {
		columns: ["x"],
	});
	for (const sql of [
		"SELECT COUNT(*) FILTER WHERE x > 0 FROM T",
		"SELECT COUNT(*) FILTER (x > 0) FROM T",
		"SELECT COUNT(*) FILTER (WHERE x > 0 FROM T",
		"SELECT COUNT(*) FILTER (WHERE missing > 0) FROM T",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});
