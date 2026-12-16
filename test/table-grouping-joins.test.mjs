import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function setup() {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromCollection([
			{ id: 1, a: "X", v: 2 },
			{ id: 2, a: "Y", v: 3 },
			{ id: 3, a: "X", v: 4 },
		]),
		{ columns: ["id", "a", "v"] },
	);
	tables.createTemporaryView(
		"B",
		env.fromCollection([
			{ id: 1, b: 1 },
			{ id: 2, b: 2 },
			{ id: 3, b: 1 },
		]),
		{ columns: ["id", "b"] },
	);
	return { env, tables };
}

async function run(sql) {
	const { env, tables } = setup();
	const sink = tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink());
	const changes = sink.valueFrom(await env.execute("joined grouping"));
	const rows = new Map();
	for (const {
		value: { kind, row },
	} of changes) {
		const key = JSON.stringify(row);
		const count = rows.get(key) ?? 0;
		if (kind === "insert" || kind === "update-after") rows.set(key, count + 1);
		else {
			assert.ok(count > 0, `Missing row ${key}`);
			if (count === 1) rows.delete(key);
			else rows.set(key, count - 1);
		}
	}
	return [...rows].flatMap(([key, count]) => Array(count).fill(key)).sort();
}

const from = "FROM A x JOIN B y ON x.id = y.id";
const expected = (rows) => rows.map((row) => JSON.stringify(row)).sort();

test("joined grouping resolves unique qualified and unqualified columns", async () => {
	const rows = expected([
		{ k: "X", g: 0, n: 2 },
		{ k: "Y", g: 0, n: 1 },
		{ k: null, g: 1, n: 3 },
	]);
	for (const select of [
		`SELECT a AS k, GROUPING(x.a) AS g, COUNT(*) AS n ${from} GROUP BY ROLLUP(x.a)`,
		`SELECT x.a AS k, GROUPING(a) AS g, COUNT(*) AS n ${from} GROUP BY ROLLUP(a)`,
	])
		assert.deepEqual(await run(select), rows);
	assert.deepEqual(
		await run(`SELECT a AS k, COUNT(*) AS n ${from} GROUP BY x.a`),
		expected([
			{ k: "X", n: 2 },
			{ k: "Y", n: 1 },
		]),
	);
});

test("joined grouping resolves expressions and preserves distinct qualified keys", async () => {
	assert.deepEqual(
		await run(`SELECT LOWER(a) AS k, GROUPING(LOWER(x.a)) AS g, COUNT(*) AS n
			${from} GROUP BY ROLLUP(LOWER(x.a)) HAVING LOWER(a) IS NOT NULL`),
		expected([
			{ k: "x", g: 0, n: 2 },
			{ k: "y", g: 0, n: 1 },
		]),
	);
	assert.deepEqual(
		await run(`SELECT x.id AS a_id, y.id AS b_id, GROUPING(x.id,y.id) AS g, COUNT(*) AS n
			${from} GROUP BY ROLLUP(x.id,y.id)`),
		expected([
			{ a_id: 1, b_id: 1, g: 0, n: 1 },
			{ a_id: 2, b_id: 2, g: 0, n: 1 },
			{ a_id: 3, b_id: 3, g: 0, n: 1 },
			{ a_id: 1, b_id: null, g: 1, n: 1 },
			{ a_id: 2, b_id: null, g: 1, n: 1 },
			{ a_id: 3, b_id: null, g: 1, n: 1 },
			{ a_id: null, b_id: null, g: 3, n: 3 },
		]),
	);
});

test("joined grouping rejects ambiguous and unknown columns", () => {
	const { tables } = setup();
	for (const sql of [
		`SELECT id, COUNT(*) AS n ${from} GROUP BY x.id`,
		`SELECT x.id, COUNT(*) AS n ${from} GROUP BY id`,
		`SELECT LOWER(id) AS k, COUNT(*) AS n ${from} GROUP BY LOWER(x.id)`,
		`SELECT GROUPING(id) AS g, COUNT(*) AS n ${from} GROUP BY ROLLUP(x.id)`,
		`SELECT x.a, COUNT(*) AS n ${from} GROUP BY y.a`,
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});

test("joined grouping resolves ordering references and expressions", async () => {
	const rows = expected([
		{ k: "X", n: 2 },
		{ k: "Y", n: 1 },
	]);
	for (const sql of [
		`SELECT x.a AS k, COUNT(*) AS n ${from} GROUP BY x.a ORDER BY a`,
		`SELECT a AS k, COUNT(*) AS n ${from} GROUP BY a ORDER BY x.a`,
		`SELECT x.a AS k, COUNT(*) AS n ${from} GROUP BY ROLLUP(x.a) ORDER BY n+1 DESC`,
	])
		assert.deepEqual(
			await run(sql),
			sql.includes("ROLLUP")
				? [...rows, JSON.stringify({ k: null, n: 3 })].sort()
				: rows,
		);
	assert.deepEqual(
		await run(`SELECT LOWER(a) AS k, COUNT(*) AS n ${from}
		 GROUP BY ROLLUP(LOWER(x.a)) ORDER BY LOWER(a)`),
		expected([
			{ k: "x", n: 2 },
			{ k: "y", n: 1 },
			{ k: null, n: 3 },
		]),
	);
	assert.deepEqual(
		await run(`SELECT a AS k, GROUPING(x.a) AS g, COUNT(*) AS n ${from}
		 GROUP BY ROLLUP(x.a) ORDER BY GROUPING(a) DESC, a`),
		expected([
			{ k: "X", g: 0, n: 2 },
			{ k: "Y", g: 0, n: 1 },
			{ k: null, g: 1, n: 3 },
		]),
	);
});

test("joined grouping resolves correlated subquery ordering", async () => {
	assert.deepEqual(
		await run(`SELECT a AS k FROM A WHERE 1 IN (
		 SELECT b ${from} GROUP BY b ORDER BY y.b FETCH FIRST 1 ROW ONLY)`),
		expected([{ k: "X" }, { k: "X" }, { k: "Y" }]),
	);
});

test("joined grouping resolves through derived tables and CTE scopes", async () => {
	const rows = expected([
		{ k: "X", g: 0, n: 2 },
		{ k: "Y", g: 0, n: 1 },
		{ k: null, g: 1, n: 3 },
	]);
	for (const sql of [
		`WITH C AS (SELECT id, a FROM A) SELECT a AS k, GROUPING(x.a) AS g, COUNT(*) AS n
		 FROM C x JOIN B y ON x.id = y.id GROUP BY ROLLUP(x.a)`,
		`SELECT a AS k, GROUPING(x.a) AS g, COUNT(*) AS n
		 FROM (SELECT id, a FROM A) x JOIN B y ON x.id = y.id GROUP BY ROLLUP(x.a)`,
	])
		assert.deepEqual(await run(sql), rows);
	assert.deepEqual(
		await run(`SELECT a AS k FROM A WHERE EXISTS (
		 WITH C AS (SELECT id, a FROM A)
		 SELECT 1 FROM C x JOIN B y ON x.id = y.id GROUP BY ROLLUP(x.a)
		 HAVING GROUPING(a) = 1)`),
		expected([{ k: "X" }, { k: "X" }, { k: "Y" }]),
	);
});
