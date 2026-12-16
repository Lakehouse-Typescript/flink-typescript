import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function materialize(changes) {
	const rows = new Map();
	for (const { kind, row } of changes) {
		const token = JSON.stringify(row);
		const count = rows.get(token) ?? 0;
		if (kind === "insert" || kind === "update-after")
			rows.set(token, count + 1);
		else {
			assert.ok(count > 0, `Missing row ${token}`);
			if (count === 1) rows.delete(token);
			else rows.set(token, count - 1);
		}
	}
	return [...rows].flatMap(([token, count]) =>
		Array.from({ length: count }, () => JSON.parse(token)),
	);
}

async function query(tables, env, sql, options) {
	const sink = tables
		.sqlQuery(sql, options)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("qualify");
	return sink.valueFrom(result).map(({ value }) => value);
}

function sorted(rows) {
	return rows.sort((a, b) => a.id - b.id);
}

test("QUALIFY combines aliases, source columns, arithmetic and SQL nulls", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, team: "a", score: 8, active: true },
			{ id: 2, team: "a", score: 8, active: false },
			{ id: 3, team: "a", score: 4, active: true },
			{ id: 4, team: "b", score: null, active: true },
			{ id: 5, team: "b", score: 6, active: true },
		),
		{ columns: ["id", "team", "score", "active"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT id, RANK() OVER w AS r, DENSE_RANK() OVER w AS d,
		       ROW_NUMBER() OVER (PARTITION BY team ORDER BY id) + 10 AS n
		FROM T
		WINDOW w AS (PARTITION BY team ORDER BY score DESC NULLS LAST)
		QUALIFY (r <= 2 AND active = TRUE AND d IN (1, 2))
		    OR (score IS NULL AND n > 10)
	`,
	);
	assert.deepEqual(sorted(materialize(result)), [
		{ id: 1, r: 1, d: 1, n: 11 },
		{ id: 4, r: 2, d: 2, n: 11 },
		{ id: 5, r: 1, d: 1, n: 12 },
	]);
});

test("inline rankings and projected expressions can be combined with QUALIFY", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, score: 4 },
			{ id: 2, score: 9 },
			{ id: 3, score: 6 },
		),
		{ columns: ["id", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT id, CASE WHEN score > 5 THEN ROW_NUMBER() OVER (ORDER BY id) ELSE 0 END AS n
		FROM T
		QUALIFY ROW_NUMBER() OVER (ORDER BY score DESC) <= 1.5
		   AND NOT (n = 0 OR score IS NULL)
	`,
	);
	assert.deepEqual(materialize(result), [{ id: 2, n: 2 }]);
});

test("QUALIFY supports source-only projections and preserves star columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, score: 4 },
			{ id: 2, score: 9 },
			{ id: 3, score: null },
		),
		{ columns: ["id", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT * FROM T t
		QUALIFY ROW_NUMBER() OVER (ORDER BY t.score DESC NULLS LAST) <= 2
		    AND t.score IS NOT NULL
	`,
	);
	assert.deepEqual(sorted(materialize(result)), [
		{ id: 1, score: 4 },
		{ id: 2, score: 9 },
	]);
});

test("rankings combine with OVER aggregates and navigation", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, score: 4 },
			{ id: 2, score: 9 },
			{ id: 3, score: 6 },
		),
		{ columns: ["id", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT id, SUM(score) OVER (ORDER BY id) AS total,
		       LAG(score) OVER (ORDER BY id) AS previous,
		       RANK() OVER (ORDER BY score DESC) AS r
		FROM T
		QUALIFY r <= 2 AND total > 10
	`,
	);
	assert.deepEqual(sorted(materialize(result)), [
		{ id: 2, total: 13, previous: 4, r: 1 },
		{ id: 3, total: 19, previous: 9, r: 2 },
	]);
});

test("QUALIFY with OVER and no ranking filters projected values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, score: 4 },
			{ id: 2, score: 9 },
			{ id: 3, score: 6 },
		),
		{ columns: ["id", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT id, SUM(score) OVER (ORDER BY id) AS total
		FROM T QUALIFY total > 10 AND id < 3
	`,
	);
	assert.deepEqual(materialize(result), [{ id: 2, total: 13 }]);
});

test("multiple ranks track updates and retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = { id: 1, team: "a", score: 4 };
	const b = { id: 2, team: "a", score: 8 };
	const c = { id: 3, team: "a", score: 8 };
	const d = { id: 2, team: "a", score: 2 };
	const events = [
		{ kind: "insert", row: a },
		{ kind: "insert", row: b },
		{ kind: "insert", row: c },
		{ kind: "update-before", row: b },
		{ kind: "update-after", row: d },
		{ kind: "delete", row: c },
	];
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(env.fromElements(...events)),
		{ columns: ["id", "team", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT id, RANK() OVER (PARTITION BY team ORDER BY score DESC) AS r,
		       ROW_NUMBER() OVER (PARTITION BY team ORDER BY id) AS n
		FROM T QUALIFY r <= 1 AND n <= 2
	`,
		{ rank: { uid: "multi-rank", parallelism: 2 } },
	);
	assert.deepEqual(materialize(result), [{ id: 1, r: 1, n: 1 }]);
});

test("windowed multiple ranks finalize and release state", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, ts: 1, score: 4 },
			{ id: 2, ts: 2, score: 9 },
			{ id: 3, ts: 11, score: 6 },
		),
		{ columns: ["id", "ts", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT window_start AS s, id,
		       RANK() OVER (PARTITION BY window_start, window_end ORDER BY score DESC) AS r,
		       ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY id) AS n
		FROM TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL '10' MILLISECONDS)
		QUALIFY r = 1 AND n >= 1
	`,
	);
	assert.deepEqual(sorted(materialize(result)), [
		{ s: 0, id: 2, r: 1, n: 2 },
		{ s: 10, id: 3, r: 1, n: 1 },
	]);
	assert.ok(result.every(({ kind }) => kind === "insert"));
});

test("ranked joins resolve qualified and unqualified input columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("A", env.fromElements({ id: 1 }, { id: 2 }), {
		columns: ["id"],
	});
	tables.createTemporaryView(
		"B",
		env.fromElements({ id: 1, score: 4 }, { id: 2, score: 9 }),
		{ columns: ["id", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT a.id AS id, RANK() OVER (ORDER BY b.score DESC) AS r,
		       DENSE_RANK() OVER (ORDER BY b.score) AS d
		FROM A a JOIN B b ON a.id = b.id
		QUALIFY r = 1 AND d = 2
	`,
	);
	assert.deepEqual(materialize(result), [{ id: 2, r: 1, d: 2 }]);
});

test("QUALIFY validates window functions and referenced columns", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1 }), {
		columns: ["id"],
	});
	for (const sql of [
		"SELECT id FROM T QUALIFY id > 0 AND id < 3",
		"SELECT RANK() OVER (ORDER BY id) AS r FROM T QUALIFY r = 1 AND missing = 1",
		"SELECT RANK() OVER (ORDER BY id) AS r FROM T QUALIFY r = 1 AND RANK() OVER missing = 1",
		"SELECT RANK() OVER (ORDER BY id) AS r, COUNT(*) AS c FROM T",
		"SELECT *, RANK() OVER (ORDER BY id) AS id, DENSE_RANK() OVER (ORDER BY id) AS d FROM T",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});

test("inline OVER expressions and COALESCE can use window values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, score: 4 },
			{ id: 2, score: 9 },
			{ id: 3, score: 6 },
		),
		{ columns: ["id", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT id, COALESCE(ROW_NUMBER() OVER (ORDER BY id), 0) AS n
		FROM T
		QUALIFY SUM(score) OVER (ORDER BY id) > 10
		    AND LAG(score) OVER (ORDER BY id) = 4
	`,
	);
	assert.deepEqual(materialize(result), [{ id: 2, n: 2 }]);
});

test("multiple ranking changelogs agree with a recomputed reference", async () => {
	let seed = 91;
	const random = (max) => {
		seed = (seed * 48271) % 2147483647;
		return seed % max;
	};
	const active = new Map();
	const events = [];
	for (let index = 0; index < 100; index++) {
		const id = random(15);
		const previous = active.get(id);
		if (previous) {
			events.push({ kind: "delete", row: previous });
			active.delete(id);
		}
		if (!previous || random(3)) {
			const row = { id, team: id % 3, score: random(5) };
			active.set(id, row);
			events.push({ kind: "insert", row });
		}
	}
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(env.fromElements(...events)),
		{ columns: ["id", "team", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT id, RANK() OVER (PARTITION BY team ORDER BY score DESC) AS r,
		       DENSE_RANK() OVER (PARTITION BY team ORDER BY score DESC) AS d,
		       ROW_NUMBER() OVER (PARTITION BY team ORDER BY score DESC, id) AS n
		FROM T QUALIFY (r <= 3 AND n >= 2) OR d = 3
	`,
	);
	const expected = [];
	for (const team of [0, 1, 2]) {
		const rows = [...active.values()]
			.filter((row) => row.team === team)
			.sort((a, b) => b.score - a.score || a.id - b.id);
		let r = 0;
		let d = 0;
		for (const [index, row] of rows.entries()) {
			if (!index || row.score !== rows[index - 1].score) {
				r = index + 1;
				d++;
			}
			const n = index + 1;
			if ((r <= 3 && n >= 2) || d === 3) expected.push({ id: row.id, r, d, n });
		}
	}
	assert.deepEqual(sorted(materialize(result)), sorted(expected));
});

test("multiple rankings restore after rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return snapshots.get(path);
		},
	};
	const rows = [
		{ id: 1, team: "a", score: 9 },
		{ id: 2, team: "a", score: 5 },
		{ id: 3, team: "a", score: 1 },
		{ id: 4, team: "b", score: 7 },
	];
	let ready;
	const started = new Promise((resolve) => {
		ready = resolve;
	});
	function source() {
		let restored = false;
		return {
			checkpointMode: "request",
			restoreState(state) {
				restored = state?.started === true;
			},
			snapshotState() {
				return { started: true };
			},
			openWithCheckpoints(context) {
				if (restored)
					return [{ kind: "record", value: { kind: "delete", row: rows[0] } }];
				return (async function* () {
					for (const row of rows)
						yield { kind: "record", value: { kind: "insert", row } };
					ready();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	}
	function build(parallelism) {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			tables.fromChangelogStream(env.fromSource(source()).uid("source")),
			{ columns: ["id", "team", "score"] },
		);
		const table = tables.sqlQuery(
			`
			SELECT id, RANK() OVER (PARTITION BY team ORDER BY score DESC) AS r,
			       ROW_NUMBER() OVER (PARTITION BY team ORDER BY id) AS n
			FROM T QUALIFY r <= 2 AND n >= 1
		`,
			{ rank: { uid: "rank", parallelism } },
		);
		return { env, table };
	}
	const first = build(2);
	const initial = [];
	first.table.toChangelogStream().forEach((change) => {
		initial.push(change);
	});
	const running = first.env.submit("save");
	await started;
	await running.triggerSavepoint("memory://multiple-ranks");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://multiple-ranks");
	const sink = restored.table.toChangelogStream().sinkTo(collectSink());
	const result = await restored.env.execute("restore");
	assert.deepEqual(
		sorted(
			materialize([
				...initial,
				...sink.valueFrom(result).map(({ value }) => value),
			]),
		),
		[
			{ id: 2, r: 1, n: 1 },
			{ id: 3, r: 2, n: 2 },
			{ id: 4, r: 1, n: 1 },
		],
	);
});

test("ranked derived tables compose with ordering and limits", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, score: 4 },
			{ id: 2, score: 9 },
			{ id: 3, score: 6 },
		),
		{ columns: ["id", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT id, r FROM (
			SELECT id, RANK() OVER (ORDER BY score DESC) AS r,
			       DENSE_RANK() OVER (ORDER BY id) AS d
			FROM T QUALIFY r <= 2 AND d > 0
		) ranked ORDER BY r LIMIT 1
	`,
	);
	assert.deepEqual(materialize(result), [{ id: 2, r: 1 }]);
	assert.throws(
		() =>
			tables.sqlQuery("SELECT id FROM T ORDER BY RANK() OVER (ORDER BY score)"),
		/Project OVER or ranking expressions/u,
	);
});

test("a global rank before a window rank keeps updating historical rows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, ts: 1, score: 4 },
			{ id: 2, ts: 2, score: 9 },
			{ id: 3, ts: 11, score: 12 },
		),
		{ columns: ["id", "ts", "score"] },
	);
	const result = await query(
		tables,
		env,
		`
		SELECT id, ROW_NUMBER() OVER (ORDER BY score DESC) AS global_rank,
		       RANK() OVER (PARTITION BY window_start, window_end ORDER BY score DESC) AS local_rank
		FROM TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL '10' MILLISECONDS)
		QUALIFY global_rank <= 2 AND local_rank = 1
	`,
	);
	assert.deepEqual(sorted(materialize(result)), [
		{ id: 2, global_rank: 2, local_rank: 1 },
		{ id: 3, global_rank: 1, local_rank: 1 },
	]);
});

test("mixed star projections detect duplicate columns without a declared schema", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1, score: 4 }));
	await assert.rejects(
		query(
			tables,
			env,
			`
		SELECT *, RANK() OVER (ORDER BY score) AS id,
		       DENSE_RANK() OVER (ORDER BY score) AS d FROM T
	`,
		),
		/Duplicate output column id/u,
	);
});

test("qualified window columns work in projections, filters and rankings", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 1, ts: 1, score: 4 }, { id: 2, ts: 2, score: 9 }),
		{ columns: ["id", "ts", "score"] },
	);
	const window = "TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL '10' MILLISECONDS)";
	const general = tables
		.sqlQuery(`
		SELECT T.id, RANK() OVER (PARTITION BY window_start, window_end ORDER BY T.score DESC) AS r
		FROM ${window} WHERE T.score > 5 QUALIFY r = 1 AND T.id = 2
	`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const simple = tables
		.sqlQuery(`
		SELECT T.id, ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY T.score DESC) AS r
		FROM ${window} WHERE T.score > 5 QUALIFY r = 1
	`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const star = tables
		.sqlQuery(`SELECT * FROM ${window} WHERE T.score > 5`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	const values = (sink) =>
		materialize(sink.valueFrom(result).map(({ value }) => value));
	assert.deepEqual(values(general), [{ id: 2, r: 1 }]);
	assert.deepEqual(values(simple), [{ id: 2, r: 1 }]);
	assert.deepEqual(values(star), [
		{ id: 2, ts: 2, score: 9, window_start: 0, window_end: 10, window_time: 9 },
	]);
});
