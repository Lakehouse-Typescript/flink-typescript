import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

async function changes(env, table) {
	const sink = table.toChangelogStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("rank query"))
		.map(({ value }) => value);
}

function materialize(changelog) {
	const rows = new Map();
	for (const { kind, row } of changelog) {
		const key = JSON.stringify(row);
		const count = rows.get(key) ?? 0;
		if (kind === "insert" || kind === "update-after") rows.set(key, count + 1);
		else {
			assert.ok(count > 0, `missing ${key}`);
			if (count === 1) rows.delete(key);
			else rows.set(key, count - 1);
		}
	}
	return [...rows].flatMap(([key, count]) =>
		Array.from({ length: count }, () => JSON.parse(key)),
	);
}

test("ROW_NUMBER ranks partitions with multiple sort keys and null placement", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ team: "a", id: 1, score: 5 },
			{ team: "a", id: 2, score: null },
			{ team: "a", id: 3, score: 8 },
			{ team: "a", id: 4, score: 8 },
			{ team: "b", id: 5, score: 1 },
		),
		{ columns: ["team", "id", "score"] },
	);
	const result = await changes(
		env,
		tables.sqlQuery(
			`
		SELECT team, id, ROW_NUMBER() OVER (
			PARTITION BY team ORDER BY score DESC NULLS LAST, id ASC
		) AS rn FROM T QUALIFY rn <= 2`,
			{ rank: { uid: "rank", parallelism: 2 } },
		),
	);
	assert.deepEqual(
		materialize(result).sort((a, b) => a.id - b.id),
		[
			{ team: "a", id: 3, rn: 1 },
			{ team: "a", id: 4, rn: 2 },
			{ team: "b", id: 5, rn: 1 },
		],
	);
	assert.ok(result.some(({ kind }) => kind === "update-before"));
});

test("inline ranks omit rank churn and respect filters and duplicates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: "a", score: 2 },
			{ id: "a", score: 2 },
			{ id: "b", score: 3 },
			{ id: "c", score: 0 },
		),
		{ columns: ["id", "score"] },
	);
	const result = await changes(
		env,
		tables.sqlQuery(`
		SELECT id FROM T WHERE score > 0
		QUALIFY ROW_NUMBER() OVER (ORDER BY score DESC, id) <= 2`),
	);
	assert.deepEqual(
		materialize(result).sort((a, b) => a.id.localeCompare(b.id)),
		[{ id: "a" }, { id: "b" }],
	);
	assert.equal(result.length, 4);
});

test("retractions expose previously ranked rows and remove duplicates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = { team: "a", id: "a", score: 8 };
	const b = { team: "a", id: "b", score: 5 };
	const c = { team: "a", id: "c", score: 1 };
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: a },
				{ kind: "insert", row: a },
				{ kind: "insert", row: b },
				{ kind: "insert", row: c },
				{ kind: "delete", row: a },
				{ kind: "update-before", row: a },
				{ kind: "update-after", row: { ...a, score: 2 } },
			),
		),
		{ columns: ["team", "id", "score"] },
	);
	const result = await changes(
		env,
		tables.sqlQuery(`
		SELECT id, score, ROW_NUMBER() OVER (PARTITION BY team ORDER BY score DESC, id) AS rn
		FROM T QUALIFY rn <= 2`),
	);
	assert.deepEqual(
		materialize(result).sort((a, b) => a.rn - b.rn),
		[
			{ id: "b", score: 5, rn: 1 },
			{ id: "a", score: 2, rn: 2 },
		],
	);
});

test("rank queries compose with joins, window projections and distinct", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ id: 1, v: 10 }, { id: 2, v: 20 }),
		{ columns: ["id", "v"] },
	);
	tables.createTemporaryView(
		"B",
		env.fromElements({ id: 1, score: 2 }, { id: 2, score: 5 }),
		{ columns: ["id", "score"] },
	);
	const joined = tables.sqlQuery(`SELECT DISTINCT a.id AS id, b.score AS score
		FROM A a JOIN B b ON a.id = b.id
		QUALIFY ROW_NUMBER() OVER (ORDER BY b.score DESC) = 1`);
	const windowed = tables.sqlQuery(`SELECT window_start AS s, v
		FROM TUMBLE(TABLE A, DESCRIPTOR(id), INTERVAL '10' MILLISECONDS)
		QUALIFY ROW_NUMBER() OVER (ORDER BY id DESC) <= 1`);
	const a = joined.toChangelogStream().sinkTo(collectSink());
	const b = windowed.toChangelogStream().sinkTo(collectSink());
	const result = await env.execute("rank composition");
	assert.deepEqual(materialize(a.valueFrom(result).map(({ value }) => value)), [
		{ id: 2, score: 5 },
	]);
	assert.deepEqual(materialize(b.valueFrom(result).map(({ value }) => value)), [
		{ s: 0, v: 20 },
	]);
});

test("rank validation and invalid retractions fail clearly", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1 }), {
		columns: ["id"],
	});
	for (const query of [
		"SELECT ROW_NUMBER(1) OVER (ORDER BY id) AS rn FROM T",
		"SELECT id FROM T QUALIFY ROW_NUMBER() OVER (ORDER BY id) <=",
		"SELECT id FROM T QUALIFY ROW_NUMBER() OVER (ORDER BY id) = missing",
		"SELECT id FROM T QUALIFY ROW_NUMBER() OVER (PARTITION BY id) <= 1",
		"SELECT id FROM T QUALIFY ROW_NUMBER() OVER (ORDER BY missing) <= 1",
		"SELECT id FROM T QUALIFY id <= 1",
	])
		assert.throws(() => tables.sqlQuery(query), TableQueryError, query);
	assert.throws(
		() => tables.sqlQuery("SELECT id FROM T", { rank: {} }),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables.sqlQuery(
				"SELECT id FROM T QUALIFY ROW_NUMBER() OVER (ORDER BY id) <= 1",
				{ rank: { parallelism: 2 } },
			),
		RangeError,
	);
	tables.createTemporaryView(
		"Bad",
		tables.fromChangelogStream(
			env.fromElements({ kind: "delete", row: { id: 1 } }),
		),
		{ columns: ["id"] },
	);
	await assert.rejects(
		changes(
			env,
			tables.sqlQuery(
				"SELECT id FROM Bad QUALIFY ROW_NUMBER() OVER (ORDER BY id) <= 1",
			),
		),
		/missing ranked row/u,
	);
});

test("rank state restores and exposes lower rows after rescaling", async () => {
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
		{ team: "a", id: "a1", score: 9 },
		{ team: "a", id: "a2", score: 5 },
		{ team: "a", id: "a3", score: 1 },
		{ team: "b", id: "b1", score: 7 },
	];
	let ready;
	const started = new Promise((resolve) => {
		ready = resolve;
	});
	const source = () => {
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
					return [
						{ kind: "record", value: { kind: "delete", row: rows[0] } },
						{
							kind: "record",
							value: {
								kind: "insert",
								row: { team: "b", id: "b2", score: 10 },
							},
						},
					];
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
	};
	const build = (parallelism) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			tables.fromChangelogStream(env.fromSource(source()).uid("source")),
			{ columns: ["team", "id", "score"] },
		);
		const table = tables.sqlQuery(
			`SELECT team, id, ROW_NUMBER() OVER (
			PARTITION BY team ORDER BY score DESC, id) AS rn FROM T QUALIFY rn <= 2`,
			{ rank: { uid: "ranking", parallelism } },
		);
		return { env, table };
	};
	const first = build(2);
	const initial = [];
	first.table.toChangelogStream().forEach((change) => {
		initial.push(change);
	});
	const running = first.env.submit("save ranking");
	await started;
	await running.triggerSavepoint("memory://ranking");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://ranking");
	const updates = await changes(restored.env, restored.table);
	assert.deepEqual(
		materialize([...initial, ...updates]).sort(
			(a, b) => a.team.localeCompare(b.team) || a.rn - b.rn,
		),
		[
			{ team: "a", id: "a2", rn: 1 },
			{ team: "a", id: "a3", rn: 2 },
			{ team: "b", id: "b2", rn: 1 },
			{ team: "b", id: "b1", rn: 2 },
		],
	);
});

test("ranked changelogs agree with a recomputed result after mixed changes", async () => {
	let seed = 47;
	const random = (max) => {
		seed = (seed * 48271) % 2147483647;
		return seed % max;
	};
	const active = new Map();
	const events = [];
	for (let index = 0; index < 150; index++) {
		const id = random(18);
		const previous = active.get(id);
		if (previous) {
			events.push({ kind: "delete", row: previous });
			active.delete(id);
		}
		if (!previous || random(3) !== 0) {
			const row = { id, team: id % 3, score: random(8) };
			active.set(id, row);
			events.push({ kind: "insert", row });
		}
	}
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(env.fromCollection(events)),
		{ columns: ["id", "team", "score"] },
	);
	const result = await changes(
		env,
		tables.sqlQuery(
			`SELECT id, team, score,
		ROW_NUMBER() OVER (PARTITION BY team ORDER BY score DESC, id) AS rn
		FROM T QUALIFY rn <= 3`,
			{ rank: { parallelism: 3 } },
		),
	);
	const expected = [0, 1, 2].flatMap((team) =>
		[...active.values()]
			.filter((row) => row.team === team)
			.sort((a, b) => b.score - a.score || a.id - b.id)
			.slice(0, 3)
			.map((row, index) => ({ ...row, rn: index + 1 })),
	);
	const sort = (a, b) => a.team - b.team || a.rn - b.rn;
	assert.deepEqual(materialize(result).sort(sort), expected.sort(sort));
});

test("rank projections can include all input columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 1, score: 2 }, { id: 2, score: 5 }),
		{ columns: ["id", "score"] },
	);
	const result = await changes(
		env,
		tables.sqlQuery(`SELECT *,
		ROW_NUMBER() OVER (ORDER BY t.score DESC) AS row_number
		FROM T t QUALIFY row_number <= 1`),
	);
	assert.deepEqual(materialize(result), [{ id: 2, score: 5, row_number: 1 }]);
	assert.throws(
		() =>
			tables.sqlQuery(`SELECT *, ROW_NUMBER() OVER (ORDER BY id) AS score
		FROM T QUALIFY score <= 1`),
		/Duplicate output column/u,
	);
	assert.throws(() => tables.sqlQuery("SELECT *, id FROM T"), TableQueryError);
});

test("RANK and DENSE_RANK include ties with their respective gaps", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ team: "a", id: 1, score: 10 },
			{ team: "a", id: 2, score: 10 },
			{ team: "a", id: 3, score: 9 },
			{ team: "a", id: 4, score: 8 },
			{ team: "b", id: 5, score: null },
			{ team: "b", id: 6, score: null },
		),
		{ columns: ["team", "id", "score"] },
	);
	const rank = tables
		.sqlQuery(`
		SELECT id, RANK() OVER (PARTITION BY team ORDER BY score DESC NULLS LAST) AS r
		FROM T QUALIFY r <= 2
	`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const dense = tables
		.sqlQuery(
			`
		SELECT id, DENSE_RANK() OVER (PARTITION BY team ORDER BY score DESC NULLS LAST) AS r
		FROM T QUALIFY r <= 2
	`,
			{ rank: { uid: "dense", parallelism: 2 } },
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const inline = tables
		.sqlQuery(`
		SELECT id FROM T QUALIFY RANK() OVER (PARTITION BY team ORDER BY score DESC NULLS LAST) = 1
	`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	const rows = (sink) =>
		materialize(sink.valueFrom(result).map(({ value }) => value)).sort(
			(a, b) => a.id - b.id,
		);
	assert.deepEqual(rows(rank), [
		{ id: 1, r: 1 },
		{ id: 2, r: 1 },
		{ id: 5, r: 1 },
		{ id: 6, r: 1 },
	]);
	assert.deepEqual(rows(dense), [
		{ id: 1, r: 1 },
		{ id: 2, r: 1 },
		{ id: 3, r: 2 },
		{ id: 5, r: 1 },
		{ id: 6, r: 1 },
	]);
	assert.deepEqual(rows(inline), [{ id: 1 }, { id: 2 }, { id: 5 }, { id: 6 }]);
});

test("dense peer changes preserve duplicate representatives and changelog order", async () => {
	const a = { id: 1, score: 10 };
	const b = { id: 2, score: 5 };
	const c = { id: 3, score: 10 };
	const d = { id: 4, score: 11 };
	const duplicate = { id: 1n, score: 10n };
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements(
				...[a, b, c, duplicate].map((row) => ({ kind: "insert", row })),
				{ kind: "delete", row: duplicate },
				{ kind: "insert", row: d },
			),
		),
		{ columns: ["id", "score"] },
	);
	const result = await changes(
		env,
		tables.sqlQuery(`
		SELECT id, score, DENSE_RANK() OVER (ORDER BY score DESC) AS r
		FROM T QUALIFY r <= 2
	`),
	);
	const add = (row, r) => ({ kind: "insert", row: { ...row, r } });
	const drop = (row, r) => ({ kind: "delete", row: { ...row, r } });
	assert.deepEqual(result, [
		add(a, 1),
		add(b, 2),
		add(c, 1),
		add(a, 1),
		drop(a, 1),
		drop(c, 1),
		drop(duplicate, 1),
		drop(b, 2),
		add(d, 1),
		add(c, 2),
		add(duplicate, 2),
	]);
});

test("rank changes cross the cutoff only after enough peers leave", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const event = (id, score, kind = "insert") => ({ kind, row: { id, score } });
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements(
				event(1, 10),
				event(2, 10),
				event(3, 10),
				event(4, 10),
				event(5, 9),
				event(6, 8),
				event(7, 9),
				event(6, 8, "delete"),
				event(1, 10, "delete"),
				event(2, 10, "update-before"),
				event(8, 10, "update-after"),
			),
		),
		{ columns: ["id", "score"] },
	);
	const result = await changes(
		env,
		tables.sqlQuery(`
		SELECT id, RANK() OVER (ORDER BY score DESC) AS r
		FROM T QUALIFY r <= 3
	`),
	);
	const add = (id, r) => ({ kind: "insert", row: { id, r } });
	const drop = (id, r) => ({ kind: "delete", row: { id, r } });
	assert.deepEqual(result, [
		add(1, 1),
		add(2, 1),
		add(3, 1),
		add(4, 1),
		drop(1, 1),
		drop(2, 1),
		add(5, 3),
		add(7, 3),
		drop(5, 3),
		drop(7, 3),
		add(8, 1),
	]);
});

test("tied ranks match a reference through insertions and retractions", async () => {
	let seed = 87;
	const random = (max) => {
		seed = (seed * 48271) % 2147483647;
		return seed % max;
	};
	const active = new Map();
	const events = [];
	for (let index = 0; index < 120; index++) {
		const id = random(16);
		const previous = active.get(id);
		if (previous) {
			events.push({ kind: "delete", row: previous });
			active.delete(id);
		}
		if (!previous || random(3)) {
			const row = { id, team: id % 3, score: random(5) };
			events.push({ kind: "insert", row });
			active.set(id, row);
		}
	}
	for (const kind of ["RANK", "DENSE_RANK"]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			tables.fromChangelogStream(env.fromCollection(events)),
			{
				columns: ["id", "team", "score"],
			},
		);
		const actual = materialize(
			await changes(
				env,
				tables.sqlQuery(
					`
			SELECT id, ${kind}() OVER (PARTITION BY team ORDER BY score DESC) AS r
			FROM T QUALIFY r <= 3
		`,
					{ rank: { parallelism: 3 } },
				),
			),
		).sort((a, b) => a.id - b.id);
		const expected = [];
		for (const team of [0, 1, 2]) {
			const rows = [...active.values()]
				.filter((row) => row.team === team)
				.sort((a, b) => b.score - a.score);
			let rank = 0;
			for (const [index, row] of rows.entries()) {
				if (!index || rows[index - 1].score !== row.score)
					rank = kind === "RANK" ? index + 1 : rank + 1;
				if (rank <= 3) expected.push({ id: row.id, r: rank });
			}
		}
		assert.deepEqual(
			actual,
			expected.sort((a, b) => a.id - b.id),
		);
	}
});

test("windowed tied ranks emit final rows and clear state", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, t: 1, score: 8 },
			{ id: 2, t: 2, score: 8 },
			{ id: 3, t: 3, score: 7 },
			{ id: 4, t: 11, score: 4 },
		),
		{ columns: ["id", "t", "score"], eventTimeColumn: "t" },
	);
	const sink = tables
		.sqlQuery(`
		SELECT id, DENSE_RANK() OVER (
		  PARTITION BY window_start, window_end ORDER BY score DESC
		) AS r FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		QUALIFY r <= 2
	`)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await env.execute())
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id);
	assert.deepEqual(rows, [
		{ id: 1, r: 1 },
		{ id: 2, r: 1 },
		{ id: 3, r: 2 },
		{ id: 4, r: 1 },
	]);
});

test("ranking functions validate qualifiers and combinations", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1 }), {
		columns: ["id"],
	});
	for (const sql of [
		"SELECT RANK(1) OVER (ORDER BY id) AS r FROM T",
		"SELECT RANK() OVER (ORDER BY id) AS r, DENSE_RANK() OVER (ORDER BY missing) AS d FROM T QUALIFY r <= 2",
		"SELECT id FROM T QUALIFY DENSE_RANK() OVER (ORDER BY missing) <= 1.5",
		"SELECT RANK() OVER (ORDER BY id) AS r FROM T QUALIFY DENSE_RANK() OVER (ORDER BY missing) <= 2",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});

test("tied ranks restore after rescaling and validate the rank function", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return structuredClone(snapshots.get(path));
		},
	};
	const firstRows = [
		{ id: 1, team: "a", score: 9 },
		{ id: 2, team: "a", score: 9 },
		{ id: 3, team: "a", score: 8 },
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
					return [
						{ kind: "record", value: { kind: "delete", row: firstRows[0] } },
						{
							kind: "record",
							value: { kind: "insert", row: { id: 4, team: "a", score: 10 } },
						},
					];
				return (async function* () {
					for (const row of firstRows)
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
	function build(parallelism, kind = "DENSE_RANK") {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			tables.fromChangelogStream(env.fromSource(source()).uid("source")),
			{
				columns: ["id", "team", "score"],
			},
		);
		const table = tables.sqlQuery(
			`
			SELECT id, ${kind}() OVER (PARTITION BY team ORDER BY score DESC) AS r
			FROM T QUALIFY r <= 2
		`,
			{ rank: { uid: "tied-rank", parallelism } },
		);
		return { env, table };
	}
	const first = build(1);
	const initial = [];
	first.table.toChangelogStream().forEach((change) => {
		initial.push(change);
	});
	const running = first.env.submit();
	await started;
	await running.triggerSavepoint("memory://tied-rank");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(2);
	restored.env.restoreFromSavepoint("memory://tied-rank");
	const updates = await changes(restored.env, restored.table);
	assert.deepEqual(
		materialize([...initial, ...updates]).sort((a, b) => a.id - b.id),
		[
			{ id: 2, r: 2 },
			{ id: 4, r: 1 },
		],
	);
	const changed = build(1, "RANK");
	changed.env.restoreFromSavepoint("memory://tied-rank");
	await assert.rejects(
		changes(changed.env, changed.table),
		/different definition/u,
	);
});

test("ranking functions share named windows in projections and qualifiers", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, team: "a", score: 5 },
			{ id: 2, team: "a", score: 5 },
			{ id: 3, team: "a", score: 4 },
		),
		{ columns: ["id", "team", "score"] },
	);
	const projected = tables
		.sqlQuery(`
		SELECT id, DENSE_RANK() OVER w AS r FROM T
		WINDOW w AS (PARTITION BY team ORDER BY score DESC)
		QUALIFY r <= 2
	`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const inline = tables
		.sqlQuery(`
		SELECT id FROM T WINDOW w AS (PARTITION BY team ORDER BY score DESC)
		QUALIFY RANK() OVER w = 1
	`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	const rows = (sink) =>
		materialize(sink.valueFrom(result).map(({ value }) => value)).sort(
			(a, b) => a.id - b.id,
		);
	assert.deepEqual(rows(projected), [
		{ id: 1, r: 1 },
		{ id: 2, r: 1 },
		{ id: 3, r: 2 },
	]);
	assert.deepEqual(rows(inline), [{ id: 1 }, { id: 2 }]);
	assert.throws(
		() =>
			tables.sqlQuery("SELECT RANK() OVER missing AS r FROM T QUALIFY r <= 1"),
		/Unknown window/u,
	);
	assert.throws(
		() =>
			tables.sqlQuery(
				"SELECT RANK() OVER (ORDER BY score ROWS CURRENT ROW) AS r FROM T QUALIFY r <= 1",
			),
		/frame clause/u,
	);
});

test("ranking projections without QUALIFY maintain full results", async () => {
	const rows = [
		{ id: 1, team: "a", score: 2 },
		{ id: 2, team: "a", score: 5 },
		{ id: 3, team: "a", score: 5 },
		{ id: 4, team: "b", score: 1 },
	];
	for (const kind of ["ROW_NUMBER", "RANK", "DENSE_RANK"]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView("T", env.fromCollection(rows), {
			columns: ["id", "team", "score"],
		});
		const order = kind === "ROW_NUMBER" ? "score DESC, id" : "score DESC";
		const table = tables.sqlQuery(`
			SELECT *, ${kind}() OVER (PARTITION BY team ORDER BY ${order}) AS r FROM T
		`);
		assert.throws(() => table.toDataStream(), /toChangelogStream/u);
		const actual = materialize(await changes(env, table)).sort(
			(a, b) => a.id - b.id,
		);
		assert.deepEqual(
			actual,
			rows.map((row) => ({
				...row,
				r:
					row.id === 1
						? kind === "DENSE_RANK"
							? 2
							: 3
						: row.id === 3 && kind === "ROW_NUMBER"
							? 2
							: 1,
			})),
		);
	}
});

test("unbounded ranking projections retract and finalize within windows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { id: 1, score: 1 } },
				{ kind: "insert", row: { id: 2, score: 2 } },
				{ kind: "delete", row: { id: 2, score: 2 } },
			),
		),
		{ columns: ["id", "score"] },
	);
	const actual = materialize(
		await changes(
			env,
			tables.sqlQuery(
				"SELECT id, ROW_NUMBER() OVER (ORDER BY score DESC) AS r FROM T",
			),
		),
	);
	assert.deepEqual(actual, [{ id: 1, r: 1 }]);

	const windowEnv = new StreamExecutionEnvironment();
	const windows = TableEnvironment.create(windowEnv);
	windows.createTemporaryView(
		"T",
		windowEnv.fromElements(
			{ id: 1, t: 1, score: 4 },
			{ id: 2, t: 2, score: 8 },
			{ id: 3, t: 11, score: 1 },
		),
		{ columns: ["id", "t", "score"], eventTimeColumn: "t" },
	);
	const sink = windows
		.sqlQuery(`
		SELECT id, RANK() OVER (PARTITION BY window_start, window_end ORDER BY score DESC) AS r
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
	`)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink
			.valueFrom(await windowEnv.execute())
			.map(({ value }) => value)
			.sort((a, b) => a.id - b.id),
		[
			{ id: 1, r: 2 },
			{ id: 2, r: 1 },
			{ id: 3, r: 1 },
		],
	);
});

test("integer rank comparisons match materialized results", async () => {
	const input = [
		{ id: 1, score: 4 },
		{ id: 2, score: 4 },
		{ id: 3, score: 3 },
		{ id: 4, score: 2 },
	];
	const predicates = {
		"=": (a, b) => a === b,
		"!=": (a, b) => a !== b,
		"<>": (a, b) => a !== b,
		"<": (a, b) => a < b,
		"<=": (a, b) => a <= b,
		">": (a, b) => a > b,
		">=": (a, b) => a >= b,
	};
	const reverse = {
		"=": "=",
		"!=": "!=",
		"<>": "<>",
		"<": ">",
		"<=": ">=",
		">": "<",
		">=": "<=",
	};
	for (const kind of ["ROW_NUMBER", "RANK", "DENSE_RANK"])
		for (const projected of [true, false]) {
			const env = new StreamExecutionEnvironment();
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"T",
				tables.fromChangelogStream(
					env.fromElements(
						...input.map((row) => ({ kind: "insert", row })),
						{ kind: "delete", row: input[0] },
						{ kind: "insert", row: input[0] },
					),
				),
				{ columns: ["id", "score"] },
			);
			const order = kind === "ROW_NUMBER" ? "score DESC, id" : "score DESC";
			const expr = `${kind}() OVER (ORDER BY ${order})`;
			const checks = [];
			for (const [op, predicate] of Object.entries(predicates))
				for (const limit of [-1, 0, 1, 2, 4, 7]) {
					for (const reversed of [false, true]) {
						const operand = projected ? "r" : expr;
						const comparison = reversed
							? `${limit} ${reverse[op]} ${operand}`
							: `${operand} ${op} ${limit}`;
						const sql = projected
							? `SELECT id, ${expr} AS r FROM T QUALIFY ${comparison}`
							: `SELECT id FROM T QUALIFY ${comparison}`;
						const sink = tables
							.sqlQuery(sql)
							.toChangelogStream()
							.sinkTo(collectSink());
						checks.push({ sink, predicate, limit });
					}
				}
			const result = await env.execute();
			const ranks =
				kind === "ROW_NUMBER"
					? [1, 2, 3, 4]
					: kind === "RANK"
						? [1, 1, 3, 4]
						: [1, 1, 2, 3];
			for (const { sink, predicate, limit } of checks) {
				const actual = materialize(
					sink.valueFrom(result).map(({ value }) => value),
				).sort((a, b) => a.id - b.id);
				const expected = input.flatMap((row, index) =>
					predicate(ranks[index], limit)
						? [projected ? { id: row.id, r: ranks[index] } : { id: row.id }]
						: [],
				);
				assert.deepEqual(actual, expected);
			}
		}
});

test("windowed rank comparisons emit only matching final ranks", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 1, t: 1, score: 9 },
			{ id: 2, t: 2, score: 9 },
			{ id: 3, t: 3, score: 8 },
			{ id: 4, t: 11, score: 1 },
		),
		{ columns: ["id", "t", "score"], eventTimeColumn: "t" },
	);
	const sink = tables
		.sqlQuery(`
		SELECT id, RANK() OVER (PARTITION BY window_start, window_end ORDER BY score DESC) AS r
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		QUALIFY r >= 2
	`)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[{ id: 3, r: 3 }],
	);
});
