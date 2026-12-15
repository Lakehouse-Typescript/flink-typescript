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
		"SELECT ROW_NUMBER() OVER (ORDER BY id) AS rn FROM T",
		"SELECT id FROM T QUALIFY ROW_NUMBER() OVER (ORDER BY id) <= 0",
		"SELECT id FROM T QUALIFY ROW_NUMBER() OVER (ORDER BY id) = 2",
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
