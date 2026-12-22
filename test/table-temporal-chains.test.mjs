import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
	WatermarkStrategy,
} from "../dist/index.js";

function watermarked(stream) {
	return stream.assignTimestampsAndWatermarks(
		(row) => row.t ?? 0,
		WatermarkStrategy.forGenerator(() => ({
			onEvent(row, _timestamp, output) {
				if (row.wm !== undefined) output.emitWatermark(row.wm);
			},
			onPeriodicEmit() {},
		})),
	);
}

function fixture() {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const register = (name, rows, columns, primaryKey) =>
		tables.createTemporaryView(name, watermarked(env.fromCollection(rows)), {
			columns,
			eventTimeColumn: "t",
			...(primaryKey && { primaryKey }),
		});
	register(
		"Orders",
		[
			{ id: 1, k: "a", t: 15, tags: ["x", "y"] },
			{ id: 2, k: "a", t: 25, tags: [] },
			{ id: 3, k: "a", t: 35, tags: ["z"], wm: 100 },
		],
		["id", "k", "t", "tags", "wm"],
	);
	register(
		"Rates",
		[
			{ k: "a", rate: 1, t: 10 },
			{ k: "a", rate: 2, t: 20 },
			{ k: "a", rate: 3, t: 30, wm: 100 },
		],
		["k", "rate", "t", "wm"],
		["k"],
	);
	register(
		"Taxes",
		[
			{ k: "a", tax: 5, t: 10 },
			{ k: "a", tax: 6, t: 22 },
			{ k: "a", tax: 7, t: 32, wm: 100 },
		],
		["k", "tax", "t", "wm"],
		["k"],
	);
	return { env, tables };
}

test("consecutive temporal joins use the original probe time", async () => {
	const { env, tables } = fixture();
	const sink = tables
		.sqlQuery(
			`SELECT o.id, r.rate, x.tax FROM Orders o
			LEFT JOIN Rates FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k
			LEFT JOIN Taxes FOR SYSTEM_TIME AS OF o.t x ON o.k = x.k`,
			{ join: { uid: "enrichment", parallelism: 2 } },
		)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await env.execute())
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id);
	assert.deepEqual(rows, [
		{ id: 1, rate: 1, tax: 5 },
		{ id: 2, rate: 2, tax: 6 },
		{ id: 3, rate: 3, tax: 7 },
	]);
});

test("temporal joins preserve probe time through a CTE", async () => {
	const { env, tables } = fixture();
	const sink = tables
		.sqlQuery(
			`WITH enriched AS (
				SELECT o.id AS id, o.k AS k, o.t AS ts, r.rate AS rate
				FROM Orders o LEFT JOIN Rates FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k
			)
			SELECT e.id, e.rate, x.tax
			FROM enriched e LEFT JOIN Taxes FOR SYSTEM_TIME AS OF e.ts x ON e.k = x.k`,
			{ join: { uid: "enrichment", parallelism: 2 } },
		)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await env.execute())
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id);
	assert.deepEqual(rows, [
		{ id: 1, rate: 1, tax: 5 },
		{ id: 2, rate: 2, tax: 6 },
		{ id: 3, rate: 3, tax: 7 },
	]);
});

test("a later temporal join can use an earlier version's key", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements(
			{ id: 1, k: "a", t: 15 },
			{ id: 2, k: "a", t: 25 },
			{ id: 3, k: "missing", t: 35 },
		),
		{ columns: ["id", "k", "t"], eventTimeColumn: "t" },
	);
	tables.createTemporaryView(
		"Rates",
		env.fromElements(
			{ k: "a", code: "low", t: 10 },
			{ k: "a", code: "high", t: 20 },
		),
		{ columns: ["k", "code", "t"], eventTimeColumn: "t", primaryKey: ["k"] },
	);
	tables.createTemporaryView(
		"Taxes",
		env.fromElements(
			{ code: "low", tax: 5, t: 10 },
			{ code: "high", tax: 7, t: 20 },
		),
		{
			columns: ["code", "tax", "t"],
			eventTimeColumn: "t",
			primaryKey: ["code"],
		},
	);
	const sink = tables
		.sqlQuery(`SELECT o.id, x.tax FROM Orders o
			LEFT JOIN Rates FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k
			LEFT JOIN Taxes FOR SYSTEM_TIME AS OF o.t x ON r.code = x.code`)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink.valueFrom(await env.execute()).map(({ value }) => value);
	assert.deepEqual(
		rows.sort((a, b) => a.id - b.id),
		[
			{ id: 1, tax: 5 },
			{ id: 2, tax: 7 },
			{ id: 3, tax: null },
		],
	);
});

test("temporal joins can follow and precede UNNEST", async () => {
	const { env, tables } = fixture();
	const sink = tables
		.sqlQuery(`SELECT o.id, u.tag, r.rate, x.tax FROM Orders o
			CROSS JOIN UNNEST(o.tags) AS u(tag)
			LEFT JOIN Rates FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k
			LEFT JOIN UNNEST(o.tags) AS v(other_tag) ON TRUE
			LEFT JOIN Taxes FOR SYSTEM_TIME AS OF o.t x ON o.k = x.k`)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await env.execute())
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id || a.tag.localeCompare(b.tag));
	assert.deepEqual(rows, [
		{ id: 1, tag: "x", rate: 1, tax: 5 },
		{ id: 1, tag: "x", rate: 1, tax: 5 },
		{ id: 1, tag: "y", rate: 1, tax: 5 },
		{ id: 1, tag: "y", rate: 1, tax: 5 },
		{ id: 3, tag: "z", rate: 3, tax: 7 },
	]);
});

test("temporal joins require a live probe-time attribute", () => {
	const { tables } = fixture();
	for (const sql of [
		`SELECT o.id FROM Orders o JOIN Rates r ON o.k = r.k
		 LEFT JOIN Taxes FOR SYSTEM_TIME AS OF o.t x ON o.k = x.k`,
		`SELECT o.id FROM Orders o LEFT JOIN Rates FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k
		 LEFT JOIN Taxes FOR SYSTEM_TIME AS OF r.t x ON o.k = x.k`,
		`SELECT o.id FROM Orders o LEFT JOIN Rates FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k
		 LEFT JOIN Taxes FOR SYSTEM_TIME AS OF o.k x ON o.k = x.k`,
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});

test("SQL temporal joins treat null probe times as unmatched", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		tables.fromChangelogStream(
			env.fromCollection([
				{ kind: "insert", row: { id: 1, k: "a", t: null } },
				{ kind: "delete", row: { id: 1, k: "a", t: null } },
			]),
		),
		{ columns: ["id", "k", "t"], eventTimeColumn: "t" },
	);
	tables.createTemporaryView(
		"Rates",
		env.fromElements({ k: "a", rate: 1, t: 10 }),
		{
			columns: ["k", "rate", "t"],
			eventTimeColumn: "t",
			primaryKey: ["k"],
		},
	);
	const makeSink = (kind) =>
		tables
			.sqlQuery(`SELECT o.id, r.rate FROM Orders o ${kind} JOIN Rates
				FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k`)
			.toChangelogStream()
			.sinkTo(collectSink());
	const left = makeSink("LEFT");
	const inner = makeSink("INNER");
	const result = await env.execute();
	assert.deepEqual(
		left.valueFrom(result).map(({ value }) => value),
		[
			{ kind: "insert", row: { id: 1, rate: null } },
			{ kind: "delete", row: { id: 1, rate: null } },
		],
	);
	assert.deepEqual(inner.valueFrom(result), []);
});

test("versioned views reject filters that can hide the latest version", () => {
	const { tables } = fixture();
	for (const sql of [
		`WITH filtered AS (SELECT k, t, rate FROM Rates WHERE rate > 1)
		 SELECT o.id, r.rate FROM Orders o LEFT JOIN filtered FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k`,
		`WITH filtered AS (SELECT k AS code, t, rate FROM Rates WHERE rate > 1),
		 copied AS (SELECT code, t, rate FROM filtered)
		 SELECT o.id, r.rate FROM Orders o LEFT JOIN copied FOR SYSTEM_TIME AS OF o.t r ON o.k = r.code`,
		`WITH filtered AS (SELECT k, t, rate FROM Rates WHERE rate > 1 ORDER BY t)
		 SELECT o.id, r.rate FROM Orders o LEFT JOIN filtered FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k`,
		`WITH filtered AS (SELECT k, t, rate FROM Rates WHERE k = 'a' AND RAND() < 0.5)
		 SELECT o.id, r.rate FROM Orders o LEFT JOIN filtered FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k`,
	])
		assert.throws(() => tables.sqlQuery(sql), /deterministic filters/u, sql);

	const rates = tables.sqlQuery("SELECT k, t, rate FROM Rates WHERE rate > 1");
	tables.createTemporaryView("Filtered", rates, {
		columns: ["k", "t", "rate"],
		eventTimeColumn: "t",
		primaryKey: ["k"],
	});
	assert.throws(
		() =>
			tables.sqlQuery(`SELECT o.id FROM Orders o LEFT JOIN Filtered
			FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k`),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables
				.from("Orders")
				.leftTemporalJoin(rates.selectColumns("k", "t", "rate"), {
					leftKey: (row) => row.k,
					rightKey: (row) => row.k,
					leftTime: (row) => row.t,
					rightTime: (row) => row.t,
					select: (left, right) => ({ left, right }),
				}),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables.from("Orders").leftTemporalJoin(
				tables.from("Rates").where((r) => r.rate > 1),
				{
					leftKey: (row) => row.k,
					rightKey: (row) => row.k,
					leftTime: (row) => row.t,
					rightTime: (row) => row.t,
					select: (left, right) => ({ left, right }),
				},
			),
		TableQueryError,
	);
	const unfiltered = tables.from("Rates");
	const combined = unfiltered.unionAll(unfiltered.where((r) => r.rate > 1));
	assert.throws(
		() =>
			tables.from("Orders").leftTemporalJoin(combined, {
				leftKey: (row) => row.k,
				rightKey: (row) => row.k,
				leftTime: (row) => row.t,
				rightTime: (row) => row.t,
				select: (left, right) => ({ left, right }),
			}),
		TableQueryError,
	);
});

test("key filters and temporal join conditions use the latest version", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements({ id: 1, k: "a", t: 25 }),
		{
			columns: ["id", "k", "t"],
			eventTimeColumn: "t",
		},
	);
	tables.createTemporaryView(
		"Rates",
		env.fromElements({ k: "a", t: 10, rate: 2 }, { k: "a", t: 20, rate: 0 }),
		{ columns: ["k", "t", "rate"], eventTimeColumn: "t", primaryKey: ["k"] },
	);
	const sink = tables
		.sqlQuery(`WITH filtered AS (SELECT k AS code, t, rate FROM Rates WHERE k = 'a')
		 SELECT o.id, r.rate FROM Orders o LEFT JOIN filtered FOR SYSTEM_TIME AS OF o.t r
		 ON o.k = r.code AND r.rate > 1`)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[{ id: 1, rate: null }],
	);
});

test("temporal joins match a version-history reference", async () => {
	for (let seed = 1; seed <= 12; seed++) {
		let state = seed;
		const random = () => {
			state = (state * 1664525 + 1013904223) >>> 0;
			return state / 4294967296;
		};
		const key = () => ["a", "b", "c"][Math.floor(random() * 3)];
		const versions = Array.from({ length: 45 }, () => ({
			kind: random() < 0.2 ? "delete" : "insert",
			row: {
				k: key(),
				t: Math.floor(random() * 30),
				value: Math.floor(random() * 5),
			},
		}));
		const probes = Array.from({ length: 30 }, (_, id) => ({
			id,
			k: key(),
			t: Math.floor(random() * 35),
		}));
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView("P", env.fromCollection(probes), {
			columns: ["id", "k", "t"],
			eventTimeColumn: "t",
		});
		tables.createTemporaryView(
			"V",
			tables.fromChangelogStream(env.fromCollection(versions)),
			{
				columns: ["k", "t", "value"],
				eventTimeColumn: "t",
				primaryKey: ["k"],
			},
		);
		const sink = tables
			.sqlQuery(`WITH v AS (SELECT k, t, value FROM V WHERE k <> 'c')
				SELECT p.id, v.value FROM P p LEFT JOIN v FOR SYSTEM_TIME AS OF p.t v
				ON p.k = v.k AND v.value > 1`)
			.toDataStream()
			.sinkTo(collectSink());
		const actual = sink
			.valueFrom(await env.execute())
			.map(({ value }) => value)
			.sort((a, b) => a.id - b.id);
		const expected = probes.map((probe) => {
			let latest;
			for (const version of versions)
				if (
					version.row.k === probe.k &&
					version.row.k !== "c" &&
					version.row.t <= probe.t &&
					(!latest || version.row.t >= latest.row.t)
				)
					latest = version;
			return {
				id: probe.id,
				value:
					latest?.kind === "insert" && latest.row.value > 1
						? latest.row.value
						: null,
			};
		});
		assert.deepEqual(actual, expected, `seed ${seed}`);
	}
});

test("typed temporal joins accept Dates and reject invalid times and options", async () => {
	const makeTables = (time) => {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		const left = tables.fromDataStream(env.fromElements({ k: "a", t: time }));
		const right = tables.fromDataStream(
			env.fromElements({ k: "a", t: new Date(10), value: 1 }),
		);
		const options = {
			leftKey: (row) => row.k,
			rightKey: (row) => row.k,
			leftTime: (row) => row.t,
			rightTime: (row) => row.t,
			select: (_left, version) => ({ value: version.value }),
		};
		return { env, left, right, options };
	};
	const valid = makeTables(new Date(15));
	assert.throws(() => valid.left.temporalJoin(valid.right, {}), TypeError);
	const sink = valid.left
		.temporalJoin(valid.right, valid.options)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await valid.env.execute()).map(({ value }) => value),
		[{ value: 1 }],
	);
	for (const time of [
		new Date(NaN),
		1.5,
		Number.NaN,
		Number.POSITIVE_INFINITY,
	]) {
		const invalid = makeTables(time);
		invalid.left
			.temporalJoin(invalid.right, invalid.options)
			.toDataStream()
			.sinkTo(collectSink());
		await assert.rejects(invalid.env.execute(), /safe integer event times/u);
	}
});

test("chained temporal joins restore both stages after rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return structuredClone(snapshots.get(path));
		},
	};
	const ready = new Map();
	const started = ["orders", "rates", "taxes"].map(
		(side) => new Promise((resolve) => ready.set(side, resolve)),
	);
	const source = (side, initial, remaining) => {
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
				if (restored) return [{ kind: "record", value: remaining }];
				return (async function* () {
					yield { kind: "record", value: initial };
					ready.get(side)();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	};
	const build = (parallelism, firstJoin = "LEFT") => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		const register = (name, side, initial, remaining, columns, primaryKey) =>
			tables.createTemporaryView(
				name,
				watermarked(env.fromSource(source(side, initial, remaining)).uid(side)),
				{ columns, eventTimeColumn: "t", ...(primaryKey && { primaryKey }) },
			);
		register(
			"Orders",
			"orders",
			{ id: 1, k: "a", t: 15, wm: 16 },
			{ id: 2, k: "a", t: 25, wm: 100 },
			["id", "k", "t", "wm"],
		);
		register(
			"Rates",
			"rates",
			{ k: "a", rate: 1, t: 10, wm: 16 },
			{ k: "a", rate: 2, t: 20, wm: 100 },
			["k", "rate", "t", "wm"],
			["k"],
		);
		register(
			"Taxes",
			"taxes",
			{ k: "a", tax: 5, t: 10, wm: 0 },
			{ k: "a", tax: 6, t: 20, wm: 100 },
			["k", "tax", "t", "wm"],
			["k"],
		);
		const sink = tables
			.sqlQuery(
				`SELECT o.id, r.rate, x.tax FROM Orders o
				${firstJoin} JOIN Rates FOR SYSTEM_TIME AS OF o.t r ON o.k = r.k
				LEFT JOIN Taxes FOR SYSTEM_TIME AS OF o.t x ON o.k = x.k`,
				{ join: { uid: "chain", parallelism } },
			)
			.toDataStream()
			.sinkTo(collectSink());
		return { env, sink };
	};
	const first = build(2);
	const running = first.env.submit("chained temporal savepoint");
	try {
		await Promise.all(started);
		await running.triggerSavepoint("memory://temporal-chain");
	} finally {
		running.cancel(new Error("saved"));
		await assert.rejects(running.completion, /saved/u);
	}
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://temporal-chain");
	const rows = restored.sink
		.valueFrom(await restored.env.execute())
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id);
	assert.deepEqual(rows, [
		{ id: 1, rate: 1, tax: 5 },
		{ id: 2, rate: 2, tax: 6 },
	]);
	const changed = build(3, "INNER");
	changed.env.restoreFromSavepoint("memory://temporal-chain");
	await assert.rejects(changed.env.execute(), /different definition/u);
});
