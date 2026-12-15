import assert from "node:assert/strict";
import test from "node:test";
import {
	setImmediate as nextTurn,
	setTimeout as sleep,
} from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

function registerWindow(tables, name, input) {
	const window =
		tables.sqlQuery(`SELECT id, k, v, window_start AS s, window_end AS e
		FROM TUMBLE(TABLE ${input}, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`);
	tables.createTemporaryView(name, window, {
		columns: ["id", "k", "v", "s", "e"],
	});
}

async function collect(env, table) {
	const sink = table.toDataStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("window join"))
		.map(({ value }) => value);
}

function sorted(rows) {
	return rows.map((row) => JSON.stringify(row)).sort();
}

test("window joins emit final bags for all join kinds and residual predicates", async () => {
	for (const kind of ["INNER", "LEFT", "RIGHT", "FULL"]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"A",
			tables.fromChangelogStream(
				env.fromElements(
					{ kind: "insert", row: { t: 1, id: "a", k: 1, v: 1 } },
					{ kind: "insert", row: { t: 1, id: "a", k: 1, v: 1 } },
					{ kind: "insert", row: { t: 2, id: "old", k: 1, v: 9 } },
					{ kind: "update-before", row: { t: 2, id: "old", k: 1, v: 9 } },
					{ kind: "update-after", row: { t: 2, id: "new", k: 1, v: 4 } },
					{ kind: "insert", row: { t: 1, id: "null", k: null, v: 1 } },
					{ kind: "insert", row: { t: 11, id: "later", k: 1, v: 1 } },
				),
			),
			{ columns: ["t", "id", "k", "v"] },
		);
		tables.createTemporaryView(
			"B",
			env.fromElements(
				{ t: 3, id: "b", k: 1, v: 3 },
				{ t: 4, id: "c", k: 1, v: 2 },
				{ t: 5, id: "nil", k: null, v: 5 },
				{ t: 12, id: "future", k: 2, v: 3 },
			),
			{ columns: ["t", "id", "k", "v"] },
		);
		registerWindow(tables, "L", "A");
		registerWindow(tables, "R", "B");
		const result = await collect(
			env,
			tables.sqlQuery(
				`SELECT l.id AS l, r.id AS r
			FROM L l ${kind} JOIN R r ON l.s = r.s AND r.e = l.e
			AND l.k = r.k AND l.v < r.v`,
				{ join: { uid: "window-join", parallelism: 2 } },
			),
		);
		const expected = [
			{ l: "a", r: "b" },
			{ l: "a", r: "b" },
			{ l: "a", r: "c" },
			{ l: "a", r: "c" },
		];
		if (kind === "LEFT" || kind === "FULL")
			expected.push(
				{ l: "new", r: null },
				{ l: "null", r: null },
				{ l: "later", r: null },
			);
		if (kind === "RIGHT" || kind === "FULL")
			expected.push({ l: null, r: "nil" }, { l: null, r: "future" });
		assert.deepEqual(sorted(result), sorted(expected), kind);
	}
});

test("window joins wait for both watermarks and ignore late rows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let release;
	const observed = new Promise((resolve) => {
		release = resolve;
	});
	let advanceLeft;
	const leftAdvanced = new Promise((resolve) => {
		advanceLeft = resolve;
	});
	let advanceRight;
	const rightAllowed = new Promise((resolve) => {
		advanceRight = resolve;
	});
	let ended = false;
	const source = (id) =>
		env
			.fromAsyncIterable(
				(async function* () {
					yield { t: 1, id, k: 1, v: 1, wm: 0 };
					if (id === "b") await rightAllowed;
					yield { t: 2, id: `${id}2`, k: 1, v: 1, wm: 9 };
					if (id === "a") advanceLeft();
					await Promise.race([
						observed,
						sleep(5000, undefined, { ref: false }).then(() => {
							throw new Error("Window did not close");
						}),
					]);
					yield { t: 3, id: `${id}late`, k: 1, v: 1, wm: 10 };
					ended = true;
				})(),
			)
			.assignTimestampsAndWatermarks(
				(row) => row.t,
				WatermarkStrategy.forGenerator(() => ({
					onEvent(row, _timestamp, output) {
						output.emitWatermark(row.wm);
					},
					onPeriodicEmit() {},
				})),
			);
	for (const [name, id] of [
		["A", "a"],
		["B", "b"],
	]) {
		tables.createTemporaryView(name, source(id), {
			columns: ["t", "id", "k", "v", "wm"],
		});
		registerWindow(tables, `${name}W`, name);
	}
	const seen = [];
	tables
		.sqlQuery(`SELECT l.id AS l, r.id AS r FROM AW l JOIN BW r
		ON l.s = r.s AND l.e = r.e`)
		.toDataStream()
		.forEach((row) => {
			seen.push([row, ended]);
			release();
		});
	const execution = env.execute("window join watermarks");
	await Promise.race([
		leftAdvanced,
		sleep(5000, undefined, { ref: false }).then(() => {
			throw new Error("Left watermark did not advance");
		}),
	]);
	await nextTurn();
	assert.deepEqual(seen, []);
	advanceRight();
	await execution;
	assert.equal(seen.length, 4);
	assert.ok(seen.some(([, finished]) => !finished));
	assert.deepEqual(
		sorted(seen.map(([row]) => row)),
		sorted([
			{ l: "a", r: "b" },
			{ l: "a", r: "b2" },
			{ l: "a2", r: "b" },
			{ l: "a2", r: "b2" },
		]),
	);
});

test("window join lineage supports chained joins and downstream ranking", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const name of ["A", "B", "C"]) {
		tables.createTemporaryView(
			name,
			env.fromElements(
				{ t: 1, id: name, k: 1, v: 1 },
				{ t: 11, id: `${name}2`, k: 1, v: 2 },
			),
			{ columns: ["t", "id", "k", "v"] },
		);
		registerWindow(tables, `${name}W`, name);
	}
	const joined = tables.sqlQuery(`SELECT a.id AS a, b.id AS b, c.id AS c,
		a.s AS s, a.e AS e FROM AW a JOIN BW b
		ON a.s = b.s AND a.e = b.e AND a.k = b.k
		JOIN CW c ON b.s = c.s AND b.e = c.e AND b.k = c.k`);
	tables.createTemporaryView("J", joined, {
		columns: ["a", "b", "c", "s", "e"],
	});
	const result = await collect(
		env,
		tables.sqlQuery(`SELECT a, b, c FROM J
		QUALIFY ROW_NUMBER() OVER (PARTITION BY s, e ORDER BY a) <= 1`),
	);
	assert.deepEqual(
		sorted(result),
		sorted([
			{ a: "A", b: "B", c: "C" },
			{ a: "A2", b: "B2", c: "C2" },
		]),
	);
});

test("ordinary joins retain updating semantics without matching window lineage", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const name of ["A", "B"])
		tables.createTemporaryView(name, env.fromElements({ s: 0, e: 10, id: 1 }), {
			columns: ["s", "e", "id"],
		});
	const table = tables.sqlQuery(
		"SELECT a.id AS l, b.id AS r FROM A a JOIN B b ON a.s = b.s AND a.e = b.e",
	);
	assert.equal(table.isUpdating, true);
	const sink = table.toChangelogStream().sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[{ kind: "insert", row: { l: 1, r: 1 } }],
	);
});

test("processing-time window joins wait for the window boundary", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1 }), {
		columns: ["id"],
		processingTimeColumn: "pt",
	});
	const window = tables.sqlQuery(`SELECT id, window_start AS s, window_end AS e
		FROM TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '80' MILLISECONDS)`);
	tables.createTemporaryView("W", window, { columns: ["id", "s", "e"] });
	const seen = [];
	tables
		.sqlQuery(`SELECT a.id AS a, b.id AS b, a.e AS e FROM W a JOIN W b
		ON a.s = b.s AND a.e = b.e AND a.id = b.id`)
		.toDataStream()
		.forEach((row) => {
			seen.push({ ...row, now: Date.now() });
		});
	await env.execute("processing window join");
	assert.equal(seen.length, 1);
	assert.equal(seen[0].a, 1);
	assert.equal(seen[0].b, 1);
	assert.ok(seen[0].now >= seen[0].e);
});

test("rank in the same SQL query recognizes joined window bounds", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const name of ["A", "B"]) {
		tables.createTemporaryView(
			name,
			env.fromElements(
				{ t: 1, id: 1, k: 1, v: 1 },
				{ t: 2, id: 2, k: 1, v: 2 },
			),
			{ columns: ["t", "id", "k", "v"] },
		);
		registerWindow(tables, `${name}W`, name);
	}
	const table =
		tables.sqlQuery(`SELECT a.id AS id, b.id AS other FROM AW a JOIN BW b
		ON a.s = b.s AND a.e = b.e
		QUALIFY ROW_NUMBER() OVER (PARTITION BY a.s, a.e ORDER BY a.id DESC, b.id DESC) <= 1`);
	assert.deepEqual(await collect(env, table), [{ id: 2, other: 2 }]);
});

test("chained window joins retain bounds from the preserved input", async () => {
	for (const [kind, preserved] of [
		["LEFT", "a"],
		["RIGHT", "b"],
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		for (const name of ["A", "B", "C"]) {
			tables.createTemporaryView(
				name,
				env.fromElements({ t: 1, id: 1, k: 1, v: 1 }),
				{ columns: ["t", "id", "k", "v"] },
			);
			registerWindow(tables, `${name}W`, name);
		}
		const table = tables.sqlQuery(`SELECT ${preserved}.id AS id, c.id AS other
			FROM AW a ${kind} JOIN BW b ON a.s = b.s AND a.e = b.e AND a.k = b.k
			JOIN CW c ON ${preserved}.s = c.s AND ${preserved}.e = c.e AND ${preserved}.k = c.k`);
		assert.deepEqual(await collect(env, table), [{ id: 1, other: 1 }]);
	}
});

test("unqualified window columns retain lineage through chained joins", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, start, end] of [
		["A", "astart", "aend"],
		["B", "bstart", "bend"],
		["C", "cstart", "cend"],
	]) {
		tables.createTemporaryView(name, env.fromElements({ t: 1, id: 1 }), {
			columns: ["t", "id"],
		});
		const window = tables.sqlQuery(`SELECT id, window_start AS ${start},
			window_end AS ${end} FROM TUMBLE(TABLE ${name}, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`);
		tables.createTemporaryView(`${name}W`, window, {
			columns: ["id", start, end],
		});
	}
	const joined = tables.sqlQuery(`SELECT astart, aend, b.id AS bid FROM AW a
		JOIN BW b ON a.astart = b.bstart AND a.aend = b.bend
		JOIN CW c ON b.bstart = c.cstart AND b.bend = c.cend`);
	tables.createTemporaryView("J", joined, {
		columns: ["astart", "aend", "bid"],
	});
	const ranked = tables.sqlQuery(`SELECT bid FROM J QUALIFY ROW_NUMBER() OVER (
		PARTITION BY astart, aend ORDER BY bid) <= 1`);
	assert.deepEqual(await collect(env, ranked), [{ bid: 1 }]);
});

test("window join state and retractions survive savepoint rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return snapshots.get(path);
		},
	};
	let ready;
	const started = new Promise((resolve) => {
		ready = resolve;
	});
	const original = { t: 1, id: "old", k: 1, v: 1 };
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
						{ kind: "record", value: { kind: "delete", row: original } },
						{
							kind: "record",
							value: { kind: "insert", row: { t: 2, id: "new", k: 1, v: 2 } },
						},
					];
				return (async function* () {
					yield { kind: "record", value: { kind: "insert", row: original } };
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
			"A",
			tables.fromChangelogStream(env.fromSource(source()).uid("source")),
			{ columns: ["t", "id", "k", "v"] },
		);
		tables.createTemporaryView(
			"B",
			env.fromElements({ t: 1, id: "b", k: 1, v: 1 }).uid("right"),
			{ columns: ["t", "id", "k", "v"] },
		);
		registerWindow(tables, "AW", "A");
		registerWindow(tables, "BW", "B");
		return {
			env,
			table: tables.sqlQuery(
				`SELECT a.id AS a, b.id AS b FROM AW a JOIN BW b
			ON a.s = b.s AND a.e = b.e AND a.k = b.k`,
				{ join: { uid: "join", parallelism } },
			),
		};
	};
	const first = build(2);
	const seen = [];
	first.table.toDataStream().forEach((row) => {
		seen.push(row);
	});
	const running = first.env.submit("save window join");
	await started;
	await running.triggerSavepoint("memory://join");
	assert.deepEqual(seen, []);
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://join");
	assert.deepEqual(await collect(restored.env, restored.table), [
		{ a: "new", b: "b" },
	]);
});
