import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

async function rows(env, table) {
	const sink = table.toDataStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("window ranking"))
		.map(({ value }) => value);
}

test("window ranks emit final rows for every window type", async () => {
	for (const [tvf, expected] of [
		[
			"TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)",
			[[0, 10, 2]],
		],
		[
			"HOP(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
			[
				[-5, 5, 1],
				[0, 10, 2],
				[5, 15, 2],
			],
		],
		[
			"CUMULATE(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
			[
				[0, 5, 1],
				[0, 10, 2],
			],
		],
		[
			"SESSION(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)",
			[[1, 11, 2]],
		],
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			env.fromElements({ t: 1, id: 1, score: 3 }, { t: 6, id: 2, score: 8 }),
			{ columns: ["t", "id", "score"] },
		);
		const result = await rows(
			env,
			tables.sqlQuery(
				`SELECT window_start AS s, window_end AS e, id,
			ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY score DESC) AS rn
			FROM ${tvf} QUALIFY rn <= 1`,
				{ rank: { uid: "window-rank", parallelism: 2 } },
			),
		);
		assert.deepEqual(
			result
				.map(({ s, e, id }) => [s, e, id])
				.sort((a, b) => a[0] - b[0] || a[1] - b[1]),
			expected,
			tvf,
		);
		assert.ok(result.every(({ rn }) => rn === 1));
	}
});

test("window ranks close on watermarks and discard late changes", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let ended = false;
	let release;
	const observed = new Promise((resolve) => {
		release = resolve;
	});
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { kind: "insert", row: { t: 1, id: 1, score: 3, wm: 0 } };
			yield { kind: "insert", row: { t: 2, id: 2, score: 8, wm: 1 } };
			yield { kind: "delete", row: { t: 2, id: 2, score: 8, wm: 1 } };
			yield { kind: "insert", row: { t: 3, id: 3, score: 7, wm: 9 } };
			await Promise.race([
				observed,
				sleep(5000, undefined, { ref: false }).then(() => {
					throw new Error("Window did not close on its watermark");
				}),
			]);
			yield { kind: "insert", row: { t: 4, id: 4, score: 99, wm: 10 } };
			ended = true;
		})(),
	);
	const watermarked = source.assignTimestampsAndWatermarks(
		(event) => event.row.t,
		WatermarkStrategy.forGenerator(() => ({
			onEvent(event, _timestamp, output) {
				output.emitWatermark(event.row.wm);
			},
			onPeriodicEmit() {},
		})),
	);
	tables.createTemporaryView("T", tables.fromChangelogStream(watermarked), {
		columns: ["t", "id", "score", "wm"],
	});
	const seen = [];
	tables
		.sqlQuery(`SELECT id, window_start FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		QUALIFY ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY score DESC) <= 1`)
		.toDataStream()
		.forEach((row) => {
			seen.push([row, ended]);
			release();
		});
	await env.execute("watermark ranking");
	assert.deepEqual(seen, [[{ id: 3, window_start: 0 }, false]]);
});

test("window ranking follows projected and aggregated window views", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ t: 1, p: "a", v: 2 },
			{ t: 2, p: "a", v: 4 },
			{ t: 3, p: "b", v: 5 },
		),
		{ columns: ["t", "p", "v"] },
	);
	const totals =
		tables.sqlQuery(`SELECT window_start AS s, window_end AS e, p, SUM(v) AS total
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_start, window_end, p`);
	tables.createTemporaryView("Totals", totals, {
		columns: ["s", "e", "p", "total"],
	});
	const projected = tables.sqlQuery(
		"SELECT s AS start, e AS finish, p, total FROM Totals WHERE total > 0",
	);
	tables.createTemporaryView("Projected", projected, {
		columns: ["start", "finish", "p", "total"],
	});
	const result = await rows(
		env,
		tables.sqlQuery(`SELECT p, total, ROW_NUMBER() OVER (
		PARTITION BY start, finish ORDER BY total DESC) AS rn FROM Projected QUALIFY rn <= 1`),
	);
	assert.deepEqual(result, [{ p: "a", total: 6, rn: 1 }]);
});

test("processing-time window ranking drains at close", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 2, score: 5 }), {
		columns: ["id", "score"],
		processingTimeColumn: "pt",
	});
	const seen = [];
	tables
		.sqlQuery(`SELECT id, window_end AS e FROM TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '40' MILLISECONDS)
		QUALIFY ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY score DESC) <= 1`)
		.toDataStream()
		.forEach((row) => {
			seen.push({ ...row, now: Date.now() });
		});
	await env.execute("processing window rank");
	assert.equal(seen.length, 1);
	assert.equal(seen[0].id, 2);
	assert.ok(seen[0].now >= seen[0].e);
});

test("window rank restores candidates and timers across rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return snapshots.get(path);
		},
	};
	const a = { t: 1, team: "a", id: 1, score: 9 };
	const b = { t: 2, team: "a", id: 2, score: 5 };
	const c = { t: 3, team: "b", id: 3, score: 7 };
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
						{ kind: "record", value: { kind: "delete", row: a } },
						{
							kind: "record",
							value: {
								kind: "insert",
								row: { t: 4, team: "b", id: 4, score: 10 },
							},
						},
					];
				return (async function* () {
					for (const row of [a, b, c])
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
			{ columns: ["t", "team", "id", "score"] },
		);
		const table = tables.sqlQuery(
			`SELECT team, id, ROW_NUMBER() OVER (
			PARTITION BY window_start, window_end, team ORDER BY score DESC, id) AS rn
			FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS) QUALIFY rn <= 1`,
			{ rank: { uid: "rank", parallelism } },
		);
		return { env, table };
	};
	const first = build(2);
	const early = [];
	first.table.toDataStream().forEach((row) => {
		early.push(row);
	});
	const running = first.env.submit("save window ranking");
	await started;
	await running.triggerSavepoint("memory://window-ranking");
	assert.deepEqual(early, []);
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://window-ranking");
	assert.deepEqual(
		(await rows(restored.env, restored.table)).sort((l, r) =>
			l.team.localeCompare(r.team),
		),
		[
			{ team: "a", id: 2, rn: 1 },
			{ team: "b", id: 4, rn: 1 },
		],
	);
});

test("ordinary tables with similarly named columns retain updating rankings", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ window_start: 0, window_end: 10, id: 1 },
			{ window_start: 0, window_end: 10, id: 2 },
		),
	);
	const table = tables.sqlQuery(`SELECT id FROM T QUALIFY ROW_NUMBER() OVER (
		PARTITION BY window_start, window_end ORDER BY id DESC) <= 1`);
	assert.equal(table.isUpdating, true);
	const sink = table.toChangelogStream().sinkTo(collectSink());
	const changes = sink.valueFrom(await env.execute()).map(({ value }) => value);
	assert.deepEqual(
		changes.map(({ kind }) => kind),
		["insert", "delete", "insert"],
	);
});

test("processing-time window views close before their ranked results are emitted", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 2 }), {
		columns: ["id"],
		processingTimeColumn: "pt",
	});
	const windowed =
		tables.sqlQuery(`SELECT id, window_start AS s, window_end AS e
		FROM TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '200' MILLISECONDS)`);
	tables.createTemporaryView("W", windowed, { columns: ["id", "s", "e"] });
	const seen = [];
	tables
		.sqlQuery(`SELECT id, e FROM W QUALIFY ROW_NUMBER() OVER (
		PARTITION BY s, e ORDER BY id DESC) <= 1`)
		.toDataStream()
		.forEach((row) => {
			seen.push({ ...row, now: Date.now() });
		});
	await env.execute("processing window view rank");
	assert.equal(seen.length, 1);
	assert.equal(seen[0].id, 2);
	assert.ok(seen[0].now >= seen[0].e, `${seen[0].now} precedes ${seen[0].e}`);
});

test("window lineage survives distinct, grouping and qualified projections", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ t: 1, p: "a", v: 2 },
			{ t: 2, p: "a", v: 4 },
			{ t: 3, p: "b", v: 5 },
		),
		{ columns: ["t", "p", "v"] },
	);
	const windowed =
		tables.sqlQuery(`SELECT p, v, window_start AS s, window_end AS e
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`);
	const typed = windowed
		.where((row) => row.v > 0)
		.selectColumns("p", "v", "s", "e")
		.distinct();
	tables.createTemporaryView("W", typed, { columns: ["p", "v", "s", "e"] });
	const grouped =
		tables.sqlQuery(`SELECT w.p AS p, w.s AS s, w.e AS e, SUM(w.v) AS total
		FROM W w GROUP BY w.p, w.s, w.e`);
	tables.createTemporaryView("G", grouped, {
		columns: ["p", "s", "e", "total"],
	});
	const projected = tables.sqlQuery(
		"SELECT g.p AS p, g.s AS start, g.e AS finish, g.total AS total FROM G g",
	);
	tables.createTemporaryView("P", projected, {
		columns: ["p", "start", "finish", "total"],
	});
	const ranked =
		tables.sqlQuery(`SELECT p, total FROM P QUALIFY ROW_NUMBER() OVER (
		PARTITION BY start, finish ORDER BY total DESC) <= 1`);
	assert.deepEqual(await rows(env, ranked), [{ p: "a", total: 6 }]);
});

test("rank aliases do not create window boundary lineage", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ t: 1, id: 1 }), {
		columns: ["t", "id"],
	});
	const first = tables.sqlQuery(`SELECT id, window_start AS s,
		ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY id) AS e
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS) QUALIFY e <= 1`);
	tables.createTemporaryView("W", first, { columns: ["id", "s", "e"] });
	const second = tables.sqlQuery(`SELECT id FROM W QUALIFY ROW_NUMBER() OVER (
		PARTITION BY s, e ORDER BY id) <= 1`);
	assert.equal(second.isUpdating, true);
	const sink = second.toChangelogStream().sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[{ kind: "insert", row: { id: 1 } }],
	);
});
