import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
	WatermarkStrategy,
} from "../dist/index.js";

function byId(sink, result) {
	return sink
		.valueFrom(result)
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id);
}

function watermarked(source) {
	return source.assignTimestampsAndWatermarks(
		(row) => row.t,
		WatermarkStrategy.forGenerator(() => ({
			onEvent(row, _timestamp, output) {
				output.emitWatermark(row.wm);
			},
			onPeriodicEmit() {},
		})),
	);
}

test("navigation supports partitions, tie breakers, offsets, defaults and expressions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 4, k: "a", t: 2, x: 40 },
			{ id: 2, k: "a", t: 1, x: null },
			{ id: 1, k: "a", t: 1, x: 10 },
			{ id: 3, k: "a", t: 2, x: 30 },
			{ id: 5, k: "b", t: 1, x: 50 },
		),
		{ columns: ["id", "k", "t", "x"] },
	);
	const sink = tables
		.sqlQuery(
			`
		SELECT id,
		  LAG(x) OVER w AS previous,
		  LAG(x, 2, id * 10) OVER w AS earlier,
		  LEAD(x, 1, -1) OVER w AS next,
		  LAG(x, -1, -2) OVER w AS forward,
		  LEAD(x, -1, -3) OVER w AS backward,
		  LAG(x, 0) OVER w AS self,
		  COALESCE(LAG(x + 1, 1) OVER w, 99) + 1 AS calc,
		  COUNT(*) OVER (PARTITION BY k ORDER BY t ROWS 1 PRECEDING) AS n
		FROM T WINDOW w AS (PARTITION BY k ORDER BY t, id)
	`,
			{ over: { uid: "navigation", parallelism: 2 } },
		)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(byId(sink, await env.execute()), [
		{
			id: 1,
			previous: null,
			earlier: 10,
			next: null,
			forward: null,
			backward: -3,
			self: 10,
			calc: 100,
			n: 1,
		},
		{
			id: 2,
			previous: 10,
			earlier: 20,
			next: 30,
			forward: 30,
			backward: 10,
			self: null,
			calc: 12,
			n: 2,
		},
		{
			id: 3,
			previous: null,
			earlier: 10,
			next: 40,
			forward: 40,
			backward: null,
			self: 30,
			calc: 100,
			n: 2,
		},
		{
			id: 4,
			previous: 30,
			earlier: null,
			next: -1,
			forward: -2,
			backward: 30,
			self: 40,
			calc: 32,
			n: 2,
		},
		{
			id: 5,
			previous: null,
			earlier: 50,
			next: -1,
			forward: -2,
			backward: -3,
			self: 50,
			calc: 100,
			n: 1,
		},
	]);
});

test("mutating LAG results cannot change other results or live history", async () => {
	for (const ordered of [false, true]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			env.fromElements(
				{ id: 1, x: { score: 10 } },
				{ id: 2, x: { score: 20 } },
				{ id: 3, x: { score: 30 } },
			),
			{ columns: ["id", "x"], ...(ordered ? { orderedColumn: "id" } : {}) },
		);
		const seen = [];
		tables
			.sqlQuery(`
				SELECT x, LAG(x) OVER w AS p, LAG(x, 2) OVER w AS pp
				FROM T WINDOW w AS (ORDER BY id)
			`)
			.toDataStream()
			.forEach(({ x, p, pp }) => {
				seen.push([x.score, p?.score, pp?.score]);
				x.score = 100;
				if (p) p.score = 200;
			});
		await env.execute();
		assert.deepEqual(seen, [
			[10, undefined, undefined],
			[20, 10, undefined],
			[30, 20, 10],
		]);
	}
});

test("navigation sorts descending with explicit null placement", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 1, t: 2 }, { id: 2, t: null }, { id: 3, t: 1 }),
		{ columns: ["id", "t"] },
	);
	const sink = tables
		.sqlQuery(`
		SELECT id, LAG(id, +1, 0) OVER (ORDER BY t DESC NULLS LAST) AS p,
		LEAD(id, 2, 0) OVER (ORDER BY t DESC NULLS LAST) AS n FROM T
	`)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(byId(sink, await env.execute()), [
		{ id: 1, p: 0, n: 2 },
		{ id: 2, p: 3, n: 0 },
		{ id: 3, p: 1, n: 0 },
	]);
});

test("event-time LAG advances with watermarks and orders peers by tie breakers", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let release;
	const observed = new Promise((resolve) => {
		release = resolve;
	});
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { id: 2, t: 1, wm: 0 };
			yield { id: 1, t: 1, wm: 1 };
			await Promise.race([
				observed,
				sleep(5000, undefined, { ref: false }).then(() => {
					throw new Error("No output");
				}),
			]);
			yield { id: 99, t: 1, wm: 1 };
			yield { id: 3, t: 2, wm: 2 };
		})(),
	);
	tables.createTemporaryView("T", watermarked(source), {
		columns: ["id", "t", "wm"],
		eventTimeColumn: "t",
	});
	const seen = [];
	tables
		.sqlQuery("SELECT id, LAG(id, 1, 0) OVER (ORDER BY t, id) AS p FROM T")
		.toDataStream()
		.forEach((row) => {
			seen.push(row);
			release();
		});
	await env.execute();
	assert.deepEqual(seen, [
		{ id: 1, p: 0 },
		{ id: 2, p: 1 },
		{ id: 3, p: 2 },
	]);
});

test("declared order and processing time support live LAG", async () => {
	for (const mode of ["ordered", "processing"]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		let release;
		const observed = new Promise((resolve) => {
			release = resolve;
		});
		const source = env.fromAsyncIterable(
			(async function* () {
				yield { id: 1, t: 1 };
				await Promise.race([
					observed,
					sleep(5000, undefined, { ref: false }).then(() => {
						throw new Error("No output");
					}),
				]);
				yield { id: 2, t: 2 };
			})(),
		);
		tables.createTemporaryView("T", source, {
			columns: ["id", "t"],
			...(mode === "ordered"
				? { orderedColumn: "t" }
				: { processingTimeColumn: "pt" }),
		});
		const rows = [];
		tables
			.sqlQuery(
				`SELECT id, LAG(id) OVER (ORDER BY ${mode === "ordered" ? "t" : "pt"}) AS p FROM T`,
			)
			.toDataStream()
			.forEach((row) => {
				rows.push(row);
				release();
			});
		await env.execute();
		assert.deepEqual(rows, [
			{ id: 1, p: null },
			{ id: 2, p: 1 },
		]);
	}
});

test("navigation validates syntax, order declarations and input modes", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ id: 1, t: 2 }, { id: 2, t: 1 }),
		{
			columns: ["id", "t"],
			orderedColumn: "t",
		},
	);
	for (const sql of [
		"SELECT LAG(id) FROM T",
		"SELECT LAG(id, 1.5) OVER (ORDER BY t) FROM T",
		"SELECT LAG(id, 9007199254740992) OVER (ORDER BY t) FROM T",
		"SELECT LAG(id) OVER (ORDER BY t ROWS CURRENT ROW) FROM T",
		"SELECT LAG(id) OVER w FROM T WINDOW w AS (ORDER BY t RANGE CURRENT ROW)",
		"SELECT LAG(id) OVER missing FROM T",
		"SELECT SUM(id) OVER (ORDER BY t, id RANGE 1 PRECEDING) FROM T",
		"SELECT LAG(missing) OVER (ORDER BY t) FROM T",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
	tables
		.sqlQuery("SELECT LAG(id) OVER (ORDER BY t) AS p FROM T")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(env.execute(), /Declared OVER order decreased/u);
});

test("navigation rejects conflicting columns and inconsistent time types", async () => {
	for (const [rows, options, message] of [
		[[{ id: 1, t: 1, __sql_over_0: 2 }], {}, /conflicts with an input column/u],
		[
			[
				{ id: 1, t: 1 },
				{ id: 2, t: new Date(2) },
			],
			{ eventTimeColumn: "t" },
			/matching types/u,
		],
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView("T", env.fromCollection(rows), {
			columns: Object.keys(rows[0]),
			...options,
		});
		tables
			.sqlQuery("SELECT LAG(id) OVER (ORDER BY t) AS p FROM T")
			.toDataStream()
			.sinkTo(collectSink());
		await assert.rejects(env.execute(), message);
	}
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ id: 1, t: 1 }), {
		columns: ["id", "t"],
		eventTimeColumn: "t",
	});
	assert.throws(
		() => tables.sqlQuery("SELECT LAG(id) OVER (ORDER BY t DESC) FROM T"),
		/ascending order/u,
	);
	const other = new StreamExecutionEnvironment();
	const views = TableEnvironment.create(other);
	views.createTemporaryView("T", other.fromElements({ id: 1, t: 1 }), {
		columns: ["id", "t"],
	});
	assert.throws(
		() =>
			views.sqlQuery("SELECT LAG(id) OVER (ORDER BY t) FROM T", {
				over: { parallelism: 2 },
			}),
		RangeError,
	);
});

test("event-time LAG restores history and pending rows across rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return structuredClone(snapshots.get(path));
		},
	};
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
					return [{ kind: "record", value: { id: 6, k: "a", t: 6, wm: 6 } }];
				return (async function* () {
					yield { kind: "record", value: { id: 1, k: "a", t: 1, wm: 1 } };
					yield { kind: "record", value: { id: 5, k: "a", t: 5, wm: 2 } };
					ready();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	}
	function build(parallelism, distance = 1) {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			watermarked(env.fromSource(source()).uid("source")),
			{
				columns: ["id", "k", "t", "wm"],
				eventTimeColumn: "t",
			},
		);
		const sink = tables
			.sqlQuery(
				`SELECT id, LAG(id, ${distance}, -1) OVER (PARTITION BY k ORDER BY t) AS p FROM T`,
				{ over: { uid: "navigation", parallelism } },
			)
			.toDataStream()
			.sinkTo(collectSink());
		return { env, sink };
	}
	const running = build(1).env.submit();
	await started;
	await running.triggerSavepoint("memory://navigation");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(2);
	restored.env.restoreFromSavepoint("memory://navigation");
	assert.deepEqual(byId(restored.sink, await restored.env.execute()), [
		{ id: 5, p: 1 },
		{ id: 6, p: 5 },
	]);
	const changed = build(1, 2);
	changed.env.restoreFromSavepoint("memory://navigation");
	await assert.rejects(changed.env.execute(), /different definition/u);
});
