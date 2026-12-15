import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

async function collect(env, table) {
	const sink = table.toDataStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("window projection"))
		.map(({ value }) => value);
}

test("fixed window projections assign rows immediately", async () => {
	for (const [tvf, expected] of [
		[
			"TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)",
			[
				[0, 10],
				[0, 10],
				[10, 20],
			],
		],
		[
			"HOP(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
			[
				[0, 10],
				[-5, 5],
				[5, 15],
				[0, 10],
				[10, 20],
				[5, 15],
			],
		],
		[
			"CUMULATE(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
			[
				[0, 5],
				[0, 10],
				[0, 10],
				[10, 15],
				[10, 20],
			],
		],
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			env.fromElements(
				{ t: 1, v: "a" },
				{ t: 6, v: "b" },
				{ t: 10, v: "c" },
				{ t: null, v: "d" },
			),
			{ columns: ["t", "v"] },
		);
		const rows = await collect(env, tables.sqlQuery(`SELECT * FROM ${tvf}`));
		assert.deepEqual(
			rows.map(({ window_start, window_end }) => [window_start, window_end]),
			expected,
		);
		assert.ok(
			rows.every(
				({ window_end, window_time }) => window_time === window_end - 1,
			),
		);
		assert.ok(rows.every(({ v }) => v !== "d"));
	}
});

test("window projections filter and rename columns before the source ends", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let ended = false;
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { t: 2, v: 3 };
			await sleep(80);
			ended = true;
		})(),
	);
	tables.createTemporaryView("T", source, { columns: ["t", "v"] });
	const seen = [];
	tables
		.sqlQuery(`SELECT v AS amount, window_time AS wt
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		WHERE window_start = 0 AND v > 1`)
		.toDataStream()
		.forEach((row) => {
			seen.push([row, ended]);
		});
	await env.execute("immediate window projection");
	assert.deepEqual(seen, [[{ amount: 3, wt: 9 }, false]]);
});

test("session projections emit original rows with final bounds", async () => {
	for (const updating of [false, true]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		const a = { p: "a", t: 0, v: 1 };
		const bridge = { p: "a", t: 4, v: 2 };
		const b = { p: "a", t: 8, v: 3 };
		const input = updating
			? tables.fromChangelogStream(
					env.fromElements(
						{ kind: "insert", row: a },
						{ kind: "insert", row: bridge },
						{ kind: "insert", row: b },
						{ kind: "delete", row: bridge },
					),
				)
			: env.fromElements(a, bridge, b);
		tables.createTemporaryView("T", input, { columns: ["p", "t", "v"] });
		const rows = await collect(
			env,
			tables.sqlQuery(
				`SELECT v, window_start AS s, window_end AS e
			FROM SESSION(TABLE T PARTITION BY p, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)`,
				{ window: { uid: "sessions", parallelism: 2 } },
			),
		);
		assert.deepEqual(
			rows.sort((x, y) => x.v - y.v),
			updating
				? [
						{ v: 1, s: 0, e: 5 },
						{ v: 3, s: 8, e: 13 },
					]
				: [
						{ v: 1, s: 0, e: 13 },
						{ v: 2, s: 0, e: 13 },
						{ v: 3, s: 0, e: 13 },
					],
		);
	}
});

test("fixed window projections preserve changelog kinds", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const row = { t: 6, v: 2 };
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements({ kind: "insert", row }, { kind: "delete", row }),
		),
		{ columns: ["t", "v"] },
	);
	const table = tables.sqlQuery(`SELECT v, window_start, window_end
		FROM HOP(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)`);
	const sink = table.toChangelogStream().sinkTo(collectSink());
	const changes = sink
		.valueFrom(await env.execute("window changes"))
		.map(({ value }) => value);
	assert.deepEqual(
		changes.map(({ kind }) => kind),
		["insert", "insert", "delete", "delete"],
	);
	assert.deepEqual(changes[0].row, changes[2].row);
	assert.deepEqual(changes[1].row, changes[3].row);
});

test("processing time projections preserve original times for retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const row = { v: 2 };
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { kind: "insert", row };
			await sleep(20);
			yield { kind: "delete", row };
		})(),
	);
	tables.createTemporaryView("T", tables.fromChangelogStream(source), {
		processingTimeColumn: "pt",
	});
	const table = tables.sqlQuery(`SELECT pt, window_start, window_end FROM
		TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '1' MILLISECONDS)`);
	const sink = table.toChangelogStream().sinkTo(collectSink());
	const changes = sink
		.valueFrom(await env.execute("processing projection"))
		.map(({ value }) => value);
	assert.equal(changes.length, 2);
	assert.deepEqual(changes[0].row, changes[1].row);
	assert.deepEqual(
		changes.map(({ kind }) => kind),
		["insert", "delete"],
	);
});

test("processing window time can drive a downstream window while input is idle", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let ended = false;
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { v: 1 };
			await sleep(150);
			ended = true;
		})(),
	);
	tables.createTemporaryView("T", source, { processingTimeColumn: "pt" });
	const assigned = tables.sqlQuery(`SELECT v, window_time AS assigned_time
		FROM TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '20' MILLISECONDS)`);
	tables.createTemporaryView("W", assigned, {
		columns: ["v", "assigned_time"],
	});
	const seen = [];
	tables
		.sqlQuery(`SELECT window_start, window_end, SUM(v) AS total
		FROM TUMBLE(TABLE W, DESCRIPTOR(assigned_time), INTERVAL '20' MILLISECONDS)
		GROUP BY window_start, window_end`)
		.toDataStream()
		.forEach((row) => {
			seen.push([row.total, ended]);
		});
	await env.execute("chained processing windows");
	assert.deepEqual(seen, [[1, false]]);
});

test("window projection options and schemas are validated", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ t: 1 }), {
		columns: ["t"],
	});
	assert.throws(
		() => tables.sqlQuery("SELECT t FROM T", { window: {} }),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables.sqlQuery(
				`SELECT * FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '1' SECOND)`,
				{ aggregate: {} },
			),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables.sqlQuery(
				`SELECT missing FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '1' SECOND)`,
			),
		TableQueryError,
	);
});
