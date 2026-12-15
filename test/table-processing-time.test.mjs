import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
} from "../dist/index.js";
import { windowDeadlines } from "../dist/stream/table-processing-time.js";

async function collect(env, table) {
	const sink = table.toDataStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("processing time SQL"))
		.map(({ value }) => value);
}

test("processing time drives all SQL window kinds", async () => {
	for (const kind of ["tumble", "hop", "cumulate", "session"]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView("T", env.fromElements({ v: 3 }), {
			columns: ["v"],
			processingTimeColumn: "pt",
		});
		const offset = Date.now();
		const tvf =
			kind === "tumble"
				? `TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '40' MILLISECONDS, INTERVAL '${offset}' MILLISECONDS)`
				: kind === "hop"
					? `HOP(TABLE T, DESCRIPTOR(pt), INTERVAL '20' MILLISECONDS, INTERVAL '40' MILLISECONDS, INTERVAL '${offset}' MILLISECONDS)`
					: kind === "cumulate"
						? `CUMULATE(TABLE T, DESCRIPTOR(pt), INTERVAL '20' MILLISECONDS, INTERVAL '40' MILLISECONDS, INTERVAL '${offset}' MILLISECONDS)`
						: "SESSION(TABLE T, DESCRIPTOR(pt), INTERVAL '30' MILLISECONDS)";
		const rows = await collect(
			env,
			tables.sqlQuery(
				`SELECT window_start AS s, window_end AS e, MIN(pt) AS t, SUM(v) AS total
			FROM ${tvf} GROUP BY window_start, window_end`,
				{ aggregate: { parallelism: 2, uid: "windows" } },
			),
		);
		assert.ok(rows.length > 0, kind);
		const timestamp = rows[0].t;
		const expected = [];
		if (kind === "session") expected.push([timestamp, timestamp + 30]);
		else if (kind === "tumble") {
			const start = offset + Math.floor((timestamp - offset) / 40) * 40;
			expected.push([start, start + 40]);
		} else if (kind === "hop") {
			const start = offset + Math.floor((timestamp - offset) / 20) * 20;
			expected.push([start - 20, start + 20], [start, start + 40]);
		} else {
			const start = offset + Math.floor((timestamp - offset) / 40) * 40;
			for (
				let end = start + (Math.floor((timestamp - start) / 20) + 1) * 20;
				end <= start + 40;
				end += 20
			)
				expected.push([start, end]);
		}
		assert.deepEqual(
			rows
				.map(({ s, e, t, total }) => {
					assert.equal(t, timestamp);
					assert.equal(total, 3);
					return [s, e];
				})
				.sort((a, b) => a[1] - b[1]),
			expected.sort((a, b) => a[1] - b[1]),
			kind,
		);
	}
});

test("processing time retractions reuse the original assignment", async () => {
	for (const kind of ["tumble", "hop", "cumulate", "session"]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		const row = { p: "a", v: 4 };
		const changes = env.fromAsyncIterable(
			(async function* () {
				yield { kind: "insert", row };
				await sleep(30);
				yield { kind: "delete", row };
			})(),
		);
		tables.createTemporaryView("T", tables.fromChangelogStream(changes), {
			columns: ["p", "v"],
			processingTimeColumn: "pt",
		});
		const offset = Date.now();
		const tvf =
			kind === "tumble"
				? `TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '500' MILLISECONDS, INTERVAL '${offset}' MILLISECONDS)`
				: kind === "hop"
					? `HOP(TABLE T, DESCRIPTOR(pt), INTERVAL '250' MILLISECONDS, INTERVAL '500' MILLISECONDS, INTERVAL '${offset}' MILLISECONDS)`
					: kind === "cumulate"
						? `CUMULATE(TABLE T, DESCRIPTOR(pt), INTERVAL '250' MILLISECONDS, INTERVAL '500' MILLISECONDS, INTERVAL '${offset}' MILLISECONDS)`
						: "SESSION(TABLE T PARTITION BY p, DESCRIPTOR(pt), INTERVAL '500' MILLISECONDS)";
		assert.deepEqual(
			await collect(
				env,
				tables.sqlQuery(
					`SELECT window_start, window_end, COUNT(*) AS n FROM ${tvf}
			GROUP BY window_start, window_end`,
				),
			),
			[],
			kind,
		);
	}
});

test("processing time columns are available in ordinary queries", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ v: 1 }), {
		columns: ["v"],
		processingTimeColumn: "pt",
	});
	const rows = await collect(env, tables.sqlQuery("SELECT v, pt FROM T"));
	assert.equal(rows[0].v, 1);
	assert.ok(Number.isSafeInteger(rows[0].pt));
	for (const column of ["", "bad name", 1, null])
		assert.throws(
			() =>
				tables.createTemporaryView("Other", env.fromElements({}), {
					processingTimeColumn: column,
				}),
			TypeError,
		);
});

test("processing time materialization preserves changelog timestamps", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const row = { v: 1 };
	const changes = env.fromElements(
		{ kind: "insert", row },
		{ kind: "insert", row },
		{ kind: "delete", row },
		{ kind: "delete", row },
	);
	tables.createTemporaryView("T", tables.fromChangelogStream(changes), {
		processingTimeColumn: "pt",
	});
	const sink = tables
		.sqlQuery("SELECT v, pt FROM T")
		.toChangelogStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await env.execute("processing changelog"))
		.map(({ value }) => value);
	assert.deepEqual(
		rows.map(({ kind }) => kind),
		["insert", "insert", "delete", "delete"],
	);
	assert.deepEqual(rows[0].row, rows[2].row);
	assert.deepEqual(rows[1].row, rows[3].row);
});

test("processing time window deadlines match aligned boundaries", () => {
	const spec = {
		kind: "tumble",
		sizeMs: 10,
		stepMs: 4,
		offsetMs: -2,
		partitionBy: [],
	};
	assert.deepEqual(windowDeadlines(-3, spec), [-2]);
	assert.deepEqual(windowDeadlines(-2, spec), [8]);
	assert.deepEqual(
		windowDeadlines(1, { ...spec, kind: "hop" }),
		[8, 4, 0].filter((end) => end > 1),
	);
	assert.deepEqual(
		windowDeadlines(3, { ...spec, kind: "cumulate", sizeMs: 12 }),
		[6, 10],
	);
	assert.deepEqual(
		windowDeadlines(2, { ...spec, kind: "hop", sizeMs: 2, stepMs: 8 }),
		[],
	);
	assert.deepEqual(windowDeadlines(3, { ...spec, kind: "session" }), [13]);
});

test("processing time rejects collisions with source columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ v: 1, pt: 2 }), {
		processingTimeColumn: "pt",
	});
	await assert.rejects(
		collect(env, tables.sqlQuery("SELECT pt FROM T")),
		/already exists/u,
	);
});

test("processing windows fire while their source is idle", async () => {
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
	const seen = [];
	tables
		.sqlQuery(
			`SELECT window_start, window_end, COUNT(*) AS n
		FROM TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '20' MILLISECONDS)
		GROUP BY window_start, window_end`,
			{ aggregate: { parallelism: 3 } },
		)
		.toDataStream()
		.forEach((row) => {
			seen.push([row.n, ended]);
		});
	await env.execute("idle processing time");
	assert.deepEqual(seen, [[1, false]]);
});

test("processing sessions split when a bridging row is retracted", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = { p: "a", v: 1 };
	const bridge = { p: "a", v: 2 };
	const b = { p: "a", v: 3 };
	const changes = env.fromAsyncIterable(
		(async function* () {
			yield { kind: "insert", row: a };
			await sleep(300);
			yield { kind: "insert", row: bridge };
			await sleep(300);
			yield { kind: "insert", row: b };
			yield { kind: "delete", row: bridge };
		})(),
	);
	tables.createTemporaryView("T", tables.fromChangelogStream(changes), {
		processingTimeColumn: "pt",
	});
	const rows = await collect(
		env,
		tables.sqlQuery(`
		SELECT window_start, window_end, SUM(v) AS total
		FROM SESSION(TABLE T PARTITION BY p, DESCRIPTOR(pt), INTERVAL '500' MILLISECONDS)
		GROUP BY window_start, window_end
	`),
	);
	assert.deepEqual(rows.map(({ total }) => total).sort(), [1, 3]);
	assert.ok(
		rows.every(
			({ window_start, window_end }) => window_end - window_start === 500,
		),
	);
});

test("processing sessions can partition by the virtual time column", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { kind: "insert", row: { v: 1 } };
			await sleep(25);
			yield { kind: "insert", row: { v: 2 } };
		})(),
	);
	tables.createTemporaryView("T", tables.fromChangelogStream(source), {
		processingTimeColumn: "pt",
	});
	const rows = await collect(
		env,
		tables.sqlQuery(`
		SELECT window_start, window_end, SUM(v) AS total
		FROM SESSION(TABLE T PARTITION BY pt, DESCRIPTOR(pt), INTERVAL '80' MILLISECONDS)
		GROUP BY window_start, window_end
	`),
	);
	assert.deepEqual(rows.map(({ total }) => total).sort(), [1, 2]);
	assert.ok(
		rows.every(
			({ window_start, window_end }) => window_end - window_start === 80,
		),
	);
});

test("processing time state restores across parallelism changes", async () => {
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
	const row = { p: "a", v: 2 };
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
						{ kind: "record", value: { kind: "delete", row } },
						{
							kind: "record",
							value: { kind: "insert", row: { p: "a", v: 7 } },
						},
					];
				return (async function* () {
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
	const offset = Date.now() + 1500;
	const build = (parallelism) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			tables.fromChangelogStream(env.fromSource(source()).uid("source")),
			{
				processingTimeColumn: "pt",
			},
		);
		const table = tables.sqlQuery(
			`SELECT window_start, window_end, SUM(v) AS total
			FROM TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '3000' MILLISECONDS, INTERVAL '${offset}' MILLISECONDS)
			GROUP BY window_start, window_end`,
			{ aggregate: { uid: "windows", parallelism } },
		);
		return { env, table };
	};
	const first = build(2);
	first.table.toDataStream().forEach(() => {
		assert.fail("window fired early");
	});
	const running = first.env.submit("save processing time");
	await started;
	await running.triggerSavepoint("memory://processing-time");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://processing-time");
	const rows = await collect(restored.env, restored.table);
	assert.equal(rows.length, 1);
	assert.equal(rows[0].total, 7);
});
