import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
} from "../dist/index.js";

async function changes(env, table) {
	const sink = table.toChangelogStream().sinkTo(collectSink());
	return sink
		.valueFrom(await env.execute("window relation grouping"))
		.map(({ value }) => value);
}

test("global aggregates count every window assignment", async () => {
	for (const [tvf, count, total] of [
		["TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)", 2, 5],
		[
			"HOP(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
			4,
			10,
		],
		[
			"CUMULATE(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)",
			3,
			7,
		],
		["SESSION(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)", 2, 5],
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"T",
			env.fromElements({ t: 1, v: 2 }, { t: 6, v: 3 }),
			{
				columns: ["t", "v"],
			},
		);
		const result = await changes(
			env,
			tables.sqlQuery(`SELECT COUNT(*) AS n, SUM(v) AS total FROM ${tvf}`, {
				aggregate: { uid: "global", parallelism: 1 },
			}),
		);
		assert.deepEqual(result.at(-1).row, { n: count, total }, tvf);
		assert.equal(result[0].kind, "insert");
	}
});

test("partial window groups update as assignments arrive", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let ended = false;
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { t: 1, v: 2 };
			await sleep(80);
			yield { t: 6, v: 3 };
			ended = true;
		})(),
	);
	tables.createTemporaryView("T", source, { columns: ["t", "v"] });
	const table = tables.sqlQuery(
		`SELECT window_start AS s, SUM(v) AS total
		FROM CUMULATE(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS, INTERVAL '10' MILLISECONDS)
		WHERE window_end = 10 GROUP BY window_start HAVING SUM(v) > 1`,
		{ aggregate: { uid: "partial", parallelism: 2 } },
	);
	const seen = [];
	table.toChangelogStream().forEach((change) => {
		seen.push([change, ended]);
	});
	await env.execute("partial window grouping");
	assert.deepEqual(
		seen.map(([change]) => change),
		[
			{ kind: "insert", row: { s: 0, total: 2 } },
			{ kind: "delete", row: { s: 0, total: 2 } },
			{ kind: "insert", row: { s: 0, total: 5 } },
		],
	);
	assert.equal(seen[0][1], false);
});

test("partial window groups preserve retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const row = { t: 2, v: 4, p: "a" };
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row },
				{ kind: "insert", row: { t: 7, v: 3, p: "a" } },
				{ kind: "delete", row },
			),
		),
		{ columns: ["t", "v", "p"] },
	);
	const result = await changes(
		env,
		tables.sqlQuery(
			`
		SELECT p, window_start AS s, COUNT(*) AS n, SUM(v) AS total
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS)
		GROUP BY p, window_start`,
			{ aggregate: { parallelism: 2 } },
		),
	);
	assert.ok(
		result.some(
			({ kind, row }) => kind === "delete" && row.s === 0 && row.total === 4,
		),
	);
	assert.ok(
		result.some(
			({ kind, row }) => kind === "insert" && row.s === 5 && row.total === 3,
		),
	);
});

test("grouping a window relation handles empty input and time columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("Empty", env.fromCollection([]), {
		columns: ["t", "v"],
	});
	const empty = await changes(
		env,
		tables.sqlQuery(`
		SELECT COUNT(*) AS n FROM TUMBLE(TABLE Empty, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`),
	);
	assert.deepEqual(empty, [{ kind: "insert", row: { n: 0 } }]);

	const other = new StreamExecutionEnvironment();
	const otherTables = TableEnvironment.create(other);
	otherTables.createTemporaryView(
		"T",
		other.fromElements({ t: 1, v: 2 }, { t: 2, v: 3 }),
		{
			columns: ["t", "v"],
		},
	);
	const result = await changes(
		other,
		otherTables.sqlQuery(`
		SELECT window_time AS wt, SUM(v) AS total
		FROM TUMBLE(TABLE T, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_time`),
	);
	assert.deepEqual(result.at(-1).row, { wt: 9, total: 5 });
});

test("partial processing-time groups restore and retract after rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return snapshots.get(path);
		},
	};
	const row = { p: "a", v: 2 };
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
			`
			SELECT p, SUM(v) AS total FROM TUMBLE(TABLE T, DESCRIPTOR(pt), INTERVAL '1' HOUR)
			GROUP BY p`,
			{ aggregate: { uid: "groups", parallelism } },
		);
		return { env, table };
	};
	const first = build(2);
	first.table.toChangelogStream().forEach(() => {});
	const running = first.env.submit("save partial groups");
	await started;
	await running.triggerSavepoint("memory://partial-groups");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://partial-groups");
	const result = await changes(restored.env, restored.table);
	assert.deepEqual(result.at(-1).row, { p: "a", total: 7 });
	assert.ok(
		result.some(
			({ kind, row: value }) => kind === "delete" && value.total === 2,
		),
	);
});
