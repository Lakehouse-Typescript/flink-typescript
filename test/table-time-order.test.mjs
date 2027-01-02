import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

test("event time ordering emits on watermarks and drops late rows", async () => {
	for (const [sql, expected] of [
		["SELECT id AS name FROM T ORDER BY t, id", [1, 2, 8, 7, 9]],
		[
			"SELECT id AS name FROM T ORDER BY t, id OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY",
			[2, 8],
		],
		[
			"SELECT d.name FROM (SELECT id, t FROM T) d(name, stamp) ORDER BY stamp, name",
			[1, 2, 8, 7, 9],
		],
		["SELECT name FROM D ORDER BY stamp, name", [1, 2, 8, 7, 9]],
	]) {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		let release;
		let ended = false;
		const observed = new Promise((resolve) => {
			release = resolve;
		});
		const source = env.fromAsyncIterable(
			(async function* () {
				yield { t: 9, id: 9, wm: 0 };
				yield { t: 3, id: 2, wm: 2 };
				yield { t: 3, id: 1, wm: 3 };
				await Promise.race([
					observed,
					sleep(5000, undefined, { ref: false }).then(() => {
						throw new Error("Ordering did not advance");
					}),
				]);
				yield { t: 2, id: 0, wm: 4 };
				yield { t: 8, id: 8, wm: 8 };
				yield { t: 9, id: 7, wm: 9 };
				ended = true;
			})(),
		);
		const stream = source.assignTimestampsAndWatermarks(
			(row) => row.t,
			WatermarkStrategy.forGenerator(() => ({
				onEvent(row, _timestamp, output) {
					output.emitWatermark(row.wm);
				},
				onPeriodicEmit() {},
			})),
		);
		tables.createTemporaryView("T", stream, {
			columns: ["t", "id", "wm"],
			eventTimeColumn: "t",
		});
		tables.createTemporaryView(
			"D",
			tables.sqlQuery("SELECT id AS name, t AS stamp FROM T"),
			{
				columns: ["name", "stamp"],
			},
		);
		const seen = [];
		tables
			.sqlQuery(sql, {
				order: { uid: "event-order" },
			})
			.toDataStream()
			.forEach((row) => {
				seen.push([row.name, ended]);
				release();
			});
		await env.execute();
		assert.deepEqual(
			seen.map(([id]) => id),
			expected,
		);
		assert.equal(seen[0][1], false);
	}
});

test("event time attributes validate values and preserve date ordering", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const rows = env.fromElements(
		{ at: new Date(2), id: 2 },
		{ at: new Date(1), id: 1 },
	);
	assert.throws(
		() => tables.createTemporaryView("Bad", rows, { eventTimeColumn: "" }),
		TypeError,
	);
	assert.throws(
		() =>
			tables.createTemporaryView("Bad", rows, {
				columns: ["id"],
				eventTimeColumn: "at",
			}),
		TypeError,
	);
	assert.throws(
		() =>
			tables.createTemporaryView("Bad", rows, {
				eventTimeColumn: "at",
				processingTimeColumn: "at",
			}),
		TypeError,
	);
	tables.createTemporaryView("T", rows, {
		columns: ["at", "id"],
		eventTimeColumn: "at",
	});
	const sink = tables
		.sqlQuery("SELECT at AS time, id FROM T ORDER BY time")
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value.id),
		[1, 2],
	);

	const invalid = new StreamExecutionEnvironment();
	const invalidTables = TableEnvironment.create(invalid);
	invalidTables.createTemporaryView("T", invalid.fromElements({ t: null }), {
		columns: ["t"],
		eventTimeColumn: "t",
	});
	invalidTables
		.sqlQuery("SELECT t FROM T ORDER BY t")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(invalid.execute(), /Event time must be/u);
});

test("event time ordering handles interleaved watermarks and equal-time rows", async () => {
	const rows = Array.from({ length: 3000 }, (_, id) => ({
		id,
		t: 1000 + ((id * 7919) % 2500),
		wm: id,
	}));
	const buffered = [];
	const expected = [];
	let watermark = Number.NEGATIVE_INFINITY;
	const release = (limit) => {
		const ready = buffered.filter(({ t }) => t <= limit);
		ready.sort((a, b) => a.t - b.t || b.id - a.id);
		expected.push(...ready.map(({ id }) => id));
		for (let index = buffered.length - 1; index >= 0; index--)
			if (buffered[index].t <= limit) buffered.splice(index, 1);
	};
	for (const row of rows) {
		if (row.t > watermark) buffered.push(row);
		watermark = row.wm;
		release(watermark);
	}
	release(Number.POSITIVE_INFINITY);
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const source = env.fromCollection(rows).assignTimestampsAndWatermarks(
		(row) => row.t,
		WatermarkStrategy.forGenerator(() => ({
			onEvent(row, _timestamp, output) {
				output.emitWatermark(row.wm);
			},
			onPeriodicEmit() {},
		})),
	);
	tables.createTemporaryView("T", source, {
		columns: ["id", "t", "wm"],
		eventTimeColumn: "t",
	});
	const sink = tables
		.sqlQuery("SELECT id FROM T ORDER BY t, id DESC")
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value.id),
		expected,
	);
});

test("updating tables retain general ordering semantics", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { t: 2 } },
				{ kind: "insert", row: { t: 1 } },
				{ kind: "delete", row: { t: 2 } },
			),
		),
		{ columns: ["t"], eventTimeColumn: "t" },
	);
	const table = tables.sqlQuery("SELECT t FROM T ORDER BY t");
	assert.equal(table.isUpdating, false);
	const sink = table.toDataStream().sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[{ t: 1 }],
	);
});

test("event time ordering restores buffered rows, offset and limit", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			const snapshot = structuredClone(snapshots.get(path));
			const order = snapshot.operators.find(({ uid }) => uid === "order");
			// Earlier savepoints kept entries in arrival order.
			for (const state of order.states.values())
				state.entries.sort((left, right) => left.ordinal - right.ordinal);
			return snapshot;
		},
	};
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
						{ kind: "record", value: { t: 3, id: 3, wm: 3 } },
						{ kind: "record", value: { t: 6, id: 6, wm: 6 } },
					];
				return (async function* () {
					yield { kind: "record", value: { t: 5, id: 5, wm: 0 } };
					yield { kind: "record", value: { t: 1, id: 1, wm: 1 } };
					yield { kind: "record", value: { t: 4, id: 4, wm: 2 } };
					ready();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	};
	const build = (direction) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		const stream = env
			.fromSource(source())
			.uid("source")
			.assignTimestampsAndWatermarks(
				(row) => row.t,
				WatermarkStrategy.forGenerator(() => ({
					onEvent(row, _timestamp, output) {
						output.emitWatermark(row.wm);
					},
					onPeriodicEmit() {},
				})),
			);
		tables.createTemporaryView("T", stream, {
			columns: ["t", "id", "wm"],
			eventTimeColumn: "t",
		});
		const sink = tables
			.sqlQuery(
				`SELECT id FROM T ORDER BY t, id ${direction} OFFSET 1 ROW FETCH FIRST 2 ROWS ONLY`,
				{ order: { uid: "order" } },
			)
			.toDataStream()
			.sinkTo(collectSink());
		return { env, sink };
	};
	const first = build("ASC");
	const running = first.env.submit("event time ordering");
	await started;
	await running.triggerSavepoint("memory://time-order");
	running.cancel(new Error("saved"));
	await assert.rejects(running.completion, /saved/u);
	const restored = build("ASC");
	restored.env.restoreFromSavepoint("memory://time-order");
	const result = await restored.env.execute();
	assert.deepEqual(
		restored.sink.valueFrom(result).map(({ value }) => value.id),
		[3, 4],
	);
	const changed = build("DESC");
	changed.env.restoreFromSavepoint("memory://time-order");
	await assert.rejects(changed.env.execute(), /different definition/u);
});

test("event time columns require consistent timestamp types", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ t: new Date(1) }, { t: 2 }),
		{ columns: ["t"], eventTimeColumn: "t" },
	);
	tables
		.sqlQuery("SELECT t FROM T ORDER BY t")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(env.execute(), /matching types/u);
});

test("a zero limit produces an append-only empty result", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("T", env.fromElements({ t: 1 }), {
		columns: ["t"],
		eventTimeColumn: "t",
	});
	tables.createTemporaryView(
		"U",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { t: 1 } },
				{ kind: "delete", row: { t: 1 } },
			),
		),
		{ columns: ["t"] },
	);
	const sinks = ["T", "U"].map((view) =>
		tables
			.sqlQuery(`SELECT t FROM ${view} ORDER BY t LIMIT 0`)
			.toDataStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const sink of sinks) assert.deepEqual(sink.valueFrom(result), []);
});

test("event time ordering forwards watermarks to downstream SQL windows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const source = env
		.fromElements(
			{ t: 8, id: 8, wm: 0 },
			{ t: 3, id: 3, wm: 3 },
			{ t: 2, id: 2, wm: 4 },
			{ t: 6, id: 6, wm: 9 },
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
	tables.createTemporaryView("T", source, {
		columns: ["t", "id", "wm"],
		eventTimeColumn: "t",
	});
	tables.createTemporaryView(
		"S",
		tables.sqlQuery("SELECT t, id FROM T ORDER BY t, id"),
	);
	const sink = tables
		.sqlQuery(
			"SELECT window_start AS start, COUNT(*) AS n FROM TUMBLE(TABLE S, DESCRIPTOR(t), INTERVAL '5' MILLISECONDS) GROUP BY window_start, window_end",
		)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value),
		[
			{ start: 0, n: 1 },
			{ start: 5, n: 2 },
		],
	);
});

test("terminal ordering checkpoints reopen event time for later input", async () => {
	const { eventTimeSortTable } = await import(
		"../dist/stream/table-time-order.js"
	);
	let transform;
	const environment = {
		addTransform(_id, _name, fn) {
			transform = fn;
			return 3;
		},
		stream() {},
	};
	eventTimeSortTable(
		{ environment, nodeId: 2 },
		[{ column: "t", descending: false, nullsFirst: true }],
		0,
		undefined,
	);
	const row = (t) => ({ value: { kind: "insert", row: { t } }, timestamp: t });
	const barrier = {
		kind: "checkpoint",
		checkpointId: 1n,
		isTerminal: true,
		states: new Map(),
	};
	const first = await Array.fromAsync(
		transform([row(1), barrier], { restoredState: new Map() }),
	);
	const restoredState = first.at(-1).states;
	const output = await Array.fromAsync(
		transform([row(20), row(10), { kind: "watermark", timestamp: 20 }], {
			restoredState,
		}),
	);
	assert.deepEqual(
		output.map((e) => e.value?.t ?? e.timestamp),
		[10, 20, 20, Infinity],
	);
	assert.equal(restoredState.get("operator:3").watermark, Infinity);
});
