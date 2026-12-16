import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	WatermarkStrategy,
} from "../dist/index.js";

test("typed ordering sorts scalar columns and applies null placement", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const table = tables.fromDataStream(
		env.fromElements(
			{ id: "b", score: 5 },
			{ id: "a", score: 5 },
			{ id: "c", score: null },
			{ id: "d", score: 2 },
		),
	);
	const sink = table
		.orderBy({
			by: [
				{ column: "score", direction: "desc", nulls: "last" },
				{ column: "id" },
			],
			offset: 1,
		})
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(
		sink.valueFrom(await env.execute()).map(({ value }) => value.id),
		["b", "d", "c"],
	);
});

test("typed ordering maintains limited results and returns an empty table for zero", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const table = tables.fromChangelogStream(
		env.fromElements(
			{ kind: "insert", row: { id: "a", score: 4 } },
			{ kind: "insert", row: { id: "b", score: 3 } },
			{ kind: "delete", row: { id: "a", score: 4 } },
		),
	);
	const limited = table.orderBy({
		by: [{ column: "score", direction: "desc" }],
		fetch: 1,
	});
	const sink = limited.toChangelogStream().sinkTo(collectSink());
	const empty = table
		.orderBy({ by: [{ column: "score" }], fetch: 0 })
		.toDataStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	const changes = sink.valueFrom(result).map(({ value }) => value);
	const live = new Map();
	for (const { kind, row } of changes) {
		if (kind === "insert" || kind === "update-after") live.set(row.id, row);
		else live.delete(row.id);
	}
	assert.deepEqual([...live.values()], [{ id: "b", score: 3 }]);
	assert.deepEqual(empty.valueFrom(result), []);
});

test("typed ordering validates keys and limits", () => {
	const env = new StreamExecutionEnvironment();
	const table = TableEnvironment.create(env).fromDataStream(
		env.fromElements({ id: 1 }),
	);
	for (const options of [
		{ by: [] },
		{ by: [{ column: "" }] },
		{ by: [{ column: "id", direction: "up" }] },
		{ by: [{ column: "id", nulls: "middle" }] },
	])
		assert.throws(() => table.orderBy(options), TypeError);
	for (const options of [
		{ by: [{ column: "id" }], offset: -1 },
		{ by: [{ column: "id" }], fetch: 0.5 },
		{ by: [{ column: "id" }], parallelism: 2 },
	])
		assert.throws(() => table.orderBy(options), RangeError);
});

test("typed ordering follows event-time watermarks through selected columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let release;
	let ended = false;
	const observed = new Promise((resolve) => {
		release = resolve;
	});
	const source = env.fromAsyncIterable(
		(async function* () {
			yield { time: 2, id: 2, watermark: 0 };
			yield { time: 1, id: 1, watermark: 1 };
			await Promise.race([
				observed,
				sleep(5000, undefined, { ref: false }).then(() => {
					throw new Error("Ordering did not advance");
				}),
			]);
			yield { time: 3, id: 3, watermark: 3 };
			ended = true;
		})(),
	);
	const stream = source.assignTimestampsAndWatermarks(
		(row) => row.time,
		WatermarkStrategy.forGenerator(() => ({
			onEvent(row, _timestamp, output) {
				output.emitWatermark(row.watermark);
			},
			onPeriodicEmit() {},
		})),
	);
	tables.createTemporaryView("T", stream, {
		columns: ["time", "id", "watermark"],
		eventTimeColumn: "time",
	});
	const seen = [];
	tables
		.from("T")
		.selectColumns("time", "id")
		.orderBy({ by: [{ column: "time" }] })
		.toDataStream()
		.forEach(({ id }) => {
			seen.push([id, ended]);
			release();
		});
	await env.execute();
	assert.deepEqual(
		seen.map(([id]) => id),
		[1, 2, 3],
	);
	assert.equal(seen[0][1], false);
});
