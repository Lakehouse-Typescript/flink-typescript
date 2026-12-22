import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	FileCheckpointStorage,
	Pattern,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
	WatermarkStrategy,
} from "../dist/index.js";
import { keyedValueToken } from "../dist/stream/managed-state.js";
import {
	assertCurrentKeyTokens,
	assertCurrentKeyTokensAsync,
} from "../dist/stream/key-token-compatibility.js";

test("SQL handles singleton JSON paths, typed casts, and epoch seconds", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const sink = tables
		.sqlQuery(`SELECT
    JSON_VALUE('{"a":1}', '$.*' RETURNING INT) AS item,
    JSON_QUERY('{"a":[1,2]}', '$.a[*]' WITH UNCONDITIONAL ARRAY WRAPPER) AS items,
    EXTRACT(EPOCH FROM TO_TIMESTAMP('1970-01-01 00:00:01.500')) AS epoch,
    CAST(CAST('2024-01-15' AS DATE) AS STRING) AS day,
    CAST(TO_DATE('2024-01-15') AS STRING) AS parsed_day,
    CAST(CAST(100 AS DOUBLE) AS STRING) AS floating,
    CAST(100 AS STRING) AS integer_value
  `)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(sink.valueFrom(await env.execute())[0].value, {
		item: 1,
		items: "[1,2]",
		epoch: 1,
		day: "2024-01-15",
		parsed_day: "2024-01-15",
		floating: "100.0",
		integer_value: "100",
	});
});

test("SQL regex positions and repeated matches use UTF-16 offsets", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const sink = tables
		.sqlQuery(`SELECT
    REGEXP_INSTR('😀a😀b', 'a') AS position,
    REGEXP_EXTRACT_ALL('😀a😀b', '.', 0) AS parts,
    REGEXP_REPLACE('😀a😀b', '.', 'x') AS replaced,
    REGEXP_COUNT('😀a', '(?:)') AS empty_matches
  `)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(sink.valueFrom(await env.execute())[0].value, {
		position: 3,
		parts: ["😀", "a", "😀", "b"],
		replaced: "xxxx",
		empty_matches: 3,
	});
	assert.throws(
		() => tables.sqlQuery("SELECT REGEXP('aa', '(a)\\1')"),
		TableQueryError,
	);
});

test("sparse keys remain distinct and checkpoint names accept lone surrogates", async () => {
	assert.notEqual(keyedValueToken([]), keyedValueToken(new Array(1)));
	assert.notEqual(keyedValueToken(new Array(1)), keyedValueToken([undefined]));
	assert.notEqual(
		keyedValueToken([{ a: new Array(1) }]),
		keyedValueToken([{ a: [] }]),
	);
	const directory = await mkdtemp(join(tmpdir(), "checkpoint-names-"));
	try {
		const storage = new FileCheckpointStorage(directory);
		for (const jobName of ["job-\ud800", "job-%uD800", "job-�"]) {
			await storage.save({
				jobName,
				graphSignature: "graph",
				checkpointId: 1n,
				states: new Map(),
				pendingSinkCommits: new Map(),
			});
			assert.equal((await storage.load(jobName)).jobName, jobName);
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("legacy single-hole keys are rejected before restoring state", async () => {
	const legacy = new Map([["array:[]", { key: new Array(1) }]]);
	assert.throws(() => assertCurrentKeyTokens(legacy), /legacy single-hole/u);
	await assert.rejects(
		assertCurrentKeyTokensAsync(legacy),
		/legacy single-hole/u,
	);
	assert.doesNotThrow(() =>
		assertCurrentKeyTokens(new Map([["array:[]", { key: [] }]])),
	);
});

for (const contiguity of ["next", "followedBy", "followedByAny"]) {
	test(`event-only CEP agrees with matched conditions for ${contiguity}`, async () => {
		const events = [
			{ kind: "start", time: 1 },
			{ kind: "start", time: 2 },
			{ kind: "noise", time: 3 },
			{ kind: "end", time: 4 },
			{ kind: "start", time: 5 },
			{ kind: "end", time: 16 },
		];
		async function run(eventOnly) {
			const env = new StreamExecutionEnvironment();
			let pattern = Pattern.begin("start").whereEvent(
				(event) => event.kind === "start",
			);
			pattern = pattern[contiguity]("end");
			pattern = eventOnly
				? pattern.whereEvent(async (event) => event.kind === "end")
				: pattern.where((event) => event.kind === "end");
			const sink = env
				.fromCollection(events)
				.assignTimestampsAndWatermarks(
					(event) => event.time,
					WatermarkStrategy.noWatermarks(),
				)
				.keyBy(() => "key")
				.match(pattern.within(10))
				.select((match) => [match.start[0].time, match.end[0].time])
				.sinkTo(collectSink());
			return sink.valueFrom(await env.execute()).map(({ value }) => value);
		}
		assert.deepEqual(await run(true), await run(false));
	});
}
