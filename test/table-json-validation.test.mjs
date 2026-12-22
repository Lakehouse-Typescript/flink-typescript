import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
} from "../dist/index.js";

test("SQL JSON validation distinguishes kinds and reads the first value", async () => {
	const cases = [
		["{}", "object"],
		['{"a": [1]} trailing', "object"],
		["[]", "array"],
		["[null] trailing", "array"],
		["null", "scalar"],
		["true false", "scalar"],
		["false$", "scalar"],
		["1.25e2 trailing", "scalar"],
		['"escaped\\nvalue" trailing', "scalar"],
		["", "invalid"],
		["01", "invalid"],
		["-01", "invalid"],
		["1e+", "invalid"],
		["1,", "invalid"],
		["1abc", "invalid"],
		["trueX", "invalid"],
		["false_", "invalid"],
		["null1", "invalid"],
		["trueé", "invalid"],
		['{"a": 1,}', "invalid"],
		[null, "unknown"],
	];
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromCollection(cases.map(([payload], id) => ({ id, payload }))),
		{ columns: ["id", "payload"] },
	);
	const sink = tables
		.sqlQuery(`SELECT id, payload IS JSON AS valid, payload IS JSON SCALAR AS scalar,
			payload IS JSON ARRAY AS arr, payload IS JSON OBJECT AS obj,
			payload IS NOT JSON AS invalid FROM T`)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await env.execute())
		.map(({ value }) => value)
		.sort((left, right) => left.id - right.id);
	assert.deepEqual(
		rows,
		cases.map(([, kind], id) => ({
			id,
			valid: kind === "unknown" ? null : kind !== "invalid",
			scalar: kind === "unknown" ? null : kind === "scalar",
			arr: kind === "unknown" ? null : kind === "array",
			obj: kind === "unknown" ? null : kind === "object",
			invalid: kind === "unknown" ? null : kind === "invalid",
		})),
	);
});

test("JSON functions share scalar boundaries and preserve large numbers in paths", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const sink = tables
		.sqlQuery(`SELECT
			JSON_TYPE('123') AS number_type,
			JSON_LENGTH('123') AS number_length,
			JSON_TYPE('1abc') AS invalid_type,
			JSON_LENGTH('trueX') AS invalid_length,
			JSON_VALUE('1abc', '$') AS invalid_value,
			JSON_VALUE('1 trailing', '$') AS first_value,
			JSON_TYPE('{"items":[{"id":9007199254740993,"a":[1,2]}]}',
				'$.items[?(@.id > 9007199254740992)].a') AS array_type,
			JSON_LENGTH('{"items":[{"id":9007199254740993,"a":[1,2]}]}',
				'$.items[?(@.id > 9007199254740992)].a') AS array_length
		`)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(sink.valueFrom(await env.execute())[0].value, {
		number_type: "number",
		number_length: 1,
		invalid_type: null,
		invalid_length: null,
		invalid_value: null,
		first_value: "1",
		array_type: "array",
		array_length: 2,
	});
});
