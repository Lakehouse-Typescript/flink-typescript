import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

async function evaluate(expression) {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const sink = tables
		.sqlQuery(`SELECT ${expression} AS value`)
		.toDataStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	return sink.valueFrom(result)[0].value.value;
}

test("JSON_QUERY selects structured values and applies array wrappers", async () => {
	assert.equal(
		await evaluate("JSON_QUERY('{\"a\": {\"b\": 1}}', '$.a')"),
		'{"b":1}',
	);
	assert.equal(
		await evaluate("JSON_QUERY('{\"items\": [1, 2]}', '$.items[*]')"),
		"[1,2]",
	);
	assert.equal(
		await evaluate(
			"JSON_QUERY('{\"a\": 1}', '$.a' WITH CONDITIONAL ARRAY WRAPPER)",
		),
		"[1]",
	);
	assert.equal(
		await evaluate(
			"JSON_QUERY('{\"a\": [1, 2]}', '$.a' WITH CONDITIONAL ARRAY WRAPPER)",
		),
		"[1,2]",
	);
	assert.equal(
		await evaluate(
			"JSON_QUERY('{\"a\": 1}', '$.a' WITH UNCONDITIONAL ARRAY WRAPPER)",
		),
		"[1]",
	);
	assert.equal(
		await evaluate("JSON_QUERY('{\"a\": 1}', '$.a' WITH ARRAY WRAPPER)"),
		"[1]",
	);
});

test("JSON_QUERY supports typed arrays and ON EMPTY or ON ERROR results", async () => {
	assert.deepEqual(
		await evaluate(
			"JSON_QUERY('{\"items\": [1, 2]}', '$.items' RETURNING ARRAY<INT>)",
		),
		[1, 2],
	);
	assert.deepEqual(
		await evaluate(
			"JSON_QUERY('{\"items\": [1, true]}', '$.items' RETURNING ARRAY<STRING>)",
		),
		["1", "true"],
	);
	assert.deepEqual(
		await evaluate(
			"JSON_QUERY('{\"a\": 1}', 'lax $.missing' RETURNING ARRAY<INT> EMPTY ARRAY ON EMPTY)",
		),
		[],
	);
	assert.equal(
		await evaluate("JSON_QUERY('{\"a\": 1}', 'lax $.a' EMPTY ARRAY ON EMPTY)"),
		"[]",
	);
	assert.deepEqual(
		await evaluate(
			"JSON_QUERY('{\"items\": [\"bad\"]}', '$.items' RETURNING ARRAY<INT> EMPTY ARRAY ON ERROR)",
		),
		[],
	);
	assert.equal(
		await evaluate(
			"JSON_QUERY('{\"a\": 1}', '$.missing' EMPTY OBJECT ON ERROR)",
		),
		"{}",
	);
	assert.equal(
		await evaluate(
			"JSON_QUERY('{\"a\": 1}', 'strict $.missing' EMPTY ARRAY ON EMPTY EMPTY OBJECT ON ERROR)",
		),
		"{}",
	);
	assert.equal(
		await evaluate(
			"JSON_QUERY('{\"a\": 1}', 'lax $.missing' EMPTY ARRAY ON EMPTY EMPTY OBJECT ON ERROR)",
		),
		"[]",
	);
});

test("JSON_QUERY routes strict scalars and invalid behavior options correctly", async () => {
	assert.equal(
		await evaluate("JSON_QUERY('{\"a\": 1}', '$.a' EMPTY ARRAY ON ERROR)"),
		"[]",
	);
	assert.equal(await evaluate("JSON_QUERY(NULL, '$')"), null);
	await assert.rejects(
		evaluate("JSON_QUERY('{\"a\": 1}', 'lax $.missing' ERROR ON EMPTY)"),
		TableQueryError,
	);
	await assert.rejects(
		evaluate("JSON_QUERY('{\"a\": 1}', '$.a' ERROR ON ERROR)"),
		TableQueryError,
	);
});
