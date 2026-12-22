import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	sqlDecimal,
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

test("JSON_VALUE extracts JSON scalars and converts supported return types", async () => {
	assert.equal(await evaluate("JSON_VALUE('{\"a\": true}', '$.a')"), "true");
	assert.equal(
		await evaluate("JSON_VALUE('{\"a\": true}', '$.a' RETURNING BOOLEAN)"),
		true,
	);
	assert.equal(
		await evaluate("JSON_VALUE('{\"n\": \"42\"}', '$.n' RETURNING INT)"),
		42,
	);
	assert.equal(
		await evaluate("JSON_VALUE('{\"n\": 13.89}', '$.n' RETURNING INT)"),
		13,
	);
	assert.deepEqual(
		await evaluate(
			"JSON_VALUE('{\"n\": 13.379}', '$.n' RETURNING DECIMAL(4, 2))",
		),
		sqlDecimal("13.38", 4, 2),
	);
	assert.equal(
		await evaluate("JSON_VALUE('{\"a\": \"héllo\"}', '$.a')"),
		"héllo",
	);
});

test("JSON_VALUE applies strict and lax ON EMPTY and ON ERROR behavior", async () => {
	assert.equal(
		await evaluate(
			"JSON_VALUE('{\"a\": 1}', 'strict $.b' DEFAULT 'empty' ON EMPTY DEFAULT 'error' ON ERROR)",
		),
		"error",
	);
	assert.equal(
		await evaluate(
			"JSON_VALUE('{\"a\": 1}', 'lax $.b' DEFAULT 'empty' ON EMPTY DEFAULT 'error' ON ERROR)",
		),
		"empty",
	);
	assert.equal(
		await evaluate(
			"JSON_VALUE('{\"a\": null}', '$.a' DEFAULT 'empty' ON EMPTY DEFAULT 'error' ON ERROR)",
		),
		"error",
	);
	assert.equal(
		await evaluate(
			"JSON_VALUE('{\"a\": null}', 'lax $.a' DEFAULT 'empty' ON EMPTY DEFAULT 'error' ON ERROR)",
		),
		"empty",
	);
	assert.equal(
		await evaluate(
			"JSON_VALUE('invalid', 'lax $.a' DEFAULT 'empty' ON EMPTY DEFAULT 'error' ON ERROR)",
		),
		"empty",
	);
	assert.equal(
		await evaluate(
			"JSON_VALUE('invalid', '$.a' DEFAULT 'empty' ON EMPTY DEFAULT 'error' ON ERROR)",
		),
		"error",
	);
});

test("JSON_VALUE routes conversion and cardinality failures through ON ERROR", async () => {
	assert.equal(
		await evaluate(
			"JSON_VALUE('{\"n\": \"bad\"}', '$.n' RETURNING INT DEFAULT -1 ON ERROR)",
		),
		-1,
	);
	assert.equal(
		await evaluate(
			"JSON_VALUE('{\"n\": 2147483648}', '$.n' RETURNING INT DEFAULT -1 ON ERROR)",
		),
		-1,
	);
	assert.equal(
		await evaluate(
			"JSON_VALUE('{\"items\": [1, 2]}', 'lax $.items[*]' RETURNING INT DEFAULT -1 ON EMPTY)",
		),
		-1,
	);
	await assert.rejects(
		evaluate("JSON_VALUE('{\"a\": 1}', 'lax $.missing' ERROR ON EMPTY)"),
		TableQueryError,
	);
	await assert.rejects(
		evaluate(
			"JSON_VALUE('{\"n\": \"bad\"}', '$.n' RETURNING INT ERROR ON ERROR)",
		),
		TableQueryError,
	);
});
