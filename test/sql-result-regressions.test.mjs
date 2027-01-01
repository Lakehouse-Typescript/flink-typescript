import test from "node:test";
import assert from "node:assert/strict";
import {
	TableEnvironment,
	StreamExecutionEnvironment,
	collectSink,
} from "../dist/index.js";
import { evaluateSqlJsonQuery } from "../dist/stream/table-json-path.js";
import { evaluateSqlScalar } from "../dist/stream/table-scalar.js";
import { aggregateWindowChanges } from "../dist/stream/table-aggregation.js";

async function rows(query, views) {
	const env = new StreamExecutionEnvironment(),
		tables = TableEnvironment.create(env);
	for (const [name, data] of Object.entries(views))
		tables.createTemporaryView(name, env.fromCollection(data), {
			columns: Object.keys(data[0]),
		});
	const sink = tables.sqlQuery(query).toChangelogStream().sinkTo(collectSink());
	return sink.valueFrom(await env.execute()).map((e) => e.value.row);
}
test("HAVING preserves distinct percentile arguments", async () => {
	assert.deepEqual(
		await rows(
			"SELECT k FROM t GROUP BY k HAVING PERCENTILE(v, 0.1) < 50 AND PERCENTILE(v, 0.9) > 50",
			{
				t: [
					{ k: 1, v: 0 },
					{ k: 1, v: 100 },
				],
			},
		),
		[{ k: 1 }],
	);
});
test("join keys exclude conditional equalities", async () => {
	assert.deepEqual(
		await rows(
			"SELECT l.id FROM l JOIN r ON l.id = r.id AND CASE WHEN l.strict AND l.k = r.k AND r.active THEN FALSE ELSE TRUE END",
			{
				l: [{ id: 1, k: 1, strict: false }],
				r: [{ id: 1, k: 2, active: true }],
			},
		),
		[{ id: 1 }],
	);
});
test("retracting an omitted null preserves the live JSON entry", () => {
	const changes = [
		["insert", null],
		["insert", 1],
		["delete", null],
	].map(([kind, v]) => ({ kind, row: { g: 1, k: "a", v } }));
	assert.deepEqual(
		aggregateWindowChanges(
			changes,
			["g"],
			[
				{
					function: "json_objectagg",
					keyColumn: "k",
					column: "v",
					onNull: "ABSENT",
					as: "j",
				},
			],
		),
		[{ g: 1, j: '{"a":1}' }],
	);
});
test("JSON quote round trips supplementary characters and path filters match complete alternatives", () => {
	assert.equal(JSON.parse(evaluateSqlScalar("JSON_QUOTE", ["😀"])), "😀");
	const data = '[{"s":"foobar"}]';
	assert.equal(evaluateSqlJsonQuery(data, "$[?(@.s =~ /foo|foobar/)]"), data);
	assert.equal(evaluateSqlJsonQuery(data, "$[?(@.s =~ /bar/)]"), "[]");
});
