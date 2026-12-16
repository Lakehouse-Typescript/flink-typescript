import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
} from "../dist/index.js";

test("mixed null-safe and ordinary join keys match SQL null rules", async () => {
	const left = [
		{ id: 1, a: null, b: 1 },
		{ id: 2, a: null, b: null },
		{ id: 3, a: 2, b: 1 },
		{ id: 4, a: 3, b: 1 },
	];
	const right = [
		{ id: 10, a: null, b: 1 },
		{ id: 11, a: null, b: 1 },
		{ id: 12, a: null, b: null },
		{ id: 13, a: 2, b: 1 },
	];
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("A", env.fromCollection(left), {
		columns: ["id", "a", "b"],
	});
	tables.createTemporaryView("B", env.fromCollection(right), {
		columns: ["id", "a", "b"],
	});
	const sink = tables
		.sqlQuery(
			"SELECT A.id AS a_id, B.id AS b_id FROM A LEFT JOIN B " +
				"ON A.a IS NOT DISTINCT FROM B.a AND A.b = B.b",
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	const counts = new Map();
	for (const {
		value: { kind, row },
	} of sink.valueFrom(result)) {
		const key = JSON.stringify([row.a_id, row.b_id]);
		counts.set(
			key,
			(counts.get(key) ?? 0) +
				(kind === "insert" || kind === "update-after" ? 1 : -1),
		);
	}
	const actual = [...counts].filter(([, count]) => count !== 0);
	const expected = [];
	for (const a of left) {
		const matches = right.filter(
			(b) => a.a === b.a && a.b != null && b.b != null && a.b === b.b,
		);
		for (const b of matches.length ? matches : [null])
			expected.push([JSON.stringify([a.id, b?.id ?? null]), 1]);
	}
	assert.deepEqual(actual.sort(), expected.sort());
});
