import assert from "node:assert/strict";
import test from "node:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { StreamExecutionEnvironment, TableEnvironment } from "../dist/index.js";

test("SQL views retain untouched groups across rescaling", async () => {
	const directory = await mkdtemp(join(tmpdir(), "view-"));
	try {
		const path = join(directory, "orders.savepoint");
		const first = [
			{ k: "a", x: 2 },
			{ k: "b", x: 4 },
			{ k: "a", x: 5 },
		];
		function build(records, parallelism) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"T",
				env.fromCollection(records).uid("events"),
			);
			const table = tables.sqlQuery(
				"SELECT k, SUM(x) AS total FROM T GROUP BY k",
				{ aggregate: { uid: "totals", parallelism } },
			);
			return {
				env,
				view: table.materialize({ name: "orders", primaryKey: ["k"] }),
			};
		}
		const initial = build(first, 2);
		await initial.env.execute("orders");
		assert.deepEqual(initial.view.lookup("a"), { k: "a", total: 7 });
		await initial.env.createSavepoint(path, "orders");
		const restored = build([...first, { k: "a", x: 1 }], 3);
		restored.env.restoreFromSavepoint(path);
		await restored.env.execute("orders");
		assert.equal(restored.view.size, 2);
		assert.deepEqual(restored.view.lookup("a"), { k: "a", total: 8 });
		assert.deepEqual(restored.view.lookup("b"), { k: "b", total: 4 });
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
test("composite keys follow retractions and isolate reads", async () => {
	const env = new StreamExecutionEnvironment();
	const a = { id: 1, k: "a", data: [1] },
		b = { ...a, k: "b" },
		c = { ...a, data: [2] };
	const table = TableEnvironment.create(env).fromChangelogStream(
		env.fromElements(
			{ kind: "insert", row: a },
			{ kind: "insert", row: b },
			{ kind: "update-before", row: a },
			{ kind: "update-after", row: c },
			{ kind: "delete", row: b },
		),
	);
	const view = table.materialize({ name: "items", primaryKey: ["id", "k"] });
	await env.execute("items");
	assert.equal(view.lookup(1, "b"), undefined);
	assert.throws(() => view.lookup(1));
	view.snapshot()[0].data.push(3);
	view.lookup(1, "a").data.push(4);
	assert.deepEqual(view.snapshot(), [c]);
});
for (const [ids, maxRows, reason] of [
	[[1, 1], 2, /Duplicate primary key/],
	[[1, 2], 1, /maxRows/],
]) {
	test(`append view rejects ${reason}`, async () => {
		const env = new StreamExecutionEnvironment();
		TableEnvironment.create(env)
			.fromDataStream(env.fromCollection(ids.map((id) => ({ id }))))
			.materialize({ name: "items", primaryKey: ["id"], maxRows });
		await assert.rejects(env.execute("items"), reason);
	});
}

test("reads see changes before the job completes", async () => {
	const env = new StreamExecutionEnvironment();
	const gate = Promise.withResolvers();
	const input = env.fromElements({ id: 1 }, { id: 2 }).map(async (row) => {
		if (row.id === 2) await gate.promise;
		return row;
	});
	const view = TableEnvironment.create(env)
		.fromDataStream(input)
		.materialize({ name: "live", primaryKey: ["id"] });
	const running = env.execute("live");
	try {
		const deadline = Date.now() + 5000;
		while (!view.size && Date.now() < deadline)
			await new Promise((resolve) => setTimeout(resolve, 10));
		assert.deepEqual(view.snapshot(), [{ id: 1 }]);
	} finally {
		gate.resolve();
		await running;
	}
	assert.equal(view.size, 2);
});
