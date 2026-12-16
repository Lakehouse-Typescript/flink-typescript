import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function materialize(changes) {
	const counts = new Map();
	for (const { kind, row } of changes) {
		const key = JSON.stringify(row);
		const count = counts.get(key) ?? 0;
		if (kind === "insert" || kind === "update-after")
			counts.set(key, count + 1);
		else {
			assert.ok(count > 0, `Missing row ${key}`);
			if (count === 1) counts.delete(key);
			else counts.set(key, count - 1);
		}
	}
	return [...counts].flatMap(([row, count]) => Array(count).fill(row)).sort();
}

function sorted(rows) {
	return rows.map((row) => JSON.stringify(row)).sort();
}

function expected(operation, all, left, right) {
	const counts = new Map();
	for (const [side, rows] of [
		[0, left],
		[1, right],
	])
		for (const row of rows) {
			const key = JSON.stringify(row);
			const count = counts.get(key) ?? [0, 0];
			count[side]++;
			counts.set(key, count);
		}
	return [...counts]
		.flatMap(([key, [l, r]]) => {
			const n =
				operation === "union"
					? all
						? l + r
						: Number(l + r > 0)
					: operation === "intersect"
						? all
							? Math.min(l, r)
							: Number(l > 0 && r > 0)
						: all
							? Math.max(l - r, 0)
							: Number(l > 0 && r === 0);
			return Array(n).fill(key);
		})
		.sort();
}

test("typed and SQL set operations maintain multiplicities through changes", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const left = [1, 1, 1, 2, null, 3];
	const right = [1, 1, 2, 2, null, 4];
	const changes = (values, removed, added) => [
		...values.map((id) => ({ kind: "insert", row: { id } })),
		...removed.map((id) => ({ kind: "delete", row: { id } })),
		...added.map((id) => ({ kind: "insert", row: { id } })),
	];
	const l = tables.fromChangelogStream(
		env.fromCollection(changes(left, [1, 3], [4])),
	);
	const r = tables.fromChangelogStream(
		env.fromCollection(changes(right, [1, 2, null], [3])),
	);
	tables.createTemporaryView("L", l, { columns: ["id"] });
	tables.createTemporaryView("R", r, { columns: ["id"] });
	const cases = [
		["union", false, "union", "UNION"],
		["union", true, "unionAll", "UNION ALL"],
		["intersect", false, "intersect", "INTERSECT DISTINCT"],
		["intersect", true, "intersectAll", "INTERSECT ALL"],
		["except", false, "minus", "EXCEPT"],
		["except", true, "minusAll", "EXCEPT ALL"],
	];
	const sinks = cases.map(([, , method, sql]) => [
		l[method](r, { parallelism: 3 }).toChangelogStream().sinkTo(collectSink()),
		tables
			.sqlQuery(`SELECT id FROM L ${sql} SELECT id FROM R`, {
				set: { parallelism: 2 },
			})
			.toChangelogStream()
			.sinkTo(collectSink()),
	]);
	const result = await env.execute();
	for (const [index, [operation, all]] of cases.entries())
		for (const sink of sinks[index])
			assert.deepEqual(
				materialize(sink.valueFrom(result).map(({ value }) => value)),
				expected(
					operation,
					all,
					[1, 1, 2, null, 4].map((id) => ({ id })),
					[1, 2, 4, 3].map((id) => ({ id })),
				),
				operation + (all ? " all" : ""),
			);
});

test("SQL set operations align columns by position and respect precedence", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, column, values] of [
		["A", "x", [1, 2]],
		["B", "y", [2, 3]],
		["C", "z", [2, 4]],
	])
		tables.createTemporaryView(
			name,
			env.fromCollection(values.map((v) => ({ [column]: v }))),
			{ columns: [column] },
		);
	const queries = [
		[
			"SELECT x AS n FROM A UNION SELECT y FROM B INTERSECT SELECT z FROM C",
			[1, 2],
		],
		[
			"(SELECT x AS n FROM A UNION SELECT y FROM B) EXCEPT SELECT z FROM C",
			[1, 3],
		],
		[
			"SELECT x AS n FROM A EXCEPT SELECT y FROM B UNION ALL SELECT z FROM C",
			[1, 2, 4],
		],
		[
			"SELECT * FROM A UNION ALL (SELECT * FROM B UNION DISTINCT SELECT * FROM C)",
			[1, 2, 2, 3, 4],
		],
		["((SELECT x AS n FROM A));", [1, 2]],
	];
	const sinks = queries.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [, values]] of queries.entries()) {
		const name = index === 3 ? "x" : "n";
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(values.map((value) => ({ [name]: value }))),
		);
	}
});

test("set operations compose with ranked star projections and operand options", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements(
			{ grp: 1, value: 5 },
			{ grp: 1, value: 7 },
			{ grp: 2, value: 4 },
		),
		{ columns: ["grp", "value"] },
	);
	tables.createTemporaryView("B", env.fromElements({ x: 3, y: 9, z: 1 }), {
		columns: ["x", "y", "z"],
	});
	const sink = tables
		.sqlQuery(
			`
		SELECT *, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY value DESC) AS rn
		FROM A QUALIFY rn <= 1
		UNION ALL SELECT x, y, z FROM B
	`,
			{
				set: {
					uid: "combined",
					left: { rank: { uid: "rank", parallelism: 2 } },
				},
			},
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted([
			{ grp: 1, value: 7, rn: 1 },
			{ grp: 2, value: 4, rn: 1 },
			{ grp: 3, value: 9, rn: 1 },
		]),
	);
});

test("set operations match a reference across seeded retractions", async () => {
	for (let seed = 1; seed <= 4; seed++) {
		let randomState = seed;
		function random(limit) {
			randomState = (randomState * 1664525 + 1013904223) >>> 0;
			return (randomState >>> 8) % limit;
		}
		function generate() {
			const live = [];
			const changes = [];
			for (let step = 0; step < 35; step++) {
				if (live.length && random(3) === 0) {
					const [row] = live.splice(random(live.length), 1);
					changes.push({ kind: "delete", row });
				} else {
					const row = { id: random(5) === 0 ? null : random(6) };
					live.push(row);
					changes.push({ kind: "insert", row });
				}
			}
			return { live, changes };
		}
		const left = generate();
		const right = generate();
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		const l = tables.fromChangelogStream(env.fromCollection(left.changes));
		const r = tables.fromChangelogStream(env.fromCollection(right.changes));
		const cases = [
			["union", false, "union"],
			["union", true, "unionAll"],
			["intersect", false, "intersect"],
			["intersect", true, "intersectAll"],
			["except", false, "minus"],
			["except", true, "minusAll"],
		];
		const sinks = cases.map(([, , method]) =>
			l[method](r, { parallelism: 3 })
				.toChangelogStream()
				.sinkTo(collectSink()),
		);
		const result = await env.execute();
		for (const [index, [operation, all]] of cases.entries())
			assert.deepEqual(
				materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
				expected(operation, all, left.live, right.live),
				`seed ${seed} ${operation} ${all}`,
			);
	}
});

test("set subqueries preserve correlated rows, nulls and precedence", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const orders = [
		{ id: 1, grp: "a" },
		{ id: 2, grp: "a" },
		{ id: 3, grp: "b" },
		{ id: 4, grp: "b" },
		{ id: 5, grp: "c" },
	];
	const b = [
		{ grp: "a", id: 1 },
		{ grp: "a", id: 1 },
		{ grp: "a", id: 2 },
		{ grp: "a", id: null },
		{ grp: "b", id: 3 },
	];
	const c = [
		{ grp: "a", id: 1 },
		{ grp: "a", id: 2 },
		{ grp: "b", id: 4 },
	];
	const d = [
		{ grp: "a", id: 2 },
		{ grp: "b", id: 3 },
	];
	tables.createTemporaryView("A", env.fromCollection(orders), {
		columns: ["id", "grp"],
	});
	for (const [name, rows] of [
		["B", b],
		["C", c],
		["D", d],
	])
		tables.createTemporaryView(name, env.fromCollection(rows), {
			columns: ["grp", "id"],
		});
	const operations = [
		["UNION", "union", false],
		["UNION ALL", "union", true],
		["INTERSECT", "intersect", false],
		["INTERSECT ALL", "intersect", true],
		["EXCEPT", "except", false],
		["EXCEPT ALL", "except", true],
	];
	const cases = operations.map(([sql, op, all]) => {
		const sink = tables
			.sqlQuery(
				`SELECT a.id FROM A a WHERE a.id IN (
			SELECT b.id FROM B b WHERE b.grp = a.grp
			${sql}
			SELECT c.id FROM C c WHERE c.grp = a.grp
		)`,
				{ subquery: { parallelism: 3 } },
			)
			.toChangelogStream()
			.sinkTo(collectSink());
		const ids = orders.filter((order) => {
			const left = b.filter(
				(row) => row.grp === order.grp && row.id === order.id,
			).length;
			const right = c.filter(
				(row) => row.grp === order.grp && row.id === order.id,
			).length;
			return op === "union"
				? left + right > 0
				: op === "intersect"
					? left > 0 && right > 0
					: all
						? left > right
						: left > 0 && right === 0;
		});
		return { sink, expected: sorted(ids.map(({ id }) => ({ id }))) };
	});
	const extra = [
		[
			`EXISTS (SELECT 1 FROM B b WHERE b.grp = a.grp EXCEPT SELECT 2 FROM C c WHERE c.grp = a.grp)`,
			[1, 2, 3, 4],
		],
		[
			`EXISTS (SELECT NULL FROM B b WHERE b.grp = a.grp INTERSECT SELECT NULL FROM C c WHERE c.grp = a.grp)`,
			[1, 2, 3, 4],
		],
		[
			`a.id IN ((SELECT b.id FROM B b WHERE b.grp = a.grp UNION SELECT c.id FROM C c WHERE c.grp = a.grp) INTERSECT SELECT d.id FROM D d WHERE d.grp = a.grp)`,
			[2, 3],
		],
		[
			`EXISTS (SELECT * FROM B b WHERE b.grp = a.grp EXCEPT ALL SELECT * FROM C c WHERE c.grp = a.grp)`,
			[1, 2, 3, 4],
		],
		[
			`a.id IN (SELECT COUNT(*) FROM B b WHERE b.grp = a.grp UNION SELECT COUNT(*) FROM C c WHERE c.grp = a.grp)`,
			[2],
		],
		[
			`a.id IN (SELECT DISTINCT b.id FROM B b WHERE b.grp = a.grp AND b.id IS NOT NULL
			EXCEPT ALL SELECT c.id FROM C c WHERE c.grp = a.grp)`,
			[3],
		],
		[
			`EXISTS (SELECT 1 FROM B b WHERE b.grp = a.grp AND b.id IN (
			SELECT c.id FROM C c WHERE c.grp = a.grp
			INTERSECT SELECT d.id FROM D d WHERE d.grp = a.grp
		))`,
			[1, 2],
		],
	];
	for (const [condition, ids] of extra) {
		const sink = tables
			.sqlQuery(`SELECT a.id FROM A a WHERE ${condition}`)
			.toChangelogStream()
			.sinkTo(collectSink());
		cases.push({ sink, expected: sorted(ids.map((id) => ({ id }))) });
	}
	const result = await env.execute();
	for (const { sink, expected: rows } of cases)
		assert.deepEqual(
			materialize(sink.valueFrom(result).map(({ value }) => value)),
			rows,
		);
});

test("set subqueries track both inputs across savepoint rescaling", async () => {
	const directory = await mkdtemp(join(tmpdir(), "set-subquery-"));
	try {
		const path = join(directory, "state");
		const insert = (id) => ({ kind: "insert", row: { id } });
		const remove = (id) => ({ kind: "delete", row: { id } });
		function build(left, right, parallelism) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"A",
				env.fromElements({ id: 1 }, { id: 2 }).uid("a"),
				{ columns: ["id"] },
			);
			for (const [name, changes] of [
				["B", left],
				["C", right],
			])
				tables.createTemporaryView(
					name,
					tables.fromChangelogStream(env.fromCollection(changes).uid(name)),
					{ columns: ["id"] },
				);
			const sink = tables
				.sqlQuery(
					`SELECT a.id FROM A a WHERE a.id IN (
				SELECT b.id FROM B b WHERE b.id = a.id
				EXCEPT ALL SELECT c.id FROM C c WHERE c.id = a.id
			)`,
					{ subquery: { uid: "set-subquery", parallelism } },
				)
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const left = [insert(1), insert(1)];
		const right = [insert(1)];
		const first = build(left, right, 2);
		const initial = first.sink
			.valueFrom(await first.env.execute())
			.map(({ value }) => value);
		await first.env.createSavepoint(path);
		const next = build(
			[...left, insert(2)],
			[...right, insert(1), remove(1)],
			3,
		);
		next.env.restoreFromSavepoint(path);
		const later = next.sink
			.valueFrom(await next.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(
			materialize([...initial, ...later]),
			sorted([{ id: 1 }, { id: 2 }]),
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("set subqueries validate arity, nesting and declared star columns", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("A", env.fromElements({ id: 1 }), {
		columns: ["id"],
	});
	tables.createTemporaryView("B", env.fromElements({ id: 1, other: 2 }), {
		columns: ["id", "other"],
	});
	tables.createTemporaryView("Unknown", env.fromElements({ id: 1 }));
	for (const condition of [
		"EXISTS (SELECT * FROM A EXCEPT SELECT * FROM B)",
		"EXISTS (SELECT * FROM Unknown UNION SELECT * FROM A)",
		"a.id IN (SELECT id FROM A UNION SELECT id, other FROM B)",
		"EXISTS (SELECT id FROM A UNION)",
		`EXISTS (${Array(103).fill("SELECT id FROM A").join(" UNION ")})`,
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT a.id FROM A a WHERE ${condition}`),
			TableQueryError,
		);
});

test("set operations validate operands, options and missing retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const a = tables.fromDataStream(env.fromElements({ id: 1 }));
	const other = new StreamExecutionEnvironment();
	const foreign = TableEnvironment.create(other).fromDataStream(
		other.fromElements({ id: 1 }),
	);
	assert.throws(() => a.union(foreign), /same execution environment/u);
	assert.throws(() => a.union(a, null), TypeError);
	assert.throws(() => a.intersect(a, { parallelism: 0 }), RangeError);
	tables.createTemporaryView("A", a, { columns: ["id"] });
	tables.createTemporaryView("B", env.fromElements({ id: 1, other: 2 }), {
		columns: ["id", "other"],
	});
	tables.createTemporaryView("Unknown", a);
	for (const sql of [
		"SELECT id FROM A UNION",
		"SELECT id FROM A INTERSECT ALL",
		"SELECT id FROM A EXCEPT (SELECT id FROM A",
		"SELECT * FROM A UNION SELECT * FROM B",
		"SELECT * FROM A UNION SELECT * FROM Unknown",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
	assert.throws(
		() => tables.sqlQuery("SELECT id FROM A", { set: {} }),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables.sqlQuery("SELECT id FROM A UNION SELECT id FROM A", {
				distinct: {},
			}),
		TableQueryError,
	);
	const invalid = tables.fromChangelogStream(
		env.fromElements({ kind: "delete", row: { id: 1 } }),
	);
	invalid.minus(a).toChangelogStream().sinkTo(collectSink());
	await assert.rejects(
		env.execute(),
		/Cannot retract a missing set operation row/u,
	);
});

test("set state restores and rescales across both inputs", async () => {
	const directory = await mkdtemp(join(tmpdir(), "table-set-"));
	try {
		const path = join(directory, "state");
		function build(left, right, parallelism, method = "minusAll") {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			const l = tables.fromChangelogStream(
				env.fromCollection(left).uid("left"),
			);
			const r = tables.fromChangelogStream(
				env.fromCollection(right).uid("right"),
			);
			const sink = l[method](r, { uid: "minus", parallelism })
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const insert = (id) => ({ kind: "insert", row: { id } });
		const remove = (id) => ({ kind: "delete", row: { id } });
		const left = [insert(1), insert(1), insert(2)];
		const right = [insert(1), insert(3)];
		const first = build(left, right, 1);
		const initial = first.sink
			.valueFrom(await first.env.execute())
			.map(({ value }) => value);
		await first.env.createSavepoint(path);
		const next = build(
			[...left, remove(2), insert(3)],
			[...right, remove(1)],
			4,
		);
		next.env.restoreFromSavepoint(path);
		const later = next.sink
			.valueFrom(await next.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(
			materialize([...initial, ...later]),
			sorted([{ id: 1 }, { id: 1 }]),
		);
		const changed = build([...left, insert(1)], right, 2, "intersectAll");
		changed.env.restoreFromSavepoint(path);
		await assert.rejects(changed.env.execute(), /Set operation changed/u);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
