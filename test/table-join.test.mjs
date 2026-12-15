import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	FileSpillStateBackend,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function materialize(changes) {
	const rows = new Map();
	for (const { kind, row } of changes) {
		const token = JSON.stringify(row);
		const count = rows.get(token) ?? 0;
		if (kind === "insert") rows.set(token, count + 1);
		else {
			assert.equal(kind, "delete");
			assert.ok(count > 0, `Missing row ${token}`);
			if (count === 1) rows.delete(token);
			else rows.set(token, count - 1);
		}
	}
	return [...rows].sort(([a], [b]) => a.localeCompare(b));
}

test("left joins track duplicates, updates, null keys, and first and last matches", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let release;
	const firstUnmatched = new Promise((resolve) => {
		release = resolve;
	});
	const left = tables.fromChangelogStream(
		env.fromElements(
			{ kind: "insert", row: { id: 1n, name: "a" } },
			{ kind: "insert", row: { id: 1n, name: "a" } },
			{ kind: "insert", row: { id: 2, name: "b" } },
			{ kind: "insert", row: { id: null, name: "null" } },
			{ kind: "delete", row: { id: 2, name: "b" } },
		),
	);
	const right = tables.fromChangelogStream(
		env
			.fromElements(
				{ kind: "insert", row: { id: 1, name: "one" } },
				{ kind: "insert", row: { id: 1, name: "one" } },
				{ kind: "update-before", row: { id: 1, name: "one" } },
				{ kind: "delete", row: { id: 1, name: "one" } },
				{ kind: "update-after", row: { id: 1, name: "two" } },
				{ kind: "insert", row: { id: null, name: "never" } },
			)
			.map(async (change) => {
				await firstUnmatched;
				return change;
			}),
	);
	const joined = left.leftJoin(right, {
		leftKey: (row) => row.id,
		rightKey: (row) => row.id,
		select: (l, r) => ({ left: l.name, right: r?.name ?? null }),
		parallelism: 2,
	});
	const sink = joined
		.toChangelogStream()
		.mapSync((change) => {
			if (
				change.kind === "insert" &&
				change.row.left === "a" &&
				change.row.right === null
			)
				release();
			return change;
		})
		.sinkTo(collectSink());
	const result = await env.execute("left join");
	const changes = sink.valueFrom(result).map(({ value }) => value);
	assert.ok(
		changes.some(
			({ kind, row }) =>
				kind === "delete" && row.left === "a" && row.right === null,
		),
	);
	assert.deepEqual(materialize(changes), [
		[JSON.stringify({ left: "a", right: "two" }), 2],
		[JSON.stringify({ left: "null", right: null }), 1],
	]);
});

test("inner joins match tuple keys and retract their results", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const left = tables.fromChangelogStream(
		env.fromElements(
			{ kind: "insert", row: { a: 1, b: "x", v: "old" } },
			{ kind: "update-before", row: { a: 1, b: "x", v: "old" } },
			{ kind: "update-after", row: { a: 1, b: "x", v: "new" } },
			{ kind: "insert", row: { a: 1, b: null, v: "null" } },
		),
	);
	const right = tables.fromDataStream(
		env.fromElements({ a: 1n, b: "x", v: "match" }, { a: 1, b: null, v: "no" }),
	);
	const sink = left
		.join(right, {
			leftKey: (r) => [r.a, r.b],
			rightKey: (r) => [r.a, r.b],
			select: (l, r) => ({ l: l.v, r: r.v }),
		})
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("inner join");
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		[[JSON.stringify({ l: "new", r: "match" }), 1]],
	);
});

test("join validates ownership, selectors, keys, and retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const table = tables.fromDataStream(env.fromElements({ id: 1 }));
	const otherEnv = new StreamExecutionEnvironment();
	const other = TableEnvironment.create(otherEnv).fromDataStream(
		otherEnv.fromElements({ id: 1 }),
	);
	const options = {
		leftKey: (r) => r.id,
		rightKey: (r) => r.id,
		select: (l) => l,
	};
	assert.throws(
		() => table.join(other, options),
		/same execution environment/u,
	);
	assert.throws(
		() => table.join(table, { ...options, leftKey: null }),
		TypeError,
	);
	for (const key of [[], {}, [1, {}]]) {
		const testEnv = new StreamExecutionEnvironment();
		const t = TableEnvironment.create(testEnv).fromDataStream(
			testEnv.fromElements({ id: 1 }),
		);
		t.join(t, { ...options, leftKey: () => key })
			.toChangelogStream()
			.sinkTo(collectSink());
		await assert.rejects(testEnv.execute("invalid key"), /Join keys/u);
	}
	const bad = tables.fromChangelogStream(
		env.fromElements({ kind: "delete", row: { id: 1 } }),
	);
	bad.join(table, options).toChangelogStream().sinkTo(collectSink());
	await assert.rejects(env.execute("invalid retract"), /missing join row/u);
});

test("join state restores and resizes across savepoints", async () => {
	const directory = await mkdtemp(join(tmpdir(), "table-join-"));
	try {
		const path = join(directory, "join.savepoint");
		const build = (leftRows, rightRows, parallelism) => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			const left = tables.fromDataStream(
				env.fromCollection(leftRows).uid("left"),
			);
			const right = tables.fromDataStream(
				env.fromCollection(rightRows).uid("right"),
			);
			const sink = left
				.leftJoin(right, {
					leftKey: (r) => r.id,
					rightKey: (r) => r.id,
					select: (l, r) => ({ l: l.name, r: r?.name ?? null }),
					uid: "join",
					parallelism,
				})
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		};
		const left = [
			{ id: 1, name: "a" },
			{ id: 2, name: "b" },
		];
		const right = [{ id: 1, name: "x" }];
		const initial = build(left, right, 2);
		const first = initial.sink
			.valueFrom(await initial.env.execute("join"))
			.map(({ value }) => value);
		await initial.env.createSavepoint(path, "join");
		const restored = build(
			[...left, { id: 1, name: "c" }],
			[...right, { id: 2, name: "y" }],
			3,
		);
		restored.env.restoreFromSavepoint(path);
		const later = restored.sink
			.valueFrom(await restored.env.execute("join"))
			.map(({ value }) => value);
		assert.deepEqual(materialize([...first, ...later]), [
			[JSON.stringify({ l: "a", r: "x" }), 1],
			[JSON.stringify({ l: "b", r: "y" }), 1],
			[JSON.stringify({ l: "c", r: "x" }), 1],
		]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("SQL joins support aliases, composite keys, filters, and aggregation", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements(
			{ region: "a", product: 1, tenant: "x", amount: 20 },
			{ region: "a", product: 1, tenant: "x", amount: 40 },
			{ region: "b", product: 2, tenant: "x", amount: 9 },
		),
		{ columns: ["region", "product", "tenant", "amount"] },
	);
	tables.createTemporaryView(
		"Products",
		env.fromElements(
			{ id: 1n, tenant: "x", active: true },
			{ id: 2, tenant: "x", active: false },
			{ id: 1, tenant: "y", active: true },
		),
		{ columns: ["id", "tenant", "active"] },
	);
	const table = tables.sqlQuery(
		`SELECT o.region AS region, SUM(o.amount) AS total
		FROM Orders AS o INNER JOIN Products p ON (p.id = o.product AND (o.tenant = p.tenant))
		WHERE p.active = TRUE GROUP BY o.region HAVING SUM(o.amount) > 30`,
		{
			join: { uid: "orders-products", parallelism: 2 },
			aggregate: { uid: "totals" },
		},
	);
	const sink = table.toChangelogStream().sinkTo(collectSink());
	const result = await env.execute("sql join");
	const rows = sink.valueFrom(result).map(({ value }) => value);
	assert.deepEqual(materialize(rows), [
		[JSON.stringify({ region: "a", total: 60 }), 1],
	]);
});

test("SQL left joins expose nulls and resolve unique unqualified columns", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ id: 1, label: "one" }, { id: null, label: "null" }),
		{
			columns: ["id", "label"],
		},
	);
	tables.createTemporaryView(
		"B",
		env.fromElements({ id: 1, name: "match" }, { id: null, name: "never" }),
		{
			columns: ["id", "name"],
		},
	);
	const selected = tables.sqlQuery(
		`SELECT label, name FROM A a LEFT OUTER JOIN B b ON a.id = b.id`,
	);
	const star = tables.sqlQuery("SELECT * FROM A a JOIN B b ON a.id = b.id");
	const a = selected.toChangelogStream().sinkTo(collectSink());
	const b = star.toChangelogStream().sinkTo(collectSink());
	const result = await env.execute("left sql");
	assert.deepEqual(materialize(a.valueFrom(result).map(({ value }) => value)), [
		[JSON.stringify({ label: "null", name: null }), 1],
		[JSON.stringify({ label: "one", name: "match" }), 1],
	]);
	assert.deepEqual(materialize(b.valueFrom(result).map(({ value }) => value)), [
		[
			JSON.stringify({
				"a.id": 1,
				"a.label": "one",
				"b.id": 1,
				"b.name": "match",
			}),
			1,
		],
	]);
});

test("SQL joins validate references, conditions, and options", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const name of ["A", "B"]) {
		tables.createTemporaryView(name, env.fromElements({ id: 1 }), {
			columns: ["id"],
		});
	}
	tables.createTemporaryView("C", env.fromElements({ id: 1 }));
	for (const query of [
		"SELECT id FROM A JOIN B ON A.id = B.id",
		"SELECT A.missing FROM A JOIN B ON A.id = B.id",
		"SELECT A.id FROM A JOIN B ON A.missing = B.id",
		"SELECT id FROM A JOIN C ON A.id = C.id",
		"SELECT A.id FROM A JOIN B ON A.id = A.id",
		"SELECT A.id FROM A JOIN B ON id = B.id",
		"SELECT A.id FROM A JOIN B ON A.id > B.id",
		"SELECT A.id FROM A LEFT JOIN B",
		"SELECT A.id FROM A JOIN A ON A.id = A.id",
	])
		assert.throws(() => tables.sqlQuery(query), TableQueryError, query);
	assert.throws(
		() => tables.sqlQuery("SELECT id FROM A", { join: { uid: "j" } }),
		TableQueryError,
	);
	assert.throws(
		() => tables.sqlQuery("SELECT * FROM A LEFT JOIN C ON A.id = C.id"),
		TableQueryError,
	);
});

test("qualified single-table columns work with projections, filters, and groups", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements({ k: "a", x: 2 }, { k: "a", x: 3 }),
		{
			columns: ["k", "x"],
		},
	);
	const projected = tables.sqlQuery("SELECT t.x FROM T AS t WHERE t.x > 2");
	const star = tables.sqlQuery("SELECT * FROM T t WHERE t.x > 2");
	const grouped = tables.sqlQuery(
		"SELECT t.k, SUM(t.x) AS total FROM T t GROUP BY t.k HAVING SUM(t.x) > 4",
	);
	const a = projected.toDataStream().sinkTo(collectSink());
	const b = star.toDataStream().sinkTo(collectSink());
	const c = grouped.toChangelogStream().sinkTo(collectSink());
	const result = await env.execute("qualified columns");
	assert.deepEqual(
		a.valueFrom(result).map(({ value }) => value),
		[{ x: 3 }],
	);
	assert.deepEqual(
		b.valueFrom(result).map(({ value }) => value),
		[{ k: "a", x: 3 }],
	);
	assert.deepEqual(materialize(c.valueFrom(result).map(({ value }) => value)), [
		[JSON.stringify({ k: "a", total: 5 }), 1],
	]);
});

test("full joins restore unmatched rows when the last match is retracted", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let leftReady;
	let matchReady;
	const unmatched = new Promise((resolve) => {
		leftReady = resolve;
	});
	const matched = new Promise((resolve) => {
		matchReady = resolve;
	});
	const left = tables.fromChangelogStream(
		env
			.fromElements(
				{ kind: "insert", row: { id: 1, name: "a" } },
				{ kind: "delete", row: { id: 1, name: "a" } },
				{ kind: "insert", row: { id: 3, name: "c" } },
			)
			.map(async (change) => {
				if (change.kind === "delete") await matched;
				return change;
			}),
	);
	const right = tables.fromDataStream(
		env
			.fromElements({ id: 1, name: "x" }, { id: 2, name: "y" })
			.map(async (row) => {
				await unmatched;
				return row;
			}),
	);
	const sink = left
		.fullJoin(right, {
			leftKey: (r) => r.id,
			rightKey: (r) => r.id,
			select: (l, r) => ({ l: l?.name ?? null, r: r?.name ?? null }),
		})
		.toChangelogStream()
		.mapSync((change) => {
			if (
				change.kind === "insert" &&
				change.row.l === "a" &&
				change.row.r === null
			)
				leftReady();
			if (
				change.kind === "insert" &&
				change.row.l === "a" &&
				change.row.r === "x"
			)
				matchReady();
			return change;
		})
		.sinkTo(collectSink());
	const changes = sink
		.valueFrom(await env.execute("full join"))
		.map(({ value }) => value);
	assert.ok(
		changes.some(
			({ kind, row }) => kind === "insert" && row.l === null && row.r === "x",
		),
	);
	assert.deepEqual(materialize(changes), [
		[JSON.stringify({ l: "c", r: null }), 1],
		[JSON.stringify({ l: null, r: "x" }), 1],
		[JSON.stringify({ l: null, r: "y" }), 1],
	]);
});

test("SQL right and full joins retain their unmatched sides", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ id: 1, name: "a" }, { id: 2, name: "b" }),
		{ columns: ["id", "name"] },
	);
	tables.createTemporaryView(
		"B",
		env.fromElements({ id: 2, name: "x" }, { id: 3, name: "y" }),
		{ columns: ["id", "name"] },
	);
	const right = tables.sqlQuery(
		"SELECT a.name AS l, b.name AS r FROM A a RIGHT JOIN B b ON a.id = b.id",
	);
	const full = tables.sqlQuery(
		"SELECT a.name AS l, b.name AS r FROM A a FULL OUTER JOIN B b ON a.id = b.id",
	);
	const a = right.toChangelogStream().sinkTo(collectSink());
	const b = full.toChangelogStream().sinkTo(collectSink());
	const result = await env.execute("outer joins");
	const expected = [
		[JSON.stringify({ l: "b", r: "x" }), 1],
		[JSON.stringify({ l: null, r: "y" }), 1],
	];
	assert.deepEqual(
		materialize(a.valueFrom(result).map(({ value }) => value)),
		expected,
	);
	assert.deepEqual(
		materialize(b.valueFrom(result).map(({ value }) => value)),
		[[JSON.stringify({ l: "a", r: null }), 1], ...expected].sort(([a], [b]) =>
			a.localeCompare(b),
		),
	);
});

test("all join modes match a reference multiset after mixed retractions", async () => {
	let seed = 73;
	const random = (limit) => {
		seed = (seed * 48271) % 2147483647;
		return seed % limit;
	};
	const generate = (prefix) => {
		const input = [];
		const rows = [];
		for (let i = 0; i < 100; i += 1) {
			if (rows.length && random(3) === 0) {
				const [row] = rows.splice(random(rows.length), 1);
				input.push({ kind: "delete", row });
			} else {
				const row = {
					id: `${prefix}${random(6)}`,
					key: random(5) === 0 ? null : random(4),
				};
				rows.push(row);
				input.push({ kind: "insert", row });
			}
		}
		return { input, rows };
	};
	const left = generate("l");
	const right = generate("r");
	for (const [mode, residual] of [
		"join",
		"leftJoin",
		"rightJoin",
		"fullJoin",
	].flatMap((mode) => [
		[mode, false],
		[mode, true],
	])) {
		const matches = (a, b) => Number(a.id.slice(1)) < Number(b.id.slice(1));
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		const l = tables.fromChangelogStream(env.fromCollection(left.input));
		const r = tables.fromChangelogStream(env.fromCollection(right.input));
		const sink = l[mode](r, {
			leftKey: (row) => row.key,
			rightKey: (row) => row.key,
			...(residual && { matches }),
			select: (a, b) => ({ l: a?.id ?? null, r: b?.id ?? null }),
		})
			.toChangelogStream()
			.sinkTo(collectSink());
		const actual = materialize(
			sink.valueFrom(await env.execute(mode)).map(({ value }) => value),
		);
		const expected = [];
		const matchedRight = new Set();
		for (const a of left.rows) {
			let matched = false;
			for (const [index, b] of right.rows.entries()) {
				if (a.key !== null && a.key === b.key && (!residual || matches(a, b))) {
					expected.push({ kind: "insert", row: { l: a.id, r: b.id } });
					matched = true;
					matchedRight.add(index);
				}
			}
			if (!matched && (mode === "leftJoin" || mode === "fullJoin"))
				expected.push({ kind: "insert", row: { l: a.id, r: null } });
		}
		if (mode === "rightJoin" || mode === "fullJoin") {
			for (const [index, b] of right.rows.entries()) {
				if (!matchedRight.has(index))
					expected.push({ kind: "insert", row: { l: null, r: b.id } });
			}
		}
		assert.deepEqual(actual, materialize(expected), mode);
	}
});

test("SQL joins apply residual conditions before producing outer rows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ id: 1, v: 3 }, { id: 1, v: 8 }, { id: 2, v: 1 }),
		{ columns: ["id", "v"] },
	);
	tables.createTemporaryView(
		"B",
		env.fromElements({ id: 1, v: 5 }, { id: 1, v: null }, { id: 2, v: 0 }),
		{ columns: ["id", "v"] },
	);
	const query =
		tables.sqlQuery(`SELECT a.id AS aid, a.v AS av, b.id AS bid, b.v AS bv
		FROM A a FULL JOIN B b ON (a.id = b.id) AND (a.v < b.v OR b.v IS NULL)`);
	const sink = query.toChangelogStream().sinkTo(collectSink());
	const actual = materialize(
		sink.valueFrom(await env.execute("residual")).map(({ value }) => value),
	);
	const expected = [
		{ aid: 1, av: 3, bid: 1, bv: 5 },
		{ aid: 1, av: 3, bid: 1, bv: null },
		{ aid: 1, av: 8, bid: 1, bv: null },
		{ aid: 2, av: 1, bid: null, bv: null },
		{ aid: null, av: null, bid: 2, bv: 0 },
	].map((row) => ({ kind: "insert", row }));
	assert.deepEqual(actual, materialize(expected));
	for (const condition of [
		"a.id = b.id OR a.v = b.v",
		"NOT (a.id = b.id)",
		"a.id = b.id OR (a.id = b.id AND a.v > 0)",
		"a.id = b.id AND a.missing > 0",
	])
		assert.throws(
			() => tables.sqlQuery(`SELECT a.id FROM A a JOIN B b ON ${condition}`),
			TableQueryError,
		);
});

test("conditional outer joins restore per-row matches after rescaling", async () => {
	const directory = await mkdtemp(join(tmpdir(), "conditional-join-"));
	try {
		const path = join(directory, "join.savepoint");
		const left = [
			{ kind: "insert", row: { id: 1, v: 1 } },
			{ kind: "insert", row: { id: 1, v: 3 } },
		];
		const right = [{ kind: "insert", row: { id: 1, v: 2 } }];
		const build = (l, r, parallelism, mode = "fullJoin") => {
			const env = new StreamExecutionEnvironment()
				.enableCheckpointing(1000)
				.setStateBackend(new FileSpillStateBackend({ directory }));
			const tables = TableEnvironment.create(env);
			const a = tables.fromChangelogStream(env.fromCollection(l).uid("a"));
			const b = tables.fromChangelogStream(env.fromCollection(r).uid("b"));
			const sink = a[mode](b, {
				leftKey: (row) => row.id,
				rightKey: (row) => row.id,
				matches: (x, y) => x.v < y.v,
				select: (x, y) => ({ l: x?.v ?? null, r: y?.v ?? null }),
				parallelism,
				uid: "conditional",
			})
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		};
		const initial = build(left, right, 2);
		const first = initial.sink.valueFrom(await initial.env.execute("initial"));
		await initial.env.createSavepoint(path, "initial");
		const later = [
			...right,
			{ kind: "delete", row: { id: 1, v: 2 } },
			{ kind: "insert", row: { id: 1, v: 4 } },
		];
		const restored = build(left, later, 3);
		restored.env.restoreFromSavepoint(path);
		const second = restored.sink.valueFrom(
			await restored.env.execute("restored"),
		);
		assert.deepEqual(
			materialize([...first, ...second].map(({ value }) => value)),
			materialize([
				{ kind: "insert", row: { l: 1, r: 4 } },
				{ kind: "insert", row: { l: 3, r: 4 } },
			]),
		);
		const changed = build(left, later, 2, "leftJoin");
		changed.env.restoreFromSavepoint(path);
		await assert.rejects(
			changed.env.execute("changed"),
			/different definition/u,
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("chained SQL joins resolve earlier aliases and preserve outer rows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, rows, columns] of [
		["A", [{ id: 1 }, { id: 2 }], ["id"]],
		["B", [{ id: 1, v: 4 }], ["id", "v"]],
		[
			"C",
			[
				{ id: 1, v: 5 },
				{ id: 2, v: 0 },
			],
			["id", "v"],
		],
		[
			"D",
			[
				{ id: 1, tag: "one" },
				{ id: 3, tag: "three" },
			],
			["id", "tag"],
		],
	])
		tables.createTemporaryView(name, env.fromCollection(rows), { columns });
	const from = `FROM A a LEFT JOIN B b ON a.id = b.id
		RIGHT JOIN C c ON a.id = c.id AND (b.v < c.v OR b.v IS NULL)
		FULL JOIN D d ON c.id = d.id`;
	const selected = tables.sqlQuery(
		`SELECT a.id AS aid, b.v AS bv, c.id AS cid, d.id AS did ${from}`,
	);
	const star = tables.sqlQuery(`SELECT * ${from} WHERE tag = 'one'`);
	const a = selected.toChangelogStream().sinkTo(collectSink());
	const b = star.toChangelogStream().sinkTo(collectSink());
	const result = await env.execute("chained");
	assert.deepEqual(
		materialize(a.valueFrom(result).map(({ value }) => value)),
		materialize([
			{ kind: "insert", row: { aid: 1, bv: 4, cid: 1, did: 1 } },
			{ kind: "insert", row: { aid: 2, bv: null, cid: 2, did: null } },
			{ kind: "insert", row: { aid: null, bv: null, cid: null, did: 3 } },
		]),
	);
	const starRows = materialize(b.valueFrom(result).map(({ value }) => value));
	assert.equal(starRows.length, 1);
	assert.deepEqual(JSON.parse(starRows[0][0]), {
		"a.id": 1,
		"b.id": 1,
		"b.v": 4,
		"c.id": 1,
		"c.v": 5,
		"d.id": 1,
		"d.tag": "one",
	});
	for (const query of [
		"SELECT a.id FROM A a JOIN B b ON a.id = b.id JOIN C a ON b.id = a.id",
		"SELECT a.id FROM A a JOIN B b ON a.id = b.id JOIN C c ON d.id = c.id",
		"SELECT id FROM A a JOIN B b ON a.id = b.id JOIN C c ON b.id = c.id",
		"SELECT a.id FROM A a JOIN B b ON a.id = b.id JOIN C c ON b.v > c.v",
	])
		assert.throws(() => tables.sqlQuery(query), TableQueryError);
});

test("chained SQL joins restore each operator across rescaling", async () => {
	const directory = await mkdtemp(join(tmpdir(), "chained-join-"));
	try {
		const path = join(directory, "chain.savepoint");
		const build = (last, parallelism) => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			for (const [name, rows] of [
				["A", [{ id: 1 }]],
				["B", [{ id: 1 }]],
				["C", last],
			])
				tables.createTemporaryView(name, env.fromCollection(rows).uid(name), {
					columns: ["id"],
				});
			const sink = tables
				.sqlQuery(
					`SELECT a.id AS id FROM A a JOIN B b ON a.id = b.id
				JOIN C c ON b.id = c.id`,
					{ join: { uid: "chain", parallelism } },
				)
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		};
		const initial = build([], 2);
		await initial.env.execute("initial");
		await initial.env.createSavepoint(path, "initial");
		const restored = build([{ id: 1 }], 3);
		restored.env.restoreFromSavepoint(path);
		assert.deepEqual(
			restored.sink
				.valueFrom(await restored.env.execute("restored"))
				.map(({ value }) => value),
			[{ kind: "insert", row: { id: 1 } }],
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("chained SQL join modes match a reference for nullable keys", async () => {
	let seed = 237;
	const random = (limit) => {
		seed = (seed * 48271) % 2147483647;
		return seed % limit;
	};
	const rows = (prefix) =>
		Array.from({ length: 5 }, (_, index) => ({
			id: `${prefix}${index}`,
			k: random(5) === 0 ? null : random(3),
			v: random(5),
		}));
	const referenceJoin = (left, right, kind, matches) => {
		const result = [];
		const used = new Set();
		for (const l of left) {
			let found = false;
			for (const [index, r] of right.entries()) {
				if (!matches(l, r)) continue;
				result.push([l, r]);
				used.add(index);
				found = true;
			}
			if (!found && (kind === "LEFT" || kind === "FULL"))
				result.push([l, null]);
		}
		if (kind === "RIGHT" || kind === "FULL") {
			for (const [index, r] of right.entries())
				if (!used.has(index)) result.push([null, r]);
		}
		return result;
	};
	const a = rows("a"),
		b = rows("b"),
		c = rows("c");
	for (const first of ["INNER", "LEFT", "RIGHT", "FULL"]) {
		for (const second of ["INNER", "LEFT", "RIGHT", "FULL"]) {
			const env = new StreamExecutionEnvironment();
			const tables = TableEnvironment.create(env);
			for (const [name, data] of [
				["A", a],
				["B", b],
				["C", c],
			])
				tables.createTemporaryView(name, env.fromCollection(data), {
					columns: ["id", "k", "v"],
				});
			const sink = tables
				.sqlQuery(`SELECT a.id AS aid, b.id AS bid, c.id AS cid
				FROM A a ${first} JOIN B b ON a.k = b.k AND a.v < b.v
				${second} JOIN C c ON b.k = c.k AND (a.v IS NULL OR a.v < c.v)`)
				.toChangelogStream()
				.sinkTo(collectSink());
			const actual = materialize(
				sink
					.valueFrom(await env.execute("reference"))
					.map(({ value }) => value),
			);
			const ab = referenceJoin(
				a,
				b,
				first,
				(l, r) => l.k !== null && l.k === r.k && l.v < r.v,
			);
			const abc = referenceJoin(
				ab,
				c,
				second,
				([l, r], next) =>
					r !== null &&
					r.k !== null &&
					r.k === next.k &&
					(l === null || l.v < next.v),
			);
			const expected = abc.map(([pair, next]) => ({
				kind: "insert",
				row: {
					aid: pair?.[0]?.id ?? null,
					bid: pair?.[1]?.id ?? null,
					cid: next?.id ?? null,
				},
			}));
			assert.deepEqual(actual, materialize(expected), `${first} ${second}`);
		}
	}
});

test("chained joins group on columns from earlier views", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, rows, columns] of [
		["A", [{ id: 1 }, { id: 2 }], ["id"]],
		[
			"B",
			[
				{ id: 1, code: "x" },
				{ id: 2, code: "y" },
			],
			["id", "code"],
		],
		[
			"C",
			[
				{ id: 1, code: "x" },
				{ id: 1, code: "y" },
				{ id: 2, code: "y" },
			],
			["id", "code"],
		],
	])
		tables.createTemporaryView(name, env.fromCollection(rows), { columns });
	const sink = tables
		.sqlQuery(`SELECT a.id AS id, COUNT(*) AS n FROM A a
		JOIN B b ON a.id = b.id JOIN C c ON c.id = a.id AND b.code = c.code
		GROUP BY a.id HAVING COUNT(*) > 0`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const changes = sink
		.valueFrom(await env.execute("grouped chain"))
		.map(({ value }) => value);
	const current = new Map();
	for (const { kind, row } of changes) {
		if (kind === "insert" || kind === "update-after")
			current.set(row.id, row.n);
		else if (kind === "delete") current.delete(row.id);
	}
	assert.deepEqual(
		[...current].sort(([a], [b]) => a - b),
		[
			[1, 1],
			[2, 1],
		],
	);
});
