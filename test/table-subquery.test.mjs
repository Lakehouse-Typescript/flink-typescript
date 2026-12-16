import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	setImmediate as nextTurn,
	setTimeout as sleep,
} from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
	WatermarkStrategy,
} from "../dist/index.js";

function materialize(changes) {
	const counts = new Map();
	for (const { kind, row } of changes) {
		const token = JSON.stringify(row);
		const count = counts.get(token) ?? 0;
		if (kind === "insert" || kind === "update-after")
			counts.set(token, count + 1);
		else {
			assert.ok(kind === "delete" || kind === "update-before");
			assert.ok(count > 0, `Missing row ${token}`);
			if (count === 1) counts.delete(token);
			else counts.set(token, count - 1);
		}
	}
	return [...counts].flatMap(([row, count]) => Array(count).fill(row)).sort();
}

function sorted(rows) {
	return rows.map((row) => JSON.stringify(row)).sort();
}

test("SQL subqueries maintain membership, nulls, and correlated predicates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"L",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { id: 1, name: "a" } },
				{ kind: "insert", row: { id: 1, name: "a" } },
				{ kind: "insert", row: { id: 2, name: "b" } },
				{ kind: "insert", row: { id: null, name: "n" } },
				{ kind: "insert", row: { id: 3, name: "old" } },
				{ kind: "update-before", row: { id: 3, name: "old" } },
				{ kind: "update-after", row: { id: 3, name: "c" } },
			),
		),
		{ columns: ["id", "name"] },
	);
	tables.createTemporaryView(
		"R",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { id: 1, score: 3 } },
				{ kind: "insert", row: { id: 1, score: 3 } },
				{ kind: "delete", row: { id: 1, score: 3 } },
				{ kind: "insert", row: { id: 2, score: 1 } },
				{ kind: "update-before", row: { id: 2, score: 1 } },
				{ kind: "update-after", row: { id: 2, score: 4 } },
				{ kind: "insert", row: { id: null, score: 5 } },
			),
		),
		{ columns: ["id", "score"] },
	);
	const cases = [
		[
			"EXISTS (SELECT 1 FROM R r WHERE r.id = l.id AND r.score > 2)",
			["a", "a", "b"],
		],
		["NOT EXISTS (SELECT r.id FROM R r WHERE l.id = r.id)", ["n", "c"]],
		["l.id IN (SELECT r.id FROM R r)", ["a", "a", "b"]],
		["l.id NOT IN (SELECT id FROM R)", []],
		["l.id IN (SELECT r.id FROM R r WHERE r.score > 3)", ["b"]],
		["l.id NOT IN (SELECT r.id FROM R r WHERE r.id = l.id)", ["n", "c"]],
		[
			"EXISTS (SELECT * FROM R r WHERE r.id = l.id) OR l.id IS NULL",
			["a", "a", "b", "n"],
		],
		[
			"NOT (l.id IN (SELECT r.id FROM R r WHERE r.score < 0))",
			["a", "a", "b", "n", "c"],
		],
		[
			"EXISTS (SELECT 1 FROM R r WHERE r.id = l.id) AND l.id IN (1, 3, NULL)",
			["a", "a"],
		],
		["l.id NOT IN (1, 2, NULL)", []],
		["l.id IN (3, 2)", ["b", "c"]],
		[
			"EXISTS (SELECT 1 FROM R r WHERE r.id = l.id OR r.score = 4)",
			["a", "a", "b", "n", "c"],
		],
		["l.id IN (SELECT COALESCE(r.id, 3) FROM R r)", ["a", "a", "b", "c"]],
	];
	const sinks = cases.map(([condition]) =>
		tables
			.sqlQuery(
				`SELECT l.name FROM L l WHERE ${condition}`,
				condition.includes("SELECT")
					? {
							subquery: {
								uid: `sub-${cases.findIndex(([c]) => c === condition)}`,
							},
						}
					: {},
			)
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("subqueries");
	for (const [index, [, names]] of cases.entries()) {
		const changes = sinks[index].valueFrom(result).map(({ value }) => value);
		assert.deepEqual(
			materialize(changes),
			sorted(names.map((name) => ({ name }))),
			cases[index][0],
		);
	}
});

test("empty subqueries and global membership preserve SQL three-valued logic", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("L", env.fromElements({ id: null }, { id: 1 }), {
		columns: ["id"],
	});
	tables.createTemporaryView("R", env.fromCollection([]), { columns: ["id"] });
	const queries = [
		["EXISTS (SELECT 1 FROM R)", []],
		["NOT EXISTS (SELECT 1 FROM R)", [{ id: null }, { id: 1 }]],
		["id IN (SELECT id FROM R)", []],
		["id NOT IN (SELECT id FROM R)", [{ id: null }, { id: 1 }]],
	];
	const sinks = queries.map(([condition]) =>
		tables
			.sqlQuery(`SELECT * FROM L WHERE ${condition}`, {
				subquery: { parallelism: 3 },
			})
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("empty subqueries");
	for (const [index, [, expected]] of queries.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(expected),
		);
});

test("global subqueries restore and rescale broadcast state", async () => {
	const directory = await mkdtemp(join(tmpdir(), "global-subquery-"));
	try {
		const path = join(directory, "state");
		function build(
			right,
			parallelism,
			condition = "id NOT IN (SELECT id FROM R)",
		) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"L",
				env
					.fromElements({ id: 1 }, { id: 2 }, { id: 3 }, { id: null })
					.uid("left"),
				{ columns: ["id"] },
			);
			tables.createTemporaryView(
				"R",
				tables.fromChangelogStream(env.fromCollection(right).uid("right")),
				{ columns: ["id"] },
			);
			const sink = tables
				.sqlQuery(`SELECT * FROM L WHERE ${condition}`, {
					subquery: { uid: "global", parallelism },
				})
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const firstChanges = [
			{ kind: "insert", row: { id: 1 } },
			{ kind: "insert", row: { id: null } },
		];
		const first = build(firstChanges, 1);
		const initial = first.sink
			.valueFrom(await first.env.execute())
			.map(({ value }) => value);
		await first.env.createSavepoint(path);
		const nextChanges = [
			...firstChanges,
			{ kind: "insert", row: { id: 2 } },
			{ kind: "delete", row: { id: null } },
		];
		const restored = build(nextChanges, 4);
		restored.env.restoreFromSavepoint(path);
		const later = restored.sink
			.valueFrom(await restored.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(materialize([...initial, ...later]), sorted([{ id: 3 }]));
		const smallerPath = join(directory, "smaller");
		await restored.env.createSavepoint(smallerPath);
		const smaller = build(
			[...nextChanges, { kind: "delete", row: { id: 2 } }],
			1,
		);
		smaller.env.restoreFromSavepoint(smallerPath);
		const final = smaller.sink
			.valueFrom(await smaller.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(
			materialize([...initial, ...later, ...final]),
			sorted([{ id: 2 }, { id: 3 }]),
		);
		const changed = build(
			nextChanges,
			2,
			"id IN (SELECT id FROM R WHERE id > 0)",
		);
		changed.env.restoreFromSavepoint(path);
		await assert.rejects(changed.env.execute(), /Subquery definition changed/u);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("global non-equality correlations run across subtasks", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"L",
		env.fromElements({ id: 1 }, { id: 2 }, { id: 3 }),
		{
			columns: ["id"],
		},
	);
	tables.createTemporaryView(
		"R",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { score: 2 } },
				{ kind: "insert", row: { score: 3 } },
				{ kind: "delete", row: { score: 3 } },
			),
		),
		{ columns: ["score"] },
	);
	const sink = tables
		.sqlQuery(
			"SELECT l.id FROM L l WHERE EXISTS (SELECT 1 FROM R r WHERE r.score > l.id)",
			{ subquery: { parallelism: 3 } },
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted([{ id: 1 }]),
	);
});

test("window subqueries emit final rows and retain their window identity", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements(
			{ t: 1, id: 1, name: "a" },
			{ t: 2, id: 2, name: "b" },
			{ t: 11, id: 1, name: "later" },
			{ t: 12, id: null, name: "null" },
		),
		{ columns: ["t", "id", "name"] },
	);
	tables.createTemporaryView(
		"B",
		env.fromElements({ t: 3, id: 1 }, { t: 4, id: 1 }, { t: 13, id: null }),
		{ columns: ["t", "id"] },
	);
	for (const name of ["A", "B"]) {
		const columns = name === "A" ? ["id", "name", "s", "e"] : ["id", "s", "e"];
		const projection = name === "A" ? "id, name" : "id";
		tables.createTemporaryView(
			`W${name}`,
			tables.sqlQuery(
				`SELECT ${projection}, window_start AS s, window_end AS e
			 FROM TUMBLE(TABLE ${name}, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`,
			),
			{ columns },
		);
	}
	const query = (not) =>
		tables.sqlQuery(
			`SELECT l.name, l.s, l.e FROM WA l WHERE ${not}EXISTS
		 (SELECT 1 FROM WB r WHERE r.s = l.s AND r.e = l.e AND r.id = l.id)`,
			{ subquery: { parallelism: 2, uid: `window-${not}` } },
		);
	const yes = query("").toDataStream().sinkTo(collectSink());
	const no = query("NOT ").toDataStream().sinkTo(collectSink());
	const result = await env.execute("window subqueries");
	assert.deepEqual(
		sorted(yes.valueFrom(result).map(({ value }) => value)),
		sorted([{ name: "a", s: 0, e: 10 }]),
	);
	assert.deepEqual(
		sorted(no.valueFrom(result).map(({ value }) => value)),
		sorted([
			{ name: "b", s: 0, e: 10 },
			{ name: "later", s: 10, e: 20 },
			{ name: "null", s: 10, e: 20 },
		]),
	);
});

test("subquery predicates work directly with window TVFs", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ t: 1, id: 1 }, { t: 2, id: 2 }),
		{ columns: ["t", "id"] },
	);
	tables.createTemporaryView("B", env.fromElements({ id: 1 }), {
		columns: ["id"],
	});
	const sink = tables
		.sqlQuery(`SELECT id, window_start AS s
		FROM TUMBLE(TABLE A, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		WHERE EXISTS (SELECT 1 FROM B b WHERE b.id = A.id)`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("window TVF subquery");
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted([{ id: 1, s: 0 }]),
	);
});

test("subquery planning reports invalid syntax, columns, and options", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const name of ["L", "R"])
		tables.createTemporaryView(name, env.fromElements({ id: 1 }), {
			columns: ["id"],
		});
	for (const sql of [
		"SELECT * FROM L WHERE EXISTS SELECT 1 FROM R",
		"SELECT * FROM L WHERE EXISTS (DELETE FROM R)",
		"SELECT * FROM L WHERE id IN (SELECT * FROM R)",
		"SELECT * FROM L WHERE id IN (SELECT id, id AS other FROM R)",
		"SELECT * FROM L WHERE id IN (SELECT id, COUNT(*) FROM R)",
		"SELECT * FROM L WHERE EXISTS (SELECT id, COUNT(*) FROM R)",
		"SELECT * FROM L WHERE EXISTS (SELECT 1 FROM R GROUP BY missing)",
		"SELECT * FROM L WHERE EXISTS (SELECT 1 FROM R r WHERE r.missing = L.id)",
		"SELECT * FROM L WHERE EXISTS (SELECT 1 FROM R r WHERE x.id = r.id)",
		"SELECT * FROM L WHERE EXISTS (SELECT 1 FROM R r WHERE EXISTS (SELECT 1 FROM L x WHERE x.missing = r.id))",
		"SELECT * FROM L WHERE EXISTS (SELECT 1 FROM R r JOIN L l ON r.id > l.id)",
		"SELECT * FROM L WHERE id NOT IN ()",
		"SELECT * FROM L WHERE EXISTS (SELECT 1 FROM R",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
	assert.throws(
		() => tables.sqlQuery("SELECT * FROM L", { subquery: {} }),
		TableQueryError,
	);
	assert.throws(
		() =>
			tables.sqlQuery("SELECT * FROM L WHERE EXISTS (SELECT 1 FROM R)", {
				subquery: { parallelism: 0 },
			}),
		RangeError,
	);
});

test("subquery state restores and rescales by correlation key", async () => {
	const directory = await mkdtemp(join(tmpdir(), "subquery-"));
	try {
		const path = join(directory, "state");
		function build(left, right, parallelism, condition = "r.id = l.id") {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView("L", env.fromCollection(left).uid("left"), {
				columns: ["id"],
			});
			tables.createTemporaryView("R", env.fromCollection(right).uid("right"), {
				columns: ["id"],
			});
			const sink = tables
				.sqlQuery(
					`SELECT l.id FROM L l WHERE EXISTS (SELECT 1 FROM R r WHERE ${condition})`,
					{ subquery: { uid: "mark", parallelism } },
				)
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const initial = build([{ id: 1 }, { id: 2 }], [{ id: 1 }], 2);
		const first = initial.sink
			.valueFrom(await initial.env.execute())
			.map(({ value }) => value);
		await initial.env.createSavepoint(path, "typescript-flink-job");
		const restored = build(
			[{ id: 1 }, { id: 2 }, { id: 3 }],
			[{ id: 1 }, { id: 2 }],
			3,
		);
		restored.env.restoreFromSavepoint(path);
		const later = restored.sink
			.valueFrom(await restored.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(
			materialize([...first, ...later]),
			sorted([{ id: 1 }, { id: 2 }]),
		);
		const changed = build(
			[{ id: 1 }, { id: 2 }, { id: 1 }],
			[{ id: 1 }],
			2,
			"r.id = l.id AND r.id > 0",
		);
		changed.env.restoreFromSavepoint(path);
		await assert.rejects(changed.env.execute(), /Subquery definition changed/u);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("correlated subqueries compose with joins, grouping, and alias shadowing", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"L",
		env.fromElements(
			{ id: 1, groupId: 10 },
			{ id: 2, groupId: 10 },
			{ id: 3, groupId: 20 },
		),
		{ columns: ["id", "groupId"] },
	);
	tables.createTemporaryView(
		"R",
		env.fromElements(
			{ id: 1, groupId: 10 },
			{ id: 2, groupId: 10 },
			{ id: null, groupId: 20 },
		),
		{ columns: ["id", "groupId"] },
	);
	tables.createTemporaryView(
		"S",
		env.fromElements(
			{ id: 1, enabled: true },
			{ id: 2, enabled: false },
			{ id: 3, enabled: true },
		),
		{ columns: ["id", "enabled"] },
	);
	const queries = [
		`SELECT l.id FROM L l INNER JOIN S s ON l.id = s.id
		 WHERE EXISTS (SELECT 1 FROM R r WHERE r.id = l.id AND r.groupId = l.groupId)
		 AND s.enabled = TRUE`,
		`SELECT l.id FROM L l WHERE l.id IN
		 (SELECT id FROM R r WHERE r.groupId = l.groupId)
		 AND NOT EXISTS (SELECT 1 FROM S s WHERE s.id = l.id AND s.enabled = FALSE)`,
		`SELECT l.id FROM L l WHERE EXISTS (SELECT 1 FROM R l WHERE l.id = 2)`,
		`SELECT groupId, COUNT(*) AS n FROM L l
		 WHERE EXISTS (SELECT 1 FROM R r WHERE r.groupId = l.groupId AND r.id = l.id)
		 GROUP BY groupId`,
	];
	const expected = [
		[{ id: 1 }],
		[{ id: 1 }],
		[{ id: 1 }, { id: 2 }, { id: 3 }],
		[{ groupId: 10, n: 2 }],
	];
	const sinks = queries.map((query) =>
		tables.sqlQuery(query).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute("composed subqueries");
	for (const [index, sink] of sinks.entries())
		assert.deepEqual(
			materialize(sink.valueFrom(result).map(({ value }) => value)),
			sorted(expected[index]),
			queries[index],
		);
});

test("window TVFs can appear on both sides of a correlated subquery", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ t: 1, id: 1 }, { t: 2, id: 2 }, { t: 11, id: 1 }),
		{ columns: ["t", "id"] },
	);
	tables.createTemporaryView(
		"B",
		env.fromElements({ t: 3, id: 1 }, { t: 12, id: 2 }),
		{ columns: ["t", "id"] },
	);
	const sink = tables
		.sqlQuery(
			`SELECT A.window_start AS s, COUNT(*) AS n
		 FROM TUMBLE(TABLE A, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		 WHERE EXISTS (
		   SELECT 1 FROM TUMBLE(TABLE B, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		   WHERE B.window_start = A.window_start AND B.window_end = A.window_end AND B.id = A.id
		 ) GROUP BY A.window_start`,
			{ aggregate: { uid: "window-count" } },
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("window TVFs");
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted([{ s: 0, n: 1 }]),
	);
});

test("window subqueries wait for both watermarks and discard late records", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	let release;
	const emitted = new Promise((resolve) => {
		release = resolve;
	});
	let advanceLeft;
	const leftAdvanced = new Promise((resolve) => {
		advanceLeft = resolve;
	});
	let advanceRight;
	const rightAllowed = new Promise((resolve) => {
		advanceRight = resolve;
	});
	const timeout = () =>
		sleep(5000, undefined, { ref: false }).then(() => {
			throw new Error("Window did not close");
		});
	const source = (side) =>
		env
			.fromAsyncIterable(
				(async function* () {
					yield { t: 1, id: 1, wm: 0 };
					if (side === "right") await rightAllowed;
					yield { t: 2, id: 2, wm: 9 };
					if (side === "left") advanceLeft();
					await Promise.race([emitted, timeout()]);
					yield { t: 3, id: 3, wm: 10 };
				})(),
			)
			.assignTimestampsAndWatermarks(
				(row) => row.t,
				WatermarkStrategy.forGenerator(() => ({
					onEvent(row, _timestamp, output) {
						output.emitWatermark(row.wm);
					},
					onPeriodicEmit() {},
				})),
			);
	for (const [view, side] of [
		["A", "left"],
		["B", "right"],
	]) {
		tables.createTemporaryView(view, source(side), {
			columns: ["t", "id", "wm"],
		});
		tables.createTemporaryView(
			`W${view}`,
			tables.sqlQuery(
				`SELECT id, window_start AS s, window_end AS e
			 FROM TUMBLE(TABLE ${view}, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`,
			),
			{ columns: ["id", "s", "e"] },
		);
	}
	const seen = [];
	tables
		.sqlQuery(`SELECT l.id FROM WA l WHERE EXISTS
		(SELECT 1 FROM WB r WHERE r.s = l.s AND r.e = l.e AND r.id = l.id)`)
		.toDataStream()
		.forEach((row) => {
			seen.push(row);
			release();
		});
	const running = env.execute("subquery watermarks");
	await Promise.race([leftAdvanced, timeout()]);
	await nextTurn();
	assert.deepEqual(seen, []);
	advanceRight();
	await running;
	assert.deepEqual(sorted(seen), sorted([{ id: 1 }, { id: 2 }]));
});

test("joined subqueries resolve columns and correlate across their inputs", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements(
			{ id: 1, customer: 100 },
			{ id: 2, customer: 200 },
			{ id: 3, customer: 300 },
			{ id: 4, customer: 100 },
		),
		{ columns: ["id", "customer"] },
	);
	tables.createTemporaryView(
		"Items",
		env.fromElements(
			{ orderId: 1, product: 100 },
			{ orderId: 2, product: 200 },
			{ orderId: 3, product: 300 },
			{ orderId: 4, product: 100 },
		),
		{ columns: ["orderId", "product"] },
	);
	tables.createTemporaryView(
		"Products",
		env.fromElements(
			{ product: 100, enabled: true },
			{ product: 200, enabled: false },
		),
		{ columns: ["product", "enabled"] },
	);
	tables.createTemporaryView(
		"Reviews",
		env.fromElements({ product: 100, score: 4 }, { product: 200, score: 2 }),
		{ columns: ["product", "score"] },
	);
	const cases = [
		[
			`EXISTS (SELECT 1 FROM Items i JOIN Products p ON i.product = p.product
		    WHERE i.orderId = o.id AND p.enabled = TRUE)`,
			[1, 4],
		],
		[
			`o.id IN (SELECT i.orderId FROM Items i
		    JOIN Products p ON i.product = p.product
		    JOIN Reviews r ON p.product = r.product AND r.score > 3)`,
			[1, 4],
		],
		[
			`EXISTS (SELECT 1 FROM Items i JOIN Products p ON i.product = p.product
		    WHERE i.orderId = o.id AND p.enabled = TRUE AND o.customer = 100)`,
			[1, 4],
		],
		[
			`EXISTS (SELECT 1 FROM Items i JOIN Products p ON i.product = p.product
		    WHERE p.product = o.customer AND i.orderId = o.id)`,
			[1, 2, 4],
		],
		[
			`o.id IN (SELECT orderId FROM Items i LEFT JOIN Products p ON i.product = p.product
		    WHERE p.enabled IS NULL)`,
			[3],
		],
		[
			`NOT EXISTS (SELECT 1 FROM Items i LEFT JOIN Products p ON i.product = p.product
		    WHERE i.orderId = o.id AND p.enabled = TRUE)`,
			[2, 3],
		],
	];
	const sinks = cases.map(([condition], index) =>
		tables
			.sqlQuery(`SELECT o.id FROM Orders o WHERE ${condition}`, {
				subquery: { uid: `joined-${index}` },
			})
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("joined subqueries");
	for (const [index, [, ids]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(ids.map((id) => ({ id }))),
			cases[index][0],
		);
});

test("joined subqueries reject ambiguous and unknown columns", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const name of ["L", "R", "S"])
		tables.createTemporaryView(name, env.fromElements({ id: 1, value: 2 }), {
			columns: ["id", "value"],
		});
	for (const projection of ["id", "r.missing", "unknown.id"])
		assert.throws(
			() =>
				tables.sqlQuery(`SELECT * FROM L l WHERE l.id IN
			(SELECT ${projection} FROM R r JOIN S s ON r.id = s.id)`),
			TableQueryError,
		);
});

test("joined subqueries track changes from each input", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements({ id: 1 }, { id: 2 }, { id: 3 }),
		{ columns: ["id"] },
	);
	tables.createTemporaryView(
		"Items",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { orderId: 1, product: 10 } },
				{ kind: "insert", row: { orderId: 1, product: 10 } },
				{ kind: "delete", row: { orderId: 1, product: 10 } },
				{ kind: "insert", row: { orderId: 2, product: 20 } },
				{ kind: "insert", row: { orderId: 3, product: 30 } },
			),
		),
		{ columns: ["orderId", "product"] },
	);
	tables.createTemporaryView(
		"Products",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { product: 10, active: true } },
				{ kind: "update-before", row: { product: 10, active: true } },
				{ kind: "update-after", row: { product: 10, active: false } },
				{ kind: "insert", row: { product: 20, active: true } },
				{ kind: "delete", row: { product: 20, active: true } },
				{ kind: "insert", row: { product: 30, active: true } },
			),
		),
		{ columns: ["product", "active"] },
	);
	const sink = tables
		.sqlQuery(
			`SELECT o.id FROM Orders o WHERE EXISTS (
		SELECT 1 FROM Items i JOIN Products p ON i.product = p.product
		WHERE i.orderId = o.id AND p.active = TRUE
	)`,
			{ subquery: { parallelism: 2 } },
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("updating joined subquery");
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted([{ id: 3 }]),
	);
});

test("aggregate subqueries preserve empty groups, duplicates, and SQL nulls", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("Empty", env.fromCollection([]), {
		columns: ["amount", "category"],
	});
	tables.createTemporaryView(
		"Orders",
		env.fromElements(
			{ id: 1, expected: 3, minimum: 2 },
			{ id: 2, expected: 1, minimum: 1 },
			{ id: 3, expected: 0, minimum: 1 },
			{ id: 4, expected: 0, minimum: 0 },
			{ id: 5, expected: 1, minimum: 1 },
			{ id: 6, expected: 5, minimum: 1 },
		),
		{ columns: ["id", "expected", "minimum"] },
	);
	tables.createTemporaryView(
		"Items",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { owner: 1, category: "a", amount: 3 } },
				{ kind: "insert", row: { owner: 1, category: "a", amount: 3 } },
				{ kind: "insert", row: { owner: 1, category: "b", amount: 5 } },
				{ kind: "insert", row: { owner: 2, category: "a", amount: null } },
				{ kind: "insert", row: { owner: 4, category: "z", amount: 2 } },
				{ kind: "update-before", row: { owner: 4, category: "z", amount: 2 } },
				{ kind: "update-after", row: { owner: 4, category: "z", amount: 1 } },
			),
		),
		{ columns: ["owner", "category", "amount"] },
	);
	const cases = [
		[
			"o.expected IN (SELECT COUNT(*) FROM Items i WHERE i.owner = o.id)",
			[1, 2, 3],
		],
		[
			"EXISTS (SELECT COUNT(*) FROM Items i WHERE i.owner = o.id)",
			[1, 2, 3, 4, 5, 6],
		],
		[
			"EXISTS (SELECT 1 FROM Items i WHERE i.owner = o.id HAVING COUNT(*) >= o.minimum)",
			[1, 2, 4],
		],
		[
			"NOT EXISTS (SELECT i.category FROM Items i WHERE i.owner = o.id GROUP BY i.category HAVING SUM(i.amount) > o.minimum)",
			[2, 3, 5, 6],
		],
		[
			"o.expected IN (SELECT COUNT(DISTINCT i.amount) FROM Items i WHERE i.owner = o.id)",
			[3],
		],
		[
			"o.expected IN (SELECT COUNT(*) FROM Items i WHERE i.owner = o.id GROUP BY i.category)",
			[2],
		],
		[
			"o.expected NOT IN (SELECT SUM(i.amount) FROM Items i WHERE i.owner = o.id)",
			[1, 4],
		],
		[
			"EXISTS (SELECT 1 FROM Items i WHERE i.owner = o.id GROUP BY i.category HAVING COUNT(*) > 1)",
			[1],
		],
		["o.expected IN (SELECT COUNT(*) FROM Items)", [6]],
		["o.expected IN (SELECT COUNT(*) FROM Empty)", [3, 4]],
		["o.expected NOT IN (SELECT SUM(amount) FROM Empty)", []],
		[
			"EXISTS (SELECT COUNT(*) FROM Empty HAVING COUNT(*) = 0)",
			[1, 2, 3, 4, 5, 6],
		],
		["EXISTS (SELECT 1 FROM Empty GROUP BY category)", []],
	];
	const sinks = cases.map(([condition], index) =>
		tables
			.sqlQuery(`SELECT o.id FROM Orders o WHERE ${condition}`, {
				subquery: { uid: `aggregate-${index}` },
			})
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("aggregate subqueries");
	for (const [index, [, ids]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(ids.map((id) => ({ id }))),
			cases[index][0],
		);
});

test("aggregate subqueries compose with joined inputs and grouped projections", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements(
			{ id: 1, total: 9 },
			{ id: 2, total: 4 },
			{ id: 3, total: 0 },
		),
		{ columns: ["id", "total"] },
	);
	tables.createTemporaryView(
		"Items",
		env.fromElements(
			{ orderId: 1, product: 10 },
			{ orderId: 1, product: 20 },
			{ orderId: 2, product: 20 },
			{ orderId: 3, product: 30 },
		),
		{ columns: ["orderId", "product"] },
	);
	tables.createTemporaryView(
		"Products",
		env.fromElements({ id: 10, price: 5 }, { id: 20, price: 4 }),
		{ columns: ["id", "price"] },
	);
	const cases = [
		[
			"EXISTS (SELECT 1 FROM Items i JOIN Products p ON i.product = p.id WHERE i.orderId = o.id HAVING SUM(p.price) = o.total)",
			[1, 2],
		],
		[
			"o.total IN (SELECT SUM(price) FROM Items i JOIN Products p ON i.product = p.id WHERE i.orderId = o.id GROUP BY i.orderId)",
			[1, 2],
		],
		[
			"EXISTS (SELECT COALESCE(i.orderId, 0) FROM Items i LEFT JOIN Products p ON i.product = p.id WHERE i.orderId = o.id GROUP BY i.orderId HAVING COUNT(p.id) = 0)",
			[3],
		],
	];
	const sinks = cases.map(([condition]) =>
		tables
			.sqlQuery(`SELECT o.id FROM Orders o WHERE ${condition}`)
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("joined aggregate subqueries");
	for (const [index, [, ids]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(ids.map((id) => ({ id }))),
			cases[index][0],
		);
});

test("aggregate subqueries restore duplicate counts across rescaling", async () => {
	const directory = await mkdtemp(join(tmpdir(), "aggregate-subquery-"));
	try {
		const path = join(directory, "state");
		function build(items, parallelism) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"Orders",
				env
					.fromCollection([
						{ id: 1, expected: 2 },
						{ id: 2, expected: 1 },
					])
					.uid("orders"),
				{ columns: ["id", "expected"] },
			);
			tables.createTemporaryView(
				"Items",
				env.fromCollection(items).uid("items"),
				{ columns: ["owner"] },
			);
			const sink = tables
				.sqlQuery(
					`SELECT o.id FROM Orders o WHERE o.expected IN
				(SELECT COUNT(*) FROM Items i WHERE i.owner = o.id)`,
					{ subquery: { uid: "count", parallelism } },
				)
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const initial = build([{ owner: 1 }, { owner: 1 }], 2);
		const first = initial.sink
			.valueFrom(await initial.env.execute())
			.map(({ value }) => value);
		await initial.env.createSavepoint(path);
		const restored = build([{ owner: 1 }, { owner: 1 }, { owner: 2 }], 3);
		restored.env.restoreFromSavepoint(path);
		const later = restored.sink
			.valueFrom(await restored.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(
			materialize([...first, ...later]),
			sorted([{ id: 1 }, { id: 2 }]),
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("window aggregate subqueries finalize empty and populated windows", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements(
			{ t: 1, expected: 2 },
			{ t: 11, expected: 0 },
			{ t: 21, expected: 1 },
		),
		{ columns: ["t", "expected"] },
	);
	tables.createTemporaryView(
		"B",
		env.fromElements({ t: 2 }, { t: 3 }, { t: 22 }),
		{ columns: ["t"] },
	);
	for (const name of ["A", "B"]) {
		const columns = name === "A" ? ["expected", "s", "e"] : ["s", "e"];
		const projection = name === "A" ? "expected," : "";
		tables.createTemporaryView(
			`W${name}`,
			tables.sqlQuery(
				`SELECT ${projection} window_start AS s, window_end AS e
			 FROM TUMBLE(TABLE ${name}, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`,
			),
			{ columns },
		);
	}
	const sink = tables
		.sqlQuery(
			`SELECT a.s, a.expected FROM WA a
		WHERE a.expected IN (SELECT COUNT(*) FROM WB b WHERE b.s = a.s AND b.e = a.e)`,
			{ subquery: { parallelism: 2 } },
		)
		.toDataStream()
		.sinkTo(collectSink());
	const result = await env.execute("window aggregate subqueries");
	assert.deepEqual(
		sorted(sink.valueFrom(result).map(({ value }) => value)),
		sorted([
			{ s: 0, expected: 2 },
			{ s: 10, expected: 0 },
			{ s: 20, expected: 1 },
		]),
	);
});

test("correlated aggregate subqueries match a reference across retractions", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const orders = Array.from({ length: 5 }, (_, id) => ({
		id,
		minimum: 2,
		threshold: id % 3,
	}));
	tables.createTemporaryView("Orders", env.fromCollection(orders), {
		columns: ["id", "minimum", "threshold"],
	});
	const live = [];
	const changes = [];
	let seed = 71;
	const random = (limit) => {
		seed = (seed * 48271) % 2147483647;
		return seed % limit;
	};
	for (let index = 0; index < 120; index++) {
		if (live.length && random(4) === 0) {
			const [row] = live.splice(random(live.length), 1);
			changes.push({ kind: "delete", row });
		} else {
			const row = {
				owner: random(5),
				category: random(3),
				amount: random(5) === 0 ? null : random(6),
			};
			live.push(row);
			changes.push({ kind: "insert", row });
		}
	}
	tables.createTemporaryView(
		"Items",
		tables.fromChangelogStream(env.fromCollection(changes)),
		{ columns: ["owner", "category", "amount"] },
	);
	const sink = tables
		.sqlQuery(
			`SELECT o.id FROM Orders o WHERE EXISTS (
		SELECT 1 FROM Items i WHERE i.owner = o.id GROUP BY i.category
		HAVING COUNT(DISTINCT i.amount) >= o.minimum AND MAX(i.amount) > o.threshold
	)`,
			{ subquery: { parallelism: 2 } },
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("aggregate reference");
	const expected = orders
		.filter((order) => {
			const groups = new Map();
			for (const row of live) {
				if (row.owner !== order.id || row.amount === null) continue;
				const values = groups.get(row.category) ?? new Set();
				values.add(row.amount);
				groups.set(row.category, values);
			}
			return [...groups.values()].some(
				(values) =>
					values.size >= order.minimum && Math.max(...values) > order.threshold,
			);
		})
		.map(({ id }) => ({ id }));
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted(expected),
	);
});

test("nested predicates resolve nearest and ancestor scopes", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements(
			{ id: 1, customer: "a" },
			{ id: 2, customer: "b" },
			{ id: 3, customer: "a" },
		),
		{ columns: ["id", "customer"] },
	);
	tables.createTemporaryView(
		"Items",
		env.fromElements(
			{ orderId: 1, product: 10 },
			{ orderId: 2, product: 20 },
			{ orderId: 3, product: 20 },
		),
		{ columns: ["orderId", "product"] },
	);
	tables.createTemporaryView(
		"Products",
		env.fromElements(
			{ id: 10, active: true },
			{ id: 20, active: true },
			{ id: null, active: true },
		),
		{ columns: ["id", "active"] },
	);
	tables.createTemporaryView(
		"Blocks",
		env.fromElements(
			{ customer: "a", product: 20 },
			{ customer: "b", product: 10 },
		),
		{ columns: ["customer", "product"] },
	);
	const cases = [
		[
			`EXISTS (SELECT 1 FROM Items i WHERE i.orderId = o.id AND EXISTS (
		    SELECT 1 FROM Products p WHERE p.id = i.product AND p.active = TRUE AND NOT EXISTS (
		      SELECT 1 FROM Blocks b WHERE b.customer = o.customer AND b.product = p.id)))`,
			[1, 2],
		],
		[
			`EXISTS (SELECT 1 FROM Items i WHERE i.orderId = o.id AND i.product IN (
		    SELECT p.id FROM Products p WHERE NOT EXISTS (
		      SELECT 1 FROM Blocks b WHERE b.customer = o.customer AND b.product = p.id)))`,
			[1, 2],
		],
		[
			`NOT EXISTS (SELECT 1 FROM Items i WHERE i.orderId = o.id AND NOT EXISTS (
		    SELECT 1 FROM Blocks b WHERE b.customer = o.customer AND b.product = i.product))`,
			[3],
		],
		[
			`EXISTS (SELECT 1 FROM Items i WHERE i.orderId = o.id AND
		    (EXISTS (SELECT 1 FROM Products p WHERE p.id = i.product)
		    OR EXISTS (SELECT 1 FROM Blocks b WHERE b.customer = o.customer)))`,
			[1, 2, 3],
		],
		[
			`EXISTS (SELECT 1 FROM Items i WHERE i.orderId = o.id AND EXISTS (
		    SELECT 1 FROM Products o WHERE o.id = i.product AND o.active = TRUE))`,
			[1, 2, 3],
		],
	];
	const sinks = cases.map(([condition], index) =>
		tables
			.sqlQuery(`SELECT o.id FROM Orders o WHERE ${condition}`, {
				subquery: { uid: `nested-${index}`, parallelism: 3 },
			})
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("nested scopes");
	for (const [index, [, ids]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(ids.map((id) => ({ id }))),
			cases[index][0],
		);
});

test("nested subqueries track changes from every source", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements({ id: 1 }, { id: 2 }, { id: 3 }),
		{ columns: ["id"] },
	);
	tables.createTemporaryView(
		"Items",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { orderId: 1, product: 10 } },
				{ kind: "insert", row: { orderId: 2, product: 20 } },
				{ kind: "insert", row: { orderId: 3, product: 30 } },
				{ kind: "delete", row: { orderId: 3, product: 30 } },
			),
		),
		{ columns: ["orderId", "product"] },
	);
	tables.createTemporaryView(
		"Products",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { id: 10 } },
				{ kind: "insert", row: { id: 20 } },
				{ kind: "insert", row: { id: 30 } },
				{ kind: "delete", row: { id: 20 } },
			),
		),
		{ columns: ["id"] },
	);
	tables.createTemporaryView(
		"Blocks",
		tables.fromChangelogStream(
			env.fromElements(
				{ kind: "insert", row: { product: 10 } },
				{ kind: "delete", row: { product: 10 } },
			),
		),
		{ columns: ["product"] },
	);
	const sink = tables
		.sqlQuery(`SELECT o.id FROM Orders o WHERE EXISTS (
		SELECT 1 FROM Items i WHERE i.orderId = o.id AND EXISTS (
		  SELECT 1 FROM Products p WHERE p.id = i.product AND NOT EXISTS (
		    SELECT 1 FROM Blocks b WHERE b.product = p.id
		  )
		)
	)`)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("nested changes");
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted([{ id: 1 }]),
	);
});

test("nested subqueries restore changes from inner scopes", async () => {
	const directory = await mkdtemp(join(tmpdir(), "nested-subquery-"));
	try {
		const path = join(directory, "state");
		function build(blocks, parallelism) {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const tables = TableEnvironment.create(env);
			tables.createTemporaryView(
				"Orders",
				env.fromElements({ id: 1 }, { id: 2 }).uid("orders"),
				{ columns: ["id"] },
			);
			tables.createTemporaryView(
				"Items",
				env
					.fromElements(
						{ orderId: 1, product: 10 },
						{ orderId: 2, product: 20 },
					)
					.uid("items"),
				{ columns: ["orderId", "product"] },
			);
			tables.createTemporaryView(
				"Blocks",
				env.fromCollection(blocks).uid("blocks"),
				{ columns: ["product"] },
			);
			const sink = tables
				.sqlQuery(
					`SELECT o.id FROM Orders o WHERE EXISTS (
				SELECT 1 FROM Items i WHERE i.orderId = o.id AND NOT EXISTS (
				  SELECT 1 FROM Blocks b WHERE b.product = i.product
				)
			)`,
					{ subquery: { uid: "nested", parallelism } },
				)
				.toChangelogStream()
				.sinkTo(collectSink());
			return { env, sink };
		}
		const first = build([{ product: 10 }], 2);
		const initial = first.sink
			.valueFrom(await first.env.execute())
			.map(({ value }) => value);
		await first.env.createSavepoint(path);
		const restored = build([{ product: 10 }, { product: 20 }], 3);
		restored.env.restoreFromSavepoint(path);
		const later = restored.sink
			.valueFrom(await restored.env.execute())
			.map(({ value }) => value);
		assert.deepEqual(materialize([...initial, ...later]), []);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("nested subqueries validate scope and parallelism", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const name of ["A", "B", "C"])
		tables.createTemporaryView(name, env.fromElements({ id: 1 }), {
			columns: ["id"],
		});
	const sql = `SELECT * FROM A a WHERE EXISTS (SELECT 1 FROM B b WHERE EXISTS
		(SELECT 1 FROM C c WHERE c.id = b.id AND c.id = a.id))`;
	assert.throws(
		() => tables.sqlQuery(sql, { subquery: { parallelism: 0 } }),
		RangeError,
	);
	assert.doesNotThrow(() =>
		tables.sqlQuery(sql, { subquery: { parallelism: 2 } }),
	);
	assert.throws(
		() => tables.sqlQuery(sql.replace("a.id", "a.missing")),
		TableQueryError,
	);
	assert.throws(
		() => tables.sqlQuery(sql.replace("C c", "Missing c")),
		TableQueryError,
	);
	const nested = `${"EXISTS (SELECT 1 FROM B b WHERE ".repeat(101)}TRUE${")".repeat(101)}`;
	assert.throws(
		() => tables.sqlQuery(`SELECT * FROM A WHERE ${nested}`),
		TableQueryError,
	);
});

test("nested predicates work in HAVING and preserve group scope", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Orders",
		env.fromElements(
			{ id: 1, customer: "a" },
			{ id: 2, customer: "a" },
			{ id: 3, customer: "b" },
			{ id: 4, customer: "c" },
		),
		{ columns: ["id", "customer"] },
	);
	tables.createTemporaryView(
		"Items",
		env.fromElements(
			{ orderId: 1, category: "x" },
			{ orderId: 2, category: "x" },
			{ orderId: 3, category: "y" },
			{ orderId: 4, category: "z" },
		),
		{ columns: ["orderId", "category"] },
	);
	tables.createTemporaryView(
		"Allowed",
		env.fromElements(
			{ customer: "a", category: "x" },
			{ customer: "b", category: "z" },
		),
		{ columns: ["customer", "category"] },
	);
	const queries = [
		`SELECT o.customer, COUNT(*) AS n FROM Orders o GROUP BY o.customer
		 HAVING COUNT(*) >= 1 AND EXISTS (SELECT 1 FROM Allowed a WHERE a.customer = o.customer)`,
		`SELECT o.id FROM Orders o WHERE EXISTS (
		 SELECT i.category FROM Items i WHERE i.orderId = o.id GROUP BY i.category
		 HAVING EXISTS (SELECT 1 FROM Allowed a WHERE a.category = i.category AND a.customer = o.customer)
		 )`,
		`SELECT o.customer, COUNT(*) AS n FROM Orders o
		 WHERE EXISTS (SELECT 1 FROM Items i WHERE i.orderId = o.id)
		 GROUP BY o.customer HAVING NOT EXISTS (
		   SELECT 1 FROM Allowed a WHERE a.customer = o.customer AND EXISTS (
		     SELECT 1 FROM Items i WHERE i.category = a.category AND i.orderId = 4
		   )
		 )`,
	];
	const expected = [
		[
			{ customer: "a", n: 2 },
			{ customer: "b", n: 1 },
		],
		[{ id: 1 }, { id: 2 }],
		[
			{ customer: "a", n: 2 },
			{ customer: "c", n: 1 },
		],
	];
	const sinks = queries.map((query, index) =>
		tables
			.sqlQuery(query, { subquery: { uid: `having-${index}` } })
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("having scopes");
	for (const [index, sink] of sinks.entries())
		assert.deepEqual(
			materialize(sink.valueFrom(result).map(({ value }) => value)),
			sorted(expected[index]),
			queries[index],
		);
});

test("HAVING subqueries reject ungrouped correlations", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const name of ["A", "B"])
		tables.createTemporaryView(name, env.fromElements({ id: 1, value: 2 }), {
			columns: ["id", "value"],
		});
	assert.throws(
		() =>
			tables.sqlQuery(`SELECT a.id, COUNT(*) AS n FROM A a GROUP BY a.id
		HAVING EXISTS (SELECT 1 FROM B b WHERE b.value = a.value)`),
		/GROUP BY/u,
	);
	assert.throws(
		() =>
			tables.sqlQuery(`SELECT * FROM A a WHERE EXISTS (
		SELECT 1 FROM B b HAVING EXISTS (SELECT 1 FROM A x WHERE x.value = b.value)
	)`),
		/GROUP BY/u,
	);
});

test("window HAVING subqueries retain final window output", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"Events",
		env.fromElements({ t: 1 }, { t: 2 }, { t: 11 }, { t: 21 }),
		{ columns: ["t"] },
	);
	tables.createTemporaryView("Allowed", env.fromElements({ t: 3 }, { t: 23 }), {
		columns: ["t"],
	});
	tables.createTemporaryView(
		"Windows",
		tables.sqlQuery(
			`SELECT window_start AS s, window_end AS e
		 FROM TUMBLE(TABLE Allowed, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)`,
		),
		{ columns: ["s", "e"] },
	);
	const sink = tables
		.sqlQuery(
			`SELECT window_start AS s, COUNT(*) AS n
		FROM TUMBLE(TABLE Events, DESCRIPTOR(t), INTERVAL '10' MILLISECONDS)
		GROUP BY window_start, window_end
		HAVING COUNT(*) >= 1 AND EXISTS (
		  SELECT 1 FROM Windows w WHERE w.s = Events.window_start AND w.e = Events.window_end
		)`,
			{ subquery: { parallelism: 2 }, aggregate: { uid: "window-count" } },
		)
		.toDataStream()
		.sinkTo(collectSink());
	const result = await env.execute("window having");
	assert.deepEqual(
		sorted(sink.valueFrom(result).map(({ value }) => value)),
		sorted([
			{ s: 0, n: 2 },
			{ s: 20, n: 1 },
		]),
	);
});

test("nested membership handles nulls and outer projections", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements({ id: 1 }, { id: 2 }, { id: null }),
		{ columns: ["id"] },
	);
	tables.createTemporaryView("B", env.fromElements({ id: 1 }, { id: 2 }), {
		columns: ["id"],
	});
	tables.createTemporaryView("C", env.fromElements({ id: 1 }, { id: null }), {
		columns: ["id"],
	});
	const cases = [
		[
			"a.id IN (SELECT a.id FROM B b WHERE b.id = a.id AND b.id IN (SELECT c.id FROM C c))",
			[1],
		],
		[
			"EXISTS (SELECT 1 FROM B b WHERE b.id = a.id AND b.id NOT IN (SELECT c.id FROM C c))",
			[],
		],
		[
			"EXISTS (SELECT 1 FROM B b WHERE b.id = a.id AND b.id NOT IN (SELECT c.id FROM C c WHERE c.id IS NOT NULL))",
			[2],
		],
	];
	const sinks = cases.map(([condition]) =>
		tables
			.sqlQuery(`SELECT a.id FROM A a WHERE ${condition}`)
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute("nested membership");
	for (const [index, [, ids]] of cases.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(ids.map((id) => ({ id }))),
			cases[index][0],
		);
});

test("parallel nested predicates match a reference across duplicate changes", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const orders = Array.from({ length: 24 }, (_, id) => ({
		id,
		customer: id % 4,
	}));
	const items = orders.flatMap(({ id }) => [
		{ orderId: id, product: id % 6 },
		{ orderId: id, product: id % 5 === 0 ? null : (id + 2) % 6 },
	]);
	const products = Array.from({ length: 6 }, (_, id) => ({
		id,
		enabled: id !== 4,
	}));
	const blocks = [
		{ customer: 0, product: 0 },
		{ customer: 1, product: 3 },
		{ customer: 2, product: 2 },
		{ customer: 3, product: 5 },
	];
	const changes = (rows, duplicate) => [
		...rows.map((row) => ({ kind: "insert", row })),
		{ kind: "insert", row: rows[duplicate] },
		{ kind: "delete", row: rows[duplicate] },
	];
	for (const [name, rows, columns] of [
		["Orders", orders, ["id", "customer"]],
		["Items", items, ["orderId", "product"]],
		["Products", [...products, { id: null, enabled: true }], ["id", "enabled"]],
		["Blocks", blocks, ["customer", "product"]],
	]) {
		tables.createTemporaryView(
			name,
			tables.fromChangelogStream(env.fromCollection(changes(rows, 0))),
			{ columns },
		);
	}
	const sql = `SELECT o.id FROM Orders o WHERE EXISTS (
		SELECT 1 FROM Items i WHERE i.orderId = o.id AND i.product IN (
			SELECT p.id FROM Products p WHERE p.enabled = TRUE AND NOT EXISTS (
				SELECT 1 FROM Blocks b WHERE b.customer = o.customer AND b.product = p.id
			)
		)
	)`;
	const sinks = [1, 2, 5].map((parallelism) =>
		tables
			.sqlQuery(sql, { subquery: { parallelism } })
			.toChangelogStream()
			.sinkTo(collectSink()),
	);
	const expected = sorted(
		orders
			.filter((order) =>
				items.some(
					(item) =>
						item.orderId === order.id &&
						products.some(
							(product) =>
								product.id === item.product &&
								product.enabled &&
								!blocks.some(
									(block) =>
										block.customer === order.customer &&
										block.product === product.id,
								),
						),
				),
			)
			.map(({ id }) => ({ id })),
	);
	const result = await env.execute("parallel nested predicates");
	for (const sink of sinks)
		assert.deepEqual(
			materialize(sink.valueFrom(result).map(({ value }) => value)),
			expected,
		);
});

test("nested equality indexes preserve numeric, null and joined keys", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, rows, columns] of [
		[
			"A",
			[
				{ id: 1n, name: "integer" },
				{ id: 1.5, name: "fraction" },
				{ id: 2, name: "missing" },
				{ id: null, name: "null" },
				{ id: Number.NaN, name: "nan" },
			],
			["id", "name"],
		],
		[
			"B",
			[
				{ id: 1, tag: "x" },
				{ id: 1.5, tag: "y" },
				{ id: null, tag: "x" },
				{ id: Number.NaN, tag: "x" },
			],
			["id", "tag"],
		],
		["D", [{ tag: "x" }, { tag: "y" }], ["tag"]],
		[
			"C",
			[
				{ id: 1n, tag: "x" },
				{ id: 1.5, tag: "y" },
				{ id: Number.NaN, tag: "x" },
			],
			["id", "tag"],
		],
	]) {
		tables.createTemporaryView(name, env.fromCollection(rows), { columns });
	}
	const sink = tables
		.sqlQuery(
			`SELECT a.name FROM A a WHERE EXISTS (
			SELECT 1 FROM B b JOIN D d ON b.tag = d.tag
			WHERE b.id = a.id AND EXISTS (
				SELECT 1 FROM C c WHERE c.id = b.id AND c.tag = d.tag
			)
		)`,
			{ subquery: { parallelism: 3 } },
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted([{ name: "integer" }, { name: "fraction" }]),
	);
});

test("nested equality indexes preserve errors for incompatible scalar types", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	for (const [name, rows] of [
		["A", [{ id: 1 }]],
		["B", [{ id: "wrong" }, { id: 1 }]],
		["C", [{ id: 1 }]],
	])
		tables.createTemporaryView(name, env.fromCollection(rows), {
			columns: ["id"],
		});
	tables
		.sqlQuery(`SELECT a.id FROM A a WHERE EXISTS (
			SELECT 1 FROM B b WHERE b.id = a.id AND EXISTS (
				SELECT 1 FROM C c WHERE c.id = b.id
			)
		)`)
		.toChangelogStream()
		.sinkTo(collectSink());
	await assert.rejects(
		env.execute(),
		/Comparisons require values of the same SQL type/u,
	);
});

test("nested predicates agree with a reference under seeded changelogs", async () => {
	for (let seed = 1; seed <= 5; seed++) {
		let randomState = seed;
		function random(limit) {
			randomState = (randomState * 1664525 + 1013904223) >>> 0;
			return (randomState >>> 8) % limit;
		}
		function makeChanges(createRow) {
			const live = [];
			const changes = [];
			for (let step = 0; step < 24; step++) {
				if (live.length && random(3) === 0) {
					const index = random(live.length);
					const [row] = live.splice(index, 1);
					changes.push({ kind: "delete", row });
				} else {
					const row = createRow();
					live.push(row);
					changes.push({ kind: "insert", row });
				}
			}
			return { live, changes };
		}
		const orders = makeChanges(() => ({ id: random(6), grp: random(3) }));
		const items = makeChanges(() => ({
			owner: random(6),
			value: random(4) === 0 ? null : random(5),
		}));
		const values = makeChanges(() => ({
			grp: random(3),
			id: random(4) === 0 ? null : random(5),
		}));
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		for (const [name, source, columns] of [
			["A", orders, ["id", "grp"]],
			["B", items, ["owner", "value"]],
			["C", values, ["grp", "id"]],
		])
			tables.createTemporaryView(
				name,
				tables.fromChangelogStream(env.fromCollection(source.changes)),
				{ columns },
			);
		const cases = [false, true].map((includeNull) => {
			const extra = includeNull ? "OR b.value IS NULL" : "";
			const sink = tables
				.sqlQuery(
					`SELECT a.id, a.grp FROM A a WHERE a.id IN (
					SELECT b.owner FROM B b WHERE b.owner = a.id AND (
						b.value NOT IN (SELECT c.id FROM C c WHERE c.grp = a.grp) ${extra}
					)
				)`,
					{ subquery: { parallelism: 3 } },
				)
				.toChangelogStream()
				.sinkTo(collectSink());
			const expected = orders.live.filter((order) => {
				const candidates = values.live.filter((row) => row.grp === order.grp);
				return items.live.some(
					(item) =>
						item.owner === order.id &&
						((includeNull && item.value === null) ||
							candidates.length === 0 ||
							(item.value !== null &&
								!candidates.some(
									(row) => row.id === null || row.id === item.value,
								))),
				);
			});
			return { sink, expected };
		});
		const result = await env.execute();
		for (const { sink, expected } of cases)
			assert.deepEqual(
				materialize(sink.valueFrom(result).map(({ value }) => value)),
				sorted(expected),
				`seed ${seed}`,
			);
	}
});

test("HAVING membership can use hidden aggregates", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"A",
		env.fromElements(
			{ group: "x" },
			{ group: "x" },
			{ group: "y" },
			{ group: "z" },
			{ group: "z" },
			{ group: "z" },
		),
		{ columns: ["group"] },
	);
	tables.createTemporaryView("B", env.fromElements({ n: 2 }, { n: 3 }), {
		columns: ["n"],
	});
	const sink = tables
		.sqlQuery(
			`SELECT group, COUNT(*) AS n FROM A
		GROUP BY group HAVING COUNT(*) IN (SELECT n FROM B)`,
			{ subquery: { uid: "having-count" } },
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute("having membership");
	assert.deepEqual(
		materialize(sink.valueFrom(result).map(({ value }) => value)),
		sorted([
			{ group: "x", n: 2 },
			{ group: "z", n: 3 },
		]),
	);
});

test("simple EXISTS uses row presence without evaluating projected values", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("A", env.fromElements({ id: 1 }, { id: 2 }), {
		columns: ["id"],
	});
	tables.createTemporaryView("B", env.fromElements({ id: 1 }), {
		columns: ["id"],
	});
	const queries = [
		[
			"SELECT id FROM A a WHERE EXISTS (SELECT 1 / 0 FROM B b WHERE b.id = a.id)",
			[1],
		],
		[
			"SELECT id FROM A a WHERE NOT EXISTS (SELECT DISTINCT 1 / 0 FROM B b WHERE b.id = a.id)",
			[2],
		],
		["SELECT id FROM A WHERE EXISTS (SELECT 1 / 0 FROM B WHERE id < 0)", []],
		[
			"SELECT id FROM A WHERE EXISTS (SELECT 1 / 0, COUNT(*) FROM B WHERE id < 0)",
			[1, 2],
		],
		["SELECT id FROM A WHERE EXISTS (SELECT SUM(1 / 0) FROM B)", [1, 2]],
		[
			"SELECT id FROM A WHERE EXISTS (SELECT SUM(1 / 0) FROM B WHERE id < 0 GROUP BY id)",
			[],
		],
		[
			"SELECT id FROM A WHERE EXISTS (SELECT SUM(1 / 0) FROM B GROUP BY id)",
			[1, 2],
		],
		[
			"SELECT id FROM A WHERE EXISTS (SELECT SUM(1 / 0) FROM B HAVING COUNT(*) > 0)",
			[1, 2],
		],
		[
			"SELECT id FROM A WHERE EXISTS (SELECT SUM(1 / 0) FROM B HAVING COUNT(*) > 2)",
			[],
		],
		[
			"SELECT id FROM A WHERE EXISTS (SELECT SUM(1 / 0) FROM B GROUP BY id HAVING COUNT(*) > 0)",
			[1, 2],
		],
		[
			"SELECT id FROM A WHERE EXISTS (SELECT 1 FROM B INTERSECT SELECT 2 FROM B)",
			[],
		],
	];
	const sinks = queries.map(([sql]) =>
		tables.sqlQuery(sql).toChangelogStream().sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [sql, ids]] of queries.entries())
		assert.deepEqual(
			materialize(sinks[index].valueFrom(result).map(({ value }) => value)),
			sorted(ids.map((id) => ({ id }))),
			sql,
		);
});

test("EXISTS still evaluates aggregates used by HAVING", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView("A", env.fromElements({ id: 1 }), {
		columns: ["id"],
	});
	tables.createTemporaryView("B", env.fromElements({ id: 1 }), {
		columns: ["id"],
	});
	tables
		.sqlQuery(
			"SELECT id FROM A WHERE EXISTS (SELECT SUM(1 / 0) FROM B HAVING SUM(1 / 0) > 0)",
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	await assert.rejects(env.execute(), /Division by zero/u);
});
