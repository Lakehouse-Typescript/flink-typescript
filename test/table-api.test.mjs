import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	Table,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";

function values(result) {
	return result.sinks[0].value.map(({ value }) => value);
}

test("Table transformations project, filter, and bridge back to DataStream", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	const purchases = tableEnvironment.fromDataStream(
		environment.fromElements(
			{ customerId: "a", amount: 12, active: true },
			{ customerId: "b", amount: 7, active: true },
			{ customerId: "c", amount: 20, active: false },
		),
	);

	purchases
		.where((purchase) => purchase.amount >= 10)
		.filter((purchase) => purchase.active)
		.selectColumns("customerId", "amount")
		.toDataStream()
		.sinkTo(collectSink());

	assert.deepEqual(values(await environment.execute("table-transformations")), [
		{ customerId: "a", amount: 12 },
	]);
});

test("Table callback projections retain typed row transformations", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	tableEnvironment
		.fromDataStream(
			environment.fromElements(
				{ customerId: "a", amount: 12 },
				{ customerId: "b", amount: 7 },
			),
		)
		.select((purchase) => ({
			customer: purchase.customerId,
			doubled: purchase.amount * 2,
		}))
		.toDataStream()
		.sinkTo(collectSink());

	assert.deepEqual(values(await environment.execute("table-projection")), [
		{ customer: "a", doubled: 24 },
		{ customer: "b", doubled: 14 },
	]);
});

test("SQL queries select aliases and filter registered append-only streams", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	const purchases = environment.fromElements(
		{ customer: "Ada", amount: 12, active: true, note: null },
		{ customer: "Ben", amount: 7, active: true, note: "small" },
		{ customer: "Cid", amount: 18, active: false, note: null },
		{ customer: "Dee", amount: 22, active: false, note: "large" },
	);
	tableEnvironment.createTemporaryView("Orders", purchases);
	tableEnvironment
		.sqlQuery(`
    /* projection and predicate */
    SELECT "customer" AS "client", amount
    FROM "Orders"
    WHERE amount >= 10 AND (active = TRUE OR note IS NULL)
    -- input order is retained
  `)
		.toDataStream()
		.sinkTo(collectSink());

	assert.deepEqual(values(await environment.execute("sql-table-query")), [
		{ client: "Ada", amount: 12 },
		{ client: "Cid", amount: 18 },
	]);
});

test("SQL predicates handle string escapes, NOT, OR, and null comparisons", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	tableEnvironment.createTemporaryView(
		"events",
		environment.fromElements(
			{ label: "red's", enabled: true },
			{ label: "blue", enabled: false },
			{ label: null, enabled: true },
		),
	);
	tableEnvironment
		.sqlQuery("SELECT label FROM events WHERE label = 'red''s' OR NOT enabled")
		.toDataStream()
		.sinkTo(collectSink());

	assert.deepEqual(values(await environment.execute("sql-null-query")), [
		{ label: "red's" },
		{ label: "blue" },
	]);
});

test("Table environments validate views, columns, and execution ownership", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	const table = tableEnvironment.fromDataStream(
		environment.fromElements({ id: 1 }),
	);
	tableEnvironment.createTemporaryView("events", table);

	assert.throws(
		() => tableEnvironment.createTemporaryView("EVENTS", table),
		/already registered/u,
	);
	assert.throws(() => tableEnvironment.from("missing"), TableQueryError);
	assert.throws(
		() => tableEnvironment.createTemporaryView("  ", table),
		/must not be empty/u,
	);
	assert.throws(() => table.selectColumns(), /must not be empty/u);
	assert.throws(() => table.selectColumns("id", "id"), /duplicates/u);
	assert.equal(tableEnvironment.dropTemporaryView("EVENTS"), true);
	assert.equal(tableEnvironment.dropTemporaryView("events"), false);

	const otherEnvironment = TableEnvironment.create(
		new StreamExecutionEnvironment(),
	);
	assert.throws(
		() => otherEnvironment.fromDataStream(environment.fromElements({ id: 1 })),
		/same execution environment/u,
	);
});

test("SQL projections parse in time linear in their column count", () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	tableEnvironment.createTemporaryView(
		"wide",
		environment.fromElements({ c0: 1 }),
	);
	// 50,000 columns: checking each name against every earlier one took
	// about a minute; a set of names keeps it well under a second.
	const columns = Array.from({ length: 50_000 }, (_, index) => `c${index}`);
	const started = performance.now();
	assert.throws(
		() =>
			tableEnvironment.sqlQuery(`SELECT ${columns.join(", ")}, c7 FROM wide`),
		/Duplicate output column c7/u,
	);
	const elapsedMs = performance.now() - started;
	assert.ok(elapsedMs < 10_000, `parsed in ${elapsedMs} ms`);
});

test("SQL parser reports unsupported and malformed queries", () => {
	const tableEnvironment = TableEnvironment.create(
		new StreamExecutionEnvironment(),
	);
	assert.throws(() => tableEnvironment.sqlQuery(""), /must not be empty/u);
	assert.throws(
		() => tableEnvironment.sqlQuery("DELETE FROM events"),
		TableQueryError,
	);
	assert.throws(
		() => tableEnvironment.sqlQuery("SELECT * FROM events WHERE id >"),
		/Expected a value/u,
	);
	assert.throws(
		() =>
			tableEnvironment.sqlQuery("SELECT * FROM events; SELECT * FROM events"),
		/Unexpected token/u,
	);
	assert.throws(
		() => tableEnvironment.sqlQuery("SELECT * FROM events WHERE (id > 1"),
		/Expected \)/u,
	);
	// A second column with the same output name would overwrite the first.
	for (const query of [
		"SELECT a AS x, b AS x FROM events",
		"SELECT a, a FROM events",
		"SELECT a, b AS a FROM events",
	]) {
		assert.throws(() => tableEnvironment.sqlQuery(query), {
			name: "TableQueryError",
			message: /Duplicate output column/u,
		});
	}
	assert.throws(
		() => tableEnvironment.sqlQuery("SELECT * FROM events WHERE id @ 1"),
		/Unsupported SQL token/u,
	);
});

test("SQL comparisons support scalar ordering and reject incompatible values", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	tableEnvironment.createTemporaryView(
		"numbers",
		environment.fromElements({ value: 1 }, { value: 2 }, { value: 3 }),
	);
	tableEnvironment
		.sqlQuery(
			"SELECT value FROM numbers WHERE value <> 1 AND value <= 3 AND value > 1",
		)
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(values(await environment.execute("sql-comparisons")), [
		{ value: 2 },
		{ value: 3 },
	]);

	const incompatibleEnvironment = new StreamExecutionEnvironment();
	const incompatibleTables = TableEnvironment.create(incompatibleEnvironment);
	incompatibleTables.createTemporaryView(
		"values",
		incompatibleEnvironment.fromElements({ value: "two" }),
	);
	incompatibleTables
		.sqlQuery("SELECT value FROM values WHERE value > 1")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(
		incompatibleEnvironment.execute("sql-type-error"),
		/same scalar type/u,
	);
});

test("SQL compares fractional columns with integer literals", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	tableEnvironment.createTemporaryView(
		"orders",
		environment.fromElements({ amount: 12.5 }, { amount: 8 }, { amount: 10 }),
	);
	tableEnvironment
		.sqlQuery("SELECT amount FROM orders WHERE amount > 10")
		.toDataStream()
		.sinkTo(collectSink());
	tableEnvironment
		.sqlQuery("SELECT amount FROM orders WHERE amount <= 10")
		.toDataStream()
		.sinkTo(collectSink());
	tableEnvironment
		.sqlQuery("SELECT amount FROM orders WHERE amount = 10")
		.toDataStream()
		.sinkTo(collectSink());

	const result = await environment.execute("sql-fractional-comparisons");
	assert.deepEqual(
		result.sinks.map((sink) => sink.value.map(({ value }) => value)),
		[[{ amount: 12.5 }], [{ amount: 8 }, { amount: 10 }], [{ amount: 10 }]],
	);
});

test("SQL compares bigint columns with integer literals", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	tableEnvironment.createTemporaryView(
		"bigints",
		environment.fromElements({ id: 4n }, { id: 5n }, { id: 6n }),
	);
	tableEnvironment
		.sqlQuery("SELECT id FROM bigints WHERE id = 5")
		.toDataStream()
		.sinkTo(collectSink());
	tableEnvironment
		.sqlQuery("SELECT id FROM bigints WHERE id <> 5")
		.toDataStream()
		.sinkTo(collectSink());
	tableEnvironment
		.sqlQuery("SELECT id FROM bigints WHERE id > 5")
		.toDataStream()
		.sinkTo(collectSink());

	const result = await environment.execute("sql-bigint-comparisons");
	assert.deepEqual(
		result.sinks.map((sink) => sink.value.map(({ value }) => value)),
		[[{ id: 5n }], [{ id: 4n }, { id: 6n }], [{ id: 6n }]],
	);
});

/** Runs each query over `rows` in one job and returns the ids each kept. */
async function sqlIds(rows, queries) {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	tableEnvironment.createTemporaryView("T", environment.fromElements(...rows));
	for (const where of queries) {
		tableEnvironment
			.sqlQuery(`SELECT id FROM T WHERE ${where}`)
			.toDataStream()
			.sinkTo(collectSink());
	}
	const result = await environment.execute("sql-ids");
	return Object.fromEntries(
		queries.map((where, index) => [
			where,
			result.sinks[index].value.map(({ value }) => value.id),
		]),
	);
}

test("SQL compares -0 equal to 0 and NaN as IEEE 754 does with every operator", async () => {
	const rows = [
		{ id: 1, a: Number.NaN },
		{ id: 2, a: 5 },
		{ id: 3, a: -0 },
		{ id: 4, a: 0 },
		{ id: 5, a: 7.5 },
		{ id: 6, a: 5n },
	];
	assert.deepEqual(
		await sqlIds(rows, [
			"a = 5",
			"a >= 5 AND a <= 5",
			"a = 0.0",
			"a = 0",
			"a = -0.0",
			"a >= 0.0 AND a <= 0.0",
			"a <> 0.0",
			"a != 0",
			"a < 5",
			"a > 5",
			"a = a",
			"a <> a",
			"NOT a >= 0",
		]),
		{
			"a = 5": [2, 6],
			"a >= 5 AND a <= 5": [2, 6],
			"a = 0.0": [3, 4],
			"a = 0": [3, 4],
			"a = -0.0": [3, 4],
			"a >= 0.0 AND a <= 0.0": [3, 4],
			"a <> 0.0": [1, 2, 5, 6],
			"a != 0": [1, 2, 5, 6],
			"a < 5": [3, 4],
			"a > 5": [5],
			"a = a": [2, 3, 4, 5, 6],
			"a <> a": [1],
			// NaN >= 0 is false, not unknown, so NOT keeps the row.
			"NOT a >= 0": [1],
		},
	);
});

test("SQL compares strings and booleans with every operator", async () => {
	const rows = [
		{ id: 1, s: "apple", flag: false },
		{ id: 2, s: "banana", flag: true },
		{ id: 3, s: "Banana", flag: true },
	];
	assert.deepEqual(
		await sqlIds(rows, [
			"s = 'banana'",
			"s <> 'banana'",
			"s < 'b'",
			"s >= 'banana'",
			"flag = TRUE",
			"flag <> TRUE",
			"flag > FALSE",
			"flag <= FALSE",
		]),
		{
			"s = 'banana'": [2],
			"s <> 'banana'": [1, 3],
			// Code-unit order puts upper case before lower case.
			"s < 'b'": [1, 3],
			"s >= 'banana'": [2],
			"flag = TRUE": [2, 3],
			"flag <> TRUE": [1],
			"flag > FALSE": [2, 3],
			"flag <= FALSE": [1],
		},
	);
});

test("SQL fails the job when a comparison mixes types, whatever the operator", async () => {
	const rows = [
		{ id: 1, s: "5", n: 5, flag: true, when: new Date(5) },
		{ id: 2, s: "6", n: 6, flag: false, when: new Date(6) },
	];
	for (const where of [
		"s = 5",
		"s <> 5",
		"s != 5",
		"s > 4",
		"n = '5'",
		"n <= '5'",
		"flag = 1",
		"flag < 1",
		"when = when",
		"when > when",
	]) {
		await assert.rejects(
			sqlIds(rows, [where]),
			(error) =>
				error instanceof TableQueryError &&
				/same scalar type \(number, string, or boolean\)/u.test(error.message),
			where,
		);
	}
	// NULL, or a missing column, makes a comparison unknown, whatever the
	// type on the other side.
	assert.deepEqual(
		await sqlIds(
			[{ id: 1, s: null }, { id: 2 }],
			["s = 5", "s <> 'x' OR s IS NULL"],
		),
		{ "s = 5": [], "s <> 'x' OR s IS NULL": [1, 2] },
	);
});

test("SQL treats properties missing from a row as NULL", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	tableEnvironment.createTemporaryView(
		"notes",
		environment.fromElements({ id: 1, note: "x" }, { id: 2 }),
	);
	for (const query of [
		"SELECT id FROM notes WHERE note IS NULL",
		"SELECT id FROM notes WHERE note IS NOT NULL",
		"SELECT id FROM notes WHERE note = 'x'",
		"SELECT id FROM notes WHERE NOT note = 'x'",
		"SELECT id, note, missing FROM notes",
	]) {
		tableEnvironment.sqlQuery(query).toDataStream().sinkTo(collectSink());
	}

	const result = await environment.execute("sql-missing-columns");
	assert.deepEqual(
		result.sinks.map((sink) => sink.value.map(({ value }) => value)),
		[
			[{ id: 2 }],
			[{ id: 1 }],
			[{ id: 1 }],
			[],
			[
				{ id: 1, note: "x", missing: null },
				{ id: 2, note: null, missing: null },
			],
		],
	);
});

test("SQL rejects columns outside a declared view schema when the query is planned", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	tableEnvironment.createTemporaryView(
		"events",
		environment.fromElements({ id: 1 }, { id: 2, label: "b" }),
		{ columns: ["id", "label"] },
	);

	assert.throws(
		() => tableEnvironment.sqlQuery("SELECT missing FROM events"),
		(error) =>
			error instanceof TableQueryError &&
			error.message === "Unknown column missing at position 7",
	);
	assert.throws(
		() => tableEnvironment.sqlQuery("SELECT id FROM events WHERE `typo` = 1"),
		(error) =>
			error instanceof TableQueryError &&
			error.message === "Unknown column typo at position 28",
	);
	tableEnvironment
		.sqlQuery("SELECT id, label FROM events WHERE label IS NULL")
		.toDataStream()
		.sinkTo(collectSink());
	assert.deepEqual(values(await environment.execute("sql-view-schema")), [
		{ id: 1, label: null },
	]);

	const stream = environment.fromElements({ id: 1 });
	for (const options of [null, { columns: "id" }, { columns: ["id", ""] }]) {
		assert.throws(
			() => tableEnvironment.createTemporaryView("invalid", stream, options),
			TypeError,
		);
	}
	tableEnvironment.createTemporaryView("unscoped", stream, {});
	assert.ok(tableEnvironment.sqlQuery("SELECT anything FROM unscoped"));
});

test("SQL select-star preserves original records and temporary views accept Tables", async () => {
	const environment = new StreamExecutionEnvironment();
	const tableEnvironment = TableEnvironment.create(environment);
	const projected = tableEnvironment
		.fromDataStream(environment.fromElements({ id: 1, label: "a" }))
		.select((row) => ({ ...row, label: row.label.toUpperCase() }));
	tableEnvironment.createTemporaryView("projected", projected);
	tableEnvironment
		.sqlQuery("SELECT * FROM projected;")
		.toDataStream()
		.sinkTo(collectSink());

	assert.deepEqual(values(await environment.execute("sql-select-star")), [
		{ id: 1, label: "A" },
	]);
});

test("Table column projection rejects non-record rows at runtime", async () => {
	const environment = new StreamExecutionEnvironment();
	TableEnvironment.create(environment)
		.fromDataStream(environment.fromElements(1))
		.selectColumns("id")
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(
		environment.execute("table-invalid-row"),
		/object records/u,
	);
});

test("selectColumns copies columns named like Object properties as data", async () => {
	const environment = new StreamExecutionEnvironment();
	const tables = new TableEnvironment(environment);
	const row = JSON.parse('{"__proto__": {"polluted": true}, "id": 1}');
	const sink = tables
		.fromDataStream(environment.fromElements(row))
		.selectColumns("__proto__", "id", "constructor")
		.toDataStream()
		.sinkTo(collectSink());
	const [selected] = sink
		.valueFrom(await environment.execute("select special columns"))
		.map((record) => record.value);
	assert.equal(Object.getPrototypeOf(selected), Object.prototype);
	assert.equal(selected.polluted, undefined);
	assert.deepEqual(
		Object.getOwnPropertyDescriptor(selected, "__proto__")?.value,
		{
			polluted: true,
		},
	);
	assert.equal(selected.id, 1);
	assert.ok(Object.hasOwn(selected, "constructor"));
	assert.equal(selected.constructor, undefined);
});

test("a table cannot wrap a stream of another environment", () => {
	const environment = new StreamExecutionEnvironment();
	const other = new StreamExecutionEnvironment();
	assert.throws(
		() => new Table(environment, other.fromElements({ id: 1 })),
		/same execution environment/u,
	);
});

test("SQL limits nesting with a query error and runs long condition chains", async () => {
	const environment = new StreamExecutionEnvironment();
	const tables = new TableEnvironment(environment);
	tables.createTemporaryView(
		"numbers",
		environment.fromElements({ a: 1 }, { a: 7 }, { a: 25_000 }),
	);
	const nested = (depth) =>
		`SELECT a FROM numbers WHERE ${"(".repeat(depth)}a = 1${")".repeat(depth)}`;
	const negated = (depth) =>
		`SELECT a FROM numbers WHERE ${"NOT ".repeat(depth)}a = 1`;
	tables.sqlQuery(nested(100));
	tables.sqlQuery(negated(100));
	for (const query of [nested(101), nested(10_000), negated(10_000)]) {
		assert.throws(
			() => tables.sqlQuery(query),
			(error) =>
				error instanceof TableQueryError &&
				/deeper than 100 levels/u.test(error.message),
		);
	}

	const conditions = Array.from(
		{ length: 20_000 },
		(_, index) => `a = ${index}`,
	);
	const sink = tables
		.sqlQuery(`SELECT a FROM numbers WHERE ${conditions.join(" OR ")}`)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await environment.execute("long condition chain"))
		.map(({ value }) => value.a);
	assert.deepEqual(rows, [1, 7]);
});
