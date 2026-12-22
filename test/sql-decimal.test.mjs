import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	formatSqlDecimal,
	isSqlDecimal,
	sqlDecimal,
	StreamExecutionEnvironment,
	TableEnvironment,
} from "../dist/index.js";
import { keyedValueToken } from "../dist/stream/managed-state.js";

test("decimal values retain all 38 digits through cloning and key encoding", () => {
	const value = sqlDecimal("123456789012345678901234567890123456.12", 38, 2);
	assert.equal(
		formatSqlDecimal(value),
		"123456789012345678901234567890123456.12",
	);
	assert.equal(value.unscaled, 12345678901234567890123456789012345612n);
	assert.ok(isSqlDecimal(structuredClone(value)));
	assert.equal(
		keyedValueToken(sqlDecimal("1.2300", 5, 4)),
		keyedValueToken(sqlDecimal("1.23", 3, 2)),
	);
	assert.equal(formatSqlDecimal(sqlDecimal("-1.235", 4, 2)), "-1.24");
	assert.equal(formatSqlDecimal(sqlDecimal(".005", 3, 2)), "0.01");
	assert.equal(formatSqlDecimal(sqlDecimal("12e-3", 5, 4)), "0.0120");
	assert.equal(formatSqlDecimal(sqlDecimal(0n, 38, 38)), `0.${"0".repeat(38)}`);
	for (const args of [
		["1", 39, 0],
		["1", 0, 0],
		["1", 2, 3],
		["100", 2, 0],
		["NaN", 4, 2],
		["1e1001", 4, 2],
	])
		assert.throws(() => sqlDecimal(...args));
	assert.equal(
		isSqlDecimal({
			kind: "sql-decimal",
			unscaled: 100n,
			precision: 2,
			scale: 0,
		}),
		false,
	);
});

test("SQL decimal literals preserve their declared scale and exact arithmetic", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const sink = tables
		.sqlQuery(`SELECT 0.011 AS small, 0.1 + 0.2 AS sum,
		123456789012345678901234567890123456.12 AS large,
		1.25e0 AS approximate`)
		.toDataStream()
		.sinkTo(collectSink());
	const row = sink.valueFrom(await env.execute())[0].value;
	assert.deepEqual(row.small, sqlDecimal("0.011", 4, 3));
	assert.equal(formatSqlDecimal(row.sum), "0.3");
	assert.equal(
		formatSqlDecimal(row.large),
		"123456789012345678901234567890123456.12",
	);
	assert.equal(row.approximate, 1.25);
	assert.throws(
		() =>
			tables.sqlQuery("SELECT 0.123456789012345678901234567890123456789 AS n"),
		/precision/u,
	);
});

test("SQL decimal casts, arithmetic, comparisons, and functions retain precision", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const large = "123456789012345678901234567890123456.12";
	const cases = [
		[`CAST(${large} AS DECIMAL(38, 2))`, large],
		[`CAST(-${large} AS DECIMAL(38, 2))`, `-${large}`],
		[
			"-CAST('0.12345678901234567890123456789012345678' AS DECIMAL(38, 38))",
			"-0.12345678901234567890123456789012345678",
		],
		[
			`CAST('${large}' AS DECIMAL(38, 2)) + CAST('0.01' AS DECIMAL(3, 2))`,
			"123456789012345678901234567890123456.13",
		],
		[
			`CAST('${large}' AS DECIMAL(38, 2)) - 0.01`,
			"123456789012345678901234567890123456.11",
		],
		[
			"CAST(CAST('12345678901234567890.12' AS DECIMAL(22, 2)) * CAST('2' AS DECIMAL(1, 0)) AS DECIMAL(25, 2))",
			"24691357802469135780.24",
		],
		[
			"CAST(CAST('1' AS DECIMAL(1, 0)) / CAST('8' AS DECIMAL(1, 0)) AS DECIMAL(20, 6))",
			"0.125000",
		],
		[
			"CAST('12345678901234567891' AS DECIMAL(20, 0)) % CAST('10' AS DECIMAL(2, 0))",
			"1",
		],
		[
			"ABS(CAST('-12345678901234567890.12' AS DECIMAL(22, 2)))",
			"12345678901234567890.12",
		],
		[
			"ROUND(CAST('-12345678901234567890.125' AS DECIMAL(23, 3)), 2)",
			"-12345678901234567890.13",
		],
		[
			"TRUNCATE(CAST('-12345678901234567890.129' AS DECIMAL(23, 3)), 2)",
			"-12345678901234567890.12",
		],
		[
			"CEIL(CAST('-12345678901234567890.12' AS DECIMAL(22, 2)))",
			"-12345678901234567890",
		],
		[
			"FLOOR(CAST('-12345678901234567890.12' AS DECIMAL(22, 2)))",
			"-12345678901234567891",
		],
		["MOD(CAST('12345678901234567891' AS DECIMAL(20, 0)), 10)", "1"],
		["SIGN(CAST('-12.34' AS DECIMAL(5, 2)))", "-1.00"],
	];
	const sinks = cases.map(([expression]) =>
		tables
			.sqlQuery(`SELECT ${expression} AS n`)
			.toDataStream()
			.sinkTo(collectSink()),
	);
	const extra = [
		"SELECT CASE WHEN CAST('9007199254740993' AS DECIMAL(16, 0)) > CAST('9007199254740992' AS DECIMAL(16, 0)) THEN TRUE ELSE FALSE END AS n",
		"SELECT CAST(CAST('9223372036854775807.9' AS DECIMAL(20, 1)) AS BIGINT) AS n",
		"SELECT JSON_STRING(CAST('12345678901234567890.12' AS DECIMAL(22, 2))) AS n",
		"SELECT JSON_VALUE('{\"n\":12345678901234567890.12}', '$.n' RETURNING DECIMAL(22, 2)) AS n",
		"SELECT TRY_CAST('999' AS DECIMAL(2, 0)) AS n",
	].map((sql) => tables.sqlQuery(sql).toDataStream().sinkTo(collectSink()));
	const result = await env.execute();
	for (const [index, [expression, expected]] of cases.entries())
		assert.equal(
			formatSqlDecimal(sinks[index].valueFrom(result)[0].value.n),
			expected,
			expression,
		);
	const values = extra.map((sink) => sink.valueFrom(result)[0].value.n);
	assert.deepEqual(values, [
		true,
		9223372036854775807n,
		"12345678901234567890.12",
		sqlDecimal("12345678901234567890.12", 22, 2),
		null,
	]);
});

test("decimal RANGE frames compare distances without losing low digits", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{ id: 3, t: sqlDecimal("9007199254740994.1", 17, 1), x: 3 },
			{ id: 1, t: sqlDecimal("9007199254740993.0", 17, 1), x: 1 },
			{ id: 2, t: sqlDecimal("9007199254740993.5", 17, 1), x: 2 },
		),
	);
	const sink = tables
		.sqlQuery(
			"SELECT id, SUM(x) OVER (ORDER BY t RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM T",
		)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await env.execute())
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id);
	assert.deepEqual(rows, [
		{ id: 1, s: 1 },
		{ id: 2, s: 3 },
		{ id: 3, s: 5 },
	]);
});

test("decimal groups, joins, ordering, and aggregates use numeric equality", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	tables.createTemporaryView(
		"T",
		env.fromElements(
			{
				k: sqlDecimal("1.00", 3, 2),
				x: sqlDecimal("9007199254740993.01", 18, 2),
			},
			{
				k: sqlDecimal("1.0", 2, 1),
				x: sqlDecimal("9007199254740993.03", 18, 2),
			},
			{ k: sqlDecimal("2", 1), x: sqlDecimal("2.00", 3, 2) },
		),
	);
	tables.createTemporaryView(
		"R",
		env.fromElements({ k: 1, label: "one" }, { k: 2, label: "two" }),
	);
	const grouped = tables
		.sqlQuery(
			"SELECT k, SUM(x) AS total, AVG(x) AS mean, MIN(x) AS lo, MAX(x) AS hi, COUNT(DISTINCT x) AS n FROM T GROUP BY k",
		)
		.toChangelogStream()
		.sinkTo(collectSink());
	const joined = tables
		.sqlQuery("SELECT r.label, t.x FROM T t JOIN R r ON t.k = r.k ORDER BY t.x")
		.toChangelogStream()
		.sinkTo(collectSink());
	const result = await env.execute();
	const latest = new Map();
	for (const {
		value: { kind, row },
	} of grouped.valueFrom(result))
		if (kind === "insert" || kind === "update-after")
			latest.set(formatSqlDecimal(row.k), row);
	const one = latest.get("1.00");
	assert.equal(formatSqlDecimal(one.total), "18014398509481986.04");
	assert.equal(formatSqlDecimal(one.mean), "9007199254740993.020000");
	assert.equal(formatSqlDecimal(one.lo), "9007199254740993.01");
	assert.equal(formatSqlDecimal(one.hi), "9007199254740993.03");
	assert.equal(one.n, 2);
	const rows = joined
		.valueFrom(result)
		.filter(
			({ value: { kind } }) => kind === "insert" || kind === "update-after",
		)
		.map(({ value: { row } }) => row);
	assert.deepEqual(
		rows.map(({ label }) => label),
		["two", "one", "one"],
	);
	assert.deepEqual(
		rows.map(({ x }) => formatSqlDecimal(x)),
		["2.00", "9007199254740993.01", "9007199254740993.03"],
	);
});

test("decimal aggregate state survives a savepoint and retraction", async () => {
	const directory = await mkdtemp(join(tmpdir(), "decimal-state-"));
	try {
		const path = join(directory, "decimal.savepoint");
		const change = (kind, x) => ({
			kind,
			row: { k: "a", x: sqlDecimal(x, 30, 2) },
		});
		const initial = [
			change("insert", "12345678901234567890.12"),
			change("insert", "0.01"),
		];
		const later = [change("delete", "0.01"), change("insert", "0.02")];
		const build = (records, parallelism) => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
			const source = env.fromCollection(records).uid("events");
			const table = TableEnvironment.create(env)
				.fromChangelogStream(source)
				.aggregate({
					groupBy: ["k"],
					uid: "decimal-total",
					parallelism,
					aggregates: [
						{ function: "sum", column: "x", as: "total" },
						{ function: "min", column: "x", as: "lo" },
					],
				});
			return { env, sink: table.toChangelogStream().sinkTo(collectSink()) };
		};
		const first = build(initial, 2);
		await first.env.execute();
		await first.env.createSavepoint(path);
		const restored = build([...initial, ...later], 3);
		restored.env.restoreFromSavepoint(path);
		const changes = restored.sink.valueFrom(await restored.env.execute());
		const last = changes.at(-1).value.row;
		assert.equal(formatSqlDecimal(last.total), "12345678901234567890.14");
		assert.equal(formatSqlDecimal(last.lo), "0.02");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
