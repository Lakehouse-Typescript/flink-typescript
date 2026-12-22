import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
} from "../dist/index.js";
import { quarterNames } from "../dist/stream/table-date-quarter.js";
import {
	formatSqlDateTime,
	parseSqlDate,
	parseSqlTimestamp,
} from "../dist/stream/table-date-format.js";

function sqlString(value) {
	return `'${value.replaceAll("'", "''")}'`;
}

async function checkExpressions(cases) {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const sinks = cases.map(([expression]) =>
		tables
			.sqlQuery(`SELECT ${expression} AS value`)
			.toDataStream()
			.sinkTo(collectSink()),
	);
	const result = await env.execute();
	for (const [index, [expression, expected]] of cases.entries())
		assert.deepEqual(
			sinks[index].valueFrom(result)[0].value.value,
			expected,
			expression,
		);
}

const date = (value) => new Date(`${value}Z`);

test("SQL date and timestamp parsing follows UTC calendar and formatter rules", async () => {
	await checkExpressions([
		["TO_DATE('2024')", date("2024-01-01T00:00:00")],
		["TO_DATE('2024-02')", date("2024-02-01T00:00:00")],
		["TO_DATE('2024-02-29 13:05:09')", date("2024-02-29T00:00:00")],
		["TO_DATE('29/02/2024', 'dd/MM/yyyy')", date("2024-02-29T00:00:00")],
		["TO_DATE('31/02/2024', 'dd/MM/yyyy')", date("2024-03-02T00:00:00")],
		[
			"TO_DATE('2024-03-01 00:30 +0200', 'yyyy-MM-dd HH:mm Z')",
			date("2024-02-29T00:00:00"),
		],
		["TO_DATE(' 2024-02-29 ', 'yyyy-MM-dd')", date("2024-02-29T00:00:00")],
		["TO_DATE('2023-02-29')", null],
		[
			"TO_TIMESTAMP('2024-02-29 13:05:09.123456789')",
			date("2024-02-29T13:05:09.123"),
		],
		["TO_TIMESTAMP('2024-02-30')", date("2024-02-29T00:00:00")],
		["TO_TIMESTAMP('2024-02-29 24:00:00')", date("2024-03-01T00:00:00")],
		["TO_TIMESTAMP('2024-02-29 24:00:00.1')", null],
		["TO_TIMESTAMP('2024-02-29 01:02')", null],
		["TO_TIMESTAMP('2024-02-29 01:02:03.')", date("2024-02-29T01:02:03")],
		[
			"TO_TIMESTAMP('2024-02-29  13', 'yyyy-MM-dd pppH')",
			date("2024-02-29T13:00:00"),
		],
		[
			"TO_TIMESTAMP('29/02/2024 13:05:09.123456', 'dd/MM/yyyy HH:mm:ss.SSSSSS')",
			date("2024-02-29T13:05:09.123"),
		],
		["TO_TIMESTAMP('2024-02-30', 'yyyy/MM/dd')", date("2024-03-01T00:00:00")],
		[
			"TO_TIMESTAMP('2024-02-29 13:05:09 +02:00', 'yyyy-MM-dd HH:mm:ss XXX')",
			date("2024-02-29T13:05:09"),
		],
		[
			"TO_TIMESTAMP('2024-02-29 13:05:09 +02:00', 'yyyy-MM-dd HH:mm:ss X')",
			null,
		],
		["TO_TIMESTAMP('invalid')", null],
		["TO_TIMESTAMP(NULL)", null],
	]);
});

test("SQL date formatting and Unix timestamps use their respective Java patterns", async () => {
	const timestamp = "TO_TIMESTAMP('2024-02-29 13:05:09.123')";
	const period = new Intl.DateTimeFormat(undefined, {
		hour: "numeric",
		hour12: true,
		timeZone: "UTC",
	})
		.formatToParts(date("2024-02-29T13:05:09"))
		.find((part) => part.type === "dayPeriod").value;
	await checkExpressions([
		[
			`DATE_FORMAT(${timestamp}, 'yyyy-MM-dd HH:mm:ss.S')`,
			"2024-02-29 13:05:09.1",
		],
		[
			`DATE_FORMAT(${timestamp}, 'yyyy-MM-dd HH:mm:ss.SSSSSS')`,
			"2024-02-29 13:05:09.123000",
		],
		[`DATE_FORMAT(${timestamp}, 'uuuu-MM-dd F')`, "2024-02-29 5"],
		[`DATE_FORMAT(${timestamp}, 'yyyy-MM-dd pppH')`, "2024-02-29  13"],
		[`DATE_FORMAT(${timestamp}, 'yyyy-MM-dd[ XXX]')`, "2024-02-29"],
		[
			"DATE_FORMAT('2024-02-29 13:05:09.123', 'yyyy-MM-dd HH:mm:ss.SSS')",
			"2024-02-29 13:05:09.000",
		],
		["DATE_FORMAT('invalid', 'yyyy-MM-dd')", null],
		["FROM_UNIXTIME(0)", "1970-01-01 00:00:00"],
		["FROM_UNIXTIME(-1, 'yyyy-MM-dd HH:mm:ss.SSS')", "1969-12-31 23:59:59.000"],
		[
			`FROM_UNIXTIME(1709211909, ${sqlString("yyyy-MM-dd hh:mm a Z")})`,
			`2024-02-29 01:05 ${period} +0000`,
		],
		["UNIX_TIMESTAMP('1969-12-31 23:59:59.500', 'yyyy-MM-dd HH:mm:ss.SSS')", 0],
		[
			"UNIX_TIMESTAMP('1969-12-31 23:59:58.500', 'yyyy-MM-dd HH:mm:ss.SSS')",
			-1,
		],
		["UNIX_TIMESTAMP('2024-02-29')", -9223372036854775808n],
		["UNIX_TIMESTAMP('2024-02-30', 'yyyy-MM-dd')", 1709251200],
		["UNIX_TIMESTAMP('20240229 130509', 'yyyyMMdd HHmmss')", 1709211909],
		[
			"UNIX_TIMESTAMP('29/02/2024 13:05:09', 'dd/MM/yyyy HH:mm:ss')",
			1709211909,
		],
		[
			"UNIX_TIMESTAMP('2024-03-01 00:30 +0200', 'yyyy-MM-dd HH:mm Z')",
			1709245800,
		],
		["UNIX_TIMESTAMP('invalid')", -9223372036854775808n],
		["UNIX_TIMESTAMP(NULL)", null],
		["FROM_UNIXTIME(NULL)", null],
	]);
});

test("SQL timestamp arithmetic handles month ends, signs and partial units", async () => {
	const start = "TO_TIMESTAMP('2024-01-31 10:00:00')";
	const end = "TO_TIMESTAMP('2024-02-29 10:00:00')";
	const early = "TO_TIMESTAMP('2024-02-29 09:00:00')";
	await checkExpressions([
		[`TIMESTAMPADD(MONTH, 1, ${start})`, date("2024-02-29T10:00:00")],
		[`TIMESTAMPADD(YEAR, 1, ${end})`, date("2025-02-28T10:00:00")],
		[`TIMESTAMPADD(QUARTER, -1, ${end})`, date("2023-11-29T10:00:00")],
		[`TIMESTAMPADD(SQL_TSI_DAYS, -2, ${end})`, date("2024-02-27T10:00:00")],
		[`TIMESTAMPDIFF(MONTH, ${start}, ${end})`, 1],
		[`TIMESTAMPDIFF(MONTH, ${end}, ${start})`, -1],
		[`TIMESTAMPDIFF(MONTH, ${start}, ${early})`, 0],
		[`TIMESTAMPDIFF(HOUR, ${end}, ${early})`, -1],
		[`TIMESTAMPDIFF(DAY, ${end}, ${early})`, 0],
		["TIMESTAMPADD(DAY, NULL, TO_DATE('2024-01-01'))", null],
		["TIMESTAMPDIFF(DAY, NULL, TO_DATE('2024-01-01'))", null],
		["EXTRACT(ISOYEAR FROM TO_DATE('2021-01-01'))", 2020],
		["WEEK(TO_DATE('2021-01-01'))", 53],
		["EXTRACT(ISODOW FROM TO_DATE('2021-01-03'))", 7],
		["DAYOFWEEK(TO_DATE('2021-01-03'))", 1],
	]);
});

test("SQL date functions reject invalid units and unsupported timestamp fields", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	assert.throws(
		() =>
			tables.sqlQuery(
				"SELECT TIMESTAMPADD(FORTNIGHT, 1, TO_DATE('2024-01-01'))",
			),
		TableQueryError,
	);
	tables
		.sqlQuery(
			"SELECT DATE_FORMAT(TO_TIMESTAMP('2024-01-01 00:00:00'), 'yyyy-MM-dd XXX')",
		)
		.toDataStream()
		.sinkTo(collectSink());
	await assert.rejects(env.execute(), TableQueryError);
});

test("SQL timestamp formats support localized calendar quarters and day of year", async () => {
	const quarter = quarterNames(4, false)[0];
	const short = quarterNames(3, false)[0];
	const standalone = quarterNames(4, true)[0];
	await checkExpressions([
		[
			"DATE_FORMAT(TO_TIMESTAMP('2024-02-29 00:00:00'), 'yyyy Q QQ')",
			"2024 1 01",
		],
		[
			"DATE_FORMAT(TO_TIMESTAMP('2024-02-29 00:00:00'), 'QQQ QQQQ qqqq')",
			`${short} ${quarter} ${standalone}`,
		],
		[
			`TO_TIMESTAMP(${sqlString(`2024/${quarter}/02/29`)}, 'yyyy/QQQQ/MM/dd')`,
			date("2024-02-29T00:00:00"),
		],
		[
			"TO_TIMESTAMP('2024/2/04/30', 'yyyy/Q/MM/dd')",
			date("2024-04-30T00:00:00"),
		],
		["TO_TIMESTAMP('2024/2/02/29', 'yyyy/Q/MM/dd')", null],
		["TO_TIMESTAMP('2024/2', 'yyyy/Q')", date("2024-01-01T00:00:00")],
		["TO_TIMESTAMP('2024/060', 'yyyy/DDD')", date("2024-02-29T00:00:00")],
		["TO_TIMESTAMP('2023/365', 'yyyy/DDD')", date("2023-12-31T00:00:00")],
		["TO_TIMESTAMP('060', 'DDD')", date("1970-01-01T00:00:00")],
		["TO_TIMESTAMP('2024/060/03/01', 'yyyy/DDD/MM/dd')", null],
		["TO_TIMESTAMP('2024/1/060', 'yyyy/Q/DDD')", date("2024-02-29T00:00:00")],
		["TO_TIMESTAMP('2024/2/060', 'yyyy/Q/DDD')", null],
	]);
});

test("timestamp patterns resolve Julian days and fine-grained time fields", async () => {
	const value = date("2024-02-29T13:05:09.123");
	assert.equal(
		formatSqlDateTime(value, "g A N n"),
		"60369 47109123 47109123000000 123000000",
	);
	assert.equal(
		formatSqlDateTime(date("1858-11-16T00:00:00"), "ggggg"),
		"-00001",
	);
	await checkExpressions([
		["TO_TIMESTAMP('60369 47109123456789', 'g N')", value],
		["TO_TIMESTAMP('2024/02/29 47109123', 'uuuu/MM/dd A')", value],
		[
			"TO_TIMESTAMP('2024/02/29 13:05:09.123456789', 'uuuu/MM/dd HH:mm:ss.n')",
			value,
		],
		[
			"TO_TIMESTAMP('2024/02/29 13:05:09.123 123000000', 'uuuu/MM/dd HH:mm:ss.SSS n')",
			value,
		],
		[
			"TO_TIMESTAMP('2024/02/29 13:05:09.123 123456789', 'uuuu/MM/dd HH:mm:ss.SSS n')",
			null,
		],
		[
			"TO_TIMESTAMP('2024/02/29 47109123 47109123456789', 'uuuu/MM/dd A N')",
			value,
		],
		[
			"TO_TIMESTAMP('2024/02/29 47109124 47109123456789', 'uuuu/MM/dd A N')",
			null,
		],
		["TO_TIMESTAMP('2024/02/29 47109123 123456789', 'uuuu/MM/dd A n')", value],
		["TO_TIMESTAMP('2024/02/29 47109123 124000000', 'uuuu/MM/dd A n')", null],
		["TO_TIMESTAMP('2024/02/29 13:05 47109123', 'uuuu/MM/dd HH:mm A')", value],
		["TO_TIMESTAMP('2024/02/29 13:06 47109123', 'uuuu/MM/dd HH:mm A')", null],
		["TO_TIMESTAMP('2024/02/29 86400000', 'uuuu/MM/dd A')", null],
		["TO_TIMESTAMP('2024/02/29 86400000000000', 'uuuu/MM/dd N')", null],
		["TO_TIMESTAMP('2024/02/29 1000000000', 'uuuu/MM/dd n')", null],
		["TO_TIMESTAMP('-1 13:05:09', 'g HH:mm:ss')", date("1858-11-16T13:05:09")],
		[
			"TO_TIMESTAMP('2024/02/29 60369', 'uuuu/MM/dd g')",
			date("2024-02-29T00:00:00"),
		],
		["TO_TIMESTAMP('2024/02/29 60370', 'uuuu/MM/dd g')", null],
		["TO_TIMESTAMP('60369 60', 'g D')", date("2024-02-29T00:00:00")],
		["TO_TIMESTAMP('60369 61', 'g D')", null],
		["TO_TIMESTAMP('85370 224', 'g D')", date("2092-08-11T00:00:00")],
		["TO_TIMESTAMP('85370 224', 'g DD')", date("2092-08-11T00:00:00")],
		[
			"TO_TIMESTAMP('2024/02/29 3:45', 'uuuu/MM/dd h:mm')",
			date("2024-02-29T00:45:00"),
		],
		[
			"TO_TIMESTAMP('2024/02/29 0:45', 'uuuu/MM/dd h:mm')",
			date("2024-02-29T00:45:00"),
		],
		[
			"TO_TIMESTAMP('2024/02/29 0:45 2700000', 'uuuu/MM/dd k:mm A')",
			date("2024-02-29T00:45:00"),
		],
		["TO_TIMESTAMP('2024/02/29 24 0', 'uuuu/MM/dd H A')", null],
		[
			"TO_TIMESTAMP('2024/02/29 24 0', 'uuuu/MM/dd k A')",
			date("2024-02-29T00:00:00"),
		],
		[
			"TO_TIMESTAMP('2024/02/29 24:00:00.000000001', 'uuuu/MM/dd HH:mm:ss.SSSSSSSSS')",
			null,
		],
	]);
});

test("timestamp patterns resolve standalone AM and PM periods", () => {
	for (const [inputHour, resultHour] of [
		[1, 6],
		[13, 18],
	]) {
		const period = formatSqlDateTime(
			new Date(Date.UTC(2024, 0, 1, inputHour)),
			"a",
		);
		assert.deepEqual(
			parseSqlTimestamp(period, "a"),
			new Date(Date.UTC(1970, 0, 1, resultHour)),
		);
	}
});

test("quarter names follow the Java locale data", () => {
	for (const [locale, expected] of [
		["en-US", ["1st quarter", "2nd quarter", "3rd quarter", "4th quarter"]],
		["de-DE", ["1. Quartal", "2. Quartal", "3. Quartal", "4. Quartal"]],
		[
			"fr-FR",
			["1er trimestre", "2e trimestre", "3e trimestre", "4e trimestre"],
		],
		["ja-JP", ["第1四半期", "第2四半期", "第3四半期", "第4四半期"]],
		["pl-PL", ["I kwartał", "II kwartał", "III kwartał", "IV kwartał"]],
		["ar-EG", ["الربع الأول", "الربع الثاني", "الربع الثالث", "الربع الرابع"]],
	])
		assert.deepEqual(quarterNames(4, false, locale), expected, locale);
});

test("month names use the formatting and standalone contexts", () => {
	const value = date("2024-03-01T00:00:00");
	const month = (standalone) =>
		new Intl.DateTimeFormat(undefined, {
			calendar: "gregory",
			month: "long",
			...(standalone ? {} : { day: "numeric" }),
			timeZone: "UTC",
		})
			.formatToParts(value)
			.find((part) => part.type === "month").value;
	const formatted = month(false);
	const standalone = month(true);
	assert.equal(
		formatSqlDateTime(value, "MMMM LLLL"),
		`${formatted} ${standalone}`,
	);
	assert.equal(
		formatSqlDateTime(value, "MMMM", "simple-date-format"),
		standalone,
	);
	assert.equal(
		formatSqlDateTime(value, "MMMM yyyy", "simple-date-format"),
		`${formatted} 2024`,
	);
	assert.deepEqual(
		parseSqlTimestamp(`2024/${formatted}/01`, "yyyy/MMMM/dd"),
		value,
	);
	assert.deepEqual(
		parseSqlTimestamp(`2024/${standalone}/01`, "yyyy/LLLL/dd"),
		value,
	);
	assert.deepEqual(parseSqlDate(`2024/${formatted}/01`, "yyyy/MMMM/dd"), value);
});
