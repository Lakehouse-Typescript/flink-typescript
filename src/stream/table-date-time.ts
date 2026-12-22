import { TableQueryError } from "./table-query-error.js";

const millisecondsPerDay = 86_400_000;
type SqlTimestampUnit =
	| "YEAR"
	| "QUARTER"
	| "MONTH"
	| "WEEK"
	| "DAY"
	| "HOUR"
	| "MINUTE"
	| "SECOND";

const timestampUnits: ReadonlySet<string> = new Set([
	"YEAR",
	"QUARTER",
	"MONTH",
	"WEEK",
	"DAY",
	"HOUR",
	"MINUTE",
	"SECOND",
]);

function dateValue(value: unknown): Date {
	if (!(value instanceof Date) || !Number.isFinite(value.getTime()))
		throw new TableQueryError(
			"Date and time functions require a valid Date value",
		);
	return value;
}

function dayOfYear(date: Date): number {
	const start = new Date(date.getTime());
	start.setUTCHours(0, 0, 0, 0);
	start.setUTCMonth(0, 1);
	const current = new Date(date.getTime());
	current.setUTCHours(0, 0, 0, 0);
	return (
		Math.round((current.getTime() - start.getTime()) / millisecondsPerDay) + 1
	);
}

function isoWeekYear(date: Date): number {
	const day = date.getUTCDay() || 7;
	const thursday = new Date(date.getTime());
	thursday.setUTCDate(date.getUTCDate() + 4 - day);
	return thursday.getUTCFullYear();
}

function isoWeek(date: Date): number {
	const year = isoWeekYear(date);
	const firstThursday = new Date(date.getTime());
	firstThursday.setUTCFullYear(year, 0, 4);
	firstThursday.setUTCHours(0, 0, 0, 0);
	firstThursday.setUTCDate(
		firstThursday.getUTCDate() + 4 - (firstThursday.getUTCDay() || 7),
	);
	const thursday = new Date(date.getTime());
	thursday.setUTCDate(date.getUTCDate() + 4 - (date.getUTCDay() || 7));
	return (
		1 +
		Math.round(
			(thursday.getTime() - firstThursday.getTime()) / (7 * millisecondsPerDay),
		)
	);
}

const dateParts = new Set([
	"MILLENNIUM",
	"CENTURY",
	"DECADE",
	"YEAR",
	"ISOYEAR",
	"QUARTER",
	"MONTH",
	"WEEK",
	"DAY",
	"DAYOFMONTH",
	"DOY",
	"DAYOFYEAR",
	"DOW",
	"DAYOFWEEK",
	"ISODOW",
	"HOUR",
	"MINUTE",
	"SECOND",
	"MILLISECOND",
	"MICROSECOND",
	"NANOSECOND",
	"EPOCH",
]);

function datePartName(unit: string): string {
	return unit
		.toUpperCase()
		.replace(/^SQL_TSI_/u, "")
		.replace(/S$/u, "");
}

export function sqlTimestampUnit(unit: string): SqlTimestampUnit | undefined {
	const field = datePartName(unit);
	return timestampUnits.has(field) ? (field as SqlTimestampUnit) : undefined;
}

function timestampUnitMilliseconds(unit: SqlTimestampUnit): number {
	switch (unit) {
		case "WEEK":
			return 7 * millisecondsPerDay;
		case "DAY":
			return millisecondsPerDay;
		case "HOUR":
			return 3_600_000;
		case "MINUTE":
			return 60_000;
		case "SECOND":
			return 1000;
		default:
			throw new TableQueryError("Calendar units do not have a fixed duration");
	}
}

function timestampInterval(value: unknown): number {
	if (typeof value === "bigint") {
		if (
			value > BigInt(Number.MAX_SAFE_INTEGER) ||
			value < BigInt(Number.MIN_SAFE_INTEGER)
		)
			throw new TableQueryError("Timestamp interval must be a safe integer");
		return Number(value);
	}
	if (typeof value !== "number" || !Number.isSafeInteger(value))
		throw new TableQueryError("Timestamp interval must be a safe integer");
	return value;
}

function timestampResult(date: Date): Date {
	if (!Number.isFinite(date.getTime()))
		throw new TableQueryError(
			"Timestamp result is outside the supported range",
		);
	return date;
}

function daysInMonth(year: number, month: number): number {
	if (month === 1)
		return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 29 : 28;
	return [3, 5, 8, 10].includes(month) ? 30 : 31;
}

function addCalendarMonths(date: Date, count: number): Date {
	if (count === 0) return new Date(date.getTime());
	const monthIndex = date.getUTCFullYear() * 12 + date.getUTCMonth() + count;
	if (!Number.isSafeInteger(monthIndex)) return new Date(Number.NaN);
	const year = Math.floor(monthIndex / 12);
	const month = monthIndex - year * 12;
	const result = new Date(date.getTime());
	result.setUTCDate(1);
	result.setUTCFullYear(
		year,
		month,
		Math.min(date.getUTCDate(), daysInMonth(year, month)),
	);
	return timestampResult(result);
}

/** Adds an integer Flink SQL time interval to a UTC JavaScript Date. */
export function addSqlTimestamp(
	unit: string,
	interval: unknown,
	value: unknown,
): Date {
	const date = dateValue(value);
	const count = timestampInterval(interval);
	const field = sqlTimestampUnit(unit);
	if (!field) throw new TableQueryError(`Unsupported timestamp unit ${unit}`);
	if (field === "YEAR" || field === "QUARTER" || field === "MONTH") {
		const months =
			count * (field === "YEAR" ? 12 : field === "QUARTER" ? 3 : 1);
		return addCalendarMonths(date, months);
	}
	return timestampResult(
		new Date(date.getTime() + count * timestampUnitMilliseconds(field)),
	);
}

function calendarDaysInMonths(later: Date, earlier: Date): number {
	if (later.getTime() < earlier.getTime())
		return -calendarDaysInMonths(earlier, later);
	const months =
		(later.getUTCFullYear() - earlier.getUTCFullYear()) * 12 +
		later.getUTCMonth() -
		earlier.getUTCMonth();
	return addCalendarMonths(earlier, months).getTime() > later.getTime()
		? months - 1
		: months;
}

function calendarMonthsBetween(first: Date, second: Date): number {
	const firstDay =
		Math.floor(first.getTime() / millisecondsPerDay) * millisecondsPerDay;
	const secondDay =
		Math.floor(second.getTime() / millisecondsPerDay) * millisecondsPerDay;
	const start = new Date(secondDay);
	let months = calendarDaysInMonths(new Date(firstDay), start);
	if (
		addCalendarMonths(start, months).getTime() === firstDay &&
		first.getTime() - firstDay < second.getTime() - secondDay
	)
		months--;
	return months;
}

/** Returns whole signed Flink SQL time units between two UTC JavaScript Dates. */
export function diffSqlTimestamp(
	unit: string,
	firstValue: unknown,
	secondValue: unknown,
): number {
	const first = dateValue(firstValue);
	const second = dateValue(secondValue);
	const field = sqlTimestampUnit(unit);
	if (!field) throw new TableQueryError(`Unsupported timestamp unit ${unit}`);
	if (field === "YEAR" || field === "QUARTER" || field === "MONTH") {
		const months = calendarMonthsBetween(second, first);
		return (
			Math.trunc(
				months / (field === "YEAR" ? 12 : field === "QUARTER" ? 3 : 1),
			) || 0
		);
	}
	return (
		Math.trunc(
			(second.getTime() - first.getTime()) / timestampUnitMilliseconds(field),
		) || 0
	);
}

export function isSqlDatePart(unit: string): boolean {
	return dateParts.has(datePartName(unit));
}

/** Extracts a Flink SQL date or time field from a UTC JavaScript Date. */
export function extractSqlDatePart(unit: string, value: unknown): number {
	const date = dateValue(value);
	const year = date.getUTCFullYear();
	const month = date.getUTCMonth() + 1;
	const day = date.getUTCDate();
	const weekday = date.getUTCDay();
	const seconds = date.getUTCSeconds();
	const milliseconds = date.getUTCMilliseconds();
	const field = datePartName(unit);
	switch (field) {
		case "MILLENNIUM":
			return Math.ceil(year / 1000);
		case "CENTURY":
			return Math.ceil(year / 100);
		case "DECADE":
			return Math.trunc(year / 10);
		case "YEAR":
			return year;
		case "ISOYEAR":
			return isoWeekYear(date);
		case "QUARTER":
			return Math.ceil(month / 3);
		case "MONTH":
			return month;
		case "WEEK":
			return isoWeek(date);
		case "DAY":
		case "DAYOFMONTH":
			return day;
		case "DOY":
		case "DAYOFYEAR":
			return dayOfYear(date);
		case "DOW":
		case "DAYOFWEEK":
			return weekday + 1;
		case "ISODOW":
			return weekday || 7;
		case "HOUR":
			return date.getUTCHours();
		case "MINUTE":
			return date.getUTCMinutes();
		case "SECOND":
			return seconds;
		case "MILLISECOND":
			return milliseconds;
		case "MICROSECOND":
			return milliseconds * 1000;
		case "NANOSECOND":
			return milliseconds * 1_000_000;
		case "EPOCH":
			return Math.trunc(date.getTime() / 1000);
		default:
			throw new TableQueryError(`Unsupported date or time field ${unit}`);
	}
}
