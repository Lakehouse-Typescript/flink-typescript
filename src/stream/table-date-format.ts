import { extractSqlDatePart } from "./table-date-time.js";
import { TableQueryError } from "./table-query-error.js";

interface PatternField {
	readonly kind: "field";
	readonly symbol: string;
	readonly width: number;
}

interface PatternLiteral {
	readonly kind: "literal";
	readonly value: string;
}

interface PatternOptional {
	readonly kind: "optional-start" | "optional-end";
}

type PatternToken = PatternField | PatternLiteral | PatternOptional;
type PatternMode = "simple-date-format" | "date-time-formatter";
const localizedFormatters = new Map<string, Intl.DateTimeFormat>();
const validatedTimeZones = new Map<string, boolean>();
let cachedLocaleWeekInfo: LocaleWeekInfo | undefined;

function localizedFormatter(
	key: string,
	options: Intl.DateTimeFormatOptions,
): Intl.DateTimeFormat {
	let formatter = localizedFormatters.get(key);
	if (!formatter) {
		formatter = new Intl.DateTimeFormat(undefined, options);
		localizedFormatters.set(key, formatter);
	}
	return formatter;
}

function daysInMonth(year: number, month: number): number {
	if (month === 2)
		return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 29 : 28;
	return [4, 6, 9, 11].includes(month) ? 30 : 31;
}

function utcDate(year: number, month: number, day: number): Date {
	const date = new Date(0);
	date.setUTCHours(0, 0, 0, 0);
	date.setUTCFullYear(year, month - 1, day);
	return date;
}

function firstWeekStart(year: number, info: LocaleWeekInfo): Date {
	const date = utcDate(year, 1, 1);
	const daysBefore = (date.getUTCDay() - (info.firstDay % 7) + 7) % 7;
	date.setUTCDate(date.getUTCDate() - daysBefore);
	if (7 - daysBefore < info.minimalDays) date.setUTCDate(date.getUTCDate() + 7);
	return date;
}

function localeWeekOfYear(
	date: Date,
	info: LocaleWeekInfo,
): { readonly year: number; readonly week: number } {
	const calendarYear = date.getUTCFullYear();
	const thisYearStart = firstWeekStart(calendarYear, info);
	let weekYear = calendarYear;
	let weekStart = thisYearStart;
	if (date.getTime() < thisYearStart.getTime()) {
		weekYear--;
		weekStart = firstWeekStart(weekYear, info);
	} else {
		const nextYearStart = firstWeekStart(calendarYear + 1, info);
		if (date.getTime() >= nextYearStart.getTime()) {
			weekYear++;
			weekStart = nextYearStart;
		}
	}
	return {
		year: weekYear,
		week: Math.floor((date.getTime() - weekStart.getTime()) / 604_800_000) + 1,
	};
}

function localeWeekOfMonth(date: Date, info: LocaleWeekInfo): number {
	const first = firstWeekOfMonthStart(
		date.getUTCFullYear(),
		date.getUTCMonth() + 1,
		info,
	);
	if (date.getTime() < first.getTime()) return 0;
	return Math.floor((date.getTime() - first.getTime()) / 604_800_000) + 1;
}

function firstWeekOfMonthStart(
	year: number,
	month: number,
	info: LocaleWeekInfo,
): Date {
	const first = utcDate(year, month, 1);
	const daysBefore = (first.getUTCDay() - (info.firstDay % 7) + 7) % 7;
	first.setUTCDate(first.getUTCDate() - daysBefore);
	if (7 - daysBefore < info.minimalDays)
		first.setUTCDate(first.getUTCDate() + 7);
	return first;
}

function dateFromLocaleWeek(
	weekStart: Date,
	week: number,
	weekday: number,
	info: LocaleWeekInfo,
): Date {
	const date = new Date(weekStart.getTime());
	const weekdayOffset = (weekday - (info.firstDay % 7) + 7) % 7;
	date.setUTCDate(date.getUTCDate() + (week - 1) * 7 + weekdayOffset);
	return date;
}

function patternTokens(pattern: string, mode: PatternMode): PatternToken[] {
	const tokens: PatternToken[] = [];
	let literal = "";
	let index = 0;
	let quoted = false;
	while (index < pattern.length) {
		const char = pattern[index]!;
		if (char === "'") {
			if (pattern[index + 1] === "'") {
				literal += "'";
				index += 2;
				continue;
			}
			quoted = !quoted;
			index++;
			continue;
		}
		if (!quoted && mode === "date-time-formatter" && char === "[") {
			if (literal) tokens.push({ kind: "literal", value: literal });
			literal = "";
			tokens.push({ kind: "optional-start" });
			index++;
			continue;
		}
		if (!quoted && mode === "date-time-formatter" && char === "]") {
			if (literal) tokens.push({ kind: "literal", value: literal });
			literal = "";
			tokens.push({ kind: "optional-end" });
			index++;
			continue;
		}
		if (!quoted && /[A-Za-z]/u.test(char)) {
			if (literal) tokens.push({ kind: "literal", value: literal });
			literal = "";
			let end = index + 1;
			while (pattern[end] === char) end++;
			tokens.push({ kind: "field", symbol: char, width: end - index });
			index = end;
			continue;
		}
		literal += char;
		index++;
	}
	if (quoted) throw new TableQueryError("Unclosed quote in date format");
	if (literal) tokens.push({ kind: "literal", value: literal });
	return tokens;
}

function dateValue(value: unknown): Date {
	if (!(value instanceof Date) || !Number.isFinite(value.getTime()))
		throw new TableQueryError(
			"Date and time functions require a valid Date value",
		);
	return value;
}

function number(value: number, width: number): string {
	return String(value).padStart(width, "0");
}

function localMonthName(date: Date, width: number): string {
	return localizedFormatter(`month-${width === 3 ? "short" : "long"}`, {
		month: width === 3 ? "short" : "long",
		timeZone: "UTC",
	}).format(date);
}

function narrowMonthName(date: Date): string {
	return localizedFormatter("month-narrow", {
		month: "narrow",
		timeZone: "UTC",
	}).format(date);
}

function localWeekdayName(date: Date, width: number): string {
	return localizedFormatter(`weekday-${width <= 3 ? "short" : "long"}`, {
		weekday: width <= 3 ? "short" : "long",
		timeZone: "UTC",
	}).format(date);
}

function narrowWeekdayName(date: Date): string {
	return localizedFormatter("weekday-narrow", {
		weekday: "narrow",
		timeZone: "UTC",
	}).format(date);
}

function dayPeriod(date: Date): string {
	return (
		localizedFormatter("day-period", {
			dayPeriod: "short",
			hour: "numeric",
			hourCycle: "h12",
			timeZone: "UTC",
		})
			.formatToParts(date)
			.find((part) => part.type === "dayPeriod")?.value ??
		(date.getUTCHours() < 12 ? "AM" : "PM")
	);
}

function localEraName(year: number, width: number): string {
	const style = width <= 3 ? "short" : width === 4 ? "long" : "narrow";
	return (
		localizedFormatter(`era-${style}`, { era: style, timeZone: "UTC" })
			.formatToParts(utcDate(year, 1, 1))
			.find((part) => part.type === "era")?.value ?? (year <= 0 ? "BC" : "AD")
	);
}

function parsedEra(text: string, mode: PatternMode): "BC" | "AD" | undefined {
	for (const [year, era] of [
		[1, "AD"],
		[0, "BC"],
	] as const) {
		for (const width of [3, 4, 5]) {
			if (localeTextMatches(localEraName(year, width), text, mode)) return era;
		}
	}
	return undefined;
}

function formatField(date: Date, field: PatternField): string {
	const { symbol, width } = field;
	const year = date.getUTCFullYear();
	const month = date.getUTCMonth() + 1;
	const day = date.getUTCDate();
	const weekday = date.getUTCDay();
	const hour = date.getUTCHours();
	switch (symbol) {
		case "G":
			return localEraName(year, width);
		case "y":
		case "Y": {
			const value =
				symbol === "Y" ? localeWeekOfYear(date, localeWeekInfo()).year : year;
			const eraYear = symbol === "y" && value <= 0 ? 1 - value : value;
			return number(
				width === 2 ? eraYear % 100 : eraYear,
				width === 2 ? 2 : width,
			);
		}
		case "M":
		case "L":
			return width <= 2 ? number(month, width) : localMonthName(date, width);
		case "w":
			return number(localeWeekOfYear(date, localeWeekInfo()).week, width);
		case "W":
			return number(localeWeekOfMonth(date, localeWeekInfo()), width);
		case "F":
			return number(Math.ceil(day / 7), width);
		case "D":
			return number(extractSqlDatePart("DOY", date), width);
		case "d":
			return number(day, width);
		case "E":
			return localWeekdayName(date, width);
		case "u":
			return number(weekday || 7, width);
		case "a":
			return dayPeriod(date);
		case "H":
			return number(hour, width);
		case "k":
			return number(hour || 24, width);
		case "K":
			return number(hour % 12, width);
		case "h":
			return number(hour % 12 || 12, width);
		case "m":
			return number(date.getUTCMinutes(), width);
		case "s":
			return number(date.getUTCSeconds(), width);
		case "S":
			return number(date.getUTCMilliseconds(), width);
		case "z":
			return "UTC";
		case "Z":
			return "+0000";
		case "X":
			if (width > 3) throw new TableQueryError("Invalid X pattern width");
			return "Z";
		default:
			throw new TableQueryError(`Unsupported date format field ${symbol}`);
	}
}

/** Formats a UTC JavaScript Date with Flink SQL DATE_FORMAT patterns. */
export function formatSqlDateTime(value: unknown, pattern: string): string {
	const date = dateValue(value);
	return patternTokens(pattern, "simple-date-format")
		.map((token) =>
			token.kind === "literal"
				? token.value
				: token.kind === "field"
					? formatField(date, token)
					: "",
		)
		.join("");
}

function regexEscape(value: string): string {
	return value.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
}

function fieldPattern(field: PatternField, mode: PatternMode): string {
	const { symbol, width } = field;
	if (mode === "simple-date-format") {
		switch (symbol) {
			case "G":
			case "a":
			case "E":
				return "[^\\d]+?";
			case "z":
				return "[A-Za-z][A-Za-z0-9_ /:+-]*?";
			case "M":
			case "L":
				return width >= 3 ? "[^\\d]+?" : "\\d{1,2}";
			case "X":
			case "Z":
				return "(?:Z|GMT[+-]\\d{1,2}:?\\d{2}|[+-]\\d{2}(?::?\\d{2})?)";
			case "y":
			case "Y":
			case "w":
			case "W":
			case "D":
			case "d":
			case "F":
			case "u":
			case "H":
			case "k":
			case "K":
			case "h":
			case "m":
			case "s":
			case "S":
				return "[+-]?\\d{1,9}";
			default:
				throw new TableQueryError(`Unsupported date format field ${symbol}`);
		}
	}
	switch (symbol) {
		case "G":
		case "a":
		case "E":
			return "[^\\d]+?";
		case "z":
			if (width > 4)
				throw new TableQueryError("Invalid zone name pattern width");
			return "[A-Za-z][A-Za-z0-9_ /:+-]*?";
		case "M":
		case "L":
			if (width > 5) throw new TableQueryError("Invalid month pattern width");
			return width >= 3 ? "[^\\d]+?" : width === 1 ? "\\d{1,2}" : "\\d{2}";
		case "X":
		case "x":
		case "Z":
			if (width > 5) throw new TableQueryError("Invalid offset pattern width");
			return "(?:Z|[+-]\\d{2}(?::?\\d{2})?(?::?\\d{2})?)";
		case "O":
			if (width !== 1 && width !== 4)
				throw new TableQueryError("Invalid localized offset pattern width");
			return "GMT(?:[+-]\\d{1,2}(?::?\\d{2})?)?";
		case "v":
			if (width !== 1 && width !== 4)
				throw new TableQueryError("Invalid zone name pattern width");
			return "[A-Za-z][A-Za-z0-9_ /:+-]*?";
		case "V":
			if (width !== 2)
				throw new TableQueryError("Invalid zone ID pattern width");
			return "(?:Z|[A-Za-z][A-Za-z0-9._+~/:-]*)";
		case "y":
		case "Y":
		case "u":
			if (width === 1) return "[+-]?\\d{1,9}";
			return symbol === "u" && width >= 4
				? `[+-]?\\d{${width},9}`
				: `\\d{${width}}`;
		case "d":
		case "D":
		case "H":
		case "k":
		case "K":
		case "h":
		case "m":
		case "s":
			return width === 1 ? "\\d{1,2}" : `\\d{${width}}`;
		case "w":
			if (width > 2) throw new TableQueryError("Invalid week pattern width");
			return width === 1 ? "\\d{1,2}" : "\\d{2}";
		case "W":
			if (width !== 1)
				throw new TableQueryError("Invalid week-of-month pattern width");
			return "\\d";
		case "F":
			if (width !== 1)
				throw new TableQueryError(
					"Invalid aligned-week-of-month pattern width",
				);
			return "\\d";
		case "S":
			if (width > 9)
				throw new TableQueryError("Invalid fraction pattern width");
			return `\\d{${width}}`;
		case "e":
		case "c":
			return width <= 2 ? "\\d{1,2}" : "[^\\d]+?";
		default:
			throw new TableQueryError(`Unsupported timestamp format field ${symbol}`);
	}
}

function localeTextMatches(
	localized: string,
	text: string,
	mode: PatternMode,
): boolean {
	return mode === "date-time-formatter"
		? localized === text
		: localized.toLocaleLowerCase() === text.toLocaleLowerCase();
}

function monthNumber(text: string, mode: PatternMode): number | undefined {
	for (let month = 0; month < 12; month++) {
		const date = new Date(Date.UTC(2000, month, 1));
		for (const width of [3, 4]) {
			const name = localMonthName(date, width);
			if (localeTextMatches(name, text, mode)) return month + 1;
		}
		if (localeTextMatches(narrowMonthName(date), text, mode)) return month + 1;
	}
	return undefined;
}

function weekdayNumber(text: string, mode: PatternMode): number | undefined {
	for (let weekday = 0; weekday < 7; weekday++) {
		const date = new Date(Date.UTC(2024, 0, 7 + weekday));
		for (const width of [3, 4]) {
			const name = localWeekdayName(date, width);
			if (localeTextMatches(name, text, mode)) return weekday;
		}
		if (localeTextMatches(narrowWeekdayName(date), text, mode)) return weekday;
	}
	return undefined;
}

interface LocaleWeekInfo {
	readonly firstDay: number;
	readonly minimalDays: number;
}

function localeWeekInfo(): LocaleWeekInfo {
	if (cachedLocaleWeekInfo) return cachedLocaleWeekInfo;
	const locale = new Intl.Locale(
		new Intl.DateTimeFormat().resolvedOptions().locale,
	) as Intl.Locale & {
		getWeekInfo?: () => LocaleWeekInfo;
		weekInfo?: LocaleWeekInfo;
	};
	const info = locale.getWeekInfo?.() ??
		locale.weekInfo ?? { firstDay: 1, minimalDays: 4 };
	cachedLocaleWeekInfo = info;
	return info;
}

function parsedDayPeriod(
	text: string,
	mode: PatternMode,
): "am" | "pm" | undefined {
	const morning = dayPeriod(new Date(Date.UTC(2000, 0, 1, 1)));
	const evening = dayPeriod(new Date(Date.UTC(2000, 0, 1, 13)));
	if (localeTextMatches(morning, text, mode)) return "am";
	if (localeTextMatches(evening, text, mode)) return "pm";
	return undefined;
}

function timezoneOffset(text: string, mode: PatternMode): number | undefined {
	const named: Readonly<Record<string, number>> = {
		UTC: 0,
		GMT: 0,
		UT: 0,
		Z: 0,
		PST: -480,
		"Pacific Standard Time": -480,
		PDT: -420,
		"Pacific Daylight Time": -420,
		MST: -420,
		"Mountain Standard Time": -420,
		MDT: -360,
		"Mountain Daylight Time": -360,
		CST: -360,
		"Central Standard Time": -360,
		CDT: -300,
		"Central Daylight Time": -300,
		EST: -300,
		"Eastern Standard Time": -300,
		EDT: -240,
		"Eastern Daylight Time": -240,
		CET: 60,
		"Central European Standard Time": 60,
		CEST: 120,
		"Central European Summer Time": 120,
		EET: 120,
		"Eastern European Standard Time": 120,
		EEST: 180,
		"Eastern European Summer Time": 180,
		JST: 540,
		KST: 540,
		AEST: 600,
		AEDT: 660,
		ACST: 570,
		ACDT: 630,
		AWST: 480,
		NZST: 720,
		NZDT: 780,
	};
	for (const [name, offset] of Object.entries(named))
		if (localeTextMatches(name, text, mode)) return offset;
	const match = new RegExp(
		"^(?:(?:GMT|UTC|UT))?([+-])(\\d{1,2})(?::?(\\d{2}))?(?::?(\\d{2}))?$",
		mode === "date-time-formatter" ? "u" : "iu",
	).exec(text);
	if (!match) return undefined;
	const hours = Number(match[2]);
	const minutes = Number(match[3] ?? 0);
	const seconds = Number(match[4] ?? 0);
	if (hours > 23 || minutes > 59 || seconds > 59) return undefined;
	const offsetMinutes = hours * 60 + minutes + seconds / 60;
	return (match[1] === "+" ? 1 : -1) * offsetMinutes;
}

function validZoneId(text: string, mode: PatternMode): boolean {
	if (timezoneOffset(text, mode) !== undefined) return true;
	const cached = validatedTimeZones.get(text);
	if (cached !== undefined) return cached;
	let valid = true;
	try {
		new Intl.DateTimeFormat(undefined, { timeZone: text });
	} catch (error) {
		if (!(error instanceof RangeError)) throw error;
		valid = false;
	}
	if (validatedTimeZones.size >= 256) {
		const oldest = validatedTimeZones.keys().next().value;
		if (oldest !== undefined) validatedTimeZones.delete(oldest);
	}
	validatedTimeZones.set(text, valid);
	return valid;
}

interface ParsedComponents {
	year: number;
	yearText: string | undefined;
	weekYear: number | undefined;
	weekYearText: string | undefined;
	weekOfYear: number | undefined;
	weekOfMonth: number | undefined;
	weekdayInMonth: number | undefined;
	alignedWeekOfMonth: number | undefined;
	month: number;
	day: number;
	dayOfYear: number | undefined;
	hour: number;
	hourMode: string;
	minute: number;
	second: number;
	milliseconds: number;
	period: "am" | "pm" | undefined;
	parsedWeekday: number | undefined;
	era: string;
	offset: number;
}

function parseComponents(
	values: ReadonlyMap<string, string>,
	mode: PatternMode,
): ParsedComponents | undefined {
	const components: ParsedComponents = {
		year: 1970,
		yearText: undefined,
		weekYear: undefined,
		weekYearText: undefined,
		weekOfYear: undefined,
		weekOfMonth: undefined,
		weekdayInMonth: undefined,
		alignedWeekOfMonth: undefined,
		month: 1,
		day: 1,
		dayOfYear: undefined,
		hour: 0,
		hourMode: "H",
		minute: 0,
		second: 0,
		milliseconds: 0,
		period: undefined,
		parsedWeekday: undefined,
		era: "AD",
		offset: 0,
	};
	for (const [key, value] of values) {
		const symbol = key[0]!;
		switch (symbol) {
			case "y":
				components.year = Number(value);
				components.yearText = value;
				break;
			case "Y":
				components.weekYear = Number(value);
				components.weekYearText = value;
				break;
			case "u":
				if (mode === "simple-date-format")
					components.parsedWeekday = Number(value) % 7 || 0;
				else {
					components.year = Number(value);
					components.yearText = value;
				}
				break;
			case "M":
			case "L": {
				const parsed = Number(value);
				if (Number.isNaN(parsed)) {
					const namedMonth = monthNumber(value, mode);
					if (namedMonth === undefined) return undefined;
					components.month = namedMonth;
				} else components.month = parsed;
				break;
			}
			case "D":
				components.dayOfYear = Number(value);
				break;
			case "w":
				components.weekOfYear = Number(value);
				break;
			case "W":
				components.weekOfMonth = Number(value);
				break;
			case "F":
				if (mode === "simple-date-format")
					components.weekdayInMonth = Number(value);
				else components.alignedWeekOfMonth = Number(value);
				break;
			case "d":
				components.day = Number(value);
				break;
			case "H":
			case "h":
			case "k":
			case "K":
				components.hour = Number(value);
				components.hourMode = symbol;
				break;
			case "m":
				components.minute = Number(value);
				break;
			case "s":
				components.second = Number(value);
				break;
			case "S":
				components.milliseconds =
					mode === "simple-date-format"
						? Number(value)
						: Number(value.padEnd(3, "0").slice(0, 3));
				break;
			case "a":
				components.period = parsedDayPeriod(value, mode);
				if (components.period === undefined) return undefined;
				break;
			case "G": {
				const parsed = parsedEra(value, mode);
				if (parsed === undefined) return undefined;
				components.era = parsed;
				break;
			}
			case "X":
			case "x":
			case "Z":
			case "O": {
				const offset = timezoneOffset(value, mode);
				if (offset === undefined) return undefined;
				components.offset = offset;
				break;
			}
			case "z":
			case "v": {
				const offset = timezoneOffset(value, mode);
				if (offset !== undefined) components.offset = offset;
				else if (mode !== "date-time-formatter" || !validZoneId(value, mode))
					return undefined;
				break;
			}
			case "V":
				if (!validZoneId(value, mode)) return undefined;
				break;
			case "E": {
				const weekday = weekdayNumber(value, mode);
				if (weekday === undefined) return undefined;
				components.parsedWeekday = weekday;
				break;
			}
			case "e":
			case "c": {
				const weekday = Number.isNaN(Number(value))
					? weekdayNumber(value, mode)
					: (localeWeekInfo().firstDay + Number(value) - 1) % 7;
				if (weekday === undefined) return undefined;
				components.parsedWeekday = weekday;
				break;
			}
		}
	}
	return components;
}

function createParsedDate(
	values: ReadonlyMap<string, string>,
	mode: PatternMode,
): Date | undefined {
	const components = parseComponents(values, mode);
	if (!components) return undefined;
	let {
		year,
		weekYear,
		weekOfYear,
		weekOfMonth,
		weekdayInMonth,
		alignedWeekOfMonth,
		month,
		day,
		dayOfYear,
		hour,
		hourMode,
		minute,
		second,
		milliseconds,
		period,
		parsedWeekday,
		offset,
	} = components;
	const resolvedYears = resolveParsedYears(components, mode);
	year = resolvedYears.year;
	weekYear = resolvedYears.weekYear;
	if (dayOfYear !== undefined) {
		const yearLength =
			year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 366 : 365;
		if (
			mode === "date-time-formatter" &&
			(dayOfYear < 1 || dayOfYear > yearLength)
		)
			return undefined;
		month = 1;
		day = dayOfYear;
	}
	if (weekdayInMonth !== undefined) {
		if (values.has("d") || dayOfYear !== undefined) {
			if (Math.ceil(day / 7) !== weekdayInMonth) return undefined;
			if (
				parsedWeekday !== undefined &&
				utcDate(year, month, day).getUTCDay() !== parsedWeekday
			)
				return undefined;
		} else {
			const first = utcDate(year, month, 1);
			const weekday = parsedWeekday ?? first.getUTCDay();
			day =
				1 + ((weekday - first.getUTCDay() + 7) % 7) + (weekdayInMonth - 1) * 7;
		}
	}
	if (alignedWeekOfMonth !== undefined) {
		if (
			alignedWeekOfMonth < 1 ||
			alignedWeekOfMonth > 5 ||
			!values.has("d") ||
			Math.ceil(day / 7) !== alignedWeekOfMonth
		)
			return undefined;
	}
	let weekDate: Date | undefined;
	const hasCalendarYear =
		values.has("y") || (mode === "date-time-formatter" && values.has("u"));
	const hasCalendarMonth = values.has("M") || values.has("L");
	const weekInfo = localeWeekInfo();
	if (
		parsedWeekday !== undefined &&
		weekOfYear !== undefined &&
		(weekYear !== undefined || hasCalendarYear)
	) {
		if (mode === "date-time-formatter" && (weekOfYear < 1 || weekOfYear > 53))
			return undefined;
		weekDate = dateFromLocaleWeek(
			firstWeekStart(weekYear ?? year, weekInfo),
			weekOfYear,
			parsedWeekday,
			weekInfo,
		);
	} else if (
		parsedWeekday !== undefined &&
		weekOfMonth !== undefined &&
		hasCalendarMonth
	) {
		if (mode === "date-time-formatter" && (weekOfMonth < 0 || weekOfMonth > 6))
			return undefined;
		weekDate = dateFromLocaleWeek(
			firstWeekOfMonthStart(year, month, weekInfo),
			weekOfMonth,
			parsedWeekday,
			weekInfo,
		);
		if (
			mode === "date-time-formatter" &&
			(weekDate.getUTCFullYear() !== year ||
				weekDate.getUTCMonth() + 1 !== month ||
				localeWeekOfMonth(weekDate, weekInfo) !== weekOfMonth)
		)
			return undefined;
	}
	if (mode === "date-time-formatter") {
		if (month < 1 || month > 12 || day < 1 || day > 31) return undefined;
		const lastDay = new Date(0);
		lastDay.setUTCFullYear(year, month, 0);
		day = Math.min(day, lastDay.getUTCDate());
		if (minute < 0 || minute > 59 || second < 0 || second > 59)
			return undefined;
		if (hourMode === "H" && (hour < 0 || hour > 23)) return undefined;
		if (hourMode === "k" && (hour < 1 || hour > 24)) return undefined;
		if (hourMode === "h" && (hour < 1 || hour > 12)) return undefined;
		if (hourMode === "K" && (hour < 0 || hour > 11)) return undefined;
	}
	if (hourMode === "k" && hour === 24) {
		hour = 0;
		day++;
	}
	if (hourMode === "h") hour %= 12;
	if (hourMode === "K") hour %= 12;
	if (period === "pm" && (hourMode === "h" || hourMode === "K")) hour += 12;
	const date = new Date(0);
	date.setUTCHours(0, 0, 0, 0);
	date.setUTCFullYear(year, month - 1, day);
	if (weekDate) {
		date.setUTCFullYear(
			weekDate.getUTCFullYear(),
			weekDate.getUTCMonth(),
			weekDate.getUTCDate(),
		);
	}
	date.setUTCHours(hour, minute, second, milliseconds);
	if (mode === "simple-date-format" && offset)
		date.setTime(date.getTime() - offset * 60_000);
	if (!Number.isFinite(date.getTime())) return undefined;
	if (
		mode === "date-time-formatter" &&
		parsedWeekday !== undefined &&
		date.getUTCDay() !== parsedWeekday
	)
		return undefined;
	return date;
}

function resolveParsedYears(
	components: Pick<
		ParsedComponents,
		"year" | "yearText" | "weekYear" | "weekYearText" | "era"
	>,
	mode: PatternMode,
): { year: number; weekYear: number | undefined } {
	let { year, weekYear } = components;
	if (components.yearText?.length === 2) {
		if (mode === "date-time-formatter") year += 2000;
		else {
			const start = new Date().getUTCFullYear() - 80;
			const startCentury = Math.floor(start / 100) * 100;
			year += startCentury;
			if (year < start) year += 100;
		}
	}
	if (components.weekYearText?.length === 2) {
		if (mode === "date-time-formatter") weekYear = (weekYear ?? 0) + 2000;
		else {
			const start = new Date().getUTCFullYear() - 80;
			const startCentury = Math.floor(start / 100) * 100;
			weekYear = (weekYear ?? 0) + startCentury;
			if (weekYear < start) weekYear += 100;
		}
	}
	if (components.era === "BC" && year > 0) year = 1 - year;
	if (components.era === "BC" && weekYear !== undefined && weekYear > 0)
		weekYear = 1 - weekYear;
	return { year, weekYear };
}

function parsePattern(
	value: string,
	pattern: string,
	mode: PatternMode,
): Date | undefined {
	const tokens = patternTokens(pattern, mode);
	let source = "^";
	const fields: { readonly token: PatternField; readonly key: string }[] = [];
	for (const [index, token] of tokens.entries()) {
		if (token.kind === "literal") source += regexEscape(token.value);
		else if (token.kind === "optional-start") source += "(?:";
		else if (token.kind === "optional-end") source += ")?";
		else if (token.kind === "field") {
			const key = `f${index}`;
			source += `(?<${key}>${fieldPattern(token, mode)})`;
			fields.push({ token, key });
		}
	}
	if (mode === "date-time-formatter") source += "$";
	let match: RegExpExecArray | null;
	try {
		match = new RegExp(source, "u").exec(value);
	} catch (error) {
		if (error instanceof SyntaxError)
			throw new TableQueryError("Invalid date or timestamp format");
		throw error;
	}
	if (!match?.groups) return undefined;
	const values = new Map<string, string>();
	for (const { token, key } of fields) {
		const fieldValue = match.groups[key];
		if (fieldValue !== undefined) values.set(token.symbol, fieldValue);
	}
	return createParsedDate(values, mode);
}

function defaultTimestamp(value: string): Date | undefined {
	const match =
		/^\s*(\d{4})-(\d{1,2})-(\d{1,2})(?:\s+(\d{1,2})(?::(\d{1,2}))?(?::(\d{1,2}))?(?:\.(\d{1,9}))?)?\s*$/u.exec(
			value,
		);
	if (!match) return undefined;
	const values = new Map<string, string>();
	for (const [index, field] of ["y", "M", "d", "H", "m", "s", "S"].entries())
		if (match[index + 1] !== undefined) values.set(field!, match[index + 1]!);
	if (values.has("S")) {
		const fraction = values.get("S")!;
		values.set("S", fraction.padEnd(3, "0").slice(0, 3));
	}
	return createParsedDate(values, "date-time-formatter");
}

function defaultDate(value: string): Date | undefined {
	const match = /^\s*(\d{1,9})(?:-(\d{1,2})(?:-(\d{1,2}))?)?(?:\s.*)?$/u.exec(
		value,
	);
	if (!match) return undefined;
	const year = Number(match[1]);
	const month = Number(match[2] ?? 1);
	const day = Number(match[3] ?? 1);
	if (
		!Number.isSafeInteger(year) ||
		year > 9999 ||
		month < 1 ||
		month > 12 ||
		day < 1 ||
		day > daysInMonth(year, month)
	)
		return undefined;
	const date = new Date(0);
	date.setUTCFullYear(year, month - 1, day);
	date.setUTCHours(0, 0, 0, 0);
	return Number.isFinite(date.getTime()) ? date : undefined;
}

/** Parses a string to a UTC JavaScript Date using Flink SQL TO_DATE rules. */
export function parseSqlDate(value: string, pattern?: string): Date | null {
	const date =
		pattern === undefined
			? defaultDate(value)
			: parsePattern(value, pattern, "simple-date-format");
	if (!date) return null;
	date.setUTCHours(0, 0, 0, 0);
	return date;
}

/** Parses a string to a UTC JavaScript Date using Flink SQL TO_TIMESTAMP rules. */
export function parseSqlTimestamp(
	value: string,
	pattern?: string,
): Date | null {
	if (pattern === undefined) return defaultTimestamp(value) ?? null;
	try {
		return (
			parsePattern(value, pattern, "date-time-formatter") ??
			defaultTimestamp(value) ??
			null
		);
	} catch (error) {
		if (error instanceof TableQueryError) return null;
		throw error;
	}
}
