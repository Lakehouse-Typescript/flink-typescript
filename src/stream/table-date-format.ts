import { parseQuarterName, quarterNames } from "./table-date-quarter.js";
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
const localizedMonthNames = new Map<string, readonly string[]>();
const validatedTimeZones = new Map<string, boolean>();
let cachedLocaleWeekInfo: LocaleWeekInfo | undefined;

function localizedFormatter(
	key: string,
	options: Intl.DateTimeFormatOptions,
): Intl.DateTimeFormat {
	let formatter = localizedFormatters.get(key);
	if (!formatter) {
		formatter = new Intl.DateTimeFormat(undefined, {
			calendar: "gregory",
			...options,
		});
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
		if (!quoted && mode === "date-time-formatter" && "#{}".includes(char))
			throw new TableQueryError(`Reserved timestamp format character ${char}`);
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

function localMonthName(
	date: Date,
	width: number,
	standalone: boolean,
): string {
	const style = width === 3 ? "short" : width === 4 ? "long" : "narrow";
	return (
		localizedFormatter(`month-${style}-${standalone}`, {
			month: style,
			...(standalone ? {} : { day: "numeric" as const }),
			timeZone: "UTC",
		})
			.formatToParts(date)
			.find((part) => part.type === "month")?.value ?? ""
	);
}

function monthNames(width: number, standalone: boolean): readonly string[] {
	const key = `${width}:${standalone}`;
	let names = localizedMonthNames.get(key);
	if (!names) {
		names = Array.from({ length: 12 }, (_, month) =>
			localMonthName(new Date(Date.UTC(2000, month, 1)), width, standalone),
		);
		localizedMonthNames.set(key, names);
	}
	return names;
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
		localizedFormatter("am-pm", {
			hour: "numeric",
			hour12: true,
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

function formatField(
	date: Date,
	field: PatternField,
	mode: PatternMode,
	simpleStandaloneMonth: boolean,
): string {
	const { symbol, width } = field;
	const year = date.getUTCFullYear();
	const month = date.getUTCMonth() + 1;
	const day = date.getUTCDate();
	const weekday = date.getUTCDay();
	const hour = date.getUTCHours();
	if (mode === "date-time-formatter") {
		switch (symbol) {
			case "Q":
			case "q": {
				const quarter = Math.ceil(month / 3);
				return width <= 2
					? number(quarter, width)
					: quarterNames(width, symbol === "q")[quarter - 1]!;
			}
			case "u":
				return number(width === 2 ? Math.abs(year) % 100 : year, width);
			case "S":
				return `${number(date.getUTCMilliseconds(), 3)}000000`.slice(0, width);
			case "e":
			case "c":
				if (width <= 2)
					return number(
						((weekday - (localeWeekInfo().firstDay % 7) + 7) % 7) + 1,
						width,
					);
				return width === 5
					? narrowWeekdayName(date)
					: localWeekdayName(date, width === 4 ? 4 : 3);
			case "n":
				return number(date.getUTCMilliseconds() * 1_000_000, width);
			case "A":
			case "N": {
				const millis =
					((hour * 60 + date.getUTCMinutes()) * 60 + date.getUTCSeconds()) *
						1000 +
					date.getUTCMilliseconds();
				return number(symbol === "A" ? millis : millis * 1_000_000, width);
			}
			case "g": {
				const day = Math.floor(date.getTime() / 86_400_000) + 40_587;
				return day < 0 ? `-${number(-day, width)}` : number(day, width);
			}
		}
	}
	switch (symbol) {
		case "G":
			return localEraName(year, mode === "simple-date-format" ? 3 : width);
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
			return width <= 2
				? number(month, width)
				: localMonthName(
						date,
						mode === "simple-date-format" ? Math.min(width, 4) : width,
						symbol === "L" || simpleStandaloneMonth,
					);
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
			if (mode === "date-time-formatter" && width === 5)
				return narrowWeekdayName(date);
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
			return width < 4
				? "UTC"
				: (localizedFormatter("utc-long", {
						timeZone: "UTC",
						timeZoneName: "long",
					})
						.formatToParts(date)
						.find((part) => part.type === "timeZoneName")?.value ?? "UTC");
		case "Z":
			return "+0000";
		case "X":
			if (width > 3) throw new TableQueryError("Invalid X pattern width");
			return "Z";
		default:
			throw new TableQueryError(`Unsupported date format field ${symbol}`);
	}
}

const formatterWidths: Readonly<Record<string, readonly number[] | "numeric">> =
	{
		G: [1, 2, 3, 4, 5],
		M: [1, 2, 3, 4, 5],
		L: [1, 2, 3, 4, 5],
		Q: [1, 2, 3, 4, 5],
		q: [1, 2, 3, 4, 5],
		E: [1, 2, 3, 4, 5],
		e: [1, 2, 3, 4, 5],
		c: [1, 3, 4, 5],
		d: [1, 2],
		D: [1, 2, 3],
		w: [1, 2],
		W: [1],
		F: [1],
		H: [1, 2],
		k: [1, 2],
		K: [1, 2],
		h: [1, 2],
		m: [1, 2],
		s: [1, 2],
		a: [1],
		S: [1, 2, 3, 4, 5, 6, 7, 8, 9],
		x: [1, 2, 3, 4, 5],
		X: [1, 2, 3, 4, 5],
		Z: [1, 2, 3, 4, 5],
		z: [1, 2, 3, 4],
		v: [1, 4],
		V: [2],
		O: [1, 4],
		y: "numeric",
		u: "numeric",
		Y: "numeric",
		n: "numeric",
		N: "numeric",
		A: "numeric",
		g: "numeric",
	};

function validateFormatterField(field: PatternField): void {
	const widths = formatterWidths[field.symbol];
	if (
		!widths ||
		(widths === "numeric" ? field.width > 19 : !widths.includes(field.width))
	)
		throw new TableQueryError(
			`Invalid timestamp format field ${field.symbol.repeat(field.width)}`,
		);
}

/** Formats a UTC date with the formatter used for the corresponding SQL input. */
export function formatSqlDateTime(
	value: unknown,
	pattern: string,
	mode: PatternMode = "date-time-formatter",
): string {
	const date = dateValue(value);
	const frames = [{ text: "", supported: true }];
	let padding = 0;
	const tokens = patternTokens(pattern, mode);
	const simpleStandaloneMonth =
		mode === "simple-date-format" &&
		tokens.filter((token) => token.kind === "field").length === 1;
	for (const token of tokens) {
		if (padding && token.kind !== "field")
			throw new TableQueryError("Date format padding requires a field");
		const frame = frames.at(-1)!;
		if (token.kind === "literal") frame.text += token.value;
		else if (token.kind === "optional-start")
			frames.push({ text: "", supported: true });
		else if (token.kind === "optional-end") {
			if (frames.length === 1)
				throw new TableQueryError("Unmatched optional date format section");
			const section = frames.pop()!;
			if (section.supported) frames.at(-1)!.text += section.text;
		} else if (token.kind === "field") {
			if (mode === "date-time-formatter") {
				if (token.symbol === "p") {
					padding = token.width;
					continue;
				}
				validateFormatterField(token);
				if ("xXZzvVO".includes(token.symbol)) {
					if (frames.length === 1)
						throw new TableQueryError(
							`Timestamp has no zone field ${token.symbol}`,
						);
					frame.supported = false;
					padding = 0;
					continue;
				}
			}
			const formatted = formatField(date, token, mode, simpleStandaloneMonth);
			if (padding && formatted.length > padding)
				throw new TableQueryError(
					"Date format field exceeds its padding width",
				);
			frame.text += formatted.padStart(padding, " ");
			padding = 0;
		}
	}
	if (padding)
		throw new TableQueryError("Date format padding requires a field");
	while (frames.length > 1) {
		const section = frames.pop()!;
		if (section.supported) frames.at(-1)!.text += section.text;
	}
	return frames[0]!.text;
}

function regexEscape(value: string): string {
	return value.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");
}

function monthPattern(
	width: number,
	standalone: boolean,
	mode: PatternMode,
): string {
	const widths = mode === "simple-date-format" ? [3, 4] : [width];
	const contexts = mode === "simple-date-format" ? [true, false] : [standalone];
	const names = new Set<string>();
	for (const size of widths)
		for (const context of contexts)
			for (const name of monthNames(size, context)) names.add(name);
	return (
		"(?:" +
		[...names]
			.sort((a, b) => b.length - a.length)
			.map(regexEscape)
			.join("|") +
		")"
	);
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
				return width >= 3
					? monthPattern(width, symbol === "L", mode)
					: "\\d{1,2}";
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
		case "Q":
		case "q":
			validateFormatterField(field);
			return width <= 2
				? width === 1
					? "\\d{1,2}"
					: "\\d{2}"
				: "(?:" +
						quarterNames(width, symbol === "q")
							.map(regexEscape)
							.sort((left, right) => right.length - left.length)
							.join("|") +
						")";
		case "n":
		case "A":
		case "N":
		case "g":
			validateFormatterField(field);
			return `${symbol === "g" ? "-?" : ""}\\d{${width},19}`;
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
			return width >= 3
				? monthPattern(width, symbol === "L", mode)
				: width === 1
					? "\\d{1,2}"
					: "\\d{2}";
		case "X":
		case "x":
		case "Z": {
			if (width > 5) throw new TableQueryError("Invalid offset pattern width");
			if (symbol === "Z" && width === 4) return "GMT(?:[+-]\\d{2}:\\d{2})?";
			const size = symbol === "Z" ? (width <= 3 ? 2 : 5) : width;
			const offset = [
				"[+-]\\d{2}(?:\\d{2})?",
				"[+-]\\d{4}",
				"[+-]\\d{2}:\\d{2}",
				"[+-]\\d{4}(?:\\d{2})?",
				"[+-]\\d{2}:\\d{2}(?::\\d{2})?",
			][size - 1]!;
			return symbol === "X" || (symbol === "Z" && width === 5)
				? `(?:Z|${offset})`
				: offset;
		}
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
		case "D":
			validateFormatterField(field);
			return `\\d{${width},3}`;
		case "d":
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

function monthNumber(
	text: string,
	mode: PatternMode,
	standalone: boolean,
): number | undefined {
	const contexts = mode === "simple-date-format" ? [true, false] : [standalone];
	for (const context of contexts)
		for (const width of [3, 4, 5]) {
			const month = monthNames(width, context).findIndex((name) =>
				localeTextMatches(name, text, mode),
			);
			if (month >= 0) return month + 1;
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

// Regions whose first week needs four days of the year, from the CLDR data that
// Java uses; elsewhere one day is enough. Newer JavaScript runtimes leave
// `minimalDays` out of `getWeekInfo()`.
const fourDayWeekRegions = new Set(
	(
		"AD AT AX BE BG CH CZ DE DK EE ES FI FJ FO FR GB GF GG GI GP GR HU IE IM " +
		"IS IT JE LI LT LU MC MQ NL NO PL PT RE RU SE SJ SK SM VA"
	).split(" "),
);

function localeWeekInfo(): LocaleWeekInfo {
	if (cachedLocaleWeekInfo) return cachedLocaleWeekInfo;
	const locale = new Intl.Locale(
		new Intl.DateTimeFormat().resolvedOptions().locale,
	) as Intl.Locale & {
		getWeekInfo?: () => Partial<LocaleWeekInfo>;
		weekInfo?: Partial<LocaleWeekInfo>;
	};
	const info = locale.getWeekInfo?.() ?? locale.weekInfo;
	cachedLocaleWeekInfo = {
		firstDay: info?.firstDay ?? 1,
		minimalDays:
			info?.minimalDays ??
			(!info || fourDayWeekRegions.has(locale.maximize().region ?? "") ? 4 : 1),
	};
	return cachedLocaleWeekInfo;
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
	if (
		hours > (mode === "date-time-formatter" ? 18 : 23) ||
		minutes > 59 ||
		seconds > 59 ||
		(mode === "date-time-formatter" &&
			hours === 18 &&
			(minutes !== 0 || seconds !== 0))
	)
		return undefined;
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
	quarter: number | undefined;
	hour: number;
	hourMode: string;
	minute: number;
	second: number;
	milliseconds: number;
	nanoOfSecond: number | undefined;
	milliOfDay: number | undefined;
	nanoOfDay: number | undefined;
	modifiedJulianDay: number | undefined;
	period: "am" | "pm" | undefined;
	parsedWeekday: number | undefined;
	era: string;
	offset: number;
}

function setParsedQuarter(
	components: ParsedComponents,
	value: string,
): boolean {
	const quarter = parseQuarterName(value);
	if (
		quarter === undefined ||
		(components.quarter !== undefined && components.quarter !== quarter)
	)
		return false;
	components.quarter = quarter;
	return true;
}

function setParsedNanoOfSecond(
	components: ParsedComponents,
	nanosecond: number,
): boolean {
	if (
		!Number.isSafeInteger(nanosecond) ||
		nanosecond < 0 ||
		nanosecond > 999_999_999 ||
		(components.nanoOfSecond !== undefined &&
			components.nanoOfSecond !== nanosecond)
	)
		return false;
	components.nanoOfSecond = nanosecond;
	components.milliseconds = Math.floor(nanosecond / 1_000_000);
	return true;
}

function emptyParsedComponents(): ParsedComponents {
	return {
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
		quarter: undefined,
		hour: 0,
		hourMode: "H",
		minute: 0,
		second: 0,
		milliseconds: 0,
		nanoOfSecond: undefined,
		milliOfDay: undefined,
		nanoOfDay: undefined,
		modifiedJulianDay: undefined,
		period: undefined,
		parsedWeekday: undefined,
		era: "AD",
		offset: 0,
	};
}

function parseComponents(
	values: ReadonlyMap<string, string>,
	mode: PatternMode,
): ParsedComponents | undefined {
	const components = emptyParsedComponents();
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
					const namedMonth = monthNumber(
						value,
						mode,
						symbol === "L" ||
							(mode === "simple-date-format" && values.size === 1),
					);
					if (namedMonth === undefined) return undefined;
					components.month = namedMonth;
				} else components.month = parsed;
				break;
			}
			case "Q":
			case "q":
				if (!setParsedQuarter(components, value)) return undefined;
				break;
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
				if (mode === "simple-date-format")
					components.milliseconds = Number(value);
				else if (
					!setParsedNanoOfSecond(components, Number(value.padEnd(9, "0")))
				)
					return undefined;
				break;
			case "n":
				if (!setParsedNanoOfSecond(components, Number(value))) return undefined;
				break;
			case "A":
				components.milliOfDay = Number(value);
				break;
			case "N":
				components.nanoOfDay = Number(value);
				break;
			case "g":
				components.modifiedJulianDay = Number(value);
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

function resolveParsedOrdinal(
	components: ParsedComponents,
	values: ReadonlyMap<string, string>,
	year: number,
	mode: PatternMode,
): Pick<ParsedComponents, "month" | "day" | "dayOfYear"> | undefined {
	let { month, day, dayOfYear } = components;
	if (dayOfYear === undefined) return { month, day, dayOfYear };
	if (mode === "simple-date-format")
		return { month: 1, day: dayOfYear, dayOfYear };
	if (!values.has("y") && !values.has("u"))
		return { month, day, dayOfYear: undefined };
	const yearLength =
		year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 366 : 365;
	if (dayOfYear < 1 || dayOfYear > yearLength) return undefined;
	const hasMonth = values.has("M") || values.has("L");
	if (hasMonth && (month < 1 || month > 12)) return undefined;
	if (values.has("d") && (day < 1 || day > 31)) return undefined;
	const resolved = utcDate(year, 1, dayOfYear);
	const resolvedMonth = resolved.getUTCMonth() + 1;
	const resolvedDay = resolved.getUTCDate();
	if (hasMonth && month !== resolvedMonth) return undefined;
	if (values.has("d")) {
		const checkedDay = hasMonth ? Math.min(day, daysInMonth(year, month)) : day;
		if (checkedDay !== resolvedDay) return undefined;
	}
	month = resolvedMonth;
	day = resolvedDay;
	return { month, day, dayOfYear };
}

function resolveParsedJulianDate(
	components: ParsedComponents,
	values: ReadonlyMap<string, string>,
): boolean {
	const julianDay = components.modifiedJulianDay;
	if (julianDay === undefined) return true;
	if (!Number.isSafeInteger(julianDay)) return false;
	const date = new Date((julianDay - 40_587) * 86_400_000);
	if (!Number.isFinite(date.getTime())) return false;
	const year = date.getUTCFullYear();
	const month = date.getUTCMonth() + 1;
	const day = date.getUTCDate();
	const years = resolveParsedYears(components, "date-time-formatter");
	const hasYear = values.has("y") || values.has("u");
	const hasMonth = values.has("M") || values.has("L");
	if (hasYear && years.year !== year) return false;
	if (values.has("G") && (components.era === "BC") !== year <= 0) return false;
	if (hasMonth && components.month !== month) return false;
	if (values.has("d")) {
		const parsedDay = components.day;
		if (parsedDay < 1 || parsedDay > 31) return false;
		if (
			(hasYear && hasMonth
				? Math.min(parsedDay, daysInMonth(year, month))
				: parsedDay) !== day
		)
			return false;
	}
	if (
		components.dayOfYear !== undefined &&
		components.dayOfYear !== extractSqlDatePart("DOY", date)
	)
		return false;
	if (
		components.quarter !== undefined &&
		components.quarter !== Math.ceil(month / 3)
	)
		return false;
	if (
		components.parsedWeekday !== undefined &&
		components.parsedWeekday !== date.getUTCDay()
	)
		return false;
	const week = localeWeekOfYear(date, localeWeekInfo());
	if (years.weekYear !== undefined && years.weekYear !== week.year)
		return false;
	if (
		components.weekOfYear !== undefined &&
		components.weekOfYear !== week.week
	)
		return false;
	if (
		components.weekOfMonth !== undefined &&
		components.weekOfMonth !== localeWeekOfMonth(date, localeWeekInfo())
	)
		return false;
	if (
		components.alignedWeekOfMonth !== undefined &&
		components.alignedWeekOfMonth !== Math.ceil(day / 7)
	)
		return false;
	Object.assign(components, {
		year,
		yearText: undefined,
		weekYear: undefined,
		weekYearText: undefined,
		weekOfYear: undefined,
		weekOfMonth: undefined,
		alignedWeekOfMonth: undefined,
		month,
		day,
		dayOfYear: undefined,
		quarter: undefined,
		parsedWeekday: undefined,
		era: "AD",
	});
	return true;
}

function resolveParsedClock(
	components: ParsedComponents,
	values: ReadonlyMap<string, string>,
): boolean {
	const { milliOfDay, nanoOfDay, nanoOfSecond, period } = components;
	if (
		milliOfDay !== undefined &&
		(!Number.isSafeInteger(milliOfDay) ||
			milliOfDay < 0 ||
			milliOfDay >= 86_400_000)
	)
		return false;
	if (
		nanoOfDay !== undefined &&
		(!Number.isSafeInteger(nanoOfDay) ||
			nanoOfDay < 0 ||
			nanoOfDay >= 86_400_000_000_000)
	)
		return false;
	if (
		nanoOfDay !== undefined &&
		milliOfDay !== undefined &&
		Math.floor(nanoOfDay / 1_000_000) !== milliOfDay
	)
		return false;
	if (
		nanoOfDay !== undefined &&
		nanoOfSecond !== undefined &&
		nanoOfDay % 1_000_000_000 !== nanoOfSecond
	)
		return false;
	if (
		milliOfDay !== undefined &&
		nanoOfSecond !== undefined &&
		milliOfDay % 1000 !== Math.floor(nanoOfSecond / 1_000_000)
	)
		return false;
	const dayNanos =
		nanoOfDay ??
		(milliOfDay === undefined ? undefined : milliOfDay * 1_000_000);
	const dayHour =
		dayNanos === undefined
			? undefined
			: Math.floor(dayNanos / 3_600_000_000_000);
	const hourFields = [
		["H", 0, 24],
		["k", 0, 24],
		["h", 0, 12],
		["K", 0, 11],
	] as const;
	for (const [field, min, max] of hourFields) {
		const value = values.get(field);
		if (value !== undefined && (Number(value) < min || Number(value) > max))
			return false;
	}
	const h = values.get("h");
	const k12 = values.get("K");
	const h12 =
		h === undefined
			? k12 === undefined
				? undefined
				: Number(k12)
			: Number(h) % 12;
	const periodOnly =
		period !== undefined &&
		![..."HkhKmsSnAN"].some((field) => values.has(field));
	const hour =
		dayHour ??
		(values.has("H")
			? Number(values.get("H"))
			: values.has("k")
				? Number(values.get("k")) % 24
				: h12 !== undefined && period
					? h12 + (period === "pm" ? 12 : 0)
					: periodOnly
						? period === "pm"
							? 18
							: 6
						: undefined);
	if (h !== undefined && k12 !== undefined && Number(h) % 12 !== Number(k12))
		return false;
	if (hour !== undefined) {
		if (values.has("H") && Number(values.get("H")) !== hour) return false;
		if (values.has("k") && Number(values.get("k")) % 24 !== hour % 24)
			return false;
		if (h12 !== undefined && h12 !== hour % 12) return false;
		if (period && (hour % 24 < 12 ? "am" : "pm") !== period) return false;
	}
	if (dayNanos !== undefined) {
		const minute = Math.floor(dayNanos / 60_000_000_000) % 60;
		const second = Math.floor(dayNanos / 1_000_000_000) % 60;
		if (values.has("m") && components.minute !== minute) return false;
		if (values.has("s") && components.second !== second) return false;
		components.minute = minute;
		components.second = second;
		components.milliseconds = Math.floor(
			(dayNanos % 1_000_000_000) / 1_000_000,
		);
	}
	components.hour = hour ?? 0;
	components.hourMode = "H";
	components.period = undefined;
	return !(hour === 24 && nanoOfSecond !== undefined && nanoOfSecond !== 0);
}

function createParsedDate(
	values: ReadonlyMap<string, string>,
	mode: PatternMode,
): Date | undefined {
	const components = parseComponents(values, mode);
	if (!components) return undefined;
	if (
		mode === "date-time-formatter" &&
		(!resolveParsedJulianDate(components, values) ||
			!resolveParsedClock(components, values))
	)
		return undefined;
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
		quarter,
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
	const hasCalendarYear =
		values.has("y") || (mode === "date-time-formatter" && values.has("u"));
	const hasCalendarMonth = values.has("M") || values.has("L");
	const ordinal = resolveParsedOrdinal(components, values, year, mode);
	if (!ordinal) return undefined;
	({ month, day, dayOfYear } = ordinal);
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
		if (
			quarter !== undefined &&
			(weekDate ||
				(hasCalendarYear &&
					((hasCalendarMonth && values.has("d")) || dayOfYear !== undefined)))
		) {
			const monthOfResolvedDate = weekDate ? weekDate.getUTCMonth() + 1 : month;
			if (quarter !== Math.ceil(monthOfResolvedDate / 3)) return undefined;
		}
		if (minute < 0 || minute > 59 || second < 0 || second > 59)
			return undefined;
		if (hourMode === "H" && (hour < 0 || hour > 24)) return undefined;
	}
	if (mode === "date-time-formatter" && hourMode === "H" && hour === 24) {
		if (minute !== 0 || second !== 0 || milliseconds !== 0) return undefined;
		hour = 0;
		day++;
	}
	if (hourMode === "k" && hour === 24) hour = 0;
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

function isNumericSimpleField(field: PatternField): boolean {
	return (
		"yYwWDFduHkKhmsS".includes(field.symbol) ||
		("ML".includes(field.symbol) && field.width <= 2)
	);
}

function parsePattern(
	value: string,
	pattern: string,
	mode: PatternMode,
): Date | undefined {
	const tokens = patternTokens(pattern, mode);
	let source = mode === "simple-date-format" ? "^\\s*" : "^";
	const fields: {
		readonly token: PatternField;
		readonly key: string;
		readonly padding: number;
	}[] = [];
	let padding = 0;
	for (const [index, token] of tokens.entries()) {
		if (padding && token.kind !== "field")
			throw new TableQueryError("Date format padding requires a field");
		if (token.kind === "literal") {
			const literal = regexEscape(token.value);
			source +=
				mode === "simple-date-format" ? `(?<l${index}>${literal})` : literal;
		} else if (token.kind === "optional-start") source += "(?:";
		else if (token.kind === "optional-end") source += ")?";
		else if (token.kind === "field") {
			if (mode === "date-time-formatter" && token.symbol === "p") {
				padding = token.width;
				continue;
			}
			const key = `f${index}`;
			const next = tokens[index + 1];
			const adjacent =
				mode === "simple-date-format" &&
				isNumericSimpleField(token) &&
				next?.kind === "field" &&
				isNumericSimpleField(next);
			const field = adjacent
				? `[+-]?\\d{${token.width}}`
				: fieldPattern(token, mode);
			source += `(?<${key}>${padding ? ` {0,${padding - 1}}` : ""}${field})`;
			fields.push({ token, key, padding });
			padding = 0;
		}
	}
	if (padding)
		throw new TableQueryError("Date format padding requires a field");
	if (mode === "date-time-formatter") source += "$";
	let match: RegExpExecArray | null;
	try {
		match = new RegExp(source, mode === "simple-date-format" ? "iu" : "u").exec(
			value,
		);
	} catch (error) {
		if (error instanceof SyntaxError)
			throw new TableQueryError("Invalid date or timestamp format");
		throw error;
	}
	if (!match?.groups) return undefined;
	if (mode === "simple-date-format")
		for (const [index, token] of tokens.entries())
			if (token.kind === "literal" && match.groups[`l${index}`] !== token.value)
				return undefined;
	const values = new Map<string, string>();
	for (const { token, key, padding } of fields) {
		const fieldValue = match.groups[key];
		if (fieldValue !== undefined) {
			if (padding && fieldValue.length !== padding) return undefined;
			values.set(token.symbol, padding ? fieldValue.trimStart() : fieldValue);
		}
	}
	return createParsedDate(values, mode);
}

function defaultTimestamp(value: string): Date | undefined {
	const match =
		/^(\d{4})-(\d{1,2})?-(\d{1,2})?(?: (\d{1,2}):(\d{1,2}):(\d{1,2})(?:\.(\d{0,9}))?)?$/u.exec(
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

function fallbackSqlTimestamp(value: string): Date | undefined {
	const match =
		/^(\d{4})-(\d{1,2})-(\d{1,2})(?: (\d{1,2}):(\d{1,2}):(\d{1,2})(?:\.(\d{1,9}))?)?$/u.exec(
			value.trim(),
		);
	if (!match) return undefined;
	const [, year, month, day, hour, minute, second, fraction] = match;
	const m = Number(month);
	const d = Number(day);
	if (m < 1 || m > 12 || d < 1 || d > 31) return undefined;
	const date = utcDate(Number(year), m, d);
	date.setUTCHours(
		Number(hour ?? 0),
		Number(minute ?? 0),
		Number(second ?? 0),
		Number((fraction ?? "").padEnd(3, "0").slice(0, 3)),
	);
	return Number.isFinite(date.getTime()) ? date : undefined;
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
			fallbackSqlTimestamp(value) ??
			null
		);
	} catch (error) {
		if (error instanceof TableQueryError) return null;
		throw error;
	}
}

/** Parses a UTC Unix timestamp using Java's lenient SimpleDateFormat. */
export function parseSqlUnixTimestamp(
	value: string,
	pattern = "yyyy-MM-dd HH:mm:ss",
): number | bigint {
	const date = parsePattern(value, pattern, "simple-date-format");
	return date ? Math.trunc(date.getTime() / 1000) || 0 : -9223372036854775808n;
}

/** Formats timestamp text using the string overload of SQL DATE_FORMAT. */
export function formatSqlDateString(
	value: string,
	pattern: string,
): string | null {
	const date = parsePattern(value, "yyyy-MM-dd HH:mm:ss", "simple-date-format");
	return date ? formatSqlDateTime(date, pattern, "simple-date-format") : null;
}
