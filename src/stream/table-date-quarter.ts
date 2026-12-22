import { quarterLocaleData } from "./table-date-quarter-data.js";

let namesByLocale: Map<string, readonly string[]> | undefined;
let defaultLocale: string | undefined;
const quarterNameCache = new Map<string, readonly string[]>();

function quarterLocaleNames(locale: string): readonly string[] {
	if (!namesByLocale) {
		namesByLocale = new Map();
		for (const [locales, names] of quarterLocaleData) {
			const values = names.split("\u001f");
			for (const tag of locales.split(" ")) namesByLocale.set(tag, values);
		}
	}
	let tag = new Intl.Locale(locale).baseName;
	while (tag) {
		const names = namesByLocale.get(tag);
		if (names) return names;
		const separator = tag.lastIndexOf("-");
		if (separator < 0) break;
		tag = tag.slice(0, separator);
	}
	return namesByLocale.get("en")!;
}

/** Returns Java-style localized names for the four calendar quarters. */
export function quarterNames(
	width: number,
	standalone: boolean,
	locale?: string,
): readonly string[] {
	if (width < 3 || width > 5)
		throw new RangeError("Quarter name width must be between 3 and 5");
	if (locale === undefined) {
		defaultLocale ??= new Intl.DateTimeFormat().resolvedOptions().locale;
		locale = defaultLocale;
	}
	const offset = (standalone ? 12 : 0) + (width - 3) * 4;
	const key = `${locale}:${offset}`;
	let names = quarterNameCache.get(key);
	if (!names) {
		names = quarterLocaleNames(locale).slice(offset, offset + 4);
		quarterNameCache.set(key, names);
	}
	return names;
}

/** Parses a localized quarter name in either formatting context. */
export function parseQuarterName(value: string): number | undefined {
	if (/^\d+$/u.test(value)) return Number(value);
	for (const standalone of [false, true])
		for (const width of [3, 4, 5]) {
			const index = quarterNames(width, standalone).indexOf(value);
			if (index >= 0) return index + 1;
		}
	return undefined;
}
