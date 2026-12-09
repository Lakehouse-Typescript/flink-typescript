import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

/**
 * Runs `measure(build)` for a candidate build and, when given, a baseline
 * build in interleaved pairs, alternating which build goes first, so load
 * from other processes affects both sides of a pair alike. `measure`
 * resolves with a number where lower is better, such as milliseconds.
 *
 * Prints one JSON line with each build's median and the median of the
 * per-pair ratios candidate / baseline (below 1 means the candidate is
 * faster).
 */
export async function runPairs(name, builds, measure, { warmups, samples }) {
	for (let index = 0; index < warmups; index += 1) {
		for (const build of builds) await measure(build);
	}
	const results = builds.map(() => []);
	for (let index = 0; index < samples; index += 1) {
		const order = builds.map((_, position) => position);
		if (index % 2 === 1) order.reverse();
		for (const position of order) {
			results[position].push(await measure(builds[position]));
		}
	}
	const [candidate, baseline] = results;
	console.log(
		JSON.stringify({
			benchmark: name,
			candidate: summarize(candidate),
			...(baseline && {
				baseline: summarize(baseline),
				pairRatios: candidate.map((value, index) =>
					round(value / baseline[index], 3),
				),
				medianPairRatio: round(
					median(candidate.map((value, index) => value / baseline[index])),
					3,
				),
			}),
		}),
	);
}

/** Loads `dist/<module>` from each build directory given on the command line. */
export async function loadBuilds(modules) {
	const directories = process.argv.slice(2);
	if (directories.length === 0) {
		directories.push(new URL("../dist", import.meta.url).pathname);
	}
	if (directories.length > 2) {
		throw new Error("Pass a candidate dist directory and at most one baseline");
	}
	return Promise.all(
		directories.map(async (directory) => {
			const build = { directory };
			for (const [name, path] of Object.entries(modules)) {
				build[name] = await import(
					pathToFileURL(resolve(directory, path)).href
				);
			}
			return build;
		}),
	);
}

export function positiveInteger(value, fallback, name) {
	const parsed = value === undefined ? fallback : Number(value);
	if (!Number.isSafeInteger(parsed) || parsed <= 0) {
		throw new RangeError(`${name} must be a positive safe integer`);
	}
	return parsed;
}

function summarize(values) {
	return {
		median: round(median(values), 2),
		samples: values.map((value) => round(value, 2)),
	};
}

function median(values) {
	const sorted = [...values].sort((left, right) => left - right);
	const middle = Math.floor(sorted.length / 2);
	return sorted.length % 2 === 1
		? sorted[middle]
		: (sorted[middle - 1] + sorted[middle]) / 2;
}

function round(value, digits) {
	return Number(value.toFixed(digits));
}
