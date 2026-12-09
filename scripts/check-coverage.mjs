// Checks a per-file coverage floor on the lcov report that `npm test` writes.
//
// The package-wide gate in `npm test` (95% lines, functions and branches) can
// hide a weakly tested file behind well tested ones. This script fails when a
// built file in dist/ falls below the floor for lines or branches, or when a
// built file is missing from the report because no test loads it.
//
// Usage: node scripts/check-coverage.mjs [coverage/lcov.info]

import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join, relative, sep } from "node:path";

/** The floor for every file, in percent. */
const floor = { lines: 85, branches: 85 };

/**
 * Files held to a lower floor. Each entry needs a reason; raise its tests and
 * remove the entry rather than lowering the numbers. Values are the lowest
 * acceptable percentage, a few points under what the suite reached when the
 * entry was added, to allow for run-to-run differences in timing-dependent
 * branches.
 */
const exceptions = new Map([
	[
		"dist/stream/checkpoint-locks.js",
		{
			// 83.9% when added: the untested branches handle another process
			// taking or releasing a lock between two file system calls.
			branches: 80,
		},
	],
]);

/**
 * Built files with no executable code, which the coverage report leaves out.
 * Every other file in dist/ must appear in the report.
 */
const uncoveredFiles = new Map([
	// Type-only modules: they compile to an empty export.
	["dist/stream/aggregate-function.js", "type-only module"],
	["dist/stream/window-function.js", "type-only module"],
	// Re-exports for the worker entry point. Tests import the modules it
	// re-exports, and check:package imports the entry point itself.
	["dist/worker.js", "re-exports only"],
]);

const reportPath = process.argv[2] ?? join("coverage", "lcov.info");
if (!existsSync(reportPath)) {
	console.error(`No coverage report at ${reportPath}; run npm test first.`);
	process.exit(1);
}

const files = parseLcov(readFileSync(reportPath, "utf8"));
const failures = [];
const notes = [];

for (const [file, counts] of files) {
	const limit = { ...floor, ...exceptions.get(file) };
	for (const metric of ["lines", "branches"]) {
		const { found, hit } = counts[metric];
		const percent = found === 0 ? 100 : (100 * hit) / found;
		if (percent < limit[metric]) {
			failures.push(
				`${file}: ${metric} ${percent.toFixed(2)}% is below the ${limit[metric]}% floor (${hit}/${found})`,
			);
		} else if (
			exceptions.get(file)?.[metric] !== undefined &&
			percent >= floor[metric]
		) {
			notes.push(
				`${file}: ${metric} ${percent.toFixed(2)}% now meets the ${floor[metric]}% floor; remove its exception`,
			);
		}
	}
}

for (const file of exceptions.keys()) {
	if (!files.has(file)) {
		failures.push(`${file}: has a coverage exception but is not in the report`);
	}
}

for (const file of builtFiles("dist")) {
	if (files.has(file) || uncoveredFiles.has(file)) continue;
	failures.push(`${file}: missing from the coverage report; no test loads it`);
}
for (const file of uncoveredFiles.keys()) {
	if (files.has(file)) {
		notes.push(
			`${file}: now in the coverage report; remove it from uncoveredFiles`,
		);
	}
}

for (const note of notes) console.log(note);
if (failures.length > 0) {
	console.error("Per-file coverage check failed:");
	for (const failure of failures) console.error(`  ${failure}`);
	process.exit(1);
}
console.log(
	`Per-file coverage: ${files.size} files meet the ${floor.lines}% line and ${floor.branches}% branch floor (${exceptions.size} with a lower floor).`,
);

/** Returns the line and branch counts of each dist file in an lcov report. */
function parseLcov(text) {
	const result = new Map();
	let current;
	for (const line of text.split(/\r?\n/u)) {
		if (line.startsWith("SF:")) {
			current = {
				lines: { found: 0, hit: 0 },
				branches: { found: 0, hit: 0 },
			};
			result.set(normalize(line.slice(3)), current);
		} else if (current) {
			const [key, value] = line.split(":");
			const count = Number(value);
			if (key === "LF") current.lines.found = count;
			else if (key === "LH") current.lines.hit = count;
			else if (key === "BRF") current.branches.found = count;
			else if (key === "BRH") current.branches.hit = count;
			else if (line === "end_of_record") current = undefined;
		}
	}
	return result;
}

/** Turns a report path into a repository-relative path with "/" separators. */
function normalize(path) {
	const relativePath = path.startsWith("dist") ? path : relative(".", path);
	return relativePath.split(sep).join("/");
}

function builtFiles(directory) {
	return readdirSync(directory, { recursive: true })
		.map((file) => `${directory}/${String(file).split(sep).join("/")}`)
		.filter((file) => file.endsWith(".js"))
		.sort();
}
