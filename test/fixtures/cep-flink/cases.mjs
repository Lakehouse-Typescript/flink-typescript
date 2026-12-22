import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";

export const modes = ["next", "followed", "any"];
export const skips = ["none", "next", "past", "first", "last", "start"];
export const shapes = ["first", "last", "middle"];
export const untilModes = ["loop", "greedy", "strict", "any"];
export const untilKinds = ["n", "b"];
export const variableModes = [
	"optional",
	"range",
	"loop",
	"greedy",
	"strict",
	"any",
];
export const timeoutShapes = [
	"follow",
	"any",
	"next",
	"three",
	"three-any",
	"optional",
	"repeat",
	"loop",
	"greedy",
	"nf",
	"nx",
	"nf-tail",
	"nx-tail",
	"nf-repeat",
];
export const timeoutSkips = skips;
export const negativeShapes = [
	"nx-next",
	"nx-follow",
	"nx-any",
	"nf-next",
	"nf-follow",
	"nf-any",
	"nx-tail",
	"nf-tail",
	"nf-opt",
	"nf-opt-next",
	"nf-opt-tail",
	"nx-nf",
	"nf-nx",
	"nf-nf",
	"nf-overlap",
	"nx-overlap",
	"nf-context",
	"nx-context",
	"mid-nf",
	"mid-nx",
	"loop-nf",
	"loop-nx",
	"loop-nf-tail",
	"loop-nx-tail",
	"loop-nf-overlap",
	"loop-nx-overlap",
	"loop-nf-greedy",
	"loop-nx-greedy",
	"nx-opt-tail",
	"nx-opt",
	"nx-opt-next",
	"nf-opt-loop",
	"nf-loop",
	"nf-overlap-mid",
	"nf-overlap-opt",
	"nf-repeat-tail",
	"nf-repeat-min-tail",
	"nf-repeat-exact-tail",
	"nf-repeat-any-tail",
	"nf-repeat-strict-tail",
	"nf-repeat-loop-tail",
	"nx-repeat-tail",
	"nf-repeat-mid",
	"nx-repeat-mid",
	"nf-repeat-greedy-tail",
	"nf-nf-tail",
	"nx-nx-tail",
	"nf-nx-tail",
	"nx-nf-tail",
	"start-nf-tail",
	"start-nx-tail",
];

/** The same seeded inputs are used by the Flink reference and the local test. */
export function referenceCases() {
	let seed = 0x3a82c9d1;
	const random = () => {
		seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
		return seed / 2 ** 32;
	};
	return Array.from({ length: 160 }, (_, id) =>
		Array.from({ length: 8 }, (_, index) => ({
			id,
			index,
			kind: ["a", "b", "n"][Math.floor(random() * 3)],
			group: String(Math.floor(random() * 2)),
			time: id * 100 + index,
		})),
	);
}

function printEvents() {
	for (const events of referenceCases()) {
		for (const { id, index, kind, group } of events) {
			process.stdout.write(`${id}:${index}:${kind}:${group}\n`);
		}
	}
}

function printResults(path) {
	const results = new Map();
	for (const line of readFileSync(path, "utf8").split("\n")) {
		if (!line.startsWith("REF|")) continue;
		const [, label, id, match] = line.split("|");
		const key = `${label}|${id}`;
		const matches = results.get(key) ?? [];
		matches.push(match);
		results.set(key, matches);
	}
	for (const key of [...results.keys()].sort()) {
		process.stdout.write(`${key}|${results.get(key).sort().join(" ")}\n`);
	}
}

function printHashes(path, kind) {
	const hashes = new Map();
	const add = (...parts) => hashes.set(parts.join("/"), createHash("sha256"));
	if (kind === "negative") {
		for (const shape of negativeShapes)
			for (const skip of skips) add(shape, skip);
	} else if (kind === "timeout") {
		for (const shape of timeoutShapes)
			for (const skip of timeoutSkips) add(shape, skip);
	} else if (kind === "multi") {
		for (const first of variableModes)
			for (const second of variableModes)
				for (const skip of skips)
					if (first !== "greedy" || second !== "optional")
						add(first, second, skip);
	} else {
		for (const shape of shapes)
			for (const mode of kind === "until" ? untilModes : variableModes)
				for (const stop of kind === "until" ? untilKinds : [undefined])
					for (const skip of skips)
						add(
							...[shape, mode, stop, skip].filter((part) => part !== undefined),
						);
	}
	for (const line of readFileSync(path, "utf8").trim().split("\n")) {
		const [label, id, matches] = line.split("|");
		const hash = hashes.get(label);
		if (!hash) throw new Error(`Unknown reference label ${label}`);
		hash.update(`${id}|${matches}\n`);
	}
	const values = Object.fromEntries(
		[...hashes]
			.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
			.map(([label, hash]) => [label, hash.digest("hex")]),
	);
	process.stdout.write(`${JSON.stringify(values, null, 2)}\n`);
}

if (
	process.argv[1] &&
	pathToFileURL(process.argv[1]).href === import.meta.url
) {
	if (process.argv[2] === "events") printEvents();
	else if (process.argv[2] === "results" && process.argv[3])
		printResults(process.argv[3]);
	else if (process.argv[2] === "hashes" && process.argv[3])
		printHashes(process.argv[3], process.argv[4]);
	else
		throw new Error(
			"Use events, results <reference log>, or hashes <results file>",
		);
}
