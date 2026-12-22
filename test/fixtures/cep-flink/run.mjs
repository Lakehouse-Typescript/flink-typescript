import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { AfterMatchSkipStrategy as Skip } from "../../../dist/index.js";
import { createPatternProcessFunction } from "../../../dist/stream/cep.js";
import { KeyedStateBackend } from "../../../dist/stream/managed-state.js";
import { referenceCases } from "./cases.mjs";

const cases = referenceCases().toSorted((a, b) =>
	String(a[0].id) < String(b[0].id) ? -1 : 1,
);

export function strategyFor(skip, stage = "end") {
	switch (skip) {
		case "none":
			return Skip.noSkip();
		case "next":
			return Skip.skipToNext();
		case "past":
			return Skip.skipPastLastEvent();
		case "first":
			return Skip.skipToFirst(stage);
		case "last":
			return Skip.skipToLast(stage);
		case "start":
			return Skip.skipToFirst("start");
		default:
			throw new Error(`Unknown skip strategy ${skip}`);
	}
}

export function quantify(pattern, mode) {
	switch (mode) {
		case "optional":
			return pattern.optional();
		case "range":
			return pattern.times(1, 3);
		case "loop":
			return pattern.oneOrMore();
		case "greedy":
			return pattern.oneOrMore().greedy();
		case "strict":
			return pattern.oneOrMore().consecutive();
		case "any":
			return pattern.oneOrMore().allowCombinations();
		default:
			throw new Error(`Unknown quantifier ${mode}`);
	}
}

export function namedMatch(match) {
	return Object.entries(match)
		.map(
			([name, values]) =>
				`${name}=${values.map((event) => event.index).join(",")}`,
		)
		.join(";");
}

export async function* runReference(pattern, serialize = namedMatch) {
	const operator = createPatternProcessFunction(pattern.compile());
	const backend = new KeyedStateBackend();
	operator.open(backend);
	for (const events of cases) {
		const id = events[0].id;
		backend.setCurrentKey(id);
		const matches = [];
		const timers = new Set();
		const context = (timestamp, currentWatermark) => ({
			key: id,
			timestamp,
			currentWatermark,
			timeDomain: "event-time",
			timerService: () => ({
				registerEventTimeTimer: (time) => timers.add(time),
				deleteEventTimeTimer: (time) => timers.delete(time),
			}),
		});
		const output = { collect: (match) => matches.push(serialize(match)) };
		for (const event of events)
			await operator.processElement(
				event,
				context(event.time, Number.NEGATIVE_INFINITY),
				output,
			);
		while (timers.size > 0) {
			const time = Math.min(...timers);
			timers.delete(time);
			await operator.onTimer(
				time,
				context(time, Number.POSITIVE_INFINITY),
				output,
			);
		}
		yield { id, events, matches: matches.sort() };
	}
}

export function readResults(name) {
	const results = new Map();
	for (const line of readFileSync(new URL(`./${name}`, import.meta.url), "utf8")
		.trim()
		.split("\n")) {
		const [label, id, matches] = line.split("|");
		results.set(`${label}|${id}`, matches.split(" "));
	}
	return results;
}

export function readHashes(name) {
	return JSON.parse(
		readFileSync(new URL(`./${name}-hashes.json`, import.meta.url), "utf8"),
	);
}

export async function assertReferenceHash(pattern, hashes, label) {
	const hash = createHash("sha256");
	for await (const { id, matches } of runReference(pattern))
		if (matches.length > 0) hash.update(`${id}|${matches.join(" ")}\n`);
	assert.equal(
		hash.digest("hex"),
		hashes[label],
		`Regenerate the Flink reference for ${label} to inspect differences`,
	);
}
