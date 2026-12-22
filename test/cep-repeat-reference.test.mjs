import assert from "node:assert/strict";
import test from "node:test";
import { Pattern } from "../dist/index.js";
import { shapes, skips } from "./fixtures/cep-flink/cases.mjs";
import {
	readResults,
	runReference,
	strategyFor,
} from "./fixtures/cep-flink/run.mjs";

const expected = readResults("repeat-results.txt");

function repeatedPattern(shape, mode, skip) {
	const repeated =
		shape === "first" ? "start" : shape === "last" ? "end" : "middle";
	const apply = (pattern) =>
		mode === "strict"
			? pattern.consecutive()
			: mode === "any"
				? pattern.allowCombinations()
				: pattern;
	const first = Pattern.begin("start", strategyFor(skip, repeated)).where(
		(event) => event.kind === "a",
	);
	const condition = (event, match) =>
		event.kind === "b" && event.group === match.start[0].group;
	if (shape === "first") {
		apply(first.times(2));
		return first.followedByAny("end").where(condition).within(20);
	}
	if (shape === "last")
		return apply(first.followedBy("end").where(condition).times(2)).within(20);
	const middle = apply(first.followedByAny("middle").where(condition).times(2));
	return middle.followedBy("end").where(condition).within(20);
}

for (const shape of shapes)
	for (const mode of ["default", "strict", "any"])
		for (const skip of skips) {
			test(`CEP ${shape} repetition/${mode}/${skip} matches Flink 2.3.1`, async () => {
				const pattern = repeatedPattern(shape, mode, skip);
				const serialize = (match) =>
					Object.values(match)
						.map((values) => values.map((event) => event.index).join(","))
						.join(";");
				for await (const { id, events, matches } of runReference(
					pattern,
					serialize,
				))
					assert.deepEqual(
						matches,
						expected.get(`${shape}/${mode}/${skip}|${id}`) ?? [],
						`Case ${id}: ${events.map((event) => event.kind + event.group).join(" ")}`,
					);
			});
		}
