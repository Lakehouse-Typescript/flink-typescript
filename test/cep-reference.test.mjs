import assert from "node:assert/strict";
import test from "node:test";
import { Pattern } from "../dist/index.js";
import { modes, skips } from "./fixtures/cep-flink/cases.mjs";
import {
	readResults,
	runReference,
	strategyFor,
} from "./fixtures/cep-flink/run.mjs";

const expected = readResults("results.txt");

for (const mode of modes)
	for (const skip of skips) {
		test(`CEP ${mode}/${skip} matches Flink 2.3.1`, async () => {
			const first = Pattern.begin("start", strategyFor(skip)).where(
				(event) => event.kind === "a",
			);
			const pattern =
				mode === "next"
					? first.next("end")
					: mode === "followed"
						? first.followedBy("end")
						: first.followedByAny("end");
			pattern
				.where(
					(event, match) =>
						event.kind === "b" && event.group === match.start[0].group,
				)
				.within(20);
			for await (const { id, events, matches } of runReference(
				pattern,
				(match) => `${match.start[0].index},${match.end[0].index}`,
			))
				assert.deepEqual(
					matches,
					expected.get(`${mode}/${skip}|${id}`) ?? [],
					`Case ${id}: ${events.map((event) => event.kind + event.group).join(" ")}`,
				);
		});
	}
