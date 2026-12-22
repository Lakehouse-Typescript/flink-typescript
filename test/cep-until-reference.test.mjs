import test from "node:test";
import { Pattern } from "../dist/index.js";
import {
	shapes,
	skips,
	untilKinds,
	untilModes,
} from "./fixtures/cep-flink/cases.mjs";
import {
	assertReferenceHash,
	quantify,
	readHashes,
	strategyFor,
} from "./fixtures/cep-flink/run.mjs";

const hashes = readHashes("until");

function untilPattern(shape, mode, stop, skip) {
	const repeated =
		shape === "first" ? "start" : shape === "last" ? "end" : "middle";
	const first = Pattern.begin("start", strategyFor(skip, repeated)).where(
		(event) => event.kind === "a",
	);
	const isB = (event) => event.kind === "b";
	const loop = (pattern) =>
		quantify(pattern, mode).until((event) => event.kind === stop);
	if (shape === "first") {
		loop(first);
		return first.followedByAny("end").where(isB).within(20);
	}
	if (shape === "last")
		return loop(first.followedBy("end").where(isB)).within(20);
	return loop(first.followedByAny("middle").where(isB))
		.followedBy("end")
		.where(isB)
		.within(20);
}

for (const shape of shapes)
	for (const mode of untilModes)
		for (const stop of untilKinds)
			for (const skip of skips) {
				const label = `${shape}/${mode}/${stop}/${skip}`;
				test(`CEP ${label} matches Flink 2.3.1`, () =>
					assertReferenceHash(
						untilPattern(shape, mode, stop, skip),
						hashes,
						label,
					));
			}
