import test from "node:test";
import { Pattern } from "../dist/index.js";
import { skips, variableModes } from "./fixtures/cep-flink/cases.mjs";
import {
	assertReferenceHash,
	quantify,
	readHashes,
	strategyFor,
} from "./fixtures/cep-flink/run.mjs";

const hashes = readHashes("multi");

function multiPattern(firstMode, secondMode, skip) {
	const first = Pattern.begin("start", strategyFor(skip, "middle")).where(
		(event) => event.kind === "a",
	);
	const isB = (event) => event.kind === "b";
	const middle = quantify(first.followedByAny("middle").where(isB), firstMode);
	return quantify(middle.followedBy("end").where(isB), secondMode).within(20);
}

for (const firstMode of variableModes)
	for (const secondMode of variableModes)
		for (const skip of skips) {
			if (firstMode === "greedy" && secondMode === "optional") continue;
			const label = `${firstMode}/${secondMode}/${skip}`;
			test(`CEP ${label} matches Flink 2.3.1`, () =>
				assertReferenceHash(
					multiPattern(firstMode, secondMode, skip),
					hashes,
					label,
				));
		}
