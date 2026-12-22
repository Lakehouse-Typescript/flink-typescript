import test from "node:test";
import { Pattern } from "../dist/index.js";
import { shapes, skips, variableModes } from "./fixtures/cep-flink/cases.mjs";
import {
	assertReferenceHash,
	quantify,
	readHashes,
	strategyFor,
} from "./fixtures/cep-flink/run.mjs";

const hashes = readHashes("variable");

function variablePattern(shape, mode, skip) {
	const repeated =
		shape === "first" ? "start" : shape === "last" ? "end" : "middle";
	const first = Pattern.begin("start", strategyFor(skip, repeated)).where(
		(event) => event.kind === "a",
	);
	const isB = (event) => event.kind === "b";
	if (shape === "first") {
		quantify(first, mode);
		return first.followedByAny("end").where(isB).within(20);
	}
	if (shape === "last")
		return quantify(first.followedBy("end").where(isB), mode).within(20);
	return quantify(first.followedByAny("middle").where(isB), mode)
		.followedBy("end")
		.where(isB)
		.within(20);
}

for (const shape of shapes)
	for (const mode of variableModes)
		for (const skip of skips) {
			const label = `${shape}/${mode}/${skip}`;
			test(`CEP ${label} matches Flink 2.3.1`, () =>
				assertReferenceHash(variablePattern(shape, mode, skip), hashes, label));
		}
