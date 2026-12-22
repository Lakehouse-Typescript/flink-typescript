import test from "node:test";
import { negativeShapes, skips } from "./fixtures/cep-flink/cases.mjs";
import { negativePattern } from "./fixtures/cep-flink/negative.mjs";
import { assertReferenceHash, readHashes } from "./fixtures/cep-flink/run.mjs";

const hashes = readHashes("negative");

for (const shape of negativeShapes)
	for (const skip of skips) {
		const label = `${shape}/${skip}`;
		test(`CEP ${label} matches Flink 2.3.1`, () =>
			assertReferenceHash(negativePattern(shape, skip), hashes, label));
	}
