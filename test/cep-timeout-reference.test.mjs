import assert from "node:assert/strict";
import test from "node:test";
import { timeoutShapes, timeoutSkips } from "./fixtures/cep-flink/cases.mjs";
import { readHashes } from "./fixtures/cep-flink/run.mjs";
import { timeoutHash } from "./fixtures/cep-flink/timeouts.mjs";

for (const [timeScale, fixture] of [
	[1, "timeout"],
	[4, "timeout-spread"],
]) {
	const hashes = readHashes(fixture);
	for (const shape of timeoutShapes) {
		for (const skip of timeoutSkips) {
			const label = `${shape}/${skip}`;
			test(`CEP timeouts ${label} at scale ${timeScale} match Flink 2.3.1`, async () => {
				assert.equal(await timeoutHash(shape, skip, timeScale), hashes[label]);
			});
		}
	}
}
