import assert from "node:assert/strict";
import test from "node:test";
import { EventLoopSlicer } from "../dist/stream/event-loop-slicer.js";

test("large batches yield within a bounded number of reads", async () => {
	const slicer = new EventLoopSlicer();
	for (let slice = 0; slice < 2; slice++) {
		let reads = 0;
		while (!slicer.due() && reads < 65_536) reads++;
		assert.ok(reads < 65_536);
		await slicer.yield();
		assert.equal(slicer.due(), false);
	}
});
