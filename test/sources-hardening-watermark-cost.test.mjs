import assert from "node:assert/strict";
import test from "node:test";
import { generateSplitAwareWatermarks } from "../dist/stream/source-watermarks.js";
import { WatermarkStrategy } from "../dist/stream/watermarks.js";

function context(overrides = {}) {
	return {
		executionId: "sources-hardening-cost",
		jobName: "sources-hardening-cost",
		signal: new AbortController().signal,
		restoredState: new Map(),
		...overrides,
	};
}

async function collect(input) {
	const output = [];
	for await (const value of input) output.push(value);
	return output;
}

function record(value, timestamp, sourceSplitId) {
	return {
		value,
		timestamp,
		sourceSplitId,
		sourceOperatorId: 3,
		sourceSubtaskIndex: 0,
	};
}

test("per-record watermark work does not scan every known split", async () => {
	const idleSplits = 200;
	const records = 2_000;
	let scans = 0;
	async function* input() {
		for (let index = 0; index < idleSplits; index += 1) {
			yield record(index, 0, `idle-${index}`);
			yield {
				kind: "watermark-status",
				status: "idle",
				sourceSplitId: `idle-${index}`,
				sourceOperatorId: 3,
				sourceSubtaskIndex: 0,
			};
		}
		scans = 0;
		for (let index = 1; index <= records; index += 1) {
			yield record(index, index, "hot");
		}
	}
	const values = Map.prototype.values;
	Map.prototype.values = function (...args) {
		scans += 1;
		return values.apply(this, args);
	};
	let output;
	try {
		output = await collect(
			generateSplitAwareWatermarks(
				input(),
				context(),
				WatermarkStrategy.forBoundedOutOfOrderness(0),
				7,
			),
		);
	} finally {
		Map.prototype.values = values;
	}
	assert.ok(scans < records / 100, `scanned split states ${scans} times`);
	assert.equal(
		output.filter((element) => element.kind === "watermark").at(-2).timestamp,
		records - 1,
	);
});
