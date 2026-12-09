import assert from "node:assert/strict";
import test from "node:test";
import { createWindowOperator } from "../dist/stream/windowed-stream.js";

const assigners = {
	tumbling: {
		kind: "tumbling",
		sizeMs: 10,
		slideMs: 10,
		offsetMs: 0,
		descriptor: "tumbling:10:0",
	},
	sliding: {
		kind: "sliding",
		sizeMs: 10,
		slideMs: 5,
		offsetMs: 0,
		descriptor: "sliding:10:5:0",
	},
	session: { kind: "session", gapForValue: () => 5, descriptor: "session:5" },
	global: { kind: "global", descriptor: "global" },
};

const later = (value) =>
	new Promise((resolve) => setImmediate(() => resolve(value)));

function operator(assigner, callbacks = {}) {
	const metrics = {
		dropped: 0,
		recordInput() {},
		recordRecordInput() {},
		recordLateRecordDropped() {
			metrics.dropped += 1;
		},
	};
	const runtime = {
		open() {},
		async fire(key, window, value) {
			return [{ value: `${key}@${window.start}:${value}`, timestamp: 0 }];
		},
		async clear() {
			return [];
		},
		merge: callbacks.merge ?? (() => {}),
		snapshot() {
			return undefined;
		},
		close() {},
	};
	return createWindowOperator({
		spec: {
			assigner,
			timeDomain: "event-time",
			latenessMs: 0,
			lateOutputTag: undefined,
			selector: (record) => record.key,
			initialize: (record) => record.value,
			addValue: (sum, record) => sum + record.value,
			mergeValues: (left, right) => left + right,
			...callbacks,
		},
		restored: undefined,
		stateKey: "operator",
		metrics,
		createRuntime: () => runtime,
	});
}

const record = (key, value, timestamp) => ({
	value: { key, value },
	timestamp,
});

async function fireAll(windowOperator) {
	const outputs = await windowOperator.processWatermark({
		kind: "watermark",
		timestamp: 1_000,
	});
	return outputs.map((output) =>
		output.kind === "watermark" ? "watermark" : output.value,
	);
}

test("window operators fold synchronous callbacks without promises", async () => {
	const expected = {
		tumbling: ["a@0:3", "watermark"],
		sliding: ["a@-5:3", "a@0:3", "watermark"],
		session: ["a@1:3", "watermark"],
		global: ["watermark"],
	};
	for (const [kind, assigner] of Object.entries(assigners)) {
		const windowOperator = operator(assigner);
		for (const input of [record("a", 1, 1), record("a", 2, 3)]) {
			const outputs = windowOperator.processRecord(input);
			assert.ok(Array.isArray(outputs), `${kind} returned a promise`);
			assert.deepEqual(outputs, [], kind);
		}
		assert.deepEqual(await fireAll(windowOperator), expected[kind], kind);
	}
});

test("window operators keep asynchronous callbacks in record order", async () => {
	const merges = [];
	const expected = {
		tumbling: ["a@0:6", "watermark"],
		sliding: ["a@-5:3", "a@0:6", "a@5:3", "watermark"],
		session: ["a@1:6", "watermark"],
		global: ["watermark"],
	};
	for (const [kind, assigner] of Object.entries(assigners)) {
		const windowOperator = operator(
			kind === "session"
				? { ...assigner, gapForValue: () => later(5) }
				: assigner,
			{
				initialize: (input) => later(input.value),
				addValue: (sum, input) => later(sum + input.value),
				mergeValues: (left, right) => later(left + right),
				merge: (key, target, sources) => {
					merges.push([key, target, sources]);
					return later(undefined);
				},
			},
		);
		for (const input of [
			record("a", 1, 1),
			record("a", 2, 3),
			record("a", 3, 7),
		]) {
			const outputs = windowOperator.processRecord(input);
			assert.ok(outputs instanceof Promise, kind);
			assert.deepEqual(await outputs, [], kind);
		}
		assert.deepEqual(await fireAll(windowOperator), expected[kind], kind);
	}
	assert.deepEqual(merges, [
		["a", { start: 1, end: 6 }, []],
		["a", { start: 1, end: 8 }, [{ start: 1, end: 6 }]],
		["a", { start: 1, end: 12 }, [{ start: 1, end: 8 }]],
	]);
});

test("window operators report late records once the watermark passed", async () => {
	for (const [kind, assigner] of Object.entries(assigners)) {
		if (kind === "global") continue;
		const windowOperator = operator(assigner);
		await windowOperator.processWatermark({ kind: "watermark", timestamp: 50 });
		assert.deepEqual(
			windowOperator.processRecord(record("a", 1, 20)),
			[],
			kind,
		);
		assert.equal(windowOperator.state.size, 0, kind);
	}
});
