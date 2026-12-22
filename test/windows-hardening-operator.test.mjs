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

function operator(assigner, callbacks = {}, restored) {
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
		restored,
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

test("synchronous sliding windows reuse negative timestamp slots for numeric keys", async () => {
	const restored = {
		version: 2,
		windows: new Map(),
		currentWatermark: Number.NEGATIVE_INFINITY,
	};
	const windowOperator = operator(
		assigners.sliding,
		{ accumulatorFunctionsAreSync: true },
		restored,
	);
	for (const input of [record(0, 1, -1), record(0, 2, 0), record(1024, 3, 7)]) {
		assert.deepEqual(windowOperator.processRecord(input), []);
	}

	const output = await fireAll(windowOperator);
	assert.deepEqual(output.filter((value) => value !== "watermark").sort(), [
		"0@-10:1",
		"0@-5:3",
		"0@0:2",
		"1024@0:3",
		"1024@5:3",
	]);
});

test("synchronous sliding windows match the general path across boundaries", async () => {
	for (const [sizeMs, slideMs, offsetMs] of [
		[10, 5, 0],
		[7, 3, -2],
		[2, 5, 1],
		[17, 1, 0],
	]) {
		const assigner = {
			kind: "sliding",
			sizeMs,
			slideMs,
			offsetMs,
			descriptor: `sliding:${sizeMs}:${slideMs}:${offsetMs}`,
		};
		const fast = operator(assigner, { accumulatorFunctionsAreSync: true });
		const general = operator(assigner);
		for (const timestamp of [
			Number.MIN_SAFE_INTEGER + 100,
			...Array.from({ length: 80 }, (_, index) => ((index * 37) % 101) - 50),
			Number.MAX_SAFE_INTEGER - 100,
		]) {
			const input = record(timestamp % 3 === 0 ? 0 : "other", 1, timestamp);
			assert.deepEqual(
				await fast.processRecord(input),
				await general.processRecord(input),
			);
		}
		assert.deepEqual(fast.state, general.state, assigner.descriptor);
		const watermark = {
			kind: "watermark",
			timestamp: Number.POSITIVE_INFINITY,
		};
		const outputs = (await fast.processWatermark(watermark)).map((item) =>
			item.kind === "watermark" ? "watermark" : item.value,
		);
		const expected = (await general.processWatermark(watermark)).map((item) =>
			item.kind === "watermark" ? "watermark" : item.value,
		);
		assert.deepEqual(outputs.sort(), expected.sort());
	}
});

test("synchronous sliding windows keep all windows when their cache is disabled", async () => {
	const wideSliding = {
		kind: "sliding",
		sizeMs: 17,
		slideMs: 1,
		offsetMs: 0,
		descriptor: "sliding:17:1:0",
	};
	const windowOperator = operator(wideSliding, {
		accumulatorFunctionsAreSync: true,
	});
	assert.deepEqual(windowOperator.processRecord(record("wide", 3, 16)), []);
	const output = await windowOperator.processWatermark({
		kind: "watermark",
		timestamp: 33,
	});
	const values = output
		.filter((element) => !("kind" in element))
		.map(({ value }) => value);
	assert.equal(values.length, 17);
	assert.equal(values[0], "wide@0:3");
	assert.equal(values.at(-1), "wide@16:3");
});

test("a sliding window at the safe integer boundary stops before an unsafe start", async () => {
	const oneMillisecondSliding = {
		kind: "sliding",
		sizeMs: 1,
		slideMs: 1,
		offsetMs: 0,
		descriptor: "sliding:1:1:0",
	};
	const windowOperator = operator(
		oneMillisecondSliding,
		{ accumulatorFunctionsAreSync: true },
		{
			version: 2,
			windows: new Map(),
			currentWatermark: Number.NEGATIVE_INFINITY,
		},
	);
	assert.deepEqual(
		windowOperator.processRecord(
			record("boundary", 1, Number.MIN_SAFE_INTEGER),
		),
		[],
	);
	const output = await windowOperator.processWatermark({
		kind: "watermark",
		timestamp: Number.MIN_SAFE_INTEGER + 1,
	});
	assert.deepEqual(
		output.filter((element) => !("kind" in element)).map(({ value }) => value),
		[`boundary@${Number.MIN_SAFE_INTEGER}:1`],
	);
});

test("window record keys can be selected asynchronously", async () => {
	const windowOperator = operator(assigners.tumbling, {
		selector: async (value) => value.key,
	});
	const pending = windowOperator.processRecord(record("async-key", 5, 1));
	assert.equal(typeof pending.then, "function");
	assert.deepEqual(await pending, []);
	assert.deepEqual(await fireAll(windowOperator), [
		"async-key@0:5",
		"watermark",
	]);
});
