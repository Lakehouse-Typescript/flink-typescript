import assert from "node:assert/strict";
import test from "node:test";
import {
	beamSource,
	collectSink,
	OutputTag,
	StreamExecutionEnvironment,
} from "../dist/index.js";

const element = (value, timestamp) => ({ kind: "element", value, timestamp });
const watermark = (timestamp) => ({ kind: "watermark", timestamp });
const tick = (timestamp) => ({ kind: "processingTime", timestamp });
const boundary = [
	element(7, 1),
	watermark(9),
	element(3, 9),
	watermark(10),
	element(5, 9),
	tick(1),
	watermark(14),
	element(11, 5),
	watermark(15),
	element(19, 9),
	watermark(Infinity),
];

function windows(env, source) {
	const tag = new OutputTag("late");
	const totals = env
		.fromSource(source)
		.keyBy(() => 0)
		.windowTumbling(10)
		.allowedLateness(5)
		.sideOutputLateData(tag)
		.reduce((a, b) => a + b);
	totals.sinkTo(collectSink(), "totals");
	totals.getSideOutput(tag).sinkTo(collectSink(), "late");
}

test("a Beam watermark is an exclusive boundary for firing and cleanup", async () => {
	for (const input of [
		boundary,
		() => boundary,
		{
			async *iterateEvents({ signal }) {
				signal.throwIfAborted();
				yield* boundary;
			},
		},
	]) {
		const env = new StreamExecutionEnvironment();
		windows(env, beamSource(input));
		const { sinks } = await env.execute("beam-time");
		assert.deepEqual(
			sinks[0].value,
			[10, 15, 26].map((value) => ({ value, timestamp: 9 })),
		);
		assert.deepEqual(sinks[1].value, [{ value: 19, timestamp: 9 }]);
	}
});

test("Beam forwards zero and pre-epoch time with one final watermark", async () => {
	const ctx = { signal: new AbortController().signal };
	const source = beamSource([
		element(9007199254740993n, -1),
		watermark(0),
		tick(500),
		element(null, 0),
		watermark(Infinity),
	]);
	assert.deepEqual(await Array.fromAsync(source.openWithCheckpoints(ctx)), [
		{ kind: "record", value: 9007199254740993n, timestamp: -1 },
		watermark(-1),
		{ kind: "record", value: null, timestamp: 0 },
		watermark(Infinity),
	]);
});

test("a checkpoint while a Beam read waits preserves the emitted watermark and window state", {
	timeout: 5000,
}, async () => {
	let saved;
	const committed = Promise.withResolvers();
	const storage = {
		async load() {
			return saved;
		},
		async save(snapshot) {
			saved = structuredClone(snapshot);
			if (saved.states.get("source:1").offset === 4) {
				committed.resolve();
			}
		},
	};
	const runs = [];
	let fail = true;
	const input = {
		async *iterateEvents({ signal }) {
			const run = [];
			runs.push(run);
			for (const [index, event] of boundary.entries()) {
				signal.throwIfAborted();
				if (index === 4 && fail) {
					await committed.promise;
					fail = false;
					throw new Error("interrupt after first pane");
				}
				run.push(index);
				yield event;
			}
		},
	};
	const execute = async (replayId = "v1") => {
		const env = new StreamExecutionEnvironment().enableCheckpointing({
			intervalMs: 10,
			storage,
		});
		windows(env, beamSource(input, { replayId }));
		return env.execute("recover-beam");
	};
	await assert.rejects(execute(), /interrupt after first pane/);
	assert.deepEqual(saved.states.get("source:1"), {
		version: 1,
		replayId: "v1",
		offset: 4,
		watermark: 10,
		clock: 0,
	});
	await assert.rejects(execute("v2"), /mismatched replayId/);
	const result = await execute();
	assert.deepEqual(runs, [[0, 1, 2, 3], boundary.map((_, i) => i)]);
	assert.deepEqual(result.sinks[0].value, [
		{ value: 15, timestamp: 9 },
		{ value: 26, timestamp: 9 },
	]);
	assert.deepEqual(result.sinks[1].value, [{ value: 19, timestamp: 9 }]);
	assert.equal(saved.states.get("source:1").offset, boundary.length);
	const done = await execute();
	assert.deepEqual(
		done.sinks.map((sink) => sink.value),
		[[], []],
	);
});

test("Beam restore seeks arrays and checks replayed controls before new output", async () => {
	const replayId = "purchase-log";
	const state = { version: 1, replayId, offset: 4, watermark: 10, clock: 0 };
	const ctx = { signal: new AbortController().signal };
	const list = [...boundary];
	Object.defineProperty(list, 0, {
		get() {
			throw new Error("unexpected rescan");
		},
	});
	const source = beamSource(list, { replayId });
	source.restoreState(state, ctx);
	const events = await Array.fromAsync(source.openWithCheckpoints(ctx));
	assert.deepEqual(events[0], { kind: "record", value: 5, timestamp: 9 });
	assert.deepEqual(source.snapshotState(ctx), {
		...state,
		offset: boundary.length,
		watermark: Infinity,
		clock: 1,
	});
	for (const input of [
		[],
		() => [element(1, 0)],
		() => [element(1, 0), tick(7), element(3, 9), watermark(10)],
	]) {
		const reader = beamSource(input, { replayId });
		reader.restoreState(state, ctx);
		await assert.rejects(
			Array.fromAsync(reader.openWithCheckpoints(ctx)),
			/before the checkpoint/,
		);
	}
	for (const invalid of [
		null,
		3,
		{},
		{ ...state, offset: -1 },
		{ ...state, clock: 0.1 },
		{ ...state, watermark: NaN },
	]) {
		assert.throws(
			() => source.restoreState(invalid, ctx),
			/Invalid Beam source checkpoint/,
		);
	}
});

test("live Beam readers opt in to replay and receive cancellation from the job", {
	timeout: 5000,
}, async () => {
	const ready = Promise.withResolvers();
	const closed = Promise.withResolvers();
	const input = {
		async *iterateEvents({ signal }) {
			try {
				yield element(1, 0);
				ready.resolve();
				await new Promise((resolve) =>
					signal.addEventListener("abort", resolve, { once: true }),
				);
			} finally {
				closed.resolve();
			}
		},
	};
	const source = beamSource(input);
	const checkpoints = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 1000,
	});
	checkpoints.fromSource(source).sinkTo(collectSink());
	await assert.rejects(
		checkpoints.execute("unsafe-replay"),
		/checkpoint snapshot and restore support/,
	);
	const env = new StreamExecutionEnvironment();
	env.fromSource(source).sinkTo(collectSink());
	const job = env.submit("cancel-beam");
	await ready.promise;
	job.cancel(new Error("cancel Beam"));
	await assert.rejects(job.completion, /cancel Beam/);
	await closed.promise;
});

test("Beam rejects invalid clocks, malformed events and data after infinity", async () => {
	assert.throws(() => beamSource([], { replayId: " " }), /nonempty/);
	for (const [events, error] of [
		[[element("x", 0.5)], /element timestamp/],
		[[element("x", 8640000000000001)], /element timestamp/],
		[[watermark(NaN)], /increasing/],
		[[watermark(-Infinity)], /increasing/],
		[[watermark(10), watermark(10)], /increasing/],
		[[watermark(Infinity), element(1, 0)], /after final/],
		[[tick(8), tick(7)], /processing clock/],
		[[{ kind: "unknown" }], /Unknown Beam/],
	]) {
		const ctx = { signal: new AbortController().signal };
		await assert.rejects(
			Array.fromAsync(beamSource(events).openWithCheckpoints(ctx)),
			error,
		);
	}
});

test("reusing a one-shot event iterator reports how to open a fresh log", async () => {
	const ctx = { signal: new AbortController().signal };
	const oneShot = (async function* () {
		yield element(42, 1);
	})();
	for (const input of [boundary.values(), () => oneShot]) {
		const source = beamSource(input);
		await Array.fromAsync(source.openWithCheckpoints(ctx));
		await assert.rejects(
			Array.fromAsync(source.openWithCheckpoints(ctx)),
			/iterator already consumed/,
		);
	}
});

test("a run of Beam processing ticks lets cancellation reach the reader", async () => {
	const controller = new AbortController();
	let ticks = 0;
	let closed = false;
	const source = beamSource(function* () {
		try {
			for (; ticks < 70_000; ticks++) {
				yield tick(ticks);
			}
		} finally {
			closed = true;
		}
	});
	const iterator = source.openWithCheckpoints({ signal: controller.signal });
	setImmediate(() => controller.abort(new Error("stop clock")));
	await assert.rejects(iterator.next(), /stop clock/);
	assert.ok(closed);
	assert.ok(ticks < 70_000);
});
