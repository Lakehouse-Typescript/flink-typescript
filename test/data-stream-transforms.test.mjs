import assert from "node:assert/strict";
import test from "node:test";
import { DataStream } from "../dist/stream/data-stream.js";
import { keyedValueToken } from "../dist/stream/managed-state.js";
import { WatermarkStrategy } from "../dist/stream/watermarks.js";

function harness(build) {
	const registrations = [];
	const environment = {
		nextNodeId: 2,
		addTransform(
			parentNodeId,
			name,
			transform,
			{
				parallelism = 1,
				parallelizable = false,
				rescaleState,
				inputPartitioner,
			} = {},
		) {
			registrations.push({
				parentNodeId,
				name,
				transform: (input, ...args) =>
					transform(asAsyncIterable(input), ...args),
				parallelism,
				parallelizable,
				rescaleState,
				inputPartitioner,
			});
			return this.nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
		setNodeParallelism() {},
		setNodeUid() {},
		markNodeKeyedStateful() {},
		addUnion() {},
		registerSink() {},
	};
	const input = new DataStream(environment, 1);
	const output = build(input);
	return { environment, input, output, registration: registrations.at(-1) };
}

function asAsyncIterable(input) {
	if (typeof input?.[Symbol.asyncIterator] === "function") return input;
	return (async function* () {
		yield* input;
	})();
}

test("DataStream partitioning methods configure the next graph edge", () => {
	const modes = [
		["rebalance", (stream) => stream.rebalance()],
		["shuffle", (stream) => stream.shuffle()],
		["rescale", (stream) => stream.rescale()],
		["forward", (stream) => stream.forward()],
		["global", (stream) => stream.global()],
	];
	for (const [kind, select] of modes) {
		const { output, registration } = harness((stream) =>
			select(stream).map((value) => value),
		);
		assert.equal(registration.inputPartitioner.kind, kind);
		assert.equal(output.inputPartitioner, undefined);
	}

	const { registration } = harness((stream) =>
		stream
			.partitionCustom(
				(key, count) => key % count,
				(value) => value.id,
			)
			.map((value) => value),
	);
	assert.equal(registration.inputPartitioner.kind, "custom");
	assert.equal(registration.inputPartitioner.selectKey({ id: 7 }), 7);
	assert.equal(registration.inputPartitioner.partition(7, 4), 3);
});

function context(overrides = {}) {
	return {
		executionId: "direct-transform-test",
		jobName: "direct-transform-test",
		signal: new AbortController().signal,
		restoredState: new Map(),
		checkpointingEnabled: true,
		checkpointIntervalMs: 10,
		...overrides,
	};
}

async function collect(input) {
	const values = [];
	for await (const value of input) values.push(value);
	return values;
}

test("record transforms preserve controls and side output selects matching records", async () => {
	const barrier = { kind: "checkpoint", checkpointId: 3n, states: new Map() };
	const watermark = { kind: "watermark", timestamp: 9 };
	const sideOutput = {
		kind: "side-output",
		tagId: "chosen",
		value: "side",
		timestamp: 4,
	};
	const otherSideOutput = {
		kind: "side-output",
		tagId: "other",
		value: "ignored",
		timestamp: 5,
	};
	const input = [
		{ value: 1, timestamp: 2 },
		barrier,
		watermark,
		sideOutput,
		otherSideOutput,
		{ value: 2, timestamp: 3 },
	];

	const mapped = harness((stream) => stream.map((value) => value * 10));
	assert.deepEqual(await collect(mapped.registration.transform(input)), [
		{ value: 10, timestamp: 2 },
		barrier,
		watermark,
		sideOutput,
		otherSideOutput,
		{ value: 20, timestamp: 3 },
	]);

	const flatMapped = harness((stream) =>
		stream.flatMap(async function* (value) {
			if (value === 1) {
				yield value;
				yield value + 10;
			}
		}),
	);
	assert.deepEqual(await collect(flatMapped.registration.transform(input)), [
		{ value: 1, timestamp: 2 },
		{ value: 11, timestamp: 2 },
		barrier,
		watermark,
		sideOutput,
		otherSideOutput,
	]);

	const filtered = harness((stream) =>
		stream.filter((value) => value % 2 === 0),
	);
	assert.deepEqual(await collect(filtered.registration.transform(input)), [
		barrier,
		watermark,
		sideOutput,
		otherSideOutput,
		{ value: 2, timestamp: 3 },
	]);

	const selected = harness((stream) => stream.getSideOutput({ id: "chosen" }));
	assert.deepEqual(await collect(selected.registration.transform(input)), [
		barrier,
		watermark,
		{ value: "side", timestamp: 4 },
	]);
});

test("timestamp assignment and watermark generation validate and restore state", async () => {
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const sideOutput = {
		kind: "side-output",
		tagId: "late",
		value: 0,
		timestamp: 0,
	};
	const assigned = harness((stream) =>
		stream.assignTimestamps(({ time }) => new Date(time)),
	);
	assert.deepEqual(
		await collect(
			assigned.registration.transform([
				{ value: { time: 7 }, timestamp: undefined },
				barrier,
				sideOutput,
			]),
		),
		[{ value: { time: 7 }, timestamp: 7 }, barrier, sideOutput],
	);
	await assert.rejects(
		collect(
			assigned.registration.transform([{ value: "bad", timestamp: undefined }]),
		),
		/safe integer milliseconds/u,
	);

	const generated = harness((stream) =>
		stream.withWatermarks(WatermarkStrategy.forBoundedOutOfOrderness(2)),
	);
	const output = await collect(
		generated.registration.transform(
			[
				{ value: "a", timestamp: 10 },
				{ kind: "watermark", timestamp: 8 },
				{ value: "b", timestamp: 12 },
				sideOutput,
				barrier,
			],
			context(),
		),
	);
	// The generator replaces event time, so it drops the upstream watermark 8.
	assert.deepEqual(output, [
		{ value: "a", timestamp: 10 },
		{ kind: "watermark", timestamp: 7 },
		{ value: "b", timestamp: 12 },
		{ kind: "watermark", timestamp: 9 },
		sideOutput,
		{
			kind: "checkpoint",
			checkpointId: 1n,
			states: new Map([
				[
					"operator:2",
					{
						currentWatermark: 9,
						splits: [{ currentWatermark: 9, maximumTimestamp: 12 }],
					},
				],
			]),
		},
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);

	const restored = await collect(
		generated.registration.transform(
			[
				{ value: "c", timestamp: 14 },
				{ kind: "watermark", timestamp: 9 },
			],
			context({
				restoredState: new Map([
					[
						"operator:2",
						{
							maximumTimestamp: 12,
							currentWatermark: 9,
						},
					],
				]),
			}),
		),
	);
	assert.deepEqual(restored, [
		{ value: "c", timestamp: 14 },
		{ kind: "watermark", timestamp: 11 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);
	await assert.rejects(
		collect(
			generated.registration.transform(
				[],
				context({
					restoredState: new Map([
						["operator:2", { maximumTimestamp: 1.5, currentWatermark: 0 }],
					]),
				}),
			),
		),
		/Invalid restored watermark generator state/u,
	);
});

test("keyed reduce forwards controls, restores accumulators, and validates rescaling", async () => {
	const reduced = harness((stream) =>
		stream
			.keyBy(({ key }) => key)
			.reduce((left, right) => ({
				key: left.key,
				count: left.count + right.count,
			})),
	);
	const token = keyedValueToken("a");
	const controls = [
		{ kind: "side-output", tagId: "late", value: 0, timestamp: 0 },
		{ kind: "watermark", timestamp: 5 },
		{ kind: "checkpoint", checkpointId: 2n, states: new Map() },
	];
	const restoredState = new Map([
		[
			token,
			{
				key: "a",
				value: { key: "a", count: 2 },
			},
		],
	]);
	const output = await collect(
		reduced.registration.transform(
			[{ value: { key: "a", count: 3 }, timestamp: 4 }, ...controls],
			context({ restoredState: new Map([["operator:2", restoredState]]) }),
		),
	);
	assert.deepEqual(output.slice(0, 3), [
		{ value: { key: "a", count: 5 }, timestamp: 4 },
		...controls.slice(0, 2),
	]);
	assert.equal(output[3]?.states.get("operator:2").get(token)?.value.count, 5);

	const rescale = reduced.registration.rescaleState;
	assert.equal(typeof rescale, "function");
	assert.throws(
		() => rescale({ states: new Map(), oldParallelism: 1, newParallelism: 2 }),
		/every saved subtask/u,
	);
	assert.throws(
		() =>
			rescale({
				states: new Map([
					[undefined, new Map([["bad", { key: "a", value: 1 }]])],
				]),
				oldParallelism: 1,
				newParallelism: 2,
			}),
		/invalid key entry/u,
	);
	assert.throws(
		() =>
			rescale({
				states: new Map([[undefined, []]]),
				oldParallelism: 1,
				newParallelism: 1,
			}),
		/requires map state/u,
	);
	assert.throws(
		() =>
			rescale({
				states: new Map([[0, restoredState]]),
				oldParallelism: 1,
				newParallelism: 2,
			}),
		/invalid saved subtask index/u,
	);
	const rescaled = rescale({
		states: new Map([[undefined, restoredState]]),
		oldParallelism: 1,
		newParallelism: 2,
	});
	assert.deepEqual([...rescaled.keys()], [0, 1]);
	assert.equal(
		[...rescaled.values()].reduce((total, state) => total + state.size, 0),
		1,
	);
});

test("sync keyed reduce forwards controls and checkpoints restored integer-key state", async () => {
	const reduced = harness((stream) =>
		stream
			.keyBySync(({ key }) => key)
			.reduceSync((left, right) => ({
				key: left.key,
				count: left.count + right.count,
			})),
	);
	const token = keyedValueToken(0);
	const controls = [
		{ kind: "side-output", tagId: "late", value: 0, timestamp: 0 },
		{ kind: "watermark", timestamp: 5 },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "checkpoint", checkpointId: 3n, states: new Map() },
	];
	const restoredState = new Map([
		[
			token,
			{
				key: 0,
				value: { key: 0, count: 2 },
			},
		],
	]);
	const output = await collect(
		reduced.registration.transform(
			[{ value: { key: 0, count: 3 }, timestamp: 4 }, ...controls],
			context({ restoredState: new Map([["operator:2", restoredState]]) }),
		),
	);
	assert.deepEqual(output.slice(0, 4), [
		{ value: { key: 0, count: 5 }, timestamp: 4 },
		...controls.slice(0, 3),
	]);
	assert.equal(output[4]?.states.get("operator:2").get(token)?.value.count, 5);
});

test("window checkpoints restore fired windows for late updates and rescale", async () => {
	const windowed = harness((stream) =>
		stream
			.windowTumbling(10)
			.allowedLateness(5)
			.reduce((left, right) => left + right),
	);
	const first = await collect(
		windowed.registration.transform(
			[
				{ value: 2, timestamp: 1 },
				{ kind: "watermark", timestamp: 9 },
				{ kind: "checkpoint", checkpointId: 7n, states: new Map() },
			],
			context(),
		),
	);
	assert.equal(first[0]?.value, 2);
	const barrier = first.find((element) => element.kind === "checkpoint");
	assert.ok(barrier);
	const saved = barrier.states.get("operator:2");
	assert.equal(saved.currentWatermark, 9);
	assert.equal([...saved.windows.values()][0]?.windows.get(0)?.fired, true);

	const resumed = await collect(
		windowed.registration.transform(
			[
				{ value: 3, timestamp: 2 },
				{ kind: "watermark", timestamp: 14 },
			],
			context({ restoredState: new Map([["operator:2", saved]]) }),
		),
	);
	assert.deepEqual(resumed, [
		{ value: 5, timestamp: 9 },
		{ kind: "watermark", timestamp: 14 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);

	const rescale = windowed.registration.rescaleState;
	const split = rescale({
		states: new Map([[undefined, saved]]),
		oldParallelism: 1,
		newParallelism: 2,
	});
	assert.deepEqual([...split.keys()], [0, 1]);
	assert.ok([...split.values()].every((state) => state.currentWatermark === 9));
	assert.throws(
		() => rescale({ states: new Map(), oldParallelism: 1, newParallelism: 2 }),
		/every saved subtask/u,
	);
	const emptyWindowState = {
		version: 2,
		windows: new Map(),
		currentWatermark: 0,
	};
	assert.throws(
		() =>
			rescale({
				states: new Map([
					[0, emptyWindowState],
					[1, { ...emptyWindowState, currentWatermark: 1 }],
				]),
				oldParallelism: 2,
				newParallelism: 1,
			}),
		/different saved watermarks/u,
	);
	assert.throws(
		() =>
			rescale({
				states: new Map([
					[0, emptyWindowState],
					[2, emptyWindowState],
				]),
				oldParallelism: 2,
				newParallelism: 1,
			}),
		/invalid saved subtask index/u,
	);
	for (const invalid of [
		{ version: 1, windows: new Map(), currentWatermark: 0 },
		{ version: 2, windows: "invalid", currentWatermark: 0 },
		{
			version: 2,
			windows: new Map([["key", { key: "key", windows: "invalid" }]]),
			currentWatermark: 0,
		},
		{
			version: 2,
			windows: new Map([
				[
					"key",
					{
						key: "key",
						windows: new Map([[0, { end: 10, fired: false }]]),
					},
				],
			]),
			currentWatermark: 0,
		},
	]) {
		assert.throws(
			() =>
				rescale({
					states: new Map([[undefined, invalid]]),
					oldParallelism: 1,
					newParallelism: 2,
				}),
			/event-time window/iu,
		);
	}
	await assert.rejects(
		collect(
			windowed.registration.transform(
				[],
				context({
					restoredState: new Map([["operator:2", { version: 1 }]]),
				}),
			),
		),
		/Invalid restored event-time window checkpoint/u,
	);
	await assert.rejects(
		collect(
			windowed.registration.transform(
				[],
				context({
					restoredState: new Map([["operator:2", null]]),
				}),
			),
		),
		/Invalid restored event-time window checkpoint/u,
	);
});

test("window assignment handles negative timestamps, dynamic sessions, and overflow", async () => {
	const negative = harness((stream) =>
		stream.windowTumbling(10, 3).reduce((left, right) => left + right),
	);
	assert.deepEqual(
		await collect(
			negative.registration.transform(
				[
					{ value: 2, timestamp: -1 },
					{ kind: "watermark", timestamp: 2 },
				],
				context(),
			),
		),
		[
			{ value: 2, timestamp: 2 },
			{ kind: "watermark", timestamp: 2 },
			{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
		],
	);

	const sessions = harness((stream) =>
		stream
			.windowSession((value) => value.gap)
			.reduce((left, right) => ({
				total: left.total + right.total,
				gap: right.gap,
			})),
	);
	assert.deepEqual(
		await collect(
			sessions.registration.transform(
				[
					{ value: { gap: 20, total: 1 }, timestamp: 1 },
					{ value: { gap: 2, total: 2 }, timestamp: 5 },
					{ kind: "watermark", timestamp: 20 },
				],
				context(),
			),
		),
		[
			{ value: { total: 3, gap: 2 }, timestamp: 20 },
			{ kind: "watermark", timestamp: 20 },
			{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
		],
	);

	const keyedSliding = harness((stream) =>
		stream
			.keyBy(({ key }) => key)
			.windowSliding(10, 5)
			.reduce((left, right) => left + right),
	);
	assert.deepEqual(
		(
			await collect(
				keyedSliding.registration.transform(
					[
						{ value: { key: "a", value: 1 }, timestamp: 6 },
						{ kind: "watermark", timestamp: 14 },
					],
					context(),
				),
			)
		)
			.filter((element) => !("kind" in element))
			.map(({ value, timestamp }) => ({ value, timestamp })),
		[
			{ value: { key: "a", value: 1 }, timestamp: 9 },
			{ value: { key: "a", value: 1 }, timestamp: 14 },
		],
	);

	const overflow = harness((stream) =>
		stream.windowTumbling(10).reduce((left, right) => left + right),
	);
	await assert.rejects(
		collect(
			overflow.registration.transform(
				[{ value: 1, timestamp: Number.MAX_SAFE_INTEGER }],
				context(),
			),
		),
		/exceeds safe integer milliseconds/u,
	);
});

test("event-time windows require timestamps and route records after cleanup", async () => {
	const windowed = harness((stream) =>
		stream
			.windowTumbling(10)
			.sideOutputLateData({ id: "late" })
			.reduce((left, right) => left + right),
	);

	const output = await collect(
		windowed.registration.transform(
			[
				{ value: 1, timestamp: 1 },
				{ kind: "watermark", timestamp: 9 },
				{ kind: "watermark", timestamp: 9 },
				{ value: 2, timestamp: 2 },
			],
			context(),
		),
	);
	assert.deepEqual(output, [
		{ value: 1, timestamp: 9 },
		{ kind: "watermark", timestamp: 9 },
		{ kind: "side-output", tagId: "late", value: 2, timestamp: 2 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);

	await assert.rejects(
		collect(
			windowed.registration.transform(
				[{ value: 1, timestamp: undefined }],
				context(),
			),
		),
		/require timestamps/u,
	);

	const globalWindow = harness((stream) => stream.windowTumbling(10));
	assert.throws(() => globalWindow.output.setParallelism(2), /parallelism 1/u);
	assert.throws(
		() => globalWindow.output.allowedLateness(-1),
		/Allowed lateness/u,
	);

	const invalidSession = harness((stream) =>
		stream
			.windowSession((value) => value.gap)
			.reduce((left, right) => left + right),
	);
	await assert.rejects(
		collect(
			invalidSession.registration.transform(
				[{ value: { gap: 0 }, timestamp: 0 }],
				context(),
			),
		),
		/Session gap/u,
	);
});

test("session windows replace deadlines and discard expired restored windows", async () => {
	const windowed = harness((stream) =>
		stream
			.windowSession((value) => value.gap)
			.reduce((left, right) => ({
				gap: Math.max(left.gap, right.gap),
				value: left.value + right.value,
			})),
	);
	const sideOutput = {
		kind: "side-output",
		tagId: "other",
		value: "kept",
		timestamp: 0,
	};
	const merged = await collect(
		windowed.registration.transform(
			[
				sideOutput,
				{ value: { gap: 2, value: 1 }, timestamp: 0 },
				{ value: { gap: 20, value: 2 }, timestamp: 1 },
				{ kind: "watermark", timestamp: 20 },
			],
			context(),
		),
	);
	assert.deepEqual(merged, [
		sideOutput,
		{ value: { gap: 20, value: 3 }, timestamp: 20 },
		{ kind: "watermark", timestamp: 20 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);

	const bridged = await collect(
		windowed.registration.transform(
			[
				{ value: { gap: 5, value: 1 }, timestamp: 0 },
				{ value: { gap: 5, value: 2 }, timestamp: 10 },
				{ value: { gap: 7, value: 3 }, timestamp: 4 },
				{ kind: "watermark", timestamp: 14 },
			],
			context(),
		),
	);
	assert.deepEqual(bridged, [
		{ value: { gap: 7, value: 6 }, timestamp: 14 },
		{ kind: "watermark", timestamp: 14 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);

	const token = keyedValueToken(undefined);
	const restored = {
		version: 2,
		windows: new Map([
			[
				token,
				{
					key: undefined,
					windows: new Map([
						[
							0,
							{
								end: 1,
								value: { gap: 1, value: 4 },
								fired: false,
							},
						],
					]),
				},
			],
		]),
		currentWatermark: 10,
	};
	const recovered = await collect(
		windowed.registration.transform(
			[
				{ value: { gap: 2, value: 5 }, timestamp: 20 },
				{ kind: "watermark", timestamp: 21 },
			],
			context({ restoredState: new Map([["operator:2", restored]]) }),
		),
	);
	assert.deepEqual(recovered, [
		{ value: { gap: 2, value: 5 }, timestamp: 21 },
		{ kind: "watermark", timestamp: 21 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	]);
});
