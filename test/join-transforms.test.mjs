import assert from "node:assert/strict";
import test from "node:test";
import {
	DataStream,
	KeyedConnectedStreams,
} from "../dist/stream/data-stream.js";
import {
	EventTimeSessionWindows,
	ProcessingTimeSessionWindows,
	SlidingEventTimeWindows,
	SlidingProcessingTimeWindows,
	TumblingEventTimeWindows,
	TumblingProcessingTimeWindows,
} from "../dist/stream/window-join.js";
import { KeyedStateBackend } from "../dist/stream/managed-state.js";
import { OutputTag } from "../dist/stream/types.js";

function twoInputHarness(build) {
	const registrations = [];
	let nextNodeId = 3;
	const environment = {
		addTwoInputTransform(
			inputNodeIds,
			name,
			transform,
			{ parallelism = 1, rescaleState, inputDistributions } = {},
		) {
			registrations.push({
				inputNodeIds,
				name,
				transform,
				parallelism,
				rescaleState,
				inputDistributions,
			});
			return nextNodeId++;
		},
		stream(nodeId) {
			return new DataStream(this, nodeId);
		},
	};
	const left = new DataStream(environment, 1);
	const right = new DataStream(environment, 2);
	const output = build(left, right);
	return { output, registration: registrations.at(-1) };
}

function context(overrides = {}) {
	return {
		executionId: "join-transforms-test",
		jobName: "join-transforms-test",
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

async function* from(values) {
	yield* values;
}

test("interval join applies exclusive bounds, timestamps pairs, and emits side output", async () => {
	const side = new OutputTag("joined-pair");
	let opened = 0;
	let closed = 0;
	const { registration } = twoInputHarness((left, right) =>
		left
			.keyBy((value) => value.key)
			.intervalJoin(right.keyBy((value) => value.key))
			.between(-2, 2)
			.lowerBoundExclusive()
			.upperBoundExclusive()
			.process({
				open() {
					opened += 1;
				},
				processElement(leftValue, rightValue, callback, output) {
					output.collect({
						left: leftValue.value,
						right: rightValue.value,
						leftTimestamp: callback.leftTimestamp(),
						rightTimestamp: callback.rightTimestamp(),
						timestamp: callback.timestamp(),
					});
					callback.output(side, "pair");
				},
				close() {
					closed += 1;
				},
			}),
	);
	const output = await collect(
		registration.transform(
			[
				from([{ value: { key: "a", value: "left" }, timestamp: 10 }]),
				from([
					{ value: { key: "a", value: "lower" }, timestamp: 8 },
					{ value: { key: "a", value: "match" }, timestamp: 9 },
					{ value: { key: "a", value: "upper" }, timestamp: 12 },
					{ value: { key: "b", value: "other-key" }, timestamp: 10 },
				]),
			],
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[
			{
				value: {
					left: "left",
					right: "match",
					leftTimestamp: 10,
					rightTimestamp: 9,
					timestamp: 10,
				},
				timestamp: 10,
			},
		],
	);
	assert.deepEqual(
		output.filter((element) => element.kind === "side-output"),
		[
			{
				kind: "side-output",
				tagId: "joined-pair",
				value: "pair",
				timestamp: 10,
			},
		],
	);
	assert.equal(opened, 1);
	assert.equal(closed, 1);
	assert.throws(
		() =>
			twoInputHarness((left, right) =>
				left
					.keyBy((value) => value)
					.intervalJoin(right.keyBy((value) => value))
					.between(2, -2),
			),
		/lower bound must not exceed/u,
	);
	for (const exclude of [
		(window) => window.lowerBoundExclusive(),
		(window) => window.upperBoundExclusive(),
	]) {
		assert.throws(
			() =>
				twoInputHarness((left, right) =>
					exclude(
						left
							.keyBy((value) => value)
							.intervalJoin(right.keyBy((value) => value))
							.between(5, 5),
					).process({ processElement() {} }),
				),
			/bounds \[5, 5\] with their exclusive ends left out match no records/u,
		);
	}
	assert.throws(
		() =>
			twoInputHarness((left, right) =>
				left
					.keyBy((value) => value)
					.intervalJoin(right.keyBy((value) => value))
					.between(Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER)
					.lowerBoundExclusive()
					.process({ processElement() {} }),
			),
		/Exclusive interval join bounds/u,
	);
	assert.throws(
		() =>
			twoInputHarness((left, right) =>
				left
					.keyBy((value) => value)
					.intervalJoin(right.keyBy((value) => value))
					.between(1.5, 2),
			),
		/safe integer milliseconds/u,
	);
});

test("interval join keeps duplicate timestamp pairs across key-index eviction", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.keyBy((value) => value.key)
			.intervalJoin(right.keyBy((value) => value.key))
			.between(0, 0)
			.process({
				processElement(leftValue, rightValue, _context, output) {
					output.collect({
						key: leftValue.key,
						left: leftValue.id,
						right: rightValue.id,
					});
				},
			}),
	);
	const left = Array.from({ length: 9 }, (_, key) =>
		[0, 1].map((copy) => ({
			value: { key, id: `left-${key}-${copy}` },
			timestamp: 0,
		})),
	).flat();
	const right = Array.from({ length: 9 }, (_, key) =>
		[0, 1].map((copy) => ({
			value: { key, id: `right-${key}-${copy}` },
			timestamp: 0,
		})),
	).flat();
	const output = await collect(
		registration.transform([from(left), from(right)], context()),
	);
	const pairs = output
		.filter((element) => !("kind" in element))
		.map(({ value }) => `${value.key}:${value.left}:${value.right}`)
		.sort();
	const expected = Array.from({ length: 9 }, (_, key) =>
		[0, 1].flatMap((leftCopy) =>
			[0, 1].map(
				(rightCopy) =>
					`${key}:left-${key}-${leftCopy}:right-${key}-${rightCopy}`,
			),
		),
	)
		.flat()
		.sort();

	assert.deepEqual(pairs, expected);
});

test("interval join matches either arrival order, ignores late records, and validates timestamps", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.keyBy((value) => value.key)
			.intervalJoin(right.keyBy((value) => value.key))
			.between(-1, 1)
			.process(() => ({
				processElement(leftValue, rightValue, callback, output) {
					output.collect({
						left: leftValue.label,
						right: rightValue.label,
						time: callback.timestamp(),
					});
				},
			})),
	);
	const output = await collect(
		registration.transform(
			[
				(async function* () {
					await new Promise((resolve) => setTimeout(resolve, 5));
					yield { value: { key: "a", label: "left" }, timestamp: 10 };
				})(),
				from([{ value: { key: "a", label: "right" }, timestamp: 9 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[{ value: { left: "left", right: "right", time: 10 }, timestamp: 10 }],
	);

	// Each late record would join the buffered record on the other input,
	// which the watermark at 10 has not cleaned up yet, if it were accepted.
	const late = await collect(
		registration.transform(
			[
				(async function* () {
					yield { value: { key: "a", label: "left" }, timestamp: 10 };
					yield { kind: "watermark", timestamp: 10 };
					await new Promise((resolve) => setTimeout(resolve, 30));
				})(),
				(async function* () {
					yield { kind: "watermark", timestamp: 10 };
					await new Promise((resolve) => setTimeout(resolve, 10));
					yield { value: { key: "a", label: "late-right" }, timestamp: 9 };
				})(),
			],
			context(),
		),
	);
	assert.deepEqual(
		late.filter((element) => !("kind" in element)),
		[],
	);

	const lateLeft = await collect(
		registration.transform(
			[
				(async function* () {
					yield { kind: "watermark", timestamp: 10 };
					await new Promise((resolve) => setTimeout(resolve, 10));
					yield { value: { key: "a", label: "late-left" }, timestamp: 9 };
				})(),
				(async function* () {
					yield { value: { key: "a", label: "right" }, timestamp: 10 };
					yield { kind: "watermark", timestamp: 10 };
					await new Promise((resolve) => setTimeout(resolve, 30));
				})(),
			],
			context(),
		),
	);
	assert.deepEqual(
		lateLeft.filter((element) => !("kind" in element)),
		[],
	);

	await assert.rejects(
		collect(
			registration.transform(
				[from([{ value: { key: "a" } }]), from([])],
				context(),
			),
		),
		/require event-time timestamps/u,
	);
	await assert.rejects(
		collect(
			registration.transform(
				[from([{ value: { key: "a" }, timestamp: Number.NaN }]), from([])],
				context(),
			),
		),
		/safe integer millisecond timestamps/u,
	);

	const { registration: overflow } = twoInputHarness((left, right) =>
		left
			.keyBy((value) => value.key)
			.intervalJoin(right.keyBy((value) => value.key))
			.between(0, 1)
			.process({ processElement() {} }),
	);
	await assert.rejects(
		collect(
			overflow.transform(
				[
					from([{ value: { key: "a" }, timestamp: Number.MAX_SAFE_INTEGER }]),
					from([]),
				],
				context(),
			),
		),
		/Interval join timestamp exceeds safe integer range/u,
	);
});

test("interval join matches buffered records at timestamps -0 and 0 alike", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.keyBy((value) => value.key)
			.intervalJoin(right.keyBy((value) => value.key))
			.between(-5, 5)
			.process(() => ({
				processElement(leftValue, rightValue, callback, output) {
					output.collect(
						`${leftValue.label}-${rightValue.label}@${callback.leftTimestamp()}`,
					);
				},
			})),
	);
	let leftBuffered;
	const leftRead = new Promise((resolve) => {
		leftBuffered = resolve;
	});
	const output = await collect(
		registration.transform(
			[
				(async function* () {
					yield { value: { key: "a", label: "minus-zero" }, timestamp: -0 };
					yield { value: { key: "a", label: "zero" }, timestamp: 0 };
					leftBuffered();
				})(),
				(async function* () {
					// The right record must find both left records in the buffer.
					await leftRead;
					yield { value: { key: "a", label: "right" }, timestamp: 1 };
				})(),
			],
			context(),
		),
	);
	assert.deepEqual(
		output
			.filter((element) => !("kind" in element))
			.map((element) => element.value)
			.sort(),
		["minus-zero-right@0", "zero-right@0"],
	);
});

test("interval join handles zero-width bounds and discards out-of-range pairs", async () => {
	const { registration: exactMatch } = twoInputHarness((left, right) =>
		left
			.keyBy((value) => value.key)
			.intervalJoin(right.keyBy((value) => value.key))
			.between(0, 0)
			.process({
				processElement(leftValue, rightValue, callback, output) {
					output.collect({
						left: leftValue.value,
						right: rightValue.value,
						timestamp: callback.timestamp(),
					});
				},
			}),
	);
	const matched = await collect(
		exactMatch.transform(
			[
				from([{ value: { key: "a", value: "left" }, timestamp: 5 }]),
				from([{ value: { key: "a", value: "right" }, timestamp: 5 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		matched.filter((element) => !("kind" in element)),
		[{ value: { left: "left", right: "right", timestamp: 5 }, timestamp: 5 }],
	);

	const { registration: outside } = twoInputHarness((left, right) =>
		left
			.keyBy((value) => value.key)
			.intervalJoin(right.keyBy((value) => value.key))
			.between(-1, 1)
			.process({
				processElement(_left, _right, _callback, output) {
					output.collect("unexpected");
				},
			}),
	);
	const delayedLeft = (async function* () {
		await new Promise((resolve) => setTimeout(resolve, 15));
		yield { value: { key: "a", value: "left" }, timestamp: 1 };
	})();
	const earlyRight = from([
		{ value: { key: "a", value: "right" }, timestamp: 100 },
	]);
	const unmatched = await collect(
		outside.transform([delayedLeft, earlyRight], context()),
	);
	assert.deepEqual(
		unmatched.filter((element) => !("kind" in element)),
		[],
	);
});

test("window join fires final bounded windows and supports flat pair output", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.join(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(TumblingEventTimeWindows.of(10))
			.flatApply({
				open() {},
				join(leftValue, rightValue, output) {
					output.collect(`${leftValue.value}:${rightValue.value}`);
				},
				close() {},
			}),
	);
	const output = await collect(
		registration.transform(
			[
				from([{ value: { key: "same", value: "L" }, timestamp: 1 }]),
				from([{ value: { key: "same", value: "R" }, timestamp: 8 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[{ value: "L:R", timestamp: 9 }],
	);

	const { registration: sessionRegistration } = twoInputHarness((left, right) =>
		left
			.join(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(EventTimeSessionWindows.withGap(5))
			.apply({
				join: (leftValue, rightValue) =>
					`${leftValue.value}:${rightValue.value}`,
			}),
	);
	const sessionOutput = await collect(
		sessionRegistration.transform(
			[
				from([{ value: { key: "same", value: "L" }, timestamp: 1 }]),
				from([{ value: { key: "same", value: "R" }, timestamp: 3 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		sessionOutput.filter((element) => !("kind" in element)),
		[{ value: "L:R", timestamp: 7 }],
	);

	const { registration: mappedRegistration } = twoInputHarness((left, right) =>
		left
			.join(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(TumblingEventTimeWindows.of(10))
			.apply({
				join: (leftValue, rightValue) =>
					`${leftValue.value}+${rightValue.value}`,
			}),
	);
	const mapped = await collect(
		mappedRegistration.transform(
			[
				from([{ value: { key: 1, value: "one" }, timestamp: 2 }]),
				from([{ value: { key: 1, value: "two" }, timestamp: 7 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		mapped.filter((element) => !("kind" in element)),
		[{ value: "one+two", timestamp: 9 }],
	);

	const { registration: appliedRegistration } = twoInputHarness((left, right) =>
		left
			.join(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(TumblingEventTimeWindows.of(10))
			.apply({
				join(leftValue, rightValue, output) {
					output.collect(`${leftValue.value}-${rightValue.value}`);
				},
			}),
	);
	const applied = await collect(
		appliedRegistration.transform(
			[
				from([{ value: { key: "same", value: "L" }, timestamp: 1 }]),
				from([{ value: { key: "same", value: "R" }, timestamp: 8 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		applied.filter((element) => !("kind" in element)),
		[{ value: "L-R", timestamp: 9 }],
	);
});

test("window co-group accepts out-of-order records while their window stays open", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.coGroup(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(TumblingEventTimeWindows.of(10))
			.apply({
				coGroup(leftValues, rightValues, output) {
					output.collect({ left: [...leftValues], right: [...rightValues] });
				},
			}),
	);
	const output = await collect(
		registration.transform(
			[
				from([
					{ kind: "watermark", timestamp: 3 },
					{ value: { key: "a", side: "left" }, timestamp: 1 },
				]),
				from([
					{ kind: "watermark", timestamp: 3 },
					{ value: { key: "a", side: "right" }, timestamp: 1 },
				]),
			],
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[
			{
				value: {
					left: [{ key: "a", side: "left" }],
					right: [{ key: "a", side: "right" }],
				},
				timestamp: 9,
			},
		],
	);
});

test("sliding window co-group emits each overlapping window", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.coGroup(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(SlidingEventTimeWindows.of(10, 5))
			.apply({
				coGroup(leftValues, rightValues, output) {
					output.collect({ left: [...leftValues], right: [...rightValues] });
				},
			}),
	);
	const output = await collect(
		registration.transform(
			[
				from([{ value: { key: "same", value: "L" }, timestamp: 5 }]),
				from([{ value: { key: "same", value: "R" }, timestamp: 5 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		output
			.filter((element) => !("kind" in element))
			.map(({ timestamp }) => timestamp),
		[9, 14],
	);
});

test("bounded processing-time joins emit before the final watermark and checkpoint", async (t) => {
	t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 100 });
	const { registration } = twoInputHarness((left, right) =>
		left
			.join(right)
			.where(() => 1)
			.equalTo(() => 1)
			.window(SlidingProcessingTimeWindows.of(10, 5))
			.apply(() => ({ join: (a, b) => a + b })),
	);
	const input = (value) =>
		from([
			{ value },
			{ kind: "watermark", timestamp: Infinity },
			{
				kind: "checkpoint",
				checkpointId: 1n,
				states: new Map(),
				isTerminal: true,
			},
		]);
	const emitted = [];
	const done = (async () => {
		for await (const item of registration.transform(
			[input("L"), input("R")],
			context(),
		))
			emitted.push(item);
	})();
	await new Promise(setImmediate);
	assert.deepEqual(emitted, []);
	t.mock.timers.tick(5);
	await new Promise(setImmediate);
	assert.deepEqual(emitted, [{ value: "LR", timestamp: 104 }]);
	t.mock.timers.tick(5);
	await done;
	assert.deepEqual(emitted.slice(1, 3), [
		{ value: "LR", timestamp: 109 },
		{ kind: "watermark", timestamp: Infinity },
	]);
	assert.equal(emitted.length, 4);
	assert.equal(emitted[3].isTerminal, true);
	const saved = emitted[3].states.get("operator:3");
	assert.equal(saved.processingTimers.size, 0);
	assert.equal(saved.state.entries.size, 0);
});

test("a bounded processing-time co-group drains restored windows with empty inputs", async (t) => {
	t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 100 });
	const { registration } = twoInputHarness((left, right) =>
		left
			.coGroup(right)
			.where(() => 1)
			.equalTo(() => 1)
			.window(ProcessingTimeSessionWindows.withGap(10))
			.apply({
				coGroup(left, right, out) {
					out.collect([[...left], [...right]]);
				},
			}),
	);
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	const iterator = registration.transform(
		[from([{ value: "L" }, barrier]), from([barrier])],
		context(),
	);
	const { value: checkpoint } = await iterator.next();
	assert.equal(checkpoint.kind, "checkpoint");
	await iterator.return();
	const pending = collect(
		registration.transform(
			[from([]), from([])],
			context({ restoredState: checkpoint.states }),
		),
	);
	await new Promise(setImmediate);
	t.mock.timers.tick(10);
	assert.deepEqual(await pending, [
		{ value: [["L"], []], timestamp: 109 },
		{ kind: "watermark", timestamp: Infinity },
	]);
});

test("a bounded join can be cancelled while waiting for a processing-time window", async () => {
	const controller = new AbortController();
	let closed = 0;
	const { registration } = twoInputHarness((left, right) =>
		left
			.join(right)
			.where(() => 1)
			.equalTo(() => 1)
			.window(ProcessingTimeSessionWindows.withGap(60_000))
			.apply({
				join: (a, b) => a + b,
				close() {
					closed++;
				},
			}),
	);
	const pending = collect(
		registration.transform(
			[from([{ value: "L" }]), from([{ value: "R" }])],
			context({ signal: controller.signal }),
		),
	);
	await new Promise(setImmediate);
	controller.abort(new Error("cancel pending join"));
	await assert.rejects(pending, /cancel pending join/u);
	assert.equal(closed, 1);
});

test("processing-time session co-group merges buffered sides and fires its timer", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.coGroup(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(ProcessingTimeSessionWindows.withGap(500))
			.apply(() => ({
				coGroup(leftValues, rightValues, output) {
					output.collect({ left: [...leftValues], right: [...rightValues] });
				},
			})),
	);
	// A busy machine can take longer than a short gap to process both records.
	async function* holdOpen(value) {
		yield { value, timestamp: 0 };
		await new Promise((resolve) => setTimeout(resolve, 1_500));
	}
	const output = await collect(
		registration.transform(
			[
				holdOpen({ key: "a", side: "left" }),
				holdOpen({ key: "a", side: "right" }),
			],
			context(),
		),
	);
	const records = output.filter((element) => !("kind" in element));
	assert.equal(records.length, 1);
	assert.deepEqual(records[0].value, {
		left: [{ key: "a", side: "left" }],
		right: [{ key: "a", side: "right" }],
	});
});

test("session joins order existing windows when a bridging record merges them", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.join(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(EventTimeSessionWindows.withGap(5))
			.apply({ join: (leftValue, rightValue) => [leftValue, rightValue] }),
	);
	const output = await collect(
		registration.transform(
			[
				from([
					{ value: { key: "a", label: "early" }, timestamp: 1 },
					{ value: { key: "a", label: "late" }, timestamp: 10 },
					{ value: { key: "a", label: "bridge" }, timestamp: 6 },
				]),
				from([]),
			],
			context(),
		),
	);
	assert.equal(output.filter((element) => !("kind" in element)).length, 0);
});

test("window joins validate custom assigners and event-time timestamps", async () => {
	const build = (assigner) =>
		twoInputHarness((left, right) =>
			left
				.join(right)
				.where((value) => value)
				.equalTo((value) => value)
				.window(assigner)
				.apply({ join: (leftValue, rightValue) => [leftValue, rightValue] }),
		);
	assert.throws(() => build(null), /requires a window assigner/u);
	assert.throws(
		() => build({ kind: "tumbling", sizeMs: 10, slideMs: 9, offsetMs: 0 }),
		/size as the slide/u,
	);
	assert.throws(
		() => build({ kind: "session", sizeMs: 10, slideMs: 9, offsetMs: 0 }),
		/gap as the size/u,
	);
	assert.throws(
		() => build({ kind: "custom", sizeMs: 10, slideMs: 10, offsetMs: 0 }),
		/must be tumbling, sliding, or session/u,
	);
	assert.throws(
		() => build({ kind: "sliding", sizeMs: 10, slideMs: 0, offsetMs: 0 }),
		/positive safe integer/u,
	);
	assert.throws(
		() =>
			build({
				kind: "tumbling",
				sizeMs: 10,
				slideMs: 10,
				offsetMs: 0,
				timeDomain: "processing",
			}),
		/event-time or processing-time/u,
	);

	const { registration } = build({
		kind: "tumbling",
		sizeMs: 10,
		slideMs: 10,
		offsetMs: 0,
	});
	await assert.rejects(
		collect(
			registration.transform(
				[from([{ value: "left" }]), from([{ value: "right", timestamp: 2 }])],
				context(),
			),
		),
		/require event-time timestamps/u,
	);
	await assert.rejects(
		collect(
			registration.transform(
				[
					from([{ value: "left", timestamp: Number.POSITIVE_INFINITY }]),
					from([{ value: "right", timestamp: 2 }]),
				],
				context(),
			),
		),
		/safe integer millisecond timestamps/u,
	);

	const { registration: sessionRegistration } = twoInputHarness((left, right) =>
		left
			.coGroup(right)
			.where((value) => value)
			.equalTo((value) => value)
			.window(EventTimeSessionWindows.withGap(1))
			.apply({ coGroup() {} }),
	);
	await assert.rejects(
		collect(
			sessionRegistration.transform(
				[
					from([{ value: "left", timestamp: Number.MAX_SAFE_INTEGER }]),
					from([]),
				],
				context(),
			),
		),
		/Window end exceeds safe integer range/u,
	);

	const { registration: processingRegistration } = twoInputHarness(
		(left, right) =>
			left
				.coGroup(right)
				.where((value) => value)
				.equalTo((value) => value)
				.window(ProcessingTimeSessionWindows.withGap(1))
				.apply({ coGroup() {} }),
	);
	const originalNow = Date.now;
	Date.now = () => Number.NaN;
	try {
		await assert.rejects(
			collect(
				processingRegistration.transform(
					[from([{ value: "left" }]), from([])],
					context(),
				),
			),
			/Processing-time windows require safe integer timestamps/u,
		);
	} finally {
		Date.now = originalNow;
	}
});

test("window and interval joins guard state before open and reject empty factories", async () => {
	const originalProcess = KeyedConnectedStreams.prototype.process;
	let processor;
	KeyedConnectedStreams.prototype.process = function (processorOrFactory) {
		processor =
			typeof processorOrFactory === "function"
				? processorOrFactory()
				: processorOrFactory;
		return this.firstStream.environment.stream(99);
	};
	try {
		twoInputHarness((left, right) =>
			left
				.join(right)
				.where((value) => value)
				.equalTo((value) => value)
				.window(TumblingEventTimeWindows.of(10))
				.apply({ join: (leftValue, rightValue) => [leftValue, rightValue] }),
		);
		assert.throws(
			() =>
				processor.processElement1(
					"left",
					{
						timestamp: () => 1,
						currentWatermark: () => Number.NEGATIVE_INFINITY,
						timerService: () => ({ registerEventTimeTimer() {} }),
					},
					{ collect() {} },
				),
			/state is not open/u,
		);

		assert.throws(
			() =>
				twoInputHarness((left, right) =>
					left
						.join(right)
						.where((value) => value)
						.equalTo((value) => value)
						.window(TumblingEventTimeWindows.of(10))
						.apply(() => null),
				),
			/factory returned no function/u,
		);

		twoInputHarness((left, right) =>
			left
				.keyBy((value) => value.key)
				.intervalJoin(right.keyBy((value) => value.key))
				.between(-1, 1)
				.process({ processElement() {} }),
		);
		await assert.rejects(
			processor.processElement1(
				{ key: "a" },
				{
					timestamp: () => 1,
					currentWatermark: () => Number.NEGATIVE_INFINITY,
					timerService: () => ({ registerEventTimeTimer() {} }),
				},
				{ collect() {} },
			),
			/state is not open/u,
		);
		assert.throws(
			() =>
				twoInputHarness((left, right) =>
					left
						.keyBy((value) => value.key)
						.intervalJoin(right.keyBy((value) => value.key))
						.between(-1, 1)
						.process(() => null),
				),
			/requires a processElement function/u,
		);
	} finally {
		KeyedConnectedStreams.prototype.process = originalProcess;
	}
});

test("session co-group merges overlapping sessions and window assigners validate inputs", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.coGroup(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(EventTimeSessionWindows.withGap(5))
			.apply({
				coGroup(leftValues, rightValues, output) {
					output.collect({ left: [...leftValues], right: [...rightValues] });
				},
			}),
	);
	const output = await collect(
		registration.transform(
			[
				from([{ value: { key: "a", value: "left" }, timestamp: 1 }]),
				from([{ value: { key: "a", value: "right" }, timestamp: 4 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[
			{
				value: {
					left: [{ key: "a", value: "left" }],
					right: [{ key: "a", value: "right" }],
				},
				timestamp: 8,
			},
		],
	);

	assert.equal(TumblingEventTimeWindows.of(10, 2).descriptor, "tumbling:10:2");
	assert.equal(
		TumblingProcessingTimeWindows.of(10).timeDomain,
		"processing-time",
	);
	assert.equal(SlidingEventTimeWindows.of(10, 4).slideMs, 4);
	assert.equal(
		SlidingProcessingTimeWindows.of(10, 4).timeDomain,
		"processing-time",
	);
	assert.equal(EventTimeSessionWindows.withGap(5).kind, "session");
	assert.equal(
		ProcessingTimeSessionWindows.withGap(5).timeDomain,
		"processing-time",
	);
	assert.throws(() => TumblingEventTimeWindows.of(0), /Window size/u);
	assert.throws(() => TumblingEventTimeWindows.of(1, 1.2), /Window offset/u);
	assert.throws(() => SlidingEventTimeWindows.of(10, 0), /Window slide/u);
	assert.throws(() => EventTimeSessionWindows.withGap(-1), /Window size/u);
	assert.throws(() => SlidingProcessingTimeWindows.of(10, 0), /Window slide/u);
});

test("window joins cover negative and safe-integer boundary timestamps", async () => {
	const coGroup = (assigner) =>
		twoInputHarness((left, right) =>
			left
				.coGroup(right)
				.where((value) => value.key)
				.equalTo((value) => value.key)
				.window(assigner)
				.apply({
					coGroup(leftValues, rightValues, output) {
						output.collect({ left: [...leftValues], right: [...rightValues] });
					},
				}),
		).registration;

	const negative = coGroup(SlidingEventTimeWindows.of(10, 3));
	const negativeOutput = await collect(
		negative.transform(
			[
				from([{ value: { key: "a", side: "left" }, timestamp: -1 }]),
				from([{ value: { key: "a", side: "right" }, timestamp: -1 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		negativeOutput
			.filter((element) => !("kind" in element))
			.map(({ timestamp }) => timestamp),
		[0, 3, 6],
	);

	const noEarlierWindow = coGroup(SlidingEventTimeWindows.of(10, 3));
	const noEarlierWindowOutput = await collect(
		noEarlierWindow.transform(
			[
				from([{ value: { key: "a", side: "left" }, timestamp: 10 }]),
				from([{ value: { key: "a", side: "right" }, timestamp: 10 }]),
			],
			context(),
		),
	);
	assert.deepEqual(
		noEarlierWindowOutput
			.filter((element) => !("kind" in element))
			.map(({ timestamp }) => timestamp),
		[12, 15, 18],
	);

	// The slide crosses the safe integer limit, but this window ends within it.
	const large = coGroup(SlidingEventTimeWindows.of(1, 10));
	const at = Number.MAX_SAFE_INTEGER - 1;
	const largeOutput = await collect(
		large.transform(
			[from([{ value: { key: "a" }, timestamp: at }]), from([])],
			context(),
		),
	);
	assert.deepEqual(
		largeOutput.filter((element) => !element.kind),
		[{ value: { left: [{ key: "a" }], right: [] }, timestamp: at }],
	);

	const minimum = coGroup(SlidingEventTimeWindows.of(10, 1, 9));
	const minimumOutput = await collect(
		minimum.transform(
			[
				from([
					{
						value: { key: "a", side: "left" },
						timestamp: Number.MIN_SAFE_INTEGER,
					},
				]),
				from([
					{
						value: { key: "a", side: "right" },
						timestamp: Number.MIN_SAFE_INTEGER,
					},
				]),
			],
			context(),
		),
	);
	assert.deepEqual(
		minimumOutput
			.filter((element) => !("kind" in element))
			.map(({ timestamp }) => timestamp),
		[Number.MIN_SAFE_INTEGER + 9],
	);
});

test("window joins handle one-sided buffers and records at a watermark", async () => {
	const { registration: join } = twoInputHarness((left, right) =>
		left
			.join(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(TumblingEventTimeWindows.of(10))
			.flatApply({
				join(_left, _right, output) {
					output.collect("joined");
				},
			}),
	);
	for (const inputs of [
		[from([{ value: { key: "a", side: "left" }, timestamp: 1 }]), from([])],
		[from([]), from([{ value: { key: "a", side: "right" }, timestamp: 1 }])],
	]) {
		const output = await collect(join.transform(inputs, context()));
		assert.deepEqual(
			output.filter((element) => !("kind" in element)),
			[],
		);
	}

	const { registration: coGroup } = twoInputHarness((left, right) =>
		left
			.coGroup(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(TumblingEventTimeWindows.of(10))
			.apply({
				coGroup(leftValues, rightValues, output) {
					output.collect({ left: [...leftValues], right: [...rightValues] });
				},
			}),
	);
	const afterWatermark = await collect(
		coGroup.transform(
			[
				(async function* () {
					yield { kind: "watermark", timestamp: 9 };
					await new Promise((resolve) => setTimeout(resolve, 30));
					yield { value: { key: "a", side: "late" }, timestamp: 8 };
					yield { value: { key: "a", side: "boundary" }, timestamp: 9 };
				})(),
				(async function* () {
					yield { kind: "watermark", timestamp: 9 };
					await new Promise((resolve) => setTimeout(resolve, 10));
				})(),
			],
			context(),
		),
	);
	assert.deepEqual(
		afterWatermark.filter((element) => !("kind" in element)),
		[],
	);

	const { registration: session } = twoInputHarness((left, right) =>
		left
			.coGroup(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(EventTimeSessionWindows.withGap(1))
			.apply({
				coGroup(_left, _right, output) {
					output.collect("unexpected");
				},
			}),
	);
	const closedSession = await collect(
		session.transform(
			[
				(async function* () {
					yield { kind: "watermark", timestamp: 10 };
					await new Promise((resolve) => setTimeout(resolve, 30));
					yield { value: { key: "a" }, timestamp: 10 };
				})(),
				(async function* () {
					yield { kind: "watermark", timestamp: 10 };
					await new Promise((resolve) => setTimeout(resolve, 10));
				})(),
			],
			context(),
		),
	);
	assert.deepEqual(
		closedSession.filter((element) => !("kind" in element)),
		[],
	);
});

test("session co-group merges buffered sides across multiple existing windows", async () => {
	const { registration } = twoInputHarness((left, right) =>
		left
			.coGroup(right)
			.where((value) => value.key)
			.equalTo((value) => value.key)
			.window(EventTimeSessionWindows.withGap(5))
			.apply({
				coGroup(leftValues, rightValues, output) {
					output.collect({
						left: leftValues.map(({ label }) => label),
						right: rightValues.map(({ label }) => label),
					});
				},
			}),
	);
	const left = (async function* () {
		yield { value: { key: "a", label: "early-left" }, timestamp: 1 };
		await new Promise((resolve) => setTimeout(resolve, 30));
		yield { value: { key: "a", label: "bridge-left" }, timestamp: 6 };
	})();
	const right = (async function* () {
		await new Promise((resolve) => setTimeout(resolve, 10));
		yield { value: { key: "a", label: "late-right" }, timestamp: 10 };
	})();
	const output = await collect(
		registration.transform([left, right], context()),
	);
	// [6, 11) touches [1, 6) and overlaps [10, 15), so all three merge.
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[
			{
				value: {
					left: ["early-left", "bridge-left"],
					right: ["late-right"],
				},
				timestamp: 14,
			},
		],
	);
});

test("window join timer handling ignores unrelated and removed session timers", async () => {
	const originalProcess = KeyedConnectedStreams.prototype.process;
	let operator;
	KeyedConnectedStreams.prototype.process = function (processorOrFactory) {
		operator =
			typeof processorOrFactory === "function"
				? processorOrFactory()
				: processorOrFactory;
		return this.firstStream.environment.stream(99);
	};
	try {
		twoInputHarness((left, right) =>
			left
				.coGroup(right)
				.where((value) => value.key)
				.equalTo((value) => value.key)
				.window(EventTimeSessionWindows.withGap(5))
				.apply({ coGroup() {} }),
		);
		await operator.open({
			getMetricGroup: () => ({ counter: () => ({ inc() {} }) }),
			getMapState() {
				const values = new Map();
				return {
					get: (key) => values.get(key),
					put: (key, value) => values.set(key, value),
					remove: (key) => values.delete(key),
					entries: () => values.entries(),
					entriesWhere: (predicate) =>
						[...values].filter(([key, value]) => predicate(key, value)),
				};
			},
		});
		const emitted = [];
		const output = {
			collect(value, timestamp) {
				emitted.push({ value, timestamp });
			},
		};
		const timerContext = (timeDomain) => ({
			timeDomain,
			currentWatermark: () => Number.NEGATIVE_INFINITY,
			timerService: () => ({}),
		});
		await operator.onTimer(4, timerContext("processing-time"), output);
		await operator.onTimer(4, timerContext("event-time"), output);
		assert.deepEqual(emitted, []);
	} finally {
		KeyedConnectedStreams.prototype.process = originalProcess;
	}
});

test("window session state keeps both side buffers for each merged window", async () => {
	const originalProcess = KeyedConnectedStreams.prototype.process;
	let operator;
	KeyedConnectedStreams.prototype.process = function (processorOrFactory) {
		operator =
			typeof processorOrFactory === "function"
				? processorOrFactory()
				: processorOrFactory;
		return this.firstStream.environment.stream(99);
	};
	try {
		twoInputHarness((left, right) =>
			left
				.coGroup(right)
				.where((value) => value.key)
				.equalTo((value) => value.key)
				.window(EventTimeSessionWindows.withGap(5))
				.apply({
					coGroup(leftValues, rightValues, output) {
						output.collect({ left: [...leftValues], right: [...rightValues] });
					},
				}),
		);
		const states = new Map();
		await operator.open({
			getMetricGroup: () => ({ counter: () => ({ inc() {} }) }),
			getMapState(descriptor) {
				let values = states.get(descriptor.name);
				if (!values) {
					values = new Map();
					states.set(descriptor.name, values);
				}
				return {
					get: (key) => values.get(key),
					put: (key, value) => values.set(key, value),
					remove: (key) => values.delete(key),
					entries: () => values.entries(),
					entriesWhere: (predicate) =>
						[...values].filter(([key, value]) => predicate(key, value)),
				};
			},
		});
		const timers = new Set();
		const contextAt = (timestamp) => ({
			timestamp: () => timestamp,
			currentWatermark: () => Number.NEGATIVE_INFINITY,
			timerService: () => ({
				registerEventTimeTimer: (timer) => timers.add(timer),
				deleteEventTimeTimer: (timer) => timers.delete(timer),
			}),
		});
		await operator.processElement1(
			{ key: "a", side: "left", label: "early" },
			contextAt(1),
			{ collect() {} },
		);
		await operator.processElement2(
			{ key: "a", side: "right", label: "late" },
			contextAt(10),
			{ collect() {} },
		);
		await operator.processElement1(
			{ key: "a", side: "left", label: "bridge" },
			contextAt(6),
			{ collect() {} },
		);

		// The bridge touches [1, 6) and overlaps [10, 15), merging all three.
		assert.deepEqual([...timers], [14]);
		const emitted = [];
		const output = {
			collect(value, timestamp) {
				emitted.push({ value, timestamp });
			},
		};
		await operator.onTimer(
			5,
			{
				...contextAt(5),
				timeDomain: "event-time",
				currentWatermark: () => Number.POSITIVE_INFINITY,
			},
			output,
		);
		await operator.onTimer(
			14,
			{
				...contextAt(14),
				timeDomain: "event-time",
				currentWatermark: () => Number.POSITIVE_INFINITY,
			},
			output,
		);
		assert.deepEqual(emitted, [
			{
				value: {
					left: [
						{ key: "a", side: "left", label: "early" },
						{ key: "a", side: "left", label: "bridge" },
					],
					right: [{ key: "a", side: "right", label: "late" }],
				},
				timestamp: 14,
			},
		]);
	} finally {
		KeyedConnectedStreams.prototype.process = originalProcess;
	}
});

test("interval join rebuilds timestamp indexes from restored state when a shared function restarts", async () => {
	const originalProcess = KeyedConnectedStreams.prototype.process;
	let processor;
	KeyedConnectedStreams.prototype.process = function (processorOrFactory) {
		processor =
			typeof processorOrFactory === "function"
				? processorOrFactory()
				: processorOrFactory;
		return this.firstStream.environment.stream(99);
	};
	const emitted = [];
	const output = {
		collect(value) {
			emitted.push(value);
		},
	};
	const keyedContext = (timestamp) => ({
		timestamp: () => timestamp,
		currentWatermark: () => Number.NEGATIVE_INFINITY,
		getCurrentKey: () => "a",
		timerService: () => ({ registerEventTimeTimer() {} }),
		output() {},
	});
	try {
		twoInputHarness((left, right) =>
			left
				.keyBy((value) => value.key)
				.intervalJoin(right.keyBy((value) => value.key))
				.between(0, 5_000)
				.process({
					processElement(leftValue, rightValue, _context, collector) {
						collector.collect(`${leftValue.id}+${rightValue.id}`);
					},
				}),
		);

		// First attempt: L is checkpointed, R joins it, then cleanup drops L.
		const firstAttempt = new KeyedStateBackend();
		await processor.open(firstAttempt);
		firstAttempt.setCurrentKey("a");
		await processor.processElement1(
			{ key: "a", id: "L" },
			keyedContext(1_000),
			output,
		);
		const checkpoint = firstAttempt.snapshot();
		await processor.processElement2(
			{ key: "a", id: "R" },
			keyedContext(3_000),
			output,
		);
		await processor.onTimer(6_000, { getCurrentKey: () => "a" }, output);
		await processor.close();

		// Restart from the checkpoint with the same shared join function.
		const restored = new KeyedStateBackend(checkpoint);
		await processor.open(restored);
		restored.setCurrentKey("a");
		await processor.processElement2(
			{ key: "a", id: "R" },
			keyedContext(3_000),
			output,
		);
		await processor.close();
	} finally {
		KeyedConnectedStreams.prototype.process = originalProcess;
	}
	assert.deepEqual(emitted, ["L+R", "L+R"]);
});
