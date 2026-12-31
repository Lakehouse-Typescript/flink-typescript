import assert from "node:assert/strict";
import test from "node:test";
import { DataStream } from "../dist/stream/data-stream.js";
import { IntervalJoinedStreams } from "../dist/stream/interval-join.js";
import { KeyedStateBackend } from "../dist/stream/managed-state.js";
import { OutputTag } from "../dist/stream/types.js";

function intervalJoin(lower, upper, configure = () => {}) {
	let transform;
	const environment = {
		addTwoInputTransform(_inputs, _name, operation) {
			transform = operation;
			return 3;
		},
		stream(id) {
			return new DataStream(this, id);
		},
	};
	const left = new DataStream(environment, 1);
	const right = new DataStream(environment, 2);
	const window = left
		.keyBy((value) => value.key)
		.intervalJoin(right.keyBy((value) => value.key))
		.between(lower, upper);
	configure(window);
	window.process({
		processElement(a, b, _context, output) {
			output.collect([a.id, b.id]);
		},
	});
	return transform;
}

function context() {
	return {
		executionId: "interval-boundary",
		jobName: "interval-boundary",
		signal: new AbortController().signal,
		restoredState: new Map(),
	};
}

async function* elements(...values) {
	yield* values;
}

async function checkpoint(transform, inputs, restoredState = new Map()) {
	const barrier = { kind: "checkpoint", checkpointId: 1n, states: new Map() };
	let snapshot;
	for await (const element of transform(
		inputs.map((input) => elements(...input, barrier)),
		{ ...context(), restoredState },
	)) {
		if (element.kind === "checkpoint")
			snapshot = element.states.get("operator:3");
	}
	assert.ok(snapshot);
	return snapshot;
}

for (const [lower, upper, earlierSide] of [
	[0, 0, "left"],
	[0, 3, "left"],
	[-3, 0, "right"],
]) {
	test(`interval join cleans ${earlierSide} at the watermark for [${lower}, ${upper}]`, async () => {
		let release;
		const afterWatermark = new Promise((resolve) => {
			release = resolve;
		});
		const record = (id, timestamp) => ({ value: { key: "a", id }, timestamp });
		const watermark = { kind: "watermark", timestamp: 10 };
		async function* left() {
			if (earlierSide === "left") yield record("old-left", 10 - upper);
			yield watermark;
			await afterWatermark;
			yield record("new-left", 10);
		}
		async function* right() {
			if (earlierSide === "right") yield record("old-right", 10 + lower);
			yield watermark;
			await afterWatermark;
			yield record("new-right", 10);
		}

		const pairs = [];
		for await (const element of intervalJoin(lower, upper)(
			[left(), right()],
			context(),
		)) {
			if (element.kind === "watermark" && element.timestamp === 10) release();
			if (!("kind" in element)) pairs.push(element.value);
		}
		assert.deepEqual(pairs, [["new-left", "new-right"]]);
	});
}

test("interval join accepts records at the largest safe watermark", async () => {
	let release;
	const afterWatermark = new Promise((resolve) => {
		release = resolve;
	});
	async function* input(id) {
		yield { kind: "watermark", timestamp: Number.MAX_SAFE_INTEGER };
		await afterWatermark;
		yield {
			value: { key: "a", id },
			timestamp: Number.MAX_SAFE_INTEGER,
		};
	}
	const output = [];
	for await (const element of intervalJoin(0, 0)(
		[input("left"), input("right")],
		context(),
	)) {
		if (
			element.kind === "watermark" &&
			element.timestamp === Number.MAX_SAFE_INTEGER
		)
			release();
		if (!("kind" in element)) output.push(element);
	}
	assert.deepEqual(output, [
		{ value: ["left", "right"], timestamp: Number.MAX_SAFE_INTEGER },
	]);
});

test("interval join restores cleanup timers from the previous layout", async () => {
	const transform = intervalJoin(0, 3);
	const saved = await checkpoint(transform, [
		[{ value: { key: "a", id: "left" }, timestamp: 10 }],
		[],
	]);
	const [bucket] = saved.timers.values();
	assert.deepEqual([...bucket.timestamps], [13]);
	// Previous versions scheduled this timer one millisecond later.
	bucket.timestamps = new Set([14]);
	const watermark = { kind: "watermark", timestamp: 14 };
	const restored = await checkpoint(
		transform,
		[[watermark], [watermark]],
		new Map([["operator:3", saved]]),
	);
	for (const entry of restored.state.entries.values()) {
		assert.equal(entry.values.has("interval-join-left-buffer"), false);
	}
});

test("interval join routes each late input to its own side output", async () => {
	const leftTag = new OutputTag("late-left");
	const rightTag = new OutputTag("late-right");
	const transform = intervalJoin(0, 0, (window) => {
		window.sideOutputLeftLateData(leftTag).sideOutputRightLateData(rightTag);
	});
	let release;
	const afterWatermark = new Promise((resolve) => {
		release = resolve;
	});
	async function* input(side) {
		yield { kind: "watermark", timestamp: 10 };
		await afterWatermark;
		yield { value: { key: "a", id: `late-${side}` }, timestamp: 9 };
		yield { value: { key: "a", id: `current-${side}` }, timestamp: 10 };
	}
	const output = [];
	for await (const element of transform(
		[input("left"), input("right")],
		context(),
	)) {
		if (element.kind === "watermark" && element.timestamp === 10) release();
		output.push(element);
	}
	assert.deepEqual(
		output
			.filter((element) => element.kind === "side-output")
			.sort((a, b) => a.tagId.localeCompare(b.tagId)),
		[
			{
				kind: "side-output",
				tagId: "late-left",
				value: { key: "a", id: "late-left" },
				timestamp: 9,
			},
			{
				kind: "side-output",
				tagId: "late-right",
				value: { key: "a", id: "late-right" },
				timestamp: 9,
			},
		],
	);
	assert.deepEqual(
		output.filter((element) => !("kind" in element)),
		[{ value: ["current-left", "current-right"], timestamp: 10 }],
	);
});

function joinOperator(lower, upper) {
	let operator;
	new IntervalJoinedStreams({
		process(processor) {
			operator = processor;
		},
	})
		.between(lower, upper)
		.process({
			processElement(left, right, _context, output) {
				output.collect([left, right]);
			},
		});
	return operator;
}

for (const [lower, upper] of [
	[7, 7],
	[-50, 50],
]) {
	test(`interval join avoids repeated buffer scans across rotating keys [${lower}, ${upper}]`, async () => {
		const operator = joinOperator(lower, upper);
		const keyCount = 32;
		let key;
		let time;
		const callback = {
			getCurrentKey: () => key,
			timestamp: () => time,
			currentWatermark: () => Number.NEGATIVE_INFINITY,
			timerService: () => ({ registerEventTimeTimer() {} }),
		};
		let scans = 0;
		const pairs = [];
		const output = { collect: (pair) => pairs.push(pair) };
		let state = new KeyedStateBackend();
		const context = {
			getMapState(descriptor) {
				const buffer = state.getMapState(descriptor);
				return {
					...buffer,
					keys() {
						scans++;
						return buffer.keys();
					},
				};
			},
		};
		await operator.open(context);
		for (key = 0; key < keyCount; key++) {
			state.setCurrentKey(key);
			time = 0;
			await operator.processElement1(key, callback, output);
		}
		await operator.close();
		assert.equal(scans, 0);
		state = new KeyedStateBackend(state.snapshot());
		await operator.open(context);
		const expected = [];
		for (const round of [0, 3, 1, 4, 2]) {
			for (key = 0; key < keyCount; key++) {
				state.setCurrentKey(key);
				const id = round * keyCount + key;
				time = round * 100;
				if (round !== 0 && round % 2 === 0) {
					await operator.processElement1(id, callback, output);
				}
				time += 7;
				await operator.processElement2(id, callback, output);
				if (round % 2 === 1) {
					time -= 7;
					await operator.processElement1(id, callback, output);
				}
				expected.push([id, id]);
			}
		}
		await operator.close();
		assert.deepEqual(pairs, expected);
		// Only the left side had buffered records in the checkpoint.
		const maxScans = lower === upper ? 0 : keyCount;
		assert.ok(
			scans <= maxScans,
			`scanned buffers ${scans} times, expected at most ${maxScans}`,
		);
	});
}

test("interval join keeps timestamp and duplicate order after partial and full cleanup", async () => {
	const operator = joinOperator(0, 10);
	const state = new KeyedStateBackend();
	await operator.open(state);
	state.setCurrentKey("a");
	let time;
	let watermark = Number.NEGATIVE_INFINITY;
	const callback = {
		getCurrentKey: () => "a",
		timestamp: () => time,
		currentWatermark: () => watermark,
		timerService: () => ({ registerEventTimeTimer() {} }),
	};
	const pairs = [];
	const output = { collect: (pair) => pairs.push(pair) };
	for (const [index, timestamp] of [7, 1, 0, 4, 3, 5, 6, 2, 4].entries()) {
		time = timestamp;
		await operator.processElement1(index, callback, output);
	}
	// Expire the first half, leaving timestamps 4 (two records), 5, 6, 7.
	watermark = 13;
	for (let timer = 10; timer <= watermark; timer++) {
		await operator.onTimer(timer, callback);
	}
	time = 14;
	await operator.processElement2("r1", callback, output);
	assert.deepEqual(
		pairs,
		[3, 8, 5, 6, 0].map((id) => [id, "r1"]),
	);

	watermark = 17;
	for (let timer = 14; timer <= watermark; timer++) {
		await operator.onTimer(timer, callback);
	}
	assert.equal(state.snapshot().entries.size, 0);
	time = 18;
	await operator.processElement2("r2", callback, output);
	await operator.processElement1(9, callback, output);
	assert.deepEqual(pairs.slice(5), [[9, "r2"]]);
	await operator.close();
});

test("interval join matches a watermark-based reference across keys and restores", async () => {
	for (let lower = -4; lower <= 4; lower++) {
		for (let upper = lower; upper <= 4; upper++) {
			let seed = (lower + 7) * 101 + upper + 7;
			const random = (limit) => {
				seed ^= seed << 13;
				seed ^= seed >>> 17;
				seed ^= seed << 5;
				return (seed >>> 0) % limit;
			};
			const leftTag = new OutputTag("left");
			const rightTag = new OutputTag("right");
			let operator;
			new IntervalJoinedStreams({
				process(processor) {
					operator = processor;
				},
			})
				.between(lower, upper)
				.sideOutputLeftLateData(leftTag)
				.sideOutputRightLateData(rightTag)
				.process({
					processElement(left, right, _context, output) {
						output.collect(`${left.id}:${right.id}`);
					},
				});
			let state = new KeyedStateBackend();
			await operator.open(state);
			let watermark = -15;
			let key;
			let timestamp;
			let actual = [];
			const timers = new Map();
			const buffered = [new Map(), new Map()];
			const callback = {
				getCurrentKey: () => key,
				timestamp: () => timestamp,
				currentWatermark: () => watermark,
				timerService: () => ({
					registerEventTimeTimer(time) {
						if (!timers.has(key)) timers.set(key, new Set());
						timers.get(key).add(time);
					},
				}),
				output: (tag, value) => actual.push(`${tag.id}:${value.id}`),
			};
			const output = { collect: (value) => actual.push(value) };
			for (let step = 0; step < 160; step++) {
				actual = [];
				const expected = [];
				if (step === 79) {
					state = new KeyedStateBackend(state.snapshot());
					await operator.open(state);
				} else if (random(5) === 0) {
					watermark += 1 + random(3);
					for (const [timerKey, times] of timers) {
						key = timerKey;
						state.setCurrentKey(key);
						for (const time of [...times].sort((a, b) => a - b)) {
							if (time > watermark) break;
							times.delete(time);
							await operator.onTimer(time, callback, output);
						}
					}
					for (const [side, rows] of buffered.entries()) {
						const retention = Math.max(0, side === 0 ? upper : -lower);
						for (const [rowKey, values] of rows) {
							rows.set(
								rowKey,
								values.filter((value) => value.time + retention > watermark),
							);
						}
					}
				} else {
					const side = random(2);
					key = random(12);
					timestamp = watermark + random(19) - 9;
					const value = { id: `${side}-${step}`, time: timestamp };
					if (timestamp < watermark) {
						expected.push(`${side === 0 ? "left" : "right"}:${value.id}`);
					} else {
						const other = buffered[1 - side].get(key) ?? [];
						for (const match of other) {
							const left = side === 0 ? value : match;
							const right = side === 0 ? match : value;
							if (
								right.time >= left.time + lower &&
								right.time <= left.time + upper
							)
								expected.push(`${left.id}:${right.id}`);
						}
						const values = buffered[side].get(key) ?? [];
						values.push(value);
						buffered[side].set(key, values);
					}
					state.setCurrentKey(key);
					if (side === 0)
						await operator.processElement1(value, callback, output);
					else await operator.processElement2(value, callback, output);
				}
				assert.deepEqual(
					actual.sort(),
					expected.sort(),
					`[${lower}, ${upper}] step ${step}`,
				);
			}
		}
	}
});
