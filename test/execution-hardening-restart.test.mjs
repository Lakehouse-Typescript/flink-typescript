import assert from "node:assert/strict";
import test from "node:test";
import {
	MapStateDescriptor,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
} from "../dist/index.js";

// Each operator below is a plain object (not a factory), so every restart
// attempt reuses the same instance. Engine-held state, timers, and caches
// must still start fresh on the new attempt.

const count = new ValueStateDescriptor("count");
const rules = new MapStateDescriptor("rules");

function failFirstAttemptSink() {
	let attempts = 0;
	return {
		async write(records) {
			attempts += 1;
			const values = [];
			for await (const record of records) values.push(record.value);
			if (attempts === 1) throw new Error("transient sink failure");
			return values;
		},
	};
}

function restartingEnvironment() {
	return new StreamExecutionEnvironment().setRestartStrategy({
		maxAttempts: 1,
		delayMs: 0,
	});
}

function lifecycle() {
	return { opens: 0, closes: 0 };
}

async function runOnce(environment, name) {
	const result = await environment.execute(name);
	return result.sinks[0]?.value;
}

test("a plain keyed process function restarts with fresh keyed state and timers", async () => {
	const calls = lifecycle();
	let counter;
	const environment = restartingEnvironment();
	environment
		.fromCollection([
			{ key: "a", at: 1 },
			{ key: "b", at: 2 },
			{ key: "a", at: 3 },
		])
		.assignTimestampsSync((record) => record.at)
		.keyBy((record) => record.key)
		.process({
			open(context) {
				calls.opens += 1;
				counter = context.getState(count);
			},
			processElement(record, context, out) {
				counter.update((counter.value() ?? 0) + 1);
				context.timerService().registerEventTimeTimer(100);
				out.collect(`${record.key}:${counter.value()}`);
			},
			onTimer(timestamp, context, out) {
				out.collect(`timer ${context.key}@${timestamp}=${counter.value()}`);
			},
			close() {
				calls.closes += 1;
			},
		})
		.sinkTo(failFirstAttemptSink());
	assert.deepEqual(await runOnce(environment, "plain-keyed-process"), [
		"a:1",
		"b:1",
		"a:2",
		"timer a@100=2",
		"timer b@100=1",
	]);
	assert.deepEqual(calls, { opens: 2, closes: 2 });
});

test("a plain process function restarts with fresh operator state", async () => {
	const calls = lifecycle();
	let counter;
	const environment = restartingEnvironment();
	environment
		.fromCollection(["x", "y"])
		.process({
			open(context) {
				calls.opens += 1;
				counter = context.getState(count);
			},
			processElement(value, _context, out) {
				counter.update((counter.value() ?? 0) + 1);
				out.collect(`${value}:${counter.value()}`);
			},
			close() {
				calls.closes += 1;
			},
		})
		.sinkTo(failFirstAttemptSink());
	assert.deepEqual(await runOnce(environment, "plain-process"), ["x:1", "y:2"]);
	assert.deepEqual(calls, { opens: 2, closes: 2 });
});

test("plain co-process and keyed co-process functions restart with fresh state and timers", async () => {
	const coCalls = lifecycle();
	let operatorCounter;
	const coEnvironment = restartingEnvironment();
	coEnvironment
		.fromCollection([1, 2])
		.assignTimestampsSync((value) => value)
		.connect(coEnvironment.fromCollection([]))
		.process({
			open(context) {
				coCalls.opens += 1;
				operatorCounter = context.getState(count);
			},
			processElement1(value, context, out) {
				operatorCounter.update((operatorCounter.value() ?? 0) + 1);
				context.timerService().registerEventTimeTimer(50);
				out.collect(`${value}:${operatorCounter.value()}`);
			},
			processElement2() {},
			onTimer(timestamp, _context, out) {
				out.collect(`timer@${timestamp}=${operatorCounter.value()}`);
			},
			close() {
				coCalls.closes += 1;
			},
		})
		.sinkTo(failFirstAttemptSink());
	assert.deepEqual(await runOnce(coEnvironment, "plain-co-process"), [
		"1:1",
		"2:2",
		"timer@50=2",
	]);
	assert.deepEqual(coCalls, { opens: 2, closes: 2 });

	const keyedCalls = lifecycle();
	let keyedCounter;
	const keyedEnvironment = restartingEnvironment();
	keyedEnvironment
		.fromCollection(["a", "a"])
		.assignTimestampsSync(() => 1)
		.connect(keyedEnvironment.fromCollection(["a"]))
		.keyBy(
			(value) => value,
			(value) => value,
		)
		.process({
			open(context) {
				keyedCalls.opens += 1;
				keyedCounter = context.getState(count);
			},
			processElement1(value, context, out) {
				keyedCounter.update((keyedCounter.value() ?? 0) + 1);
				context.timerService().registerEventTimeTimer(10);
				out.collect(`${value}:${keyedCounter.value()}`);
			},
			processElement2(value, _context, out) {
				keyedCounter.update((keyedCounter.value() ?? 0) + 1);
				out.collect(`${value}:${keyedCounter.value()}`);
			},
			onTimer(timestamp, context, out) {
				out.collect(
					`timer ${context.getCurrentKey()}@${timestamp}=${keyedCounter.value()}`,
				);
			},
			close() {
				keyedCalls.closes += 1;
			},
		})
		.sinkTo(failFirstAttemptSink());
	const keyedOutput = await runOnce(keyedEnvironment, "plain-keyed-co");
	assert.deepEqual(keyedOutput.slice(0, -1).sort(), ["a:1", "a:2", "a:3"]);
	assert.equal(keyedOutput.at(-1), "timer a@10=3");
	assert.deepEqual(keyedCalls, { opens: 2, closes: 2 });
});

test("plain broadcast and keyed broadcast process functions restart with fresh broadcast state", async () => {
	const calls = lifecycle();
	const environment = restartingEnvironment();
	environment
		.fromCollection([])
		.connect(environment.fromCollection(["r1", "r2"]).broadcast(rules))
		.process({
			open() {
				calls.opens += 1;
			},
			processElement() {},
			processBroadcastElement(rule, context, out) {
				const state = context.getBroadcastState(rules);
				state.put(rule, true);
				out.collect([...state.keys()].join(","));
			},
			close() {
				calls.closes += 1;
			},
		})
		.sinkTo(failFirstAttemptSink());
	assert.deepEqual(await runOnce(environment, "plain-broadcast"), [
		"r1",
		"r1,r2",
	]);
	assert.deepEqual(calls, { opens: 2, closes: 2 });

	const keyedCalls = lifecycle();
	const keyedEnvironment = restartingEnvironment();
	keyedEnvironment
		.fromCollection([])
		.keyBy((value) => value)
		.connect(keyedEnvironment.fromCollection(["r1", "r2"]).broadcast(rules))
		.process({
			open() {
				keyedCalls.opens += 1;
			},
			processElement() {},
			processBroadcastElement(rule, context, out) {
				const state = context.getBroadcastState(rules);
				state.put(rule, true);
				out.collect([...state.keys()].join(","));
			},
			close() {
				keyedCalls.closes += 1;
			},
		})
		.sinkTo(failFirstAttemptSink());
	assert.deepEqual(await runOnce(keyedEnvironment, "plain-keyed-broadcast"), [
		"r1",
		"r1,r2",
	]);
	assert.deepEqual(keyedCalls, { opens: 2, closes: 2 });
});
