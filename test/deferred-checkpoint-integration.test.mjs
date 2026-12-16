import assert from "node:assert/strict";
import test from "node:test";
import { mergeStreamElements } from "../dist/stream/async-iterable.js";
import {
	materializeCheckpointBarrier,
	PendingCheckpointState,
} from "../dist/stream/checkpoint-pending.js";
import { keyedProcessTransform } from "../dist/stream/keyed-process-function.js";
import {
	KeyedStateBackend,
	ValueStateDescriptor,
} from "../dist/stream/managed-state.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import { createSinkRegistration } from "../dist/stream/sink-runtime.js";
import { workerPartition } from "../dist/stream/local-exchange.js";

function deferred() {
	let resolve;
	const promise = new Promise((yes) => {
		resolve = yes;
	});
	return { promise, resolve };
}

function barrier(state, checkpointId = 1n) {
	return {
		kind: "checkpoint",
		checkpointId,
		states: new Map([["operator:1", state]]),
	};
}

test("union alignment checks pending copies from multiple inputs", async () => {
	const input = (state) =>
		(async function* () {
			yield barrier(state);
		})();
	const collectBarrier = async (left, right) => {
		for await (const element of mergeStreamElements([
			input(left),
			input(right),
		])) {
			return materializeCheckpointBarrier(element);
		}
		throw new Error("Missing checkpoint");
	};
	const equal = await collectBarrier(
		new PendingCheckpointState(Promise.resolve({ count: 1 })),
		{ count: 1 },
	);
	assert.deepEqual(equal.states.get("operator:1"), { count: 1 });
	await assert.rejects(
		collectBarrier(new PendingCheckpointState(Promise.resolve({ count: 1 })), {
			count: 2,
		}),
		/Union checkpoint contains conflicting state/u,
	);
});

test("keyed processing continues while a checkpoint copy is pending", async () => {
	const gate = deferred();
	const original = KeyedStateBackend.prototype.snapshotAsync;
	KeyedStateBackend.prototype.snapshotAsync = function (signal) {
		return original.call(this, signal).then(async (snapshot) => {
			await gate.promise;
			return snapshot;
		});
	};
	try {
		let state;
		const transform = keyedProcessTransform(
			(value) => value.key,
			{
				open(runtime) {
					state = runtime.getState(new ValueStateDescriptor("value"));
				},
				processElement(value, _context, output) {
					state.update(value.count);
					if (value.count === -1) output.collect("processed");
				},
			},
			() => 1,
		);
		const input = (async function* () {
			for (let key = 0; key < 600; key++) yield { value: { key, count: key } };
			yield { kind: "checkpoint", checkpointId: 1n, states: new Map() };
			yield { value: { key: 599, count: -1 } };
		})();
		const reader = transform(input, {
			signal: new AbortController().signal,
			restoredState: new Map(),
		})[Symbol.asyncIterator]();
		const checkpoint = (await reader.next()).value;
		assert.ok(
			checkpoint.states.get("operator:1") instanceof PendingCheckpointState,
		);
		assert.equal((await reader.next()).value.value, "processed");
		gate.resolve();
		const snapshot = (
			await materializeCheckpointBarrier(checkpoint)
		).states.get("operator:1");
		assert.equal(
			snapshot.state.entries.get("number:599").values.get("value"),
			599,
		);
		await reader.return();
	} finally {
		gate.resolve();
		KeyedStateBackend.prototype.snapshotAsync = original;
	}
});

test("sink preparation sees materialized state and copy errors propagate", async () => {
	const registry = new MetricRegistry();
	const seen = [];
	const context = {
		executionId: "pending",
		jobName: "pending",
		sinkName: "sink",
		signal: new AbortController().signal,
		restoredState: new Map(),
		metricGroup: registry.rootGroup,
		getMetricGroup: () => registry.rootGroup,
		async acknowledgeCheckpoint(value) {
			seen.push(value);
		},
	};
	const registration = createSinkRegistration(
		1,
		0,
		{
			async write(records) {
				for await (const _ of records) {
				}
			},
			prepareCheckpoint(value) {
				assert.deepEqual(value.states.get("operator:1"), { count: 1 });
			},
		},
		"sink",
	);
	await registration.write(
		(async function* () {
			yield barrier(new PendingCheckpointState(Promise.resolve({ count: 1 })));
		})(),
		context,
	);
	assert.deepEqual(seen[0].states.get("operator:1"), { count: 1 });
	await assert.rejects(
		registration.write(
			(async function* () {
				yield barrier(
					new PendingCheckpointState(Promise.reject(new Error("copy failed"))),
				);
			})(),
			context,
		),
		/copy failed/u,
	);
});

test("remote partitions materialize barriers before sending and report copy failures", async () => {
	const sent = [];
	const failures = [];
	const runtime = {
		workerIndex: 0,
		workerCount: 2,
		schedule: {
			workerLoads: [{ workerId: "local" }, { workerId: "remote" }],
			tasks: [{ kind: "operator", id: 1, subtaskIndex: 0, workerId: "remote" }],
		},
		exchange: {
			async send(_edge, _source, _worker, _target, element) {
				sent.push(structuredClone(element));
			},
			async end() {},
			async fail(_edge, _source, _worker, _target, error) {
				failures.push(error);
			},
			trackExchange() {},
		},
	};
	const signal = new AbortController().signal;
	const run = async (state) => {
		const input = (async function* () {
			yield barrier(state);
		})();
		const [output] = workerPartition(
			input,
			{ kind: "forward" },
			1,
			1,
			signal,
			runtime,
			"edge",
			"operator",
			1,
		);
		for await (const _ of output) {
		}
	};
	await run(new PendingCheckpointState(Promise.resolve({ count: 1 })));
	assert.deepEqual(sent[0].states.get("operator:1"), { count: 1 });
	await assert.rejects(
		run(new PendingCheckpointState(Promise.reject(new Error("copy failed")))),
		/copy failed/u,
	);
	assert.match(failures[0].message, /copy failed/u);
});
