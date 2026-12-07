import assert from "node:assert/strict";
import test from "node:test";
import { SourceReaderControlRouter } from "../dist/stream/source-reader-control.js";

function schedule() {
	return {
		tasks: [
			{ kind: "operator", id: 7, subtaskIndex: 0, workerId: "worker-0" },
			{ kind: "operator", id: 7, subtaskIndex: 1, workerId: "worker-1" },
		],
		workerLoads: [{ workerId: "worker-0" }, { workerId: "worker-1" }],
	};
}

function runtime(workerIndex, exchange, overrides = {}) {
	return {
		workerIndex,
		workerCount: 2,
		workerId: `worker-${workerIndex}`,
		schedule: schedule(),
		exchange,
		...overrides,
	};
}

test("local source reader controls validate, dispatch, and unregister handlers", async () => {
	const router = new SourceReaderControlRouter();
	const calls = [];
	const unregister = router.registerReader(7, 0, async (pause, resume) => {
		calls.push([pause, resume]);
	});
	assert.throws(
		() => router.registerReader(7, 0, () => {}),
		/already registered/u,
	);
	await router.pauseOrResumeSplits(7, 0, ["a"], ["b"]);
	await router.pauseOrResumeSplits(7, 0, [], []);
	assert.deepEqual(calls, [[["a"], ["b"]]]);
	unregister();
	unregister();
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, ["a"], []),
		/unavailable/u,
	);
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, ["a", "a"], []),
		/duplicate split/u,
	);
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, [1], []),
		/non-empty strings/u,
	);
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, null, []),
		/require arrays/u,
	);
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, [], [""]),
		/non-empty strings/u,
	);
	await assert.rejects(
		router.pauseOrResumeSplits(0, 0, ["a"], []),
		/positive safe integer/u,
	);
	await assert.rejects(
		router.pauseOrResumeSplits(7, -1, ["a"], []),
		/non-negative/u,
	);

	const controller = new AbortController();
	controller.abort(new Error("cancelled"));
	await assert.rejects(
		router.pauseOrResumeSplits(7, 0, ["a"], [], controller.signal),
		/cancelled/u,
	);
});

test("coordinator routes remote controls and readers route local or remote requests", async () => {
	const sent = [];
	const exchange = {
		async assignSourceSplit(...args) {
			sent.push(["assign", ...args]);
		},
		async requestSourceReaderControl(...args) {
			sent.push(["request", ...args]);
		},
	};
	const coordinator = new SourceReaderControlRouter(runtime(0, exchange));
	const coordinatorLocalCalls = [];
	coordinator.registerReader(7, 0, (pause, resume) =>
		coordinatorLocalCalls.push([pause, resume]),
	);
	await coordinator.pauseOrResumeSplits(7, 0, ["local"], []);
	await coordinator.pauseOrResumeSplits(7, 1, ["remote"], []);
	assert.deepEqual(coordinatorLocalCalls, [[["local"], []]]);
	assert.deepEqual(sent, [
		[
			"assign",
			7,
			1,
			1,
			{ kind: "pause-resume", splitsToPause: ["remote"], splitsToResume: [] },
			undefined,
		],
	]);

	const worker = new SourceReaderControlRouter(runtime(1, exchange));
	const localCalls = [];
	worker.registerReader(7, 1, (pause, resume) =>
		localCalls.push([pause, resume]),
	);
	await worker.pauseOrResumeSplits(7, 1, ["local"], []);
	await worker.pauseOrResumeSplits(7, 0, [], ["remote-resume"]);
	assert.deepEqual(localCalls, [[["local"], []]]);
	assert.deepEqual(sent[1], [
		"request",
		7,
		0,
		{ splitsToPause: [], splitsToResume: ["remote-resume"] },
		undefined,
	]);
});

test("worker routing rejects missing and inconsistent schedule entries", async () => {
	const exchange = {
		async assignSourceSplit() {},
		async requestSourceReaderControl() {},
	};
	const noTask = new SourceReaderControlRouter(
		runtime(0, exchange, {
			schedule: { tasks: [], workerLoads: [] },
		}),
	);
	await assert.rejects(
		noTask.pauseOrResumeSplits(7, 0, ["a"], []),
		/absent from the worker schedule/u,
	);

	const unknownWorker = new SourceReaderControlRouter(
		runtime(0, exchange, {
			schedule: {
				tasks: [
					{ kind: "operator", id: 7, subtaskIndex: 1, workerId: "ghost" },
				],
				workerLoads: [{ workerId: "worker-0" }],
			},
		}),
	);
	await assert.rejects(
		unknownWorker.pauseOrResumeSplits(7, 1, ["a"], []),
		/unknown worker/u,
	);
});
