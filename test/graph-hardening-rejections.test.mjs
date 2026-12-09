import assert from "node:assert/strict";
import test from "node:test";
import { StreamGraphBuilder } from "../dist/stream/graph.js";
import { AsyncBroadcast } from "../dist/stream/async-broadcast.js";
import { roundRobinShuffle } from "../dist/stream/local-exchange.js";
import { STREAM_FAST_NEXT } from "../dist/stream/async-iterable.js";
import { MetricRegistry } from "../dist/stream/metrics.js";

const metricGroup = new MetricRegistry().rootGroup;

function sourceContext(signal = new AbortController().signal) {
	return {
		executionId: "graph-hardening-rejections",
		jobName: "graph-hardening-rejections",
		signal,
		restoredState: new Map(),
		metricGroup,
		getMetricGroup: () => metricGroup,
	};
}

function sourceIterator(source, { parallelism = 1, signal } = {}) {
	const builder = new StreamGraphBuilder();
	const sourceId = builder.addSource("source", source);
	builder.setParallelism(sourceId, parallelism);
	builder.addSink(sourceId, { async write() {} }, "sink");
	const node = builder.executionGraph().nodes[0];
	return node.create([], sourceContext(signal))[Symbol.asyncIterator]();
}

/**
 * Runs `run` and fails if a promise rejects without a handler meanwhile.
 * The listener also keeps such a rejection from crashing the test process.
 */
async function withoutUnhandledRejections(run) {
	const unhandled = [];
	const onUnhandled = (reason) => unhandled.push(reason);
	process.on("unhandledRejection", onUnhandled);
	try {
		await run();
		await new Promise((resolve) => setImmediate(resolve));
		await new Promise((resolve) => setImmediate(resolve));
	} finally {
		process.off("unhandledRejection", onUnhandled);
	}
	assert.deepEqual(
		unhandled.map((reason) => reason?.message ?? reason),
		[],
	);
}

function nextMacrotask() {
	return new Promise((resolve) => setImmediate(resolve));
}

test("a fast read keeps a failed source open observed", async () => {
	await withoutUnhandledRejections(async () => {
		const iterator = sourceIterator(() => {
			throw new Error("open failed");
		});
		assert.equal(iterator[STREAM_FAST_NEXT](), undefined);
		await nextMacrotask();
		await assert.rejects(iterator.next(), /open failed/u);
	});
});

test("a fast read keeps a failed asynchronous source open observed", async () => {
	await withoutUnhandledRejections(async () => {
		const iterator = sourceIterator(async () => {
			throw new Error("async open failed");
		});
		assert.equal(iterator[STREAM_FAST_NEXT](), undefined);
		await nextMacrotask();
		await assert.rejects(iterator.next(), /async open failed/u);
	});
});

test("a fast read keeps a failed asynchronous source close observed", async () => {
	await withoutUnhandledRejections(async () => {
		const iterator = sourceIterator({
			supportsRestore: true,
			restoreState() {},
			snapshotState: () => 0,
			open: () => [1],
			close: () => Promise.reject(new Error("close failed")),
		});
		assert.equal(iterator[STREAM_FAST_NEXT]().value, 1);
		assert.equal(iterator[STREAM_FAST_NEXT](), undefined);
		await nextMacrotask();
		await assert.rejects(iterator.next(), /close failed/u);
	});
});

test("a fast read keeps a failed parallel reader setup observed", async () => {
	await withoutUnhandledRejections(async () => {
		const iterator = sourceIterator(
			{
				supportsRestore: true,
				restoreState() {},
				snapshotState: () => 0,
				async createSubtaskSources() {
					throw new Error("reader setup failed");
				},
			},
			{ parallelism: 2 },
		);
		assert.equal(iterator[STREAM_FAST_NEXT](), undefined);
		await nextMacrotask();
		await assert.rejects(iterator.next(), /reader setup failed/u);
	});
});

test("a source read that aborts the job stops the read instead of waiting", async () => {
	const controller = new AbortController();
	const iterator = sourceIterator(
		() => ({
			[Symbol.asyncIterator]: () => ({
				next() {
					controller.abort(new Error("cancelled during read"));
					return new Promise(() => {});
				},
			}),
		}),
		{ signal: controller.signal },
	);
	let timer;
	const timedOut = new Promise((_resolve, reject) => {
		timer = setTimeout(() => reject(new Error("source read hung")), 1_000);
	});
	try {
		await assert.rejects(
			Promise.race([iterator.next(), timedOut]),
			/cancelled during read/u,
		);
	} finally {
		clearTimeout(timer);
	}
});

/** An input whose read aborts the exchange and then fails. */
function abortingInput(controller) {
	return {
		[Symbol.asyncIterator]: () => ({
			next() {
				controller.abort(new Error("exchange cancelled"));
				return Promise.reject(new Error("read failed after abort"));
			},
			async return() {
				return { value: undefined, done: true };
			},
		}),
	};
}

test("an exchange observes an input read that fails after it aborts", async () => {
	await withoutUnhandledRejections(async () => {
		const controller = new AbortController();
		const [first, second] = roundRobinShuffle(
			abortingInput(controller),
			2,
			controller.signal,
		);
		await assert.rejects(
			first[Symbol.asyncIterator]().next(),
			/exchange cancelled/u,
		);
		await assert.rejects(
			second[Symbol.asyncIterator]().next(),
			/exchange cancelled/u,
		);
	});
});

test("a broadcast observes an input read that fails after it aborts", async () => {
	await withoutUnhandledRejections(async () => {
		const controller = new AbortController();
		const broadcast = new AsyncBroadcast(
			abortingInput(controller),
			2,
			controller.signal,
		);
		const first = broadcast.subscribe();
		broadcast.subscribe();
		await assert.rejects(
			first[Symbol.asyncIterator]().next(),
			/exchange cancelled/u,
		);
		await assert.rejects(broadcast.finish(), /exchange cancelled/u);
	});
});
