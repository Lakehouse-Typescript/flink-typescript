import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";

/** Window starts held in the window checkpoints within saved operator state. */
function savedWindowStarts(value, starts = []) {
	if (value instanceof Map) {
		for (const entry of value.values()) savedWindowStarts(entry, starts);
	} else if (Array.isArray(value)) {
		for (const entry of value) savedWindowStarts(entry, starts);
	} else if (value !== null && typeof value === "object") {
		if (value.version === 2 && value.windows instanceof Map) {
			for (const keyed of value.windows.values()) {
				starts.push(...keyed.windows.keys());
			}
			return starts;
		}
		for (const entry of Object.values(value)) savedWindowStarts(entry, starts);
	}
	return starts;
}

test("a window leaves keyed state once the watermark passes its cleanup time", async () => {
	const savepoints = new Map();
	let markWatermarkSent;
	const watermarkSent = new Promise((resolve) => {
		markWatermarkSent = resolve;
	});
	const record = (key, timestamp) => ({
		kind: "record",
		value: { key, count: 1 },
		timestamp,
	});
	const source = {
		checkpointMode: "request",
		restoreState() {},
		snapshotState() {
			return {};
		},
		openWithCheckpoints(context) {
			return (async function* () {
				yield record("a", 1);
				// After the first watermark, windows are cleaned up through
				// the deadline queue rather than a scan of every window.
				yield { kind: "watermark", timestamp: 0 };
				yield record("a", 5);
				yield record("b", 12);
				yield record("a", 25);
				yield record("b", 31);
				// Windows [0, 10), [10, 20) and [20, 30) end before 35 and,
				// with no allowed lateness, are cleaned up; [30, 40) stays.
				yield { kind: "watermark", timestamp: 35 };
				markWatermarkSent();
				await new Promise((resolve) => {
					context.signal.addEventListener("abort", resolve, { once: true });
				});
				context.signal.throwIfAborted();
			})();
		},
	};
	const env = new StreamExecutionEnvironment().enableCheckpointing(20);
	env.setSavepointStorage({
		async save(path, snapshot) {
			savepoints.set(path, snapshot);
		},
		async load(path) {
			return savepoints.get(path);
		},
	});
	const fired = [];
	env
		.fromSource(source, "Window Cleanup Source")
		.keyBy((event) => event.key)
		.windowTumbling(10)
		.reduce((left, right) => ({
			key: left.key,
			count: left.count + right.count,
		}))
		.forEach((total) => {
			fired.push(total);
		});
	const running = env.submit("window-state-cleanup");
	await watermarkSent;
	// The savepoint barrier follows the watermark, so its cleanup has run.
	await running.triggerSavepoint("memory://window-state-cleanup");
	running.cancel(new Error("window state captured"));
	await assert.rejects(running.completion, /window state captured/);

	assert.deepEqual(
		savedWindowStarts(savepoints.get("memory://window-state-cleanup")),
		[30],
	);
	assert.deepEqual(
		fired.sort((left, right) => left.key.localeCompare(right.key)),
		[
			{ key: "a", count: 2 },
			{ key: "a", count: 1 },
			{ key: "b", count: 1 },
		].sort((left, right) => left.key.localeCompare(right.key)),
	);
});
