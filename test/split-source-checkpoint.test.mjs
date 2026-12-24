import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	FileCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";
import { sleep, transactionalSink } from "./checkpoint-regression-helpers.mjs";

/** A reader that emits the numbers of its splits and asks for more. */
function rangeReader(context, beforeRecord) {
	const splits = [];
	let wake = () => {};
	let finished = false;
	const add = (added) => {
		splits.push(...added.map((split) => ({ ...split })));
		wake();
	};
	return {
		restoreState: add,
		addSplits: add,
		notifyNoMoreSplits() {
			finished = true;
			wake();
		},
		snapshotState: () => splits.map((split) => ({ ...split })),
		async *read() {
			while (true) {
				const split = splits[0];
				if (split && split.next < split.end) {
					await beforeRecord(split);
					yield { kind: "record", value: split.next++, splitId: split.id };
				} else if (split) {
					splits.shift();
					yield { kind: "split-finished", splitId: split.id };
				} else if (finished) {
					return;
				} else {
					const woken = new Promise((resolve) => {
						wake = resolve;
					});
					await context.requestSplit();
					await woken;
				}
			}
		},
	};
}

test("splits assigned after reader 0 finished are not read twice after a failure", async () => {
	const committed = [];
	let failed = false;
	const initial = [
		{ id: "a", next: 0, end: 5 },
		{ id: "b", next: 5, end: 30 },
		{ id: "c", next: 30, end: 60 },
	];
	const source = {
		boundedness: "bounded",
		createEnumerator(_context, restored) {
			const open = [...(restored ?? initial)];
			let context;
			return {
				start(started) {
					context = started;
				},
				addSplitsBack(splits) {
					open.push(...splits);
				},
				snapshotState: () => open.map((split) => ({ ...split })),
				// Reader 0 reads only split a, so it finishes first.
				async handleSplitRequest(subtaskIndex) {
					const firstIsOpen = open[0]?.id === "a";
					if (subtaskIndex === 0 && !firstIsOpen) {
						return context.signalNoMoreSplits(0);
					}
					if (subtaskIndex === 1 && firstIsOpen) {
						setTimeout(() => {
							this.handleSplitRequest(1).catch(() => {});
						}, 5);
						return;
					}
					const split = open.shift();
					return split
						? context.assignSplit(subtaskIndex, split)
						: context.signalNoMoreSplits(subtaskIndex);
				},
			};
		},
		createReader: (context) =>
			rangeReader(context, async (split) => {
				await sleep(5);
				if (split.next !== 45 || failed) return;
				failed = true;
				throw new Error("fail once");
			}),
	};
	const env = new StreamExecutionEnvironment()
		.enableCheckpointing(15)
		.setRestartStrategy({ maxAttempts: 2, delayMs: 0 });
	env
		.fromSource(source, "splits")
		.setParallelism(2)
		.sinkTo(transactionalSink(committed));
	await env.execute();
	assert.equal(failed, true);
	assert.deepEqual(
		committed.sort((a, b) => a - b),
		Array.from({ length: 60 }, (_, index) => index),
	);
});

test("checkpoints complete while a reader waits for records of a new split", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-waiting-split-"));
	const completed = [];
	const restored = [];
	let assigned = 0;
	const createSource = (stop) => ({
		boundedness: "continuous",
		createEnumerator() {
			let context;
			return {
				start(started) {
					context = started;
				},
				handleSplitRequest(subtaskIndex) {
					assigned += 1;
					return context.assignSplit(subtaskIndex, { id: "empty", offset: 7 });
				},
				addSplitsBack() {
					assert.fail("the reader state holds the split");
				},
				snapshotState: () => [],
				notifyCheckpointComplete(checkpointId) {
					completed.push(checkpointId);
					if (completed.length % 3 === 0) stop();
				},
			};
		},
		createReader(context) {
			const splits = [];
			let wake = () => {};
			return {
				restoreState(state) {
					restored.push(...state);
					splits.push(...state);
				},
				addSplits(added) {
					splits.push(...added);
					wake();
				},
				snapshotState: () => splits.map((split) => ({ ...split })),
				async *read() {
					if (splits.length === 0) {
						const woken = new Promise((resolve) => {
							wake = resolve;
						});
						await context.requestSplit();
						await woken;
					}
					// The split has no records yet.
					await new Promise((resolve) => {
						context.signal.addEventListener("abort", resolve, { once: true });
					});
				},
			};
		},
	});
	const run = async () => {
		const controller = new AbortController();
		const env = new StreamExecutionEnvironment().enableCheckpointing({
			intervalMs: 20,
			checkpointTimeoutMs: 10_000,
			storage: new FileCheckpointStorage(directory),
		});
		env
			.fromSource(
				createSource(() => controller.abort(new Error("enough"))),
				"waiting",
			)
			.forEach(() => {});
		await assert.rejects(
			env.execute("waiting", { signal: controller.signal }),
			/enough/u,
		);
	};
	try {
		await run();
		assert.ok(completed.length >= 3);
		assert.deepEqual(restored, []);
		await run();
		assert.deepEqual(restored, [{ id: "empty", offset: 7 }]);
		assert.equal(assigned, 1);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
