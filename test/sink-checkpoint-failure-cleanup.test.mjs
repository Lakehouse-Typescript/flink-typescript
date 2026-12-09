import assert from "node:assert/strict";
import test from "node:test";
import {
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";

const sleep = (milliseconds) =>
	new Promise((resolve) => setTimeout(resolve, milliseconds));

// A source whose reads wait, so a read is pending when the sink fails, and
// that records when each attempt's reader opens and closes.
function trackedSource(events) {
	let attempts = 0;
	return {
		supportsRestore: true,
		restoreState() {},
		snapshotState() {
			return 0;
		},
		open() {
			const attempt = ++attempts;
			events.push(`open ${attempt}`);
			return (async function* () {
				try {
					for (let position = 0; position < 20; position += 1) {
						await sleep(2);
						yield position;
					}
				} finally {
					events.push(`close ${attempt}`);
				}
			})();
		},
		attempts: () => attempts,
	};
}

for (const parallelism of [1, 2]) {
	test(`a failed sink checkpoint closes the attempt's source before a restart, sink parallelism ${parallelism}`, async () => {
		const events = [];
		const source = trackedSource(events);
		const environment = new StreamExecutionEnvironment()
			.enableCheckpointing({
				intervalMs: 10,
				storage: new MemoryCheckpointStorage(),
			})
			.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
		const writer = () => ({
			async write(records) {
				for await (const _record of records) {
					// Drain.
				}
			},
			prepareCheckpoint() {
				if (source.attempts() === 1) throw new Error("prepare fails");
				return null;
			},
			commitCheckpoint() {},
		});
		const input = environment.fromSource(source, "tracked");
		if (parallelism === 1) {
			input.sinkTo(writer(), "tx");
		} else {
			input
				.sinkTo({ stateKey: "tx", createWriter: writer }, "tx")
				.setParallelism(parallelism);
		}
		await environment.execute(`sink checkpoint failure p${parallelism}`);
		assert.deepEqual(events, ["open 1", "close 1", "open 2", "close 2"]);
	});
}

test("a failed parallel operator closes the attempt's source before a restart", async () => {
	const events = [];
	const source = trackedSource(events);
	const environment = new StreamExecutionEnvironment()
		.enableCheckpointing({
			intervalMs: 10,
			storage: new MemoryCheckpointStorage(),
		})
		.setRestartStrategy({ maxAttempts: 1, delayMs: 0 });
	environment
		.fromSource(source, "tracked")
		.map((value) => {
			if (source.attempts() === 1 && value === 3) throw new Error("map fails");
			return value;
		})
		.setParallelism(2)
		.forEach(() => {});
	await environment.execute("parallel operator failure");
	assert.deepEqual(events, ["open 1", "close 1", "open 2", "close 2"]);
});
