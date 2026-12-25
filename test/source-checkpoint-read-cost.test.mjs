import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
import { checkpointTriggerContext } from "../dist/stream/checkpoint-triggers.js";
import { ObservedInput } from "../dist/stream/observed-input.js";

// A checkpointed asynchronous source pays for checkpoint requests once per
// request, not once per record, and its saved state is still a copy taken
// at the barrier.

/**
 * A storage that keeps the saved snapshots as given, without copying them,
 * so a state the runtime did not copy would change after the save.
 */
function recordingStorage() {
	return {
		saved: [],
		async load() {
			return undefined;
		},
		async save(snapshot) {
			this.saved.push(snapshot);
		},
	};
}

/**
 * An async source whose snapshot returns the same state object every time
 * and changes it on each read.
 */
function sharedStateSource(total, mode, makeState = () => ({ position: 0 })) {
	let state = makeState();
	return {
		...(mode !== undefined && { checkpointMode: mode }),
		restoreState() {
			state = makeState();
		},
		snapshotState() {
			return state;
		},
		async *open(context) {
			while (state.position < total) {
				// Fast readers can finish before the first periodic checkpoint.
				if (state.position === total / 2) {
					context?.[checkpointTriggerContext]?.requestCheckpoint();
				}
				await new Promise((resolve) => setImmediate(resolve));
				yield state.position++;
			}
		},
	};
}

function sourceStates(storage) {
	return storage.saved
		.filter((snapshot) => snapshot.pendingSinkCommits.size === 0)
		.map((snapshot) => {
			const keys = [...snapshot.states.keys()].filter((key) =>
				key.startsWith("source:"),
			);
			assert.equal(keys.length, 1);
			return snapshot.states.get(keys[0]);
		});
}

for (const mode of [undefined, "request"]) {
	const label = mode === undefined ? "default" : mode;

	test(`a ${label}-mode async source waits for checkpoint requests once per request`, async (t) => {
		const created = { count: 0 };
		const Original = globalThis.AbortController;
		globalThis.AbortController = class extends Original {
			constructor() {
				super();
				created.count += 1;
			}
		};
		t.after(() => {
			globalThis.AbortController = Original;
		});
		const total = 2_000;
		const storage = recordingStorage();
		const env = new StreamExecutionEnvironment().enableCheckpointing({
			intervalMs: 60_000,
			storage,
		});
		const seen = [];
		env
			.fromSource(sharedStateSource(total, mode), "shared")
			.forEach((value) => {
				seen.push(value);
			});
		const before = created.count;

		await env.execute(`read-cost-${label}`);

		assert.equal(seen.length, total);
		assert.ok(storage.saved.length >= 2, "checkpoints completed");
		// A wait per record would create one controller per record.
		assert.ok(
			created.count - before < total / 10,
			`created ${created.count - before} abort controllers for ${total} records`,
		);
	});

	test(`a ${label}-mode async source saves a copy of a state it keeps changing`, async () => {
		const total = 1_000;
		const storage = recordingStorage();
		const env = new StreamExecutionEnvironment().enableCheckpointing({
			intervalMs: 60_000,
			storage,
		});
		env.fromSource(sharedStateSource(total, mode), "shared").forEach(() => {});

		await env.execute(`read-copy-${label}`);

		const states = sourceStates(storage);
		assert.ok(states.length >= 2, "checkpoints completed");
		const positions = states.map((state) => state.position);
		assert.equal(positions.at(-1), total);
		assert.ok(
			positions.some((position) => position < total),
			`every saved state shows the final position: ${positions.join(", ")}`,
		);
		for (let index = 1; index < positions.length; index += 1) {
			assert.ok(positions[index - 1] <= positions[index]);
			assert.notEqual(states[index - 1], states[index]);
		}
		assert.equal(Object.getPrototypeOf(states[0]), Object.prototype);
	});
}

test("source states that are not flat plain objects keep the structuredClone copy", async () => {
	const total = 200;
	const storage = recordingStorage();
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 5,
		storage,
	});
	class Position {
		position = 0;
		nested = { reads: [] };
	}
	const source = sharedStateSource(total, "request", () => new Position());
	const open = source.open;
	source.open = async function* () {
		for await (const value of open()) {
			source.snapshotState().nested.reads.push(value);
			yield value;
		}
	};
	env.fromSource(source, "nested").forEach(() => {});

	await env.execute("read-copy-nested");

	const states = sourceStates(storage);
	assert.ok(states.length >= 1);
	for (const state of states) {
		// structuredClone drops the class and copies nested values.
		assert.equal(Object.getPrototypeOf(state), Object.prototype);
		assert.deepEqual(
			state.nested.reads,
			Array.from({ length: state.position }, (_, index) => index),
		);
	}
});

test("a proxy source state fails like structuredClone does", async () => {
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 5,
		storage: recordingStorage(),
	});
	const source = sharedStateSource(20, "request");
	source.snapshotState = () => new Proxy({ position: 0 }, {});
	env.fromSource(source, "proxy").forEach(() => {});

	await assert.rejects(env.execute("read-copy-proxy"), {
		name: "DataCloneError",
	});
});

test("a source state with an own __proto__ key keeps it", async () => {
	const storage = recordingStorage();
	const env = new StreamExecutionEnvironment().enableCheckpointing({
		intervalMs: 5,
		storage,
	});
	const source = sharedStateSource(20, "request");
	source.snapshotState = () => JSON.parse('{"__proto__": 7, "position": 1}');
	env.fromSource(source, "proto").forEach(() => {});

	await env.execute("read-copy-proto");

	const [state] = sourceStates(storage);
	assert.ok(Object.hasOwn(state, "__proto__"));
	assert.equal(Object.getOwnPropertyDescriptor(state, "__proto__").value, 7);
	assert.equal(Object.getPrototypeOf(state), Object.prototype);
});

for (const eventSource of [false, true]) {
	test(`an idle ${eventSource ? "event" : "record"} source observes its pending read once`, {
		timeout: 10_000,
	}, async (t) => {
		const listens = new WeakMap();
		let mostListens = 0;
		const listen = ObservedInput.prototype.listen;
		ObservedInput.prototype.listen = function (listener) {
			const count = (listens.get(this) ?? 0) + 1;
			listens.set(this, count);
			mostListens = Math.max(mostListens, count);
			return listen.call(this, listener);
		};
		t.after(() => {
			ObservedInput.prototype.listen = listen;
		});
		let completeRead;
		const pendingRead = new Promise((resolve) => {
			completeRead = () => resolve({ done: true, value: undefined });
		});
		let completed = 0;
		const open = () => ({
			next: () => pendingRead,
			[Symbol.asyncIterator]() {
				return this;
			},
		});
		const source = {
			checkpointMode: "request",
			restoreState() {},
			snapshotState: () => 0,
			...(eventSource ? { openWithCheckpoints: open } : { open }),
			notifyCheckpointComplete() {
				if (++completed === 6) completeRead();
			},
		};
		const env = new StreamExecutionEnvironment().enableCheckpointing({
			intervalMs: 10,
		});
		env.fromSource(source, "idle").forEach(() => {});
		await env.execute("idle-read-cost");
		assert.ok(completed >= 6);
		assert.ok(mostListens >= 6, "the same read is reused across checkpoints");
	});
}
