import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";

function source() {
	let position = 0;
	return {
		supportsRestore: true,
		checkpointMode: "end",
		restoreState(state) {
			position = state?.position ?? 0;
			if (state) assert.deepEqual(state.details, ["saved"]);
		},
		snapshotState() {
			return { position, details: ["saved"] };
		},
		*open() {
			if (!position) {
				position++;
				yield "record";
			}
		},
	};
}

function setup(sink) {
	let saved;
	let prepared;
	const storage = {
		async load() {
			return saved;
		},
		async save(snapshot) {
			saved = structuredClone(snapshot);
			if (snapshot.pendingSinkCommits.size) prepared = saved;
		},
	};
	const execute = (name) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing({
			intervalMs: 1_000,
			storage,
		});
		env.fromCheckpointableSource(source()).sinkTo(sink);
		return env.execute(name);
	};
	return {
		execute,
		saved: () => saved,
		usePrepared: () => {
			saved = prepared;
		},
	};
}

async function drain(records) {
	for await (const _record of records) {
	}
}

test("stateless sinks need only one full copy when recovering", async () => {
	const { execute } = setup({ write: drain });
	await execute("copy-on-recovery");
	const clone = globalThis.structuredClone;
	let copies = 0;
	try {
		globalThis.structuredClone = (value, ...args) => {
			if (value instanceof Map && value.has("source:1")) copies++;
			return clone(value, ...args);
		};
		await execute("copy-on-recovery");
	} finally {
		globalThis.structuredClone = clone;
	}
	assert.equal(copies, 1);
});

test("sink recovery sees all state without changing the recovered snapshot", async () => {
	let inspected = false;
	const { execute, saved } = setup({
		stateKey: "sink:state",
		restoreState(context) {
			const state = context.restoredState.get("source:1");
			if (state) {
				inspected = true;
				state.details.push("sink change");
			}
		},
		open(context) {
			const state = context.restoredState.get("source:1");
			if (state) assert.deepEqual(state.details, ["saved"]);
		},
		write: drain,
	});
	await execute("isolated-recovery");
	const original = saved();
	await execute("isolated-recovery");
	assert.equal(inspected, true);
	assert.deepEqual(original.states.get("source:1").details, ["saved"]);
});

test("pending commit callbacks receive an isolated recovery view", async () => {
	let replayed = false;
	const { execute, usePrepared } = setup({
		stateKey: "sink:transaction",
		commitCheckpoint(_barrier, _committable, context) {
			if (!context.hasPendingCheckpointCommit) return;
			const state = context.restoredState.get("source:1");
			assert.deepEqual(state.details, ["saved"]);
			state.details.push("commit change");
			replayed = true;
		},
		open(context) {
			const state = context.restoredState.get("source:1");
			if (state) assert.deepEqual(state.details, ["saved"]);
		},
		write: drain,
	});
	await execute("pending-recovery-copy");
	usePrepared();
	await execute("pending-recovery-copy");
	assert.equal(replayed, true);
});
