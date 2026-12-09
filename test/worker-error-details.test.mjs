import assert from "node:assert/strict";
import test from "node:test";
import { deserialize, serialize } from "node:v8";
import {
	runRemoteWorkerModule,
	startRemoteWorkerGroup,
} from "../dist/stream/remote-worker.js";
import {
	describeWorkerError,
	reducedWorkerErrors,
	restoreWorkerError,
} from "../dist/stream/worker-protocol.js";
import {
	submitJobModule,
	submitWorkerGroup,
} from "../dist/stream/worker-process.js";
import { scheduleExecutionPlan } from "../dist/stream/worker-scheduler.js";
import {
	assertDetailedFailure,
	detailedFailure,
} from "./worker-fixture-detailed-failure-job.mjs";
import { createStreamExecutionEnvironment as forwardedFailureEnvironment } from "./worker-fixture-forwarded-failure-job.mjs";
import { runWorkerGroup } from "./worker-group-runner.mjs";

const failingJob = new URL(
	"./worker-fixture-detailed-failure-job.mjs",
	import.meta.url,
);
const forwardedFailureJob = new URL(
	"./worker-fixture-forwarded-failure-job.mjs",
	import.meta.url,
);

/** Describe in this process and rebuild after a structured-clone round trip. */
function roundTrip(error) {
	return restoreWorkerError(deserialize(serialize(describeWorkerError(error))));
}

test("a worker error keeps its name, properties, and cause chain across a clone", () => {
	assertDetailedFailure(assert, roundTrip(detailedFailure()));
});

test("worker error descriptions skip what cannot cross and stay finite", () => {
	const cyclic = new Error("outer");
	const inner = new Error("inner", { cause: cyclic });
	cyclic.cause = inner;
	const restored = roundTrip(cyclic);
	assert.equal(restored.cause.message, "inner");
	assert.equal(restored.cause.cause, undefined, "a cycle ends the chain");

	let deep = new Error("level 0");
	for (let level = 1; level <= 40; level += 1) {
		deep = new Error(`level ${level}`, { cause: deep });
	}
	let depth = 0;
	for (let error = roundTrip(deep); error.cause; error = error.cause) {
		depth += 1;
	}
	assert.equal(depth, 16, "deep chains are cut off");

	const unclonable = new Error("unclonable", {
		cause: { callback: () => {} },
	});
	Object.defineProperty(unclonable, "broken", {
		enumerable: true,
		get() {
			throw new Error("getter failed");
		},
	});
	unclonable.symbol = Symbol("x");
	unclonable.nothing = undefined;
	unclonable.nested = { fn() {} };
	const description = describeWorkerError(unclonable);
	assert.equal("cause" in description, false);
	assert.deepEqual(Object.keys(description.properties), ["nothing"]);
	assert.deepEqual(describeWorkerError("plain"), {
		name: "Error",
		message: "plain",
	});
	assert.deepEqual(roundTrip(new Error("x", { cause: 0 })).cause, 0);
	assert.equal(roundTrip(new Error("x", { cause: null })).cause, null);
});

test("restoring a worker error tolerates malformed descriptions", () => {
	assert.equal(restoreWorkerError(undefined).message, "undefined");
	const restored = restoreWorkerError({
		name: "Custom",
		message: "bad parts",
		stack: 5,
		cause: { neither: true },
		properties: {
			code: "E_X",
			name: "Forged",
			["__proto__"]: { polluted: true },
		},
	});
	assert.equal(restored.name, "Custom");
	assert.equal(restored.code, "E_X");
	assert.equal(restored.cause, undefined);
	assert.equal(Object.getPrototypeOf(restored), Error.prototype);
	assert.equal(restored.polluted, undefined);
	const withArrayProperties = restoreWorkerError({
		name: "Error",
		message: "array",
		properties: ["ignored"],
		cause: { error: "not an object" },
	});
	assert.equal(withArrayProperties.cause.message, "not an object");
	assert.equal(withArrayProperties[0], undefined);
	assert.equal(restoreWorkerError({ message: "nameless" }).name, "Error");
});

test("worker error descriptions shrink in steps for small frames", () => {
	const full = describeWorkerError(detailedFailure());
	const [withoutDetails, bare] = reducedWorkerErrors(full);
	assert.deepEqual(Object.keys(withoutDetails), ["name", "message", "stack"]);
	assert.deepEqual(bare, { name: full.name, message: full.message });
	assert.deepEqual(reducedWorkerErrors({ name: "Error", message: "x" }), []);
	assert.equal(
		reducedWorkerErrors({ name: "Error", message: "x", stack: "s" }).length,
		1,
	);
});

test("a worker process failure keeps its details across IPC", async () => {
	await assert.rejects(
		submitJobModule(failingJob, "detailed").completion,
		(error) => assertDetailedFailure(assert, error),
	);
	await assert.rejects(
		submitWorkerGroup(
			failingJob,
			[
				{ id: "worker-a", slots: 1 },
				{ id: "worker-b", slots: 1 },
			],
			"detailed-group",
		).completion,
		(error) => assertDetailedFailure(assert, error),
	);
});

test("a remote worker failure keeps its details across the network", async () => {
	const group = await startRemoteWorkerGroup([{ id: "remote-0", slots: 1 }], {
		token: "shared-secret",
	});
	const groupFailure = assert.rejects(group.completion, (error) =>
		assertDetailedFailure(assert, error),
	);
	await assert.rejects(
		runRemoteWorkerModule(failingJob, {
			endpoint: group.endpoint,
			workerId: "remote-0",
		}),
		/order 7 rejected/u,
	);
	await groupFailure;
});

test("a remote worker failure too large for a frame is sent with less detail", async () => {
	const group = await startRemoteWorkerGroup([{ id: "remote-0", slots: 1 }], {
		token: "shared-secret",
		maxFrameBytes: 600,
	});
	const groupFailure = assert.rejects(group.completion, (error) => {
		assert.equal(error.name, "OrderRejectedError");
		assert.equal(error.message, "order 7 rejected");
		assert.equal(error.cause, undefined);
		assert.equal(error.code, undefined);
		return true;
	});
	await assert.rejects(
		runRemoteWorkerModule(failingJob, {
			endpoint: group.endpoint,
			workerId: "remote-0",
		}),
		/order 7 rejected/u,
	);
	await groupFailure;
});

test("a worker group reports the error of the worker where a failure began", {
	timeout: 30_000,
}, async () => {
	const workers = [
		{ id: "worker-a", slots: 1 },
		{ id: "worker-b", slots: 1 },
	];
	const sinkWorkers = scheduleExecutionPlan(
		forwardedFailureEnvironment({ workerIndex: 0 }).executionPlan(),
		workers,
	)
		.tasks.filter(({ kind }) => kind === "sink")
		.map(({ workerId }) => workerId);
	assert.deepEqual(sinkWorkers.sort(), ["worker-a", "worker-b"]);
	// Both workers fail with an error that wraps the failure they read, and
	// either may report first. Each run must report the map's error.
	for (let run = 0; run < 3; run += 1) {
		await assert.rejects(
			runWorkerGroup(forwardedFailureJob, workers, `forwarded-${run}`),
			(error) => {
				assertDetailedFailure(assert, error);
				assert.doesNotMatch(error.stack, /readProducerChannel/u);
				return true;
			},
		);
	}
});
