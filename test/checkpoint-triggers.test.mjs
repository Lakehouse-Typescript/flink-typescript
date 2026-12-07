import assert from "node:assert/strict";
import test from "node:test";
import { CheckpointTriggerCoordinator } from "../dist/stream/checkpoint-triggers.js";

test("checkpoint triggers share one ID and advance after completion", async () => {
	const triggers = new CheckpointTriggerCoordinator(4n, 1_000);
	const first = triggers.subscribe();
	const second = triggers.subscribe();
	const firstRequest = first.waitForCheckpoint();
	const secondRequest = second.waitForCheckpoint();

	const checkpointId = triggers.requestCheckpoint();
	assert.equal(checkpointId, 5n);
	assert.equal(triggers.requestCheckpoint(), checkpointId);
	assert.equal(await firstRequest, checkpointId);
	assert.equal(await secondRequest, checkpointId);
	assert.equal(first.pendingCheckpointId, checkpointId);
	assert.equal(second.pendingCheckpointId, checkpointId);

	const completed = triggers.waitForCompletion(checkpointId);
	first.markHandled(checkpointId);
	second.markHandled(checkpointId);
	triggers.complete(checkpointId);
	await completed;
	assert.equal(first.pendingCheckpointId, undefined);
	assert.equal(triggers.requestCheckpoint(), 6n);
	triggers.close();
	first.close();
	second.close();
});

test("checkpoint trigger timer requests another ID after completion", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 5);
	const reader = triggers.subscribe();
	try {
		const firstRequest = reader.waitForCheckpoint();
		triggers.start();
		const firstId = await firstRequest;
		assert.equal(firstId, 1n);
		const firstCompletion = triggers.waitForCompletion(firstId);
		reader.markHandled(firstId);
		triggers.complete(firstId);
		await firstCompletion;
		assert.equal(await reader.waitForCheckpoint(), 2n);
	} finally {
		triggers.close();
	}
});

test("checkpoint trigger timer stops when a request fails", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 1);
	let attempts = 0;
	triggers.requestCheckpoint = () => {
		attempts += 1;
		throw new Error("trigger request failed");
	};
	triggers.start();
	await new Promise((resolve) => setTimeout(resolve, 10));
	assert.equal(attempts, 1);
	triggers.close();
});

test("checkpoint trigger failure and close reject waiters", async () => {
	const failure = new Error("checkpoint trigger failed");
	const triggers = new CheckpointTriggerCoordinator(0n, 1_000);
	const reader = triggers.subscribe();
	const checkpointId = triggers.requestCheckpoint();
	const completion = triggers.waitForCompletion(checkpointId);
	reader.markHandled(checkpointId);
	const nextRequest = reader.waitForCheckpoint();
	triggers.fail(failure);
	await assert.rejects(completion, (error) => error === failure);
	await assert.rejects(nextRequest, (error) => error === failure);
	assert.throws(
		() => triggers.requestCheckpoint(),
		(error) => error === failure,
	);
	assert.throws(
		() => triggers.subscribe(),
		(error) => error === failure,
	);

	const closed = new CheckpointTriggerCoordinator(0n, 1_000);
	const closedReader = closed.subscribe();
	const closedWaiter = closedReader.waitForCheckpoint();
	closed.close();
	await assert.rejects(closedWaiter, /closed/u);
	assert.throws(() => closed.subscribe(), /closed/u);
	assert.throws(() => closed.trigger(1n), /closed/u);

	const closing = new CheckpointTriggerCoordinator(0n, 1_000);
	const closingCheckpointId = closing.requestCheckpoint();
	const closingCompletion = closing.waitForCompletion(closingCheckpointId);
	const closeFailure = new Error("coordinator closed during checkpoint");
	closing.close(closeFailure);
	await assert.rejects(closingCompletion, (error) => error === closeFailure);
});

test("checkpoint trigger readers reject stale handling and complete closed waiters", async () => {
	const triggers = new CheckpointTriggerCoordinator(3n, 1_000);
	const reader = triggers.subscribe();
	assert.equal(triggers.isOpen(), true);
	assert.equal(triggers.currentCheckpointId(), undefined);
	await triggers.waitForCompletion(3n);
	assert.throws(() => reader.markHandled(3n), /after 3/u);

	const readerWaiter = reader.waitForCheckpoint();
	const stopped = new Error("reader stopped");
	reader.close(stopped);
	reader.close(stopped);
	await assert.rejects(readerWaiter, (error) => error === stopped);
	await assert.rejects(reader.waitForCheckpoint(), /reader is closed/u);

	triggers.start();
	triggers.start();
	triggers.close();
	triggers.start();
	await triggers.waitForCompletion(3n);
	await assert.rejects(triggers.waitForCompletion(4n), /closed/u);
	assert.equal(triggers.isOpen(), false);
});

test("checkpoint completion wait uses a fallback after an empty failure reason", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 1_000);
	triggers.fail(undefined);
	await assert.rejects(
		triggers.waitForCompletion(1n),
		/Checkpoint trigger coordinator is closed/u,
	);
});

test("explicit checkpoint triggers notify lifecycle listeners by registration count", async () => {
	const completed = [];
	const aborted = [];
	const requests = [];
	const triggers = new CheckpointTriggerCoordinator(4n, 1_000, (id) => {
		requests.push(id);
	});
	const reader = triggers.subscribe();
	const listener = {
		notifyCheckpointComplete(id) {
			completed.push(id);
		},
		notifyCheckpointAborted(id) {
			aborted.push(id);
		},
	};
	const unregisterFirst = triggers.registerCheckpointListener(listener);
	const unregisterSecond = triggers.registerCheckpointListener(listener);
	triggers.registerCheckpointListener({})();

	assert.throws(() => triggers.trigger(6n), /does not follow/u);
	triggers.trigger(5n);
	triggers.trigger(5n);
	assert.equal(await reader.waitForCheckpoint(), 5n);
	assert.equal(triggers.requestCheckpoint(), 5n);
	assert.deepEqual(requests, []);
	await triggers.notifyCheckpointAborted(5n);
	await triggers.complete(5n);
	assert.deepEqual(aborted, [5n]);
	assert.deepEqual(completed, [5n]);

	unregisterFirst();
	triggers.trigger(6n);
	await triggers.complete(6n);
	assert.deepEqual(completed, [5n, 6n]);
	unregisterSecond();
	unregisterSecond();
	triggers.trigger(7n);
	await triggers.complete(7n);
	assert.deepEqual(completed, [5n, 6n]);
	reader.close();
	triggers.close();
});

test("checkpoint listener errors preserve single failures and aggregate multiple failures", async () => {
	const failure = new Error("listener failed");
	const single = new CheckpointTriggerCoordinator(0n, 1_000);
	single.registerCheckpointListener({
		notifyCheckpointComplete() {
			throw failure;
		},
	});
	single.trigger(1n);
	await single.notifyCheckpointAborted(1n);
	await assert.rejects(single.complete(1n), (error) => error === failure);
	single.close();

	const asynchronousFailure = new Error("asynchronous listener failed");
	const asynchronous = new CheckpointTriggerCoordinator(0n, 1_000);
	asynchronous.registerCheckpointListener({
		async notifyCheckpointComplete() {
			throw asynchronousFailure;
		},
	});
	asynchronous.trigger(1n);
	await assert.rejects(
		asynchronous.complete(1n),
		(error) => error === asynchronousFailure,
	);
	asynchronous.close();

	const multiple = new CheckpointTriggerCoordinator(0n, 1_000);
	multiple.registerCheckpointListener({
		async notifyCheckpointAborted() {
			throw new Error("first");
		},
	});
	multiple.registerCheckpointListener({
		async notifyCheckpointAborted() {
			throw new Error("second");
		},
	});
	await multiple.complete(1n);
	await assert.rejects(
		multiple.notifyCheckpointAborted(1n),
		(error) => error instanceof AggregateError && error.errors.length === 2,
	);
	multiple.close();
});

test("checkpoint listener notifications succeed when no listeners are registered", async () => {
	const triggers = new CheckpointTriggerCoordinator(0n, 1_000);
	triggers.trigger(1n);
	await triggers.complete(1n);
	await triggers.notifyCheckpointAborted(1n);
	triggers.close();
});
