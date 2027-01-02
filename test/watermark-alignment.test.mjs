import assert from "node:assert/strict";
import test from "node:test";
import {
	WatermarkAlignmentCoordinator,
	watermarkAlignmentParticipantId,
} from "../dist/stream/watermark-alignment.js";

const config = {
	group: "fast-and-slow",
	maxAllowedDriftMs: 5,
	updateIntervalMs: 2,
};

function participants() {
	return [
		{ nodeId: 1, parallelism: 2, config },
		{ nodeId: 2, parallelism: 1, config: { ...config } },
	];
}

const pause = (milliseconds = 8) =>
	new Promise((resolve) => setTimeout(resolve, milliseconds));

test("watermark alignment tracks active participants and releases an ahead source", async () => {
	const coordinator = new WatermarkAlignmentCoordinator(participants());
	const left = watermarkAlignmentParticipantId(1, 0);
	const fast = watermarkAlignmentParticipantId(1, 1);
	const slow = watermarkAlignmentParticipantId(2, undefined);
	assert.equal(watermarkAlignmentParticipantId(3, undefined), "3:0");
	assert.equal(watermarkAlignmentParticipantId(3, 4), "3:4");
	assert.deepEqual(await coordinator.getAlignmentState(left), {
		alignedWatermark: undefined,
		maxAllowedDriftMs: 5,
	});

	coordinator.reportWatermark(left, 10);
	coordinator.reportWatermark(fast, 12);
	await pause();
	assert.equal(
		(await coordinator.getAlignmentState(left)).alignedWatermark,
		undefined,
	);
	coordinator.reportStatus(slow, "idle");
	await pause();
	assert.equal(
		(await coordinator.getAlignmentState(left)).alignedWatermark,
		10,
	);
	coordinator.reportStatus(slow, "active");
	coordinator.reportWatermark(slow, 8);
	await pause();
	assert.equal((await coordinator.getAlignmentState(left)).alignedWatermark, 8);

	coordinator.reportWatermark(left, 20);
	await pause();
	const controller = new AbortController();
	let released = false;
	const waiting = coordinator
		.waitUntilAllowed(left, controller.signal)
		.then(() => {
			released = true;
		});
	await pause();
	assert.equal(released, false);
	coordinator.reportWatermark(slow, 15);
	coordinator.reportWatermark(fast, 18);
	await waiting;
	assert.equal(released, true);
	assert.equal(
		(await coordinator.getAlignmentState(left)).alignedWatermark,
		15,
	);
	coordinator.close();
});

test("watermark alignment rejects invalid registrations and unknown participants", async () => {
	assert.throws(
		() =>
			new WatermarkAlignmentCoordinator([
				participants()[0],
				{
					nodeId: 3,
					parallelism: 1,
					config: { ...config, maxAllowedDriftMs: 6 },
				},
			]),
		/inconsistent drift/u,
	);
	assert.throws(
		() =>
			new WatermarkAlignmentCoordinator([
				participants()[0],
				{ nodeId: 1, parallelism: 1, config },
			]),
		/Duplicate watermark alignment participant/u,
	);
	for (const registration of [
		{ nodeId: 0, parallelism: 1, config },
		{ nodeId: 1, parallelism: 0, config },
		{ nodeId: 1, parallelism: 1, config: { ...config, group: "  " } },
		{ nodeId: 1, parallelism: 1, config: { ...config, maxAllowedDriftMs: -1 } },
		{ nodeId: 1, parallelism: 1, config: { ...config, updateIntervalMs: 0 } },
	]) {
		assert.throws(
			() => new WatermarkAlignmentCoordinator([registration]),
			/Invalid watermark alignment registration/u,
		);
	}
	const coordinator = new WatermarkAlignmentCoordinator(participants());
	assert.throws(
		() => coordinator.reportWatermark("invalid", 1),
		/Invalid watermark alignment participant/u,
	);
	await assert.rejects(
		coordinator.getAlignmentState("99:0"),
		/Unknown watermark alignment participant/u,
	);
	coordinator.close();
});

test("watermark alignment handles finished sources, infinity, abort, and close", async () => {
	const coordinator = new WatermarkAlignmentCoordinator(participants());
	const left = "1:0";
	const fast = "1:1";
	const slow = "2:0";
	coordinator.reportWatermark(left, Number.POSITIVE_INFINITY);
	coordinator.reportWatermark(fast, 10);
	coordinator.reportWatermark(slow, 10);
	await pause();
	assert.equal(
		(await coordinator.getAlignmentState(left)).alignedWatermark,
		10,
	);

	coordinator.finish(fast);
	coordinator.reportStatus(fast, "active");
	coordinator.finish(slow);
	coordinator.finish(slow);
	coordinator.reportWatermark(slow, 20);
	await pause();
	assert.equal(
		(await coordinator.getAlignmentState(left)).alignedWatermark,
		Number.POSITIVE_INFINITY,
	);
	await coordinator.waitUntilAllowed(left, new AbortController().signal);

	const blocker = new WatermarkAlignmentCoordinator(participants());
	blocker.reportWatermark(left, 100);
	blocker.reportWatermark(fast, 0);
	blocker.reportWatermark(slow, 0);
	await pause();
	const controller = new AbortController();
	const aborted = blocker.waitUntilAllowed(left, controller.signal);
	controller.abort(new Error("alignment stopped"));
	await assert.rejects(aborted, /alignment stopped/u);

	const closing = blocker.waitUntilAllowed(left, new AbortController().signal);
	blocker.close();
	await closing;

	const finished = new WatermarkAlignmentCoordinator([
		{ nodeId: 7, parallelism: 1, config },
	]);
	finished.finish("7:0");
	await pause();
	assert.equal(
		(await finished.getAlignmentState("7:0")).alignedWatermark,
		Number.POSITIVE_INFINITY,
	);
	finished.close();
});

test("watermark alignment handles abort during listener registration", async () => {
	const coordinator = new WatermarkAlignmentCoordinator(participants());
	const left = "1:0";
	coordinator.reportWatermark(left, 20);
	coordinator.reportWatermark("1:1", 0);
	coordinator.reportWatermark("2:0", 0);
	await pause();

	const signal = {
		aborted: false,
		reason: undefined,
		addEventListener(_type, listener) {
			this.aborted = true;
			listener();
		},
		removeEventListener() {},
		throwIfAborted() {
			if (this.aborted) throw new Error("execution aborted");
		},
	};
	await assert.rejects(
		coordinator.waitUntilAllowed(left, signal),
		/Stream execution aborted/u,
	);
	coordinator.close();
});

test("alignment rejects ambiguous participant IDs across groups", () => {
	assert.throws(
		() =>
			new WatermarkAlignmentCoordinator([
				{ nodeId: 1, parallelism: 1, config },
				{ nodeId: 1, parallelism: 1, config: { ...config, group: "other" } },
			]),
		/Duplicate watermark alignment participant 1:0/u,
	);
});

test("alignment finds the last minimum in a large group", async () => {
	const parallelism = 200_000;
	const coordinator = new WatermarkAlignmentCoordinator([
		{ nodeId: 1, parallelism, config },
	]);
	try {
		for (let i = 0; i < parallelism; i++) {
			coordinator.reportWatermark(`1:${i}`, parallelism - i);
		}
		await pause();
		assert.equal(
			(await coordinator.getAlignmentState("1:0")).alignedWatermark,
			1,
		);
	} finally {
		coordinator.close();
	}
});
