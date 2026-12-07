import assert from "node:assert/strict";
import test from "node:test";
import { scheduleExecutionPlan } from "../dist/stream/worker-scheduler.js";

test("worker scheduling balances slots and preserves forward and coordinator placement", () => {
	const plan = {
		nodes: [
			{ id: 1, name: "source", parallelism: 2, inputs: [] },
			{
				id: 2,
				name: "forward map",
				parallelism: 2,
				inputs: [1],
				inputPartitioning: "forward",
			},
			{
				id: 3,
				name: "coordinator",
				parallelism: 2,
				inputs: [2],
				coordinatorPlacement: "worker-zero",
			},
			{
				id: 4,
				name: "broadcast",
				parallelism: 1,
				inputs: [2],
				inputPartitionings: ["broadcast"],
			},
		],
		sinks: [
			{ id: 1, name: "forward sink", input: 2, parallelism: 2 },
			{
				id: 2,
				name: "round-robin sink",
				input: 4,
				parallelism: 1,
				inputPartitioning: "rebalance",
			},
		],
	};
	const schedule = scheduleExecutionPlan(plan, [
		{ id: "worker-a", slots: 2 },
		{ id: "worker-b", slots: 2 },
	]);

	const tasks = (kind, id) =>
		schedule.tasks.filter((task) => task.kind === kind && task.id === id);
	const source = tasks("operator", 1);
	const forward = tasks("operator", 2);
	assert.deepEqual(
		forward.map(({ workerId, slotIndex }) => [workerId, slotIndex]),
		source.map(({ workerId, slotIndex }) => [workerId, slotIndex]),
	);
	assert.equal(tasks("operator", 3)[0].workerId, "worker-a");
	assert.deepEqual(
		tasks("sink", 1).map(({ workerId, slotIndex }) => [workerId, slotIndex]),
		forward.map(({ workerId, slotIndex }) => [workerId, slotIndex]),
	);
	assert.equal(tasks("sink", 2).length, 1);
	assert.deepEqual(
		schedule.workerLoads.map(({ workerId, slots }) => [workerId, slots.length]),
		[
			["worker-a", 2],
			["worker-b", 2],
		],
	);
});

test("worker scheduler validates workers, task parallelism, and forward fallbacks", () => {
	assert.throws(
		() => scheduleExecutionPlan({ nodes: [], sinks: [] }, []),
		/At least one worker/u,
	);
	assert.throws(
		() =>
			scheduleExecutionPlan({ nodes: [], sinks: [] }, [{ id: "", slots: 1 }]),
		/non-empty strings/u,
	);
	assert.throws(
		() =>
			scheduleExecutionPlan({ nodes: [], sinks: [] }, [
				{ id: "same", slots: 1 },
				{ id: "same", slots: 1 },
			]),
		/duplicated/u,
	);
	assert.throws(
		() =>
			scheduleExecutionPlan({ nodes: [], sinks: [] }, [
				{ id: "bad", slots: 0 },
			]),
		/positive safe integer/u,
	);
	assert.throws(
		() =>
			scheduleExecutionPlan(
				{
					nodes: [{ id: 1, name: "too-wide", parallelism: 2, inputs: [] }],
					sinks: [],
				},
				[{ id: "one-slot", slots: 1 }],
			),
		/worker topology has 1 slots/u,
	);
	assert.throws(
		() =>
			scheduleExecutionPlan(
				{
					nodes: [{ id: 1, name: "one", parallelism: 1, inputs: [] }],
					sinks: [{ id: 1, name: "too-wide", input: 1, parallelism: 2 }],
				},
				[{ id: "one-slot", slots: 1 }],
			),
		/Sink too-wide has parallelism 2/u,
	);
	assert.throws(
		() =>
			scheduleExecutionPlan(
				{
					nodes: [{ id: 1, name: "bad", parallelism: 0, inputs: [] }],
					sinks: [],
				},
				[{ id: "worker", slots: 1 }],
			),
		/Operator bad must be a positive safe integer/u,
	);

	const schedule = scheduleExecutionPlan(
		{
			nodes: [
				{ id: 1, name: "parent", parallelism: 1, inputs: [] },
				{
					id: 2,
					name: "non-forward child",
					parallelism: 1,
					inputs: [1],
					inputPartitioning: "shuffle",
				},
				{
					id: 3,
					name: "forward mismatch",
					parallelism: 2,
					inputs: [1],
					inputPartitioning: "forward",
				},
			],
			sinks: [],
		},
		[
			{ id: "a", slots: 1 },
			{ id: "b", slots: 2 },
		],
	);
	assert.equal(schedule.tasks.find(({ id }) => id === 2).workerId, "b");
	assert.equal(
		schedule.tasks.find(
			({ id, subtaskIndex }) => id === 3 && subtaskIndex === 0,
		).workerId,
		"b",
	);
});
