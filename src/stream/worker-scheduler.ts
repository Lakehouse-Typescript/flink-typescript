import type { StreamExecutionPlan } from "./graph.js";

/** A worker of a group and the number of task slots it offers. */
export interface WorkerSlotPoolEntry {
	/** The worker's ID, unique in the group. */
	readonly id: string;
	/** Number of slots; each subtask of one operator or sink takes its own slot. */
	readonly slots: number;
}

/** One subtask placed on a worker slot by {@link scheduleExecutionPlan}. */
export interface ScheduledStreamTask {
	/** `"operator"` for a source or operator subtask, `"sink"` for a sink writer. */
	readonly kind: "operator" | "sink";
	/** ID of the node or sink in the execution plan. */
	readonly id: number;
	/** Name of the node or sink. */
	readonly name: string;
	/** Zero-based index of the subtask. */
	readonly subtaskIndex: number;
	/** ID of the worker that runs the subtask. */
	readonly workerId: string;
	/** Zero-based index of the slot within that worker. */
	readonly slotIndex: number;
}

/** Where every subtask of a job runs, from {@link scheduleExecutionPlan}. */
export interface StreamTaskSchedule {
	/** Every subtask with its worker and slot, nodes first, then sinks. */
	readonly tasks: readonly ScheduledStreamTask[];
	/** Number of subtasks placed on each slot, by worker in group order. */
	readonly workerLoads: readonly {
		readonly workerId: string;
		readonly slots: readonly {
			readonly slotIndex: number;
			readonly taskCount: number;
		}[];
	}[];
}

interface WorkerSlot {
	readonly workerId: string;
	readonly slotIndex: number;
	taskCount: number;
}

/**
 * Assign stream subtasks to worker slots in a stable, inspectable order.
 * The subtasks of one operator or sink each take a different slot.
 *
 * @throws RangeError if `workers` is empty, a slot count or parallelism is
 * not a positive safe integer, or an operator or sink has more subtasks
 * than the workers have slots.
 * @throws TypeError if a worker ID is empty.
 * @throws Error if two workers share an ID.
 */
export function scheduleExecutionPlan(
	plan: StreamExecutionPlan,
	workers: readonly WorkerSlotPoolEntry[],
): StreamTaskSchedule {
	const slots = createWorkerSlots(workers);
	const workerZeroSlots = slots.filter(
		(slot) => slot.workerId === workers[0]?.id,
	);
	const nodesById = new Map(plan.nodes.map((node) => [node.id, node]));
	const tasks: ScheduledStreamTask[] = [];
	const nodeAssignments = new Map<number, readonly WorkerSlot[]>();
	let tieBreakStart = 0;

	for (const node of plan.nodes) {
		validateParallelism(node.parallelism, `Operator ${node.name}`);
		if (node.parallelism > slots.length) {
			throw new RangeError(
				`Operator ${node.name} has parallelism ${node.parallelism}, but the ` +
					`worker topology has ${slots.length} slots`,
			);
		}
		const assignments: WorkerSlot[] = [];
		const usedSlots = new Set<WorkerSlot>();
		for (
			let subtaskIndex = 0;
			subtaskIndex < node.parallelism;
			subtaskIndex += 1
		) {
			const forwardParent = forwardParentForSubtask(
				nodesById,
				node.id,
				subtaskIndex,
			);
			const preferred =
				forwardParent === undefined
					? undefined
					: nodeAssignments.get(forwardParent.id)?.[subtaskIndex];
			const coordinatorSubtask =
				node.coordinatorPlacement === "worker-zero" && subtaskIndex === 0;
			const availableSlots = coordinatorSubtask ? workerZeroSlots : slots;
			const preferredSlot =
				preferred &&
				!usedSlots.has(preferred) &&
				(!coordinatorSubtask || preferred.workerId === workers[0]?.id)
					? preferred
					: undefined;
			const slot = (preferredSlot ??
				leastLoadedSlot(availableSlots, usedSlots, tieBreakStart))!;
			usedSlots.add(slot);
			assignments[subtaskIndex] = slot;
			slot.taskCount += 1;
			tieBreakStart = (slots.indexOf(slot) + 1) % slots.length;
			tasks.push({
				kind: "operator",
				id: node.id,
				name: node.name,
				subtaskIndex,
				workerId: slot.workerId,
				slotIndex: slot.slotIndex,
			});
		}
		nodeAssignments.set(node.id, assignments);
	}

	for (const sink of plan.sinks) {
		validateParallelism(sink.parallelism, `Sink ${sink.name}`);
		if (sink.parallelism > slots.length) {
			throw new RangeError(
				`Sink ${sink.name} has parallelism ${sink.parallelism}, but the ` +
					`worker topology has ${slots.length} slots`,
			);
		}
		const usedSlots = new Set<WorkerSlot>();
		const inputNode = nodesById.get(sink.input);
		for (
			let subtaskIndex = 0;
			subtaskIndex < sink.parallelism;
			subtaskIndex += 1
		) {
			const forwardInput =
				inputNode?.parallelism === sink.parallelism &&
				(sink.inputPartitioning === "forward" ||
					sink.inputPartitioning === undefined);
			const preferred = forwardInput
				? nodeAssignments.get(sink.input)?.[subtaskIndex]
				: undefined;
			const slot = (
				preferred && !usedSlots.has(preferred)
					? preferred
					: leastLoadedSlot(slots, usedSlots, tieBreakStart)
			)!;
			usedSlots.add(slot);
			slot.taskCount += 1;
			tieBreakStart = (slots.indexOf(slot) + 1) % slots.length;
			tasks.push({
				kind: "sink",
				id: sink.id,
				name: sink.name,
				subtaskIndex,
				workerId: slot.workerId,
				slotIndex: slot.slotIndex,
			});
		}
	}

	return {
		tasks,
		workerLoads: workers.map((worker) => ({
			workerId: worker.id,
			slots: slots
				.filter((slot) => slot.workerId === worker.id)
				.map(({ slotIndex, taskCount }) => ({ slotIndex, taskCount })),
		})),
	};
}

function createWorkerSlots(
	workers: readonly WorkerSlotPoolEntry[],
): WorkerSlot[] {
	if (workers.length === 0) {
		throw new RangeError("At least one worker is required");
	}
	const ids = new Set<string>();
	const slots: WorkerSlot[] = [];
	for (const worker of workers) {
		if (typeof worker.id !== "string" || worker.id.trim().length === 0) {
			throw new TypeError("Worker IDs must be non-empty strings");
		}
		if (ids.has(worker.id)) {
			throw new Error(`Worker ID ${worker.id} is duplicated`);
		}
		ids.add(worker.id);
		validateParallelism(worker.slots, `Worker ${worker.id} slot count`);
		for (let slotIndex = 0; slotIndex < worker.slots; slotIndex += 1) {
			slots.push({ workerId: worker.id, slotIndex, taskCount: 0 });
		}
	}
	return slots;
}

function forwardParentForSubtask(
	nodesById: ReadonlyMap<number, StreamExecutionPlan["nodes"][number]>,
	nodeId: number,
	subtaskIndex: number,
): StreamExecutionPlan["nodes"][number] | undefined {
	const node = nodesById.get(nodeId);
	const primaryInputPartitioning =
		node?.inputPartitionings?.[0] ?? node?.inputPartitioning;
	if (
		!node ||
		node.inputs.length === 0 ||
		primaryInputPartitioning !== "forward"
	) {
		return undefined;
	}
	const parentId = node.inputs[0]!;
	const parent = nodesById.get(parentId);
	if (
		!parent ||
		parent.parallelism !== node.parallelism ||
		subtaskIndex >= parent.parallelism
	) {
		return undefined;
	}
	return parent;
}

function leastLoadedSlot(
	slots: readonly WorkerSlot[],
	excluded: ReadonlySet<WorkerSlot>,
	startIndex: number,
): WorkerSlot | undefined {
	let selected: WorkerSlot | undefined;
	for (let offset = 0; offset < slots.length; offset += 1) {
		const slot = slots[(startIndex + offset) % slots.length];
		if (!slot || excluded.has(slot)) continue;
		if (!selected || slot.taskCount < selected.taskCount) selected = slot;
	}
	return selected;
}

function validateParallelism(value: number, label: string): void {
	if (!Number.isSafeInteger(value) || value < 1) {
		throw new RangeError(`${label} must be a positive safe integer`);
	}
}
