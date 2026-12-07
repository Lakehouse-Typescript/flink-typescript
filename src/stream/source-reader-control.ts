import type { SourceReaderControlRuntime } from "./types.js";
import type { WorkerRuntimeContext } from "./worker-exchange.js";

type SourceReaderControlHandler = (
	splitsToPause: readonly string[],
	splitsToResume: readonly string[],
) => void | Promise<void>;

export class SourceReaderControlRouter implements SourceReaderControlRuntime {
	private readonly handlers = new Map<string, SourceReaderControlHandler>();

	constructor(private readonly workerRuntime?: WorkerRuntimeContext) {}

	registerReader(
		sourceId: number,
		subtaskIndex: number,
		handler: SourceReaderControlHandler,
	): () => void {
		validateSourceAddress(sourceId, subtaskIndex);
		const key = sourceReaderKey(sourceId, subtaskIndex);
		if (this.handlers.has(key)) {
			throw new Error(`Source reader control ${key} is already registered`);
		}
		this.handlers.set(key, handler);
		return () => {
			if (this.handlers.get(key) === handler) this.handlers.delete(key);
		};
	}

	async pauseOrResumeSplits(
		sourceId: number,
		subtaskIndex: number,
		splitsToPause: readonly string[],
		splitsToResume: readonly string[],
		signal?: AbortSignal,
	): Promise<void> {
		validateSourceAddress(sourceId, subtaskIndex);
		validateSplitIds(splitsToPause);
		validateSplitIds(splitsToResume);
		signal?.throwIfAborted();
		if (splitsToPause.length === 0 && splitsToResume.length === 0) return;

		const runtime = this.workerRuntime;
		if (!runtime || runtime.workerCount < 2) {
			await this.invokeLocal(
				sourceId,
				subtaskIndex,
				splitsToPause,
				splitsToResume,
			);
			return;
		}

		const targetWorker = workerIndexForSubtask(runtime, sourceId, subtaskIndex);
		const action = { splitsToPause, splitsToResume };
		if (runtime.workerIndex === 0) {
			if (targetWorker === 0) {
				await this.invokeLocal(
					sourceId,
					subtaskIndex,
					splitsToPause,
					splitsToResume,
				);
			} else {
				await runtime.exchange.assignSourceSplit(
					sourceId,
					targetWorker,
					subtaskIndex,
					{ kind: "pause-resume", ...action },
					signal,
				);
			}
			return;
		}

		if (targetWorker === runtime.workerIndex) {
			await this.invokeLocal(
				sourceId,
				subtaskIndex,
				splitsToPause,
				splitsToResume,
			);
		} else {
			await runtime.exchange.requestSourceReaderControl(
				sourceId,
				subtaskIndex,
				action,
				signal,
			);
		}
	}

	private async invokeLocal(
		sourceId: number,
		subtaskIndex: number,
		splitsToPause: readonly string[],
		splitsToResume: readonly string[],
	): Promise<void> {
		const handler = this.handlers.get(sourceReaderKey(sourceId, subtaskIndex));
		if (!handler) {
			throw new Error(
				`Source reader ${subtaskIndex} for source ${sourceId} is unavailable`,
			);
		}
		await handler(splitsToPause, splitsToResume);
	}
}

function workerIndexForSubtask(
	runtime: WorkerRuntimeContext,
	sourceId: number,
	subtaskIndex: number,
): number {
	const schedule = runtime.schedule;
	const task = schedule?.tasks.find(
		(candidate) =>
			candidate.kind === "operator" &&
			candidate.id === sourceId &&
			candidate.subtaskIndex === subtaskIndex,
	);
	if (!task) {
		throw new Error(
			`Source reader ${subtaskIndex} is absent from the worker schedule`,
		);
	}
	const workerIndex = schedule!.workerLoads.findIndex(
		({ workerId }) => workerId === task.workerId,
	);
	if (workerIndex < 0) {
		throw new Error(`Source reader ${subtaskIndex} has an unknown worker`);
	}
	return workerIndex;
}

function sourceReaderKey(sourceId: number, subtaskIndex: number): string {
	return `${sourceId}:${subtaskIndex}`;
}

function validateSourceAddress(sourceId: number, subtaskIndex: number): void {
	if (!Number.isSafeInteger(sourceId) || sourceId < 1) {
		throw new RangeError("Source ID must be a positive safe integer");
	}
	if (!Number.isSafeInteger(subtaskIndex) || subtaskIndex < 0) {
		throw new RangeError("Source subtask index must be non-negative");
	}
}

function validateSplitIds(splitIds: readonly string[]): void {
	if (!Array.isArray(splitIds)) {
		throw new TypeError("Source split controls require arrays of split IDs");
	}
	const unique = new Set<string>();
	for (const splitId of splitIds) {
		if (typeof splitId !== "string" || splitId.length === 0) {
			throw new TypeError("Source split IDs must be non-empty strings");
		}
		if (unique.has(splitId)) {
			throw new Error(
				`Source split control contains duplicate split ${splitId}`,
			);
		}
		unique.add(splitId);
	}
}
