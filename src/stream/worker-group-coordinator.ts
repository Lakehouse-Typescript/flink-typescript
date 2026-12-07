import { deserialize } from "node:v8";
import type { StreamExecutionPlan } from "./graph.js";
import type { StreamExecutionResult } from "./execution-environment.js";
import type { WorkerSlotPoolEntry } from "./worker-scheduler.js";
import { scheduleExecutionPlan } from "./worker-scheduler.js";
import {
	isWorkerExchangeMessage,
	WorkerExchangeCoordinator,
} from "./worker-exchange.js";
import { isWorkerCheckpointMessage } from "./worker-checkpoint.js";
import type { WorkerCheckpointMessage } from "./worker-checkpoint.js";
import type {
	WorkerError,
	WorkerGroupControlMessage,
	WorkerGroupOutboundMessage,
	WorkerMessage,
} from "./worker-protocol.js";

interface WorkerGroupEndpoint {
	send(message: WorkerGroupOutboundMessage): Promise<void>;
	close(error?: unknown): void;
}

interface WorkerGroupState {
	endpoint: WorkerGroupEndpoint | undefined;
	readonly queuedControls: WorkerGroupControlMessage[];
	ready: boolean;
	plan: StreamExecutionPlan | undefined;
	checkpointIntervalMs: number | undefined;
	result: StreamExecutionResult | undefined;
}

interface PendingSavepoint {
	readonly resolve: (path: string) => void;
	readonly reject: (error: Error) => void;
}

export interface WorkerGroupExecutionResult {
	readonly workers: readonly {
		readonly workerIndex: number;
		readonly workerId: string;
		readonly result: StreamExecutionResult;
	}[];
}

/** Coordinates a worker group over endpoints supplied by its caller. */
export class WorkerGroupCoordinator {
	readonly completion: Promise<WorkerGroupExecutionResult>;
	private readonly states: WorkerGroupState[];
	private readonly exchangeCoordinator: WorkerExchangeCoordinator;
	private savepointSequence = 0;
	private readonly pendingSavepoints = new Map<string, PendingSavepoint>();
	private readonly pendingCheckpointAcknowledgements = new Map<
		string,
		number
	>();
	private readonly pendingCheckpointCommits = new Map<string, number>();
	private readonly pendingWatermarkAlignmentWaits = new Map<string, number>();
	private readonly pendingWorkerGroupFinishes = new Map<number, string>();
	private readonly resolveCompletion: (
		result: WorkerGroupExecutionResult,
	) => void;
	private readonly rejectCompletion: (error: Error) => void;
	private readonly abortListener: (() => void) | undefined;
	private settled = false;

	constructor(
		private readonly workers: readonly WorkerSlotPoolEntry[],
		signal?: AbortSignal,
	) {
		if (workers.length === 0) {
			throw new RangeError("A worker group must contain at least one process");
		}
		this.states = workers.map(() => ({
			endpoint: undefined,
			queuedControls: [],
			ready: false,
			plan: undefined,
			checkpointIntervalMs: undefined,
			result: undefined,
		}));
		this.exchangeCoordinator = new WorkerExchangeCoordinator(
			workers.length,
			(workerIndex, message) => {
				const state = this.states[workerIndex];
				if (!state?.endpoint) {
					return Promise.reject(
						new RangeError("Exchange worker is outside the group"),
					);
				}
				return state.endpoint.send(message);
			},
		);
		let resolveCompletion!: (result: WorkerGroupExecutionResult) => void;
		let rejectCompletion!: (error: Error) => void;
		this.completion = new Promise<WorkerGroupExecutionResult>(
			(resolve, reject) => {
				resolveCompletion = resolve;
				rejectCompletion = reject;
			},
		);
		this.resolveCompletion = resolveCompletion;
		this.rejectCompletion = rejectCompletion;

		if (signal) {
			const abort = () => this.cancel(signal.reason);
			this.abortListener = () => signal.removeEventListener("abort", abort);
			if (signal.aborted) abort();
			else signal.addEventListener("abort", abort, { once: true });
		} else {
			this.abortListener = undefined;
		}
	}

	attachWorker(workerIndex: number, endpoint: WorkerGroupEndpoint): void {
		const state = this.states[workerIndex];
		if (!state) throw new RangeError("Worker index is outside the group");
		if (state.endpoint)
			throw new Error(`Worker ${workerIndex} is already connected`);
		state.endpoint = endpoint;
	}

	receive(workerIndex: number, message: WorkerMessage): void {
		const state = this.states[workerIndex];
		if (!state || !isWorkerMessage(message)) {
			this.finish(new Error("Worker sent an invalid message"));
			return;
		}
		if (isWorkerExchangeMessage(message)) {
			void this.exchangeCoordinator
				.handleMessage(workerIndex, message)
				.catch((error) => this.finish(asError(error)));
			return;
		}
		if (isWorkerCheckpointMessage(message)) {
			void this.routeCheckpointMessage(workerIndex, message).catch((error) =>
				this.finish(asError(error)),
			);
			return;
		}
		if (message.type === "ready") {
			state.ready = true;
			for (const queued of state.queuedControls.splice(0)) {
				this.sendControl(workerIndex, queued);
			}
			return;
		}
		if (message.type === "plan") {
			if (state.plan) {
				this.finish(
					new Error(`Worker ${workerIndex} sent its execution plan twice`),
				);
				return;
			}
			state.plan = message.plan;
			state.checkpointIntervalMs = message.checkpointIntervalMs;
			if (this.states.every((worker) => worker.plan !== undefined)) {
				try {
					const firstPlan = this.states[0]!.plan!;
					const serializedPlan = JSON.stringify(firstPlan);
					if (
						this.states.some(
							(worker) => JSON.stringify(worker.plan) !== serializedPlan,
						)
					) {
						throw new Error("Worker processes built different execution plans");
					}
					const checkpointIntervalMs = this.states[0]!.checkpointIntervalMs;
					if (
						this.states.some(
							(worker) => worker.checkpointIntervalMs !== checkpointIntervalMs,
						)
					) {
						throw new Error(
							"Worker processes configured different checkpoint intervals",
						);
					}
					const schedule = scheduleExecutionPlan(firstPlan, this.workers);
					for (const [targetWorker] of this.states.entries()) {
						this.sendControl(targetWorker, { type: "schedule", schedule });
					}
				} catch (error) {
					this.finish(asError(error));
				}
			}
			return;
		}
		if (message.type === "savepoint-completed") {
			this.pendingSavepoints.get(message.requestId)?.resolve(message.path);
			this.pendingSavepoints.delete(message.requestId);
			return;
		}
		if (message.type === "savepoint-failed") {
			this.rejectSavepoint(message.requestId, toError(message.error));
			return;
		}
		if (message.type === "completed") {
			try {
				state.result = deserialize(
					Buffer.from(message.payload),
				) as StreamExecutionResult;
			} catch (error) {
				this.finish(asError(error));
				return;
			}
			if (this.states.every((worker) => worker.result !== undefined)) {
				this.finish(undefined, {
					workers: this.states.map((worker, index) => ({
						workerIndex: index,
						workerId: this.workers[index]!.id,
						result: worker.result!,
					})),
				});
			}
			return;
		}
		if (message.type === "failed") this.finish(toError(message.error));
	}

	failWorker(workerIndex: number, error: unknown): void {
		if (this.settled) return;
		this.exchangeCoordinator.failWorker(workerIndex, error);
		this.finish(asError(error));
	}

	hasCompleted(workerIndex: number): boolean {
		return this.states[workerIndex]?.result !== undefined;
	}

	cancel(reason: unknown = new Error("Stream execution cancelled")): void {
		if (this.settled) return;
		this.exchangeCoordinator.close(asError(reason));
		for (const workerIndex of this.states.keys()) {
			this.sendControl(workerIndex, {
				type: "cancel",
				reason: describeReason(reason),
			});
		}
	}

	triggerSavepoint(path: string): Promise<string> {
		if (!path.trim()) {
			return Promise.reject(new TypeError("Savepoint path must not be empty"));
		}
		if (this.settled || this.states[0]?.result !== undefined) {
			return Promise.reject(
				new Error("The worker group has already completed"),
			);
		}
		const requestId = `group-${++this.savepointSequence}`;
		return new Promise<string>((resolve, reject) => {
			this.pendingSavepoints.set(requestId, { resolve, reject });
			this.sendControl(0, { type: "savepoint", requestId, path });
		});
	}

	close(error: unknown = new Error("Worker group coordinator closed")): void {
		this.finish(asError(error));
	}

	private sendControl(
		workerIndex: number,
		message: WorkerGroupControlMessage,
	): void {
		const state = this.states[workerIndex]!;
		if (state.result !== undefined) return;
		if (!state.ready) {
			state.queuedControls.push(message);
			return;
		}
		const endpoint = state.endpoint!;
		void endpoint.send(message).catch((error) => {
			if (message.type === "savepoint") {
				this.rejectSavepoint(message.requestId, asError(error));
				return;
			}
			if (isWorkerCheckpointMessage(message)) {
				this.handleCheckpointSendFailure(workerIndex, message, asError(error));
				return;
			}
			this.failWorker(workerIndex, error);
		});
	}

	private rejectSavepoint(requestId: string, error: Error): void {
		this.pendingSavepoints.get(requestId)?.reject(error);
		this.pendingSavepoints.delete(requestId);
	}

	private async routeCheckpointMessage(
		workerIndex: number,
		message: WorkerCheckpointMessage,
	): Promise<void> {
		if (message.type === "checkpoint-snapshot") {
			this.requireCheckpointLeader(workerIndex, message.type);
			for (const peerIndex of this.states.keys()) {
				if (peerIndex !== workerIndex) this.sendControl(peerIndex, message);
			}
			return;
		}
		if (
			message.type === "checkpoint-trigger" ||
			message.type === "checkpoint-complete" ||
			message.type === "checkpoint-aborted" ||
			message.type === "checkpoint-recovered"
		) {
			this.requireCheckpointLeader(workerIndex, message.type);
			for (const peerIndex of this.states.keys()) {
				if (peerIndex !== workerIndex) this.sendControl(peerIndex, message);
			}
			return;
		}
		if (message.type === "worker-group-finish-request") {
			if (this.pendingWorkerGroupFinishes.has(workerIndex)) {
				throw new Error(
					`Worker ${workerIndex} reported group completion twice`,
				);
			}
			this.pendingWorkerGroupFinishes.set(workerIndex, message.requestId);
			if (this.pendingWorkerGroupFinishes.size === this.states.length) {
				for (const [targetWorker, requestId] of this
					.pendingWorkerGroupFinishes) {
					this.sendControl(targetWorker, {
						type: "worker-group-finish-result",
						requestId,
					});
				}
				this.pendingWorkerGroupFinishes.clear();
			}
			return;
		}
		if (message.type === "worker-group-finish-result") {
			throw new Error("Worker sent a group completion result");
		}
		if (message.type === "checkpoint-ack-request") {
			if (
				workerIndex === 0 ||
				this.pendingCheckpointAcknowledgements.has(message.requestId)
			) {
				throw new Error(
					"Worker sent an invalid or duplicate checkpoint acknowledgement",
				);
			}
			this.pendingCheckpointAcknowledgements.set(
				message.requestId,
				workerIndex,
			);
			this.sendControl(0, message);
			return;
		}
		if (message.type === "checkpoint-ack-result") {
			this.requireCheckpointLeader(workerIndex, message.type);
			const requester = this.pendingCheckpointAcknowledgements.get(
				message.requestId,
			);
			if (requester === undefined) return;
			this.pendingCheckpointAcknowledgements.delete(message.requestId);
			this.sendControl(requester, message);
			return;
		}
		if (message.type === "checkpoint-sink-finished") {
			if (workerIndex === 0) {
				throw new Error("Worker 0 must finish its checkpoint sinks locally");
			}
			this.sendControl(0, message);
			return;
		}
		if (message.type === "checkpoint-commit-request") {
			this.requireCheckpointLeader(workerIndex, message.type);
			if (
				message.ownerWorkerIndex <= 0 ||
				message.ownerWorkerIndex >= this.states.length ||
				this.pendingCheckpointCommits.has(message.requestId)
			) {
				throw new Error(
					"Worker sent an invalid or duplicate sink commit request",
				);
			}
			this.pendingCheckpointCommits.set(
				message.requestId,
				message.ownerWorkerIndex,
			);
			this.sendControl(message.ownerWorkerIndex, message);
			return;
		}
		if (message.type === "checkpoint-commit-result") {
			const requester = this.pendingCheckpointCommits.get(message.requestId);
			if (requester === undefined || requester !== workerIndex) return;
			this.pendingCheckpointCommits.delete(message.requestId);
			this.sendControl(0, message);
			return;
		}
		if (message.type === "watermark-alignment-report") {
			if (
				workerIndex === 0 ||
				!isWatermarkAlignmentOperation(message.operation)
			) {
				throw new Error("Worker sent an invalid watermark alignment report");
			}
			this.sendControl(0, message);
			return;
		}
		if (message.type === "watermark-alignment-wait-request") {
			if (
				workerIndex === 0 ||
				this.pendingWatermarkAlignmentWaits.has(message.requestId) ||
				!isWatermarkAlignmentParticipantId(message.participantId)
			) {
				throw new Error(
					"Worker sent an invalid watermark alignment wait request",
				);
			}
			this.pendingWatermarkAlignmentWaits.set(message.requestId, workerIndex);
			this.sendControl(0, message);
			return;
		}
		if (message.type === "watermark-alignment-wait-cancel") {
			if (
				this.pendingWatermarkAlignmentWaits.get(message.requestId) !==
				workerIndex
			) {
				return;
			}
			this.pendingWatermarkAlignmentWaits.delete(message.requestId);
			this.sendControl(0, message);
			return;
		}
		if (message.type === "watermark-alignment-wait-result") {
			this.requireCheckpointLeader(workerIndex, message.type);
			const requester = this.pendingWatermarkAlignmentWaits.get(
				message.requestId,
			);
			if (requester === undefined) return;
			this.pendingWatermarkAlignmentWaits.delete(message.requestId);
			this.sendControl(requester, message);
			return;
		}
	}

	private requireCheckpointLeader(
		workerIndex: number,
		messageType: string,
	): void {
		if (workerIndex !== 0) {
			throw new Error(`Worker ${workerIndex} cannot send ${messageType}`);
		}
	}

	private handleCheckpointSendFailure(
		targetWorker: number,
		message: WorkerCheckpointMessage,
		error: Error,
	): void {
		const workerError: WorkerError = {
			name: error.name,
			message: error.message,
			...(error.stack && { stack: error.stack }),
		};
		if (message.type === "checkpoint-ack-request") {
			const requester = this.pendingCheckpointAcknowledgements.get(
				message.requestId,
			);
			this.pendingCheckpointAcknowledgements.delete(message.requestId);
			if (requester !== undefined) {
				this.sendControl(requester, {
					type: "checkpoint-ack-result",
					requestId: message.requestId,
					error: workerError,
				});
			}
			return;
		}
		if (message.type === "checkpoint-commit-request") {
			this.pendingCheckpointCommits.delete(message.requestId);
			this.sendControl(0, {
				type: "checkpoint-commit-result",
				requestId: message.requestId,
				error: workerError,
			});
			return;
		}
		if (message.type === "watermark-alignment-wait-request") {
			const requester = this.pendingWatermarkAlignmentWaits.get(
				message.requestId,
			);
			this.pendingWatermarkAlignmentWaits.delete(message.requestId);
			if (requester !== undefined) {
				this.sendControl(requester, {
					type: "watermark-alignment-wait-result",
					requestId: message.requestId,
					error: workerError,
				});
			}
			return;
		}
		if (message.type === "watermark-alignment-wait-result") {
			this.failWorker(
				targetWorker,
				new Error(
					`Could not return watermark alignment wait result to worker ${targetWorker}`,
				),
			);
			return;
		}
		if (message.type === "watermark-alignment-wait-cancel") {
			this.failWorker(targetWorker, error);
			return;
		}
		if (message.type === "worker-group-finish-result") {
			this.failWorker(
				targetWorker,
				new Error(
					`Could not return worker group completion to worker ${targetWorker}`,
				),
			);
			return;
		}
		if (
			message.type === "checkpoint-snapshot" ||
			message.type === "checkpoint-trigger" ||
			message.type === "checkpoint-complete" ||
			message.type === "checkpoint-aborted" ||
			message.type === "checkpoint-recovered" ||
			message.type === "checkpoint-sink-finished" ||
			message.type === "watermark-alignment-report"
		) {
			this.failWorker(targetWorker, error);
			return;
		}
		if (message.type === "checkpoint-ack-result") {
			this.failWorker(
				targetWorker,
				new Error(
					`Could not return checkpoint acknowledgement to worker ${targetWorker}`,
				),
			);
			return;
		}
		if (message.type === "checkpoint-commit-result") {
			this.failWorker(
				targetWorker,
				new Error("Could not return sink commit result to worker 0"),
			);
		}
	}

	private finish(error?: Error, result?: WorkerGroupExecutionResult): void {
		if (this.settled) return;
		this.settled = true;
		this.abortListener?.();
		this.exchangeCoordinator.close(
			error ?? new Error("Worker group completed"),
		);
		for (const pending of this.pendingSavepoints.values()) {
			pending.reject(error ?? new Error("The worker group completed"));
		}
		this.pendingSavepoints.clear();
		this.pendingCheckpointAcknowledgements.clear();
		this.pendingCheckpointCommits.clear();
		this.pendingWatermarkAlignmentWaits.clear();
		this.pendingWorkerGroupFinishes.clear();
		if (error) {
			for (const state of this.states) {
				const endpoint = state.endpoint;
				if (!endpoint) continue;
				void endpoint
					.send({ type: "cancel", reason: error.message })
					.catch(() => {});
				endpoint.close(error);
			}
			this.rejectCompletion(error);
			return;
		}
		for (const state of this.states) state.endpoint?.close();
		this.resolveCompletion(result!);
	}
}

function isWorkerMessage(value: unknown): value is WorkerMessage {
	if (isWorkerExchangeMessage(value)) {
		return (
			value.type === "exchange-publish" ||
			value.type === "exchange-consumed" ||
			value.type === "source-split-request" ||
			value.type === "source-split-request-result" ||
			value.type === "source-split-delivery" ||
			value.type === "source-split-delivery-result" ||
			value.type === "source-reader-finished"
		);
	}
	if (isWorkerCheckpointMessage(value)) return true;
	if (!value || typeof value !== "object" || !("type" in value)) return false;
	switch (value.type) {
		case "ready":
		case "plan":
		case "completed":
		case "failed":
		case "savepoint-completed":
		case "savepoint-failed":
			return true;
		default:
			return false;
	}
}

function isWatermarkAlignmentOperation(
	value: unknown,
): value is import("./worker-checkpoint.js").WorkerWatermarkAlignmentOperation {
	if (!value || typeof value !== "object" || !("kind" in value)) return false;
	if (
		!("participantId" in value) ||
		!isWatermarkAlignmentParticipantId(value.participantId)
	)
		return false;
	if (value.kind === "watermark") {
		return (
			"watermark" in value &&
			(Number.isSafeInteger(value.watermark) ||
				value.watermark === Number.POSITIVE_INFINITY)
		);
	}
	if (value.kind === "status") {
		return (
			"status" in value &&
			(value.status === "active" || value.status === "idle")
		);
	}
	return value.kind === "finish";
}

function isWatermarkAlignmentParticipantId(value: unknown): value is string {
	if (typeof value !== "string") return false;
	const separator = value.indexOf(":");
	if (separator <= 0 || separator === value.length - 1) return false;
	const nodeId = Number(value.slice(0, separator));
	const subtaskIndex = Number(value.slice(separator + 1));
	return (
		Number.isSafeInteger(nodeId) &&
		nodeId >= 1 &&
		Number.isSafeInteger(subtaskIndex) &&
		subtaskIndex >= 0
	);
}

function describeReason(reason: unknown): string {
	if (reason instanceof Error) return reason.message;
	if (typeof reason === "string") return reason;
	return "Stream execution cancelled";
}

function toError(value: WorkerError): Error {
	const error = new Error(value.message);
	error.name = value.name;
	if (value.stack) error.stack = value.stack;
	return error;
}

function asError(error: unknown): Error {
	return error instanceof Error ? error : new Error(String(error));
}
