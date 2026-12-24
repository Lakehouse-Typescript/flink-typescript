import { randomUUID } from "node:crypto";
import { deserialize } from "node:v8";
import type { StreamExecutionPlan } from "./graph.js";
import type { StreamExecutionResult } from "./execution-environment.js";
import type { FixedDelayRestartStrategyOptions } from "./execution-environment.js";
import type { StreamCheckpointSnapshot } from "./checkpoint-storage.js";
import type { TransferredCheckpointState } from "./checkpoint-stream-spool.js";
import { WorkerRecoveryStore } from "./worker-recovery-store.js";
import type { WorkerSlotPoolEntry } from "./worker-scheduler.js";
import { scheduleExecutionPlan } from "./worker-scheduler.js";
import {
	isWorkerExchangeMessage,
	WorkerExchangeCoordinator,
} from "./worker-exchange.js";
import { isWorkerCheckpointMessage } from "./worker-checkpoint.js";
import type { WorkerCheckpointMessage } from "./worker-checkpoint.js";
import type {
	WorkerGroupControlMessage,
	WorkerGroupOutboundMessage,
	WorkerMessage,
} from "./worker-protocol.js";
import {
	describeWorkerError,
	resolveTimeoutMs,
	restoreWorkerError,
	startTimeout,
} from "./worker-protocol.js";

/** Default time a cancelled group may take to stop before it is failed. */
export const DEFAULT_WORKER_CANCEL_TIMEOUT_MS = 10_000;
/** How long a final cancel message may take to reach a worker before close. */
const cancelFlushTimeoutMs = 2_000;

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
	restartStrategy: FixedDelayRestartStrategyOptions | undefined;
	result: StreamExecutionResult | undefined;
}

interface PendingSavepoint {
	readonly resolve: (path: string) => void;
	readonly reject: (error: Error) => void;
}

type CheckpointMessage<TType extends WorkerCheckpointMessage["type"]> = Extract<
	WorkerCheckpointMessage,
	{ type: TType }
>;

/** Requests the coordinator relays to another worker and routes the reply back. */
type RelayedRequestType =
	| "checkpoint-stream-part-request"
	| "checkpoint-ack-request"
	| "checkpoint-commit-request"
	| "watermark-alignment-wait-request"
	| "watermark-alignment-state-request";

/** The results of a worker group that completed. */
export interface WorkerGroupExecutionResult {
	/** Each worker's index, ID, and execution result, in group order. */
	readonly workers: readonly {
		readonly workerIndex: number;
		readonly workerId: string;
		readonly result: StreamExecutionResult;
	}[];
}

export interface WorkerGroupCoordinatorOptions {
	/** @internal The strategy established by an earlier attempt. */
	readonly previousRestartStrategy?: FixedDelayRestartStrategyOptions;
	/** @internal Keep remote workers connected until the group finishes. */
	readonly confirmCompletion?: boolean;
	/** @internal State retained by the supervisor between group attempts. */
	readonly recoverySnapshot?: StreamCheckpointSnapshot;
	/** @internal Recovery storage shared across attempts. */
	readonly recoveryStore?: WorkerRecoveryStore;
	/** @internal Highest checkpoint ID used by an earlier attempt. */
	readonly lastCheckpointId?: bigint;
	/**
	 * After `cancel()`, fail the group if its workers have not stopped within
	 * this many milliseconds. Defaults to 10 seconds.
	 */
	readonly cancelTimeoutMs?: number;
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
	private readonly pendingCheckpointParts = new Map<string, number>();
	private readonly pendingRecoveryParts = new Map<
		string,
		{
			resolve(): void;
			reject(error: Error): void;
		}
	>();
	private readonly checkpointPartTargets = new Map<string, number>();
	private readonly pendingCheckpointCommits = new Map<string, number>();
	private readonly pendingWatermarkAlignmentWaits = new Map<string, number>();
	private readonly pendingWatermarkAlignmentStates = new Map<string, number>();
	private readonly pendingWorkerGroupFinishes = new Map<number, string>();
	private readonly resolveCompletion: (
		result: WorkerGroupExecutionResult,
	) => void;
	private readonly rejectCompletion: (error: Error) => void;
	private readonly abortListener: (() => void) | undefined;
	private readonly cancelTimeoutMs: number;
	private cancelTimer: NodeJS.Timeout | undefined;
	private settled = false;
	private plansAccepted = false;
	private recoverySnapshot: StreamCheckpointSnapshot | undefined;
	readonly recoveryStore: WorkerRecoveryStore;
	private readonly ownsRecoveryStore: boolean;
	private checkpointId: bigint;
	private cancelled = false;
	private cancellationTimeout = false;
	private restartOnFailure: (() => boolean) | undefined;
	private readonly confirmCompletion: boolean;
	private readonly previousRestartStrategy:
		| FixedDelayRestartStrategyOptions
		| undefined;

	/** @internal Let a relay arrange another attempt before workers are stopped. */
	setRestartOnFailure(handler: () => boolean): void {
		this.restartOnFailure = handler;
	}

	/** @internal Whether cancellation exceeded its grace period. */
	get cancellationTimedOut(): boolean {
		return this.cancellationTimeout;
	}

	get configuredRestartStrategy():
		| FixedDelayRestartStrategyOptions
		| undefined {
		if (this.states.length < 2) return undefined;
		return (
			this.previousRestartStrategy ??
			(this.plansAccepted ? this.states[0]?.restartStrategy : undefined)
		);
	}

	get lastCheckpointId(): bigint {
		return this.checkpointId;
	}

	constructor(
		private readonly workers: readonly WorkerSlotPoolEntry[],
		signal?: AbortSignal,
		options: WorkerGroupCoordinatorOptions = {},
	) {
		if (workers.length === 0) {
			throw new RangeError("A worker group must contain at least one process");
		}
		this.cancelTimeoutMs = resolveTimeoutMs(
			options.cancelTimeoutMs,
			DEFAULT_WORKER_CANCEL_TIMEOUT_MS,
			"Worker group cancel timeout",
		);
		this.recoverySnapshot = options.recoverySnapshot;
		this.recoveryStore = options.recoveryStore ?? new WorkerRecoveryStore();
		this.ownsRecoveryStore = options.recoveryStore === undefined;
		this.confirmCompletion = options.confirmCompletion ?? false;
		this.previousRestartStrategy = options.previousRestartStrategy;
		this.checkpointId =
			options.lastCheckpointId ?? options.recoverySnapshot?.checkpointId ?? 0n;
		this.states = workers.map(() => ({
			endpoint: undefined,
			queuedControls: [],
			ready: false,
			plan: undefined,
			checkpointIntervalMs: undefined,
			restartStrategy: undefined,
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
		if (this.settled) return;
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
		switch (message.type) {
			case "heartbeat":
				return;
			case "ready":
				state.ready = true;
				for (const queued of state.queuedControls.splice(0)) {
					this.sendControl(workerIndex, queued);
				}
				return;
			case "plan":
				this.receivePlan(workerIndex, state, message);
				return;
			case "savepoint-completed":
			case "savepoint-failed":
				// Savepoints are requested from worker 0 only, so a reply from
				// another worker breaks the protocol.
				if (workerIndex !== 0) {
					this.finish(
						new Error(
							`Worker ${workerIndex} answered a savepoint request sent to worker 0`,
						),
					);
					return;
				}
				if (message.type === "savepoint-completed") {
					this.pendingSavepoints.get(message.requestId)?.resolve(message.path);
					this.pendingSavepoints.delete(message.requestId);
					return;
				}
				this.rejectSavepoint(
					message.requestId,
					restoreWorkerError(message.error),
				);
				return;
			case "completed":
				this.receiveResult(workerIndex, state, message.payload);
				return;
			case "failed":
				// A worker's result is final once it completes. A late failure, for
				// example from a message that arrived during its shutdown, must not
				// fail a group whose other workers may still succeed.
				if (state.result === undefined)
					this.finish(
						originalFailure(
							this.exchangeCoordinator.firstExchangeFailure(),
							restoreWorkerError(message.error),
						),
					);
		}
	}

	failWorker(workerIndex: number, error: unknown): void {
		if (this.settled) return;
		this.exchangeCoordinator.failWorker(workerIndex, error);
		this.finish(asError(error));
	}

	hasCompleted(workerIndex: number): boolean {
		return this.states[workerIndex]?.result !== undefined;
	}

	/**
	 * Ask every worker to stop. If the group has not settled within the
	 * cancel timeout, it fails and its worker connections are closed.
	 */
	cancel(reason: unknown = new Error("Stream execution cancelled")): void {
		if (this.settled) return;
		this.cancelled = true;
		this.exchangeCoordinator.close(asError(reason));
		for (const workerIndex of this.states.keys()) {
			this.sendControl(workerIndex, {
				type: "cancel",
				reason: describeReason(reason),
			});
		}
		this.cancelTimer ??= startTimeout(this.cancelTimeoutMs, () => {
			this.cancellationTimeout = true;
			this.finish(
				new Error(
					`${describeReason(reason)} (worker group did not stop within ` +
						`${this.cancelTimeoutMs} ms of cancellation)`,
				),
			);
		});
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

	private receivePlan(
		workerIndex: number,
		state: WorkerGroupState,
		message: Extract<WorkerMessage, { type: "plan" }>,
	): void {
		if (state.plan) {
			this.finish(
				new Error(`Worker ${workerIndex} sent its execution plan twice`),
			);
			return;
		}
		state.plan = message.plan;
		state.checkpointIntervalMs = message.checkpointIntervalMs;
		state.restartStrategy = message.restartStrategy;
		if (
			message.restartStrategy &&
			(!Number.isSafeInteger(message.restartStrategy.maxAttempts) ||
				message.restartStrategy.maxAttempts < 0 ||
				!Number.isSafeInteger(message.restartStrategy.delayMs) ||
				message.restartStrategy.delayMs < 0 ||
				message.restartStrategy.delayMs > 2_147_483_647)
		) {
			this.finish(new Error("Worker sent an invalid restart strategy"));
			return;
		}
		if (!this.states.every((worker) => worker.plan !== undefined)) return;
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
			const restartStrategy = this.states[0]!.restartStrategy;
			if (
				this.previousRestartStrategy &&
				JSON.stringify(restartStrategy) !==
					JSON.stringify(this.previousRestartStrategy)
			) {
				throw new Error(
					"Worker processes changed the restart strategy during recovery",
				);
			}
			if (
				this.states.some(
					(worker) =>
						JSON.stringify(worker.restartStrategy) !==
						JSON.stringify(restartStrategy),
				)
			) {
				throw new Error(
					"Worker processes configured different restart strategies",
				);
			}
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
			this.plansAccepted = true;
			const sendSchedules = (
				recovery?: StreamCheckpointSnapshot,
				streamedStates?: ReadonlyMap<string, TransferredCheckpointState>,
				fileDigest?: string,
			) => {
				if (this.settled) return;
				if (recovery && recovery.checkpointId > this.checkpointId)
					this.checkpointId = recovery.checkpointId;
				for (const [targetWorker] of this.states.entries()) {
					this.sendControl(targetWorker, {
						type: "schedule",
						schedule,
						...(targetWorker === 0 &&
							recovery && {
								recoverySnapshot: recovery,
							}),
						...(targetWorker === 0 &&
							streamedStates?.size && {
								recoveryStreamedStates: streamedStates,
							}),
						...(targetWorker === 0 &&
							fileDigest && { recoveryFileDigest: fileDigest }),
						...(this.checkpointId > 0n && {
							lastCheckpointId: this.checkpointId,
						}),
						...(this.confirmCompletion &&
							(restartStrategy?.maxAttempts ?? 0) > 0 && {
								confirmCompletion: true,
							}),
					});
				}
			};
			if (!this.recoveryStore.hasSnapshotOrPendingSave)
				sendSchedules(this.recoverySnapshot);
			else
				void this.recoveryStore
					.loadForWorker()
					.then(async (recovery) => {
						if (recovery?.streamedStates?.size)
							await this.stageRecoveryParts(recovery.streamedStates);
						sendSchedules(
							recovery?.snapshot ?? this.recoverySnapshot,
							recovery?.streamedStates,
							recovery?.fileDigest,
						);
					})
					.catch((error) => this.finish(asError(error)));
		} catch (error) {
			this.finish(asError(error));
		}
	}

	private receiveResult(
		workerIndex: number,
		state: WorkerGroupState,
		payload: Uint8Array,
	): void {
		try {
			state.result = deserialize(Buffer.from(payload)) as StreamExecutionResult;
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
			return;
		}
		this.rejectRequestsTo(workerIndex);
		this.releaseGroupFinishWhenReady();
	}

	/**
	 * A completed worker answers nothing more, and the messages sent to it are
	 * dropped. Answer the requests it still owed with an error, so the workers
	 * that wait for them fail instead of waiting forever.
	 */
	private rejectRequestsTo(workerIndex: number): void {
		const reject = (type: RelayedRequestType, requestId: string) =>
			this.rejectRequest(
				type,
				requestId,
				new Error(
					`Worker ${workerIndex} completed before it answered ${type} ${requestId}`,
				),
			);
		if (workerIndex === 0) {
			for (const requestId of [...this.pendingSavepoints.keys()]) {
				this.rejectSavepoint(
					requestId,
					new Error("Worker 0 completed before the savepoint finished"),
				);
			}
			for (const requestId of [
				...this.pendingCheckpointAcknowledgements.keys(),
			]) {
				reject("checkpoint-ack-request", requestId);
			}
			for (const requestId of [...this.pendingWatermarkAlignmentWaits.keys()]) {
				reject("watermark-alignment-wait-request", requestId);
			}
			for (const requestId of [
				...this.pendingWatermarkAlignmentStates.keys(),
			]) {
				reject("watermark-alignment-state-request", requestId);
			}
		}
		for (const [requestId, target] of [...this.checkpointPartTargets]) {
			if (target === workerIndex)
				reject("checkpoint-stream-part-request", requestId);
		}
		for (const [requestId, owner] of [...this.pendingCheckpointCommits]) {
			if (owner === workerIndex) reject("checkpoint-commit-request", requestId);
		}
	}

	/** Stage parts on the leader before sending its restart schedule. */
	private async stageRecoveryParts(
		states: ReadonlyMap<string, TransferredCheckpointState>,
	): Promise<void> {
		const endpoint = this.states[0]?.endpoint;
		if (!endpoint || this.settled)
			throw new Error("Recovery leader is unavailable");
		const sent = new Set<string>();
		for (const transfer of states.values()) {
			if (sent.has(transfer.transferId)) continue;
			sent.add(transfer.transferId);
			for (const digest of new Set(transfer.parts)) {
				const bytes = await this.recoveryStore.readPart(
					transfer.transferId,
					digest,
				);
				const requestId = randomUUID();
				await new Promise<void>((resolve, reject) => {
					const finish = (error?: Error) => {
						clearTimeout(timer);
						this.pendingRecoveryParts.delete(requestId);
						if (error) reject(error);
						else resolve();
					};
					const timer = startTimeout(300_000, () =>
						finish(new Error("Recovery part transfer timed out")),
					);
					this.pendingRecoveryParts.set(requestId, {
						resolve: () => finish(),
						reject: finish,
					});
					void endpoint
						.send({
							type: "checkpoint-stream-part-request",
							requestId,
							transferId: transfer.transferId,
							targetWorkerIndex: 0,
							digest,
							bytes,
						})
						.catch((error) => finish(asError(error)));
				});
			}
		}
	}

	private sendControl(
		workerIndex: number,
		message: WorkerGroupControlMessage,
	): void {
		const state = this.states[workerIndex]!;
		if (state.result !== undefined) {
			// Broadcasts and replies to a completed worker have no effect, but a
			// request it will never answer must not leave its sender waiting.
			const error = new Error(`Worker ${workerIndex} has already completed`);
			if (message.type === "savepoint") {
				this.rejectSavepoint(message.requestId, error);
			} else if (isRelayedRequest(message)) {
				this.rejectRequest(message.type, message.requestId, error);
			}
			return;
		}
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
		switch (message.type) {
			case "checkpoint-stream-part-request":
				if (message.targetWorkerIndex === -1) {
					this.requireCheckpointLeader(workerIndex, message.type);
					try {
						await this.recoveryStore.putPart(
							message.transferId,
							message.digest,
							message.bytes,
						);
						this.sendControl(workerIndex, {
							type: "checkpoint-stream-part-result",
							requestId: message.requestId,
						});
					} catch (error) {
						this.sendControl(workerIndex, {
							type: "checkpoint-stream-part-result",
							requestId: message.requestId,
							error: describeWorkerError(error),
						});
					}
					return;
				}
				if (
					!Number.isSafeInteger(message.targetWorkerIndex) ||
					message.targetWorkerIndex < 0 ||
					message.targetWorkerIndex >= this.states.length ||
					message.targetWorkerIndex === workerIndex ||
					this.pendingCheckpointParts.has(message.requestId)
				) {
					throw new Error("Worker sent an invalid checkpoint part request");
				}
				this.pendingCheckpointParts.set(message.requestId, workerIndex);
				this.checkpointPartTargets.set(
					message.requestId,
					message.targetWorkerIndex,
				);
				this.sendControl(message.targetWorkerIndex, message);
				return;
			case "checkpoint-stream-part-result":
				if (workerIndex === 0) {
					const pending = this.pendingRecoveryParts.get(message.requestId);
					if (pending) {
						if (message.error)
							pending.reject(restoreWorkerError(message.error));
						else pending.resolve();
						return;
					}
				}
				if (this.checkpointPartTargets.get(message.requestId) !== workerIndex)
					return;
				this.checkpointPartTargets.delete(message.requestId);
				this.relayReply(this.pendingCheckpointParts, message);
				return;
			case "checkpoint-stream-discard":
				if (message.targetWorkerIndex === -1) {
					this.requireCheckpointLeader(workerIndex, message.type);
					await this.recoveryStore.discardPart(message.transferId);
					return;
				}
				if (
					!Number.isSafeInteger(message.targetWorkerIndex) ||
					message.targetWorkerIndex < 0 ||
					message.targetWorkerIndex >= this.states.length ||
					message.targetWorkerIndex === workerIndex
				)
					throw new Error("Worker sent an invalid checkpoint discard");
				this.sendControl(message.targetWorkerIndex, message);
				return;
			case "checkpoint-store-request": {
				this.requireCheckpointLeader(workerIndex, message.type);
				const snapshot = message.snapshot;
				if (
					!snapshot ||
					typeof snapshot.checkpointId !== "bigint" ||
					snapshot.checkpointId <
						(this.recoveryStore.latestCheckpointId ??
							this.recoverySnapshot?.checkpointId ??
							0n)
				) {
					throw new Error("Worker sent an invalid recovery snapshot");
				}
				await this.recoveryStore.save(
					snapshot,
					message.streamedStates,
					message.fileDigest,
				);
				this.recoverySnapshot = undefined;
				if (snapshot.checkpointId > this.checkpointId)
					this.checkpointId = snapshot.checkpointId;
				this.sendControl(0, {
					type: "checkpoint-store-result",
					requestId: message.requestId,
				});
				return;
			}
			case "checkpoint-snapshot":
				this.routeCheckpointSnapshot(workerIndex, message);
				return;
			case "checkpoint-trigger":
			case "checkpoint-complete":
			case "checkpoint-aborted":
			case "checkpoint-recovered":
				this.requireCheckpointLeader(workerIndex, message.type);
				if (
					message.type === "checkpoint-trigger" &&
					message.checkpointId > this.checkpointId
				)
					this.checkpointId = message.checkpointId;
				for (const peerIndex of this.states.keys()) {
					if (peerIndex !== workerIndex) this.sendControl(peerIndex, message);
				}
				return;
			case "worker-group-finish-request":
				this.routeGroupFinish(workerIndex, message);
				return;
			case "worker-group-finish-result":
				throw new Error("Worker sent a group completion result");
			case "checkpoint-request":
				if (workerIndex === 0)
					throw new Error("Worker 0 must start its checkpoints locally");
				this.sendControl(0, message);
				return;
			case "checkpoint-ack-request":
			case "checkpoint-ack-result":
			case "checkpoint-sink-finished":
				this.routeAcknowledgement(workerIndex, message);
				return;
			case "checkpoint-commit-request":
			case "checkpoint-commit-result":
				this.routeCommit(workerIndex, message);
				return;
			case "checkpoint-store-result":
				throw new Error("Worker sent a checkpoint store result");
			default:
				this.routeWatermarkAlignment(workerIndex, message);
		}
	}

	private routeGroupFinish(
		workerIndex: number,
		message: CheckpointMessage<"worker-group-finish-request">,
	): void {
		if (this.pendingWorkerGroupFinishes.has(workerIndex)) {
			throw new Error(`Worker ${workerIndex} reported group completion twice`);
		}
		this.pendingWorkerGroupFinishes.set(workerIndex, message.requestId);
		this.releaseGroupFinishWhenReady();
	}

	/**
	 * Let the waiting workers finish once every worker has asked to finish or
	 * has already completed: a completed worker has no work left either.
	 */
	private releaseGroupFinishWhenReady(): void {
		if (
			this.pendingWorkerGroupFinishes.size === 0 ||
			!this.states.every(
				(state, workerIndex) =>
					state.result !== undefined ||
					this.pendingWorkerGroupFinishes.has(workerIndex),
			)
		) {
			return;
		}
		for (const [targetWorker, requestId] of this.pendingWorkerGroupFinishes) {
			this.sendControl(targetWorker, {
				type: "worker-group-finish-result",
				requestId,
			});
		}
		this.pendingWorkerGroupFinishes.clear();
	}

	private routeAcknowledgement(
		workerIndex: number,
		message: CheckpointMessage<
			| "checkpoint-ack-request"
			| "checkpoint-ack-result"
			| "checkpoint-sink-finished"
		>,
	): void {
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
			this.relayReply(this.pendingCheckpointAcknowledgements, message);
			return;
		}
		if (workerIndex === 0) {
			throw new Error("Worker 0 must finish its checkpoint sinks locally");
		}
		this.sendControl(0, message);
	}

	private routeCommit(
		workerIndex: number,
		message: CheckpointMessage<
			"checkpoint-commit-request" | "checkpoint-commit-result"
		>,
	): void {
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
		const owner = this.pendingCheckpointCommits.get(message.requestId);
		if (owner === undefined || owner !== workerIndex) return;
		this.pendingCheckpointCommits.delete(message.requestId);
		this.sendControl(0, message);
	}

	private routeWatermarkAlignment(
		workerIndex: number,
		message: CheckpointMessage<
			| "watermark-alignment-report"
			| "watermark-alignment-wait-request"
			| "watermark-alignment-wait-result"
			| "watermark-alignment-wait-cancel"
			| "watermark-alignment-state-request"
			| "watermark-alignment-state-result"
		>,
	): void {
		switch (message.type) {
			case "watermark-alignment-report":
				if (
					workerIndex === 0 ||
					!isWatermarkAlignmentOperation(message.operation)
				) {
					throw new Error("Worker sent an invalid watermark alignment report");
				}
				this.sendControl(0, message);
				return;
			case "watermark-alignment-wait-request":
			case "watermark-alignment-state-request": {
				const pending =
					message.type === "watermark-alignment-wait-request"
						? this.pendingWatermarkAlignmentWaits
						: this.pendingWatermarkAlignmentStates;
				if (
					workerIndex === 0 ||
					pending.has(message.requestId) ||
					!isWatermarkAlignmentParticipantId(message.participantId)
				) {
					throw new Error(
						`Worker sent an invalid watermark alignment ${
							message.type === "watermark-alignment-wait-request"
								? "wait"
								: "state"
						} request`,
					);
				}
				pending.set(message.requestId, workerIndex);
				this.sendControl(0, message);
				return;
			}
			case "watermark-alignment-wait-cancel":
				if (
					this.pendingWatermarkAlignmentWaits.get(message.requestId) !==
					workerIndex
				) {
					return;
				}
				this.pendingWatermarkAlignmentWaits.delete(message.requestId);
				this.sendControl(0, message);
				return;
			case "watermark-alignment-wait-result":
				this.requireCheckpointLeader(workerIndex, message.type);
				this.relayReply(this.pendingWatermarkAlignmentWaits, message);
				return;
			case "watermark-alignment-state-result":
				this.requireCheckpointLeader(workerIndex, message.type);
				this.relayReply(this.pendingWatermarkAlignmentStates, message);
		}
	}

	/** Send a leader reply to the worker that made the matching request. */
	private relayReply(
		pending: Map<string, number>,
		message: CheckpointMessage<
			| "checkpoint-stream-part-result"
			| "checkpoint-ack-result"
			| "watermark-alignment-wait-result"
			| "watermark-alignment-state-result"
		>,
	): void {
		const requester = pending.get(message.requestId);
		if (requester === undefined) return;
		pending.delete(message.requestId);
		this.sendControl(requester, message);
	}

	private routeCheckpointSnapshot(
		workerIndex: number,
		message: Extract<WorkerCheckpointMessage, { type: "checkpoint-snapshot" }>,
	): void {
		this.requireCheckpointLeader(workerIndex, message.type);
		if (message.targetWorkerIndex !== undefined) {
			if (
				!Number.isSafeInteger(message.targetWorkerIndex) ||
				message.targetWorkerIndex <= 0 ||
				message.targetWorkerIndex >= this.states.length
			)
				throw new Error("Worker sent an invalid checkpoint snapshot target");
			this.sendControl(message.targetWorkerIndex, message);
			return;
		}
		if (message.streamedStates?.size)
			throw new Error("Worker sent an untargeted streamed checkpoint snapshot");
		for (const peerIndex of this.states.keys()) {
			if (peerIndex !== workerIndex) this.sendControl(peerIndex, message);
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
		if (isRelayedRequest(message)) {
			this.rejectRequest(message.type, message.requestId, error);
			return;
		}
		this.failWorker(
			targetWorker,
			describeUndeliverable(message.type, targetWorker) ?? error,
		);
	}

	/** Answer a relayed request with an error on behalf of its target. */
	private rejectRequest(
		type: RelayedRequestType,
		requestId: string,
		error: Error,
	): void {
		const workerError = describeWorkerError(error);
		switch (type) {
			case "checkpoint-stream-part-request":
				this.checkpointPartTargets.delete(requestId);
				this.replyWithError(this.pendingCheckpointParts, requestId, {
					type: "checkpoint-stream-part-result",
					requestId,
					error: workerError,
				});
				return;
			case "checkpoint-ack-request":
				this.replyWithError(this.pendingCheckpointAcknowledgements, requestId, {
					type: "checkpoint-ack-result",
					requestId,
					error: workerError,
				});
				return;
			case "checkpoint-commit-request":
				// Only worker 0 requests sink commits.
				this.pendingCheckpointCommits.delete(requestId);
				this.sendControl(0, {
					type: "checkpoint-commit-result",
					requestId,
					error: workerError,
				});
				return;
			case "watermark-alignment-wait-request":
				this.replyWithError(this.pendingWatermarkAlignmentWaits, requestId, {
					type: "watermark-alignment-wait-result",
					requestId,
					error: workerError,
				});
				return;
			case "watermark-alignment-state-request":
				this.replyWithError(this.pendingWatermarkAlignmentStates, requestId, {
					type: "watermark-alignment-state-result",
					requestId,
					error: workerError,
				});
		}
	}

	private replyWithError(
		pending: Map<string, number>,
		requestId: string,
		reply: WorkerCheckpointMessage,
	): void {
		const requester = pending.get(requestId);
		pending.delete(requestId);
		if (requester !== undefined) this.sendControl(requester, reply);
	}

	private finish(error?: Error, result?: WorkerGroupExecutionResult): void {
		if (this.settled) return;
		this.settled = true;
		if (this.ownsRecoveryStore) void this.recoveryStore.close().catch(() => {});
		else void this.recoveryStore.discardUnretainedParts().catch(() => {});
		clearTimeout(this.cancelTimer);
		this.abortListener?.();
		this.exchangeCoordinator.close(
			error ?? new Error("Worker group completed"),
		);
		for (const pending of this.pendingSavepoints.values()) {
			pending.reject(error ?? new Error("The worker group completed"));
		}
		this.pendingSavepoints.clear();
		this.pendingCheckpointAcknowledgements.clear();
		this.pendingCheckpointParts.clear();
		for (const pending of this.pendingRecoveryParts.values())
			pending.reject(error ?? new Error("Worker group completed"));
		this.pendingRecoveryParts.clear();
		this.checkpointPartTargets.clear();
		this.pendingCheckpointCommits.clear();
		this.pendingWatermarkAlignmentWaits.clear();
		this.pendingWatermarkAlignmentStates.clear();
		this.pendingWorkerGroupFinishes.clear();
		if (error) {
			const strategy = this.configuredRestartStrategy;
			const restart =
				!this.cancelled && strategy && (this.restartOnFailure?.() ?? false)
					? strategy.delayMs
					: undefined;
			for (const state of this.states) {
				if (state.endpoint) cancelThenClose(state.endpoint, error, restart);
			}
			this.rejectCompletion(error);
			return;
		}
		for (const state of this.states) {
			const endpoint = state.endpoint;
			if (!endpoint) continue;
			if (
				this.confirmCompletion &&
				(this.configuredRestartStrategy?.maxAttempts ?? 0) > 0
			) {
				void endpoint.send({ type: "group-completed" }).then(
					() => endpoint.close(),
					(error) => endpoint.close(error),
				);
			} else endpoint.close();
		}
		this.resolveCompletion(result!);
	}
}

/**
 * Deliver the failure reason before closing, so the worker reports why it
 * stopped instead of a closed connection. A stalled send is bounded.
 */
function cancelThenClose(
	endpoint: WorkerGroupEndpoint,
	error: Error,
	restartDelayMs: number | undefined,
): void {
	let timer: NodeJS.Timeout | undefined;
	const flushed = new Promise<void>((resolve) => {
		timer = startTimeout(cancelFlushTimeoutMs, resolve);
		void Promise.resolve()
			.then(() =>
				endpoint.send(
					restartDelayMs === undefined
						? { type: "cancel", reason: error.message }
						: {
								type: "restart",
								reason: error.message,
								delayMs: restartDelayMs,
							},
				),
			)
			.then(resolve, resolve);
	});
	void flushed.then(() => {
		clearTimeout(timer);
		endpoint.close(error);
	});
}

function describeUndeliverable(
	messageType: WorkerCheckpointMessage["type"],
	targetWorker: number,
): Error | undefined {
	switch (messageType) {
		case "watermark-alignment-wait-result":
			return new Error(
				`Could not return watermark alignment wait result to worker ${targetWorker}`,
			);
		case "watermark-alignment-state-result":
			return new Error(
				`Could not return watermark alignment state to worker ${targetWorker}`,
			);
		case "worker-group-finish-result":
			return new Error(
				`Could not return worker group completion to worker ${targetWorker}`,
			);
		case "checkpoint-ack-result":
			return new Error(
				`Could not return checkpoint acknowledgement to worker ${targetWorker}`,
			);
		case "checkpoint-commit-result":
			return new Error("Could not return sink commit result to worker 0");
		default:
			return undefined;
	}
}

function isRelayedRequest(message: {
	readonly type: string;
}): message is CheckpointMessage<RelayedRequestType> {
	switch (message.type) {
		case "checkpoint-stream-part-request":
		case "checkpoint-ack-request":
		case "checkpoint-commit-request":
		case "watermark-alignment-wait-request":
		case "watermark-alignment-state-request":
			return true;
		default:
			return false;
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
		case "heartbeat":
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

/**
 * The error a failed group reports for a worker's failure `reported`. A
 * failure that crossed an exchange earlier is where the group's failure
 * began: workers that read it fail with a copy, or with their own error
 * that wraps it. The report wins when it is that same error, as it may
 * carry more of its details than the exchange could.
 */
function originalFailure(exchanged: Error | undefined, reported: Error): Error {
	return exchanged &&
		(exchanged.name !== reported.name || exchanged.message !== reported.message)
		? exchanged
		: reported;
}

function describeReason(reason: unknown): string {
	if (reason instanceof Error) return reason.message;
	if (typeof reason === "string") return reason;
	return "Stream execution cancelled";
}

function asError(error: unknown): Error {
	return error instanceof Error ? error : new Error(String(error));
}
