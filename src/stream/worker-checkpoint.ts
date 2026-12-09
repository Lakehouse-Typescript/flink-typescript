import type { StreamCheckpointSnapshot } from "./checkpoint-storage.js";
import type { StreamCheckpointBarrier } from "./types.js";
import type {
	WatermarkAlignmentRuntime,
	WatermarkAlignmentState,
} from "./watermark-alignment.js";
import { resolveTimeoutMs, startTimeout } from "./worker-protocol.js";

const defaultRequestTimeoutMs = 300_000;

/**
 * Requests whose reply depends on job progress (checkpoint completion,
 * watermark alignment, or every worker finishing) wait without a deadline.
 * They still end: worker 0 answers when the checkpoint completes, expires,
 * or fails; the group coordinator answers with an error when the worker
 * that owes the reply completes first; and the caller's abort signal
 * cancels the wait.
 */
const progressDependentRequests = new Set<WorkerCheckpointRequest["type"]>([
	"checkpoint-ack-request",
	"watermark-alignment-wait-request",
	"worker-group-finish-request",
]);

export type WorkerCheckpointMessage =
	| {
			readonly type: "checkpoint-snapshot";
			readonly snapshot: StreamCheckpointSnapshot | undefined;
	  }
	| { readonly type: "checkpoint-trigger"; readonly checkpointId: bigint }
	| { readonly type: "checkpoint-complete"; readonly checkpointId: bigint }
	| { readonly type: "checkpoint-aborted"; readonly checkpointId: bigint }
	| { readonly type: "checkpoint-recovered" }
	| { readonly type: "worker-group-finish-request"; readonly requestId: string }
	| { readonly type: "worker-group-finish-result"; readonly requestId: string }
	| {
			readonly type: "checkpoint-ack-request";
			readonly requestId: string;
			readonly checkpointSinkId: number;
			readonly barrier: StreamCheckpointBarrier;
			readonly committable: unknown;
	  }
	| {
			readonly type: "checkpoint-ack-result";
			readonly requestId: string;
			readonly error?: WorkerCheckpointError;
	  }
	| {
			readonly type: "checkpoint-sink-finished";
			readonly checkpointSinkId: number;
	  }
	| {
			readonly type: "checkpoint-commit-request";
			readonly requestId: string;
			readonly ownerWorkerIndex: number;
			readonly sinkId: number;
			readonly barrier: StreamCheckpointBarrier;
			readonly committable: unknown;
			readonly hasPendingCheckpointCommit?: boolean;
	  }
	| {
			readonly type: "checkpoint-commit-result";
			readonly requestId: string;
			readonly state?: unknown;
			readonly error?: WorkerCheckpointError;
	  }
	| {
			readonly type: "watermark-alignment-report";
			readonly operation: WorkerWatermarkAlignmentOperation;
	  }
	| {
			readonly type: "watermark-alignment-wait-request";
			readonly requestId: string;
			readonly participantId: string;
	  }
	| {
			readonly type: "watermark-alignment-wait-result";
			readonly requestId: string;
			readonly error?: WorkerCheckpointError;
	  }
	| {
			readonly type: "watermark-alignment-wait-cancel";
			readonly requestId: string;
	  }
	| {
			readonly type: "watermark-alignment-state-request";
			readonly requestId: string;
			readonly participantId: string;
	  }
	| {
			readonly type: "watermark-alignment-state-result";
			readonly requestId: string;
			readonly state?: WatermarkAlignmentState;
			readonly error?: WorkerCheckpointError;
	  };

export type WorkerWatermarkAlignmentOperation =
	| {
			readonly kind: "watermark";
			readonly participantId: string;
			readonly watermark: number;
	  }
	| {
			readonly kind: "status";
			readonly participantId: string;
			readonly status: "active" | "idle";
	  }
	| { readonly kind: "finish"; readonly participantId: string };

export interface WorkerCheckpointError {
	readonly name: string;
	readonly message: string;
	readonly stack?: string;
}

export interface WorkerCheckpointTransport {
	send(message: WorkerCheckpointMessage): Promise<void>;
}

export interface WorkerCheckpointClientOptions {
	/**
	 * Fail a sink-commit or watermark-alignment-state request that gets no
	 * reply within this many milliseconds. Defaults to five minutes.
	 */
	readonly requestTimeoutMs?: number;
}

export interface WorkerCheckpointRuntime extends WatermarkAlignmentRuntime {
	readonly workerIndex: number;
	readonly workerCount: number;
	publishSnapshot(
		snapshot: StreamCheckpointSnapshot | undefined,
	): Promise<void>;
	waitForSnapshot(
		signal?: AbortSignal,
	): Promise<StreamCheckpointSnapshot | undefined>;
	broadcastTrigger(checkpointId: bigint): Promise<void>;
	broadcastComplete(checkpointId: bigint): Promise<void>;
	broadcastAborted(checkpointId: bigint): Promise<void>;
	broadcastRecovered(): Promise<void>;
	waitForRecovery(signal?: AbortSignal): Promise<void>;
	registerTriggerHandler(handler: (checkpointId: bigint) => void): void;
	registerCompleteHandler(
		handler: (checkpointId: bigint) => void | Promise<void>,
	): Promise<void>;
	registerAbortHandler(
		handler: (checkpointId: bigint) => void | Promise<void>,
	): Promise<void>;
	acknowledge(
		checkpointSinkId: number,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		signal?: AbortSignal,
	): Promise<void>;
	registerAcknowledger(
		handler: (
			checkpointSinkId: number,
			barrier: StreamCheckpointBarrier,
			committable: unknown,
		) => Promise<void>,
	): void;
	finishSink(checkpointSinkId: number): Promise<void>;
	registerSinkFinisher(handler: (checkpointSinkId: number) => void): void;
	commitSink(
		ownerWorkerIndex: number,
		sinkId: number,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		hasPendingCheckpointCommit?: boolean,
	): Promise<unknown>;
	registerCommitter(
		handler: (
			sinkId: number,
			barrier: StreamCheckpointBarrier,
			committable: unknown,
			hasPendingCheckpointCommit?: boolean,
		) => Promise<unknown>,
	): void;
	registerWatermarkAlignmentHandler(handler: WatermarkAlignmentRuntime): void;
	handleMessage(message: WorkerCheckpointMessage): Promise<void>;
	close(error?: unknown): void;
	awaitWorkerGroupCompletion(signal?: AbortSignal): Promise<void>;
}

interface PendingCall {
	readonly resolve: (message: WorkerCheckpointMessage) => void;
	readonly reject: (error: Error) => void;
	cleanup?: () => void;
	timer?: NodeJS.Timeout | undefined;
}

type WorkerCheckpointRequest =
	| Omit<
			Extract<WorkerCheckpointMessage, { type: "checkpoint-ack-request" }>,
			"requestId"
	  >
	| Omit<
			Extract<WorkerCheckpointMessage, { type: "checkpoint-commit-request" }>,
			"requestId"
	  >
	| Omit<
			Extract<
				WorkerCheckpointMessage,
				{ type: "watermark-alignment-wait-request" }
			>,
			"requestId"
	  >
	| Omit<
			Extract<
				WorkerCheckpointMessage,
				{ type: "watermark-alignment-state-request" }
			>,
			"requestId"
	  >
	| Omit<
			Extract<WorkerCheckpointMessage, { type: "worker-group-finish-request" }>,
			"requestId"
	  >;

/** Provides the worker-side RPC endpoint for group checkpoint coordination. */
export class WorkerCheckpointClient implements WorkerCheckpointRuntime {
	private sequence = 0;
	private readonly requestTimeoutMs: number;
	private closed = false;
	private failure: Error | undefined;
	private readonly pendingCalls = new Map<string, PendingCall>();
	private readonly availableSnapshots: {
		readonly snapshot: StreamCheckpointSnapshot | undefined;
	}[] = [];
	private readonly snapshotWaiters: {
		readonly resolve: (snapshot: StreamCheckpointSnapshot | undefined) => void;
		readonly reject: (error: Error) => void;
		readonly signal?: AbortSignal;
		readonly abort?: () => void;
	}[] = [];
	private readonly pendingTriggers: bigint[] = [];
	private readonly pendingCompletions: bigint[] = [];
	private readonly pendingAborts: bigint[] = [];
	private pendingRecoveryWaiters: {
		readonly resolve: () => void;
		readonly reject: (error: Error) => void;
		readonly signal?: AbortSignal;
		readonly abort?: () => void;
	}[] = [];
	private pendingRecoveries = 0;
	private triggerHandler: ((checkpointId: bigint) => void) | undefined;
	private completeHandler:
		| ((checkpointId: bigint) => void | Promise<void>)
		| undefined;
	private abortHandler:
		| ((checkpointId: bigint) => void | Promise<void>)
		| undefined;
	private acknowledger:
		| ((
				checkpointSinkId: number,
				barrier: StreamCheckpointBarrier,
				committable: unknown,
		  ) => Promise<void>)
		| undefined;
	private sinkFinisher: ((checkpointSinkId: number) => void) | undefined;
	private committer:
		| ((
				sinkId: number,
				barrier: StreamCheckpointBarrier,
				committable: unknown,
				hasPendingCheckpointCommit?: boolean,
		  ) => Promise<unknown>)
		| undefined;
	private readonly commitHandlerWaiters: {
		readonly resolve: () => void;
		readonly reject: (error: Error) => void;
	}[] = [];
	private readonly pendingFinishedSinks: number[] = [];
	private watermarkAlignmentHandler: WatermarkAlignmentRuntime | undefined;
	private readonly watermarkAlignmentHandlerWaiters: {
		readonly resolve: (handler: WatermarkAlignmentRuntime) => void;
		readonly reject: (error: Error) => void;
		readonly signal?: AbortSignal;
		abort?: () => void;
	}[] = [];
	private readonly pendingWatermarkAlignmentWaits = new Map<
		string,
		AbortController
	>();

	constructor(
		readonly workerIndex: number,
		readonly workerCount: number,
		private readonly transport: WorkerCheckpointTransport,
		options: WorkerCheckpointClientOptions = {},
	) {
		this.requestTimeoutMs = resolveTimeoutMs(
			options.requestTimeoutMs,
			defaultRequestTimeoutMs,
			"Worker checkpoint request timeout",
		);
		if (!Number.isSafeInteger(workerCount) || workerCount < 1) {
			throw new RangeError("Worker count must be a positive safe integer");
		}
		if (
			!Number.isSafeInteger(workerIndex) ||
			workerIndex < 0 ||
			workerIndex >= workerCount
		) {
			throw new RangeError("Worker index must identify a worker in the group");
		}
	}

	async publishSnapshot(
		snapshot: StreamCheckpointSnapshot | undefined,
	): Promise<void> {
		this.requireLeader("publish a checkpoint snapshot");
		await this.transport.send({ type: "checkpoint-snapshot", snapshot });
	}

	waitForSnapshot(
		signal?: AbortSignal,
	): Promise<StreamCheckpointSnapshot | undefined> {
		signal?.throwIfAborted();
		const available = this.availableSnapshots.shift();
		if (available) return Promise.resolve(available.snapshot);
		if (this.closed) return Promise.reject(this.failure!);
		return new Promise((resolve, reject) => {
			const waiter: {
				resolve: (snapshot: StreamCheckpointSnapshot | undefined) => void;
				reject: (error: Error) => void;
				signal?: AbortSignal;
				abort?: () => void;
			} = { resolve, reject, ...(signal && { signal }) };
			this.snapshotWaiters.push(waiter);
			if (signal) {
				waiter.abort = () => {
					const index = this.snapshotWaiters.indexOf(waiter);
					if (index >= 0) this.snapshotWaiters.splice(index, 1);
					reject(asError(signal.reason));
				};
				signal.addEventListener("abort", waiter.abort, { once: true });
				if (signal.aborted) waiter.abort();
			}
		});
	}

	async broadcastTrigger(checkpointId: bigint): Promise<void> {
		this.requireLeader("broadcast a checkpoint trigger");
		await this.transport.send({ type: "checkpoint-trigger", checkpointId });
	}

	async broadcastComplete(checkpointId: bigint): Promise<void> {
		this.requireLeader("broadcast checkpoint completion");
		await this.transport.send({ type: "checkpoint-complete", checkpointId });
	}

	async broadcastAborted(checkpointId: bigint): Promise<void> {
		this.requireLeader("broadcast checkpoint abortion");
		await this.transport.send({ type: "checkpoint-aborted", checkpointId });
	}

	async broadcastRecovered(): Promise<void> {
		this.requireLeader("broadcast checkpoint recovery completion");
		await this.transport.send({ type: "checkpoint-recovered" });
	}

	waitForRecovery(signal?: AbortSignal): Promise<void> {
		signal?.throwIfAborted();
		if (this.pendingRecoveries > 0) {
			this.pendingRecoveries -= 1;
			return Promise.resolve();
		}
		if (this.closed) return Promise.reject(this.failure!);
		return new Promise((resolve, reject) => {
			const waiter: {
				resolve: () => void;
				reject: (error: Error) => void;
				signal?: AbortSignal;
				abort?: () => void;
			} = { resolve, reject, ...(signal && { signal }) };
			this.pendingRecoveryWaiters.push(waiter);
			if (signal) {
				waiter.abort = () => {
					const index = this.pendingRecoveryWaiters.indexOf(waiter);
					if (index >= 0) this.pendingRecoveryWaiters.splice(index, 1);
					reject(asError(signal.reason));
				};
				signal.addEventListener("abort", waiter.abort, { once: true });
				if (signal.aborted) waiter.abort();
			}
		});
	}

	registerTriggerHandler(handler: (checkpointId: bigint) => void): void {
		this.triggerHandler = handler;
		for (const checkpointId of this.pendingTriggers.splice(0)) {
			handler(checkpointId);
		}
	}

	async registerCompleteHandler(
		handler: (checkpointId: bigint) => void | Promise<void>,
	): Promise<void> {
		this.completeHandler = handler;
		for (const checkpointId of this.pendingCompletions.splice(0)) {
			await handler(checkpointId);
		}
	}

	async registerAbortHandler(
		handler: (checkpointId: bigint) => void | Promise<void>,
	): Promise<void> {
		this.abortHandler = handler;
		for (const checkpointId of this.pendingAborts.splice(0)) {
			await handler(checkpointId);
		}
	}

	async acknowledge(
		checkpointSinkId: number,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		signal?: AbortSignal,
	): Promise<void> {
		if (this.workerIndex === 0) {
			if (!this.acknowledger) {
				throw new Error("Worker group checkpoint coordinator is not ready");
			}
			await this.acknowledger(checkpointSinkId, barrier, committable);
			return;
		}
		const response = await this.request(
			{
				type: "checkpoint-ack-request",
				checkpointSinkId,
				barrier,
				committable,
			},
			signal,
		);
		if (response.type !== "checkpoint-ack-result") {
			throw new Error(
				"Worker received an invalid checkpoint acknowledgement response",
			);
		}
		if (response.error) throw toError(response.error);
	}

	registerAcknowledger(
		handler: (
			checkpointSinkId: number,
			barrier: StreamCheckpointBarrier,
			committable: unknown,
		) => Promise<void>,
	): void {
		this.acknowledger = handler;
	}

	async finishSink(checkpointSinkId: number): Promise<void> {
		if (this.workerIndex === 0) {
			this.sinkFinisher?.(checkpointSinkId);
			return;
		}
		this.ensureOpen();
		await this.transport.send({
			type: "checkpoint-sink-finished",
			checkpointSinkId,
		});
	}

	registerSinkFinisher(handler: (checkpointSinkId: number) => void): void {
		this.sinkFinisher = handler;
		for (const checkpointSinkId of this.pendingFinishedSinks.splice(0)) {
			handler(checkpointSinkId);
		}
	}

	async commitSink(
		ownerWorkerIndex: number,
		sinkId: number,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		hasPendingCheckpointCommit?: boolean,
	): Promise<unknown> {
		if (ownerWorkerIndex === this.workerIndex) {
			return this.invokeCommitter(
				sinkId,
				barrier,
				committable,
				hasPendingCheckpointCommit,
			);
		}
		if (ownerWorkerIndex < 0 || ownerWorkerIndex >= this.workerCount) {
			throw new RangeError("Sink commit owner is outside the worker group");
		}
		const response = await this.request({
			type: "checkpoint-commit-request",
			ownerWorkerIndex,
			sinkId,
			barrier,
			committable,
			...(hasPendingCheckpointCommit !== undefined && {
				hasPendingCheckpointCommit,
			}),
		});
		if (response.type !== "checkpoint-commit-result") {
			throw new Error("Worker received an invalid sink commit response");
		}
		if (response.error) throw toError(response.error);
		return response.state;
	}

	registerCommitter(
		handler: (
			sinkId: number,
			barrier: StreamCheckpointBarrier,
			committable: unknown,
			hasPendingCheckpointCommit?: boolean,
		) => Promise<unknown>,
	): void {
		this.committer = handler;
		for (const waiter of this.commitHandlerWaiters.splice(0)) waiter.resolve();
	}

	registerWatermarkAlignmentHandler(handler: WatermarkAlignmentRuntime): void {
		if (this.workerIndex !== 0) {
			throw new Error(
				"Only worker 0 can register the watermark alignment coordinator",
			);
		}
		this.watermarkAlignmentHandler = handler;
		for (const waiter of this.watermarkAlignmentHandlerWaiters.splice(0)) {
			if (waiter.signal && waiter.abort) {
				waiter.signal.removeEventListener("abort", waiter.abort);
			}
			waiter.resolve(handler);
		}
	}

	async reportWatermark(
		participantId: string,
		watermark: number,
	): Promise<void> {
		if (this.workerIndex === 0) {
			await this.requireWatermarkAlignmentHandler().reportWatermark(
				participantId,
				watermark,
			);
			return;
		}
		this.ensureOpen();
		await this.transport.send({
			type: "watermark-alignment-report",
			operation: { kind: "watermark", participantId, watermark },
		});
	}

	async reportStatus(
		participantId: string,
		status: "active" | "idle",
	): Promise<void> {
		if (this.workerIndex === 0) {
			await this.requireWatermarkAlignmentHandler().reportStatus(
				participantId,
				status,
			);
			return;
		}
		this.ensureOpen();
		await this.transport.send({
			type: "watermark-alignment-report",
			operation: { kind: "status", participantId, status },
		});
	}

	async finish(participantId: string): Promise<void> {
		if (this.workerIndex === 0) {
			await this.requireWatermarkAlignmentHandler().finish(participantId);
			return;
		}
		this.ensureOpen();
		await this.transport.send({
			type: "watermark-alignment-report",
			operation: { kind: "finish", participantId },
		});
	}

	async waitUntilAllowed(
		participantId: string,
		signal: AbortSignal,
	): Promise<void> {
		signal.throwIfAborted();
		if (this.workerIndex === 0) {
			await this.requireWatermarkAlignmentHandler().waitUntilAllowed(
				participantId,
				signal,
			);
			return;
		}
		const response = await this.request(
			{
				type: "watermark-alignment-wait-request",
				participantId,
			},
			signal,
		);
		if (response.type !== "watermark-alignment-wait-result") {
			throw new Error(
				"Worker received an invalid watermark alignment wait response",
			);
		}
		if (response.error) throw toError(response.error);
	}

	async getAlignmentState(
		participantId: string,
		signal?: AbortSignal,
	): Promise<WatermarkAlignmentState> {
		signal?.throwIfAborted();
		if (this.workerIndex === 0) {
			return await this.requireWatermarkAlignmentHandler().getAlignmentState(
				participantId,
				signal,
			);
		}
		const response = await this.request(
			{
				type: "watermark-alignment-state-request",
				participantId,
			},
			signal,
		);
		if (response.type !== "watermark-alignment-state-result") {
			throw new Error(
				"Worker received an invalid watermark alignment state response",
			);
		}
		if (response.error) throw toError(response.error);
		if (!response.state) {
			throw new Error(
				"Worker received an empty watermark alignment state response",
			);
		}
		return response.state;
	}

	async awaitWorkerGroupCompletion(signal?: AbortSignal): Promise<void> {
		if (this.workerCount < 2) return;
		const response = await this.request(
			{
				type: "worker-group-finish-request",
			},
			signal,
		);
		if (response.type !== "worker-group-finish-result") {
			throw new Error("Worker received an invalid group completion response");
		}
	}

	async handleMessage(message: WorkerCheckpointMessage): Promise<void> {
		if (this.closed) return;
		switch (message.type) {
			case "checkpoint-snapshot":
				this.resolveSnapshot(message.snapshot);
				return;
			case "checkpoint-trigger":
				if (this.triggerHandler) this.triggerHandler(message.checkpointId);
				else this.pendingTriggers.push(message.checkpointId);
				return;
			case "checkpoint-complete":
				if (this.completeHandler)
					await this.completeHandler(message.checkpointId);
				else this.pendingCompletions.push(message.checkpointId);
				return;
			case "checkpoint-aborted":
				if (this.abortHandler) await this.abortHandler(message.checkpointId);
				else this.pendingAborts.push(message.checkpointId);
				return;
			case "checkpoint-recovered": {
				const waiter = this.pendingRecoveryWaiters.shift();
				if (waiter) {
					if (waiter.signal && waiter.abort) {
						waiter.signal.removeEventListener("abort", waiter.abort);
					}
					waiter.resolve();
				} else {
					this.pendingRecoveries += 1;
				}
				return;
			}
			case "checkpoint-ack-request":
				await this.handleAcknowledgement(message);
				return;
			case "checkpoint-ack-result":
			case "checkpoint-commit-result":
			case "worker-group-finish-result":
				this.resolveCall(message);
				return;
			case "checkpoint-sink-finished":
				if (this.sinkFinisher) this.sinkFinisher(message.checkpointSinkId);
				else this.pendingFinishedSinks.push(message.checkpointSinkId);
				return;
			case "checkpoint-commit-request":
				await this.handleCommit(message);
				return;
			case "watermark-alignment-report":
				await this.handleWatermarkAlignmentReport(message);
				return;
			case "watermark-alignment-wait-result":
			case "watermark-alignment-state-result":
				this.resolveCall(message);
				return;
			case "watermark-alignment-wait-request":
				await this.handleWatermarkAlignmentWait(message);
				return;
			case "watermark-alignment-state-request":
				await this.handleWatermarkAlignmentState(message);
				return;
			case "watermark-alignment-wait-cancel":
				this.pendingWatermarkAlignmentWaits
					.get(message.requestId)
					?.abort(new Error("Watermark alignment wait was cancelled"));
				return;
		}
	}

	close(error: unknown = new Error("Worker checkpoint client closed")): void {
		if (this.closed) return;
		this.closed = true;
		this.failure = asError(error);
		for (const requestId of [...this.pendingCalls.keys()]) {
			this.takePendingCall(requestId)?.reject(this.failure);
		}
		for (const waiter of this.snapshotWaiters.splice(0)) {
			if (waiter.signal && waiter.abort) {
				waiter.signal.removeEventListener("abort", waiter.abort);
			}
			waiter.reject(this.failure);
		}
		for (const waiter of this.pendingRecoveryWaiters.splice(0)) {
			if (waiter.signal && waiter.abort) {
				waiter.signal.removeEventListener("abort", waiter.abort);
			}
			waiter.reject(this.failure);
		}
		this.pendingRecoveries = 0;
		this.availableSnapshots.length = 0;
		this.pendingAborts.length = 0;
		this.pendingCompletions.length = 0;
		this.pendingTriggers.length = 0;
		for (const waiter of this.commitHandlerWaiters.splice(0)) {
			waiter.reject(this.failure);
		}
		this.pendingFinishedSinks.length = 0;
		for (const controller of this.pendingWatermarkAlignmentWaits.values()) {
			controller.abort(this.failure);
		}
		this.pendingWatermarkAlignmentWaits.clear();
		for (const waiter of this.watermarkAlignmentHandlerWaiters.splice(0)) {
			if (waiter.signal && waiter.abort) {
				waiter.signal.removeEventListener("abort", waiter.abort);
			}
			waiter.reject(this.failure);
		}
	}

	private async handleAcknowledgement(
		message: Extract<
			WorkerCheckpointMessage,
			{ type: "checkpoint-ack-request" }
		>,
	): Promise<void> {
		let error: WorkerCheckpointError | undefined;
		try {
			if (this.workerIndex !== 0 || !this.acknowledger) {
				throw new Error("Worker group checkpoint coordinator is not ready");
			}
			await this.acknowledger(
				message.checkpointSinkId,
				message.barrier,
				message.committable,
			);
		} catch (cause) {
			error = describeError(cause);
		}
		await this.transport.send({
			type: "checkpoint-ack-result",
			requestId: message.requestId,
			...(error && { error }),
		});
	}

	private async handleCommit(
		message: Extract<
			WorkerCheckpointMessage,
			{ type: "checkpoint-commit-request" }
		>,
	): Promise<void> {
		let state: unknown;
		let error: WorkerCheckpointError | undefined;
		try {
			state = await this.invokeCommitter(
				message.sinkId,
				message.barrier,
				message.committable,
				message.hasPendingCheckpointCommit,
			);
		} catch (cause) {
			error = describeError(cause);
		}
		await this.transport.send({
			type: "checkpoint-commit-result",
			requestId: message.requestId,
			...(state !== undefined && { state }),
			...(error && { error }),
		});
	}

	private async handleWatermarkAlignmentReport(
		message: Extract<
			WorkerCheckpointMessage,
			{
				type: "watermark-alignment-report";
			}
		>,
	): Promise<void> {
		if (this.workerIndex !== 0) {
			throw new Error("Only worker 0 coordinates watermark alignment");
		}
		const handler = await this.waitForWatermarkAlignmentHandler();
		const operation = message.operation;
		if (operation.kind === "watermark") {
			await handler.reportWatermark(
				operation.participantId,
				operation.watermark,
			);
		} else if (operation.kind === "status") {
			await handler.reportStatus(operation.participantId, operation.status);
		} else {
			await handler.finish(operation.participantId);
		}
	}

	private async handleWatermarkAlignmentWait(
		message: Extract<
			WorkerCheckpointMessage,
			{
				type: "watermark-alignment-wait-request";
			}
		>,
	): Promise<void> {
		let error: WorkerCheckpointError | undefined;
		const controller = new AbortController();
		if (this.pendingWatermarkAlignmentWaits.has(message.requestId)) {
			error = describeError(
				new Error("Duplicate watermark alignment wait request"),
			);
		} else {
			this.pendingWatermarkAlignmentWaits.set(message.requestId, controller);
			try {
				const handler = await this.waitForWatermarkAlignmentHandler(
					controller.signal,
				);
				await handler.waitUntilAllowed(
					message.participantId,
					controller.signal,
				);
			} catch (cause) {
				error = describeError(cause);
			} finally {
				this.pendingWatermarkAlignmentWaits.delete(message.requestId);
			}
		}
		await this.transport.send({
			type: "watermark-alignment-wait-result",
			requestId: message.requestId,
			...(error && { error }),
		});
	}

	private async handleWatermarkAlignmentState(
		message: Extract<
			WorkerCheckpointMessage,
			{
				type: "watermark-alignment-state-request";
			}
		>,
	): Promise<void> {
		let state: WatermarkAlignmentState | undefined;
		let error: WorkerCheckpointError | undefined;
		try {
			if (this.workerIndex !== 0) {
				throw new Error("Only worker 0 coordinates watermark alignment");
			}
			const handler = await this.waitForWatermarkAlignmentHandler();
			state = await handler.getAlignmentState(message.participantId);
		} catch (cause) {
			error = describeError(cause);
		}
		await this.transport.send({
			type: "watermark-alignment-state-result",
			requestId: message.requestId,
			...(state && { state }),
			...(error && { error }),
		});
	}

	private async invokeCommitter(
		sinkId: number,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		hasPendingCheckpointCommit?: boolean,
	): Promise<unknown> {
		while (!this.committer) {
			this.ensureOpen();
			await new Promise<void>((resolve, reject) => {
				this.commitHandlerWaiters.push({ resolve, reject });
			});
		}
		return this.committer(
			sinkId,
			barrier,
			committable,
			hasPendingCheckpointCommit,
		);
	}

	private async request(
		message: WorkerCheckpointRequest,
		signal?: AbortSignal,
	): Promise<WorkerCheckpointMessage> {
		this.ensureOpen();
		signal?.throwIfAborted();
		const requestId = `${this.workerIndex}:${++this.sequence}`;
		return new Promise((resolve, reject) => {
			const pending: PendingCall = { resolve, reject };
			this.pendingCalls.set(requestId, pending);
			if (signal) {
				const abort = () => {
					if (!this.takePendingCall(requestId)) return;
					if (message.type === "watermark-alignment-wait-request") {
						void this.transport
							.send({
								type: "watermark-alignment-wait-cancel",
								requestId,
							})
							.catch(() => {});
					}
					reject(asError(signal.reason));
				};
				pending.cleanup = () => signal.removeEventListener("abort", abort);
				signal.addEventListener("abort", abort, { once: true });
				if (signal.aborted) abort();
			}
			if (!this.pendingCalls.has(requestId)) return;
			if (!progressDependentRequests.has(message.type)) {
				pending.timer = startTimeout(this.requestTimeoutMs, () =>
					this.takePendingCall(requestId)?.reject(
						new Error(
							`Worker ${this.workerIndex} got no reply to ${message.type} ` +
								`${requestId} within ${this.requestTimeoutMs} ms`,
						),
					),
				);
			}
			void this.transport.send({ ...message, requestId }).catch((error) => {
				this.takePendingCall(requestId)?.reject(asError(error));
			});
		});
	}

	private takePendingCall(requestId: string): PendingCall | undefined {
		const pending = this.pendingCalls.get(requestId);
		if (!pending) return undefined;
		this.pendingCalls.delete(requestId);
		clearTimeout(pending.timer);
		pending.cleanup?.();
		return pending;
	}

	private resolveSnapshot(
		snapshot: StreamCheckpointSnapshot | undefined,
	): void {
		const waiter = this.snapshotWaiters.shift();
		if (waiter) {
			if (waiter.signal && waiter.abort) {
				waiter.signal.removeEventListener("abort", waiter.abort);
			}
			waiter.resolve(snapshot);
		} else this.availableSnapshots.push({ snapshot });
	}

	private resolveCall(
		message: Extract<
			WorkerCheckpointMessage,
			{
				type:
					| "checkpoint-ack-result"
					| "checkpoint-commit-result"
					| "watermark-alignment-wait-result"
					| "watermark-alignment-state-result"
					| "worker-group-finish-result";
			}
		>,
	): void {
		this.takePendingCall(message.requestId)?.resolve(message);
	}

	private requireWatermarkAlignmentHandler(): WatermarkAlignmentRuntime {
		const handler = this.watermarkAlignmentHandler;
		if (!handler) {
			throw new Error(
				"Worker group watermark alignment coordinator is not ready",
			);
		}
		return handler;
	}

	private waitForWatermarkAlignmentHandler(
		signal?: AbortSignal,
	): Promise<WatermarkAlignmentRuntime> {
		signal?.throwIfAborted();
		if (this.watermarkAlignmentHandler) {
			return Promise.resolve(this.watermarkAlignmentHandler);
		}
		if (this.closed) return Promise.reject(this.failure!);
		return new Promise((resolve, reject) => {
			const waiter: {
				resolve: (handler: WatermarkAlignmentRuntime) => void;
				reject: (error: Error) => void;
				signal?: AbortSignal;
				abort?: () => void;
			} = { resolve, reject, ...(signal && { signal }) };
			this.watermarkAlignmentHandlerWaiters.push(waiter);
			if (signal) {
				waiter.abort = () => {
					const index = this.watermarkAlignmentHandlerWaiters.indexOf(waiter);
					if (index >= 0)
						this.watermarkAlignmentHandlerWaiters.splice(index, 1);
					reject(asError(signal.reason));
				};
				signal.addEventListener("abort", waiter.abort, { once: true });
				if (signal.aborted) waiter.abort();
			}
		});
	}

	private requireLeader(action: string): void {
		this.ensureOpen();
		if (this.workerIndex !== 0) {
			throw new Error(`Only worker 0 can ${action}`);
		}
	}

	private ensureOpen(): void {
		if (this.closed)
			throw this.failure ?? new Error("Worker checkpoint client is closed");
	}
}

export function isWorkerCheckpointMessage(
	value: unknown,
): value is WorkerCheckpointMessage {
	if (!value || typeof value !== "object" || !("type" in value)) return false;
	switch (value.type) {
		case "checkpoint-snapshot":
		case "checkpoint-trigger":
		case "checkpoint-complete":
		case "checkpoint-aborted":
		case "checkpoint-recovered":
		case "worker-group-finish-request":
		case "worker-group-finish-result":
		case "checkpoint-ack-request":
		case "checkpoint-ack-result":
		case "checkpoint-sink-finished":
		case "checkpoint-commit-request":
		case "checkpoint-commit-result":
		case "watermark-alignment-report":
		case "watermark-alignment-wait-request":
		case "watermark-alignment-wait-result":
		case "watermark-alignment-wait-cancel":
		case "watermark-alignment-state-request":
		case "watermark-alignment-state-result":
			return true;
		default:
			return false;
	}
}

export function describeError(error: unknown): WorkerCheckpointError {
	if (error instanceof Error) {
		return {
			name: error.name,
			message: error.message,
			...(error.stack && { stack: error.stack }),
		};
	}
	return { name: "Error", message: String(error) };
}

function toError(value: WorkerCheckpointError): Error {
	const error = new Error(value.message);
	error.name = value.name;
	if (value.stack) error.stack = value.stack;
	return error;
}

function asError(error: unknown): Error {
	return error instanceof Error ? error : new Error(String(error));
}
