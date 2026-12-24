import {
	checkpointSaveDigest,
	type StreamCheckpointSnapshot,
	type StreamCheckpointStorage,
} from "./checkpoint-storage.js";
import { randomUUID } from "node:crypto";
import {
	closeCheckpointStreams,
	PendingCheckpointState,
} from "./checkpoint-pending.js";
import {
	encodeCheckpointStream,
	verifyCheckpointStream,
} from "./checkpoint-stream-format.js";
import { checkpointStreamView } from "./checkpoint-stream-view.js";
import {
	CheckpointStreamSpool,
	type TransferredCheckpointBarrier,
	type TransferredCheckpointState,
} from "./checkpoint-stream-spool.js";
import type { StreamCheckpointBarrier } from "./types.js";
import type {
	WatermarkAlignmentRuntime,
	WatermarkAlignmentState,
} from "./watermark-alignment.js";
import {
	oversizedCheckpointError,
	WorkerFrameSizeError,
} from "./worker-network.js";
import {
	describeWorkerError,
	resolveTimeoutMs,
	restoreWorkerError,
	startTimeout,
} from "./worker-protocol.js";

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

/**
 * A message between a worker's checkpoint client and the group
 * coordinator: checkpoint triggers, completions, and aborts from worker 0,
 * sink acknowledgements and commits, and watermark alignment calls.
 */
export type WorkerCheckpointMessage =
	| {
			readonly type: "checkpoint-stream-part-request";
			readonly requestId: string;
			readonly transferId: string;
			readonly targetWorkerIndex: number;
			readonly digest: string;
			readonly bytes: Uint8Array;
	  }
	| {
			readonly type: "checkpoint-stream-part-result";
			readonly requestId: string;
			readonly error?: WorkerCheckpointError;
	  }
	| {
			readonly type: "checkpoint-stream-discard";
			readonly transferId: string;
			readonly targetWorkerIndex: number;
	  }
	| {
			readonly type: "checkpoint-store-request";
			readonly requestId: string;
			readonly snapshot: StreamCheckpointSnapshot;
			readonly streamedStates?: ReadonlyMap<string, TransferredCheckpointState>;
			readonly fileDigest?: string;
	  }
	| {
			readonly type: "checkpoint-store-result";
			readonly requestId: string;
			readonly error?: WorkerCheckpointError;
	  }
	| {
			readonly type: "checkpoint-snapshot";
			readonly snapshot: StreamCheckpointSnapshot | undefined;
			readonly targetWorkerIndex?: number;
			readonly streamedStates?: ReadonlyMap<string, TransferredCheckpointState>;
	  }
	| { readonly type: "checkpoint-request" }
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
			readonly streamedStates?: ReadonlyMap<string, TransferredCheckpointState>;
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

/** An error sent between workers, rebuilt as an `Error` by the receiver. */
export interface WorkerCheckpointError {
	/** The error's `name`, such as `"Error"` or `"TypeError"`. */
	readonly name: string;
	/** The error's message. */
	readonly message: string;
	/** The error's stack trace, when it had one. */
	readonly stack?: string;
	/**
	 * The error's `cause`: another described error, or a value that crosses
	 * as a structured clone.
	 */
	readonly cause?:
		| { readonly error: WorkerCheckpointError }
		| { readonly value: unknown };
	/**
	 * The error's own enumerable properties, such as `code`, that can be
	 * structured-cloned.
	 */
	readonly properties?: Readonly<Record<string, unknown>>;
}

/** Carries a checkpoint client's messages to the group coordinator. */
export interface WorkerCheckpointTransport {
	/** Send a message to the group coordinator. */
	send(message: WorkerCheckpointMessage): Promise<void>;
}

/** Options for a {@link WorkerCheckpointClient}. */
export interface WorkerCheckpointClientOptions {
	/**
	 * Fail a sink-commit or watermark-alignment-state request that gets no
	 * reply within this many milliseconds. Defaults to five minutes.
	 */
	readonly requestTimeoutMs?: number;
	/**
	 * @internal Names the operator behind a checkpoint state key, such as
	 * `operator:3:0`, for errors about checkpoint state that is too large.
	 */
	readonly describeStateKey?: (stateKey: string) => string | undefined;
	/** @internal Directory for checkpoint state that other workers send. */
	readonly spoolDirectory?: string;
}

/**
 * A worker's side of group checkpointing. Worker 0 runs the checkpoint
 * coordinator and watermark alignment for the whole group; the other
 * workers follow its triggers and send it their sink acknowledgements.
 * Methods marked "Worker 0" fail with an `Error` on any other worker.
 */
export interface WorkerCheckpointRuntime extends WatermarkAlignmentRuntime {
	/** @internal Transfers barrier state to the worker consuming an exchange. */
	prepareBarrierForWorker?(
		barrier: StreamCheckpointBarrier,
		targetWorkerIndex: number,
		signal?: AbortSignal,
	): Promise<TransferredCheckpointBarrier>;
	/** @internal Opens state received through an exchange. */
	restoreTransferredBarrier?(
		barrier: TransferredCheckpointBarrier,
	): StreamCheckpointBarrier;
	/** Save a recovery copy with the group supervisor before committing sinks. */
	storeRecoverySnapshot?(
		snapshot: StreamCheckpointSnapshot,
		fileDigest?: string,
	): Promise<void>;
	storeStreamedRecoverySnapshot?(
		snapshot: StreamCheckpointSnapshot,
		storage: StreamCheckpointStorage,
	): Promise<void>;
	/** Zero-based position of this worker in the group. */
	readonly workerIndex: number;
	/** Number of workers in the group. */
	readonly workerCount: number;
	/**
	 * Worker 0: share the checkpoint the group restores from, or `undefined`
	 * for a fresh start, with the other workers.
	 */
	publishSnapshot(
		snapshot: StreamCheckpointSnapshot | undefined,
	): Promise<void>;
	/** Wait for the checkpoint snapshot that worker 0 publishes. */
	waitForSnapshot(
		signal?: AbortSignal,
	): Promise<StreamCheckpointSnapshot | undefined>;
	/** Worker 0: tell the other workers to start a checkpoint. */
	broadcastTrigger(checkpointId: bigint): Promise<void>;
	/** Worker 0: tell the other workers that a checkpoint completed. */
	broadcastComplete(checkpointId: bigint): Promise<void>;
	/** Worker 0: tell the other workers that a checkpoint was aborted. */
	broadcastAborted(checkpointId: bigint): Promise<void>;
	/** Worker 0: tell the other workers that recovery from the restored checkpoint finished. */
	broadcastRecovered(): Promise<void>;
	/** Wait until worker 0 reports that recovery finished. */
	waitForRecovery(signal?: AbortSignal): Promise<void>;
	/**
	 * Ask worker 0 to start a checkpoint, or to go on with the one in progress.
	 * Its trigger follows separately.
	 */
	requestCheckpoint?(): Promise<void>;
	/**
	 * Handle checkpoint requests from the other workers, including earlier
	 * ones; worker 0 registers it.
	 */
	registerCheckpointRequestHandler?(handler: () => void): void;
	/** Handle checkpoint triggers from worker 0, including any that arrived earlier. */
	registerTriggerHandler(handler: (checkpointId: bigint) => void): void;
	/**
	 * Handle checkpoint completions from worker 0. Resolves after the handler
	 * has run for completions that arrived earlier.
	 */
	registerCompleteHandler(
		handler: (checkpointId: bigint) => void | Promise<void>,
	): Promise<void>;
	/**
	 * Handle checkpoint aborts from worker 0. Resolves after the handler has
	 * run for aborts that arrived earlier.
	 */
	registerAbortHandler(
		handler: (checkpointId: bigint) => void | Promise<void>,
	): Promise<void>;
	/**
	 * Acknowledge a checkpoint barrier at a sink to worker 0, with the sink's
	 * committable. Resolves when the checkpoint completes and rejects if it
	 * fails; the call has no reply deadline.
	 */
	acknowledge(
		checkpointSinkId: number,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		signal?: AbortSignal,
	): Promise<void>;
	/** Handle the sink acknowledgements of every worker; worker 0 registers it. */
	registerAcknowledger(
		handler: (
			checkpointSinkId: number,
			barrier: StreamCheckpointBarrier,
			committable: unknown,
		) => Promise<void>,
	): void;
	/** Tell worker 0 that a sink finished, so later checkpoints stop waiting for it. */
	finishSink(checkpointSinkId: number): Promise<void>;
	/**
	 * Handle the finished sinks of every worker, including earlier reports;
	 * worker 0 registers it.
	 */
	registerSinkFinisher(handler: (checkpointSinkId: number) => void): void;
	/**
	 * Commit a checkpoint on a sink of the worker that owns it, and resolve
	 * with the sink's state after the commit. A call to another worker fails
	 * after the request timeout.
	 */
	commitSink(
		ownerWorkerIndex: number,
		sinkId: number,
		barrier: StreamCheckpointBarrier,
		committable: unknown,
		hasPendingCheckpointCommit?: boolean,
	): Promise<unknown>;
	/** Handle commits for this worker's sinks, including requests that were waiting. */
	registerCommitter(
		handler: (
			sinkId: number,
			barrier: StreamCheckpointBarrier,
			committable: unknown,
			hasPendingCheckpointCommit?: boolean,
		) => Promise<unknown>,
	): void;
	/** Worker 0: set the watermark alignment coordinator for the whole group. */
	registerWatermarkAlignmentHandler(handler: WatermarkAlignmentRuntime): void;
	/** Handle a message from the group coordinator. Does nothing after `close()`. */
	handleMessage(message: WorkerCheckpointMessage): Promise<void>;
	/** Close the client and reject every pending call and wait with `error`. */
	close(error?: unknown): void;
	/**
	 * Wait until every worker of the group has finished its job. Resolves at
	 * once in a group of one worker.
	 */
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
			Extract<
				WorkerCheckpointMessage,
				{ type: "checkpoint-stream-part-request" }
			>,
			"requestId"
	  >
	| Omit<
			Extract<WorkerCheckpointMessage, { type: "checkpoint-store-request" }>,
			"requestId"
	  >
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
	private readonly streamSpool: CheckpointStreamSpool;
	private readonly transferredStates = new WeakMap<
		PendingCheckpointState<unknown>,
		Map<number, Promise<TransferredCheckpointState>>
	>();
	private readonly capturedTransfers = new WeakMap<
		PendingCheckpointState<unknown>,
		Promise<TransferredCheckpointState>
	>();
	private readonly outboundTransfers = new Map<bigint, Set<string>>();
	private readonly receivedStates = new Map<
		string,
		{ state: PendingCheckpointState<unknown>; users: number }
	>();
	private sequence = 0;
	private readonly requestTimeoutMs: number;
	private readonly describeStateKey:
		| ((stateKey: string) => string | undefined)
		| undefined;
	private closed = false;
	private failure: Error | undefined;
	private checkpointRequestHandler: (() => void) | undefined;
	/** Whether a checkpoint request arrived before its handler. */
	private checkpointRequested = false;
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
	private readonly notifications: { kind: "complete" | "abort"; id: bigint }[] =
		[];
	private notificationWork: Promise<void> = Promise.resolve();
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

	/**
	 * Create the client for worker `workerIndex` of a group of `workerCount`
	 * workers, sending its messages through `transport`.
	 *
	 * @throws RangeError if `workerCount` is not a positive safe integer,
	 * `workerIndex` is outside the group, or `requestTimeoutMs` is not a
	 * positive safe integer.
	 */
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
		this.describeStateKey = options.describeStateKey;
		this.streamSpool = new CheckpointStreamSpool(options.spoolDirectory);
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

	async storeRecoverySnapshot(
		snapshot: StreamCheckpointSnapshot,
		fileDigest?: string,
		streamedStates?: ReadonlyMap<string, TransferredCheckpointState>,
	): Promise<void> {
		this.requireLeader("store a recovery snapshot");
		const response = await this.request({
			type: "checkpoint-store-request",
			snapshot,
			...(fileDigest && { fileDigest }),
			...(streamedStates?.size && { streamedStates }),
		});
		if (response.type !== "checkpoint-store-result") {
			throw new Error("Worker received an invalid checkpoint storage response");
		}
		if (response.error) throw restoreWorkerError(response.error);
	}

	/** Save the file and supervisor copies without materializing spilled state. */
	async storeStreamedRecoverySnapshot(
		snapshot: StreamCheckpointSnapshot,
		storage: StreamCheckpointStorage,
	): Promise<void> {
		this.requireLeader("store a recovery snapshot");
		const { barrier, streamedStates } = await this.prepareAcknowledgement(
			{
				kind: "checkpoint",
				checkpointId: snapshot.checkpointId,
				states: new Map(snapshot.states),
			},
			-1,
		);
		const states = new Map(barrier.states);
		try {
			for (const [key, transfer] of streamedStates)
				states.set(
					key,
					new PendingCheckpointState(
						undefined,
						this.streamSpool.plan(transfer),
					),
				);
			const fileSnapshot = { ...snapshot, states };
			await storage.save(fileSnapshot);
			await this.storeRecoverySnapshot(
				{ ...snapshot, states: barrier.states },
				checkpointSaveDigest(storage, fileSnapshot),
				streamedStates,
			);
		} catch (error) {
			closeCheckpointStreams(states.values());
			await this.discardTransferredStates(streamedStates.values(), -1);
			throw error;
		}
	}

	/** Restore staged recovery parts before the worker starts its job. */
	async restoreRecoverySnapshot(
		snapshot: StreamCheckpointSnapshot | undefined,
		streamedStates?: ReadonlyMap<string, TransferredCheckpointState>,
	): Promise<StreamCheckpointSnapshot | undefined> {
		if (!snapshot || !streamedStates?.size) return snapshot;
		const states = new Map(snapshot.states);
		try {
			for (const [key, transfer] of streamedStates) {
				if (!states.has(key) || states.get(key) !== undefined)
					throw new Error("Invalid transferred recovery state");
				await verifyCheckpointStream(transfer.root, transfer.parts, (digest) =>
					this.streamSpool.read(transfer.transferId, digest),
				);
				states.set(key, this.streamSpool.defer(transfer));
			}
			return { ...snapshot, states };
		} catch (error) {
			for (const transfer of streamedStates.values()) {
				try {
					this.streamSpool.release(transfer.transferId);
				} catch {}
			}
			throw error;
		}
	}

	async publishSnapshot(
		snapshot: StreamCheckpointSnapshot | undefined,
	): Promise<void> {
		this.requireLeader("publish a checkpoint snapshot");
		const states = new Map(snapshot?.states);
		let streamed = false;
		if (snapshot && this.workerCount > 1) {
			for (const [key, state] of states) {
				if (!/^operator:\d+(?::\d+)?$/u.test(key)) continue;
				const plan = checkpointStreamView(state);
				if (!plan) continue;
				states.set(key, new PendingCheckpointState(undefined, plan));
				streamed = true;
			}
		}
		if (!snapshot || !streamed) {
			await this.transport.send({ type: "checkpoint-snapshot", snapshot });
			return;
		}
		try {
			for (
				let targetWorkerIndex = 1;
				targetWorkerIndex < this.workerCount;
				targetWorkerIndex++
			) {
				const prepared = await this.prepareAcknowledgement(
					{
						kind: "checkpoint",
						checkpointId: snapshot.checkpointId,
						states,
					},
					targetWorkerIndex,
				);
				try {
					await this.transport.send({
						type: "checkpoint-snapshot",
						targetWorkerIndex,
						snapshot: { ...snapshot, states: prepared.barrier.states },
						streamedStates: prepared.streamedStates,
					});
				} catch (error) {
					await this.discardTransferredStates(
						prepared.streamedStates.values(),
						targetWorkerIndex,
					);
					throw error;
				}
			}
		} finally {
			this.releaseOutbound(snapshot.checkpointId);
		}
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

	async requestCheckpoint(): Promise<void> {
		this.ensureOpen();
		await this.transport.send({ type: "checkpoint-request" });
	}

	registerCheckpointRequestHandler(handler: () => void): void {
		this.checkpointRequestHandler = handler;
		if (this.checkpointRequested) handler();
		this.checkpointRequested = false;
	}

	async broadcastTrigger(checkpointId: bigint): Promise<void> {
		this.requireLeader("broadcast a checkpoint trigger");
		await this.transport.send({ type: "checkpoint-trigger", checkpointId });
	}

	async broadcastComplete(checkpointId: bigint): Promise<void> {
		this.requireLeader("broadcast checkpoint completion");
		this.releaseOutbound(checkpointId);
		await this.transport.send({ type: "checkpoint-complete", checkpointId });
	}

	async broadcastAborted(checkpointId: bigint): Promise<void> {
		this.requireLeader("broadcast checkpoint abortion");
		this.releaseOutbound(checkpointId);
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
		await this.drainNotifications();
	}

	async registerAbortHandler(
		handler: (checkpointId: bigint) => void | Promise<void>,
	): Promise<void> {
		this.abortHandler = handler;
		await this.drainNotifications();
	}

	private drainNotifications(): Promise<void> {
		while (this.notifications.length > 0) {
			const next = this.notifications[0]!;
			const handler =
				next.kind === "complete" ? this.completeHandler : this.abortHandler;
			if (!handler) break;
			this.notifications.shift();
			this.notificationWork = this.notificationWork.then(() =>
				handler(next.id),
			);
		}
		return this.notificationWork;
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
		const { barrier: outgoing, streamedStates } =
			await this.prepareAcknowledgement(barrier, 0, signal);
		try {
			const response = await this.requestWithBarrier(
				{
					type: "checkpoint-ack-request",
					checkpointSinkId,
					barrier: outgoing,
					committable,
					...(streamedStates.size > 0 && { streamedStates }),
				},
				`the acknowledgement from sink ${checkpointSinkId}`,
				signal,
			);
			if (response.type !== "checkpoint-ack-result") {
				throw new Error(
					"Worker received an invalid checkpoint acknowledgement response",
				);
			}
			if (response.error) throw restoreWorkerError(response.error);
		} catch (error) {
			await this.discardTransferredStates(streamedStates.values());
			throw error;
		}
	}

	private async prepareAcknowledgement(
		barrier: StreamCheckpointBarrier,
		targetWorkerIndex: number,
		signal?: AbortSignal,
	): Promise<{
		barrier: StreamCheckpointBarrier;
		streamedStates: Map<string, TransferredCheckpointState>;
	}> {
		const states = new Map<string, unknown>();
		const streamedStates = new Map<string, TransferredCheckpointState>();
		try {
			for (const [key, state] of barrier.states) {
				if (!(state instanceof PendingCheckpointState)) {
					states.set(key, state);
					continue;
				}
				let transfers = this.transferredStates.get(state);
				let transfer = transfers?.get(targetWorkerIndex);
				if (
					!transfer &&
					(state.availableStream || this.capturedTransfers.has(state))
				) {
					transfer = this.transferState(
						state,
						barrier.checkpointId,
						targetWorkerIndex,
						signal,
					);
					if (!transfers) {
						transfers = new Map();
						this.transferredStates.set(state, transfers);
					}
					transfers.set(targetWorkerIndex, transfer);
				}
				if (transfer) {
					streamedStates.set(key, await transfer);
					states.set(key, undefined);
				} else states.set(key, await state.result);
			}
			return { barrier: { ...barrier, states }, streamedStates };
		} catch (error) {
			closeCheckpointStreams(barrier.states.values());
			await this.discardTransferredStates(
				streamedStates.values(),
				targetWorkerIndex,
			);
			throw error;
		}
	}

	async prepareBarrierForWorker(
		barrier: StreamCheckpointBarrier,
		targetWorkerIndex: number,
		signal?: AbortSignal,
	): Promise<TransferredCheckpointBarrier> {
		const prepared = await this.prepareAcknowledgement(
			barrier,
			targetWorkerIndex,
			signal,
		);
		return {
			...prepared.barrier,
			...(prepared.streamedStates.size > 0 && {
				streamedStates: prepared.streamedStates,
			}),
		};
	}

	restoreTransferredBarrier(
		barrier: TransferredCheckpointBarrier,
	): StreamCheckpointBarrier {
		if (!barrier.streamedStates?.size) return barrier;
		const { streamedStates, ...rest } = barrier;
		const states = new Map(rest.states);
		for (const [key, transfer] of streamedStates) {
			if (!states.has(key) || states.get(key) !== undefined)
				throw new Error("Invalid transferred checkpoint state");
			states.set(key, this.receiveTransferredState(transfer).state);
		}
		return { ...rest, states };
	}

	private receiveTransferredState(transfer: TransferredCheckpointState): {
		state: PendingCheckpointState<unknown>;
		users: number;
	} {
		let received = this.receivedStates.get(transfer.transferId);
		if (!received) {
			received = {
				state: this.streamSpool.open(transfer, () =>
					this.receivedStates.delete(transfer.transferId),
				),
				users: 0,
			};
			this.receivedStates.set(transfer.transferId, received);
		}
		return received;
	}

	private async discardTransferredStates(
		states: Iterable<TransferredCheckpointState>,
		targetWorkerIndex = 0,
	): Promise<void> {
		const ids = new Set([...states].map((state) => state.transferId));
		await Promise.allSettled(
			[...ids].map((transferId) =>
				Promise.resolve().then(() =>
					this.transport.send({
						type: "checkpoint-stream-discard",
						transferId,
						targetWorkerIndex,
					}),
				),
			),
		);
	}

	private async transferState(
		state: PendingCheckpointState<unknown>,
		checkpointId: bigint,
		targetWorkerIndex: number,
		signal?: AbortSignal,
	): Promise<TransferredCheckpointState> {
		let capture = this.capturedTransfers.get(state);
		if (!capture) {
			const plan = state.takeStream();
			if (!plan) throw new Error("Checkpoint stream was already consumed");
			const transferId = randomUUID();
			let transfers = this.outboundTransfers.get(checkpointId);
			if (!transfers) {
				transfers = new Set();
				this.outboundTransfers.set(checkpointId, transfers);
			}
			transfers.add(transferId);
			capture = encodeCheckpointStream(plan, (bytes, digest) =>
				this.streamSpool.put(transferId, digest, bytes),
			).then(({ bytes: root, parts }) => ({ transferId, root, parts }));
			this.capturedTransfers.set(state, capture);
			state.provideReplayStream(
				capture.then((captured) => this.streamSpool.plan(captured)),
			);
		}
		const captured = await capture;
		const { transferId } = captured;
		try {
			for (const digest of new Set(captured.parts)) {
				const bytes = await this.streamSpool.read(transferId, digest);
				const reply = await this.request(
					{
						type: "checkpoint-stream-part-request",
						transferId,
						targetWorkerIndex,
						digest,
						bytes,
					},
					signal,
				);
				if (reply.type !== "checkpoint-stream-part-result")
					throw new Error("Invalid checkpoint stream response");
				if (reply.error) throw restoreWorkerError(reply.error);
			}
			return captured;
		} catch (error) {
			await this.transport
				.send({
					type: "checkpoint-stream-discard",
					transferId,
					targetWorkerIndex,
				})
				.catch(() => {});
			throw error;
		}
	}

	private releaseOutbound(checkpointId: bigint): void {
		for (const id of this.outboundTransfers.get(checkpointId) ?? [])
			this.streamSpool.release(id);
		this.outboundTransfers.delete(checkpointId);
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
		const response = await this.requestWithBarrier(
			{
				type: "checkpoint-commit-request",
				ownerWorkerIndex,
				sinkId,
				barrier,
				committable,
				...(hasPendingCheckpointCommit !== undefined && {
					hasPendingCheckpointCommit,
				}),
			},
			`the commit request for sink ${sinkId} to worker ${ownerWorkerIndex}`,
		);
		if (response.type !== "checkpoint-commit-result") {
			throw new Error("Worker received an invalid sink commit response");
		}
		if (response.error) throw restoreWorkerError(response.error);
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

	/** Report a participant's watermark to the group's alignment coordinator on worker 0. */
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

	/**
	 * Report whether a participant is active or idle to the group's alignment
	 * coordinator on worker 0.
	 */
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

	/** Report that a participant finished to the group's alignment coordinator on worker 0. */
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

	/**
	 * Wait until the group's alignment coordinator on worker 0 lets the
	 * participant read on. The call has no reply deadline; aborting `signal`
	 * cancels it.
	 */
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
		if (response.error) throw restoreWorkerError(response.error);
	}

	/**
	 * Return a participant's alignment state from the group's coordinator on
	 * worker 0. A call from another worker fails after the request timeout.
	 */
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
		if (response.error) throw restoreWorkerError(response.error);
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
			case "checkpoint-stream-part-request": {
				let error: WorkerCheckpointError | undefined;
				try {
					await this.streamSpool.put(
						message.transferId,
						message.digest,
						message.bytes,
					);
				} catch (cause) {
					error = describeWorkerError(cause);
				}
				await this.transport.send({
					type: "checkpoint-stream-part-result",
					requestId: message.requestId,
					...(error && { error }),
				});
				return;
			}
			case "checkpoint-stream-discard":
				// An acknowledgement may still be consuming the same transfer.
				if (!this.receivedStates.has(message.transferId))
					this.streamSpool.release(message.transferId);
				return;
			case "checkpoint-stream-part-result":
				this.resolveCall(message);
				return;
			case "checkpoint-snapshot":
				this.resolveSnapshot(
					await this.restoreRecoverySnapshot(
						message.snapshot,
						message.streamedStates,
					),
				);
				return;
			case "checkpoint-request":
				if (this.checkpointRequestHandler) this.checkpointRequestHandler();
				else this.checkpointRequested = true;
				return;
			case "checkpoint-trigger":
				if (this.triggerHandler) this.triggerHandler(message.checkpointId);
				else this.pendingTriggers.push(message.checkpointId);
				return;
			case "checkpoint-complete":
				this.releaseOutbound(message.checkpointId);
				this.notifications.push({ kind: "complete", id: message.checkpointId });
				await this.drainNotifications();
				return;
			case "checkpoint-aborted":
				this.releaseOutbound(message.checkpointId);
				this.notifications.push({ kind: "abort", id: message.checkpointId });
				await this.drainNotifications();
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
			case "checkpoint-store-result":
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
		this.streamSpool.close();
		this.outboundTransfers.clear();
		this.receivedStates.clear();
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
		this.notifications.length = 0;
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
		const acquired = new Set<string>();
		try {
			if (this.workerIndex !== 0 || !this.acknowledger) {
				throw new Error("Worker group checkpoint coordinator is not ready");
			}
			const states = new Map(message.barrier.states);
			for (const [key, transfer] of message.streamedStates ?? []) {
				if (!states.has(key) || states.get(key) !== undefined)
					throw new Error("Invalid transferred checkpoint state");
				const received = this.receiveTransferredState(transfer);
				if (!acquired.has(transfer.transferId)) {
					acquired.add(transfer.transferId);
					received.users++;
				}
				states.set(key, received.state);
			}
			await this.acknowledger(
				message.checkpointSinkId,
				{ ...message.barrier, states },
				message.committable,
			);
		} catch (cause) {
			error = describeWorkerError(cause);
		} finally {
			for (const id of acquired) {
				const received = this.receivedStates.get(id);
				if (received && --received.users === 0) {
					received.state.close();
					this.receivedStates.delete(id);
				}
			}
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
			error = describeWorkerError(cause);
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
			error = describeWorkerError(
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
				error = describeWorkerError(cause);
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
			error = describeWorkerError(cause);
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

	/**
	 * Send a request that carries a checkpoint barrier, and explain a
	 * barrier whose state does not fit a frame.
	 */
	private async requestWithBarrier(
		message: WorkerCheckpointRequest & {
			readonly barrier: StreamCheckpointBarrier;
		},
		route: string,
		signal?: AbortSignal,
	): Promise<WorkerCheckpointMessage> {
		try {
			return await this.request(message, signal);
		} catch (error) {
			if (!(error instanceof WorkerFrameSizeError)) throw error;
			throw oversizedCheckpointError(
				error,
				message.barrier,
				route,
				this.describeStateKey,
			);
		}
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
					| "checkpoint-store-result"
					| "checkpoint-stream-part-result"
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
		case "checkpoint-stream-part-request":
		case "checkpoint-stream-part-result":
		case "checkpoint-stream-discard":
		case "checkpoint-store-request":
		case "checkpoint-store-result":
		case "checkpoint-snapshot":
		case "checkpoint-request":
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

function asError(error: unknown): Error {
	return error instanceof Error ? error : new Error(String(error));
}
