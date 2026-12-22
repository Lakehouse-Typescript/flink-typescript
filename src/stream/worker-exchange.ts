import { mergeStreamElements } from "./async-iterable.js";
import { hasRoutedKey, routedKeyOf, withRoutedKey } from "./routed-key.js";
import { isStreamCheckpointBarrier, type StreamElement } from "./types.js";
import type { StreamTaskSchedule } from "./worker-scheduler.js";
import type { WorkerCheckpointRuntime } from "./worker-checkpoint.js";
import type { TransferredCheckpointBarrier } from "./checkpoint-stream-spool.js";
import type { StreamCheckpointBarrier } from "./types.js";
import {
	oversizedCheckpointError,
	WorkerFrameSizeError,
} from "./worker-network.js";
import {
	describeWorkerError,
	reducedWorkerErrors,
	resolveTimeoutMs,
	restoreWorkerError,
	startTimeout,
	type WorkerError,
} from "./worker-protocol.js";

export const MAX_WORKER_EXCHANGE_BATCH_SIZE = 1_024;

/** An upstream subtask that feeds an exchange input. */
export interface WorkerExchangeProducer {
	/** Index of the worker that runs the subtask. */
	readonly workerIndex: number;
	/** The subtask's index within its operator. */
	readonly subtaskIndex: number;
}

type ExchangePayload =
	| {
			readonly kind: "element";
			readonly element: StreamElement<unknown>;
			readonly routedKey?: { readonly value: unknown };
	  }
	| {
			readonly kind: "batch";
			readonly elements: readonly StreamElement<unknown>[];
			readonly routedKeys?: readonly {
				readonly index: number;
				readonly value: unknown;
			}[];
	  }
	| { readonly kind: "end" }
	| {
			readonly kind: "failure";
			readonly message: string;
			/** The producer's error, with its name, cause, and properties. */
			readonly error?: WorkerError;
	  };

/** Private routing fields need a separate value when a record crosses processes. */
function transferableElement(
	element: StreamElement<unknown>,
): Extract<ExchangePayload, { kind: "element" }> {
	return {
		kind: "element",
		element,
		...(hasRoutedKey(element) && {
			routedKey: { value: routedKeyOf(element) },
		}),
	};
}

function routedKeysFor(
	elements: readonly StreamElement<unknown>[],
): Pick<Extract<ExchangePayload, { kind: "batch" }>, "routedKeys"> {
	const routedKeys: { index: number; value: unknown }[] = [];
	for (const [index, element] of elements.entries()) {
		if (hasRoutedKey(element))
			routedKeys.push({ index, value: routedKeyOf(element) });
	}
	return routedKeys.length ? { routedKeys } : {};
}

function restoreRoutedElement(
	element: StreamElement<unknown>,
	key: { readonly value: unknown } | undefined,
): StreamElement<unknown> {
	return key ? withRoutedKey(element, key.value, false) : element;
}

/**
 * A message between a worker's exchange client and the group coordinator:
 * stream data for another worker, its delivery acknowledgements and
 * failures, and calls between source readers and their split enumerator.
 */
export type WorkerExchangeMessage =
	| {
			readonly type: "exchange-publish";
			readonly deliveryId: number;
			readonly sourceWorker: number;
			readonly sourceSubtask: number;
			readonly targetWorker: number;
			readonly exchangeId: string;
			readonly targetSubtask: number;
			readonly payload: ExchangePayload;
	  }
	| {
			readonly type: "exchange-deliver";
			readonly deliveryId: number;
			readonly sourceWorker: number;
			readonly sourceSubtask: number;
			readonly targetWorker: number;
			readonly exchangeId: string;
			readonly targetSubtask: number;
			readonly payload: ExchangePayload;
	  }
	| {
			readonly type: "exchange-consumed";
			readonly deliveryId: number;
			readonly sourceWorker: number;
	  }
	| { readonly type: "exchange-ack"; readonly deliveryId: number }
	| {
			readonly type: "exchange-failed";
			readonly deliveryId: number;
			readonly message: string;
	  }
	| {
			readonly type: "exchange-input-failed";
			readonly exchangeId: string;
			readonly sourceWorker: number;
			readonly sourceSubtask: number;
			readonly targetWorker: number;
			readonly targetSubtask: number;
			readonly message: string;
	  }
	| {
			readonly type: "source-split-request";
			readonly requestId: number;
			readonly sourceId: number;
			readonly sourceWorker: number;
			readonly sourceSubtask: number;
			readonly action: WorkerSourceEnumeratorAction;
	  }
	| {
			readonly type: "source-split-request-result";
			readonly requestId: number;
			readonly sourceWorker: number;
			readonly targetWorker: number;
			readonly message?: string;
	  }
	| {
			readonly type: "source-split-delivery";
			readonly deliveryId: number;
			readonly sourceId: number;
			readonly sourceWorker: number;
			readonly targetWorker: number;
			readonly targetSubtask: number;
			readonly action: WorkerSourceReaderAction;
	  }
	| {
			readonly type: "source-split-delivery-result";
			readonly deliveryId: number;
			readonly sourceWorker: number;
			readonly targetWorker: number;
			readonly message?: string;
	  }
	| {
			readonly type: "source-reader-finished";
			readonly sourceId: number;
			readonly sourceWorker: number;
			readonly sourceSubtask: number;
	  };

/** Carries an exchange client's messages to the group coordinator. */
export interface WorkerExchangeTransport {
	/**
	 * Send a message to the group coordinator. A failed send of a publish or
	 * a source call rejects that publish or call.
	 */
	send(message: WorkerExchangeMessage): Promise<void>;
	/**
	 * Largest message, in bytes, the transport can carry. With `measure`,
	 * the client splits record batches to fit, and a single record that does
	 * not fit fails with a `RangeError`.
	 */
	readonly maxFrameBytes?: number;
	/**
	 * Return the encoded size of a message in bytes, for `maxFrameBytes`.
	 * The client measures each batch before sending it, so a transport that
	 * encodes on send encodes a batch twice. The built-in remote worker
	 * transport does not measure: it rejects a message that does not fit
	 * before writing it, and the client then splits the batch.
	 */
	measure?(message: WorkerExchangeMessage): number;
}

/** Options for a `WorkerExchangeClient`. */
export interface WorkerExchangeClientOptions {
	/**
	 * Fail a source-coordinator relay call that gets no reply within this
	 * many milliseconds. Defaults to five minutes.
	 */
	readonly requestTimeoutMs?: number;
	/**
	 * Fail a published delivery that is not acknowledged within this many
	 * milliseconds. Acknowledgements follow downstream consumption, so
	 * backpressure can legitimately delay them; disabled by default.
	 */
	readonly deliveryTimeoutMs?: number;
	/**
	 * @internal Names the operator behind a checkpoint state key, such as
	 * `operator:3:0`, for errors about checkpoint state that is too large.
	 */
	readonly describeStateKey?: (stateKey: string) => string | undefined;
}

/** Default reply deadline for request/reply relay calls between workers. */
export const DEFAULT_WORKER_REQUEST_TIMEOUT_MS = 300_000;

export type WorkerSourceSplitAction =
	| { readonly kind: "assign"; readonly split: unknown }
	| { readonly kind: "no-more" };

export type WorkerSourceReaderAction =
	| WorkerSourceSplitAction
	| { readonly kind: "event"; readonly event: unknown }
	| {
			readonly kind: "pause-resume";
			readonly splitsToPause: readonly string[];
			readonly splitsToResume: readonly string[];
	  };

export type WorkerSourceEnumeratorAction =
	| { readonly kind: "split-request"; readonly requesterWorkerId?: string }
	| { readonly kind: "reader-registered"; readonly workerId: string }
	| { readonly kind: "event"; readonly event: unknown }
	| {
			readonly kind: "reader-control";
			readonly splitsToPause: readonly string[];
			readonly splitsToResume: readonly string[];
	  };

export function isWorkerExchangeMessage(
	value: unknown,
): value is WorkerExchangeMessage {
	if (!value || typeof value !== "object" || !("type" in value)) return false;
	switch (value.type) {
		case "exchange-publish":
		case "exchange-deliver":
		case "exchange-consumed":
		case "exchange-ack":
		case "exchange-failed":
		case "exchange-input-failed":
		case "source-split-request":
		case "source-split-request-result":
		case "source-split-delivery":
		case "source-split-delivery-result":
		case "source-reader-finished":
			return true;
		default:
			return false;
	}
}

/**
 * What a job running in a worker group knows about its worker. A job
 * module's environment factory receives it, and source, operator, and sink
 * contexts expose it as `workerRuntime`.
 */
export interface WorkerRuntimeContext {
	/** @internal Verified file identity associated with the recovery copy. */
	readonly recoveryFileDigest?: string | undefined;
	/** @internal Checkpoint retained by the supervisor across group attempts. */
	readonly recoverySnapshot?:
		| import("./checkpoint-storage.js").StreamCheckpointSnapshot
		| undefined;
	/** @internal Highest checkpoint ID used by an earlier group attempt. */
	readonly lastCheckpointId?: bigint | undefined;
	/** Zero-based position of this worker in the group. Worker 0 leads it. */
	readonly workerIndex: number;
	/** Number of workers in the group. */
	readonly workerCount: number;
	/** This worker's configured ID. */
	readonly workerId: string;
	/** Assigned after the worker has built its graph and before execution starts. */
	readonly schedule?: StreamTaskSchedule | undefined;
	/** Moves stream data and source split calls between workers. */
	readonly exchange: WorkerExchangeClient;
	/** Coordinates checkpoints and watermark alignment with worker 0. */
	readonly checkpoints: WorkerCheckpointRuntime;
}

interface PendingPublish {
	readonly resolve: () => void;
	readonly reject: (error: Error) => void;
	timer?: NodeJS.Timeout | undefined;
}

interface PendingSourceCall {
	readonly resolve: () => void;
	readonly reject: (error: Error) => void;
	readonly signal?: AbortSignal;
	abort?: () => void;
	timer?: NodeJS.Timeout | undefined;
}

interface PendingDelivery {
	readonly deliveryId: number;
	readonly exchangeId: string;
	readonly sourceWorker: number;
	readonly sourceSubtask: number;
	readonly targetWorker: number;
	readonly targetSubtask: number;
}

/** Routes exchange messages between worker processes and acknowledges consumption. */
export class WorkerExchangeCoordinator {
	private readonly pending = new Map<string, PendingDelivery>();
	private closed = false;
	/** The first described failure that a worker sent to another worker. */
	private firstFailure: WorkerError | undefined;

	/**
	 * Create the coordinator for a group of `workerCount` workers, which
	 * sends its messages to a worker through `sendToWorker`.
	 *
	 * @throws RangeError if `workerCount` is not a positive safe integer.
	 */
	constructor(
		private readonly workerCount: number,
		private readonly sendToWorker: (
			workerIndex: number,
			message: WorkerExchangeMessage,
		) => Promise<void>,
	) {
		validateWorkerCount(workerCount);
	}

	/**
	 * @internal The error of the first failure that a worker sent to another
	 * worker through an exchange, if it carried a described error. The
	 * workers that read a failure fail with a copy of it, or with their own
	 * error that wraps it, and can report that before the original.
	 */
	firstExchangeFailure(): Error | undefined {
		return this.firstFailure && restoreWorkerError(this.firstFailure);
	}

	/**
	 * Route a message from worker `workerIndex`: deliver published records to
	 * their target worker and track them until it acknowledges consumption,
	 * and relay source split calls to and from worker 0. A publish that is
	 * invalid, or arrives after `close()`, is rejected to its sender; other
	 * invalid messages are dropped.
	 *
	 * @throws RangeError if `workerIndex` is outside the group.
	 */
	async handleMessage(
		workerIndex: number,
		message: WorkerExchangeMessage,
	): Promise<void> {
		if (this.closed) {
			if (message.type === "exchange-publish") {
				await this.rejectPublish(
					message,
					new Error("Worker exchange coordinator is closed"),
				);
			}
			return;
		}
		validateWorkerIndex(workerIndex, this.workerCount, "Worker index");
		if (message.type === "exchange-publish") {
			await this.routePublish(workerIndex, message);
			return;
		}
		if (message.type === "exchange-consumed") {
			await this.acknowledgeConsumption(workerIndex, message);
			return;
		}
		if (message.type === "source-split-request") {
			if (
				message.sourceWorker !== workerIndex ||
				!isSourceId(message.sourceId) ||
				!isSourceSubtask(message.sourceSubtask) ||
				!isDeliveryId(message.requestId) ||
				!isSourceEnumeratorAction(message.action)
			)
				return;
			await this.sendToWorker(0, message);
			return;
		}
		if (message.type === "source-split-request-result") {
			if (
				workerIndex !== 0 ||
				message.sourceWorker !== 0 ||
				!isWorkerIndex(message.targetWorker, this.workerCount) ||
				!isDeliveryId(message.requestId)
			)
				return;
			await this.sendToWorker(message.targetWorker, message);
			return;
		}
		if (message.type === "source-split-delivery") {
			if (
				workerIndex !== message.sourceWorker ||
				workerIndex !== 0 ||
				!isSourceId(message.sourceId) ||
				!isWorkerIndex(message.targetWorker, this.workerCount) ||
				!isSourceSubtask(message.targetSubtask) ||
				!isDeliveryId(message.deliveryId) ||
				!isSourceReaderAction(message.action)
			)
				return;
			await this.sendToWorker(message.targetWorker, message);
			return;
		}
		if (message.type === "source-split-delivery-result") {
			if (
				workerIndex !== message.targetWorker ||
				message.sourceWorker !== 0 ||
				!isDeliveryId(message.deliveryId)
			)
				return;
			await this.sendToWorker(0, message);
			return;
		}
		if (message.type === "source-reader-finished") {
			if (
				message.sourceWorker !== workerIndex ||
				!isSourceId(message.sourceId) ||
				!isSourceSubtask(message.sourceSubtask)
			)
				return;
			await this.sendToWorker(0, message);
		}
	}

	/**
	 * Fail the unacknowledged deliveries to and from a worker that failed:
	 * their senders' publishes and their targets' inputs fail with `error`.
	 *
	 * @throws RangeError if `workerIndex` is outside the group.
	 */
	failWorker(workerIndex: number, error: unknown): void {
		validateWorkerIndex(workerIndex, this.workerCount, "Worker index");
		const failureMessage = describeExchangeError(error);
		for (const [key, pending] of this.pending) {
			if (pending.targetWorker === workerIndex) {
				this.pending.delete(key);
				this.notify(pending.sourceWorker, {
					type: "exchange-failed",
					deliveryId: pending.deliveryId,
					message: failureMessage,
				});
			} else if (pending.sourceWorker === workerIndex) {
				this.pending.delete(key);
				this.notify(pending.targetWorker, {
					type: "exchange-input-failed",
					exchangeId: pending.exchangeId,
					sourceWorker: pending.sourceWorker,
					sourceSubtask: pending.sourceSubtask,
					targetWorker: pending.targetWorker,
					targetSubtask: pending.targetSubtask,
					message: failureMessage,
				});
			}
		}
	}

	/**
	 * Fail every unacknowledged delivery, on both its sender and its target,
	 * with `error`, and reject later publishes. Does nothing if already closed.
	 */
	close(
		error: unknown = new Error("Worker exchange coordinator closed"),
	): void {
		if (this.closed) return;
		this.closed = true;
		const failureMessage = describeExchangeError(error);
		for (const [key, pending] of this.pending) {
			this.pending.delete(key);
			this.notify(pending.sourceWorker, {
				type: "exchange-failed",
				deliveryId: pending.deliveryId,
				message: failureMessage,
			});
			this.notify(pending.targetWorker, {
				type: "exchange-input-failed",
				exchangeId: pending.exchangeId,
				sourceWorker: pending.sourceWorker,
				sourceSubtask: pending.sourceSubtask,
				targetWorker: pending.targetWorker,
				targetSubtask: pending.targetSubtask,
				message: failureMessage,
			});
		}
	}

	private async routePublish(
		workerIndex: number,
		message: Extract<WorkerExchangeMessage, { type: "exchange-publish" }>,
	): Promise<void> {
		const validationError =
			validateExchangeAddress(
				workerIndex,
				message.sourceWorker,
				message.sourceSubtask,
				message.targetWorker,
				message.exchangeId,
				message.targetSubtask,
				this.workerCount,
			) ?? validateDeliveryId(message.deliveryId);
		if (validationError) {
			await this.rejectPublish(message, validationError);
			return;
		}
		const key = deliveryKey(message.sourceWorker, message.deliveryId);
		if (this.pending.has(key)) {
			await this.rejectPublish(
				message,
				new Error("Duplicate exchange delivery ID"),
			);
			return;
		}
		const pending: PendingDelivery = {
			deliveryId: message.deliveryId,
			exchangeId: message.exchangeId,
			sourceWorker: message.sourceWorker,
			sourceSubtask: message.sourceSubtask,
			targetWorker: message.targetWorker,
			targetSubtask: message.targetSubtask,
		};
		this.pending.set(key, pending);
		this.firstFailure ??= describedFailure(message.payload);
		try {
			await this.sendToWorker(message.targetWorker, {
				...message,
				type: "exchange-deliver",
			});
		} catch (error) {
			this.pending.delete(key);
			await this.rejectPublish(message, error);
		}
	}

	private async acknowledgeConsumption(
		workerIndex: number,
		message: Extract<WorkerExchangeMessage, { type: "exchange-consumed" }>,
	): Promise<void> {
		if (
			!isWorkerIndex(message.sourceWorker, this.workerCount) ||
			!isDeliveryId(message.deliveryId)
		)
			return;
		const key = deliveryKey(message.sourceWorker, message.deliveryId);
		const pending = this.pending.get(key);
		if (!pending || pending.targetWorker !== workerIndex) return;
		this.pending.delete(key);
		try {
			await this.sendToWorker(pending.sourceWorker, {
				type: "exchange-ack",
				deliveryId: pending.deliveryId,
			});
		} catch {
			// The source worker will be failed by its process lifecycle handler.
		}
	}

	private async rejectPublish(
		message: Extract<WorkerExchangeMessage, { type: "exchange-publish" }>,
		error: unknown,
	): Promise<void> {
		if (
			!isWorkerIndex(message.sourceWorker, this.workerCount) ||
			!isDeliveryId(message.deliveryId)
		)
			return;
		try {
			await this.sendToWorker(message.sourceWorker, {
				type: "exchange-failed",
				deliveryId: message.deliveryId,
				message: describeExchangeError(error),
			});
		} catch {
			// The source worker may already have exited.
		}
	}

	private notify(workerIndex: number, message: WorkerExchangeMessage): void {
		void Promise.resolve()
			.then(() => this.sendToWorker(workerIndex, message))
			.catch(() => {});
	}
}

/** IPC-side exchange client used by one worker process. */
export class WorkerExchangeClient {
	private sequence = 0;
	private sourceSequence = 0;
	private readonly requestTimeoutMs: number;
	private readonly deliveryTimeoutMs: number | undefined;
	private readonly pending = new Map<number, PendingPublish>();
	private readonly pendingSourceCalls = new Map<number, PendingSourceCall>();
	private readonly sourceRequestHandlers = new Map<
		number,
		(
			subtaskIndex: number,
			action: WorkerSourceEnumeratorAction,
		) => Promise<void> | void
	>();
	private readonly sourceReaderHandlers = new Map<
		string,
		(action: WorkerSourceReaderAction) => Promise<void> | void
	>();
	private readonly sourceReaderFinishedHandlers = new Map<
		number,
		(subtaskIndex: number) => Promise<void> | void
	>();
	private readonly queuedSourceRequests = new Map<
		number,
		Extract<WorkerExchangeMessage, { type: "source-split-request" }>[]
	>();
	private readonly queuedSourceDeliveries = new Map<
		string,
		Extract<WorkerExchangeMessage, { type: "source-split-delivery" }>[]
	>();
	private readonly queuedSourceReaderFinished = new Map<
		number,
		Extract<WorkerExchangeMessage, { type: "source-reader-finished" }>[]
	>();
	private readonly channels = new Map<string, DeliveryQueue>();
	private readonly subscribedChannels = new Set<string>();
	private readonly endedOutputs = new Set<string>();
	private readonly activeExchanges = new Set<Promise<void>>();
	private readonly exchangeFailures: unknown[] = [];
	private readonly describeStateKey:
		| ((stateKey: string) => string | undefined)
		| undefined;
	private closed = false;

	/**
	 * Create the client for worker `workerIndex` of a group of `workerCount`
	 * workers, sending its messages through `transport`.
	 *
	 * @throws RangeError if `workerCount` is not a positive safe integer,
	 * `workerIndex` is outside the group, or a timeout is not a positive safe
	 * integer.
	 */
	constructor(
		/** Zero-based position of this worker in the group. */
		readonly workerIndex: number,
		/** Number of workers in the group. */
		readonly workerCount: number,
		private readonly transport: WorkerExchangeTransport,
		options: WorkerExchangeClientOptions = {},
	) {
		validateWorkerCount(workerCount);
		validateWorkerIndex(workerIndex, workerCount, "Worker index");
		this.describeStateKey = options.describeStateKey;
		this.requestTimeoutMs = resolveTimeoutMs(
			options.requestTimeoutMs,
			DEFAULT_WORKER_REQUEST_TIMEOUT_MS,
			"Worker exchange request timeout",
		);
		this.deliveryTimeoutMs =
			options.deliveryTimeoutMs === undefined
				? undefined
				: resolveTimeoutMs(
						options.deliveryTimeoutMs,
						0,
						"Worker exchange delivery timeout",
					);
	}

	/**
	 * Ask the split enumerator of source `sourceId` on worker 0 for a split
	 * for reader `subtaskIndex`. Resolves when the enumerator has handled the
	 * request; splits reach the reader's handler from
	 * {@link WorkerExchangeClient.registerSourceReader}. Only workers other
	 * than worker 0 call it. The call fails after the request timeout, or
	 * when `signal` aborts.
	 *
	 * @throws RangeError if `sourceId` or `subtaskIndex` is invalid.
	 */
	requestSourceSplit(
		sourceId: number,
		subtaskIndex: number,
		signal?: AbortSignal,
		requesterWorkerId?: string,
	): Promise<void> {
		return this.requestSourceEnumeratorAction(
			sourceId,
			subtaskIndex,
			{
				kind: "split-request",
				...(requesterWorkerId && { requesterWorkerId }),
			},
			signal,
		);
	}

	/**
	 * Tell the split enumerator on worker 0 that reader `subtaskIndex` on the
	 * worker with ID `workerId` has started, relayed as
	 * {@link WorkerExchangeClient.requestSourceSplit} relays a request.
	 * Rejects with a `TypeError` for an empty `workerId`.
	 *
	 * @throws RangeError if `sourceId` or `subtaskIndex` is invalid.
	 */
	registerSourceReaderAtEnumerator(
		sourceId: number,
		subtaskIndex: number,
		workerId: string,
		signal?: AbortSignal,
	): Promise<void> {
		if (typeof workerId !== "string" || workerId.trim().length === 0) {
			return Promise.reject(
				new TypeError("Source reader worker ID must be non-empty"),
			);
		}
		return this.requestSourceEnumeratorAction(
			sourceId,
			subtaskIndex,
			{ kind: "reader-registered", workerId },
			signal,
		);
	}

	/**
	 * Send a source event from reader `subtaskIndex` to the split enumerator
	 * on worker 0, relayed as {@link WorkerExchangeClient.requestSourceSplit}
	 * relays a request. The event is copied with `structuredClone`.
	 *
	 * @throws RangeError if `sourceId` or `subtaskIndex` is invalid.
	 */
	sendSourceEventToEnumerator(
		sourceId: number,
		subtaskIndex: number,
		event: unknown,
		signal?: AbortSignal,
	): Promise<void> {
		return this.requestSourceEnumeratorAction(
			sourceId,
			subtaskIndex,
			{ kind: "event", event },
			signal,
		);
	}

	/**
	 * Ask worker 0 to have reader `subtaskIndex` pause and resume the given
	 * splits, as source watermark alignment does, relayed as
	 * {@link WorkerExchangeClient.requestSourceSplit} relays a request.
	 *
	 * @throws RangeError if `sourceId` or `subtaskIndex` is invalid.
	 */
	requestSourceReaderControl(
		sourceId: number,
		subtaskIndex: number,
		control: {
			readonly splitsToPause: readonly string[];
			readonly splitsToResume: readonly string[];
		},
		signal?: AbortSignal,
	): Promise<void> {
		return this.requestSourceEnumeratorAction(
			sourceId,
			subtaskIndex,
			{ kind: "reader-control", ...control },
			signal,
		);
	}

	private requestSourceEnumeratorAction(
		sourceId: number,
		subtaskIndex: number,
		action: WorkerSourceEnumeratorAction,
		signal?: AbortSignal,
	): Promise<void> {
		if (this.closed)
			return Promise.reject(new Error("Worker exchange client is closed"));
		validateSourceAddress(sourceId, subtaskIndex);
		signal?.throwIfAborted();
		if (this.workerCount < 2 || this.workerIndex === 0) {
			return Promise.reject(
				new Error(
					"Only remote source readers use the source coordinator relay",
				),
			);
		}
		const transportedAction =
			action.kind === "event"
				? { kind: "event" as const, event: structuredClone(action.event) }
				: action;
		const requestId = this.nextSourceCallId();
		return this.callSourceRelay(
			requestId,
			{
				type: "source-split-request",
				requestId,
				sourceId,
				sourceWorker: this.workerIndex,
				sourceSubtask: subtaskIndex,
				action: transportedAction,
			},
			signal,
		);
	}

	private callSourceRelay(
		id: number,
		message: WorkerExchangeMessage,
		signal?: AbortSignal,
	): Promise<void> {
		return new Promise<void>((resolve, reject) => {
			const pending: PendingSourceCall = {
				resolve,
				reject,
				...(signal && { signal }),
			};
			this.pendingSourceCalls.set(id, pending);
			if (signal) {
				pending.abort = () => {
					this.rejectSourceCall(id, asExchangeError(signal.reason));
				};
				signal.addEventListener("abort", pending.abort, { once: true });
				if (signal.aborted) pending.abort();
			}
			if (!this.pendingSourceCalls.has(id)) return;
			pending.timer = startTimeout(this.requestTimeoutMs, () =>
				this.rejectSourceCall(
					id,
					new Error(
						`Worker ${this.workerIndex} got no reply to ${message.type} ${id} ` +
							`within ${this.requestTimeoutMs} ms`,
					),
				),
			);
			void this.transport.send(message).catch((error) => {
				this.rejectSourceCall(id, asExchangeError(error));
			});
		});
	}

	/**
	 * Worker 0: send `action`, such as a split assignment, to reader
	 * `targetSubtask` of source `sourceId` on another worker. Resolves when
	 * the reader's handler has run; fails after the request timeout, or when
	 * `signal` aborts.
	 *
	 * @throws RangeError if `sourceId`, `targetWorker`, or `targetSubtask` is
	 * invalid.
	 */
	assignSourceSplit(
		sourceId: number,
		targetWorker: number,
		targetSubtask: number,
		action: WorkerSourceReaderAction,
		signal?: AbortSignal,
	): Promise<void> {
		if (this.closed)
			return Promise.reject(new Error("Worker exchange client is closed"));
		validateSourceAddress(sourceId, targetSubtask);
		validateWorkerIndex(targetWorker, this.workerCount, "Source target worker");
		signal?.throwIfAborted();
		if (this.workerIndex !== 0 || targetWorker === 0) {
			return Promise.reject(
				new Error(
					"Source reader actions through the relay originate on worker 0",
				),
			);
		}
		const transportedAction =
			action.kind === "event"
				? { kind: "event" as const, event: structuredClone(action.event) }
				: action;
		const deliveryId = this.nextSourceCallId();
		return this.callSourceRelay(
			deliveryId,
			{
				type: "source-split-delivery",
				deliveryId,
				sourceId,
				sourceWorker: this.workerIndex,
				targetWorker,
				targetSubtask,
				action: transportedAction,
			},
			signal,
		);
	}

	/**
	 * Worker 0: send a source event to a reader on another worker, as
	 * {@link WorkerExchangeClient.assignSourceSplit} sends an action. The
	 * event is copied with `structuredClone`.
	 */
	sendSourceEventToReader(
		sourceId: number,
		targetWorker: number,
		targetSubtask: number,
		event: unknown,
		signal?: AbortSignal,
	): Promise<void> {
		return this.assignSourceSplit(
			sourceId,
			targetWorker,
			targetSubtask,
			{ kind: "event", event },
			signal,
		);
	}

	/**
	 * Worker 0: handle the requests that readers on other workers send to
	 * the split enumerator of source `sourceId`, including requests that
	 * arrived earlier. Returns a function that removes the handler.
	 *
	 * @throws Error on another worker, or if the source already has a handler.
	 * @throws RangeError if `sourceId` is invalid.
	 */
	registerSourceEnumerator(
		sourceId: number,
		handler: (
			subtaskIndex: number,
			action: WorkerSourceEnumeratorAction,
		) => Promise<void> | void,
	): () => void {
		validateSourceAddress(sourceId, 0);
		if (this.workerIndex !== 0) {
			throw new Error("The source enumerator is registered on worker 0");
		}
		if (this.sourceRequestHandlers.has(sourceId)) {
			throw new Error(`Source enumerator ${sourceId} is already registered`);
		}
		this.sourceRequestHandlers.set(sourceId, handler);
		for (const request of this.queuedSourceRequests.get(sourceId) ?? []) {
			this.dispatchSourceSplitRequest(request, handler);
		}
		this.queuedSourceRequests.delete(sourceId);
		return () => {
			if (this.sourceRequestHandlers.get(sourceId) === handler) {
				this.sourceRequestHandlers.delete(sourceId);
			}
		};
	}

	/**
	 * Worker 0: handle the finished readers of source `sourceId` that other
	 * workers report, including earlier reports. Returns a function that
	 * removes the handler.
	 *
	 * @throws Error on another worker, or if the source already has a handler.
	 * @throws RangeError if `sourceId` is invalid.
	 */
	registerSourceReaderFinished(
		sourceId: number,
		handler: (subtaskIndex: number) => Promise<void> | void,
	): () => void {
		validateSourceAddress(sourceId, 0);
		if (this.workerIndex !== 0) {
			throw new Error("Source reader completion is collected on worker 0");
		}
		if (this.sourceReaderFinishedHandlers.has(sourceId)) {
			throw new Error(
				`Source completion handler ${sourceId} is already registered`,
			);
		}
		this.sourceReaderFinishedHandlers.set(sourceId, handler);
		for (const finished of this.queuedSourceReaderFinished.get(sourceId) ??
			[]) {
			this.dispatchSourceReaderFinished(finished, handler);
		}
		this.queuedSourceReaderFinished.delete(sourceId);
		return () => {
			if (this.sourceReaderFinishedHandlers.get(sourceId) === handler) {
				this.sourceReaderFinishedHandlers.delete(sourceId);
			}
		};
	}

	/**
	 * Report to worker 0 that reader `subtaskIndex` of source `sourceId`
	 * finished. Resolves once the report is sent. Rejects outside a worker
	 * group.
	 *
	 * @throws RangeError if `sourceId` or `subtaskIndex` is invalid.
	 */
	reportSourceReaderFinished(
		sourceId: number,
		subtaskIndex: number,
	): Promise<void> {
		validateSourceAddress(sourceId, subtaskIndex);
		if (this.workerCount < 2) {
			return Promise.reject(
				new Error("Reader completion relay requires a worker group"),
			);
		}
		return this.transport.send({
			type: "source-reader-finished",
			sourceId,
			sourceWorker: this.workerIndex,
			sourceSubtask: subtaskIndex,
		});
	}

	/**
	 * Handle the actions that worker 0 sends to reader `subtaskIndex` of
	 * source `sourceId` on this worker, including actions that arrived
	 * earlier. Returns a function that removes the handler.
	 *
	 * @throws Error if the reader already has a handler.
	 * @throws RangeError if `sourceId` or `subtaskIndex` is invalid.
	 */
	registerSourceReader(
		sourceId: number,
		subtaskIndex: number,
		handler: (action: WorkerSourceReaderAction) => Promise<void> | void,
	): () => void {
		validateSourceAddress(sourceId, subtaskIndex);
		const key = sourceReaderKey(sourceId, subtaskIndex);
		if (this.sourceReaderHandlers.has(key)) {
			throw new Error(`Source reader ${key} is already registered`);
		}
		this.sourceReaderHandlers.set(key, handler);
		for (const delivery of this.queuedSourceDeliveries.get(key) ?? []) {
			this.dispatchSourceSplitDelivery(delivery, handler);
		}
		this.queuedSourceDeliveries.delete(key);
		return () => {
			if (this.sourceReaderHandlers.get(key) === handler) {
				this.sourceReaderHandlers.delete(key);
			}
		};
	}

	/**
	 * Publish one stream element from this worker's subtask `sourceSubtask`
	 * to input `targetSubtask` of exchange `exchangeId` on `targetWorker`.
	 * Resolves when the target has consumed it, which applies backpressure.
	 * Rejects if the delivery fails, or outlasts `deliveryTimeoutMs` when that
	 * option is set, if the client closes, or if this output was already
	 * ended with `end()` or `fail()`.
	 */
	send<T>(
		exchangeId: string,
		sourceSubtask: number,
		targetWorker: number,
		targetSubtask: number,
		element: StreamElement<T>,
	): Promise<void> {
		const outputKey = outputChannelKey(
			exchangeId,
			sourceSubtask,
			targetWorker,
			targetSubtask,
		);
		if (this.endedOutputs.has(outputKey)) {
			return Promise.reject(
				new Error("Cannot publish after ending an exchange input"),
			);
		}
		const published = this.publish(
			exchangeId,
			sourceSubtask,
			targetWorker,
			targetSubtask,
			targetWorker === this.workerIndex
				? { kind: "element", element: element as StreamElement<unknown> }
				: transferableElement(element as StreamElement<unknown>),
		);
		return targetWorker === this.workerIndex
			? published
			: published.catch((error: unknown) => {
					throw this.explainOversizedElement(error, element, targetWorker);
				});
	}

	/**
	 * Publish up to 1,024 elements as {@link WorkerExchangeClient.send}
	 * publishes one. When the transport sets `maxFrameBytes` and `measure`,
	 * the batch is split into messages that fit. Rejects with a `RangeError`
	 * for an empty or larger batch.
	 */
	sendBatch<T>(
		exchangeId: string,
		sourceSubtask: number,
		targetWorker: number,
		targetSubtask: number,
		elements: readonly StreamElement<T>[],
	): Promise<void> {
		if (
			!Array.isArray(elements) ||
			elements.length === 0 ||
			elements.length > MAX_WORKER_EXCHANGE_BATCH_SIZE
		) {
			return Promise.reject(
				new RangeError(
					`Worker exchange batches must contain 1 to ${MAX_WORKER_EXCHANGE_BATCH_SIZE} elements`,
				),
			);
		}
		const outputKey = outputChannelKey(
			exchangeId,
			sourceSubtask,
			targetWorker,
			targetSubtask,
		);
		if (this.endedOutputs.has(outputKey)) {
			return Promise.reject(
				new Error("Cannot publish after ending an exchange input"),
			);
		}
		return this.publishBatchWithinFrame(
			exchangeId,
			sourceSubtask,
			targetWorker,
			targetSubtask,
			elements as readonly StreamElement<unknown>[],
		);
	}

	/** Track a running exchange so {@link WorkerExchangeClient.waitForExchanges} waits for it. */
	trackExchange(exchange: Promise<void>): void {
		const tracked = exchange
			.then(
				() => {},
				(error: unknown) => {
					this.exchangeFailures.push(error);
				},
			)
			.finally(() => this.activeExchanges.delete(tracked));
		this.activeExchanges.add(tracked);
	}

	/**
	 * Wait until every tracked exchange settles, then reject with the oldest
	 * failure not reported yet, if any.
	 */
	async waitForExchanges(): Promise<void> {
		while (this.activeExchanges.size > 0) {
			await Promise.all([...this.activeExchanges]);
		}
		const failure = this.exchangeFailures.shift();
		if (failure !== undefined) {
			throw asExchangeError(failure);
		}
	}

	/**
	 * End this subtask's output to an exchange input: the target's input from
	 * this producer finishes after the elements sent before. Resolves when the
	 * target has read the end; rejects if the output already ended or failed.
	 */
	end(
		exchangeId: string,
		sourceSubtask: number,
		targetWorker: number,
		targetSubtask: number,
	): Promise<void> {
		const outputKey = outputChannelKey(
			exchangeId,
			sourceSubtask,
			targetWorker,
			targetSubtask,
		);
		if (this.endedOutputs.has(outputKey)) {
			return Promise.reject(new Error("Exchange input has already ended"));
		}
		this.endedOutputs.add(outputKey);
		return this.publish(
			exchangeId,
			sourceSubtask,
			targetWorker,
			targetSubtask,
			{
				kind: "end",
			},
		);
	}

	/**
	 * End this subtask's output to an exchange input with a failure: the
	 * target's input throws a copy of `error`, with its name, message, stack,
	 * cause, and cloneable properties. When that does not fit a message
	 * frame, the copy leaves out the cause and properties, then the stack.
	 * Rejects if the output already ended or failed.
	 */
	async fail(
		exchangeId: string,
		sourceSubtask: number,
		targetWorker: number,
		targetSubtask: number,
		error: unknown,
	): Promise<void> {
		const outputKey = outputChannelKey(
			exchangeId,
			sourceSubtask,
			targetWorker,
			targetSubtask,
		);
		if (this.endedOutputs.has(outputKey)) {
			throw new Error("Exchange input has already ended");
		}
		this.endedOutputs.add(outputKey);
		const message = describeExchangeError(error);
		const described = describeWorkerError(error);
		const attempts = [described, ...reducedWorkerErrors(described)];
		for (const [index, attempt] of attempts.entries()) {
			try {
				await this.publish(
					exchangeId,
					sourceSubtask,
					targetWorker,
					targetSubtask,
					{
						kind: "failure",
						message,
						error: attempt,
					},
				);
				return;
			} catch (failure) {
				const last = index === attempts.length - 1;
				if (last || !(failure instanceof WorkerFrameSizeError)) throw failure;
			}
		}
	}

	/**
	 * Read the elements that `producers` send to input `targetSubtask` of
	 * exchange `exchangeId` on this worker, merged, until every producer has
	 * ended. Each delivery is acknowledged, which resolves the producer's
	 * send, once the reader moves past its elements. A producer's failure, or
	 * aborting `signal`, fails the input. By default the producers are
	 * subtask 0 of every worker.
	 *
	 * @throws Error if an input already has a consumer, or a producer is
	 * listed twice.
	 * @throws RangeError or TypeError if an index or `exchangeId` is invalid.
	 */
	input<T>(
		exchangeId: string,
		targetSubtask: number,
		producers: readonly WorkerExchangeProducer[] = Array.from(
			{ length: this.workerCount },
			(_, workerIndex) => ({ workerIndex, subtaskIndex: 0 }),
		),
		signal?: AbortSignal,
		restoreBarrier?: (
			barrier: TransferredCheckpointBarrier,
		) => StreamCheckpointBarrier,
	): AsyncIterable<StreamElement<T>> {
		validateExchangeInput(
			exchangeId,
			targetSubtask,
			producers,
			this.workerCount,
		);
		if (producers.length === 0) {
			return (async function* () {})();
		}
		const queues: DeliveryQueue[] = [];
		const channels = producers.map(({ workerIndex, subtaskIndex }) => {
			const key = channelKey(
				exchangeId,
				workerIndex,
				subtaskIndex,
				targetSubtask,
			);
			if (this.subscribedChannels.has(key)) {
				throw new Error(`Worker exchange input ${key} already has a consumer`);
			}
			this.subscribedChannels.add(key);
			let queue = this.channels.get(key);
			if (!queue) {
				queue = new DeliveryQueue();
				this.channels.set(key, queue);
			}
			queues.push(queue);
			const channel = this.readProducerChannel<T>(queue, workerIndex);
			if (!restoreBarrier) return channel;
			return (async function* () {
				for await (const element of channel) {
					// Restore each producer's state before the channels are aligned.
					if (isStreamCheckpointBarrier(element)) yield restoreBarrier(element);
					else yield element;
				}
			})();
		});
		const merged = mergeStreamElements(channels);
		if (!signal) return merged;
		const abortInput = () => {
			const failure = asExchangeError(signal.reason);
			for (const queue of queues) this.discardQueue(queue, failure);
		};
		if (signal.aborted) abortInput();
		else signal.addEventListener("abort", abortInput, { once: true });
		return (async function* () {
			try {
				yield* merged;
			} finally {
				signal.removeEventListener("abort", abortInput);
			}
		})();
	}

	/**
	 * Handle a message from the group coordinator: deliveries for this
	 * worker's inputs, acknowledgements and failures of its publishes, and
	 * source relay calls and replies. Messages addressed to another worker are
	 * ignored.
	 */
	handleMessage(message: WorkerExchangeMessage): void {
		if (message.type === "source-split-request") {
			if (this.workerIndex !== 0) return;
			const handler = this.sourceRequestHandlers.get(message.sourceId);
			if (handler) this.dispatchSourceSplitRequest(message, handler);
			else {
				const requests = this.queuedSourceRequests.get(message.sourceId) ?? [];
				requests.push(message);
				this.queuedSourceRequests.set(message.sourceId, requests);
			}
			return;
		}
		if (message.type === "source-split-request-result") {
			if (message.targetWorker !== this.workerIndex) return;
			this.resolveSourceCall(message.requestId, message.message);
			return;
		}
		if (message.type === "source-split-delivery") {
			if (message.targetWorker !== this.workerIndex) return;
			const key = sourceReaderKey(message.sourceId, message.targetSubtask);
			const handler = this.sourceReaderHandlers.get(key);
			if (handler) this.dispatchSourceSplitDelivery(message, handler);
			else {
				const deliveries = this.queuedSourceDeliveries.get(key) ?? [];
				deliveries.push(message);
				this.queuedSourceDeliveries.set(key, deliveries);
			}
			return;
		}
		if (message.type === "source-split-delivery-result") {
			if (message.sourceWorker !== this.workerIndex) return;
			this.resolveSourceCall(message.deliveryId, message.message);
			return;
		}
		if (message.type === "source-reader-finished") {
			if (this.workerIndex !== 0) return;
			const handler = this.sourceReaderFinishedHandlers.get(message.sourceId);
			if (handler) this.dispatchSourceReaderFinished(message, handler);
			else {
				const finished =
					this.queuedSourceReaderFinished.get(message.sourceId) ?? [];
				finished.push(message);
				this.queuedSourceReaderFinished.set(message.sourceId, finished);
			}
			return;
		}
		if (message.type === "exchange-ack") {
			this.settlePublish(message.deliveryId);
			return;
		}
		if (message.type === "exchange-failed") {
			this.settlePublish(message.deliveryId, new Error(message.message));
			return;
		}
		if (message.type === "exchange-input-failed") {
			if (message.targetWorker !== this.workerIndex || this.closed) return;
			if (!isWorkerIndex(message.sourceWorker, this.workerCount)) return;
			this.discardQueue(
				this.channelQueue(
					message.exchangeId,
					message.sourceWorker,
					message.sourceSubtask,
					message.targetSubtask,
				),
				new Error(message.message),
			);
			return;
		}
		if (message.type !== "exchange-deliver") return;
		if (message.targetWorker !== this.workerIndex) return;
		this.receiveDelivery(message);
	}

	/**
	 * Queue a delivery for its input. Deliveries for an input that this worker
	 * already closed or failed are dropped and acknowledged so their producer
	 * does not wait; data after a producer's own end marker is a protocol
	 * violation and throws.
	 */
	private receiveDelivery(delivery: ExchangeDelivery): void {
		if (this.closed) {
			this.acknowledgeDropped(delivery);
			return;
		}
		const queue = this.channelQueue(
			delivery.exchangeId,
			delivery.sourceWorker,
			delivery.sourceSubtask,
			delivery.targetSubtask,
		);
		if (!queue.push(delivery)) this.acknowledgeDropped(delivery);
	}

	private channelQueue(
		exchangeId: string,
		sourceWorker: number,
		sourceSubtask: number,
		targetSubtask: number,
	): DeliveryQueue {
		const key = channelKey(
			exchangeId,
			sourceWorker,
			sourceSubtask,
			targetSubtask,
		);
		let queue = this.channels.get(key);
		if (!queue) {
			queue = new DeliveryQueue();
			this.channels.set(key, queue);
		}
		return queue;
	}

	private discardQueue(queue: DeliveryQueue, failure: Error): void {
		for (const delivery of queue.close(failure, true)) {
			this.acknowledgeDropped(delivery);
		}
	}

	private acknowledgeDropped(delivery: ExchangeDelivery): void {
		if (delivery.sourceWorker === this.workerIndex) {
			this.settlePublish(delivery.deliveryId);
			return;
		}
		void Promise.resolve()
			.then(() =>
				this.transport.send({
					type: "exchange-consumed",
					deliveryId: delivery.deliveryId,
					sourceWorker: delivery.sourceWorker,
				}),
			)
			.catch(() => {});
	}

	private settlePublish(deliveryId: number, error?: Error): void {
		const pending = this.pending.get(deliveryId);
		if (!pending) return;
		this.pending.delete(deliveryId);
		clearTimeout(pending.timer);
		if (error) pending.reject(error);
		else pending.resolve();
	}

	/**
	 * Close the client with `error`: reject pending publishes and source
	 * calls, fail open inputs, and drop the source handlers. Later deliveries
	 * are acknowledged and dropped. Does nothing if already closed.
	 */
	close(error: unknown = new Error("Worker exchange client closed")): void {
		if (this.closed) return;
		this.closed = true;
		const failure = asExchangeError(error);
		for (const deliveryId of [...this.pending.keys()]) {
			this.settlePublish(deliveryId, failure);
		}
		for (const id of [...this.pendingSourceCalls.keys()]) {
			this.rejectSourceCall(id, failure);
		}
		this.sourceRequestHandlers.clear();
		this.sourceReaderHandlers.clear();
		this.sourceReaderFinishedHandlers.clear();
		this.queuedSourceRequests.clear();
		this.queuedSourceDeliveries.clear();
		this.queuedSourceReaderFinished.clear();
		for (const queue of this.channels.values()) {
			this.discardQueue(queue, failure);
		}
		this.channels.clear();
	}

	private publish(
		exchangeId: string,
		sourceSubtask: number,
		targetWorker: number,
		targetSubtask: number,
		payload: ExchangePayload,
	): Promise<void> {
		if (this.closed)
			return Promise.reject(new Error("Worker exchange client is closed"));
		const validationError = validateExchangeAddress(
			this.workerIndex,
			this.workerIndex,
			sourceSubtask,
			targetWorker,
			exchangeId,
			targetSubtask,
			this.workerCount,
		);
		if (validationError) return Promise.reject(validationError);
		const deliveryId = this.sequence + 1;
		if (!isDeliveryId(deliveryId)) {
			return Promise.reject(
				new RangeError("Worker exchange delivery ID overflowed"),
			);
		}
		this.sequence = deliveryId;
		return new Promise<void>((resolve, reject) => {
			const pending: PendingPublish = { resolve, reject };
			this.pending.set(deliveryId, pending);
			pending.timer = startTimeout(this.deliveryTimeoutMs, () =>
				this.settlePublish(
					deliveryId,
					new Error(
						`Worker exchange delivery ${deliveryId} was not acknowledged ` +
							`within ${this.deliveryTimeoutMs} ms`,
					),
				),
			);
			const message: WorkerExchangeMessage = {
				type: "exchange-publish",
				deliveryId,
				sourceWorker: this.workerIndex,
				sourceSubtask,
				targetWorker,
				exchangeId,
				targetSubtask,
				payload,
			};
			if (targetWorker === this.workerIndex) {
				try {
					this.handleMessage({ ...message, type: "exchange-deliver" });
				} catch (error) {
					this.settlePublish(deliveryId, asExchangeError(error));
				}
				return;
			}
			void this.transport.send(message).catch((error) => {
				this.settlePublish(deliveryId, asExchangeError(error));
			});
		});
	}

	private async publishBatchWithinFrame<T>(
		exchangeId: string,
		sourceSubtask: number,
		targetWorker: number,
		targetSubtask: number,
		elements: readonly StreamElement<T>[],
	): Promise<void> {
		const batch: ExchangePayload = {
			kind: "batch",
			elements: elements as readonly StreamElement<unknown>[],
			...(targetWorker !== this.workerIndex && routedKeysFor(elements)),
		};
		if (targetWorker === this.workerIndex) {
			await this.publish(
				exchangeId,
				sourceSubtask,
				targetWorker,
				targetSubtask,
				batch,
			);
			return;
		}
		const { maxFrameBytes, measure } = this.transport;
		if (maxFrameBytes !== undefined && measure !== undefined) {
			const message: WorkerExchangeMessage = {
				type: "exchange-publish",
				deliveryId: Number.MAX_SAFE_INTEGER,
				sourceWorker: this.workerIndex,
				sourceSubtask,
				targetWorker,
				exchangeId,
				targetSubtask,
				payload: batch,
			};
			const bytes = measure(message);
			if (bytes > maxFrameBytes) {
				await this.publishOversizedBatch(
					exchangeId,
					sourceSubtask,
					targetWorker,
					targetSubtask,
					elements,
				);
				return;
			}
		}
		// Without `measure`, the transport encodes the batch once, on send, and
		// rejects it before writing anything when it does not fit.
		try {
			await this.publish(
				exchangeId,
				sourceSubtask,
				targetWorker,
				targetSubtask,
				batch,
			);
		} catch (error) {
			if (!(error instanceof WorkerFrameSizeError)) throw error;
			await this.publishOversizedBatch(
				exchangeId,
				sourceSubtask,
				targetWorker,
				targetSubtask,
				elements,
			);
		}
	}

	/**
	 * Splits a batch that does not fit a frame. A single record is sent on
	 * its own, which encodes slightly smaller, or fails with a `RangeError`.
	 */
	private async publishOversizedBatch<T>(
		exchangeId: string,
		sourceSubtask: number,
		targetWorker: number,
		targetSubtask: number,
		elements: readonly StreamElement<T>[],
	): Promise<void> {
		if (elements.length > 1) {
			const midpoint = Math.floor(elements.length / 2);
			await this.publishBatchWithinFrame(
				exchangeId,
				sourceSubtask,
				targetWorker,
				targetSubtask,
				elements.slice(0, midpoint),
			);
			await this.publishBatchWithinFrame(
				exchangeId,
				sourceSubtask,
				targetWorker,
				targetSubtask,
				elements.slice(midpoint),
			);
			return;
		}
		const element = elements[0]! as StreamElement<unknown>;
		const payload = transferableElement(element);
		const { maxFrameBytes, measure } = this.transport;
		if (maxFrameBytes !== undefined && measure !== undefined) {
			const bytes = measure({
				type: "exchange-publish",
				deliveryId: Number.MAX_SAFE_INTEGER,
				sourceWorker: this.workerIndex,
				sourceSubtask,
				targetWorker,
				exchangeId,
				targetSubtask,
				payload,
			});
			if (bytes > maxFrameBytes) {
				throw this.explainOversizedElement(
					new WorkerFrameSizeError(bytes, maxFrameBytes),
					element,
					targetWorker,
				);
			}
		}
		try {
			await this.publish(
				exchangeId,
				sourceSubtask,
				targetWorker,
				targetSubtask,
				payload,
			);
		} catch (error) {
			throw this.explainOversizedElement(error, element, targetWorker);
		}
	}

	/**
	 * Explains an element that does not fit a frame: for a checkpoint
	 * barrier, which carries the checkpoint's state, the checkpoint and its
	 * largest states. Returns other errors unchanged.
	 */
	private explainOversizedElement(
		error: unknown,
		element: StreamElement<unknown>,
		targetWorker: number,
	): unknown {
		if (!(error instanceof WorkerFrameSizeError)) return error;
		if (isStreamCheckpointBarrier(element)) {
			return oversizedCheckpointError(
				error,
				element,
				`the barrier to worker ${targetWorker}`,
				this.describeStateKey,
			);
		}
		return new RangeError(
			`Worker exchange record is ${error.messageBytes} bytes, over the ` +
				`${error.maxFrameBytes}-byte frame limit for records sent to another ` +
				"worker. Raise maxFrameBytes in the startRemoteWorkerGroup() options " +
				"to send larger records.",
			{ cause: error },
		);
	}

	private async *readProducerChannel<T>(
		queue: DeliveryQueue,
		sourceWorker: number,
	): AsyncGenerator<StreamElement<T>, void, unknown> {
		while (true) {
			const delivery = await queue.next();
			if (!delivery) return;
			if (delivery.payload.kind === "failure") {
				await this.acknowledge(delivery.deliveryId, sourceWorker);
				const { error, message } = delivery.payload;
				const failure =
					error === undefined ? new Error(message) : restoreWorkerError(error);
				queue.close(failure, true);
				throw failure;
			}
			if (delivery.payload.kind === "end") {
				await this.acknowledge(delivery.deliveryId, sourceWorker);
				queue.close();
				return;
			}
			if (delivery.payload.kind === "element") {
				try {
					const { element, routedKey } = delivery.payload;
					yield restoreRoutedElement(element, routedKey) as StreamElement<T>;
				} finally {
					await this.acknowledge(delivery.deliveryId, sourceWorker);
				}
			} else {
				try {
					const { elements, routedKeys } = delivery.payload;
					let keyIndex = 0;
					for (const [index, element] of elements.entries()) {
						const key = routedKeys?.[keyIndex];
						if (key?.index === index) keyIndex += 1;
						yield restoreRoutedElement(
							element,
							key?.index === index ? key : undefined,
						) as StreamElement<T>;
					}
				} finally {
					await this.acknowledge(delivery.deliveryId, sourceWorker);
				}
			}
		}
	}

	private async acknowledge(
		deliveryId: number,
		sourceWorker: number,
	): Promise<void> {
		if (this.closed) return;
		if (sourceWorker === this.workerIndex) {
			this.handleMessage({ type: "exchange-ack", deliveryId });
			return;
		}
		await this.transport.send({
			type: "exchange-consumed",
			deliveryId,
			sourceWorker,
		});
	}

	private nextSourceCallId(): number {
		const nextId = this.sourceSequence + 1;
		if (!isDeliveryId(nextId)) {
			throw new RangeError("Source split request ID overflowed");
		}
		this.sourceSequence = nextId;
		return nextId;
	}

	private resolveSourceCall(id: number, message?: string): void {
		const pending = this.takePendingSourceCall(id);
		if (!pending) return;
		if (message !== undefined) pending.reject(new Error(message));
		else pending.resolve();
	}

	private rejectSourceCall(id: number, error: Error): void {
		this.takePendingSourceCall(id)?.reject(error);
	}

	private takePendingSourceCall(id: number): PendingSourceCall | undefined {
		const pending = this.pendingSourceCalls.get(id);
		if (!pending) return undefined;
		this.pendingSourceCalls.delete(id);
		clearTimeout(pending.timer);
		if (pending.signal && pending.abort) {
			pending.signal.removeEventListener("abort", pending.abort);
		}
		return pending;
	}

	private dispatchSourceSplitRequest(
		request: Extract<WorkerExchangeMessage, { type: "source-split-request" }>,
		handler: (
			subtaskIndex: number,
			action: WorkerSourceEnumeratorAction,
		) => Promise<void> | void,
	): void {
		void Promise.resolve()
			.then(() => handler(request.sourceSubtask, request.action))
			.then(
				() =>
					this.transport.send({
						type: "source-split-request-result",
						requestId: request.requestId,
						sourceWorker: 0,
						targetWorker: request.sourceWorker,
					}),
				(error: unknown) =>
					this.transport.send({
						type: "source-split-request-result",
						requestId: request.requestId,
						sourceWorker: 0,
						targetWorker: request.sourceWorker,
						message: describeExchangeError(error),
					}),
			)
			.catch(() => {});
	}

	private dispatchSourceSplitDelivery(
		delivery: Extract<WorkerExchangeMessage, { type: "source-split-delivery" }>,
		handler: (action: WorkerSourceReaderAction) => Promise<void> | void,
	): void {
		void Promise.resolve()
			.then(() => handler(delivery.action))
			.then(
				() =>
					this.transport.send({
						type: "source-split-delivery-result",
						deliveryId: delivery.deliveryId,
						sourceWorker: 0,
						targetWorker: delivery.targetWorker,
					}),
				(error: unknown) =>
					this.transport.send({
						type: "source-split-delivery-result",
						deliveryId: delivery.deliveryId,
						sourceWorker: 0,
						targetWorker: delivery.targetWorker,
						message: describeExchangeError(error),
					}),
			)
			.catch(() => {});
	}

	private dispatchSourceReaderFinished(
		finished: Extract<
			WorkerExchangeMessage,
			{ type: "source-reader-finished" }
		>,
		handler: (subtaskIndex: number) => Promise<void> | void,
	): void {
		void Promise.resolve()
			.then(() => handler(finished.sourceSubtask))
			.catch(() => {});
	}
}

type ExchangeDelivery = Extract<
	WorkerExchangeMessage,
	{ type: "exchange-deliver" }
>;

class DeliveryQueue {
	private readonly values: ExchangeDelivery[] = [];
	private readonly readers: Array<{
		readonly resolve: (value: ExchangeDelivery | undefined) => void;
		readonly reject: (error: unknown) => void;
	}> = [];
	private closed = false;
	/** The consuming worker closed or failed this input; drop later data. */
	private discarding = false;
	/** The producer already sent its end or failure marker. */
	private producerEnded = false;
	private failure: Error | undefined;

	/** Queue a delivery; returns `false` when the input discards it. */
	push(value: ExchangeDelivery): boolean {
		if (this.discarding) return false;
		if (this.producerEnded) {
			throw new Error(
				"Worker exchange producer sent data after its end marker",
			);
		}
		if (value.payload.kind === "end" || value.payload.kind === "failure") {
			this.producerEnded = true;
		}
		const reader = this.readers.shift();
		if (reader) reader.resolve(value);
		else this.values.push(value);
		return true;
	}

	next(): Promise<ExchangeDelivery | undefined> {
		const value = this.values.shift();
		if (value) return Promise.resolve(value);
		if (this.closed) {
			return this.failure
				? Promise.reject(this.failure)
				: Promise.resolve(undefined);
		}
		return new Promise((resolve, reject) =>
			this.readers.push({ resolve, reject }),
		);
	}

	/** Close the queue; with `discard`, returns the buffered deliveries it dropped. */
	close(error?: Error, discard = false): ExchangeDelivery[] {
		const discarded = discard ? this.values.splice(0) : [];
		if (discard) this.discarding = true;
		if (this.closed) return discarded;
		this.closed = true;
		this.failure = error;
		for (const reader of this.readers.splice(0)) {
			if (error) reader.reject(error);
			else reader.resolve(undefined);
		}
		return discarded;
	}
}

function validateExchangeInput(
	exchangeId: string,
	targetSubtask: number,
	producers: readonly WorkerExchangeProducer[],
	workerCount: number,
): void {
	validateExchangeId(exchangeId);
	validateSubtaskIndex(targetSubtask);
	const unique = new Set<string>();
	for (const producer of producers) {
		validateWorkerIndex(
			producer.workerIndex,
			workerCount,
			"Producer worker index",
		);
		validateSubtaskIndex(producer.subtaskIndex);
		const key = `${producer.workerIndex}:${producer.subtaskIndex}`;
		if (unique.has(key)) {
			throw new Error(`Producer task ${key} is duplicated`);
		}
		unique.add(key);
	}
}

function validateExchangeAddress(
	actualSourceWorker: number,
	declaredSourceWorker: number,
	sourceSubtask: number,
	targetWorker: number,
	exchangeId: string,
	targetSubtask: number,
	workerCount: number,
): Error | undefined {
	if (actualSourceWorker !== declaredSourceWorker) {
		return new Error(
			"Exchange message source worker does not match its sender",
		);
	}
	if (!isWorkerIndex(targetWorker, workerCount)) {
		return new RangeError("Exchange target worker is outside the worker group");
	}
	try {
		validateExchangeId(exchangeId);
		validateSubtaskIndex(sourceSubtask);
		validateSubtaskIndex(targetSubtask);
	} catch (error) {
		return asExchangeError(error);
	}
	return undefined;
}

function validateExchangeId(exchangeId: string): void {
	if (typeof exchangeId !== "string" || exchangeId.trim().length === 0) {
		throw new TypeError("Worker exchange ID must be a non-empty string");
	}
}

function validateSubtaskIndex(subtaskIndex: number): void {
	if (!Number.isSafeInteger(subtaskIndex) || subtaskIndex < 0) {
		throw new RangeError("Worker exchange subtask index must be non-negative");
	}
}

function validateWorkerCount(workerCount: number): void {
	if (!Number.isSafeInteger(workerCount) || workerCount < 1) {
		throw new RangeError("Worker count must be a positive safe integer");
	}
}

function validateWorkerIndex(
	workerIndex: number,
	workerCount: number,
	label: string,
): void {
	if (!isWorkerIndex(workerIndex, workerCount)) {
		throw new RangeError(`${label} is outside the worker group`);
	}
}

function isWorkerIndex(workerIndex: number, workerCount: number): boolean {
	return (
		Number.isSafeInteger(workerIndex) &&
		workerIndex >= 0 &&
		workerIndex < workerCount
	);
}

function isDeliveryId(deliveryId: number): boolean {
	return Number.isSafeInteger(deliveryId) && deliveryId > 0;
}

function isSourceId(sourceId: number): boolean {
	return Number.isSafeInteger(sourceId) && sourceId > 0;
}

function isSourceSubtask(subtaskIndex: number): boolean {
	return Number.isSafeInteger(subtaskIndex) && subtaskIndex >= 0;
}

function isSourceReaderAction(
	value: unknown,
): value is WorkerSourceReaderAction {
	if (!value || typeof value !== "object" || !("kind" in value)) return false;
	return (
		value.kind === "no-more" ||
		(value.kind === "assign" && "split" in value) ||
		(value.kind === "event" && "event" in value) ||
		(value.kind === "pause-resume" &&
			"splitsToPause" in value &&
			"splitsToResume" in value &&
			isSplitIdArray(value.splitsToPause) &&
			isSplitIdArray(value.splitsToResume))
	);
}

function isSourceEnumeratorAction(
	value: unknown,
): value is WorkerSourceEnumeratorAction {
	if (!value || typeof value !== "object" || !("kind" in value)) return false;
	return (
		(value.kind === "split-request" &&
			(!("requesterWorkerId" in value) ||
				typeof value.requesterWorkerId === "string")) ||
		(value.kind === "reader-registered" &&
			"workerId" in value &&
			typeof value.workerId === "string" &&
			value.workerId.trim().length > 0) ||
		(value.kind === "event" && "event" in value) ||
		(value.kind === "reader-control" &&
			"splitsToPause" in value &&
			"splitsToResume" in value &&
			isSplitIdArray(value.splitsToPause) &&
			isSplitIdArray(value.splitsToResume))
	);
}

function isSplitIdArray(value: unknown): value is readonly string[] {
	return (
		Array.isArray(value) &&
		value.every((splitId) => typeof splitId === "string" && splitId.length > 0)
	);
}

function validateSourceAddress(sourceId: number, subtaskIndex: number): void {
	if (!isSourceId(sourceId)) {
		throw new RangeError("Source ID must be a positive safe integer");
	}
	if (!isSourceSubtask(subtaskIndex)) {
		throw new RangeError("Source subtask index must be non-negative");
	}
}

function sourceReaderKey(sourceId: number, subtaskIndex: number): string {
	return `${sourceId}:${subtaskIndex}`;
}

function validateDeliveryId(deliveryId: number): Error | undefined {
	return isDeliveryId(deliveryId)
		? undefined
		: new RangeError(
				"Worker exchange delivery ID must be a positive safe integer",
			);
}

function deliveryKey(sourceWorker: number, deliveryId: number): string {
	return `${sourceWorker}:${deliveryId}`;
}

function outputChannelKey(
	exchangeId: string,
	sourceSubtask: number,
	targetWorker: number,
	targetSubtask: number,
): string {
	return JSON.stringify([
		exchangeId,
		sourceSubtask,
		targetWorker,
		targetSubtask,
	]);
}

function channelKey(
	exchangeId: string,
	sourceWorker: number,
	sourceSubtask: number,
	targetSubtask: number,
): string {
	return JSON.stringify([
		exchangeId,
		sourceWorker,
		sourceSubtask,
		targetSubtask,
	]);
}

/** The described error of a failure payload, which a remote worker may omit. */
function describedFailure(payload: unknown): WorkerError | undefined {
	if (!payload || typeof payload !== "object") return undefined;
	const { kind, error } = payload as { kind?: unknown; error?: unknown };
	return kind === "failure" && error && typeof error === "object"
		? (error as WorkerError)
		: undefined;
}

function describeExchangeError(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

function asExchangeError(error: unknown): Error {
	return error instanceof Error ? error : new Error(String(error));
}
