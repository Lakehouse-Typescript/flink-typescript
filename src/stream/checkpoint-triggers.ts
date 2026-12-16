export const checkpointTriggerContext = Symbol("checkpointTriggerContext");

export interface CheckpointTriggerReader {
	readonly pendingCheckpointId: bigint | undefined;
	waitForCheckpoint(signal?: AbortSignal): Promise<bigint>;
	markHandled(checkpointId: bigint): void;
	close(error?: unknown): void;
}

export interface CheckpointLifecycleListener {
	notifyCheckpointComplete?(checkpointId: bigint): void | PromiseLike<void>;
	notifyCheckpointAborted?(checkpointId: bigint): void | PromiseLike<void>;
}

/** Matches Flink's default `execution.checkpointing.timeout` of 10 minutes. */
export const DEFAULT_CHECKPOINT_TIMEOUT_MS = 600_000;
/** Matches Flink's default: the first failed checkpoint fails the job. */
export const DEFAULT_TOLERABLE_CHECKPOINT_FAILURES = 0;

export interface CheckpointFailure {
	readonly checkpointId: bigint;
	readonly error: CheckpointExpiredError;
	/** Failed checkpoints since the last completed checkpoint. */
	readonly consecutiveFailures: number;
	/** True when the failure exceeds the tolerated count and fails the job. */
	readonly fatal: boolean;
}

export interface CheckpointTriggerOptions {
	/** Expire a triggered checkpoint that does not complete in this time. */
	readonly checkpointTimeoutMs?: number;
	/** Consecutive expired checkpoints tolerated before the job fails. */
	readonly tolerableCheckpointFailures?: number;
	/**
	 * Least time from one checkpoint completing to the interval timer
	 * triggering the next. Defaults to how long the last checkpoint took.
	 */
	readonly minPauseBetweenCheckpointsMs?: number;
	/**
	 * Called for each expired checkpoint before the coordinator moves on, or
	 * before it fails when the failure is fatal. Use it to record metrics and
	 * to abort the pending checkpoint in the checkpoint coordinator.
	 */
	readonly onCheckpointFailure?: (failure: CheckpointFailure) => void;
}

/** A checkpoint that did not complete within `checkpointTimeoutMs`. */
export class CheckpointExpiredError extends Error {
	/** Create the error; the message names the checkpoint and the timeout. */
	constructor(
		/** ID of the checkpoint that expired. */
		readonly checkpointId: bigint,
		/** The checkpoint timeout in milliseconds. */
		readonly timeoutMs: number,
	) {
		super(
			`Checkpoint ${checkpointId} expired before completing within ${timeoutMs} ms`,
		);
		this.name = "CheckpointExpiredError";
	}
}

export function validateCheckpointTriggerOptions(
	options: Pick<
		CheckpointTriggerOptions,
		| "checkpointTimeoutMs"
		| "tolerableCheckpointFailures"
		| "minPauseBetweenCheckpointsMs"
	>,
): void {
	const {
		checkpointTimeoutMs,
		tolerableCheckpointFailures,
		minPauseBetweenCheckpointsMs,
	} = options;
	if (
		minPauseBetweenCheckpointsMs !== undefined &&
		(!Number.isSafeInteger(minPauseBetweenCheckpointsMs) ||
			minPauseBetweenCheckpointsMs < 0 ||
			minPauseBetweenCheckpointsMs > 2_147_483_647)
	) {
		throw new RangeError(
			"Checkpoint minPauseBetweenCheckpointsMs must be an integer from 0 to 2147483647",
		);
	}
	if (
		checkpointTimeoutMs !== undefined &&
		(!Number.isSafeInteger(checkpointTimeoutMs) ||
			checkpointTimeoutMs < 1 ||
			checkpointTimeoutMs > 2_147_483_647)
	) {
		throw new RangeError(
			"Checkpoint checkpointTimeoutMs must be an integer from 1 to 2147483647",
		);
	}
	if (
		tolerableCheckpointFailures !== undefined &&
		(!Number.isSafeInteger(tolerableCheckpointFailures) ||
			tolerableCheckpointFailures < 0)
	) {
		throw new RangeError(
			"Checkpoint tolerableCheckpointFailures must be a non-negative integer",
		);
	}
}

export class CheckpointTriggerCoordinator {
	private readonly readers = new Set<CheckpointTriggerSubscription>();
	private readonly checkpointListeners = new Map<
		CheckpointLifecycleListener,
		number
	>();
	private readonly completionWaiters = new Map<
		bigint,
		Set<{ resolve: () => void; reject: (error: unknown) => void }>
	>();
	private activeCheckpointId: bigint | undefined;
	private nextCheckpointId: bigint;
	private lastCompletedCheckpointId: bigint;
	private timer: ReturnType<typeof setInterval> | undefined;
	private expiryTimer: ReturnType<typeof setTimeout> | undefined;
	private closed = false;
	private failure: unknown;
	private readonly checkpointTimeoutMs: number;
	private readonly tolerableCheckpointFailures: number;
	private readonly onCheckpointFailure:
		| ((failure: CheckpointFailure) => void)
		| undefined;
	private failedCheckpoints = 0;
	private consecutiveFailures = 0;
	private readonly minPauseMs: number | undefined;
	private activatedAt = 0;
	private lastCompletedAt = Number.NEGATIVE_INFINITY;
	private lastDurationMs = 0;

	constructor(
		lastCompletedCheckpointId: bigint,
		private readonly intervalMs: number,
		private readonly onRequest?: (checkpointId: bigint) => void,
		options: CheckpointTriggerOptions = {},
	) {
		validateCheckpointTriggerOptions(options);
		this.lastCompletedCheckpointId = lastCompletedCheckpointId;
		this.nextCheckpointId = lastCompletedCheckpointId + 1n;
		this.checkpointTimeoutMs =
			options.checkpointTimeoutMs ?? DEFAULT_CHECKPOINT_TIMEOUT_MS;
		this.tolerableCheckpointFailures =
			options.tolerableCheckpointFailures ??
			DEFAULT_TOLERABLE_CHECKPOINT_FAILURES;
		this.onCheckpointFailure = options.onCheckpointFailure;
		this.minPauseMs = options.minPauseBetweenCheckpointsMs;
	}

	/** Checkpoints that expired since this coordinator started. */
	get failedCheckpointCount(): number {
		return this.failedCheckpoints;
	}

	/** Checkpoints that expired since the last completed checkpoint. */
	get consecutiveFailedCheckpoints(): number {
		return this.consecutiveFailures;
	}

	start(): void {
		if (this.timer !== undefined || this.closed) {
			return;
		}
		this.timer = setInterval(() => {
			// Snapshots run on the event loop, so without a pause a checkpoint
			// that takes longer than the interval would leave no time for
			// records between checkpoints.
			const pauseMs = this.minPauseMs ?? this.lastDurationMs;
			if (performance.now() - this.lastCompletedAt < pauseMs) return;
			try {
				this.requestCheckpoint();
			} catch {
				this.stopTimer();
			}
		}, this.intervalMs);
	}

	subscribe(): CheckpointTriggerReader {
		if (this.closed) {
			throw (
				this.failure ?? new Error("Checkpoint trigger coordinator is closed")
			);
		}
		const reader = new CheckpointTriggerSubscription(
			this,
			this.lastCompletedCheckpointId,
		);
		this.readers.add(reader);
		return reader;
	}

	requestCheckpoint(): bigint {
		if (this.closed) {
			throw (
				this.failure ?? new Error("Checkpoint trigger coordinator is closed")
			);
		}
		if (this.activeCheckpointId !== undefined) {
			return this.activeCheckpointId;
		}
		const checkpointId = this.nextCheckpointId++;
		this.activate(checkpointId);
		this.armExpiry(checkpointId);
		this.onRequest?.(checkpointId);
		return checkpointId;
	}

	trigger(checkpointId: bigint): void {
		// Worker 0 keeps triggering until its own attempt ends, so a trigger can
		// reach a worker whose attempt already finished. There is nothing left
		// to checkpoint, and failing here would fail a successful worker.
		if (this.closed) return;
		if (this.activeCheckpointId === checkpointId) return;
		if (checkpointId !== this.nextCheckpointId) {
			throw new Error(
				`Checkpoint trigger ${checkpointId} does not follow ` +
					`checkpoint ${this.nextCheckpointId - 1n}`,
			);
		}
		this.nextCheckpointId += 1n;
		this.activate(checkpointId);
	}

	registerCheckpointListener(
		listener: CheckpointLifecycleListener,
	): () => void {
		if (
			!listener.notifyCheckpointComplete &&
			!listener.notifyCheckpointAborted
		) {
			return () => {};
		}
		this.checkpointListeners.set(
			listener,
			(this.checkpointListeners.get(listener) ?? 0) + 1,
		);
		return () => {
			const registrations = this.checkpointListeners.get(listener);
			if (registrations === undefined) return;
			if (registrations === 1) this.checkpointListeners.delete(listener);
			else this.checkpointListeners.set(listener, registrations - 1);
		};
	}

	async complete(checkpointId: bigint): Promise<void> {
		if (this.activeCheckpointId === checkpointId) {
			this.activeCheckpointId = undefined;
			this.clearExpiry();
			this.lastCompletedAt = performance.now();
			this.lastDurationMs = this.lastCompletedAt - this.activatedAt;
		}
		if (checkpointId > this.lastCompletedCheckpointId) {
			this.lastCompletedCheckpointId = checkpointId;
			this.consecutiveFailures = 0;
		}
		// In a worker group, a worker whose sources finish requests its final
		// checkpoint itself. Worker 0 learns of that ID only when the checkpoint
		// completes, and must not trigger the same ID again.
		if (checkpointId >= this.nextCheckpointId) {
			this.nextCheckpointId = checkpointId + 1n;
		}
		const waiters = this.completionWaiters.get(checkpointId);
		this.completionWaiters.delete(checkpointId);
		for (const waiter of waiters ?? []) {
			waiter.resolve();
		}
		await this.notifyCheckpointListeners(
			"notifyCheckpointComplete",
			checkpointId,
		);
	}

	async notifyCheckpointAborted(checkpointId: bigint): Promise<void> {
		// An aborted checkpoint will not complete: let the next trigger start a
		// new one, and tell anyone waiting for this one.
		if (this.activeCheckpointId === checkpointId) {
			this.activeCheckpointId = undefined;
			this.clearExpiry();
		}
		const waiters = this.completionWaiters.get(checkpointId);
		this.completionWaiters.delete(checkpointId);
		if (waiters) {
			const error = new Error(`Checkpoint ${checkpointId} was aborted`);
			for (const waiter of waiters) waiter.reject(error);
		}
		await this.notifyCheckpointListeners(
			"notifyCheckpointAborted",
			checkpointId,
		);
	}

	waitForCompletion(checkpointId: bigint): Promise<void> {
		if (checkpointId <= this.lastCompletedCheckpointId) {
			return Promise.resolve();
		}
		if (this.closed) {
			return Promise.reject(
				this.failure ?? new Error("Checkpoint trigger coordinator is closed"),
			);
		}
		return new Promise((resolve, reject) => {
			let waiters = this.completionWaiters.get(checkpointId);
			if (!waiters) {
				waiters = new Set();
				this.completionWaiters.set(checkpointId, waiters);
			}
			waiters.add({ resolve, reject });
		});
	}

	fail(error: unknown): void {
		if (this.closed) {
			return;
		}
		this.closed = true;
		this.failure = error;
		this.stopTimer();
		for (const reader of this.readers) {
			reader.close(error);
		}
		this.readers.clear();
		for (const waiters of this.completionWaiters.values()) {
			for (const waiter of waiters) {
				waiter.reject(error);
			}
		}
		this.completionWaiters.clear();
	}

	close(
		error: unknown = new Error("Checkpoint trigger coordinator closed"),
	): void {
		if (this.closed) {
			this.checkpointListeners.clear();
			return;
		}
		this.closed = true;
		this.failure = error;
		this.stopTimer();
		for (const reader of this.readers) {
			reader.close(error);
		}
		this.readers.clear();
		this.checkpointListeners.clear();
		for (const waiters of this.completionWaiters.values()) {
			for (const waiter of waiters) {
				waiter.reject(error);
			}
		}
		this.completionWaiters.clear();
	}

	isOpen(): boolean {
		return !this.closed;
	}

	currentCheckpointId(): bigint | undefined {
		return this.activeCheckpointId;
	}

	remove(reader: CheckpointTriggerSubscription): void {
		this.readers.delete(reader);
	}

	private stopTimer(): void {
		if (this.timer !== undefined) {
			clearInterval(this.timer);
			this.timer = undefined;
		}
		this.clearExpiry();
	}

	private armExpiry(checkpointId: bigint): void {
		this.clearExpiry();
		this.expiryTimer = setTimeout(
			() => this.expire(checkpointId),
			this.checkpointTimeoutMs,
		);
		// The timer stays referenced: a job stuck on a checkpoint with nothing
		// else pending must fail when the checkpoint expires, not let the
		// process exit with the job unsettled. Completion, abort, and close
		// clear it.
	}

	private clearExpiry(): void {
		if (this.expiryTimer !== undefined) {
			clearTimeout(this.expiryTimer);
			this.expiryTimer = undefined;
		}
	}

	private expire(checkpointId: bigint): void {
		this.expiryTimer = undefined;
		if (this.closed || this.activeCheckpointId !== checkpointId) return;
		this.failedCheckpoints += 1;
		this.consecutiveFailures += 1;
		const error = new CheckpointExpiredError(
			checkpointId,
			this.checkpointTimeoutMs,
		);
		const fatal = this.consecutiveFailures > this.tolerableCheckpointFailures;
		try {
			this.onCheckpointFailure?.({
				checkpointId,
				error,
				consecutiveFailures: this.consecutiveFailures,
				fatal,
			});
		} catch (listenerError) {
			this.fail(
				new AggregateError(
					[error, listenerError],
					`Checkpoint ${checkpointId} expired and its failure handler failed`,
				),
			);
			return;
		}
		if (fatal) {
			this.fail(error);
			return;
		}
		// Let the next trigger start a new checkpoint. Anyone waiting for the
		// expired checkpoint learns that it will not complete.
		this.activeCheckpointId = undefined;
		const waiters = this.completionWaiters.get(checkpointId);
		this.completionWaiters.delete(checkpointId);
		for (const waiter of waiters ?? []) waiter.reject(error);
	}

	private activate(checkpointId: bigint): void {
		this.activeCheckpointId = checkpointId;
		this.activatedAt = performance.now();
		for (const reader of this.readers) reader.notify();
	}

	private async notifyCheckpointListeners(
		method: keyof CheckpointLifecycleListener,
		checkpointId: bigint,
	): Promise<void> {
		const listeners = [...this.checkpointListeners.keys()];
		const results = await Promise.allSettled(
			listeners.map(async (listener) => listener[method]?.(checkpointId)),
		);
		const errors = results.flatMap((result) =>
			result.status === "rejected" ? [result.reason] : [],
		);
		if (errors.length === 1) throw errors[0];
		if (errors.length > 1) {
			throw new AggregateError(
				errors,
				`Checkpoint ${checkpointId} listener notifications failed`,
			);
		}
	}
}

class CheckpointTriggerSubscription implements CheckpointTriggerReader {
	private lastHandledId: bigint;
	private readonly waiters = new Set<{
		resolve: (checkpointId: bigint) => void;
		reject: (error: unknown) => void;
		cleanup: () => void;
	}>();
	private closed = false;

	constructor(
		private readonly coordinator: CheckpointTriggerCoordinator,
		lastCompletedCheckpointId: bigint,
	) {
		this.lastHandledId = lastCompletedCheckpointId;
	}

	get pendingCheckpointId(): bigint | undefined {
		const checkpointId = this.coordinator.currentCheckpointId();
		return checkpointId !== undefined && checkpointId > this.lastHandledId
			? checkpointId
			: undefined;
	}

	waitForCheckpoint(signal?: AbortSignal): Promise<bigint> {
		if (this.closed) {
			return observeRejection(
				Promise.reject(new Error("Checkpoint trigger reader is closed")),
			);
		}
		if (signal?.aborted) {
			return observeRejection(
				Promise.reject(signal.reason ?? new Error("Checkpoint wait aborted")),
			);
		}
		const pending = this.pendingCheckpointId;
		if (pending !== undefined) {
			return Promise.resolve(pending);
		}
		return observeRejection(
			new Promise((resolve, reject) => {
				let waiter: {
					resolve: (checkpointId: bigint) => void;
					reject: (error: unknown) => void;
					cleanup: () => void;
				};
				const onAbort = () => {
					this.waiters.delete(waiter);
					waiter.cleanup();
					reject(signal?.reason ?? new Error("Checkpoint wait aborted"));
				};
				waiter = {
					resolve: (checkpointId) => {
						this.waiters.delete(waiter);
						waiter.cleanup();
						resolve(checkpointId);
					},
					reject: (error) => {
						this.waiters.delete(waiter);
						waiter.cleanup();
						reject(error);
					},
					cleanup: () => signal?.removeEventListener("abort", onAbort),
				};
				this.waiters.add(waiter);
				signal?.addEventListener("abort", onAbort, { once: true });
				if (signal?.aborted) onAbort();
			}),
		);
	}

	markHandled(checkpointId: bigint): void {
		if (checkpointId <= this.lastHandledId) {
			throw new Error(
				`Source handled checkpoint ${checkpointId} after ${this.lastHandledId}`,
			);
		}
		this.lastHandledId = checkpointId;
	}

	notify(): void {
		const pending = this.pendingCheckpointId;
		if (pending === undefined || this.waiters.size === 0) {
			return;
		}
		for (const waiter of this.waiters) waiter.resolve(pending);
	}

	close(error: unknown): void {
		if (this.closed) {
			return;
		}
		this.closed = true;
		this.coordinator.remove(this);
		for (const waiter of this.waiters) waiter.reject(error);
	}
}

function observeRejection<T>(promise: Promise<T>): Promise<T> {
	void promise.catch(() => {});
	return promise;
}

export function checkpointTriggersFromContext(
	context: object,
): CheckpointTriggerCoordinator | undefined {
	return (
		context as {
			readonly [checkpointTriggerContext]?: CheckpointTriggerCoordinator;
		}
	)[checkpointTriggerContext];
}

export function attachCheckpointTriggers<T extends object>(
	context: T,
	coordinator: CheckpointTriggerCoordinator,
): T {
	return Object.assign(context, { [checkpointTriggerContext]: coordinator });
}
