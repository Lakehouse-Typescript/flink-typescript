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
	private closed = false;
	private failure: unknown;

	constructor(
		lastCompletedCheckpointId: bigint,
		private readonly intervalMs: number,
		private readonly onRequest?: (checkpointId: bigint) => void,
	) {
		this.lastCompletedCheckpointId = lastCompletedCheckpointId;
		this.nextCheckpointId = lastCompletedCheckpointId + 1n;
	}

	start(): void {
		if (this.timer !== undefined || this.closed) {
			return;
		}
		this.timer = setInterval(() => {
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
		this.onRequest?.(checkpointId);
		return checkpointId;
	}

	trigger(checkpointId: bigint): void {
		if (this.closed) {
			throw (
				this.failure ?? new Error("Checkpoint trigger coordinator is closed")
			);
		}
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
			this.lastCompletedCheckpointId = checkpointId;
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
	}

	private activate(checkpointId: bigint): void {
		this.activeCheckpointId = checkpointId;
		for (const reader of this.readers) reader.notify();
	}

	private async notifyCheckpointListeners(
		method: keyof CheckpointLifecycleListener,
		checkpointId: bigint,
	): Promise<void> {
		const listeners = [...this.checkpointListeners.keys()];
		const results = await Promise.allSettled(
			listeners.map((listener) => listener[method]?.(checkpointId)),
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
