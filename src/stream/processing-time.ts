export class ProcessingTimeTimerScheduler {
	private timeout: ReturnType<typeof setTimeout> | undefined;
	/** Deadline the pending timeout was armed for. */
	private scheduledAt = Number.POSITIVE_INFINITY;
	private resolveWaiter: (() => void) | undefined;
	private waiting: Promise<void> | undefined;
	private closed = false;
	private waiterResolved = false;

	constructor(private readonly getNextTimestamp: () => number) {}

	waitUntilDue(): Promise<void> {
		if (this.closed) return Promise.resolve();
		if (this.waiting) return this.waiting;
		this.waiting = new Promise<void>((resolve) => {
			this.waiterResolved = false;
			this.resolveWaiter = () => {
				if (this.waiterResolved) return;
				this.waiterResolved = true;
				this.clearTimer();
				resolve();
			};
			this.schedule(this.getNextTimestamp());
		}).finally(() => {
			this.waiting = undefined;
			this.resolveWaiter = undefined;
			this.clearTimer();
			this.waiterResolved = false;
		});
		return this.waiting;
	}

	/**
	 * Re-arms the timer only when the earliest deadline moved before the one the
	 * pending timeout was armed for. A later or removed deadline keeps the
	 * existing timeout; its callback re-reads the deadline and re-arms.
	 */
	update(): void {
		if (!this.resolveWaiter || this.waiterResolved || this.closed) return;
		const nextTimestamp = this.getNextTimestamp();
		if (this.timeout !== undefined && nextTimestamp >= this.scheduledAt) return;
		this.clearTimer();
		this.schedule(nextTimestamp);
	}

	close(): void {
		this.closed = true;
		this.clearTimer();
		this.resolveWaiter?.();
	}

	private clearTimer(): void {
		if (this.timeout !== undefined) clearTimeout(this.timeout);
		this.timeout = undefined;
		this.scheduledAt = Number.POSITIVE_INFINITY;
	}

	private schedule(nextTimestamp: number): void {
		const resolve = this.resolveWaiter;
		if (!resolve || this.waiterResolved || this.closed) return;
		if (nextTimestamp === Number.POSITIVE_INFINITY) return;
		const delay = Math.max(0, nextTimestamp - Date.now());
		const boundedDelay = Math.min(delay, 2_147_483_647);
		this.scheduledAt = nextTimestamp;
		this.timeout = setTimeout(() => {
			this.timeout = undefined;
			this.scheduledAt = Number.POSITIVE_INFINITY;
			const dueAt = this.getNextTimestamp();
			if (Date.now() >= dueAt) {
				resolve();
			} else {
				this.schedule(dueAt);
			}
		}, boundedDelay);
	}
}
