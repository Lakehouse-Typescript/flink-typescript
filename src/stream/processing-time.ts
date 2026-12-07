export class ProcessingTimeTimerScheduler {
	private timeout: ReturnType<typeof setTimeout> | undefined;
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
				this.timeout = undefined;
				resolve();
			};
			this.schedule();
		}).finally(() => {
			this.waiting = undefined;
			this.resolveWaiter = undefined;
			this.timeout = undefined;
			this.waiterResolved = false;
		});
		return this.waiting;
	}

	update(): void {
		if (!this.resolveWaiter || this.waiterResolved || this.closed) return;
		if (this.timeout !== undefined) clearTimeout(this.timeout);
		this.timeout = undefined;
		this.schedule();
	}

	close(): void {
		this.closed = true;
		if (this.timeout !== undefined) clearTimeout(this.timeout);
		this.timeout = undefined;
		this.resolveWaiter?.();
	}

	private schedule(): void {
		const resolve = this.resolveWaiter;
		if (!resolve || this.waiterResolved || this.closed) return;
		const nextTimestamp = this.getNextTimestamp();
		if (nextTimestamp === Number.POSITIVE_INFINITY) return;
		const delay = Math.max(0, nextTimestamp - Date.now());
		const boundedDelay = Math.min(delay, 2_147_483_647);
		this.timeout = setTimeout(() => {
			this.timeout = undefined;
			if (Date.now() >= nextTimestamp) {
				resolve();
			} else {
				this.schedule();
			}
		}, boundedDelay);
	}
}
