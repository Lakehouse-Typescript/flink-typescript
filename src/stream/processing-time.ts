import { ObservedInput } from "./observed-input.js";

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

/** What `ProcessingTimerRace.next()` resolves with when the timer wins. */
export interface ProcessingTimerEvent {
	readonly kind: "timer";
}

const processingTimerEvent: ProcessingTimerEvent = Object.freeze({
	kind: "timer",
});

/**
 * Races each input read against an operator's next processing-time timer.
 *
 * `Promise.race()` adds a reaction to every promise it is given on every
 * call. A timer wait can stay pending for the whole job, so racing it once
 * per record kept one closure per record alive. This class attaches one
 * reaction to each timer wait and hands the timer to the read waiting at
 * the time, or to the next read when none is.
 */
export class ProcessingTimerRace {
	private armed = false;
	private fired = false;
	private waiter: (() => void) | undefined;
	private input: Promise<unknown> | undefined;
	private observed: ObservedInput<unknown> | undefined;

	constructor(private readonly scheduler: ProcessingTimeTimerScheduler) {}

	/**
	 * Resolves with the input's result, or with the timer event when the
	 * next timer is due first. Like `Promise.race()`, an input that already
	 * settled wins over a timer that is already due. Without an input, waits
	 * for the timer alone.
	 */
	next<T>(input?: Promise<T>): Promise<T | ProcessingTimerEvent> {
		if (input && input !== this.input) {
			this.input = input;
			this.observed = new ObservedInput<unknown>(input);
		}
		this.arm();
		return new Promise<T | ProcessingTimerEvent>((resolve, reject) => {
			let settled = false;
			let unsubscribe = () => {};
			const fire = () => {
				if (settled) return;
				settled = true;
				unsubscribe();
				this.fired = false;
				this.armed = false;
				resolve(processingTimerEvent);
			};
			if (input) {
				unsubscribe = this.observed!.listen((outcome) => {
					if (settled) return;
					settled = true;
					if (this.waiter === fire) this.waiter = undefined;
					if (outcome.ok) resolve(outcome.value as T);
					else reject(outcome.error);
				});
			}
			if (settled) return;
			if (this.fired) void Promise.resolve().then(fire);
			else this.waiter = fire;
		});
	}

	private arm(): void {
		if (this.armed) return;
		this.armed = true;
		void this.scheduler.waitUntilDue().then(() => {
			this.fired = true;
			const waiter = this.waiter;
			this.waiter = undefined;
			waiter?.();
		});
	}
}
