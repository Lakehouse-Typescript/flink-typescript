import { setImmediate } from "node:timers";

/** Reads between checks of how long the job has held the event loop. */
const READS_PER_CLOCK_CHECK = 128;
/** Bounds work even when a large batch completes within the time slice. */
const CLOCK_CHECKS_PER_SLICE = 512;
/**
 * How long a sink keeps reading before it lets timers and I/O run. Records
 * move between operators through promise callbacks alone, so without this a
 * job whose source never waits would starve every timer: periodic
 * checkpoints, cancellation, processing-time timers, and heartbeats.
 */
const EVENT_LOOP_SLICE_MS = 5;

/**
 * Tells a sink when to give the event loop a turn. Every pipeline is pulled
 * by its sinks, and the exchanges between operators are bounded, so while a
 * sink waits the whole pipeline upstream of it does too.
 */
export class EventLoopSlicer {
	private readsUntilClockCheck = READS_PER_CLOCK_CHECK;
	private clockChecksRemaining = CLOCK_CHECKS_PER_SLICE;
	private sliceStart = performance.now();

	/** Counts one read, and returns whether the slice has run out. */
	due(): boolean {
		if (--this.readsUntilClockCheck > 0) return false;
		this.readsUntilClockCheck = READS_PER_CLOCK_CHECK;
		return (
			--this.clockChecksRemaining <= 0 ||
			performance.now() - this.sliceStart >= EVENT_LOOP_SLICE_MS
		);
	}

	/** Waits for one macrotask, then starts a new slice. */
	yield(): Promise<void> {
		return new Promise<void>((resolve) => setImmediate(resolve)).then(() => {
			this.sliceStart = performance.now();
			this.readsUntilClockCheck = READS_PER_CLOCK_CHECK;
			this.clockChecksRemaining = CLOCK_CHECKS_PER_SLICE;
		});
	}
}
