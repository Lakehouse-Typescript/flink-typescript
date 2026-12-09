import type { MaybePromise } from "./types.js";

/**
 * Aggregates the records of a window incrementally, for `aggregate()` on a
 * windowed stream. Time windows keep one accumulator per window and key,
 * which checkpoints save, so it must be a value `structuredClone` can copy.
 * Count windows keep the records instead and build a new accumulator each
 * time they emit. Every method may return a promise.
 */
export interface AggregateFunction<IN, ACC, OUT> {
	/** Return a new, empty accumulator for a window. */
	createAccumulator(): MaybePromise<ACC>;
	/**
	 * Add `value` to `accumulator` and return the updated accumulator, which
	 * replaces the previous one.
	 */
	add(value: IN, accumulator: ACC): MaybePromise<ACC>;
	/**
	 * Return the window's result from its accumulator when the window fires.
	 * The runtime emits a copy of the result.
	 */
	getResult(accumulator: ACC): MaybePromise<OUT>;
	/**
	 * Combine the accumulators of two windows that merge into one, such as
	 * session windows, and return the combined accumulator. Count windows
	 * do not call it.
	 */
	merge(previous: ACC, current: ACC): MaybePromise<ACC>;
}
