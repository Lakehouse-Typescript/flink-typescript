import type { MaybePromise } from "./types.js";

export interface AggregateFunction<IN, ACC, OUT> {
	createAccumulator(): MaybePromise<ACC>;
	add(value: IN, accumulator: ACC): MaybePromise<ACC>;
	getResult(accumulator: ACC): MaybePromise<OUT>;
	merge(previous: ACC, current: ACC): MaybePromise<ACC>;
}
