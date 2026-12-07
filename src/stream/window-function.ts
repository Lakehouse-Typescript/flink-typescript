import type {
	KeyedStateContext,
	ManagedStateContext,
} from "./managed-state.js";
import type { MaybePromise, TimeWindow } from "./types.js";
import type { OutputTag } from "./types.js";
import type { StreamCollector } from "./keyed-process-function.js";

export interface ProcessWindowContext<K> {
	window(): TimeWindow;
	currentProcessingTime(): number;
	currentWatermark(): number;
	windowState(): ManagedStateContext;
	globalState(): KeyedStateContext<K>;
	output<T>(tag: OutputTag<T>, value: T): void;
}

export interface ProcessWindowFunction<IN, OUT, KEY> {
	open?(runtimeContext: KeyedStateContext<KEY>): MaybePromise<void>;
	process(
		key: KEY,
		context: ProcessWindowContext<KEY>,
		elements: Iterable<IN>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	clear?(context: ProcessWindowContext<KEY>): MaybePromise<void>;
	close?(): MaybePromise<void>;
}
