import type {
	KeyedStateContext,
	ManagedStateContext,
} from "./managed-state.js";
import type { MaybePromise, TimeWindow } from "./types.js";
import type { OutputTag } from "./types.js";
import type { StreamCollector } from "./keyed-process-function.js";

/** The window, time, and state a {@link ProcessWindowFunction} call sees. */
export interface ProcessWindowContext<K> {
	/** Returns the window being fired or cleared. */
	window(): TimeWindow;
	/** Returns the current time, from `Date.now()`. */
	currentProcessingTime(): number;
	/** Returns the operator's event-time watermark when the window fired or was cleared. */
	currentWatermark(): number;
	/**
	 * Returns state scoped to this key and window. The runtime clears it when
	 * the window is removed.
	 */
	windowState(): ManagedStateContext;
	/** Returns state scoped to this key, shared by all its windows. */
	globalState(): KeyedStateContext<K>;
	/** Emits `value` to the side output `tag`, with the timestamp `window.end - 1`. */
	output<T>(tag: OutputTag<T>, value: T): void;
}

/**
 * Processes the records of a fired window, for `process()` on a windowed
 * stream, or the incremental result of `reduce()` or `aggregate()` when it
 * is given as their processor. Above parallelism 1, pass a factory so each
 * subtask gets its own instance.
 */
export interface ProcessWindowFunction<IN, OUT, KEY> {
	/**
	 * Called when the window operator starts, before it reads input. The
	 * context gives keyed state and the operator's metric group.
	 */
	open?(runtimeContext: KeyedStateContext<KEY>): MaybePromise<void>;
	/**
	 * Called each time a window fires, with its key and its records, or the
	 * single incremental result when used with `reduce()` or `aggregate()`.
	 * Collected values default to the timestamp `window.end - 1`.
	 */
	process(
		key: KEY,
		context: ProcessWindowContext<KEY>,
		elements: Iterable<IN>,
		output: StreamCollector<OUT>,
	): MaybePromise<void>;
	/**
	 * Called when the runtime removes a window, after its last firing, before
	 * it releases the window's state. It can emit only side outputs.
	 */
	clear?(context: ProcessWindowContext<KEY>): MaybePromise<void>;
	/** Called when the operator closes, if `open()` was called. */
	close?(): MaybePromise<void>;
}

/** Checks processors at the graph boundary and values returned by factories. */
export function validateProcessWindowFunction(value: unknown): void {
	if (
		typeof value !== "object" ||
		value === null ||
		typeof (value as { process?: unknown }).process !== "function"
	) {
		throw new TypeError(
			"Window processor must be an object with process() or a factory returning one",
		);
	}
	for (const method of ["open", "clear", "close"] as const) {
		const callback = (value as Record<string, unknown>)[method];
		if (callback !== undefined && typeof callback !== "function") {
			throw new TypeError(`Window processor ${method} must be a function`);
		}
	}
}
