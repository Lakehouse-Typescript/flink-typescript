import {
	awaitWithAbort,
	closeAsyncIteratorWithoutWaiting,
	trackDetachedCleanup,
} from "./async-iterable.js";
import { copyProducerSubtask } from "./producer-subtask.js";
import { copyRoutedKey } from "./routed-key.js";
import type { MaybePromise } from "./types.js";
import { isPromiseLike } from "./types.js";

const readersFinished = Symbol("All broadcast readers finished");

interface QueueReader<T> {
	resolve(result: IteratorResult<T>): void;
	reject(error: unknown): void;
}

class AsyncQueue<T> implements AsyncIterator<T> {
	private readonly values: T[] = [];
	private readonly readers: QueueReader<T>[] = [];
	private readonly writers: (() => void)[] = [];
	closed = false;
	private failed = false;
	private failure: unknown;

	constructor(private readonly capacity: number) {}

	/**
	 * Adds a value at once when the queue has room, or returns a promise that
	 * adds it once the queue has room.
	 */
	push(value: T): Promise<void> | undefined {
		if (this.isFull()) return this.pushWhenReady(value);
		this.add(value);
		return undefined;
	}

	private async pushWhenReady(value: T): Promise<void> {
		while (this.isFull()) {
			await new Promise<void>((resolve) => this.writers.push(resolve));
		}
		this.add(value);
	}

	private isFull(): boolean {
		return (
			!this.closed &&
			this.values.length >= this.capacity &&
			this.readers.length === 0
		);
	}

	private add(value: T): void {
		if (this.closed) {
			return;
		}
		const reader = this.readers.shift();
		if (reader) {
			reader.resolve({ value, done: false });
		} else {
			this.values.push(value);
		}
	}

	next(): Promise<IteratorResult<T>> {
		const hasValue = this.values.length > 0;
		const value = this.values.shift();
		if (hasValue) {
			this.writers.shift()?.();
			return Promise.resolve({ value: value as T, done: false });
		}
		if (this.closed) {
			return this.failed
				? Promise.reject(this.failure)
				: Promise.resolve({ value: undefined, done: true });
		}
		return new Promise((resolve, reject) => {
			this.readers.push({ resolve, reject });
		});
	}

	close(
		failure?: unknown,
		discard = false,
		failed = failure !== undefined,
	): void {
		if (discard) {
			this.values.length = 0;
		}
		if (this.closed) return;
		this.closed = true;
		this.failed = failed;
		this.failure = failure;
		for (const reader of this.readers.splice(0)) {
			if (!failed) {
				reader.resolve({ value: undefined, done: true });
			} else {
				reader.reject(failure);
			}
		}
		for (const wake of this.writers.splice(0)) {
			wake();
		}
	}
}

export class AsyncBroadcast<T> {
	private readonly queues: AsyncQueue<T>[] = [];
	private readonly reads = new AbortController();
	private returned = 0;
	private producer: Promise<void> | undefined;
	private readonly onAbort: () => void;

	constructor(
		private readonly input: AsyncIterable<T>,
		private readonly subscribersExpected: number,
		private readonly signal: AbortSignal,
		private readonly queueCapacity = 16,
	) {
		if (!Number.isSafeInteger(subscribersExpected) || subscribersExpected < 1) {
			throw new RangeError("A stream node must have at least one consumer");
		}
		if (!Number.isSafeInteger(queueCapacity) || queueCapacity < 1) {
			throw new RangeError("A broadcast queue needs a positive capacity");
		}
		this.onAbort = () => {
			const reason = signal.reason ?? new Error("Stream execution aborted");
			this.reads.abort(reason);
			for (const queue of this.queues) {
				queue.close(reason, true);
			}
		};
		if (signal.aborted) {
			this.onAbort();
		} else {
			signal.addEventListener("abort", this.onAbort, { once: true });
		}
	}

	subscribe(): AsyncIterable<T> {
		if (this.queues.length >= this.subscribersExpected) {
			throw new Error(
				"The stream node has more consumers than its execution plan",
			);
		}
		const queue = new AsyncQueue<T>(this.queueCapacity);
		if (this.reads.signal.aborted) queue.close(this.reads.signal.reason, true);
		this.queues.push(queue);
		if (this.queues.length === this.subscribersExpected) {
			this.producer = this.produce();
			this.producer.catch(() => {});
			trackDetachedCleanup(this.producer);
		}

		let returned = false;
		return {
			[Symbol.asyncIterator]: () => ({
				next: async () => {
					if (returned) return { value: undefined, done: true };
					// The queue can close while other consumers are still joining.
					return queue.next();
				},
				return: async () => {
					if (!returned) {
						returned = true;
						queue.close(undefined, true);
						if (++this.returned === this.subscribersExpected) {
							this.reads.abort(readersFinished);
						}
					}
					return { value: undefined, done: true };
				},
			}),
		};
	}

	async finish(): Promise<void> {
		await this.producer;
	}

	/**
	 * Gives every consumer its own copy of a record, as consumers may change
	 * records in place; the last consumer gets the record itself. Returns the
	 * pushes that wait for a full queue, if any.
	 */
	private pushToAll(value: T): Promise<void>[] | undefined {
		const queues = this.queues;
		const last = queues.length - 1;
		let waiting: Promise<void>[] | undefined;
		for (let index = 0; index <= last; index += 1) {
			const queue = queues[index]!;
			if (queue.closed) continue;
			const pushed = queue.push(
				index === last ? value : cloneStreamElement(value),
			);
			if (pushed) {
				waiting ??= [];
				waiting.push(pushed);
			}
		}
		return waiting;
	}

	private async produce(): Promise<void> {
		let failure: unknown;
		let failed = false;
		let iterator: AsyncIterator<T> | undefined;
		try {
			this.reads.signal.throwIfAborted();
			iterator = this.input[Symbol.asyncIterator]();
			while (true) {
				// Upstream watches the job signal. Readers can finish independently.
				const result = await readWithAbort(iterator, this.reads.signal, false);
				if (result.done) break;
				const pushes = this.pushToAll(result.value);
				if (pushes) await Promise.all(pushes);
			}
		} catch (error) {
			if (iterator) closeAsyncIteratorWithoutWaiting(iterator);
			// The last reader leaving is an ordinary end of the broadcast.
			failed = error !== readersFinished;
			if (failed) failure = error;
		} finally {
			for (const queue of this.queues) {
				queue.close(failure, false, failed);
			}
			this.signal.removeEventListener("abort", this.onAbort);
		}
		if (failed) {
			throw failure;
		}
	}
}

/**
 * Reads the next input value, or stops early when the signal aborts. Unlike
 * `withAbort`, it observes a read that aborted the signal while it started.
 */
export async function readWithAbort<T>(
	iterator: AsyncIterator<T>,
	signal: AbortSignal,
	abortSafe: boolean,
): Promise<IteratorResult<T>> {
	signal.throwIfAborted();
	const next: MaybePromise<IteratorResult<T>> = iterator.next();
	if (abortSafe || !isPromiseLike(next)) return next;
	if (signal.aborted) {
		// The read aborted the signal itself, so nothing else awaits it.
		Promise.resolve(next).catch(() => {});
		throw signal.reason;
	}
	return awaitWithAbort(next, signal);
}

function cloneStreamElement<T>(element: T): T {
	if (element === null || typeof element !== "object" || "kind" in element) {
		return element;
	}
	const clone = (
		isPlainRecord(element)
			? { ...element }
			: Object.create(
					Object.getPrototypeOf(element),
					Object.getOwnPropertyDescriptors(element),
				)
	) as T & object;
	// Forward partitioning routes by the producer subtask, so the copy keeps it.
	copyProducerSubtask(element, clone);
	copyRoutedKey(element, clone);
	return clone;
}

/**
 * Whether a spread copies an element exactly: a plain object whose own
 * properties are string-keyed data properties that are writable, enumerable
 * and configurable. Copying property descriptors costs far more than a spread.
 */
function isPlainRecord(element: object): boolean {
	if (Object.getPrototypeOf(element) !== Object.prototype) return false;
	for (const key of Reflect.ownKeys(element)) {
		if (typeof key === "symbol") return false;
		const descriptor = Reflect.getOwnPropertyDescriptor(element, key)!;
		if (
			!descriptor.writable ||
			!descriptor.enumerable ||
			!descriptor.configurable
		) {
			return false;
		}
	}
	return true;
}
