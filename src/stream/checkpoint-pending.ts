import { isDeepStrictEqual } from "node:util";
import type { StreamCheckpointBarrier } from "./types.js";

/** A captured collection that can be read once without building a full map. */
export interface CheckpointStreamSection {
	readonly entries: Map<string, unknown>;
	read(): AsyncIterable<readonly [string, unknown]>;
	close(): void;
}

export interface CheckpointStreamPlan<T> {
	readonly template: T;
	readonly sections: readonly CheckpointStreamSection[];
}

const streamingSignals = new WeakSet<AbortSignal>();

/** Enables streaming only for executions whose storage can consume it. */
export function enableCheckpointStreaming(signal: AbortSignal): void {
	streamingSignals.add(signal);
}

/** State being copied at a barrier. The copy is captured before it is returned. */
export class PendingCheckpointState<T> {
	private materialized: Promise<T> | undefined;
	private replay: Promise<CheckpointStreamPlan<T>> | undefined;
	private taken = false;

	constructor(
		result: Promise<T> | undefined,
		readonly stream?: CheckpointStreamPlan<T>,
	) {
		this.materialized = result;
		// A downstream consumer may reach the barrier after the copy fails.
		if (result) void result.catch(() => {});
	}

	get result(): Promise<T> {
		if (this.taken && !this.replay)
			return Promise.reject(
				new Error("Checkpoint stream was already consumed"),
			);
		if (!this.materialized) {
			this.materialized = this.taken
				? this.replay!.then(materializeCheckpointStream)
				: materializeCheckpointStream(this.stream!);
			void this.materialized.catch(() => {});
		}
		return this.materialized;
	}

	/** Supplies a replayable copy when a captured stream is transferred. */
	provideReplayStream(replay: Promise<CheckpointStreamPlan<T>>): void {
		if (!this.taken || this.replay)
			throw new Error("Checkpoint stream cannot be replayed");
		this.replay = replay;
		void replay.catch(() => {});
	}

	takeStream(): CheckpointStreamPlan<T> | undefined {
		if (this.materialized || this.taken || !this.stream) return undefined;
		this.taken = true;
		return this.stream;
	}

	get availableStream(): CheckpointStreamPlan<T> | undefined {
		return this.materialized || this.taken ? undefined : this.stream;
	}

	close(): void {
		for (const section of this.stream?.sections ?? []) section.close();
	}
}

async function materializeCheckpointStream<T>(
	plan: CheckpointStreamPlan<T>,
): Promise<T> {
	try {
		for (const section of plan.sections) {
			for await (const [key, value] of section.read())
				section.entries.set(key, value);
		}
		return plan.template;
	} finally {
		for (const section of plan.sections) section.close();
	}
}

interface CheckpointStateBackend<T> {
	readonly supportsBatchedSnapshots: boolean;
	snapshot(): T;
	snapshotAsync(signal?: AbortSignal): Promise<T>;
	captureStreamedSnapshot?(
		signal?: AbortSignal,
	): CheckpointStreamPlan<T> | undefined;
}

export function captureCheckpointState<T>(
	backend: CheckpointStateBackend<T>,
	signal?: AbortSignal,
): T | PendingCheckpointState<T> {
	signal?.throwIfAborted();
	const stream =
		signal && streamingSignals.has(signal)
			? backend.captureStreamedSnapshot?.(signal)
			: undefined;
	if (stream) return new PendingCheckpointState(undefined, stream);
	return backend.supportsBatchedSnapshots
		? new PendingCheckpointState(backend.snapshotAsync(signal))
		: backend.snapshot();
}

export function mapCheckpointState<T, U>(
	state: T | PendingCheckpointState<T>,
	map: (value: T) => U,
): U | PendingCheckpointState<U> {
	if (!(state instanceof PendingCheckpointState)) return map(state);
	if (state.availableStream) {
		return new PendingCheckpointState(undefined, {
			template: map(state.availableStream.template),
			sections: state.availableStream.sections,
		});
	}
	return new PendingCheckpointState(state.result.then(map));
}

/** Combines state captured at the same barrier, preserving synchronous captures. */
export function combineCheckpointStates<T, U, V>(
	left: T | PendingCheckpointState<T>,
	right: U | PendingCheckpointState<U>,
	combine: (left: T, right: U) => V,
): V | PendingCheckpointState<V> {
	if (
		!(left instanceof PendingCheckpointState) &&
		!(right instanceof PendingCheckpointState)
	)
		return combine(left, right);
	const a =
		left instanceof PendingCheckpointState ? left.availableStream : undefined;
	const b =
		right instanceof PendingCheckpointState ? right.availableStream : undefined;
	if (
		(a || b) &&
		(!(left instanceof PendingCheckpointState) || a) &&
		(!(right instanceof PendingCheckpointState) || b)
	) {
		return new PendingCheckpointState(undefined, {
			template: combine(
				a ? a.template : (left as T),
				b ? b.template : (right as U),
			),
			sections: [...(a?.sections ?? []), ...(b?.sections ?? [])],
		});
	}
	return new PendingCheckpointState(
		Promise.all([
			left instanceof PendingCheckpointState ? left.result : left,
			right instanceof PendingCheckpointState ? right.result : right,
		]).then(([a, b]) => combine(a, b)),
	);
}

/** The keys of a barrier's states that no later barrier replaces. */
export function finalStateKeys(
	barrier: StreamCheckpointBarrier,
): ReadonlySet<string> {
	return barrier.isTerminal
		? new Set(barrier.states.keys())
		: (barrier.finalStateKeys ?? new Set());
}

/** What a barrier merged from `barriers` says about the end of its tasks. */
export function mergedBarrierEnd(barriers: Iterable<StreamCheckpointBarrier>): {
	readonly isTerminal?: true;
	// Spelled out because published types leave the internal field out.
	readonly finalStateKeys?: ReadonlySet<string>;
} {
	const all = [...barriers];
	if (all.length > 0 && all.every((barrier) => barrier.isTerminal))
		return { isTerminal: true };
	const keys = new Set(all.flatMap((barrier) => [...finalStateKeys(barrier)]));
	return keys.size > 0 ? { finalStateKeys: keys } : {};
}

export function closeCheckpointStreams(states: Iterable<unknown>): void {
	for (const state of states)
		if (state instanceof PendingCheckpointState) state.close();
}

/** Compare duplicate states when both copies are available. */
export function mergeCheckpointState(
	left: unknown,
	right: unknown,
	conflict: string,
): unknown {
	if (Object.is(left, right)) return left;
	const compare = (a: unknown, b: unknown) => {
		if (!isDeepStrictEqual(a, b)) throw new Error(conflict);
		return b;
	};
	if (
		left instanceof PendingCheckpointState ||
		right instanceof PendingCheckpointState
	) {
		return new PendingCheckpointState(
			Promise.all([
				left instanceof PendingCheckpointState ? left.result : left,
				right instanceof PendingCheckpointState ? right.result : right,
			]).then(([a, b]) => compare(a, b)),
		);
	}
	return compare(left, right);
}

export function hasPendingCheckpointState(
	barrier: StreamCheckpointBarrier,
): boolean {
	for (const state of barrier.states.values()) {
		if (state instanceof PendingCheckpointState) return true;
	}
	return false;
}

export function hasCheckpointStream(states: Iterable<unknown>): boolean {
	for (const state of states) {
		if (state instanceof PendingCheckpointState && state.stream) return true;
	}
	return false;
}

/** Resolve copies before exposing a barrier to a sink or a remote worker. */
export async function materializeCheckpointBarrier(
	barrier: StreamCheckpointBarrier,
): Promise<StreamCheckpointBarrier> {
	if (!hasPendingCheckpointState(barrier)) return barrier;
	// Start ordinary copies together, but read streamed states one at a time.
	// Each stream may hold a part buffer while it is being materialized.
	const copies = new Map<string, Promise<unknown>>();
	try {
		for (const [key, state] of barrier.states) {
			if (state instanceof PendingCheckpointState && !state.stream)
				copies.set(key, state.result);
		}
		// Surface copy failures before opening any stream.
		await Promise.all(copies.values());
		const states = new Map<string, unknown>();
		for (const [key, state] of barrier.states) {
			states.set(
				key,
				state instanceof PendingCheckpointState
					? await (copies.get(key) ?? state.result)
					: state,
			);
		}
		return { ...barrier, states };
	} catch (error) {
		for (const state of barrier.states.values()) {
			if (state instanceof PendingCheckpointState && state.availableStream)
				state.close();
		}
		throw error;
	}
}
