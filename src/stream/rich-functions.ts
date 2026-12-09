import type {
	MaybePromise,
	SourceContext,
	StreamElement,
	StreamFlatMap,
	StreamPredicate,
	StreamRecord,
	StreamTransform,
} from "./types.js";
import { isStreamControlElement } from "./types.js";
import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import type {
	KeyedStateContext,
	OperatorStateContext,
} from "./managed-state.js";
import { OperatorStateBackend } from "./managed-state.js";
import {
	rescaleOperatorState,
	UnsupportedOperatorStateRedistributionError,
} from "./managed-state.js";
import { MetricRegistry } from "./metrics.js";
import { subtaskMetricGroup } from "./metrics.js";
import type { MetricGroup } from "./metrics.js";
import type {
	ListStateDescriptor,
	MapStateDescriptor,
	ValueStateDescriptor,
} from "./managed-state.js";

/** Job and operator details shared by rich function runtime contexts. */
export interface RuntimeContextInfo {
	readonly jobName: string;
	readonly executionId: string;
	readonly operatorId: number;
	readonly operatorName: string;
	readonly subtaskIndex?: number;
	readonly signal: AbortSignal;
	readonly checkpointingEnabled: boolean;
	readonly checkpointIntervalMs?: number;
	getMetricGroup(): MetricGroup;
}

/** Runtime context of a rich function on a DataStream: state is operator state. */
export interface OperatorRuntimeContext
	extends RuntimeContextInfo,
		OperatorStateContext {}

/**
 * Runtime context of a rich function on a KeyedStream. Value, list, and map
 * state handles read and write the state of the current record's key, and
 * savepoint rescaling moves that state with its key group.
 */
export interface KeyedRuntimeContext<K = unknown>
	extends RuntimeContextInfo,
		KeyedStateContext<K> {}

export interface RichFunction {
	open?(context: OperatorRuntimeContext): MaybePromise<void>;
	close?(): MaybePromise<void>;
	/**
	 * Redistribute state snapshots when built-in operator-state rules do not
	 * cover the state kinds used by this function. This hook is called once
	 * before restored subtasks open.
	 */
	rescaleState?(
		oldParallelism: number,
		newParallelism: number,
		states: ReadonlyMap<number | undefined, unknown>,
		context: SourceContext,
	): MaybePromise<ReadonlyMap<number | undefined, unknown>>;
}

export interface RichMapFunction<T, U> extends RichFunction {
	map: StreamTransform<T, U>;
}

export interface RichFlatMapFunction<T, U> extends RichFunction {
	flatMap: StreamFlatMap<T, U>;
}

export interface RichFilterFunction<T> extends RichFunction {
	filter: StreamPredicate<T>;
}

/** Lifecycle hooks of a rich function on a KeyedStream. */
export interface KeyedRichFunction<K = unknown> {
	open?(context: KeyedRuntimeContext<K>): MaybePromise<void>;
	close?(): MaybePromise<void>;
}

export interface KeyedRichMapFunction<K, T, U> extends KeyedRichFunction<K> {
	map: StreamTransform<T, U>;
}

export interface KeyedRichFlatMapFunction<K, T, U>
	extends KeyedRichFunction<K> {
	flatMap: StreamFlatMap<T, U>;
}

export interface KeyedRichFilterFunction<K, T> extends KeyedRichFunction<K> {
	filter: StreamPredicate<T>;
}

export async function rescaleRichOperatorState(
	createFunction: () => RichFunction,
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
	context: SourceContext,
): Promise<ReadonlyMap<number | undefined, unknown>> {
	try {
		return rescaleOperatorState(states, oldParallelism, newParallelism);
	} catch (error) {
		if (!(error instanceof UnsupportedOperatorStateRedistributionError)) {
			throw error;
		}
		const operator = createFunction();
		if (!operator.rescaleState) {
			throw error;
		}
		return await operator.rescaleState(
			oldParallelism,
			newParallelism,
			states,
			context,
		);
	}
}

function createRuntimeContextInfo(
	context: SourceContext,
	operatorId: number,
	operatorName: string,
): RuntimeContextInfo {
	const operatorMetricGroup =
		context.metricGroup ??
		new MetricRegistry().rootGroup.addGroup(
			`operator-${operatorId}-${operatorName}`,
		);
	const metricGroup = subtaskMetricGroup(
		operatorMetricGroup,
		context.subtaskIndex,
	);
	return {
		jobName: context.jobName,
		executionId: context.executionId,
		operatorId,
		operatorName,
		...(context.subtaskIndex !== undefined && {
			subtaskIndex: context.subtaskIndex,
		}),
		signal: context.signal,
		checkpointingEnabled: context.checkpointingEnabled ?? false,
		...(context.checkpointIntervalMs !== undefined && {
			checkpointIntervalMs: context.checkpointIntervalMs,
		}),
		getMetricGroup: () => metricGroup,
	};
}

export function createKeyedRuntimeContext<K>(
	context: SourceContext,
	operatorId: number,
	operatorName: string,
	stateBackend: KeyedStateContext<K>,
): KeyedRuntimeContext<K> {
	return {
		...createRuntimeContextInfo(context, operatorId, operatorName),
		getState: <TState>(descriptor: ValueStateDescriptor<TState>) =>
			stateBackend.getState(descriptor),
		getListState: <TState>(descriptor: ListStateDescriptor<TState>) =>
			stateBackend.getListState(descriptor),
		getMapState: <TKey, TValue>(descriptor: MapStateDescriptor<TKey, TValue>) =>
			stateBackend.getMapState(descriptor),
	};
}

export function createOperatorRuntimeContext(
	context: SourceContext,
	operatorId: number,
	operatorName: string,
	stateBackend: OperatorStateBackend,
): OperatorRuntimeContext {
	return {
		...createRuntimeContextInfo(context, operatorId, operatorName),
		getState: <TState>(descriptor: ValueStateDescriptor<TState>) =>
			stateBackend.getState(descriptor),
		getListState: <TState>(descriptor: ListStateDescriptor<TState>) =>
			stateBackend.getListState(descriptor),
		getUnionListState: <TState>(descriptor: ListStateDescriptor<TState>) =>
			stateBackend.getUnionListState(descriptor),
		getMapState: <TKey, TValue>(descriptor: MapStateDescriptor<TKey, TValue>) =>
			stateBackend.getMapState(descriptor),
	};
}

export function richOperatorTransform<T, U, F extends RichFunction>(
	createFunction: () => F,
	getOperatorId: () => number,
	operatorName: string,
	transformRecord: (
		operator: F,
		record: StreamRecord<T>,
	) => AsyncIterable<StreamElement<U>>,
): (
	input: AsyncIterable<StreamElement<T>>,
	context: SourceContext,
) => AsyncIterable<StreamElement<U>> {
	return async function* (input, context) {
		context.signal.throwIfAborted();
		const operatorId = getOperatorId();
		const stateKey = checkpointStateKey(
			"operator",
			operatorId,
			context.subtaskIndex,
		);
		const stateBackend = new OperatorStateBackend(
			context.restoredState.get(stateKey),
			context.createStateValueStorage?.(
				operatorId,
				context.subtaskIndex,
				"operator-state",
			),
		);
		const operator = createFunction();
		let opened = false;
		let failing = false;
		try {
			opened = true;
			await operator.open?.(
				createOperatorRuntimeContext(
					context,
					operatorId,
					operatorName,
					stateBackend,
				),
			);
			for await (const element of input) {
				context.signal.throwIfAborted();
				if ("kind" in element && element.kind === "checkpoint") {
					yield withCheckpointState(element, stateKey, stateBackend.snapshot());
					continue;
				}
				if (isStreamControlElement(element)) {
					yield element;
					continue;
				}
				for await (const output of transformRecord(operator, element)) {
					yield output;
				}
			}
		} catch (error) {
			failing = true;
			throw error;
		} finally {
			if (opened) {
				await closeUserFunction(() => operator.close?.(), failing);
			}
		}
	};
}

/**
 * Throws when parallel subtasks would share one user function instance,
 * which happens when a parallel operator gets an instance instead of a
 * factory.
 */
export function rejectSharedParallelInstance(
	context: SourceContext,
	usesSharedInstance: boolean,
	functionKind: string,
): void {
	if (
		usesSharedInstance &&
		context.subtaskIndex !== undefined &&
		context.operatorParallelism !== 1
	) {
		throw new Error(
			`Parallel ${functionKind} functions must be created by a factory`,
		);
	}
}

/**
 * Closes a user function. When the operator is already failing, for example
 * because open() threw, that failure stays the reported error even if close()
 * throws too.
 */
export async function closeUserFunction(
	close: () => unknown,
	failing: boolean,
): Promise<void> {
	try {
		await close();
	} catch (error) {
		if (!failing) throw error;
	}
}
