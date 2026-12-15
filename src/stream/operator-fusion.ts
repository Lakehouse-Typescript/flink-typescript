// Operator fusion: runs a chain of one-input operators that share a
// parallelism as one stream, so records pass between them without a queue.

import {
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_RECORDS_ONLY,
	readStreamIteratorNext,
} from "./async-iterable.js";
import { EventLoopSlicer } from "./event-loop-slicer.js";
import type { StreamFastNextIterator } from "./async-iterable.js";
import type { StreamNode } from "./graph.js";
import {
	createOperatorIoMetrics,
	operatorMetricGroup,
	subtaskMetricGroup,
} from "./metrics.js";
import type { StreamElement, StreamRecord, SourceContext } from "./types.js";
import { isPromiseLike } from "./types.js";

export class FusedRecordStream
	implements AsyncIterable<StreamElement<unknown>>
{
	/** The stages of each opened iterator, to tell which one is stuck. */
	readonly openedStages: (readonly FusedStage[])[] = [];

	constructor(
		readonly input: AsyncIterable<StreamElement<unknown>>,
		readonly stages: readonly StreamNode[],
		private readonly context: SourceContext,
	) {}

	[Symbol.asyncIterator](): FusedRecordIterator {
		const stages = this.stages.map((node) => fusedStage(node, this.context));
		this.openedStages.push(stages);
		return fusedRecordIterator(this.input[Symbol.asyncIterator](), stages);
	}
}

type FusedRecordIterator = AsyncIterator<StreamElement<unknown>> &
	StreamFastNextIterator<StreamElement<unknown>>;

/** One operator of a fused chain, with its context and I/O metrics. */
interface FusedStage {
	readonly node: StreamNode;
	readonly processElement: NonNullable<StreamNode["processElement"]>;
	readonly processElementInPlace?: StreamNode["processElementInPlace"];
	readonly processElementInPlaceSync: boolean;
	readonly processRecordSync?: StreamNode["processRecordSync"];
	readonly context: SourceContext;
	readonly metrics: ReturnType<typeof createOperatorIoMetrics>;
	/** The latest asynchronous call into the operator. */
	pendingCall: unknown;
}

type FusedResult =
	| StreamElement<unknown>
	| undefined
	| PromiseLike<StreamElement<unknown> | undefined>;

type FusedTransform = (element: StreamElement<unknown>) => FusedResult;

function fusedStage(node: StreamNode, context: SourceContext): FusedStage {
	const operatorContext: SourceContext = {
		...context,
		...(node.maxParallelism !== undefined && {
			maxParallelism: node.maxParallelism,
		}),
		metricGroup: operatorMetricGroup(context.metricGroup, node.id, node.name),
	};
	return {
		node,
		processElement: node.processElement!,
		...(node.processElementInPlace && {
			processElementInPlace: node.processElementInPlace,
		}),
		processElementInPlaceSync: node.processElementInPlaceSync === true,
		...(node.processRecordSync && {
			processRecordSync: node.processRecordSync,
		}),
		context: operatorContext,
		metrics: createOperatorIoMetrics(
			subtaskMetricGroup(operatorContext.metricGroup, 0),
			1,
		),
		pendingCall: undefined,
	};
}

/**
 * Runs an element through the stages from `start` on. It stays synchronous
 * until a stage returns a promise.
 */
function processFusedStages(
	stages: readonly FusedStage[],
	element: StreamElement<unknown>,
	start: number,
): FusedResult {
	let current: StreamElement<unknown> | undefined = element;
	for (let index = start; index < stages.length; index += 1) {
		const stage = stages[index]!;
		if (current === undefined) return undefined;
		if ("kind" in current) stage.metrics.recordInput(current);
		else stage.metrics.recordRecordInput();
		if (stage.processElementInPlace && !("kind" in current)) {
			const record = current as StreamRecord<unknown>;
			const processed = stage.processElementInPlace(record, stage.context);
			if (stage.processElementInPlaceSync) {
				stage.metrics.recordRecordOutput();
				continue;
			}
			if (isPromiseLike(processed)) {
				stage.pendingCall = processed;
				return Promise.resolve(processed).then(() => {
					stage.metrics.recordRecordOutput();
					return processFusedStages(stages, record, index + 1);
				});
			}
			stage.metrics.recordRecordOutput();
			continue;
		}
		const processed = stage.processElement(current, stage.context);
		if (isPromiseLike(processed)) {
			stage.pendingCall = processed;
			return Promise.resolve(processed).then((next) => {
				if (next === undefined) return undefined;
				if ("kind" in next) stage.metrics.recordOutput(next);
				else stage.metrics.recordRecordOutput();
				return processFusedStages(stages, next, index + 1);
			});
		}
		current = processed;
		if (current === undefined) return undefined;
		if ("kind" in current) stage.metrics.recordOutput(current);
		else stage.metrics.recordRecordOutput();
	}
	return current;
}

function fusedTransform(
	stages: readonly FusedStage[],
	synchronousRecordStages: boolean,
): FusedTransform {
	const processFirst = stages[0]?.processElementInPlace;
	const processSecond = stages[1]?.processElementInPlace;
	if (
		stages.length === 2 &&
		!synchronousRecordStages &&
		processFirst &&
		processSecond
	) {
		return twoInPlaceStagesTransform(stages, processFirst, processSecond);
	}
	return (element) => processFusedStages(stages, element, 0);
}

/** A shortcut for the common chain of two stages that update records in place. */
function twoInPlaceStagesTransform(
	stages: readonly FusedStage[],
	processFirst: NonNullable<FusedStage["processElementInPlace"]>,
	processSecond: NonNullable<FusedStage["processElementInPlace"]>,
): FusedTransform {
	const first = stages[0]!;
	const second = stages[1]!;
	const finishSecond = (record: StreamRecord<unknown>): FusedResult => {
		second.metrics.recordRecordInput();
		const secondResult = processSecond(record, second.context);
		if (isPromiseLike(secondResult)) {
			second.pendingCall = secondResult;
			return Promise.resolve(secondResult).then(() => {
				second.metrics.recordRecordOutput();
				return record;
			});
		}
		second.metrics.recordRecordOutput();
		return record;
	};
	return (element) => {
		if ("kind" in element) return processFusedStages(stages, element, 0);
		const record = element as StreamRecord<unknown>;
		first.metrics.recordRecordInput();
		const firstResult = processFirst(record, first.context);
		if (isPromiseLike(firstResult)) {
			first.pendingCall = firstResult;
			return Promise.resolve(firstResult).then(() => {
				first.metrics.recordRecordOutput();
				return finishSecond(record);
			});
		}
		first.metrics.recordRecordOutput();
		return finishSecond(record);
	};
}

/** Runs a record through stages with synchronous record handlers. */
function processSynchronousRecordStages(
	stages: readonly FusedStage[],
	input: StreamRecord<unknown>,
): StreamRecord<unknown> | undefined {
	let record = input;
	for (const stage of stages) {
		stage.metrics.recordRecordInput();
		if (stage.processElementInPlaceSync) {
			stage.processElementInPlace!(record, stage.context);
		} else {
			const next = stage.processRecordSync!(record, stage.context);
			if (next === undefined) return undefined;
			record = next;
		}
		stage.metrics.recordRecordOutput();
	}
	return record;
}

function fusedDone(value?: unknown): IteratorResult<StreamElement<unknown>> {
	return { value: value as StreamElement<unknown> | undefined, done: true };
}

function fusedYield(
	value: StreamElement<unknown>,
): IteratorResult<StreamElement<unknown>> {
	return { value, done: false };
}

type FusedNextResult =
	| IteratorResult<StreamElement<unknown>>
	| Promise<IteratorResult<StreamElement<unknown>>>;

/**
 * Turns a transformed element into the result for `next()`: a dropped element
 * reads on, and an unchanged one reuses the upstream result.
 */
function fusedNextResult(
	processed: FusedResult,
	result: IteratorYieldResult<StreamElement<unknown>>,
	next: () => FusedNextResult,
	fail: (error: unknown) => Promise<IteratorResult<StreamElement<unknown>>>,
): FusedNextResult {
	if (isPromiseLike(processed)) {
		return Promise.resolve(processed).then(
			(value) =>
				value === undefined
					? next()
					: value === result.value
						? result
						: fusedYield(value),
			fail,
		);
	}
	if (processed === undefined) return next();
	return processed === result.value ? result : fusedYield(processed);
}

/**
 * Pulls elements from `upstream` and runs them through the fused stages. It
 * supports the fast synchronous read path when upstream does.
 */
function fusedRecordIterator(
	upstream: AsyncIterator<StreamElement<unknown>>,
	stages: readonly FusedStage[],
): FusedRecordIterator {
	const synchronousRecordStages = canProcessRecordSynchronously(stages);
	const transform = fusedTransform(stages, synchronousRecordStages);
	const upstreamFastNext = (upstream as FusedRecordIterator)[STREAM_FAST_NEXT];
	const upstreamRecordsOnly = () =>
		(upstream as FusedRecordIterator)[STREAM_FAST_NEXT_RECORDS_ONLY] === true;
	const slicer = new EventLoopSlicer();
	let yieldDue = false;
	let completed = false;
	let fastRecordsOnly = false;
	let pendingFastResult:
		| PromiseLike<StreamElement<unknown> | undefined>
		| undefined;
	let pendingFastInput: StreamElement<unknown> | undefined;
	const close = async (): Promise<void> => {
		try {
			await upstream.return?.();
		} catch {
			// Keep the original stream result.
		}
	};
	const fail = (
		error: unknown,
	): Promise<IteratorResult<StreamElement<unknown>>> => {
		completed = true;
		return close().then(() => {
			throw error;
		});
	};
	const consumeAsync = (
		result: IteratorResult<StreamElement<unknown>>,
	): FusedNextResult => {
		if (result.done) {
			completed = true;
			return fusedDone();
		}
		let processed: FusedResult;
		try {
			processed = transform(result.value);
		} catch (error) {
			return fail(error);
		}
		return fusedNextResult(processed, result, next, fail);
	};
	const next = (): FusedNextResult => {
		if (completed) return fusedDone();
		if (yieldDue) {
			yieldDue = false;
			return slicer.yield().then(next);
		}
		if (slicer.due()) return slicer.yield().then(next);
		if (pendingFastResult) {
			const pending = pendingFastResult;
			const input = pendingFastInput;
			pendingFastResult = undefined;
			pendingFastInput = undefined;
			return Promise.resolve(pending).then(
				(value) =>
					value === undefined
						? next()
						: fusedYield(value === input ? input! : value),
				fail,
			);
		}
		try {
			while (true) {
				const result = readStreamIteratorNext(upstream);
				if (isPromiseLike(result)) {
					return Promise.resolve(result).then(consumeAsync, fail);
				}
				if (result.done) {
					completed = true;
					return fusedDone();
				}
				if (slicer.due()) {
					return slicer.yield().then(() => consumeAsync(result));
				}
				let processed: FusedResult;
				try {
					processed = transform(result.value);
				} catch (error) {
					return fail(error);
				}
				if (processed === undefined) continue;
				return fusedNextResult(processed, result, next, fail);
			}
		} catch (error) {
			return fail(error);
		}
	};
	const fastNext = (signal?: AbortSignal) => {
		if (completed) return STREAM_FAST_NEXT_DONE;
		if (pendingFastResult || !upstreamFastNext) return undefined;
		try {
			while (true) {
				const element = upstreamFastNext(signal);
				if (element === STREAM_FAST_NEXT_DONE) {
					completed = true;
					return STREAM_FAST_NEXT_DONE;
				}
				if (element === undefined) return undefined;
				if (!fastRecordsOnly && upstreamRecordsOnly()) {
					fastRecordsOnly = true;
				}
				const processed =
					fastRecordsOnly && synchronousRecordStages
						? processSynchronousRecordStages(
								stages,
								element as StreamRecord<unknown>,
							)
						: transform(element);
				if (isPromiseLike(processed)) {
					pendingFastInput = element;
					pendingFastResult = Promise.resolve(processed);
					void Promise.resolve(pendingFastResult).catch(() => {});
					return undefined;
				}
				if (processed !== undefined) return processed;
				if (slicer.due()) {
					yieldDue = true;
					return undefined;
				}
			}
		} catch (error) {
			void fail(error).catch(() => {});
			throw error;
		}
	};
	const finish = async (): Promise<void> => {
		if (!completed) {
			completed = true;
			await close();
		}
	};
	return createFusedIterator(
		stages,
		upstreamRecordsOnly,
		next,
		fastNext,
		finish,
	);
}

function createFusedIterator(
	stages: readonly FusedStage[],
	upstreamRecordsOnly: () => boolean,
	next: () => FusedNextResult,
	fastNext: NonNullable<FusedRecordIterator[typeof STREAM_FAST_NEXT]>,
	finish: () => Promise<void>,
): FusedRecordIterator {
	return {
		next: next as AsyncIterator<StreamElement<unknown>>["next"],
		get [STREAM_FAST_NEXT_RECORDS_ONLY]() {
			return (
				stages.every(
					(stage) =>
						stage.processElementInPlace !== undefined ||
						stage.processRecordSync !== undefined,
				) && upstreamRecordsOnly()
			);
		},
		[STREAM_FAST_NEXT]: fastNext,
		async return(value?: unknown) {
			await finish();
			return fusedDone(value);
		},
		async throw(error?: unknown) {
			await finish();
			throw error;
		},
	};
}

function canProcessRecordSynchronously(stages: readonly FusedStage[]): boolean {
	return (
		stages.length > 0 &&
		stages.every(
			(stage) =>
				stage.processElementInPlaceSync ||
				stage.processRecordSync !== undefined,
		)
	);
}
