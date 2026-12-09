import type {
	StreamExecutionEnvironment,
	StreamExecutionResult,
} from "./execution-environment.js";
import type { StreamNodeStateRescaler } from "./graph.js";
import { transformAsyncIterable } from "./async-iterable.js";
import type {
	MaybePromise,
	SourceContext,
	SinkContext,
	StreamElement,
	StreamFlatMap,
	StreamPredicate,
	StreamRecord,
	StreamSink,
	StreamSinkFactory,
	OutputTag,
	StreamTransform,
} from "./types.js";
import {
	asyncWaitTransform,
	rescaleAsyncWaitState,
	validateAsyncWaitOptions,
} from "./async-io.js";
import type { AsyncFunction, AsyncWaitOptions } from "./async-io.js";
import {
	isStreamCheckpointBarrier,
	isStreamControlElement,
	isStreamSideOutput,
	isStreamWatermark,
	isStreamWatermarkStatus,
	isPromiseLike,
} from "./types.js";
import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import {
	keyedProcessTransform,
	keyedRichOperatorTransform,
	rescaleKeyedProcessState as rescaleKeyedProcessSnapshots,
} from "./keyed-process-function.js";
import type { KeyedProcessFunction } from "./keyed-process-function.js";
import {
	type AnyMapStateDescriptor,
	keyedValueToken,
	MapStateDescriptor,
} from "./managed-state.js";
import {
	defaultMaxParallelism,
	FLINK_KEY_GROUP_HASH_ALGORITHM,
	keyPartitionForToken,
	readRoutedKey,
	validateParallelism,
} from "./local-exchange.js";
import type { StreamEdgePartitioner } from "./local-exchange.js";
import type {
	KeyedRichFilterFunction,
	KeyedRichFlatMapFunction,
	KeyedRichFunction,
	KeyedRichMapFunction,
	RichFilterFunction,
	RichFlatMapFunction,
	RichMapFunction,
} from "./rich-functions.js";
import {
	rescaleRichOperatorState,
	richOperatorTransform,
} from "./rich-functions.js";
import type { WatermarkStrategy } from "./watermarks.js";
import {
	generateSplitAwareWatermarks,
	rescaleWatermarkGeneratorState,
} from "./source-watermarks.js";
import { IntervalJoinedStreams } from "./interval-join.js";
import { CoGroupedStreams, JoinedStreams } from "./window-join.js";
import { processFunctionTransform } from "./process-function.js";
import type { ProcessFunction } from "./process-function.js";
import { PatternStream, createPatternProcessFunction } from "./cep.js";
import type { Pattern } from "./cep.js";

import {
	compareKeyedComparableValues,
	copyAggregateResult,
	keyedComparableValue,
	numericAggregateValue,
	recordElement,
	sessionWindowAssigner,
	timestampMilliseconds,
	validateSlidingWindow,
	validateWindow,
} from "./window-runtime.js";
import {
	BroadcastConnectedStreams,
	ConnectedStreams,
	KeyedBroadcastConnectedStreams,
} from "./connected-streams.js";
export {
	BroadcastConnectedStreams,
	ConnectedStreams,
	KeyedBroadcastConnectedStreams,
	KeyedConnectedStreams,
} from "./connected-streams.js";

import type { KeyedComparableValue } from "./window-runtime.js";

import { CountWindowedStream, TimeWindowedStream } from "./windowed-stream.js";
import { parallelKeyedOperator } from "./parallel-keyed-operator.js";
import { rescaleKeyedReduceState } from "./state-rescaling.js";
export { parallelKeyedOperator };
export {
	rescaleKeyedCountWindowState,
	rescaleKeyedReduceState,
	rescaleWindowState,
} from "./state-rescaling.js";
export { CountWindowedStream, TimeWindowedStream } from "./windowed-stream.js";

/**
 * Extracts an event timestamp from a record. `previousTimestamp` is the
 * timestamp the record already carries, such as one set by its source, or
 * `undefined` when it has none.
 */
export type TimestampAssigner<T> = (
	value: T,
	previousTimestamp: number | undefined,
) => MaybePromise<number | Date>;

export class DataStream<T> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		/** @internal */ readonly environment: StreamExecutionEnvironment,
		/** @internal */ readonly nodeId: number,
		/** @internal */ readonly inputPartitioner?: StreamEdgePartitioner,
		/** @internal */ readonly parallelismTargets: readonly number[] = [],
	) {}

	setParallelism(parallelism: number): this {
		for (const nodeId of new Set(this.parallelismTargets)) {
			if (nodeId !== this.nodeId) {
				this.environment.setNodeParallelism(nodeId, parallelism);
			}
		}
		this.environment.setNodeParallelism(this.nodeId, parallelism);
		return this;
	}

	setMaxParallelism(maxParallelism: number): this {
		this.environment.setNodeMaxParallelism(this.nodeId, maxParallelism);
		return this;
	}

	uid(uid: string): this {
		this.environment.setNodeUid(this.nodeId, uid);
		return this;
	}

	rebalance(): DataStream<T> {
		return this.withInputPartitioner({ kind: "rebalance" });
	}

	shuffle(): DataStream<T> {
		return this.withInputPartitioner({ kind: "shuffle" });
	}

	rescale(): DataStream<T> {
		return this.withInputPartitioner({ kind: "rescale" });
	}

	forward(): DataStream<T> {
		return this.withInputPartitioner({ kind: "forward" });
	}

	global(): DataStream<T> {
		return this.withInputPartitioner({ kind: "global" });
	}

	broadcast(): DataStream<T>;
	broadcast(
		...stateDescriptors: readonly AnyMapStateDescriptor[]
	): BroadcastStream<T>;
	broadcast(
		...stateDescriptors: readonly AnyMapStateDescriptor[]
	): DataStream<T> | BroadcastStream<T> {
		if (stateDescriptors.length === 0) {
			return this.withInputPartitioner({ kind: "broadcast" });
		}
		const names = new Set<string>();
		for (const descriptor of stateDescriptors) {
			if (!(descriptor instanceof MapStateDescriptor)) {
				throw new TypeError(
					"Broadcast state descriptors must be MapStateDescriptor instances",
				);
			}
			if (names.has(descriptor.name)) {
				throw new Error(
					`Duplicate broadcast state descriptor ${descriptor.name}`,
				);
			}
			names.add(descriptor.name);
		}
		return new BroadcastStream(this, stateDescriptors);
	}

	connect<U>(stream: BroadcastStream<U>): BroadcastConnectedStreams<T, U>;
	connect<U>(stream: DataStream<U>): ConnectedStreams<T, U>;
	connect<U>(
		stream: DataStream<U>,
	): ConnectedStreams<T, U> | BroadcastConnectedStreams<T, U> {
		if (stream.environment !== this.environment) {
			throw new Error(
				"Connected stream inputs must belong to the same execution environment",
			);
		}
		if (stream instanceof BroadcastStream) {
			return new BroadcastConnectedStreams(this, stream);
		}
		return new ConnectedStreams(this, stream);
	}

	join<U>(stream: DataStream<U>): JoinedStreams<T, U> {
		return new JoinedStreams(this, stream);
	}

	coGroup<U>(stream: DataStream<U>): CoGroupedStreams<T, U> {
		return new CoGroupedStreams(this, stream);
	}

	partitionCustom<K>(
		partitioner: (key: K, numberOfPartitions: number) => MaybePromise<number>,
		keySelector: (value: T) => MaybePromise<K>,
	): DataStream<T> {
		return this.withInputPartitioner({
			kind: "custom",
			selectKey: (value) => keySelector(value as T),
			partition: (key, numberOfPartitions) =>
				partitioner(key as K, numberOfPartitions),
		});
	}

	private withInputPartitioner(
		partitioner: StreamEdgePartitioner,
	): DataStream<T> {
		return new DataStream(this.environment, this.nodeId, partitioner);
	}

	map<U>(mapper: StreamTransform<T, U>, name = "Map"): DataStream<U> {
		const processElement = (
			element: StreamElement<T>,
		): MaybePromise<StreamElement<U>> => {
			if (isStreamControlElement(element)) return element as StreamElement<U>;
			const mapped = mapper(element.value);
			const createRecord = (value: U) => recordElement({ ...element, value });
			return isPromiseLike(mapped)
				? mapped.then(createRecord)
				: createRecord(mapped);
		};
		const processElementInPlace = (
			element: StreamRecord<T>,
		): MaybePromise<void> => {
			const mapped = mapper(element.value);
			const assign = (value: U): void => {
				(element as { value: unknown }).value = value;
			};
			return isPromiseLike(mapped) ? mapped.then(assign) : assign(mapped);
		};
		const nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			(input) => transformAsyncIterable(input, processElement),
			{
				parallelizable: true,
				inputPartitioner: this.inputPartitioner,
				processElement,
				processElementInPlace,
			},
		);
		return this.environment.stream<U>(nodeId);
	}

	mapSync<U>(mapper: (value: T) => U, name = "Map"): DataStream<U> {
		const processElement = (element: StreamElement<T>): StreamElement<U> => {
			if (isStreamControlElement(element)) return element as StreamElement<U>;
			return recordElement({ ...element, value: mapper(element.value) });
		};
		const processElementInPlace = (element: StreamRecord<T>): void => {
			(element as { value: unknown }).value = mapper(element.value);
		};
		const nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			(input) => transformAsyncIterable(input, processElement),
			{
				parallelizable: true,
				inputPartitioner: this.inputPartitioner,
				processElement,
				processElementInPlace,
				processElementInPlaceSync: true,
			},
		);
		return this.environment.stream<U>(nodeId);
	}

	mapRich<U>(
		createFunction: () => RichMapFunction<T, U>,
		name = "Rich Map",
	): DataStream<U> {
		let nodeId = 0;
		nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			richOperatorTransform(
				createFunction,
				() => nodeId,
				name,
				async function* (operator, element) {
					yield recordElement({
						...element,
						value: await operator.map(element.value),
					});
				},
			),
			{
				parallelizable: true,
				rescaleState: (states, oldParallelism, newParallelism, context) =>
					rescaleRichOperatorState(
						createFunction,
						states,
						oldParallelism,
						newParallelism,
						context,
					),
				inputPartitioner: this.inputPartitioner,
			},
		);
		return this.environment.stream<U>(nodeId);
	}

	flatMap<U>(mapper: StreamFlatMap<T, U>, name = "Flat Map"): DataStream<U> {
		const nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			async function* (input) {
				for await (const element of input) {
					if (isStreamControlElement(element)) {
						yield element;
						continue;
					}
					const mapped = mapper(element.value);
					const values = isPromiseLike(mapped) ? await mapped : mapped;
					for await (const value of values) {
						yield recordElement({ ...element, value });
					}
				}
			},
			{ parallelizable: true, inputPartitioner: this.inputPartitioner },
		);
		return this.environment.stream<U>(nodeId);
	}

	flatMapRich<U>(
		createFunction: () => RichFlatMapFunction<T, U>,
		name = "Rich Flat Map",
	): DataStream<U> {
		let nodeId = 0;
		nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			richOperatorTransform(
				createFunction,
				() => nodeId,
				name,
				async function* (operator, element) {
					const values = await operator.flatMap(element.value);
					for await (const value of values) {
						yield recordElement({ ...element, value });
					}
				},
			),
			{
				parallelizable: true,
				rescaleState: (states, oldParallelism, newParallelism, context) =>
					rescaleRichOperatorState(
						createFunction,
						states,
						oldParallelism,
						newParallelism,
						context,
					),
				inputPartitioner: this.inputPartitioner,
			},
		);
		return this.environment.stream<U>(nodeId);
	}

	filter(predicate: StreamPredicate<T>, name = "Filter"): DataStream<T> {
		const nodeId = this.environment.addTransform<T, T>(
			this.nodeId,
			name,
			(input) =>
				transformAsyncIterable(input, (element) => {
					if (isStreamControlElement(element)) return element;
					const accepted = predicate(element.value);
					if (isPromiseLike(accepted)) {
						return Promise.resolve(accepted).then((shouldEmit) =>
							shouldEmit ? element : undefined,
						);
					}
					return accepted ? element : undefined;
				}),
			{ parallelizable: true, inputPartitioner: this.inputPartitioner },
		);
		return this.environment.stream<T>(nodeId);
	}

	asyncWait<U>(
		asyncFunction: AsyncFunction<T, U>,
		options: AsyncWaitOptions<U>,
		name?: string,
	): DataStream<U>;
	asyncWait<U>(
		createAsyncFunction: () => AsyncFunction<T, U>,
		options: AsyncWaitOptions<U>,
		name?: string,
	): DataStream<U>;
	asyncWait<U>(
		asyncFunctionOrFactory: AsyncFunction<T, U> | (() => AsyncFunction<T, U>),
		options: AsyncWaitOptions<U>,
		name = "Async Wait",
	): DataStream<U> {
		validateAsyncWaitOptions(options);
		const isFactory = typeof asyncFunctionOrFactory === "function";
		const createFunction = isFactory
			? (asyncFunctionOrFactory as () => AsyncFunction<T, U>)
			: () => asyncFunctionOrFactory as AsyncFunction<T, U>;
		let nodeId = 0;
		nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			asyncWaitTransform(
				createFunction,
				() => nodeId,
				name,
				{ ...options },
				!isFactory,
			),
			{
				parallelizable: true,
				rescaleState: (
					states,
					oldParallelism,
					newParallelism,
					context,
					_oldMax,
					newMax,
					_oldHash,
					newHash,
				) =>
					rescaleAsyncWaitState<T>(
						createFunction,
						states,
						oldParallelism,
						newParallelism,
						context,
						undefined,
						newMax ?? newParallelism,
						newHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
					),
				inputPartitioner: this.inputPartitioner,
			},
		);
		return this.environment.stream<U>(nodeId);
	}

	filterRich(
		createFunction: () => RichFilterFunction<T>,
		name = "Rich Filter",
	): DataStream<T> {
		let nodeId = 0;
		nodeId = this.environment.addTransform<T, T>(
			this.nodeId,
			name,
			richOperatorTransform(
				createFunction,
				() => nodeId,
				name,
				async function* (operator, element) {
					if (await operator.filter(element.value)) {
						yield element;
					}
				},
			),
			{
				parallelizable: true,
				rescaleState: (
					states,
					oldParallelism,
					newParallelism,
					context,
					_oldMax,
					_newMax,
					_oldHash,
					_newHash,
				) =>
					rescaleRichOperatorState(
						createFunction,
						states,
						oldParallelism,
						newParallelism,
						context,
					),
				inputPartitioner: this.inputPartitioner,
			},
		);
		return this.environment.stream<T>(nodeId);
	}

	process<OUT>(
		processor: ProcessFunction<T, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		createProcessor: () => ProcessFunction<T, OUT>,
		name?: string,
	): DataStream<OUT>;
	process<OUT>(
		processorOrFactory:
			| ProcessFunction<T, OUT>
			| (() => ProcessFunction<T, OUT>),
		name = "Process Function",
	): DataStream<OUT> {
		const isFactory = typeof processorOrFactory === "function";
		const createProcessor = () =>
			isFactory
				? (processorOrFactory as () => ProcessFunction<T, OUT>)()
				: (processorOrFactory as ProcessFunction<T, OUT>);
		let nodeId = 0;
		nodeId = this.environment.addTransform<T, OUT>(
			this.nodeId,
			name,
			processFunctionTransform(createProcessor, () => nodeId, name, !isFactory),
			{
				parallelizable: true,
				rescaleState: (
					states,
					oldParallelism,
					newParallelism,
					context,
					_oldMax,
					_newMax,
					_oldHash,
					_newHash,
				) =>
					rescaleRichOperatorState(
						createProcessor,
						states,
						oldParallelism,
						newParallelism,
						context,
					),
				inputPartitioner: this.inputPartitioner,
				sideOutputMode: "emit",
			},
		);
		return this.environment.stream<OUT>(nodeId);
	}

	assignTimestamps(
		assigner: TimestampAssigner<T>,
		name = "Timestamp Assigner",
	): DataStream<T> {
		const processElement = (
			element: StreamElement<T>,
		): MaybePromise<StreamElement<T>> => {
			if (isStreamControlElement(element)) return element;
			const assigned = assigner(element.value, element.timestamp);
			const assign = (value: number | Date) =>
				recordElement({
					...element,
					timestamp: timestampMilliseconds(value),
				});
			return isPromiseLike(assigned) ? assigned.then(assign) : assign(assigned);
		};
		const processElementInPlace = (
			element: StreamRecord<T>,
		): MaybePromise<void> => {
			const assigned = assigner(element.value, element.timestamp);
			const assign = (value: number | Date): void => {
				(element as { timestamp: number | undefined }).timestamp =
					timestampMilliseconds(value);
			};
			return isPromiseLike(assigned) ? assigned.then(assign) : assign(assigned);
		};
		const nodeId = this.environment.addTransform<T, T>(
			this.nodeId,
			name,
			(input) => transformAsyncIterable(input, processElement),
			{
				parallelizable: true,
				inputPartitioner: this.inputPartitioner,
				processElement,
				processElementInPlace,
			},
		);
		return this.eventTimeStream(nodeId);
	}

	assignTimestampsSync(
		assigner: (
			value: T,
			previousTimestamp: number | undefined,
		) => number | Date,
		name = "Timestamp Assigner",
	): DataStream<T> {
		const processElement = (element: StreamElement<T>): StreamElement<T> => {
			if (isStreamControlElement(element)) return element;
			return recordElement({
				...element,
				timestamp: timestampMilliseconds(
					assigner(element.value, element.timestamp),
				),
			});
		};
		const processElementInPlace = (element: StreamRecord<T>): void => {
			(element as { timestamp: number | undefined }).timestamp =
				timestampMilliseconds(assigner(element.value, element.timestamp));
		};
		const nodeId = this.environment.addTransform<T, T>(
			this.nodeId,
			name,
			(input) => transformAsyncIterable(input, processElement),
			{
				parallelizable: true,
				inputPartitioner: this.inputPartitioner,
				processElement,
				processElementInPlace,
				processElementInPlaceSync: true,
			},
		);
		return this.eventTimeStream(nodeId);
	}

	withWatermarks(
		strategy: WatermarkStrategy<T>,
		name = "Watermark Generator",
	): DataStream<T> {
		let nodeId = 0;
		nodeId = this.environment.addTransform<T, T>(
			this.nodeId,
			name,
			(input, context) =>
				generateSplitAwareWatermarks(input, context, strategy, nodeId),
			{
				parallelizable: true,
				rescaleState: rescaleWatermarkGeneratorState,
				inputPartitioner: this.inputPartitioner,
				watermarkAlignment: strategy.watermarkAlignment,
			},
		);
		return this.eventTimeStream(nodeId);
	}

	assignTimestampsAndWatermarks(
		assigner: TimestampAssigner<T>,
		strategy: WatermarkStrategy<T>,
		name = "Timestamps and Watermarks",
	): DataStream<T> {
		return this.assignTimestamps(
			assigner,
			`${name} Timestamp Assigner`,
		).withWatermarks(strategy, `${name} Generator`);
	}

	/**
	 * Timestamp assigners and watermark generators that follow each other form
	 * one event-time chain, which also holds the source when the strategy was
	 * given to `fromSource`. `setParallelism` on the chain's last stream sets
	 * every node in it, so each generator reads one upstream partition in order
	 * over forward edges, as Flink's chained timestamps-and-watermarks operator
	 * does. A generator at another parallelism than its assigner would read
	 * merged partitions, let the fastest one advance its watermark, and make
	 * the slower partitions' records late.
	 *
	 * A stream in a chain lists every node of the chain, itself included.
	 */
	private eventTimeStream(nodeId: number): DataStream<T> {
		return this.environment.stream<T>(nodeId, [
			...this.parallelismTargets,
			nodeId,
		]);
	}

	keyBy<K>(selector: (value: T) => MaybePromise<K>): KeyedStream<K, T> {
		return new KeyedStream(this, selector);
	}

	keyBySync<K>(selector: (value: T) => K): KeyedStream<K, T> {
		return new KeyedStream(this, selector);
	}

	match(pattern: Pattern<T>, name?: string): PatternStream<T> {
		return this.keyBySync(() => 0).match(pattern, name);
	}

	windowTumbling(
		sizeMs: number,
		offsetMs = 0,
	): TimeWindowedStream<undefined, T> {
		validateWindow(sizeMs, offsetMs);
		return new TimeWindowedStream(this, undefined, sizeMs, offsetMs);
	}

	/** Create one never-firing global window for the whole stream. */
	windowGlobal(): TimeWindowedStream<undefined, T> {
		return new TimeWindowedStream(this, undefined, 0, 0, {
			kind: "global",
			descriptor: "global",
		});
	}

	windowTumblingProcessingTime(
		sizeMs: number,
		offsetMs = 0,
	): TimeWindowedStream<undefined, T> {
		validateWindow(sizeMs, offsetMs);
		return new TimeWindowedStream(
			this,
			undefined,
			sizeMs,
			offsetMs,
			undefined,
			1,
			"processing-time",
		);
	}

	windowSliding(
		sizeMs: number,
		slideMs: number,
		offsetMs = 0,
	): TimeWindowedStream<undefined, T> {
		validateSlidingWindow(sizeMs, slideMs, offsetMs);
		return new TimeWindowedStream(this, undefined, sizeMs, offsetMs, {
			kind: "sliding",
			sizeMs,
			slideMs,
			offsetMs,
			descriptor: `sliding:${sizeMs}:${slideMs}:${offsetMs}`,
		});
	}

	windowSlidingProcessingTime(
		sizeMs: number,
		slideMs: number,
		offsetMs = 0,
	): TimeWindowedStream<undefined, T> {
		validateSlidingWindow(sizeMs, slideMs, offsetMs);
		return new TimeWindowedStream(
			this,
			undefined,
			sizeMs,
			offsetMs,
			{
				kind: "sliding",
				sizeMs,
				slideMs,
				offsetMs,
				descriptor: `sliding:${sizeMs}:${slideMs}:${offsetMs}`,
			},
			1,
			"processing-time",
		);
	}

	windowSession(gapMs: number): TimeWindowedStream<undefined, T>;
	windowSession(
		gapForValue: (value: T) => MaybePromise<number>,
	): TimeWindowedStream<undefined, T>;
	windowSession(
		gap: number | ((value: T) => MaybePromise<number>),
	): TimeWindowedStream<undefined, T> {
		return new TimeWindowedStream(
			this,
			undefined,
			0,
			0,
			sessionWindowAssigner(gap),
		);
	}

	windowSessionProcessingTime(gapMs: number): TimeWindowedStream<undefined, T>;
	windowSessionProcessingTime(
		gapForValue: (value: T) => MaybePromise<number>,
	): TimeWindowedStream<undefined, T>;
	windowSessionProcessingTime(
		gap: number | ((value: T) => MaybePromise<number>),
	): TimeWindowedStream<undefined, T> {
		return new TimeWindowedStream(
			this,
			undefined,
			0,
			0,
			sessionWindowAssigner(gap),
			1,
			"processing-time",
		);
	}

	getSideOutput<U>(tag: OutputTag<U>): DataStream<U> {
		const nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			`Side Output ${tag.id}`,
			async function* (input) {
				for await (const element of input) {
					if (
						isStreamCheckpointBarrier(element) ||
						isStreamWatermark(element) ||
						isStreamWatermarkStatus(element)
					) {
						yield element;
					} else if (isStreamSideOutput(element) && element.tagId === tag.id) {
						yield recordElement({
							value: element.value as U,
							timestamp: element.timestamp,
						});
					}
				}
			},
			{ inputPartitioner: this.inputPartitioner, sideOutputMode: "accept" },
		);
		return this.environment.stream<U>(nodeId);
	}

	union(...others: readonly DataStream<T>[]): DataStream<T> {
		for (const stream of others) {
			if (stream.environment !== this.environment) {
				throw new Error(
					"Union inputs must belong to the same execution environment",
				);
			}
		}
		if (others.length === 0) {
			return this;
		}
		const nodeId = this.environment.addUnion(
			[this.nodeId, ...others.map((stream) => stream.nodeId)],
			"Union",
		);
		return this.environment.stream<T>(nodeId);
	}

	/**
	 * Writes the stream to a sink. Read the sink's value after the job with
	 * {@link DataStreamSink.valueFrom}.
	 */
	sinkTo<TResult>(
		sink: StreamSink<T, TResult>,
		name?: string,
	): DataStreamSink<T, TResult>;
	sinkTo<TResult>(
		sink: StreamSinkFactory<T, TResult>,
		name?: string,
	): DataStreamSink<T, SinkFactoryValue<TResult>>;
	sinkTo<TResult>(
		sink: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
		name?: string,
	): DataStreamSink<T, TResult | SinkFactoryValue<TResult>>;
	sinkTo<TResult>(
		sink: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
		name = sink.name ?? "Sink",
	): DataStreamSink<T, TResult | SinkFactoryValue<TResult>> {
		return this.environment.registerSink(
			this.nodeId,
			sink,
			name,
			this.inputPartitioner,
		);
	}

	forEach(
		consume: (
			value: T,
			timestamp: number | undefined,
			context: SinkContext,
		) => MaybePromise<void>,
		name = "For Each Sink",
	): DataStreamSink<T> {
		return this.sinkTo(
			{
				name,
				async write(records, context) {
					let count = 0;
					for await (const { value, timestamp } of records) {
						context.signal.throwIfAborted();
						await consume(value, timestamp, context);
						count += 1;
					}
					return count;
				},
			},
			name,
		);
	}
}

/**
 * A stream partitioned by key. `PARALLELISM` is the parallelism set with
 * setParallelism(), so windows over the stream accept a shared process
 * function only when it is 1.
 */
export class KeyedStream<K, T, PARALLELISM extends number = 1> {
	private parallelism = 1;

	/** @internal Created by the stream API, not by callers. */
	constructor(
		private readonly input: DataStream<T>,
		private readonly selector: (value: T) => MaybePromise<K>,
	) {}

	keyBy<K2>(
		selector: (value: T) => MaybePromise<K2>,
	): KeyedStream<K2, T, PARALLELISM> {
		return this.input
			.keyBy(selector)
			.setParallelism(this.parallelism as PARALLELISM);
	}

	keyBySync<K2>(selector: (value: T) => K2): KeyedStream<K2, T, PARALLELISM> {
		return new KeyedStream(this.input, selector).setParallelism(
			this.parallelism as PARALLELISM,
		);
	}

	map<U>(mapper: StreamTransform<T, U>, name = "Keyed Map"): DataStream<U> {
		const processElement = (
			element: StreamElement<T>,
		): MaybePromise<StreamElement<U>> => {
			if (isStreamControlElement(element)) return element as StreamElement<U>;
			const mapped = mapper(element.value);
			const createRecord = (value: U) => recordElement({ ...element, value });
			return isPromiseLike(mapped)
				? Promise.resolve(mapped).then(createRecord)
				: createRecord(mapped);
		};
		// Records stay synchronous while the mapper is, as in DataStream.map.
		return this.transform<U>(name, (input) =>
			transformAsyncIterable(input, processElement),
		);
	}

	flatMap<U>(
		mapper: StreamFlatMap<T, U>,
		name = "Keyed Flat Map",
	): DataStream<U> {
		return this.transform<U>(name, async function* (input) {
			for await (const element of input) {
				if (isStreamControlElement(element)) {
					yield element;
					continue;
				}
				const mapped = mapper(element.value);
				const values = isPromiseLike(mapped) ? await mapped : mapped;
				if (!Array.isArray(values)) {
					for await (const value of values) {
						yield recordElement({ ...element, value });
					}
					continue;
				}
				// As `for await` would, but without its awaits for plain values.
				for (const item of values as readonly MaybePromise<U>[]) {
					const value = isPromiseLike(item) ? await item : item;
					yield recordElement({ ...element, value });
				}
			}
		});
	}

	filter(predicate: StreamPredicate<T>, name = "Keyed Filter"): DataStream<T> {
		// Records stay synchronous while the predicate is, as in DataStream.filter.
		return this.transform(name, (input) =>
			transformAsyncIterable(input, (element) => {
				if (isStreamControlElement(element)) return element;
				const accepted = predicate(element.value);
				if (isPromiseLike(accepted)) {
					return Promise.resolve(accepted).then((shouldEmit) =>
						shouldEmit ? element : undefined,
					);
				}
				return accepted ? element : undefined;
			}),
		);
	}

	mapRich<U>(
		createFunction: () => KeyedRichMapFunction<K, T, U>,
		name = "Keyed Rich Map",
	): DataStream<U> {
		return this.richTransform<U, KeyedRichMapFunction<K, T, U>>(
			name,
			createFunction,
			async function* (operator, element) {
				yield recordElement({
					...element,
					value: await operator.map(element.value),
				});
			},
		);
	}

	flatMapRich<U>(
		createFunction: () => KeyedRichFlatMapFunction<K, T, U>,
		name = "Keyed Rich Flat Map",
	): DataStream<U> {
		return this.richTransform<U, KeyedRichFlatMapFunction<K, T, U>>(
			name,
			createFunction,
			async function* (operator, element) {
				const values = await operator.flatMap(element.value);
				for await (const value of values) {
					yield recordElement({ ...element, value });
				}
			},
		);
	}

	filterRich(
		createFunction: () => KeyedRichFilterFunction<K, T>,
		name = "Keyed Rich Filter",
	): DataStream<T> {
		return this.richTransform<T, KeyedRichFilterFunction<K, T>>(
			name,
			createFunction,
			async function* (operator, element) {
				if (await operator.filter(element.value)) yield element;
			},
		);
	}

	/** Runs a rich function whose runtime context exposes keyed state. */
	private richTransform<U, F extends KeyedRichFunction<K>>(
		name: string,
		createFunction: () => F,
		transformRecord: (
			operator: F,
			record: StreamRecord<T>,
		) => AsyncIterable<StreamElement<U>>,
	): DataStream<U> {
		const selector = this.selector;
		return this.transform<U>(
			name,
			(input, context, getOperatorId) =>
				keyedRichOperatorTransform<K, T, U, F>(
					createFunction,
					selector,
					getOperatorId,
					name,
					transformRecord,
				)(input, context),
			rescaleKeyedNodeState,
			true,
		);
	}

	asyncWait<U>(
		asyncFunction: AsyncFunction<T, U>,
		options: AsyncWaitOptions<U>,
		name?: string,
	): DataStream<U>;
	asyncWait<U>(
		createAsyncFunction: () => AsyncFunction<T, U>,
		options: AsyncWaitOptions<U>,
		name?: string,
	): DataStream<U>;
	asyncWait<U>(
		asyncFunctionOrFactory: AsyncFunction<T, U> | (() => AsyncFunction<T, U>),
		options: AsyncWaitOptions<U>,
		name = "Keyed Async Wait",
	): DataStream<U> {
		validateAsyncWaitOptions(options);
		const isFactory = typeof asyncFunctionOrFactory === "function";
		const createFunction = isFactory
			? (asyncFunctionOrFactory as () => AsyncFunction<T, U>)
			: () => asyncFunctionOrFactory as AsyncFunction<T, U>;
		const selector = this.selector;
		return this.transform<U>(
			name,
			(input, context, getOperatorId) =>
				asyncWaitTransform(
					createFunction,
					getOperatorId,
					name,
					{ ...options },
					!isFactory,
				)(input, context),
			(
				states,
				oldParallelism,
				newParallelism,
				context,
				_oldMax,
				newMax,
				_oldHash,
				newHash,
			) =>
				rescaleAsyncWaitState<T>(
					createFunction,
					states,
					oldParallelism,
					newParallelism,
					context,
					async (record, parallelism, maxParallelism, hashAlgorithm) =>
						keyPartitionForToken(
							keyedValueToken(await selector(record.value)),
							parallelism,
							maxParallelism,
							hashAlgorithm,
						),
					newMax ?? newParallelism,
					newHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
				),
			true,
		);
	}

	assignTimestamps(
		assigner: TimestampAssigner<T>,
		name = "Keyed Timestamp Assigner",
	): DataStream<T> {
		return this.transform(name, async function* (input) {
			for await (const element of input) {
				if (isStreamControlElement(element)) {
					yield element;
					continue;
				}
				const assigned = assigner(element.value, element.timestamp);
				const timestamp = timestampMilliseconds(
					isPromiseLike(assigned) ? await assigned : assigned,
				);
				yield recordElement({ ...element, timestamp });
			}
		});
	}

	withWatermarks(
		strategy: WatermarkStrategy<T>,
		name = "Keyed Watermark Generator",
	): DataStream<T> {
		const routed = this.transform<T>(
			"Keyed Watermark Input",
			async function* (input) {
				yield* input;
			},
		);
		return routed
			.withWatermarks(strategy, name)
			.setParallelism(this.parallelism);
	}

	assignTimestampsAndWatermarks(
		assigner: TimestampAssigner<T>,
		strategy: WatermarkStrategy<T>,
		name = "Keyed Timestamps and Watermarks",
	): DataStream<T> {
		return this.assignTimestamps(assigner, `${name} Timestamp Assigner`)
			.withWatermarks(strategy, `${name} Generator`)
			.setParallelism(this.parallelism);
	}

	getSideOutput<U>(tag: OutputTag<U>): DataStream<U> {
		return this.input.getSideOutput(tag);
	}

	union(...others: readonly DataStream<T>[]): DataStream<T> {
		return this.input.union(...others);
	}

	/**
	 * Writes the stream to a sink partitioned by key. Read the sink's value
	 * after the job with {@link DataStreamSink.valueFrom}.
	 */
	sinkTo<TResult>(
		sink: StreamSink<T, TResult>,
		name?: string,
	): DataStreamSink<T, TResult>;
	sinkTo<TResult>(
		sink: StreamSinkFactory<T, TResult>,
		name?: string,
	): DataStreamSink<T, SinkFactoryValue<TResult>>;
	sinkTo<TResult>(
		sink: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
		name?: string,
	): DataStreamSink<T, TResult | SinkFactoryValue<TResult>>;
	sinkTo<TResult>(
		sink: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
		name = sink.name ?? "Keyed Sink",
	): DataStreamSink<T, TResult | SinkFactoryValue<TResult>> {
		return this.input.environment
			.registerSink<T, TResult | SinkFactoryValue<TResult>>(
				this.input.nodeId,
				sink,
				name,
				{
					kind: "keyed",
					selectKey: (value) => this.selector(value as T),
					maxParallelism: defaultMaxParallelism(this.parallelism),
				},
			)
			.setParallelism(this.parallelism);
	}

	forEach(
		consume: (
			value: T,
			timestamp: number | undefined,
			context: SinkContext,
		) => MaybePromise<void>,
		name = "Keyed For Each Sink",
	): DataStreamSink<T> {
		return this.sinkTo(
			{
				name,
				createWriter(context) {
					return {
						async write(records) {
							let count = 0;
							for await (const { value, timestamp } of records) {
								context.signal.throwIfAborted();
								await consume(value, timestamp, context);
								count += 1;
							}
							return count;
						},
					};
				},
			},
			name,
		);
	}

	connect<U>(
		stream: BroadcastStream<U>,
	): KeyedBroadcastConnectedStreams<K, T, U>;
	connect<U>(stream: DataStream<U>): ConnectedStreams<T, U>;
	connect<U>(
		stream: DataStream<U>,
	): ConnectedStreams<T, U> | KeyedBroadcastConnectedStreams<K, T, U> {
		if (stream.environment !== this.input.environment) {
			throw new Error(
				"Connected stream inputs must belong to the same execution environment",
			);
		}
		if (stream instanceof BroadcastStream) {
			return new KeyedBroadcastConnectedStreams(
				this.input,
				stream,
				this.selector,
				this.parallelism,
			);
		}
		return new ConnectedStreams(this.input, stream);
	}

	/**
	 * Sets the parallelism of the keyed operators and windows that follow,
	 * and returns this stream typed with it.
	 */
	setParallelism<NEXT_PARALLELISM extends number>(
		parallelism: NEXT_PARALLELISM,
	): KeyedStream<K, T, NEXT_PARALLELISM> {
		this.parallelism = validateParallelism(parallelism);
		return this as unknown as KeyedStream<K, T, NEXT_PARALLELISM>;
	}

	intervalJoin<IN2>(
		other: KeyedStream<K, IN2>,
	): IntervalJoinedStreams<K, T, IN2> {
		const connected = this.input
			.connect(other.input)
			.keyBy(this.selector, other.selector);
		return new IntervalJoinedStreams(connected);
	}

	join<K2, IN2>(other: KeyedStream<K2, IN2>): JoinedStreams<T, IN2> {
		return new JoinedStreams(this.input, other.input);
	}

	coGroup<K2, IN2>(other: KeyedStream<K2, IN2>): CoGroupedStreams<T, IN2> {
		return new CoGroupedStreams(this.input, other.input);
	}

	reduce(
		reducer: (previous: T, current: T) => MaybePromise<T>,
		name = "Keyed Reduce",
	): DataStream<T> {
		const selector = this.selector;
		const parallelism = this.parallelism;
		let nodeId = 0;
		nodeId = this.input.environment.addTransform<T, T>(
			this.input.nodeId,
			name,
			(input, context) =>
				parallelKeyedOperator(
					input,
					context,
					nodeId,
					parallelism,
					selector,
					(taskInput, subtaskIndex, metrics) => {
						const stateKey = checkpointStateKey(
							"operator",
							nodeId,
							subtaskIndex,
						);
						const restored = context.restoredState.get(stateKey);
						const state =
							restored instanceof Map
								? new Map(restored as Map<string, { key: K; value: T }>)
								: new Map<string, { key: K; value: T }>();
						return transformAsyncIterable(taskInput, (element) => {
							if ("kind" in element) metrics.recordInput(element);
							else metrics.recordRecordInput();
							if (isStreamCheckpointBarrier(element)) {
								return withCheckpointState(element, stateKey, new Map(state));
							}
							if (isStreamSideOutput(element)) return element;
							if (isStreamWatermark(element)) return element;
							if (isStreamWatermarkStatus(element)) return element;

							const routed = readRoutedKey<T, K>(element);
							const selected = routed.found
								? (routed.key as K)
								: selector(element.value);
							const reduceForKey = (key: K) => {
								const token = keyedValueToken(key);
								const previous = state.get(token);
								const reduced = previous
									? reducer(previous.value, element.value)
									: element.value;
								const emit = (value: T) => {
									state.set(token, {
										key: previous ? previous.key : cloneCheckpointState(key),
										value,
									});
									// The state keeps `value`; emit a copy that later stages
									// and later reductions can change independently.
									return recordElement({
										...element,
										value: copyAggregateResult(value),
									});
								};
								return isPromiseLike(reduced)
									? Promise.resolve(reduced).then(emit)
									: emit(reduced);
							};
							return isPromiseLike(selected)
								? Promise.resolve(selected).then(reduceForKey)
								: reduceForKey(selected);
						});
					},
				),
			{
				parallelism,
				rescaleState: (
					states,
					oldParallelism,
					newParallelism,
					_context,
					oldMaxParallelism,
					newMaxParallelism,
					oldHash,
					newHash,
				) =>
					rescaleKeyedReduceState<K, T>(
						states,
						oldParallelism,
						newParallelism,
						oldMaxParallelism ?? oldParallelism,
						newMaxParallelism ?? newParallelism,
						oldHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
						newHash ?? FLINK_KEY_GROUP_HASH_ALGORITHM,
					),
				inputPartitioner: this.input.inputPartitioner,
				manualIoMetrics: true,
			},
		);
		this.input.environment.markNodeKeyedStateful(nodeId);
		return this.input.environment.stream<T>(nodeId);
	}

	sum(this: KeyedStream<K, number>, name?: string): DataStream<T>;
	sum(
		selector: (value: T) => MaybePromise<number>,
		update: (value: T, total: number) => MaybePromise<T>,
		name?: string,
	): DataStream<T>;
	sum(
		selectorOrName?: ((value: T) => MaybePromise<number>) | string,
		update?: (value: T, total: number) => MaybePromise<T>,
		name = "Keyed Sum",
	): DataStream<T> {
		return this.aggregateNumericField("sum", selectorOrName, update, name);
	}

	min(
		this: T extends KeyedComparableValue ? KeyedStream<K, T> : never,
		name?: string,
	): DataStream<T>;
	min<V extends KeyedComparableValue>(
		selector: (value: T) => MaybePromise<V>,
		update: (value: T, minimum: V) => MaybePromise<T>,
		name?: string,
	): DataStream<T>;
	min(
		selectorOrName?:
			| ((value: T) => MaybePromise<KeyedComparableValue>)
			| string,
		update?: (value: T, minimum: KeyedComparableValue) => MaybePromise<T>,
		name = "Keyed Min",
	): DataStream<T> {
		return this.aggregateComparableField("min", selectorOrName, update, name);
	}

	max(
		this: T extends KeyedComparableValue ? KeyedStream<K, T> : never,
		name?: string,
	): DataStream<T>;
	max<V extends KeyedComparableValue>(
		selector: (value: T) => MaybePromise<V>,
		update: (value: T, maximum: V) => MaybePromise<T>,
		name?: string,
	): DataStream<T>;
	max(
		selectorOrName?:
			| ((value: T) => MaybePromise<KeyedComparableValue>)
			| string,
		update?: (value: T, maximum: KeyedComparableValue) => MaybePromise<T>,
		name = "Keyed Max",
	): DataStream<T> {
		return this.aggregateComparableField("max", selectorOrName, update, name);
	}

	minBy<V extends KeyedComparableValue>(
		selector: (value: T) => MaybePromise<V>,
		first = true,
		name = "Keyed Min By",
	): DataStream<T> {
		return this.reduce(async (previous, current) => {
			const previousValue = keyedComparableValue(await selector(previous));
			const currentValue = keyedComparableValue(await selector(current));
			const comparison = compareKeyedComparableValues(
				currentValue,
				previousValue,
			);
			return comparison < 0 || (comparison === 0 && !first)
				? current
				: previous;
		}, name);
	}

	maxBy<V extends KeyedComparableValue>(
		selector: (value: T) => MaybePromise<V>,
		first = true,
		name = "Keyed Max By",
	): DataStream<T> {
		return this.reduce(async (previous, current) => {
			const previousValue = keyedComparableValue(await selector(previous));
			const currentValue = keyedComparableValue(await selector(current));
			const comparison = compareKeyedComparableValues(
				currentValue,
				previousValue,
			);
			return comparison > 0 || (comparison === 0 && !first)
				? current
				: previous;
		}, name);
	}

	private aggregateNumericField(
		operation: "sum",
		selectorOrName?: ((value: T) => MaybePromise<number>) | string,
		update?: (value: T, aggregate: number) => MaybePromise<T>,
		name = `Keyed ${operation}`,
	): DataStream<T> {
		const hasSelector = typeof selectorOrName === "function";
		if (hasSelector && typeof update !== "function") {
			throw new TypeError("Record aggregations require an updater function");
		}
		if (!hasSelector && update !== undefined) {
			throw new TypeError(
				"A keyed aggregation updater requires a numeric selector",
			);
		}
		const selector = hasSelector
			? (selectorOrName as (value: T) => MaybePromise<number>)
			: (value: T) => numericAggregateValue(value);
		const updateValue = hasSelector
			? update!
			: (_value: T, aggregate: number) => aggregate as T;

		return this.reduce(
			async (previous, current) => {
				const previousValue = numericAggregateValue(await selector(previous));
				const currentValue = numericAggregateValue(await selector(current));
				return updateValue(current, previousValue + currentValue);
			},
			typeof selectorOrName === "string" ? selectorOrName : name,
		);
	}

	private aggregateComparableField(
		operation: "min" | "max",
		selectorOrName?:
			| ((value: T) => MaybePromise<KeyedComparableValue>)
			| string,
		update?: (value: T, aggregate: KeyedComparableValue) => MaybePromise<T>,
		name = `Keyed ${operation}`,
	): DataStream<T> {
		const hasSelector = typeof selectorOrName === "function";
		if (hasSelector && typeof update !== "function") {
			throw new TypeError("Record aggregations require an updater function");
		}
		if (!hasSelector && update !== undefined) {
			throw new TypeError("A keyed aggregation updater requires a selector");
		}
		const selector = hasSelector
			? (selectorOrName as (value: T) => MaybePromise<KeyedComparableValue>)
			: (value: T) => keyedComparableValue(value);
		const updateValue = hasSelector
			? update!
			: (_value: T, aggregate: KeyedComparableValue) => aggregate as T;

		return this.reduce(
			async (previous, current) => {
				const previousValue = keyedComparableValue(await selector(previous));
				const currentValue = keyedComparableValue(await selector(current));
				const comparison = compareKeyedComparableValues(
					currentValue,
					previousValue,
				);
				const aggregate =
					operation === "min"
						? comparison < 0
							? currentValue
							: previousValue
						: comparison > 0
							? currentValue
							: previousValue;
				return updateValue(current, aggregate);
			},
			typeof selectorOrName === "string" ? selectorOrName : name,
		);
	}

	private transform<U>(
		name: string,
		transform: (
			input: AsyncIterable<StreamElement<T>>,
			context: SourceContext,
			getOperatorId: () => number,
		) => AsyncIterable<StreamElement<U>>,
		rescaleState?: StreamNodeStateRescaler,
		keyedStateful = false,
	): DataStream<U> {
		const selector = this.selector;
		const parallelism = this.parallelism;
		let nodeId = 0;
		nodeId = this.input.environment.addTransform<T, U>(
			this.input.nodeId,
			name,
			(input, context) =>
				parallelKeyedOperator(
					input,
					context,
					nodeId,
					parallelism,
					selector,
					(taskInput, subtaskIndex) =>
						transform(
							taskInput,
							subtaskIndex === undefined
								? context
								: { ...context, subtaskIndex },
							() => nodeId,
						),
				),
			{
				parallelism,
				rescaleState,
				inputPartitioner: this.input.inputPartitioner,
				manualIoMetrics: true,
			},
		);
		if (keyedStateful) {
			this.input.environment.markNodeKeyedStateful(nodeId);
		}
		return this.input.environment.stream<U>(nodeId);
	}

	process<O>(
		processor: KeyedProcessFunction<K, T, O>,
		name?: string,
	): DataStream<O>;
	process<O>(
		createProcessor: () => KeyedProcessFunction<K, T, O>,
		name?: string,
	): DataStream<O>;
	process<O>(
		processorOrFactory:
			| KeyedProcessFunction<K, T, O>
			| (() => KeyedProcessFunction<K, T, O>),
		name = "Keyed Process Function",
	): DataStream<O> {
		const parallelism = this.parallelism;
		const isFactory = typeof processorOrFactory === "function";
		if (parallelism > 1 && !isFactory) {
			throw new Error(
				"Parallel keyed process functions must be created by a factory",
			);
		}
		let nodeId = 0;
		nodeId = this.input.environment.addTransform<T, O>(
			this.input.nodeId,
			name,
			(input, context) =>
				parallelKeyedOperator(
					input,
					context,
					nodeId,
					parallelism,
					this.selector,
					(taskInput, subtaskIndex) => {
						const processor = isFactory
							? (processorOrFactory as () => KeyedProcessFunction<K, T, O>)()
							: (processorOrFactory as KeyedProcessFunction<K, T, O>);
						return keyedProcessTransform(
							this.selector,
							processor,
							() => nodeId,
							subtaskIndex,
						)(taskInput, context);
					},
				),
			{
				parallelism,
				rescaleState: rescaleKeyedNodeState,
				inputPartitioner: this.input.inputPartitioner,
				manualIoMetrics: true,
				sideOutputMode: "emit",
			},
		);
		this.input.environment.markNodeKeyedStateful(nodeId);
		return this.input.environment.stream<O>(nodeId);
	}

	match(pattern: Pattern<T>, name?: string): PatternStream<T> {
		const definition = pattern.compile();
		const matches = this.process(
			() => createPatternProcessFunction<K, T>(definition),
			name ??
				`CEP Pattern ${definition.stages.map((stage) => stage.name).join(" → ")}`,
		);
		return new PatternStream(matches);
	}

	windowTumbling(
		sizeMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		validateWindow(sizeMs, offsetMs);
		return new TimeWindowedStream<K, T, PARALLELISM>(
			this.input,
			this.selector,
			sizeMs,
			offsetMs,
			undefined,
			this.parallelism,
			"event-time",
		);
	}

	/** Create one never-firing global window per key. */
	windowGlobal(): TimeWindowedStream<K, T, PARALLELISM> {
		return new TimeWindowedStream<K, T, PARALLELISM>(
			this.input,
			this.selector,
			0,
			0,
			{ kind: "global", descriptor: "global" },
			this.parallelism,
			"event-time",
		);
	}

	windowTumblingProcessingTime(
		sizeMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		validateWindow(sizeMs, offsetMs);
		return new TimeWindowedStream<K, T, PARALLELISM>(
			this.input,
			this.selector,
			sizeMs,
			offsetMs,
			undefined,
			this.parallelism,
			"processing-time",
		);
	}

	windowSliding(
		sizeMs: number,
		slideMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		validateSlidingWindow(sizeMs, slideMs, offsetMs);
		return new TimeWindowedStream<K, T, PARALLELISM>(
			this.input,
			this.selector,
			sizeMs,
			offsetMs,
			{
				kind: "sliding",
				sizeMs,
				slideMs,
				offsetMs,
				descriptor: `sliding:${sizeMs}:${slideMs}:${offsetMs}`,
			},
			this.parallelism,
			"event-time",
		);
	}

	windowSlidingProcessingTime(
		sizeMs: number,
		slideMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		validateSlidingWindow(sizeMs, slideMs, offsetMs);
		return new TimeWindowedStream<K, T, PARALLELISM>(
			this.input,
			this.selector,
			sizeMs,
			offsetMs,
			{
				kind: "sliding",
				sizeMs,
				slideMs,
				offsetMs,
				descriptor: `sliding:${sizeMs}:${slideMs}:${offsetMs}`,
			},
			this.parallelism,
			"processing-time",
		);
	}

	windowSession(gapMs: number): TimeWindowedStream<K, T, PARALLELISM>;
	windowSession(
		gapForValue: (value: T) => MaybePromise<number>,
	): TimeWindowedStream<K, T, PARALLELISM>;
	windowSession(
		gap: number | ((value: T) => MaybePromise<number>),
	): TimeWindowedStream<K, T, PARALLELISM> {
		return new TimeWindowedStream<K, T, PARALLELISM>(
			this.input,
			this.selector,
			0,
			0,
			sessionWindowAssigner(gap),
			this.parallelism,
			"event-time",
		);
	}

	windowSessionProcessingTime(
		gapMs: number,
	): TimeWindowedStream<K, T, PARALLELISM>;
	windowSessionProcessingTime(
		gapForValue: (value: T) => MaybePromise<number>,
	): TimeWindowedStream<K, T, PARALLELISM>;
	windowSessionProcessingTime(
		gap: number | ((value: T) => MaybePromise<number>),
	): TimeWindowedStream<K, T, PARALLELISM> {
		return new TimeWindowedStream<K, T, PARALLELISM>(
			this.input,
			this.selector,
			0,
			0,
			sessionWindowAssigner(gap),
			this.parallelism,
			"processing-time",
		);
	}

	countWindow(size: number, slide = size): CountWindowedStream<K, T> {
		return new CountWindowedStream(
			this.input,
			this.selector,
			size,
			slide,
			this.parallelism,
		);
	}
}

export class BroadcastStream<T> extends DataStream<T> {
	readonly stateDescriptors: readonly AnyMapStateDescriptor[];

	/** @internal Created by the stream API, not by callers. */
	constructor(
		stream: DataStream<T>,
		stateDescriptors: readonly AnyMapStateDescriptor[],
	) {
		super(stream.environment, stream.nodeId, stream.inputPartitioner);
		this.stateDescriptors = stateDescriptors;
	}
}

/**
 * The value a sink factory returns: one writer's value when the sink runs
 * as one subtask, or every writer's value in subtask order.
 */
export type SinkFactoryValue<TResult> = TResult | readonly TResult[];

/**
 * The environment that ran each job result. Sink ids restart at 1 in every
 * environment, so a sink must not read a result of another environment's
 * job by id alone.
 */
const resultEnvironments = new WeakMap<
	StreamExecutionResult,
	StreamExecutionEnvironment
>();

/** Records that `environment` produced `result`, for valueFrom(). */
export function recordResultEnvironment(
	result: StreamExecutionResult,
	environment: StreamExecutionEnvironment,
): StreamExecutionResult {
	resultEnvironments.set(result, environment);
	return result;
}

// biome-ignore lint/correctness/noUnusedVariables: T types the sink for callers.
export class DataStreamSink<T = unknown, TValue = unknown> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		readonly id: number,
		readonly nodeId: number,
		readonly name: string,
		private readonly environment?: StreamExecutionEnvironment,
	) {}

	setParallelism(parallelism: number): this {
		if (!this.environment) {
			throw new Error("Sink is not attached to an execution environment");
		}
		this.environment.setSinkParallelism(this.id, parallelism);
		return this;
	}

	/**
	 * Reads this sink's value from a finished job. Throws when another
	 * environment ran the job, or when the job did not run the sink in this
	 * process, as on a worker that hosts none of it. A result with no known
	 * environment, such as one a worker process sent back, must match both
	 * the sink's id and its name.
	 */
	valueFrom(result: StreamExecutionResult): TValue {
		const producer = resultEnvironments.get(result);
		if (producer !== undefined && producer !== this.environment) {
			throw new Error(
				`Sink ${this.name} belongs to another execution environment than job ${result.jobName}`,
			);
		}
		const entry = result.sinks.find(
			({ id, name }) =>
				id === this.id && (producer !== undefined || name === this.name),
		);
		if (!entry) {
			throw new Error(
				`Sink ${this.name} has no value in job ${result.jobName}; it did not run in this process`,
			);
		}
		return entry.value as TValue;
	}
}

/** Rescales keyed process snapshots (keyed state and timers) by key group. */
const rescaleKeyedNodeState: StreamNodeStateRescaler = (
	states,
	oldParallelism,
	newParallelism,
	_context,
	oldMaxParallelism = oldParallelism,
	newMaxParallelism = newParallelism,
	oldKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
	newKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
) =>
	rescaleKeyedProcessSnapshots(
		states,
		oldParallelism,
		newParallelism,
		undefined,
		oldMaxParallelism,
		newMaxParallelism,
		oldKeyGroupHashAlgorithm,
		newKeyGroupHashAlgorithm,
	);
