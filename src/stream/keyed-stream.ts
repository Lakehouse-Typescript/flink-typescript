import { transformAsyncIterable } from "./async-iterable.js";
import {
	asyncWaitStateRescaler,
	asyncWaitTransform,
	validateAsyncWaitOptions,
} from "./async-io.js";
import type { AsyncFunction, AsyncWaitOptions } from "./async-io.js";
import { PatternStream, createPatternProcessFunction } from "./cep.js";
import type { Pattern, PatternSideOutputs } from "./cep.js";
import {
	BroadcastConnectedStreams,
	type ConnectedStreams,
	KeyedBroadcastConnectedStreams,
} from "./connected-streams.js";
import type {
	BroadcastStream,
	DataStream,
	DataStreamSink,
	SinkFactoryValue,
	TimestampAssigner,
} from "./data-stream.js";
import type { StateRescaler } from "./graph.js";
import { IntervalJoinedStreams } from "./interval-join.js";
import {
	comparableFieldReducer,
	keyedReduceSubtask,
	maxByReducer,
	minByReducer,
	numericFieldReducer,
} from "./keyed-aggregations.js";
import {
	keyedProcessTransform,
	keyedRichOperatorTransform,
} from "./keyed-process-function.js";
import type { KeyedProcessFunction } from "./keyed-process-function.js";
import {
	defaultMaxParallelism,
	validateParallelism,
} from "./local-exchange.js";
import { parallelKeyedOperator } from "./parallel-keyed-operator.js";
import type { KeyedSubtaskRunner } from "./parallel-keyed-operator.js";
import type {
	KeyedRichFilterFunction,
	KeyedRichFlatMapFunction,
	KeyedRichFunction,
	KeyedRichMapFunction,
} from "./rich-functions.js";
import {
	rescaleKeyedProcessNodeState,
	rescaleKeyedReduceState,
} from "./state-rescaling.js";
import {
	filterElement,
	filterSyncElement,
	filterRichRecord,
	flatMapTransform,
	forwardElements,
	keyedAssignTimestampsTransform,
	keyedFlatMapRichRecord,
	keyedForEachSink,
	keyedMapElement,
	keyedRecordPartitioner,
	mapRichRecord,
} from "./stream-operators.js";
import type {
	MaybePromise,
	OutputTag,
	SinkContext,
	SinkToOptions,
	SourceContext,
	StreamElement,
	StreamFlatMap,
	StreamPredicate,
	StreamRecord,
	StreamSink,
	StreamSinkFactory,
	StreamTransform,
} from "./types.js";
import type { WatermarkStrategy } from "./watermarks.js";
import { CoGroupedStreams, JoinedStreams } from "./window-join.js";
import {
	cumulatingWindowAssigner,
	globalWindowAssigner,
	sessionWindowAssigner,
	slidingWindowAssigner,
	validateWindow,
} from "./window-runtime.js";
import type {
	KeyedComparableValue,
	WindowAssigner,
	WindowTimeDomain,
} from "./window-runtime.js";
import { CountWindowedStream, TimeWindowedStream } from "./windowed-stream.js";

/**
 * A stream partitioned by key. `PARALLELISM` is the parallelism set with
 * setParallelism(), so windows over the stream accept a shared process
 * function only when it is 1.
 */
export class KeyedStream<K, T, PARALLELISM extends number = 1> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		private readonly input: DataStream<T>,
		private readonly selector: (value: T) => MaybePromise<K>,
		private readonly parallelism = 1,
		private readonly selectorIsSync = false,
	) {}

	/**
	 * Returns the same records keyed by another selector instead, at this
	 * stream's parallelism.
	 */
	keyBy<K2>(
		selector: (value: T) => MaybePromise<K2>,
	): KeyedStream<K2, T, PARALLELISM> {
		return new KeyedStream(this.input, selector, this.parallelism);
	}

	/**
	 * Same as `keyBy()`, but typed to accept only a selector that returns the
	 * key itself rather than a promise.
	 */
	keyBySync<K2>(selector: (value: T) => K2): KeyedStream<K2, T, PARALLELISM> {
		return new KeyedStream(this.input, selector, this.parallelism, true);
	}

	/**
	 * Like `DataStream.map()`, run at this stream's parallelism with the
	 * records partitioned by key. The result's parallelism is fixed, so set it
	 * on this stream first. The default operator name is `"Keyed Map"`.
	 */
	map<U>(mapper: StreamTransform<T, U>, name = "Keyed Map"): DataStream<U> {
		const processElement = keyedMapElement(mapper);
		// Records stay synchronous while the mapper is, as in DataStream.map.
		return this.transform<U>(name, (input) =>
			transformAsyncIterable(input, processElement),
		);
	}

	/**
	 * Like `DataStream.flatMap()`, run at this stream's parallelism with the
	 * records partitioned by key. The default operator name is
	 * `"Keyed Flat Map"`.
	 */
	flatMap<U>(
		mapper: StreamFlatMap<T, U>,
		name = "Keyed Flat Map",
	): DataStream<U> {
		return this.transform<U>(name, flatMapTransform(mapper));
	}

	/**
	 * Like `DataStream.filter()`, run at this stream's parallelism with the
	 * records partitioned by key. A type guard narrows the result's type. The
	 * default operator name is `"Keyed Filter"`.
	 */
	filter<S extends T>(
		predicate: (value: T) => value is S,
		name?: string,
	): DataStream<S>;
	filter(predicate: StreamPredicate<T>, name?: string): DataStream<T>;
	filter(predicate: StreamPredicate<T>, name = "Keyed Filter"): DataStream<T> {
		// Records stay synchronous while the predicate is, as in DataStream.filter.
		return this.transform(name, (input) =>
			transformAsyncIterable(input, filterElement(predicate)),
		);
	}

	/**
	 * Like `DataStream.filterSync()`, running at this stream's parallelism
	 * with the records partitioned by key. A type guard narrows the result's
	 * type. The default operator name is `"Keyed Filter"`.
	 */
	filterSync<S extends T>(
		predicate: (value: T) => value is S,
		name?: string,
	): DataStream<S>;
	filterSync(predicate: (value: T) => boolean, name?: string): DataStream<T>;
	filterSync(
		predicate: (value: T) => boolean,
		name = "Keyed Filter",
	): DataStream<T> {
		return this.transform(name, (input) =>
			transformAsyncIterable(input, filterSyncElement(predicate)),
		);
	}

	/**
	 * Maps each record with a rich function that `createFunction` creates for
	 * each subtask on each execution attempt. Its runtime context holds keyed
	 * state: each handle reads and writes the current record's key, and the
	 * state is saved with checkpoints and moves with its key on rescale. Runs
	 * at this stream's parallelism. The default operator name is
	 * `"Keyed Rich Map"`.
	 */
	mapRich<U>(
		createFunction: () => KeyedRichMapFunction<K, T, U>,
		name = "Keyed Rich Map",
	): DataStream<U> {
		return this.richTransform(name, createFunction, mapRichRecord<T, U>);
	}

	/**
	 * Like `mapRich()`, for a rich flat map function with keyed state. The
	 * default operator name is `"Keyed Rich Flat Map"`.
	 */
	flatMapRich<U>(
		createFunction: () => KeyedRichFlatMapFunction<K, T, U>,
		name = "Keyed Rich Flat Map",
	): DataStream<U> {
		return this.richTransform(
			name,
			createFunction,
			keyedFlatMapRichRecord<T, U>,
		);
	}

	/**
	 * Like `mapRich()`, for a rich filter function with keyed state. A
	 * `filter` that is a type guard narrows the result's type. The default
	 * operator name is `"Keyed Rich Filter"`.
	 */
	filterRich<S extends T>(
		createFunction: () => KeyedRichFunction<K> & {
			filter: (value: T) => value is S;
		},
		name?: string,
	): DataStream<S>;
	filterRich(
		createFunction: () => KeyedRichFilterFunction<K, T>,
		name?: string,
	): DataStream<T>;
	filterRich(
		createFunction: () => KeyedRichFilterFunction<K, T>,
		name = "Keyed Rich Filter",
	): DataStream<T> {
		return this.richTransform(name, createFunction, filterRichRecord<T>);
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
			rescaleKeyedProcessNodeState,
			true,
		);
	}

	/**
	 * Like `DataStream.asyncWait()`, run at this stream's parallelism with the
	 * records partitioned by key. The function's runtime context still holds
	 * operator state, not keyed state. On rescale, records in flight move
	 * with their keys. The default operator name is `"Keyed Async Wait"`.
	 *
	 * @throws TypeError or RangeError if `options` are invalid.
	 */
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
			asyncWaitStateRescaler<T>(
				createFunction,
				keyedRecordPartitioner(selector),
			),
			true,
		);
	}

	/**
	 * Like `DataStream.assignTimestamps()`, run at this stream's parallelism
	 * with the records partitioned by key. The result is not keyed. The
	 * default operator name is `"Keyed Timestamp Assigner"`.
	 */
	assignTimestamps(
		assigner: TimestampAssigner<T>,
		name = "Keyed Timestamp Assigner",
	): DataStream<T> {
		return this.transform(name, keyedAssignTimestampsTransform(assigner));
	}

	/**
	 * Partitions the records by key, then generates watermarks as
	 * `DataStream.withWatermarks()` does, both at this stream's parallelism.
	 * The result is not keyed. The default operator name is
	 * `"Keyed Watermark Generator"`.
	 */
	withWatermarks(
		strategy: WatermarkStrategy<T>,
		name = "Keyed Watermark Generator",
	): DataStream<T> {
		const routed = this.transform<T>("Keyed Watermark Input", forwardElements);
		return routed
			.withWatermarks(strategy, name)
			.setParallelism(this.parallelism);
	}

	/**
	 * Assigns timestamps by key, as `assignTimestamps()` does, then generates
	 * watermarks at the same parallelism. The operators are named
	 * `"<name> Timestamp Assigner"` and `"<name> Generator"`, and the default
	 * name is `"Keyed Timestamps and Watermarks"`. The result is not keyed.
	 */
	assignTimestampsAndWatermarks(
		assigner: TimestampAssigner<T>,
		strategy: WatermarkStrategy<T>,
		name = "Keyed Timestamps and Watermarks",
	): DataStream<T> {
		return this.assignTimestamps(assigner, `${name} Timestamp Assigner`)
			.generateWatermarks(strategy, `${name} Generator`)
			.setParallelism(this.parallelism);
	}

	/**
	 * Returns the side output `tag` of the stream that this one keys, as
	 * `DataStream.getSideOutput()` does on it.
	 */
	getSideOutput<U>(tag: OutputTag<U>): DataStream<U> {
		return this.input.getSideOutput(tag);
	}

	/**
	 * Merges the records of this stream, without their key, with `others`, as
	 * `DataStream.union()` does. The result is not keyed.
	 *
	 * @throws Error if a stream belongs to another execution environment.
	 */
	union(...others: readonly DataStream<T>[]): DataStream<T> {
		return this.input.union(...others);
	}

	/**
	 * Writes the stream to a sink partitioned by key. Read the sink's value
	 * after the job with {@link DataStreamSink.valueFrom}.
	 */
	sinkTo<TResult>(
		sink: StreamSink<T, TResult>,
		nameOrOptions?: string | SinkToOptions,
	): DataStreamSink<T, TResult>;
	sinkTo<TResult>(
		sink: StreamSinkFactory<T, TResult>,
		nameOrOptions?: string | SinkToOptions,
	): DataStreamSink<T, SinkFactoryValue<TResult>>;
	sinkTo<TResult>(
		sink: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
		nameOrOptions?: string | SinkToOptions,
	): DataStreamSink<T, TResult | SinkFactoryValue<TResult>>;
	sinkTo<TResult>(
		sink: StreamSink<T, TResult> | StreamSinkFactory<T, TResult>,
		nameOrOptions: string | SinkToOptions = sink.name ?? "Keyed Sink",
	): DataStreamSink<T, TResult | SinkFactoryValue<TResult>> {
		const options =
			typeof nameOrOptions === "string" ? undefined : nameOrOptions;
		const name =
			typeof nameOrOptions === "string"
				? nameOrOptions
				: (nameOrOptions.name ?? sink.name ?? "Keyed Sink");
		return this.input.environment
			.registerSink<T, TResult | SinkFactoryValue<TResult>>(
				this.input.nodeId,
				sink,
				name,
				{
					kind: "keyed",
					selectKey: this.selectorIsSync
						? (this.selector as unknown as (
								value: unknown,
							) => MaybePromise<unknown>)
						: (this.selector.bind(this) as (
								value: unknown,
							) => MaybePromise<unknown>),
					selectKeySync: this.selectorIsSync,
					maxParallelism: defaultMaxParallelism(this.parallelism),
				},
				options?.deliveryGuarantee,
			)
			.setParallelism(this.parallelism);
	}

	/**
	 * Writes the stream to a sink that calls `consume` for each record, with
	 * its timestamp and the sink context, and waits for it. The sink has one
	 * writer per subtask at this stream's parallelism, with the records
	 * partitioned by key. Its value is the number of records the writer
	 * handled at parallelism 1, or each writer's count in subtask order above
	 * it. The default sink name is `"Keyed For Each Sink"`.
	 */
	forEach(
		consume: (
			value: T,
			timestamp: number | undefined,
			context: SinkContext,
		) => MaybePromise<void>,
		name = "Keyed For Each Sink",
	): DataStreamSink<T, SinkFactoryValue<number>> {
		return this.sinkTo(keyedForEachSink(consume, name), name);
	}

	/**
	 * Connects a broadcast stream to this keyed stream for `process()` with a
	 * `KeyedBroadcastProcessFunction`, which runs at this stream's
	 * parallelism.
	 *
	 * @throws Error if `stream` belongs to another execution environment.
	 */
	connect<U>(
		stream: BroadcastStream<U>,
	): KeyedBroadcastConnectedStreams<K, T, U>;
	/**
	 * Connects another stream to the records of this one without their key,
	 * as `DataStream.connect()` does. Call `keyBy()` on the result to key both
	 * inputs.
	 *
	 * @throws Error if `stream` belongs to another execution environment.
	 */
	connect<U>(stream: DataStream<U>): ConnectedStreams<T, U>;
	connect<U>(
		stream: DataStream<U>,
	): ConnectedStreams<T, U> | KeyedBroadcastConnectedStreams<K, T, U> {
		// DataStream.connect() checks the environment and tells a broadcast
		// stream apart, which this module cannot import without a cycle.
		const connected: ConnectedStreams<T, U> | BroadcastConnectedStreams<T, U> =
			this.input.connect(stream);
		if (connected instanceof BroadcastConnectedStreams) {
			return new KeyedBroadcastConnectedStreams(
				this.input,
				connected.broadcastStream,
				this.selector,
				this.parallelism,
			);
		}
		return connected;
	}

	/**
	 * Returns a copy of this keyed stream whose keyed operators, windows, and
	 * keyed sinks run at `parallelism`, typed with it. This stream keeps its
	 * own parallelism, so its type stays accurate: a stream typed for
	 * parallelism 1 still runs with parallelism 1. Use the stream it returns.
	 *
	 * @throws RangeError if `parallelism` is not an integer from 1 to 32768.
	 */
	setParallelism<NEXT_PARALLELISM extends number>(
		parallelism: NEXT_PARALLELISM,
	): KeyedStream<K, T, NEXT_PARALLELISM> {
		return new KeyedStream<K, T, NEXT_PARALLELISM>(
			this.input,
			this.selector,
			validateParallelism(parallelism),
			this.selectorIsSync,
		);
	}

	/**
	 * Starts an interval join with `other` on the keys of both streams; set
	 * the time range with `between()`. The join runs at parallelism 1, not at
	 * this stream's: call `setParallelism()` on the stream that `process()`
	 * returns to change it.
	 *
	 * @throws Error if `other` belongs to another execution environment.
	 */
	intervalJoin<IN2>(
		other: KeyedStream<K, IN2>,
	): IntervalJoinedStreams<K, T, IN2> {
		const connected = this.input
			.connect(other.input)
			.keyBy(this.selector, other.selector);
		return new IntervalJoinedStreams(connected);
	}

	/**
	 * Starts a window join of the records of both streams, as
	 * `DataStream.join()` does. The keys of the keyed streams are not used:
	 * set the join keys with `where()` and `equalTo()`.
	 */
	join<K2, IN2>(other: KeyedStream<K2, IN2>): JoinedStreams<T, IN2> {
		return new JoinedStreams(this.input, other.input);
	}

	/**
	 * Starts a window co-group of the records of both streams, as
	 * `DataStream.coGroup()` does. The keys of the keyed streams are not used:
	 * set the co-group keys with `where()` and `equalTo()`.
	 */
	coGroup<K2, IN2>(other: KeyedStream<K2, IN2>): CoGroupedStreams<T, IN2> {
		return new CoGroupedStreams(this.input, other.input);
	}

	/**
	 * Emits a running reduction per key: a key's first record as it is, then
	 * `reducer(previous, current)` for each later record. The latest value of
	 * each key is keyed state, saved with checkpoints and moved with its key
	 * on rescale, and each output is a copy of it. Runs at this stream's
	 * parallelism; the result's parallelism is fixed, so set it on this stream
	 * first. The default operator name is `"Keyed Reduce"`.
	 */
	reduce(
		reducer: (previous: T, current: T) => MaybePromise<T>,
		name = "Keyed Reduce",
	): DataStream<T> {
		const selector = this.selector;
		return this.addKeyedOperator<T>(
			name,
			(context, nodeId) =>
				keyedReduceSubtask(context, nodeId, selector, reducer),
			{
				rescaleState: rescaleKeyedReduceState<K, T>,
				keyedStateful: true,
				selectKeyInSubtask: true,
				recordInputInline: true,
			},
		);
	}

	/** Like `reduce()`, with a reducer that returns its result synchronously. */
	reduceSync(
		reducer: (previous: T, current: T) => T,
		name = "Keyed Reduce",
	): DataStream<T> {
		const selector = this.selector;
		return this.addKeyedOperator<T>(
			name,
			(context, nodeId) =>
				keyedReduceSubtask(
					context,
					nodeId,
					selector,
					reducer,
					true,
					this.selectorIsSync,
				),
			{
				rescaleState: rescaleKeyedReduceState<K, T>,
				keyedStateful: true,
				selectKeyInSubtask: true,
				recordInputInline: true,
			},
		);
	}

	/**
	 * Emits a running total per key of a stream of numbers, as `reduce()`
	 * does. The default operator name is `"Keyed Sum"`.
	 */
	sum(this: KeyedStream<K, number, PARALLELISM>, name?: string): DataStream<T>;
	/**
	 * Emits a running total per key of the number `selector` reads from each
	 * record: a key's first record as it is, then `update(record, total)` for
	 * each later one. The previous total is read back from the previous output
	 * through `selector`, so `update` must store the total where `selector`
	 * reads it. The job fails if `selector` returns anything but a number.
	 *
	 * @throws TypeError if `update` is not a function.
	 */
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
		return this.reduce(
			numericFieldReducer(selectorOrName, update),
			typeof selectorOrName === "string" ? selectorOrName : name,
		);
	}

	/**
	 * Emits the running minimum per key of a stream of numbers, strings,
	 * bigints, or dates, as `reduce()` does. The default operator name is
	 * `"Keyed Min"`.
	 */
	min(
		this: T extends KeyedComparableValue
			? KeyedStream<K, T, PARALLELISM>
			: never,
		name?: string,
	): DataStream<T>;
	/**
	 * Emits the running minimum per key of the value `selector` reads from
	 * each record: a key's first record as it is, then
	 * `update(record, minimum)` for each later one, so the other fields come
	 * from the latest record. Use `minBy()` to emit the record that holds the
	 * minimum. The previous minimum is read back from the previous output
	 * through `selector`, so `update` must store it where `selector` reads it.
	 *
	 * @throws TypeError if `update` is not a function.
	 */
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
		return this.reduce(
			comparableFieldReducer("min", selectorOrName, update),
			typeof selectorOrName === "string" ? selectorOrName : name,
		);
	}

	/**
	 * Emits the running maximum per key of a stream of numbers, strings,
	 * bigints, or dates, as `reduce()` does. The default operator name is
	 * `"Keyed Max"`.
	 */
	max(
		this: T extends KeyedComparableValue
			? KeyedStream<K, T, PARALLELISM>
			: never,
		name?: string,
	): DataStream<T>;
	/**
	 * Emits the running maximum per key of the value `selector` reads from
	 * each record: a key's first record as it is, then
	 * `update(record, maximum)` for each later one, so the other fields come
	 * from the latest record. Use `maxBy()` to emit the record that holds the
	 * maximum. The previous maximum is read back from the previous output
	 * through `selector`, so `update` must store it where `selector` reads it.
	 *
	 * @throws TypeError if `update` is not a function.
	 */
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
		return this.reduce(
			comparableFieldReducer("max", selectorOrName, update),
			typeof selectorOrName === "string" ? selectorOrName : name,
		);
	}

	/**
	 * Emits, for each record, the record of its key with the smallest value
	 * `selector` has read so far. On a tie it keeps the earlier record, or the
	 * later one when `first` is false. The default operator name is
	 * `"Keyed Min By"`.
	 */
	minBy<V extends KeyedComparableValue>(
		selector: (value: T) => MaybePromise<V>,
		first = true,
		name = "Keyed Min By",
	): DataStream<T> {
		return this.reduce(minByReducer(selector, first), name);
	}

	/**
	 * Emits, for each record, the record of its key with the largest value
	 * `selector` has read so far. On a tie it keeps the earlier record, or the
	 * later one when `first` is false. The default operator name is
	 * `"Keyed Max By"`.
	 */
	maxBy<V extends KeyedComparableValue>(
		selector: (value: T) => MaybePromise<V>,
		first = true,
		name = "Keyed Max By",
	): DataStream<T> {
		return this.reduce(maxByReducer(selector, first), name);
	}

	/**
	 * Adds an operator that runs `transform` on each subtask, with the
	 * subtask's index in its context.
	 */
	private transform<U>(
		name: string,
		transform: (
			input: AsyncIterable<StreamElement<T>>,
			context: SourceContext,
			getOperatorId: () => number,
		) => AsyncIterable<StreamElement<U>>,
		rescaleState?: StateRescaler,
		keyedStateful = false,
	): DataStream<U> {
		return this.addKeyedOperator<U>(
			name,
			(context, nodeId) => (taskInput, subtaskIndex) =>
				transform(
					taskInput,
					subtaskIndex === undefined ? context : { ...context, subtaskIndex },
					() => nodeId,
				),
			{ rescaleState, keyedStateful },
		);
	}

	/**
	 * Adds an operator that runs at this stream's parallelism with its input
	 * partitioned by key, and records its own I/O metrics. `createSubtask`
	 * makes the function that runs each subtask, from the operator's context
	 * and node ID.
	 */
	private addKeyedOperator<U>(
		name: string,
		createSubtask: (
			context: SourceContext,
			nodeId: number,
		) => KeyedSubtaskRunner<T, U>,
		{
			rescaleState,
			keyedStateful,
			sideOutputMode,
			selectKeyInSubtask,
			recordInputInline,
		}: {
			readonly rescaleState: StateRescaler | undefined;
			readonly keyedStateful: boolean;
			readonly sideOutputMode?: "emit";
			readonly selectKeyInSubtask?: boolean;
			readonly recordInputInline?: boolean;
		},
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
					createSubtask(context, nodeId),
					false,
					recordInputInline ?? false,
					this.selectorIsSync,
					selectKeyInSubtask ?? false,
				),
			{
				parallelism,
				partitionsInputByKey: true,
				rescaleState,
				manualIoMetrics: true,
				...(sideOutputMode && { sideOutputMode }),
			},
		);
		if (keyedStateful) {
			this.input.environment.markNodeKeyedStateful(nodeId);
		}
		return this.input.environment.stream<U>(nodeId);
	}

	/**
	 * Runs a {@link KeyedProcessFunction} on each record, with keyed state and
	 * event-time and processing-time timers for the current key. State and
	 * timers are saved with checkpoints and move with their keys on rescale.
	 * Runs at this stream's parallelism; the result's parallelism is fixed, so
	 * set it on this stream first. The default operator name is
	 * `"Keyed Process Function"`.
	 *
	 * @throws Error if a single function, not a factory, is given while this
	 * stream's parallelism is above 1.
	 */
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
		return this.addKeyedOperator<O>(
			name,
			(context, nodeId) => (taskInput, subtaskIndex) => {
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
			{
				rescaleState: rescaleKeyedProcessNodeState,
				keyedStateful: true,
				sideOutputMode: "emit",
			},
		);
	}

	/**
	 * Detects `pattern` separately for each key and returns its matches for
	 * `select()`. Partial matches are keyed state, saved with checkpoints.
	 * Records match in arrival order by default. `inEventTime()` and `within()`
	 * select timestamp order, with records released by watermarks. Configure
	 * `sideOutputLateData()` to retain records at or behind the watermark.
	 * The default operator name lists the stage names.
	 */
	match(pattern: Pattern<T>, name?: string): PatternStream<T> {
		const definition = pattern.compile();
		const options: PatternSideOutputs<T> = {};
		const matches = this.process(
			() =>
				createPatternProcessFunction<K, T>(
					definition,
					options.lateDataTag,
					options.timedOutTag,
				),
			name ??
				`CEP Pattern ${definition.stages.map((stage) => stage.name).join(" → ")}`,
		);
		return new PatternStream(matches, options);
	}

	/**
	 * Groups each key's records into event-time windows of `sizeMs`, aligned
	 * to the epoch plus `offsetMs`. A window holds the timestamps in
	 * `[start, start + sizeMs)` and fires once the watermark reaches its last
	 * millisecond. The windows run at this stream's parallelism.
	 *
	 * @throws RangeError if `sizeMs` is not a positive safe integer or
	 * `offsetMs` is not a safe integer.
	 *
	 * @example
	 * Totals per customer and minute, for purchases with timestamps and
	 * watermarks:
	 * ```ts
	 * const totals = purchases
	 *   .keyBy((purchase) => purchase.customerId)
	 *   .windowTumbling(60_000)
	 *   .reduce((total, purchase) => ({
	 *     ...purchase,
	 *     amount: total.amount + purchase.amount,
	 *   }));
	 * ```
	 */
	windowTumbling(
		sizeMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		validateWindow(sizeMs, offsetMs);
		return this.windows("event-time", undefined, sizeMs, offsetMs);
	}

	/** Create one never-firing global window per key. */
	windowGlobal(): TimeWindowedStream<K, T, PARALLELISM> {
		return this.windows("event-time", globalWindowAssigner());
	}

	/**
	 * Like `windowTumbling()`, but places records by the processing time they
	 * arrive at and fires windows on the runtime clock. Upstream watermarks
	 * pass through unchanged.
	 *
	 * @throws RangeError if `sizeMs` is not a positive safe integer or
	 * `offsetMs` is not a safe integer.
	 */
	windowTumblingProcessingTime(
		sizeMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		validateWindow(sizeMs, offsetMs);
		return this.windows("processing-time", undefined, sizeMs, offsetMs);
	}

	/**
	 * Groups each key's records into event-time windows of `sizeMs` that start
	 * every `slideMs`, aligned to the epoch plus `offsetMs`, so a record can
	 * fall in several windows. The windows run at this stream's parallelism.
	 *
	 * @throws RangeError if `sizeMs` or `slideMs` is not a positive safe
	 * integer, or `offsetMs` is not a safe integer.
	 */
	windowSliding(
		sizeMs: number,
		slideMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		return this.windows(
			"event-time",
			slidingWindowAssigner(sizeMs, slideMs, offsetMs),
			sizeMs,
			offsetMs,
		);
	}

	/**
	 * Like `windowSliding()`, but places records by the processing time they
	 * arrive at and fires windows on the runtime clock. Upstream watermarks
	 * pass through unchanged.
	 *
	 * @throws RangeError if `sizeMs` or `slideMs` is not a positive safe
	 * integer, or `offsetMs` is not a safe integer.
	 */
	windowSlidingProcessingTime(
		sizeMs: number,
		slideMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		return this.windows(
			"processing-time",
			slidingWindowAssigner(sizeMs, slideMs, offsetMs),
			sizeMs,
			offsetMs,
		);
	}

	/**
	 * Groups records into expanding event-time windows within aligned cycles.
	 * Each cycle has size `sizeMs` and grows by `stepMs` at each boundary.
	 * The size must be a positive multiple of the step.
	 */
	windowCumulating(
		sizeMs: number,
		stepMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		return this.windows(
			"event-time",
			cumulatingWindowAssigner(sizeMs, stepMs, offsetMs),
		);
	}

	/**
	 * Like `windowCumulating()`, using arrival time on the runtime clock.
	 */
	windowCumulatingProcessingTime(
		sizeMs: number,
		stepMs: number,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		return this.windows(
			"processing-time",
			cumulatingWindowAssigner(sizeMs, stepMs, offsetMs),
		);
	}

	/**
	 * Groups each key's records into event-time session windows. A record's
	 * session covers `[timestamp, timestamp + gapMs)`, and sessions that
	 * overlap or touch merge. The windows run at this stream's parallelism.
	 *
	 * @throws RangeError if `gapMs` is not a positive safe integer.
	 */
	windowSession(gapMs: number): TimeWindowedStream<K, T, PARALLELISM>;
	/**
	 * Like `windowSession(gapMs)`, with each record's gap chosen by
	 * `gapForValue`. The job fails if it returns anything but a positive safe
	 * integer.
	 */
	windowSession(
		gapForValue: (value: T) => MaybePromise<number>,
	): TimeWindowedStream<K, T, PARALLELISM>;
	windowSession(
		gap: number | ((value: T) => MaybePromise<number>),
	): TimeWindowedStream<K, T, PARALLELISM> {
		return this.windows("event-time", sessionWindowAssigner(gap));
	}

	/**
	 * Like `windowSession()`, but in processing time: a record's session
	 * starts when it arrives, and sessions fire on the runtime clock.
	 *
	 * @throws RangeError if `gapMs` is not a positive safe integer.
	 */
	windowSessionProcessingTime(
		gapMs: number,
	): TimeWindowedStream<K, T, PARALLELISM>;
	/**
	 * Like `windowSessionProcessingTime(gapMs)`, with each record's gap chosen
	 * by `gapForValue`. The job fails if it returns anything but a positive
	 * safe integer.
	 */
	windowSessionProcessingTime(
		gapForValue: (value: T) => MaybePromise<number>,
	): TimeWindowedStream<K, T, PARALLELISM>;
	windowSessionProcessingTime(
		gap: number | ((value: T) => MaybePromise<number>),
	): TimeWindowedStream<K, T, PARALLELISM> {
		return this.windows("processing-time", sessionWindowAssigner(gap));
	}

	/**
	 * Groups each key's records into windows that `assigner` places them in,
	 * at this stream's parallelism. Without an assigner, the windows are
	 * tumbling windows of `sizeMs`, aligned to the epoch plus `offsetMs`.
	 */
	private windows(
		timeDomain: WindowTimeDomain,
		assigner: WindowAssigner<T> | undefined,
		sizeMs = 0,
		offsetMs = 0,
	): TimeWindowedStream<K, T, PARALLELISM> {
		return new TimeWindowedStream<K, T, PARALLELISM>(
			this.input,
			this.selector,
			sizeMs,
			offsetMs,
			assigner,
			this.parallelism,
			timeDomain,
			this.selectorIsSync,
		);
	}

	/**
	 * Groups each key's records by count: after every `slide` records of a
	 * key, a window holds that key's latest `size` records, or all of them
	 * while fewer have arrived. `slide` defaults to `size`, for windows that
	 * do not overlap. The windows run at this stream's parallelism.
	 *
	 * @throws RangeError if `size` or `slide` is not a positive safe integer.
	 */
	countWindow(size: number, slide = size): CountWindowedStream<K, T> {
		return new CountWindowedStream(
			this.input,
			this.selector,
			size,
			slide,
			this.parallelism,
			this.selectorIsSync,
		);
	}
}
