import type {
	StreamExecutionEnvironment,
	StreamExecutionResult,
} from "./execution-environment.js";
import { transformAsyncIterable } from "./async-iterable.js";
import type {
	MaybePromise,
	OutputTag,
	SinkContext,
	SinkToOptions,
	StreamElement,
	StreamFlatMap,
	StreamPredicate,
	StreamRecord,
	StreamSink,
	StreamSinkFactory,
	StreamTransform,
} from "./types.js";
import {
	asyncWaitStateRescaler,
	asyncWaitTransform,
	validateAsyncWaitOptions,
} from "./async-io.js";
import type { AsyncFunction, AsyncWaitOptions } from "./async-io.js";
import {
	type AnyMapStateDescriptor,
	MapStateDescriptor,
} from "./managed-state.js";
import type { StreamEdgePartitioner } from "./local-exchange.js";
import type {
	RichFilterFunction,
	RichFlatMapFunction,
	RichFunction,
	RichMapFunction,
} from "./rich-functions.js";
import {
	richOperatorStateRescaler,
	richOperatorTransform,
} from "./rich-functions.js";
import {
	assignTimestampsOperator,
	assignTimestampsSyncOperator,
	type ElementOperator,
	filterElement,
	filterSyncElement,
	filterRichRecord,
	flatMapRichRecord,
	flatMapTransform,
	forEachRecordSink,
	mapOperator,
	mapRichRecord,
	mapSyncOperator,
	sideOutputTransform,
} from "./stream-operators.js";
import type { WatermarkStrategy } from "./watermarks.js";
import {
	generateSplitAwareWatermarks,
	rescaleWatermarkGeneratorState,
} from "./source-watermarks.js";
import { CoGroupedStreams, JoinedStreams } from "./window-join.js";
import { processFunctionTransform } from "./process-function.js";
import type { ProcessFunction } from "./process-function.js";
import type { PatternStream } from "./cep.js";
import type { Pattern } from "./cep.js";

import {
	globalWindowAssigner,
	sessionWindowAssigner,
	slidingWindowAssigner,
	validateWindow,
} from "./window-runtime.js";
import {
	BroadcastConnectedStreams,
	ConnectedStreams,
} from "./connected-streams.js";
export {
	BroadcastConnectedStreams,
	ConnectedStreams,
	KeyedBroadcastConnectedStreams,
	KeyedConnectedStreams,
} from "./connected-streams.js";

import { TimeWindowedStream } from "./windowed-stream.js";
import { KeyedStream } from "./keyed-stream.js";
import { parallelismStateRescaler } from "./state-rescaling.js";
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

/**
 * A stream of records in the job graph of a
 * {@link StreamExecutionEnvironment}. Each transformation adds an operator
 * and returns a new stream; nothing runs until the environment executes.
 *
 * A new operator runs at parallelism 1 until `setParallelism()` is called on
 * the stream it returns. It reads its input forward when both operators run
 * at the same parallelism, and round-robin otherwise. Partitioning methods
 * such as `rebalance()` choose another distribution for the next operator.
 * They return a stream of the same operator, so `setParallelism()` and
 * `uid()` on that stream change this stream's operator.
 */
export class DataStream<T> {
	/** @internal Created by the stream API, not by callers. */
	constructor(
		/** @internal */ readonly environment: StreamExecutionEnvironment,
		/** @internal */ readonly nodeId: number,
		/** @internal */ readonly inputPartitioner?: StreamEdgePartitioner,
		/** @internal */ readonly parallelismTargets: readonly number[] = [],
	) {}

	/**
	 * Sets how many parallel subtasks run the operator that produced this
	 * stream. On a stream that `assignTimestamps()` or `withWatermarks()` and
	 * their variants return, it also sets the timestamp assigners and
	 * watermark generators directly before it, and the source when the
	 * watermark strategy was given to `fromSource()`.
	 *
	 * @throws RangeError if `parallelism` is not an integer from 1 to 32768,
	 * or exceeds a max parallelism set with `setMaxParallelism()`.
	 * @throws Error if the operator's parallelism is fixed and differs: keyed
	 * operators and windows (set it on the `KeyedStream` or window stream
	 * instead), unions, side-output streams, and sources that cannot run in
	 * parallel.
	 */
	setParallelism(parallelism: number): this {
		for (const nodeId of new Set(this.parallelismTargets)) {
			if (nodeId !== this.nodeId) {
				this.environment.setNodeParallelism(nodeId, parallelism);
			}
		}
		this.environment.setNodeParallelism(this.nodeId, parallelism);
		return this;
	}

	/**
	 * Sets the max parallelism of the operator that produced this stream: the
	 * number of key groups its keyed state is split into, and so the highest
	 * parallelism it can be set to or restored at. By default it follows the
	 * parallelism: 1.5 times it, rounded up to a power of two, from 128 to
	 * 32768.
	 *
	 * @throws RangeError if `maxParallelism` is not an integer from 1 to
	 * 32768, or is below the operator's parallelism.
	 */
	setMaxParallelism(maxParallelism: number): this {
		this.environment.setNodeMaxParallelism(this.nodeId, maxParallelism);
		return this;
	}

	/**
	 * Gives the operator that produced this stream a stable ID. Restoring a
	 * checkpoint or savepoint matches saved state to operators by this ID.
	 * Without one, the operator gets `auto-<node id>`, which only matches while
	 * the job graph is built the same way, so set it on stateful operators and
	 * sources before the first run.
	 *
	 * @throws TypeError if `uid` is empty or blank.
	 * @throws Error if another operator in this environment has the ID.
	 */
	uid(uid: string): this {
		this.environment.setNodeUid(this.nodeId, uid);
		return this;
	}

	/**
	 * Returns this stream with round-robin partitioning: each subtask of this
	 * operator sends its records to the next operator's subtasks in turn.
	 */
	rebalance(): DataStream<T> {
		return this.withInputPartitioner({ kind: "rebalance" });
	}

	/**
	 * Returns this stream with random partitioning: each record goes to a
	 * random subtask of the next operator.
	 */
	shuffle(): DataStream<T> {
		return this.withInputPartitioner({ kind: "shuffle" });
	}

	/**
	 * Returns this stream with rescale partitioning: each subtask of this
	 * operator sends its records in turn to its own share of the next
	 * operator's subtasks, rather than to all of them as `rebalance()` does.
	 */
	rescale(): DataStream<T> {
		return this.withInputPartitioner({ kind: "rescale" });
	}

	/**
	 * Returns this stream with forward partitioning: each subtask of this
	 * operator sends its records to the subtask with the same index in the
	 * next operator. The job fails if the two run at different parallelisms.
	 */
	forward(): DataStream<T> {
		return this.withInputPartitioner({ kind: "forward" });
	}

	/**
	 * Returns this stream with global partitioning: every record goes to
	 * subtask 0 of the next operator.
	 */
	global(): DataStream<T> {
		return this.withInputPartitioner({ kind: "global" });
	}

	/**
	 * Returns this stream with broadcast partitioning: every subtask of the
	 * next operator receives every record.
	 */
	broadcast(): DataStream<T>;
	/**
	 * Returns a {@link BroadcastStream} to pass to `connect()`, which sends
	 * every record to every subtask of the connected operator. The connected
	 * function can use broadcast state only under these descriptors' names.
	 *
	 * @throws TypeError if a descriptor is not a `MapStateDescriptor`.
	 * @throws Error if two descriptors have the same name.
	 */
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

	/**
	 * Connects a broadcast stream to this one for `process()` with a
	 * `BroadcastProcessFunction`. This stream keeps its partitioning, and
	 * every subtask of the operator receives every broadcast record.
	 *
	 * @throws Error if `stream` belongs to another execution environment.
	 */
	connect<U>(stream: BroadcastStream<U>): BroadcastConnectedStreams<T, U>;
	/**
	 * Connects another stream to this one, so that one operator handles both
	 * with a callback per input: `map()`, `flatMap()`, or `process()`. Each
	 * input keeps its partitioning. Call `keyBy()` on the result to partition
	 * both inputs by key.
	 *
	 * @throws TypeError if `stream` is not a data stream, such as a keyed
	 * stream.
	 * @throws Error if `stream` belongs to another execution environment.
	 */
	connect<U>(stream: DataStream<U>): ConnectedStreams<T, U>;
	connect<U>(
		stream: DataStream<U>,
	): ConnectedStreams<T, U> | BroadcastConnectedStreams<T, U> {
		if (!(stream instanceof DataStream)) {
			throw new TypeError(
				"connect() takes a DataStream or a BroadcastStream. To connect " +
					"keyed streams, connect the streams before keyBy() and call " +
					"keyBy() on the connected streams",
			);
		}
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

	/**
	 * Starts a window join with `stream`. Set the keys with `where()` and
	 * `equalTo()` and the window with `window()`, then emit matching pairs
	 * with `apply()` or `flatApply()`.
	 */
	join<U>(stream: DataStream<U>): JoinedStreams<T, U> {
		return new JoinedStreams(this, stream);
	}

	/**
	 * Starts a window co-group with `stream`. Set the keys with `where()` and
	 * `equalTo()` and the window with `window()`; `apply()` then receives the
	 * records of both inputs for each key and window.
	 */
	coGroup<U>(stream: DataStream<U>): CoGroupedStreams<T, U> {
		return new CoGroupedStreams(this, stream);
	}

	/**
	 * Returns this stream partitioned by a function: each record goes to
	 * subtask `partitioner(keySelector(record), numberOfPartitions)` of the
	 * next operator. The job fails if the partitioner returns anything but an
	 * integer from 0 to `numberOfPartitions - 1`.
	 */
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
		return new DataStream(
			this.environment,
			this.nodeId,
			partitioner,
			this.parallelismTargets,
		);
	}

	/**
	 * Adds an operator that a fused chain runs one element at a time through
	 * `operator`, and that otherwise runs `processElement` over its input.
	 * `processElementInPlaceSync` says that the in-place form never returns a
	 * promise. Returns the operator's node ID.
	 */
	private addElementOperator<U>(
		name: string,
		{ processElement, processElementInPlace }: ElementOperator<T, U>,
		processElementInPlaceSync = false,
	): number {
		return this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			(input) => transformAsyncIterable(input, processElement),
			{
				parallelizable: true,
				inputPartitioner: this.inputPartitioner,
				processElement,
				processElementInPlace,
				processElementInPlaceSync,
			},
		);
	}

	/**
	 * Returns a stream of `mapper`'s result for each record, with the record's
	 * timestamp. Records are mapped one at a time, so a mapper that returns a
	 * promise holds up the next record; use `asyncWait()` to overlap calls.
	 * The default operator name is `"Map"`.
	 *
	 * @example
	 * ```ts
	 * const doubled = env.fromElements(1, 2, 3).map((value) => value * 2);
	 * ```
	 */
	map<U>(mapper: StreamTransform<T, U>, name = "Map"): DataStream<U> {
		return this.environment.stream<U>(
			this.addElementOperator(name, mapOperator(mapper)),
		);
	}

	/** @internal Map records while forwarding the operator's side outputs. */
	mapWithSideOutputs<U>(
		mapper: StreamTransform<T, U>,
		name: string,
	): DataStream<U> {
		const { processElement } = mapOperator(mapper);
		const nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			(input) => transformAsyncIterable(input, processElement),
			{
				parallelizable: true,
				inputPartitioner: this.inputPartitioner,
				sideOutputMode: "forward",
			},
		);
		return this.environment.stream<U>(nodeId);
	}

	/**
	 * Like `map()`, for a mapper that never returns a promise, which lets the
	 * runtime map records without awaiting them. The default operator name is
	 * `"Map"`.
	 */
	mapSync<U>(mapper: (value: T) => U, name = "Map"): DataStream<U> {
		return this.environment.stream<U>(
			this.addElementOperator(name, mapSyncOperator(mapper), true),
		);
	}

	/**
	 * Like `map()`, with a rich function that `createFunction` creates for each
	 * subtask on each execution attempt. Its `open()` gets a runtime context
	 * whose state is operator state, saved with checkpoints. The default
	 * operator name is `"Rich Map"`.
	 */
	mapRich<U>(
		createFunction: () => RichMapFunction<T, U>,
		name = "Rich Map",
	): DataStream<U> {
		return this.richTransform(name, createFunction, mapRichRecord<T, U>);
	}

	/**
	 * Returns a stream of every value in the iterable or async iterable that
	 * `mapper` returns for each record, each with the record's timestamp. The
	 * default operator name is `"Flat Map"`.
	 */
	flatMap<U>(mapper: StreamFlatMap<T, U>, name = "Flat Map"): DataStream<U> {
		const nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			flatMapTransform(mapper),
			{ parallelizable: true, inputPartitioner: this.inputPartitioner },
		);
		return this.environment.stream<U>(nodeId);
	}

	/**
	 * Like `flatMap()`, with a rich function created for each subtask on each
	 * execution attempt, as in `mapRich()`. The default operator name is
	 * `"Rich Flat Map"`.
	 */
	flatMapRich<U>(
		createFunction: () => RichFlatMapFunction<T, U>,
		name = "Rich Flat Map",
	): DataStream<U> {
		return this.richTransform(name, createFunction, flatMapRichRecord<T, U>);
	}

	/**
	 * Returns a stream of the records for which `predicate` returns true. A
	 * type guard narrows the stream's type. The default operator name is
	 * `"Filter"`.
	 */
	filter<S extends T>(
		predicate: (value: T) => value is S,
		name?: string,
	): DataStream<S>;
	filter(predicate: StreamPredicate<T>, name?: string): DataStream<T>;
	filter(predicate: StreamPredicate<T>, name = "Filter"): DataStream<T> {
		const processElement = filterElement(predicate);
		const nodeId = this.environment.addTransform<T, T>(
			this.nodeId,
			name,
			(input) => transformAsyncIterable(input, processElement),
			{
				parallelizable: true,
				inputPartitioner: this.inputPartitioner,
				processElement,
			},
		);
		return this.environment.stream<T>(nodeId);
	}

	/**
	 * Like `filter()`, for a predicate that returns a boolean synchronously.
	 * The default operator name is `"Filter"`.
	 */
	filterSync<S extends T>(
		predicate: (value: T) => value is S,
		name?: string,
	): DataStream<S>;
	filterSync(predicate: (value: T) => boolean, name?: string): DataStream<T>;
	filterSync(predicate: (value: T) => boolean, name = "Filter"): DataStream<T> {
		const processElement = filterSyncElement(predicate);
		const nodeId = this.environment.addTransform<T, T>(
			this.nodeId,
			name,
			(input) => transformAsyncIterable(input, processElement),
			{
				parallelizable: true,
				inputPartitioner: this.inputPartitioner,
				processElement,
				processRecordSync: (record) =>
					predicate(record.value) ? record : undefined,
			},
		);
		return this.environment.stream<T>(nodeId);
	}

	/**
	 * Calls an async function for each record, with up to `options.capacity`
	 * calls in flight per subtask, and emits each result value with the input
	 * record's timestamp. Results come out in input order unless
	 * `options.outputMode` is `"unordered"`; in both modes a watermark waits
	 * for every call before it. Checkpoints save the records still in flight,
	 * and a restore calls them again before reading new input. The default
	 * operator name is `"Async Wait"`.
	 *
	 * Pass a factory to give each subtask its own function. A single function
	 * works only at parallelism 1; execution fails otherwise.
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
				rescaleState: asyncWaitStateRescaler<T>(createFunction),
				inputPartitioner: this.inputPartitioner,
			},
		);
		return this.environment.stream<U>(nodeId);
	}

	/**
	 * Like `filter()`, with a rich function created for each subtask on each
	 * execution attempt, as in `mapRich()`. A `filter` that is a type guard
	 * narrows the stream's type. The default operator name is
	 * `"Rich Filter"`.
	 */
	filterRich<S extends T>(
		createFunction: () => RichFunction & {
			filter: (value: T) => value is S;
		},
		name?: string,
	): DataStream<S>;
	filterRich(
		createFunction: () => RichFilterFunction<T>,
		name?: string,
	): DataStream<T>;
	filterRich(
		createFunction: () => RichFilterFunction<T>,
		name = "Rich Filter",
	): DataStream<T> {
		return this.richTransform(name, createFunction, filterRichRecord<T>);
	}

	/**
	 * Adds an operator that runs a rich function, created for each subtask on
	 * each execution attempt, on each record. Its state is operator state.
	 */
	private richTransform<U, F extends RichFunction>(
		name: string,
		createFunction: () => F,
		transformRecord: (
			operator: F,
			record: StreamRecord<T>,
		) => AsyncIterable<StreamElement<U>>,
	): DataStream<U> {
		let nodeId = 0;
		nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			richOperatorTransform(
				createFunction,
				() => nodeId,
				name,
				transformRecord,
			),
			{
				parallelizable: true,
				rescaleState: richOperatorStateRescaler(createFunction),
				inputPartitioner: this.inputPartitioner,
			},
		);
		return this.environment.stream<U>(nodeId);
	}

	/**
	 * Runs a {@link ProcessFunction} on each record. It can emit any number of
	 * records, which take the input record's timestamp unless given one, send
	 * side outputs with `context.output()`, and keep operator state through
	 * the runtime context that `open()` gets. Timers need a keyed stream:
	 * registering one here throws. The default operator name is
	 * `"Process Function"`.
	 *
	 * Pass a factory to give each subtask its own function. A single function
	 * works only at parallelism 1; execution fails otherwise.
	 */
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
				rescaleState: richOperatorStateRescaler(createProcessor),
				inputPartitioner: this.inputPartitioner,
				sideOutputMode: "emit",
			},
		);
		return this.environment.stream<OUT>(nodeId);
	}

	/**
	 * Returns this stream with each record's timestamp set to what `assigner`
	 * returns. It emits no watermarks: follow it with `withWatermarks()`, or
	 * use `assignTimestampsAndWatermarks()`. The job fails on a timestamp that
	 * is not a safe integer. The default operator name is
	 * `"Timestamp Assigner"`.
	 */
	assignTimestamps(
		assigner: TimestampAssigner<T>,
		name = "Timestamp Assigner",
	): DataStream<T> {
		return this.eventTimeStream(
			this.addElementOperator(name, assignTimestampsOperator(assigner)),
		);
	}

	/**
	 * Like `assignTimestamps()`, for an assigner that never returns a promise,
	 * which lets the runtime assign timestamps without awaiting them.
	 */
	assignTimestampsSync(
		assigner: (
			value: T,
			previousTimestamp: number | undefined,
		) => number | Date,
		name = "Timestamp Assigner",
	): DataStream<T> {
		return this.eventTimeStream(
			this.addElementOperator(
				name,
				assignTimestampsSyncOperator(assigner),
				true,
			),
		);
	}

	/**
	 * Returns this stream with watermarks that `strategy` generates. When the
	 * strategy has a timestamp assigner (`withTimestampAssigner()`), records
	 * first get timestamps from it, in an operator named
	 * `"<name> Timestamp Assigner"`, as `fromSource()` does. Otherwise the
	 * watermarks follow the timestamps records already carry, and the job
	 * fails on a record without a timestamp unless the strategy is
	 * `noWatermarks()`. Watermarks are tracked per source split, and the
	 * generator's state is saved with checkpoints. The default operator name
	 * is `"Watermark Generator"`.
	 */
	withWatermarks(
		strategy: WatermarkStrategy<T>,
		name = "Watermark Generator",
	): DataStream<T> {
		const assigner = strategy.timestampAssigner;
		if (!assigner) return this.generateWatermarks(strategy, name);
		return this.assignTimestamps(
			(event, previousTimestamp) => assigner(event, previousTimestamp),
			`${name} Timestamp Assigner`,
		).generateWatermarks(strategy, name);
	}

	/**
	 * @internal Generates watermarks from the timestamps records carry,
	 * without the strategy's timestamp assigner. Upstream operators'
	 * watermarks are ignored; `followsSource` keeps the ones a source emits
	 * when `fromSource()` was given the strategy.
	 */
	generateWatermarks(
		strategy: WatermarkStrategy<T>,
		name: string,
		followsSource = false,
	): DataStream<T> {
		let nodeId = 0;
		nodeId = this.environment.addTransform<T, T>(
			this.nodeId,
			name,
			(input, context) =>
				generateSplitAwareWatermarks(
					input,
					context,
					strategy,
					nodeId,
					followsSource,
				),
			{
				parallelizable: true,
				rescaleState: parallelismStateRescaler(rescaleWatermarkGeneratorState),
				inputPartitioner: this.inputPartitioner,
				watermarkAlignment: strategy.watermarkAlignment,
			},
		);
		return this.eventTimeStream(nodeId);
	}

	/**
	 * Assigns timestamps with `assigner`, then generates watermarks with
	 * `strategy`, as operators named `"<name> Timestamp Assigner"` and
	 * `"<name> Generator"`; `assigner` replaces any timestamp assigner the
	 * strategy has.
	 * `setParallelism()` on the result sets both. Give them the parallelism
	 * of their input, so that each generator reads one input partition in
	 * order. The default name is `"Timestamps and Watermarks"`.
	 */
	assignTimestampsAndWatermarks(
		assigner: TimestampAssigner<T>,
		strategy: WatermarkStrategy<T>,
		name = "Timestamps and Watermarks",
	): DataStream<T> {
		return this.assignTimestamps(
			assigner,
			`${name} Timestamp Assigner`,
		).generateWatermarks(strategy, `${name} Generator`);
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
			...(this.inputPartitioner ? [] : this.parallelismTargets),
			nodeId,
		]);
	}

	/**
	 * Partitions the stream by the key `selector` returns, for keyed state,
	 * rolling aggregations, windows, and keyed process functions. Keys are
	 * compared by value, so equal objects are one key. Operators on the
	 * returned stream run at parallelism 1; its `setParallelism()` returns a
	 * keyed stream whose operators run at another.
	 *
	 * @example
	 * ```ts
	 * const totals = env
	 *   .fromElements({ id: "a", amount: 12 }, { id: "a", amount: 34 })
	 *   .keyBy((purchase) => purchase.id)
	 *   .reduce((total, purchase) => ({
	 *     ...purchase,
	 *     amount: total.amount + purchase.amount,
	 *   }));
	 * ```
	 */
	keyBy<K>(selector: (value: T) => MaybePromise<K>): KeyedStream<K, T> {
		return new KeyedStream(this, selector);
	}

	/**
	 * Same as `keyBy()`, but typed to accept only a selector that returns the
	 * key itself rather than a promise.
	 */
	keyBySync<K>(selector: (value: T) => K): KeyedStream<K, T> {
		return new KeyedStream(this, selector, 1, true);
	}

	/**
	 * Detects `pattern` across the whole stream, as one key at parallelism 1,
	 * and returns its matches for `select()`. Use `keyBy(...).match()` to
	 * match each key separately. The default operator name lists the stage
	 * names, as in `"CEP Pattern start → end"`.
	 */
	match(pattern: Pattern<T>, name?: string): PatternStream<T> {
		return this.keyBySync(() => 0).match(pattern, name);
	}

	/**
	 * Groups the whole stream into event-time windows of `sizeMs`, aligned to
	 * the epoch plus `offsetMs`. A window holds the timestamps in
	 * `[start, start + sizeMs)` and fires once the watermark reaches its last
	 * millisecond. All records go to one window operator at parallelism 1;
	 * use `keyBy(...).windowTumbling()` for parallel windows by key.
	 *
	 * @throws RangeError if `sizeMs` is not a positive safe integer or
	 * `offsetMs` is not a safe integer.
	 */
	windowTumbling(
		sizeMs: number,
		offsetMs = 0,
	): TimeWindowedStream<undefined, T> {
		validateWindow(sizeMs, offsetMs);
		return new TimeWindowedStream(this, undefined, sizeMs, offsetMs);
	}

	/** Create one never-firing global window for the whole stream. */
	windowGlobal(): TimeWindowedStream<undefined, T> {
		return new TimeWindowedStream(
			this,
			undefined,
			0,
			0,
			globalWindowAssigner(),
		);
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

	/**
	 * Groups the whole stream into event-time windows of `sizeMs` that start
	 * every `slideMs`, aligned to the epoch plus `offsetMs`, so a record can
	 * fall in several windows. All records go to one window operator at
	 * parallelism 1; use `keyBy(...).windowSliding()` for parallel windows by
	 * key.
	 *
	 * @throws RangeError if `sizeMs` or `slideMs` is not a positive safe
	 * integer, or `offsetMs` is not a safe integer.
	 */
	windowSliding(
		sizeMs: number,
		slideMs: number,
		offsetMs = 0,
	): TimeWindowedStream<undefined, T> {
		return new TimeWindowedStream(
			this,
			undefined,
			sizeMs,
			offsetMs,
			slidingWindowAssigner(sizeMs, slideMs, offsetMs),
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
	): TimeWindowedStream<undefined, T> {
		return new TimeWindowedStream(
			this,
			undefined,
			sizeMs,
			offsetMs,
			slidingWindowAssigner(sizeMs, slideMs, offsetMs),
			1,
			"processing-time",
		);
	}

	/**
	 * Groups the whole stream into event-time session windows. A record's
	 * session covers `[timestamp, timestamp + gapMs)`, and sessions that
	 * overlap or touch merge. All records go to one window operator at
	 * parallelism 1; use `keyBy(...).windowSession()` for sessions by key.
	 *
	 * @throws RangeError if `gapMs` is not a positive safe integer.
	 */
	windowSession(gapMs: number): TimeWindowedStream<undefined, T>;
	/**
	 * Like `windowSession(gapMs)`, with each record's gap chosen by
	 * `gapForValue`. The job fails if it returns anything but a positive safe
	 * integer.
	 */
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

	/**
	 * Like `windowSession()`, but in processing time: a record's session
	 * starts when it arrives, and sessions fire on the runtime clock.
	 *
	 * @throws RangeError if `gapMs` is not a positive safe integer.
	 */
	windowSessionProcessingTime(gapMs: number): TimeWindowedStream<undefined, T>;
	/**
	 * Like `windowSessionProcessingTime(gapMs)`, with each record's gap chosen
	 * by `gapForValue`. The job fails if it returns anything but a positive
	 * safe integer.
	 */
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

	/**
	 * Returns the records that the operator that produced this stream sent to
	 * the side output `tag`, with their timestamps. Call it on the stream that
	 * operator returned: other operators drop side outputs. The side-output
	 * stream runs at parallelism 1, which cannot be changed.
	 */
	getSideOutput<U>(tag: OutputTag<U>): DataStream<U> {
		const nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			`Side Output ${tag.id}`,
			sideOutputTransform<T, U>(tag),
			{ inputPartitioner: this.inputPartitioner, sideOutputMode: "accept" },
		);
		return this.environment.stream<U>(nodeId);
	}

	/**
	 * Merges this stream with `others` into one stream that interleaves their
	 * records. The union runs at parallelism 1, which cannot be changed, and
	 * ignores partitionings set on its inputs. With no `others`, it returns
	 * this stream.
	 *
	 * @throws Error if a stream belongs to another execution environment.
	 */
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
		nameOrOptions: string | SinkToOptions = sink.name ?? "Sink",
	): DataStreamSink<T, TResult | SinkFactoryValue<TResult>> {
		const options =
			typeof nameOrOptions === "string" ? undefined : nameOrOptions;
		const name =
			typeof nameOrOptions === "string"
				? nameOrOptions
				: (nameOrOptions.name ?? sink.name ?? "Sink");
		return this.environment.registerSink(
			this.nodeId,
			sink,
			name,
			this.inputPartitioner,
			options?.deliveryGuarantee,
		);
	}

	/**
	 * Writes the stream to a sink that calls `consume` for each record, with
	 * its timestamp and the sink context, and waits for it. The sink runs as
	 * one writer, at parallelism 1. Its value is the number of records it
	 * handled. The default sink name is `"For Each Sink"`.
	 */
	forEach(
		consume: (
			value: T,
			timestamp: number | undefined,
			context: SinkContext,
		) => MaybePromise<void>,
		name = "For Each Sink",
	): DataStreamSink<T, number> {
		return this.sinkTo(forEachRecordSink(consume, name), name);
	}
}

/**
 * A stream to broadcast, with its broadcast state descriptors, made by
 * `DataStream.broadcast(...descriptors)`. Pass it to `connect()`: only the
 * connected operator receives it broadcast. Used as a plain `DataStream`, it
 * keeps the partitioning of the stream it came from.
 */
export class BroadcastStream<T> extends DataStream<T> {
	/**
	 * The descriptors given to `broadcast()`: the only broadcast state the
	 * connected function can use.
	 */
	readonly stateDescriptors: readonly AnyMapStateDescriptor[];

	/** @internal Created by the stream API, not by callers. */
	constructor(
		stream: DataStream<T>,
		stateDescriptors: readonly AnyMapStateDescriptor[],
	) {
		super(
			stream.environment,
			stream.nodeId,
			stream.inputPartitioner,
			stream.parallelismTargets,
		);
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

/**
 * A sink in the job graph, returned by `sinkTo()` and `forEach()`. `T` is
 * the type of the records it writes, and `TValue` the type of the value the
 * sink returns, which `valueFrom()` reads after the job.
 */
export class DataStreamSink<T = unknown, TValue = unknown> {
	/**
	 * Type marker only; never set at runtime. It makes a sink of `T` records
	 * assignable only to sinks of `T` or a wider type.
	 */
	declare readonly __recordType?: () => T;

	/** @internal Created by the stream API, not by callers. */
	constructor(
		/** The sink's ID, unique in its environment and counted from 1. */
		readonly id: number,
		/** The ID of the operator whose output the sink writes. */
		readonly nodeId: number,
		/**
		 * The sink's name. Checkpoints save the sink's state under it unless
		 * the sink sets a `stateKey`.
		 */
		readonly name: string,
		private readonly environment?: StreamExecutionEnvironment,
	) {}

	/**
	 * Sets how many writers run the sink. Only a sink factory can run more
	 * than one.
	 *
	 * @throws RangeError if `parallelism` is not an integer from 1 to 32768.
	 * @throws Error if `parallelism` is above 1 and the sink is not a factory.
	 */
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
