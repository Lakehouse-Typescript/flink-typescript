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
	RichFunction,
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
	 * @throws Error if `stream` belongs to another execution environment.
	 */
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
		return new DataStream(this.environment, this.nodeId, partitioner);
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

	/**
	 * Like `map()`, for a mapper that never returns a promise, which lets the
	 * runtime map records without awaiting them. The default operator name is
	 * `"Map"`.
	 */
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

	/**
	 * Returns a stream of every value in the iterable or async iterable that
	 * `mapper` returns for each record, each with the record's timestamp. The
	 * default operator name is `"Flat Map"`.
	 */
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
			},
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
		let nodeId = 0;
		nodeId = this.environment.addTransform<T, U>(
			this.nodeId,
			name,
			richOperatorTransform(
				createFunction,
				() => nodeId,
				name,
				async function* (operator, element) {
					const mapped = operator.flatMap(element.value);
					const values = isPromiseLike(mapped) ? await mapped : mapped;
					if (!Array.isArray(values)) {
						for await (const value of values) {
							yield recordElement({ ...element, value });
						}
						return;
					}
					for (const item of values as readonly MaybePromise<U>[]) {
						const value = isPromiseLike(item) ? await item : item;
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
	 * without the strategy's timestamp assigner.
	 */
	generateWatermarks(
		strategy: WatermarkStrategy<T>,
		name: string,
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
			...this.parallelismTargets,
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
		return new KeyedStream(this, selector);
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
		return new TimeWindowedStream(this, undefined, 0, 0, {
			kind: "global",
			descriptor: "global",
		});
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
		validateSlidingWindow(sizeMs, slideMs, offsetMs);
		return new TimeWindowedStream(this, undefined, sizeMs, offsetMs, {
			kind: "sliding",
			sizeMs,
			slideMs,
			offsetMs,
			descriptor: `sliding:${sizeMs}:${slideMs}:${offsetMs}`,
		});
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
	/** @internal Created by the stream API, not by callers. */
	constructor(
		private readonly input: DataStream<T>,
		private readonly selector: (value: T) => MaybePromise<K>,
		private readonly parallelism = 1,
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
		return new KeyedStream(this.input, selector, this.parallelism);
	}

	/**
	 * Like `DataStream.map()`, run at this stream's parallelism with the
	 * records partitioned by key. The result's parallelism is fixed, so set it
	 * on this stream first. The default operator name is `"Keyed Map"`.
	 */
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

	/**
	 * Like `DataStream.flatMap()`, run at this stream's parallelism with the
	 * records partitioned by key. The default operator name is
	 * `"Keyed Flat Map"`.
	 */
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

	/**
	 * Like `mapRich()`, for a rich flat map function with keyed state. The
	 * default operator name is `"Keyed Rich Flat Map"`.
	 */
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

	/**
	 * Like `DataStream.assignTimestamps()`, run at this stream's parallelism
	 * with the records partitioned by key. The result is not keyed. The
	 * default operator name is `"Keyed Timestamp Assigner"`.
	 */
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
		return this.aggregateNumericField("sum", selectorOrName, update, name);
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
		return this.aggregateComparableField("min", selectorOrName, update, name);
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
		return this.aggregateComparableField("max", selectorOrName, update, name);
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

	/**
	 * Detects `pattern` separately for each key and returns its matches for
	 * `select()`. Partial matches are keyed state, saved with checkpoints.
	 * Without `within()`, records match in arrival order. With it, each record
	 * needs a timestamp, waits until the watermark passes it, and then matches
	 * in timestamp order; records at or behind the watermark are dropped. The
	 * default
	 * operator name lists the stage names, as in `"CEP Pattern start → end"`.
	 */
	match(pattern: Pattern<T>, name?: string): PatternStream<T> {
		const definition = pattern.compile();
		const matches = this.process(
			() => createPatternProcessFunction<K, T>(definition),
			name ??
				`CEP Pattern ${definition.stages.map((stage) => stage.name).join(" → ")}`,
		);
		return new PatternStream(matches);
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
		);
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
