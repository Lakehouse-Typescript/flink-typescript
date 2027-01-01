import type { Counter } from "./metrics.js";
import {
	KAFKA_PARTITION_PROTOCOL,
	kafkaPartitionOwner,
	loadKafkaPartitionAssigner,
	type KafkaPartitionAssigner,
} from "./kafka-partition-assigner.js";
import { validateParallelism } from "./local-exchange.js";
import {
	initializeKafkaOffsets,
	type KafkaOffsetAdmin,
} from "./kafka-offset-initializer.js";
import type {
	CheckpointableStreamSource,
	MaybePromise,
	ParallelCheckpointableStreamSource,
	SinkWriterContext,
	SourceContext,
	StreamCheckpointBarrier,
	StreamSinkFactory,
	StreamSourceEvent,
} from "./types.js";

/** A Kafka record key or value as text or bytes, or `null` when it has none. */
export type KafkaByteValue = string | Uint8Array | null;
/**
 * A Kafka header value. An array holds every value of a header that appears
 * more than once.
 */
export type KafkaHeaderValue =
	| string
	| Uint8Array
	| null
	| readonly (string | Uint8Array | null)[]
	| undefined;

/** A Kafka record in the shape KafkaJS reads and writes. */
export interface KafkaMessage {
	/** Record key; `null` or absent for a record without a key. */
	readonly key?: KafkaByteValue | undefined;
	/** Record value; `null` for a tombstone. */
	readonly value: KafkaByteValue;
	/**
	 * Partition to write to. When it is absent, the producer's partitioner
	 * chooses one. Records read by the source carry their partition in
	 * {@link KafkaSourceRecord} instead.
	 */
	readonly partition?: number | undefined;
	/**
	 * Record timestamp in milliseconds since the Unix epoch, as a decimal
	 * string. The source emits it as the record's event timestamp when it is
	 * a safe integer.
	 */
	readonly timestamp?: string | undefined;
	/** Record headers by name. */
	readonly headers?: Readonly<Record<string, KafkaHeaderValue>> | undefined;
}

/** A position in one topic partition. */
export interface KafkaOffset {
	/** The topic name. */
	readonly topic: string;
	/** The partition number within the topic. */
	readonly partition: number;
	/** The offset of the next record to consume. */
	readonly offset: string;
}

/** A record fetched by the Kafka source, as `deserialize` receives it. */
export interface KafkaSourceRecord {
	/** The topic the record was read from. */
	readonly topic: string;
	/** The partition the record was read from. */
	readonly partition: number;
	/** The record, with its offset as a decimal string. */
	readonly message: KafkaMessage & { readonly offset: string };
}

export interface KafkaBatch {
	readonly topic: string;
	readonly partition: number;
	/** Offset the fetch asked for. Every message is at or after it. */
	readonly fetchedOffset?: string;
	readonly messages: readonly (KafkaMessage & { readonly offset: string })[];
}

export interface KafkaEachBatchPayload {
	readonly batch: KafkaBatch;
	resolveOffset(offset: string): void;
	heartbeat(): Promise<void>;
	isRunning(): boolean;
	isStale(): boolean;
}

export interface KafkaConsumerRunOptions {
	readonly autoCommit: false;
	readonly eachBatchAutoResolve: false;
	readonly partitionsConsumedConcurrently?: number;
	readonly eachBatch: (payload: KafkaEachBatchPayload) => Promise<void>;
}

/** Structural subset of the KafkaJS Consumer API used by `kafkaSource()`. */
export interface KafkaConsumerClient {
	/** Connect to the brokers. The source calls it once when it opens. */
	connect(): MaybePromise<void>;
	/**
	 * Subscribe to one topic. The source calls it once for each configured
	 * topic, before `run()`.
	 */
	subscribe(options: {
		readonly topic: string;
		readonly fromBeginning?: boolean;
	}): MaybePromise<void>;
	/**
	 * Start consuming. The source turns off auto commit and automatic offset
	 * resolution, and receives records through `eachBatch`. A rejection
	 * fails the source.
	 */
	run(options: KafkaConsumerRunOptions): MaybePromise<void>;
	/**
	 * Commit offsets to the consumer group; each offset is the next record
	 * to read. The source calls it in the background after a checkpoint
	 * completes.
	 */
	commitOffsets(offsets: readonly KafkaOffset[]): MaybePromise<void>;
	/**
	 * Move an assigned partition to an offset. The source seeks on group join
	 * and after a consumer restart, before fetching from the saved position.
	 */
	seek(offset: KafkaOffset): MaybePromise<void>;
	/** Pause or resume partitions when watermark alignment requests it. */
	pause?(
		topics: Array<{ topic: string; partitions: number[] }>,
	): MaybePromise<void>;
	resume?(
		topics: Array<{ topic: string; partitions: number[] }>,
	): MaybePromise<void>;
	/** Stop consuming. The source calls it when it closes or a batch fails. */
	stop(): MaybePromise<void>;
	/** Disconnect from the brokers. The source calls it after `stop()` on close. */
	disconnect(): MaybePromise<void>;
	/**
	 * Subscribe to a KafkaJS consumer instrumentation event and return a
	 * function that removes the listener. The source subscribes to two:
	 *
	 * - `consumer.crash`: KafkaJS `run()` resolves once the consumer joins its
	 *   group, so a later crash reaches the source only through this event.
	 * - `consumer.group_join`: after each rebalance, KafkaJS reads from the
	 *   group's committed offsets, or from `fromBeginning` where there are
	 *   none. The source seeks each assigned partition to its next unread record.
	 *
	 * Without `on`, the source cannot see crashes or rebalances.
	 */
	on?(
		eventName: "consumer.crash" | "consumer.group_join",
		listener: (event: {
			readonly payload: {
				/** For `consumer.crash`: the error that crashed the consumer. */
				readonly error?: unknown;
				/**
				 * For `consumer.crash`: whether KafkaJS restarts the consumer after
				 * the crash.
				 */
				readonly restart?: boolean;
				/** Partitions assigned by KafkaJS after a group join. */
				readonly memberAssignment?: Readonly<Record<string, readonly number[]>>;
				/** The partition assignment protocol selected by the group. */
				readonly groupProtocol?: string;
				/** The consumer group selected for this join. */
				readonly groupId?: string;
			};
		}) => void,
	): () => void;
}

/**
 * Create the consumer for one source execution. The source calls it each
 * time it opens, including after a restart, so each execution owns its
 * consumer.
 */
export type KafkaConsumerFactory = (
	context: SourceContext,
) => MaybePromise<KafkaConsumerClient>;

/** A completed checkpoint's offsets whose commit to Kafka failed. */
export interface KafkaOffsetCommitFailure {
	/** The completed checkpoint whose offsets the source tried to commit. */
	readonly checkpointId: bigint;
	/** The checkpoint's offsets: the next record to read in each partition. */
	readonly offsets: readonly KafkaOffset[];
}

/** Options for {@link kafkaSource}. */
export interface KafkaSourceOptions<T> {
	/** Creates the KafkaJS consumer for each source execution. */
	readonly createConsumer: KafkaConsumerFactory;
	/** Topics to subscribe to, by exact name. At least one is required. */
	readonly topics: readonly string[];
	/**
	 * Where a partition starts when the consumer group has no committed
	 * offset for it: `true` reads from the earliest retained offset, `false`
	 * from the latest. Defaults to the KafkaJS default, `false`. On recovery
	 * the source passes `true`, and partitions saved in the checkpoint start
	 * at their saved offsets instead.
	 */
	readonly fromBeginning?: boolean;
	/**
	 * Deserialized records the source buffers ahead of the job. When the
	 * buffer is full, the consumer waits and keeps sending heartbeats.
	 * Defaults to 256.
	 */
	readonly maxBufferedRecords?: number;
	/**
	 * Partitions the single consumer processes at once, passed to KafkaJS
	 * `consumer.run()`. Defaults to the KafkaJS default of 1.
	 */
	readonly partitionsConsumedConcurrently?: number;
	/**
	 * Convert a fetched record to a stream value. The source calls it in
	 * offset order within each partition; an error fails the source.
	 */
	readonly deserialize: (record: KafkaSourceRecord) => MaybePromise<T>;
	/**
	 * Not read by the source. Name the source stream with the `name`
	 * argument of `fromSource()` instead.
	 */
	readonly name?: string;
	/**
	 * Observe a failed offset commit. Commits only report progress to the
	 * consumer group; recovery reads offsets from checkpoint state, so a failed
	 * commit never fails the checkpoint or the job. Without this callback the
	 * source logs a warning for the first failure after a successful commit,
	 * and a note when commits succeed again.
	 */
	readonly onCommitError?: (
		error: unknown,
		failure: KafkaOffsetCommitFailure,
	) => void;
}

/** Options for a Kafka source with one consumer per source subtask. */
export interface KafkaParallelSourceOptions<T>
	extends Omit<KafkaSourceOptions<T>, "createConsumer"> {
	/** Exclusive consumer group used by all source subtasks. */
	readonly groupId: string;
	/** Create an admin client to resolve starting offsets, including idle partitions. */
	readonly createAdmin: (
		context: SourceContext,
	) => MaybePromise<KafkaOffsetAdmin>;
	/** Configure the consumer with the supplied KafkaJS partition assigner. */
	readonly createConsumer: (
		context: SourceContext,
		partitionAssigner: KafkaPartitionAssigner,
	) => MaybePromise<KafkaConsumerClient>;
}

interface KafkaSourceOwner {
	readonly index: number;
	readonly parallelism: number;
	readonly groupId: string;
	readonly createAdmin: KafkaParallelSourceOptions<unknown>["createAdmin"];
}

interface KafkaSourceState {
	readonly kind: "flink-typescript.kafka-source.v1";
	readonly offsets: readonly KafkaOffset[];
}

interface QueuedKafkaRecord<T> {
	readonly kind: "record";
	readonly value: T;
	readonly timestamp?: number;
	readonly offset: KafkaOffset;
}

interface QueuedKafkaStatus {
	readonly kind: "watermark-status";
	readonly status: "active" | "idle";
	readonly splitId: string;
}

interface KafkaSourceRuntime<T> {
	readonly context: SourceContext;
	readonly consumer: KafkaConsumerClient;
	readonly queue: AsyncBoundedQueue<QueuedKafkaRecord<T> | QueuedKafkaStatus>;
	readonly assignedPartitions: Set<string>;
	/** Splits that watermark alignment paused, to pause again after a restart. */
	readonly pausedSplits: Set<string>;
	/**
	 * Positions to seek to on the first batch of each partition: restored
	 * checkpoint offsets, or the queued offsets after the consumer rejoined
	 * its group or KafkaJS restarted a crashed consumer.
	 */
	readonly seekOffsets: Map<string, KafkaOffset>;
	readonly seekedPartitions: Set<string>;
	/** Seeks requested at group join, before Kafka fetches the first batch. */
	readonly pendingSeeks: Map<string, Promise<void>>;
	readonly emittedOffsets: Map<string, KafkaOffset>;
	generation: number;
	readonly queuedOffsets: Map<string, KafkaOffset>;
	readonly checkpointStates: Map<bigint, KafkaSourceState>;
	readonly commitsSucceeded: Counter | undefined;
	readonly commitsFailed: Counter | undefined;
	lastCompletedCheckpointId: bigint;
	/** Newest completed checkpoint whose offsets still need a commit. */
	pendingCommit: KafkaOffsetCommitFailure | undefined;
	/** Whether `commitLoop` is still committing pending checkpoints. */
	committing: boolean;
	/** The most recent background commit loop; it never rejects. */
	commitLoop: Promise<void> | undefined;
	/** Failed commits since the last successful one. */
	failedCommitsInARow: number;
	/** Whether a warning was logged for the current run of failed commits. */
	commitFailureLogged: boolean;
	/** Remove the consumer event listeners. */
	removeListeners: (() => void)[];
	runPromise?: Promise<void>;
	stopped: boolean;
}

/**
 * Create a checkpoint-aware Kafka source for a KafkaJS consumer factory.
 * The source commits offsets when the matching stream checkpoint completes.
 *
 * A checkpoint saves the next offset of each partition the source has
 * emitted from. Recovery seeks those partitions back to the saved offsets,
 * so records emitted after the last completed checkpoint are read again.
 * Offset commits only report progress to the consumer group: they run in
 * the background, never fail a checkpoint, and do not happen without
 * checkpointing. The source runs at parallelism 1.
 *
 * @throws Error if `topics` is empty or contains an empty name.
 * @throws RangeError if `maxBufferedRecords` or
 * `partitionsConsumedConcurrently` is not a positive safe integer.
 * @example
 * ```ts
 * const kafka = new Kafka({ brokers: ['localhost:9092'] });
 * const orders = kafkaSource({
 *   createConsumer: () => kafka.consumer({ groupId: 'order-analytics' }),
 *   topics: ['orders'],
 *   deserialize: ({ message }) => {
 *     if (message.value === null) throw new Error('Order has no value');
 *     return JSON.parse(Buffer.from(message.value).toString('utf8'));
 *   },
 * });
 * env.fromSource(orders, 'Kafka Orders');
 * ```
 */
export function kafkaSource<T>(
	options: KafkaSourceOptions<T>,
): CheckpointableStreamSource<T> {
	return createKafkaSource(options);
}

function createKafkaSource<T>(
	options: KafkaSourceOptions<T>,
	owner?: KafkaSourceOwner,
): CheckpointableStreamSource<T> {
	const bufferCapacity = validateKafkaSourceOptions(options);
	const restoredStates = new Map<string, KafkaSourceState>();
	const runtimes = new Map<string, KafkaSourceRuntime<T>>();

	const source: CheckpointableStreamSource<T> = {
		checkpointMode: "read-boundary",
		supportsRestore: true,
		async restoreState(state, context) {
			const restored = readKafkaSourceState(state);
			if (restored) restoredStates.set(context.executionId, restored);
			else restoredStates.delete(context.executionId);
		},
		async openWithCheckpoints(context) {
			if (runtimes.has(context.executionId)) {
				throw new Error(
					`Kafka source is already open for execution ${context.executionId}`,
				);
			}
			const restored = restoredStates.get(context.executionId);
			const isRestoring =
				restored !== undefined || context.restoredCheckpointId !== undefined;
			const offsets = owner
				? await initializeKafkaReader(
						owner,
						options,
						context,
						restored?.offsets ?? [],
						isRestoring,
					)
				: (restored?.offsets ?? []);
			context.signal.throwIfAborted();
			const consumer = await options.createConsumer(context);
			const runtime = createKafkaSourceRuntime<T>(
				context,
				consumer,
				bufferCapacity,
				offsets,
			);
			runtimes.set(context.executionId, runtime);
			restoredStates.delete(context.executionId);

			try {
				await startKafkaConsumer(
					runtime,
					options,
					// A parallel source resolves its own starting offsets, so this
					// only decides where partitions found later start.
					isRestoring || owner ? true : options.fromBeginning,
					owner,
				);
			} catch (error) {
				runtime.queue.fail(error);
				await stopKafkaConsumer(runtime).catch(() => {});
				runtimes.delete(context.executionId);
				throw error;
			}

			return kafkaSourceEvents(runtime);
		},
		snapshotState(_context, checkpointId) {
			const runtime = runtimeFor(runtimes, _context);
			const state = makeKafkaSourceState(runtime.emittedOffsets.values());
			if (checkpointId !== undefined) {
				runtime.checkpointStates.set(checkpointId, state);
			}
			return state;
		},
		prepareCheckpoint(state, checkpointId, context) {
			runtimeFor(runtimes, context).checkpointStates.set(
				checkpointId,
				state as KafkaSourceState,
			);
			return state;
		},
		async pauseOrResumeSplits(splitsToPause, splitsToResume, context) {
			const { consumer, pausedSplits } = runtimeFor(runtimes, context);
			if (splitsToPause.length) {
				if (!consumer.pause)
					throw new Error("Kafka consumer does not support partition pausing");
				for (const splitId of splitsToPause) pausedSplits.add(splitId);
				await consumer.pause(kafkaSplitControls(splitsToPause));
			}
			if (splitsToResume.length) {
				if (!consumer.resume)
					throw new Error("Kafka consumer does not support partition resuming");
				for (const splitId of splitsToResume) pausedSplits.delete(splitId);
				await consumer.resume(kafkaSplitControls(splitsToResume));
			}
		},
		notifyCheckpointComplete(checkpointId, context) {
			const runtime = findRuntime(runtimes, context);
			if (!runtime || checkpointId <= runtime.lastCompletedCheckpointId) return;
			const state = runtime.checkpointStates.get(checkpointId);
			if (!state) return;
			runtime.lastCompletedCheckpointId = checkpointId;
			for (const savedId of runtime.checkpointStates.keys()) {
				if (savedId <= checkpointId) runtime.checkpointStates.delete(savedId);
			}
			if (state.offsets.length > 0) {
				scheduleOffsetCommit(
					runtime,
					{ checkpointId, offsets: [...state.offsets] },
					options.onCommitError,
				);
			}
		},
		notifyCheckpointAborted(checkpointId, context) {
			findRuntime(runtimes, context)?.checkpointStates.delete(checkpointId);
		},
		async close(context) {
			const runtime = runtimes.get(context.executionId);
			if (!runtime) return;
			runtimes.delete(context.executionId);
			restoredStates.delete(context.executionId);
			runtime.stopped = true;
			runtime.queue.close();
			// Let the newest checkpoint's offsets reach Kafka before stopping.
			await runtime.commitLoop;
			await stopKafkaConsumer(runtime);
		},
	};

	return source;
}

/**
 * Read Kafka partitions with one consumer per source subtask. Configure each
 * consumer with the supplied partition assigner and the same exclusive group ID.
 */
export function kafkaParallelSource<T>(
	options: KafkaParallelSourceOptions<T>,
): ParallelCheckpointableStreamSource<T> {
	if (!options.groupId.trim())
		throw new Error("Kafka source requires a non-empty group ID");
	const reader = (index: number, parallelism: number) =>
		createKafkaSource(
			{
				...options,
				createConsumer: async (context) =>
					options.createConsumer(
						context,
						await loadKafkaPartitionAssigner(index, parallelism),
					),
			},
			{
				index,
				parallelism,
				groupId: options.groupId,
				createAdmin: options.createAdmin,
			},
		);
	const single = reader(0, 1);
	return {
		...single,
		createSubtaskSources(parallelism) {
			validateParallelism(parallelism);
			return Array.from({ length: parallelism }, (_, index) =>
				reader(index, parallelism),
			);
		},
		rescaleSubtaskStates: rescaleKafkaSourceStates,
	};
}

async function initializeKafkaReader<T>(
	owner: KafkaSourceOwner,
	options: KafkaSourceOptions<T>,
	context: SourceContext,
	restored: readonly KafkaOffset[],
	restoring: boolean,
): Promise<KafkaOffset[]> {
	const owns = (topic: string, partition: number) =>
		options.topics.includes(topic) &&
		kafkaPartitionOwner(topic, partition, owner.parallelism) === owner.index;
	const initial = await initializeKafkaOffsets(
		await owner.createAdmin(context),
		owner.groupId,
		options.topics,
		options.fromBeginning,
		restoring,
		owns,
		context.signal,
	);
	const offsets = new Map(initial.map((offset) => [offsetKey(offset), offset]));
	for (const offset of restored) {
		if (
			offset.partition < 0 ||
			!owns(offset.topic, offset.partition) ||
			BigInt(offset.offset) < 0n
		)
			throw new Error(
				"Kafka source checkpoint has conflicting partition ownership",
			);
		offsets.set(offsetKey(offset), offset);
	}
	return [...offsets.values()];
}

function rescaleKafkaSourceStates(
	oldParallelism: number,
	newParallelism: number,
	states: ReadonlyMap<number | undefined, unknown>,
): ReadonlyMap<number | undefined, KafkaSourceState> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	if (states.size !== oldParallelism)
		throw new Error("Kafka source rescaling requires every reader state");
	const offsets = Array.from(
		{ length: newParallelism },
		() => [] as KafkaOffset[],
	);
	const seen = new Set<string>();
	for (let index = 0; index < oldParallelism; index++) {
		const key =
			oldParallelism === 1 && states.has(undefined) ? undefined : index;
		if (!states.has(key))
			throw new Error("Kafka source reader state is missing");
		const state = readKafkaSourceState(states.get(key));
		for (const offset of state?.offsets ?? []) {
			const id = offsetKey(offset);
			if (
				offset.partition < 0 ||
				kafkaPartitionOwner(offset.topic, offset.partition, oldParallelism) !==
					index ||
				seen.has(id)
			)
				throw new Error(
					"Kafka source checkpoint has conflicting partition ownership",
				);
			seen.add(id);
			offsets[
				kafkaPartitionOwner(offset.topic, offset.partition, newParallelism)
			]!.push(offset);
		}
	}
	return new Map(
		offsets.map((partitions, index) => [
			newParallelism === 1 ? undefined : index,
			makeKafkaSourceState(partitions),
		]),
	);
}

/** Validate source options and return the record buffer capacity. */
function validateKafkaSourceOptions<T>(options: KafkaSourceOptions<T>): number {
	validateTopics(options.topics);
	const bufferCapacity = options.maxBufferedRecords ?? 256;
	if (!Number.isSafeInteger(bufferCapacity) || bufferCapacity < 1) {
		throw new RangeError("maxBufferedRecords must be a positive safe integer");
	}
	if (
		options.partitionsConsumedConcurrently !== undefined &&
		(!Number.isSafeInteger(options.partitionsConsumedConcurrently) ||
			options.partitionsConsumedConcurrently < 1)
	) {
		throw new RangeError(
			"partitionsConsumedConcurrently must be a positive safe integer",
		);
	}
	return bufferCapacity;
}

function createKafkaSourceRuntime<T>(
	context: SourceContext,
	consumer: KafkaConsumerClient,
	bufferCapacity: number,
	restoredOffsets: readonly KafkaOffset[],
): KafkaSourceRuntime<T> {
	const initialOffsets = new Map(
		restoredOffsets.map((offset) => [offsetKey(offset), offset]),
	);
	return {
		context,
		consumer,
		queue: new AsyncBoundedQueue(bufferCapacity),
		assignedPartitions: new Set(),
		pausedSplits: new Set(),
		seekOffsets: new Map(initialOffsets),
		seekedPartitions: new Set(),
		pendingSeeks: new Map(),
		emittedOffsets: new Map(initialOffsets),
		generation: 0,
		queuedOffsets: new Map(initialOffsets),
		checkpointStates: new Map(),
		commitsSucceeded: context.metricGroup?.counter("commitsSucceeded"),
		commitsFailed: context.metricGroup?.counter("commitsFailed"),
		lastCompletedCheckpointId: context.restoredCheckpointId ?? -1n,
		pendingCommit: undefined,
		committing: false,
		commitLoop: undefined,
		failedCommitsInARow: 0,
		commitFailureLogged: false,
		removeListeners: [],
		stopped: false,
	};
}

/**
 * React to a KafkaJS consumer crash. When KafkaJS gives up on the consumer,
 * nothing else reports the crash, so the source fails with its error. When
 * KafkaJS restarts the consumer, the restarted consumer rejoins its group;
 * see {@link seekQueuedPartitions}.
 */
function handleKafkaConsumerCrash<T>(
	runtime: KafkaSourceRuntime<T>,
	error: unknown,
	restart: boolean,
): void {
	if (runtime.stopped) return;
	if (!restart) {
		runtime.stopped = true;
		runtime.queue.fail(error);
		return;
	}
	seekQueuedPartitions(runtime);
}

/**
 * Prepare for a consumer that joined its group again. KafkaJS then reads
 * each partition from the group's committed offset, which trails the records
 * already queued, or, before the first commit, from the earliest or latest
 * offset, which can skip records. The first batch of each partition seeks to
 * its next unqueued record instead.
 */
function seekQueuedPartitions<T>(runtime: KafkaSourceRuntime<T>): void {
	if (runtime.stopped) return;
	runtime.generation++;
	runtime.queue.discardWaiting();
	for (const [key, offset] of runtime.queuedOffsets) {
		runtime.seekOffsets.set(key, offset);
	}
	runtime.seekedPartitions.clear();
}

/** Connect, subscribe, and run the consumer, feeding batches into the queue. */
async function startKafkaConsumer<T>(
	runtime: KafkaSourceRuntime<T>,
	options: KafkaSourceOptions<T>,
	fromBeginning: boolean | undefined,
	owner?: KafkaSourceOwner,
): Promise<void> {
	const { consumer } = runtime;
	if (owner && !consumer.on)
		throw new Error("Parallel Kafka sources require consumer group events");
	let assigned: Set<string> | undefined;
	await consumer.connect();
	for (const topic of options.topics) {
		await consumer.subscribe({
			topic,
			...(fromBeginning !== undefined && {
				fromBeginning,
			}),
		});
	}
	if (consumer.on) {
		runtime.removeListeners.push(
			consumer.on("consumer.crash", ({ payload }) => {
				assigned = undefined;
				handleKafkaConsumerCrash(
					runtime,
					payload.error,
					payload.restart === true,
				);
			}),
			consumer.on("consumer.group_join", ({ payload }) => {
				try {
					if (owner)
						assigned = validateKafkaAssignment(owner, payload, options.topics);
					seekQueuedPartitions(runtime);
					if (payload.memberAssignment) {
						if (owner)
							seekNewKafkaPartitions(runtime, payload.memberAssignment);
						seekAssignedPartitions(runtime, payload.memberAssignment);
						pauseAssignedPartitions(runtime, payload.memberAssignment);
						updateKafkaAssignments(runtime, payload.memberAssignment);
					}
				} catch (error) {
					runtime.stopped = true;
					runtime.queue.fail(error);
				}
			}),
		);
	}
	const running = consumer.run({
		autoCommit: false,
		eachBatchAutoResolve: false,
		...(options.partitionsConsumedConcurrently !== undefined && {
			partitionsConsumedConcurrently: options.partitionsConsumedConcurrently,
		}),
		eachBatch: async (payload) => {
			let heartbeatFailure: { readonly error: unknown } | undefined;
			const heartbeat = async () => {
				try {
					await payload.heartbeat();
				} catch (error) {
					heartbeatFailure = { error };
					throw error;
				}
			};
			try {
				if (owner && !assigned?.has(offsetKey(payload.batch)))
					throw new Error("Kafka source received an unassigned partition");
				await queueKafkaBatch(runtime, options, payload, heartbeat);
			} catch (error) {
				if (isKafkaRebalanceError(error)) return;
				// KafkaJS retries, rejoins, or restarts after its own errors, and
				// reports through `consumer.crash` when it gives up. A consumer
				// without events could give up silently, so it fails here.
				if (consumer.on && heartbeatFailure?.error === error) throw error;
				if (!runtime.stopped) {
					runtime.stopped = true;
					runtime.queue.fail(error);
					void Promise.resolve()
						.then(() => consumer.stop())
						.catch(() => {});
				}
				throw error;
			}
		},
	});
	runtime.runPromise = Promise.resolve(running).catch((error: unknown) => {
		if (!runtime.stopped) runtime.queue.fail(error);
	});
}

/** Newly discovered partitions start at their earliest retained offset. */
function seekNewKafkaPartitions<T>(
	runtime: KafkaSourceRuntime<T>,
	assignment: Readonly<Record<string, readonly number[]>>,
): void {
	for (const [topic, partitions] of Object.entries(assignment)) {
		for (const partition of partitions) {
			const key = offsetKey({ topic, partition });
			if (!runtime.seekOffsets.has(key) && !runtime.queuedOffsets.has(key))
				runtime.seekOffsets.set(key, { topic, partition, offset: "-2" });
		}
	}
}

/** Seek on assignment even when Kafka has no new records to deliver. */
function seekAssignedPartitions<T>(
	runtime: KafkaSourceRuntime<T>,
	assignment: Readonly<Record<string, readonly number[]>>,
): void {
	for (const [topic, partitions] of Object.entries(assignment)) {
		for (const partition of partitions) {
			const key = offsetKey({ topic, partition });
			const offset = runtime.seekOffsets.get(key);
			if (!offset) continue;
			const previous = runtime.pendingSeeks.get(key);
			const seeking = previous
				? previous.then(() => runtime.consumer.seek(offset))
				: Promise.resolve(runtime.consumer.seek(offset));
			const pending = Promise.resolve(seeking);
			runtime.pendingSeeks.set(key, pending);
			runtime.seekedPartitions.add(key);
			void pending.then(
				() => {
					if (runtime.pendingSeeks.get(key) === pending)
						runtime.pendingSeeks.delete(key);
				},
				(error: unknown) => {
					runtime.stopped = true;
					runtime.queue.fail(error);
				},
			);
		}
	}
}

/** A restarted KafkaJS consumer forgets its pauses, so apply them again. */
function pauseAssignedPartitions<T>(
	runtime: KafkaSourceRuntime<T>,
	assignment: Readonly<Record<string, readonly number[]>>,
): void {
	const paused = Object.entries(assignment)
		.flatMap(([topic, partitions]) =>
			partitions.map((partition) => kafkaSplitId({ topic, partition })),
		)
		.filter((splitId) => runtime.pausedSplits.has(splitId));
	if (paused.length === 0) return;
	void Promise.resolve(
		runtime.consumer.pause?.(kafkaSplitControls(paused)),
	).catch((error: unknown) => {
		runtime.stopped = true;
		runtime.queue.fail(error);
	});
}

function validateKafkaAssignment(
	owner: KafkaSourceOwner,
	payload: {
		readonly groupProtocol?: string;
		readonly groupId?: string;
		readonly memberAssignment?: Readonly<Record<string, readonly number[]>>;
	},
	topics: readonly string[],
): Set<string> {
	if (payload.groupId !== owner.groupId)
		throw new Error("Kafka consumer joined the wrong source group");
	if (
		payload.groupProtocol !== KAFKA_PARTITION_PROTOCOL ||
		!payload.memberAssignment
	)
		throw new Error(
			"Parallel Kafka consumer must use the supplied partition assigner",
		);
	const assigned = new Set<string>();
	for (const [topic, partitions] of Object.entries(payload.memberAssignment)) {
		if (!topics.includes(topic))
			throw new Error("Kafka assigned an unexpected topic");
		for (const partition of partitions) {
			if (
				!Number.isSafeInteger(partition) ||
				partition < 0 ||
				kafkaPartitionOwner(topic, partition, owner.parallelism) !== owner.index
			)
				throw new Error("Kafka assigned a partition to the wrong subtask");
			assigned.add(offsetKey({ topic, partition }));
		}
	}
	return assigned;
}

/**
 * Deserialize a fetched batch into the record queue. Consumers without group
 * events seek on the first batch when a saved position exists.
 */
async function queueKafkaBatch<T>(
	runtime: KafkaSourceRuntime<T>,
	options: KafkaSourceOptions<T>,
	payload: KafkaEachBatchPayload,
	heartbeat: () => Promise<void>,
): Promise<void> {
	const { batch } = payload;
	const batchKey = offsetKey({
		topic: batch.topic,
		partition: batch.partition,
	});
	const generation = runtime.generation;
	await runtime.pendingSeeks.get(batchKey);
	if (generation !== runtime.generation) return;
	const seekOffset = runtime.seekOffsets.get(batchKey);
	if (seekOffset && !runtime.seekedPartitions.has(batchKey)) {
		await runtime.consumer.seek(seekOffset);
		if (generation !== runtime.generation) return;
		runtime.seekedPartitions.add(batchKey);
		return;
	}
	acceptKafkaOffsetReset(runtime, payload);
	const first = batch.messages[0];
	if (
		first &&
		!runtime.queuedOffsets.has(batchKey) &&
		!runtime.seekOffsets.has(batchKey)
	) {
		// Where the partition started, so a rejoin before its first queued
		// record can seek back here.
		runtime.queuedOffsets.set(batchKey, {
			topic: batch.topic,
			partition: batch.partition,
			offset: first.offset,
		});
	}
	for (const message of batch.messages) {
		if (
			generation !== runtime.generation ||
			!payload.isRunning() ||
			payload.isStale()
		)
			break;
		const currentOffset: KafkaOffset = {
			topic: batch.topic,
			partition: batch.partition,
			offset: message.offset,
		};
		const key = offsetKey(currentOffset);
		const previous = runtime.queuedOffsets.get(key);
		if (previous && compareOffsets(currentOffset.offset, previous.offset) < 0) {
			payload.resolveOffset(message.offset);
			continue;
		}

		const nextOffset: KafkaOffset = {
			topic: batch.topic,
			partition: batch.partition,
			offset: incrementOffset(message.offset),
		};
		const value = await options.deserialize({
			topic: batch.topic,
			partition: batch.partition,
			message,
		});
		if (
			generation !== runtime.generation ||
			payload.isStale() ||
			!payload.isRunning()
		)
			return;
		const timestamp = parseKafkaTimestamp(message.timestamp);
		await runtime.queue.push(
			{
				kind: "record",
				value,
				offset: nextOffset,
				...(timestamp !== undefined && { timestamp }),
			},
			heartbeat,
			(error) =>
				runtime.consumer.on !== undefined || isKafkaRebalanceError(error),
			() => runtime.queuedOffsets.set(key, nextOffset),
		);
		if (generation !== runtime.generation) return;
		payload.resolveOffset(message.offset);
		await heartbeat();
	}
}

/**
 * Follow KafkaJS when it resets a partition backwards. The broker rejects a
 * position past the end of a partition, as after its topic was recreated, and
 * KafkaJS then reads from its default offset. Without this, the source would
 * skip those records as already read. Seeks and rejoins never fetch below the
 * next unqueued record while the consumer reports group events, so a lower
 * fetch can only be a reset.
 */
function acceptKafkaOffsetReset<T>(
	runtime: KafkaSourceRuntime<T>,
	payload: KafkaEachBatchPayload,
): void {
	const { topic, partition, fetchedOffset } = payload.batch;
	if (
		fetchedOffset === undefined ||
		!runtime.consumer.on ||
		!payload.isRunning() ||
		payload.isStale()
	)
		return;
	const key = offsetKey({ topic, partition });
	const position = runtime.queuedOffsets.get(key);
	if (!position || compareOffsets(fetchedOffset, position.offset) >= 0) return;
	console.warn(
		`Kafka reset ${topic}[${partition}] from offset ${position.offset} to ${fetchedOffset} because the saved offset is out of range; the source continues from there`,
	);
	runtime.queuedOffsets.set(key, { topic, partition, offset: fetchedOffset });
}

/** A successful KafkaJS send reports one receipt per routed partition. */
export type KafkaPartitionReceipt = {
	readonly partition: number;
	readonly errorCode?: number;
} & ({ readonly topicName: string } | { readonly topic: string });

export interface KafkaSendRequest {
	readonly topic: string;
	readonly messages: KafkaMessage[];
}

export interface KafkaProducerLifecycle {
	connect(): MaybePromise<void>;
	disconnect(): MaybePromise<void>;
}

/** KafkaJS reports partitions. Custom producers can explicitly confirm a whole request. */
export type KafkaProducerClient = KafkaProducerLifecycle &
	(
		| {
				readonly acknowledgement?: "partitions";
				send(
					request: KafkaSendRequest,
				): MaybePromise<readonly KafkaPartitionReceipt[]>;
		  }
		| {
				readonly acknowledgement: "request";
				send(request: KafkaSendRequest): MaybePromise<void>;
		  }
	);

/** Create the producer for one sink writer. Each writer calls it once when it opens. */
export type KafkaProducerFactory = (
	context: SinkWriterContext,
) => MaybePromise<KafkaProducerClient>;

/** Options for {@link kafkaSink}. */
export interface KafkaSinkOptions<T> {
	/** Creates the KafkaJS producer for each writer. */
	readonly createProducer: KafkaProducerFactory;
	/**
	 * Topic to write to, or a function that picks the topic for each record
	 * from its value and timestamp. An empty topic name fails the write.
	 */
	readonly topic:
		| string
		| ((value: T, timestamp: number | undefined) => string);
	/**
	 * Convert a record to a Kafka message. `timestamp` is the record's event
	 * time in milliseconds, if it has one; set the message's `timestamp` to
	 * keep it in Kafka.
	 */
	readonly serialize: (
		value: T,
		timestamp: number | undefined,
	) => MaybePromise<KafkaMessage>;
	/**
	 * Messages a writer buffers, across all topics, before it sends them.
	 * Defaults to 100.
	 */
	readonly batchSize?: number;
	/**
	 * Name of the sink and of its writers. Defaults to `"Kafka Sink"` for the
	 * sink and `"Kafka Sink Writer"` for each writer.
	 */
	readonly name?: string;
}

async function sendKafkaMessages(
	producer: KafkaProducerClient,
	topic: string,
	messages: KafkaMessage[],
): Promise<void> {
	// KafkaJS retries by broker. A new leader may already have replied for
	// other partitions, leaving some of this send out of the result.
	const send = async (group: KafkaMessage[]) => {
		const expected = new Set(group.map((message) => message.partition));
		const receipts = await producer.send({ topic, messages: group });
		if (producer.acknowledgement === "request" && receipts === undefined)
			return;
		if (!Array.isArray(receipts))
			throw new Error(`Invalid Kafka receipts for ${topic}`);
		for (const receipt of receipts) {
			if (
				(receipt?.topicName ?? receipt?.topic) !== topic ||
				!Number.isInteger(receipt.partition) ||
				receipt.partition < 0 ||
				(receipt.errorCode !== undefined && receipt.errorCode !== 0) ||
				!(expected.delete(receipt.partition) || expected.delete(undefined))
			) {
				throw new Error(`Invalid Kafka receipt for ${topic}`);
			}
		}
		if (expected.size) {
			throw new Error(
				`Missing Kafka receipts for ${topic} partitions ${[...expected].map((id) => id ?? "automatic").join(", ")}`,
			);
		}
	};
	// The producer owns automatic routing. An individual send makes its one
	// expected receipt observable without guessing how the producer hashes keys.
	let start = 0;
	for (let i = 0; i < messages.length; i++) {
		if (messages[i]!.partition !== undefined) continue;
		if (i > start) await send(messages.slice(start, i));
		await send([messages[i]!]);
		start = i + 1;
	}
	if (start < messages.length)
		await send(start === 0 ? messages : messages.slice(start));
}

/**
 * Create an at-least-once KafkaJS sink with one producer per writer.
 *
 * Each writer buffers messages by topic and sends them when `batchSize`
 * messages are buffered, before it acknowledges a checkpoint barrier, when
 * its input ends, and when it closes. When a job recovers from a
 * checkpoint, the records it replays are written again, so Kafka can hold
 * duplicates. Explicit partitions allow batching. Automatically routed messages
 * are sent individually so the writer can check each receipt. Each writer's result is the number of records it wrote.
 *
 * @throws Error if `topic` is an empty string.
 * @throws RangeError if `batchSize` is not a positive safe integer.
 * @example
 * ```ts
 * const kafka = new Kafka({ brokers: ['localhost:9092'] });
 * orders.sinkTo(kafkaSink<Order>({
 *   createProducer: () => kafka.producer(),
 *   topic: 'orders-enriched',
 *   serialize: (order) => ({ key: order.customerId, value: JSON.stringify(order) }),
 * }));
 * ```
 */
export function kafkaSink<T>(
	options: KafkaSinkOptions<T>,
): StreamSinkFactory<T, number> {
	if (typeof options.topic === "string" && options.topic.trim().length === 0) {
		throw new Error("Kafka sink topic must be non-empty");
	}
	const batchSize = options.batchSize ?? 100;
	if (!Number.isSafeInteger(batchSize) || batchSize < 1) {
		throw new RangeError("batchSize must be a positive safe integer");
	}

	return {
		name: options.name ?? "Kafka Sink",
		deliveryGuarantee: "at-least-once",
		createWriter(context) {
			let producer: KafkaProducerClient | undefined;
			const batches = new Map<string, KafkaMessage[]>();
			let buffered = 0;
			let delivery = Promise.resolve();
			let failed = false;
			const flush = () => {
				if (!producer || buffered === 0 || failed) return delivery;
				const client = producer;
				const pending = [...batches.entries()];
				batches.clear();
				buffered = 0;
				// A barrier racing a write must wait for that write, including a
				// previous failure after its batch was removed from the buffer.
				delivery = delivery.then(async () => {
					try {
						await Promise.all(
							pending.map(([topic, messages]) =>
								sendKafkaMessages(client, topic, messages),
							),
						);
					} catch (error) {
						failed = true;
						throw error;
					}
				});
				return delivery;
			};

			return {
				name: options.name ?? "Kafka Sink Writer",
				async open() {
					producer = await options.createProducer(context);
					await producer.connect();
				},
				async prepareCheckpoint(_barrier: StreamCheckpointBarrier) {
					await flush();
				},
				async write(records, sinkContext) {
					let count = 0;
					for await (const record of records) {
						sinkContext.signal.throwIfAborted();
						const topic =
							typeof options.topic === "string"
								? options.topic
								: options.topic(record.value, record.timestamp);
						if (topic.trim().length === 0) {
							throw new Error("Kafka sink topic must be non-empty");
						}
						const message = await options.serialize(
							record.value,
							record.timestamp,
						);
						const topicBatch = batches.get(topic) ?? [];
						topicBatch.push(kafkaProducerMessage(message));
						batches.set(topic, topicBatch);
						buffered += 1;
						count += 1;
						if (buffered >= batchSize) await flush();
					}
					await flush();
					return count;
				},
				async close() {
					try {
						if (!failed) await flush();
					} finally {
						await producer?.disconnect();
						producer = undefined;
					}
				},
			};
		},
	};
}

/**
 * KafkaJS writes only strings and Buffers as bytes: it turns any other
 * `Uint8Array` into text such as `"104,105"`. It also cannot encode an
 * undefined header, which stands for an absent one.
 */
function kafkaProducerMessage(message: KafkaMessage): KafkaMessage {
	const { key, value, headers } = message;
	return {
		...message,
		...(key !== undefined && { key: kafkaBytes(key) }),
		value: kafkaBytes(value),
		...(headers !== undefined && {
			headers: Object.fromEntries(
				Object.entries(headers)
					.filter(([, header]) => header !== undefined)
					.map(([name, header]) => [
						name,
						Array.isArray(header)
							? header.map(kafkaBytes)
							: kafkaBytes(header as KafkaByteValue),
					]),
			),
		}),
	};
}

function kafkaBytes(value: KafkaByteValue): KafkaByteValue {
	return value instanceof Uint8Array && !Buffer.isBuffer(value)
		? Buffer.from(value.buffer, value.byteOffset, value.byteLength)
		: value;
}

function validateTopics(topics: readonly string[]): void {
	if (
		topics.length === 0 ||
		topics.some((topic) => topic.trim().length === 0)
	) {
		throw new Error("Kafka source requires at least one non-empty topic");
	}
}

function offsetKey(offset: Pick<KafkaOffset, "topic" | "partition">): string {
	return `${offset.topic}\u0000${offset.partition}`;
}

function kafkaSplitId(
	offset: Pick<KafkaOffset, "topic" | "partition">,
): string {
	return JSON.stringify([offset.topic, offset.partition]);
}

function kafkaSplitControls(
	splitIds: readonly string[],
): Array<{ topic: string; partitions: number[] }> {
	const topics = new Map<string, number[]>();
	for (const id of splitIds) {
		const value: unknown = JSON.parse(id);
		if (
			!Array.isArray(value) ||
			typeof value[0] !== "string" ||
			!value[0] ||
			!Number.isSafeInteger(value[1]) ||
			value[1] < 0
		)
			throw new TypeError("Invalid Kafka split ID");
		const partitions = topics.get(value[0]) ?? [];
		partitions.push(value[1] as number);
		topics.set(value[0], partitions);
	}
	return [...topics].map(([topic, partitions]) => ({ topic, partitions }));
}

/** Register every assigned partition before its first record arrives. */
function updateKafkaAssignments<T>(
	runtime: KafkaSourceRuntime<T>,
	assignment: Readonly<Record<string, readonly number[]>>,
): void {
	if (runtime.stopped) return;
	const next = new Set<string>();
	for (const [topic, partitions] of Object.entries(assignment)) {
		for (const partition of partitions) {
			const split = { topic, partition };
			next.add(kafkaSplitId(split));
		}
	}
	const status = (splitId: string, value: "active" | "idle") => {
		void runtime.queue
			.push({ kind: "watermark-status", status: value, splitId })
			.catch((error: unknown) => {
				if (!runtime.stopped) runtime.queue.fail(error);
			});
	};
	for (const id of runtime.assignedPartitions.keys())
		if (!next.has(id)) status(id, "idle");
	for (const id of next)
		if (!runtime.assignedPartitions.has(id)) status(id, "active");
	runtime.assignedPartitions.clear();
	for (const id of next) runtime.assignedPartitions.add(id);
}

function incrementOffset(offset: string): string {
	try {
		return (BigInt(offset) + 1n).toString();
	} catch {
		throw new TypeError(`Kafka offset must be an integer string: ${offset}`);
	}
}

function compareOffsets(left: string, right: string): number {
	try {
		const leftValue = BigInt(left);
		const rightValue = BigInt(right);
		return leftValue < rightValue ? -1 : leftValue > rightValue ? 1 : 0;
	} catch {
		throw new TypeError("Kafka offsets must be integer strings");
	}
}

function parseKafkaTimestamp(
	timestamp: string | undefined,
): number | undefined {
	if (timestamp === undefined) return undefined;
	const parsed = Number(timestamp);
	return Number.isSafeInteger(parsed) ? parsed : undefined;
}

function makeKafkaSourceState(
	offsets: Iterable<KafkaOffset>,
): KafkaSourceState {
	return {
		kind: "flink-typescript.kafka-source.v1",
		offsets: [...offsets].map((offset) => ({ ...offset })),
	};
}

function readKafkaSourceState(state: unknown): KafkaSourceState | undefined {
	if (state === undefined) return undefined;
	if (
		typeof state !== "object" ||
		state === null ||
		!("kind" in state) ||
		state.kind !== "flink-typescript.kafka-source.v1" ||
		!("offsets" in state) ||
		!Array.isArray(state.offsets)
	) {
		throw new TypeError(
			"Kafka source checkpoint state has an unsupported format",
		);
	}
	const offsets = state.offsets as unknown[];
	for (const offset of offsets) {
		if (
			typeof offset !== "object" ||
			offset === null ||
			!("topic" in offset) ||
			typeof offset.topic !== "string" ||
			!("partition" in offset) ||
			!Number.isSafeInteger(offset.partition) ||
			!("offset" in offset) ||
			typeof offset.offset !== "string"
		) {
			throw new TypeError("Kafka source checkpoint contains an invalid offset");
		}
		compareOffsets(offset.offset, offset.offset);
	}
	return {
		kind: "flink-typescript.kafka-source.v1",
		offsets: offsets as KafkaOffset[],
	};
}

function runtimeFor<T>(
	runtimes: ReadonlyMap<string, KafkaSourceRuntime<T>>,
	context: SourceContext,
): KafkaSourceRuntime<T> {
	const runtime = runtimes.get(context.executionId);
	if (!runtime) {
		throw new Error(
			`Kafka source is not open for execution ${context.executionId}`,
		);
	}
	return runtime;
}

function findRuntime<T>(
	runtimes: ReadonlyMap<string, KafkaSourceRuntime<T>>,
	context: SourceContext | undefined,
): KafkaSourceRuntime<T> | undefined {
	if (context) return runtimes.get(context.executionId);
	if (runtimes.size === 1) return runtimes.values().next().value;
	if (runtimes.size > 1) {
		throw new Error("Kafka checkpoint callback requires its source context");
	}
	return undefined;
}

/**
 * Read queued Kafka records as source events. Unlike an async generator, the
 * iterator's `return()` does not wait for a pending `next()`: it closes the
 * queue, which also ends that pending read, so an idle source can be cancelled.
 */
function kafkaSourceEvents<T>(
	runtime: KafkaSourceRuntime<T>,
): AsyncIterableIterator<StreamSourceEvent<T>> {
	const records = runtime.queue[Symbol.asyncIterator]();
	const done = (): IteratorResult<StreamSourceEvent<T>> => ({
		value: undefined,
		done: true,
	});
	const events: AsyncIterableIterator<StreamSourceEvent<T>> = {
		async next() {
			// The queue only rejects after it has failed and closed itself.
			const result = await records.next();
			if (result.done) return done();
			const item = result.value;
			if (item.kind === "watermark-status") return { value: item, done: false };
			runtime.emittedOffsets.set(offsetKey(item.offset), item.offset);
			return {
				value: {
					kind: "record",
					value: item.value,
					splitId: kafkaSplitId(item.offset),
					...(item.timestamp !== undefined && { timestamp: item.timestamp }),
				},
				done: false,
			};
		},
		async return() {
			runtime.queue.close();
			return done();
		},
		[Symbol.asyncIterator]() {
			return events;
		},
	};
	return events;
}

/**
 * Commit checkpointed offsets in the background. Commits run one at a time in
 * checkpoint order; while one is in flight only the newest pending checkpoint
 * is kept, because its offsets supersede every earlier checkpoint's.
 */
function scheduleOffsetCommit<T>(
	runtime: KafkaSourceRuntime<T>,
	commit: KafkaOffsetCommitFailure,
	onCommitError: KafkaSourceOptions<T>["onCommitError"],
): void {
	runtime.pendingCommit = commit;
	if (runtime.committing) return;
	runtime.committing = true;
	runtime.commitLoop = drainOffsetCommits(runtime, onCommitError);
}

async function drainOffsetCommits<T>(
	runtime: KafkaSourceRuntime<T>,
	onCommitError: KafkaSourceOptions<T>["onCommitError"],
): Promise<void> {
	try {
		while (runtime.pendingCommit) {
			const commit = runtime.pendingCommit;
			runtime.pendingCommit = undefined;
			try {
				await runtime.consumer.commitOffsets(commit.offsets);
			} catch (error) {
				runtime.commitsFailed?.inc();
				reportOffsetCommitFailure(runtime, error, commit, onCommitError);
				continue;
			}
			runtime.commitsSucceeded?.inc();
			reportOffsetCommitSuccess(runtime, commit.checkpointId);
		}
	} finally {
		// No await separates the empty-queue check from this reset, so a commit
		// scheduled after the loop ends always starts a new loop.
		runtime.committing = false;
	}
}

/**
 * Report a failed commit to `onCommitError`. Without a working handler, log
 * only the first failure after a successful commit: a broker outage fails
 * the commit of every checkpoint, and the metrics already count each one.
 */
function reportOffsetCommitFailure<T>(
	runtime: KafkaSourceRuntime<T>,
	error: unknown,
	failure: KafkaOffsetCommitFailure,
	onCommitError: KafkaSourceOptions<T>["onCommitError"],
): void {
	runtime.failedCommitsInARow += 1;
	let handlerFailed = false;
	let handlerError: unknown;
	if (onCommitError) {
		try {
			onCommitError(error, failure);
			return;
		} catch (callbackError) {
			handlerFailed = true;
			handlerError = callbackError;
		}
	}
	if (runtime.commitFailureLogged) return;
	runtime.commitFailureLogged = true;
	if (handlerFailed) {
		console.warn("Kafka offset commit error handler failed:", handlerError);
	}
	console.warn(
		`Kafka offset commit for checkpoint ${failure.checkpointId} failed; later failures are not logged until a commit succeeds (pass onCommitError or watch the commitsFailed metric to see each one):`,
		error,
	);
}

function reportOffsetCommitSuccess<T>(
	runtime: KafkaSourceRuntime<T>,
	checkpointId: bigint,
): void {
	if (runtime.commitFailureLogged) {
		console.info(
			`Kafka offset commit for checkpoint ${checkpointId} succeeded after ${runtime.failedCommitsInARow} failed commits`,
		);
	}
	runtime.failedCommitsInARow = 0;
	runtime.commitFailureLogged = false;
}

async function stopKafkaConsumer<T>(
	runtime: KafkaSourceRuntime<T>,
): Promise<void> {
	for (const remove of runtime.removeListeners.splice(0)) remove();
	try {
		await runtime.consumer.stop();
	} finally {
		await runtime.consumer.disconnect();
		await runtime.runPromise?.catch(() => {});
	}
}

interface QueueProducer<T> {
	readonly discard?: () => void;
	readonly value: T;
	readonly resolve: () => void;
	readonly reject: (error: unknown) => void;
}

class AsyncBoundedQueue<T> implements AsyncIterable<T> {
	private readonly values: T[] = [];
	private readonly readers: Array<{
		resolve: (result: IteratorResult<T>) => void;
		reject: (error: unknown) => void;
	}> = [];
	private readonly producers: QueueProducer<T>[] = [];
	private closed = false;
	private failed = false;
	private failure: unknown;

	constructor(private readonly capacity: number) {}

	async push(
		value: T,
		heartbeat?: () => Promise<void>,
		isRecoverableHeartbeatError?: (error: unknown) => boolean,
		accepted?: () => void,
	): Promise<void> {
		if (this.closed) {
			if (this.failed) throw this.failure;
			throw new Error("Kafka source queue is closed");
		}
		const reader = this.readers.shift();
		if (reader) {
			accepted?.();
			reader.resolve({ value, done: false });
			return;
		}
		if (this.values.length < this.capacity) {
			this.values.push(value);
			accepted?.();
			return;
		}

		let heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
		let active = true;
		let waitingProducer: QueueProducer<T> | undefined;
		const heartbeatAgain = async () => {
			if (!active || !heartbeat) return;
			try {
				await heartbeat();
			} catch (error) {
				if (waitingProducer && isRecoverableHeartbeatError?.(error)) {
					const index = this.producers.indexOf(waitingProducer);
					if (index !== -1) {
						this.producers.splice(index, 1);
						waitingProducer.reject(error);
					}
					return;
				}
				this.fail(error);
				return;
			}
			if (active) heartbeatTimer = setTimeout(heartbeatAgain, 1_000);
		};
		const pending = new Promise<void>((resolve, reject) => {
			waitingProducer = {
				value,
				resolve: () => {
					accepted?.();
					resolve();
				},
				reject,
				...(accepted && { discard: resolve }),
			};
			this.producers.push(waitingProducer);
		});
		if (heartbeat) heartbeatTimer = setTimeout(heartbeatAgain, 1_000);
		try {
			await pending;
		} finally {
			active = false;
			if (heartbeatTimer !== undefined) clearTimeout(heartbeatTimer);
		}
	}

	fail(error: unknown): void {
		if (this.closed) return;
		this.closed = true;
		this.failed = true;
		this.failure = error;
		this.rejectProducers(error);
		this.finishReaders();
	}

	close(): void {
		if (this.closed) return;
		this.closed = true;
		this.rejectProducers(new Error("Kafka source queue is closed"));
		this.finishReaders();
	}

	[Symbol.asyncIterator](): AsyncIterator<T> {
		return {
			next: () => this.next(),
		};
	}

	private next(): Promise<IteratorResult<T>> {
		const value = this.values.shift();
		if (value !== undefined) {
			this.acceptWaitingProducer();
			return Promise.resolve({ value, done: false });
		}
		const producer = this.producers.shift();
		if (producer) {
			producer.resolve();
			return Promise.resolve({ value: producer.value, done: false });
		}
		if (this.closed) {
			if (this.failed) return Promise.reject(this.failure);
			return Promise.resolve({ value: undefined, done: true });
		}
		return new Promise((resolve, reject) => {
			this.readers.push({ resolve, reject });
		});
	}

	private acceptWaitingProducer(): void {
		const producer = this.producers.shift();
		if (!producer) return;
		const reader = this.readers.shift();
		if (reader) reader.resolve({ value: producer.value, done: false });
		else this.values.push(producer.value);
		producer.resolve();
	}

	discardWaiting(): void {
		for (const producer of this.producers.splice(0)) {
			if (producer.discard) producer.discard();
			else this.producers.push(producer);
		}
	}
	private rejectProducers(error: unknown): void {
		for (const producer of this.producers.splice(0)) {
			producer.reject(error);
		}
	}

	private finishReaders(): void {
		if (this.values.length > 0) return;
		for (const reader of this.readers.splice(0)) {
			if (this.failed) reader.reject(this.failure);
			else reader.resolve({ value: undefined, done: true });
		}
	}
}

function isKafkaRebalanceError(error: unknown): boolean {
	if (!error || typeof error !== "object" || !("type" in error)) return false;
	return (
		error.type === "REBALANCE_IN_PROGRESS" ||
		error.type === "NOT_COORDINATOR_FOR_GROUP" ||
		error.type === "ILLEGAL_GENERATION"
	);
}
