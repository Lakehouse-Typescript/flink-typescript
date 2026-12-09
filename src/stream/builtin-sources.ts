import { validateParallelism } from "./local-exchange.js";
import type {
	CheckpointableStreamSource,
	ParallelCheckpointableStreamSource,
} from "./types.js";

interface CollectionSourceProgressModel {
	readonly parallelism: number;
	readonly positions: readonly number[];
}

interface CollectionSourceCheckpoint {
	readonly version: 2;
	readonly position: number;
	readonly completed: readonly CollectionSourceProgressModel[];
}

interface SequenceSourceRange {
	readonly from: bigint;
	readonly to: bigint;
}

interface SequenceCompletedInterval {
	readonly from: bigint;
	readonly to: bigint;
}

interface SequenceSourceCheckpoint {
	readonly version: 1;
	readonly splitFrom: bigint;
	readonly splitTo: bigint;
	readonly nextValue: bigint;
	readonly completed: readonly SequenceCompletedInterval[];
}

const minimumSequenceValue = -(1n << 63n);
const maximumSequenceValue = (1n << 63n) - 1n;

export function sequenceSource(
	from: bigint,
	to: bigint,
): ParallelCheckpointableStreamSource<bigint> {
	validateSequenceBounds(from, to);
	const singleReader = sequenceSubtaskSource(from, to, { from, to }, undefined);
	return {
		...singleReader,
		async rescaleSubtaskStates(oldParallelism, newParallelism, states) {
			validateParallelism(oldParallelism);
			validateParallelism(newParallelism);
			if (states.size !== oldParallelism) {
				throw new Error(
					"Sequence source rescaling requires state from every reader",
				);
			}
			const snapshots = new Array<SequenceSourceCheckpoint | undefined>(
				oldParallelism,
			);
			for (const [subtaskIndex, value] of states) {
				const readerIndex = sequenceSourceReaderIndex(
					subtaskIndex,
					oldParallelism,
				);
				snapshots[readerIndex] = readSequenceSourceCheckpoint(
					value,
					from,
					to,
					sequenceSourceRange(from, to, oldParallelism, readerIndex),
				);
			}
			const previousCompleted = snapshots[0]!.completed;
			if (
				snapshots.some(
					(snapshot) =>
						!sameSequenceIntervals(snapshot!.completed, previousCompleted),
				)
			) {
				throw new Error(
					"Sequence source readers contain inconsistent completed ranges",
				);
			}
			const completed = normalizeSequenceIntervals(
				[
					...previousCompleted,
					...snapshots.flatMap((snapshot, index) => {
						const range = sequenceSourceRange(from, to, oldParallelism, index);
						const lastCompleted = snapshot!.nextValue - 1n;
						return range.from <= range.to && lastCompleted >= range.from
							? [{ from: range.from, to: lastCompleted }]
							: [];
					}),
				],
				from,
				to,
			);
			return new Map(
				Array.from({ length: newParallelism }, (_, index) => {
					const range = sequenceSourceRange(from, to, newParallelism, index);
					return [
						newParallelism === 1 ? undefined : index,
						createSequenceSourceCheckpoint(range, range.from, completed),
					];
				}),
			);
		},
		async createSubtaskSources(parallelism, _context, restoredStates) {
			validateParallelism(parallelism);
			return Array.from({ length: parallelism }, (_, index) =>
				sequenceSubtaskSource(
					from,
					to,
					sequenceSourceRange(from, to, parallelism, index),
					restoredStates[index],
				),
			);
		},
	};
}

function sequenceSubtaskSource(
	from: bigint,
	to: bigint,
	range: SequenceSourceRange,
	restoredState: unknown,
): CheckpointableStreamSource<bigint> {
	let nextValue = range.from;
	let completed: readonly SequenceCompletedInterval[] = [];
	return {
		supportsRestore: true,
		open(context) {
			if (!context.checkpointingEnabled) {
				nextValue = range.from;
				completed = [];
			}
			return (function* () {
				while (nextValue <= range.to) {
					const value = nextValue;
					nextValue += 1n;
					if (sequenceValueCompleted(value, completed)) continue;
					yield value;
				}
			})();
		},
		snapshotState() {
			return createSequenceSourceCheckpoint(range, nextValue, completed);
		},
		restoreState(state) {
			const snapshot = readSequenceSourceCheckpoint(
				state === undefined ? restoredState : state,
				from,
				to,
				range,
			);
			nextValue = snapshot.nextValue;
			completed = snapshot.completed;
		},
	};
}

function sequenceSourceRange(
	from: bigint,
	to: bigint,
	parallelism: number,
	subtaskIndex: number,
): SequenceSourceRange {
	const count = to - from + 1n;
	const divisor = BigInt(parallelism);
	const baseLength = count / divisor;
	const remainder = count % divisor;
	const index = BigInt(subtaskIndex);
	const length = baseLength + (index < remainder ? 1n : 0n);
	if (length === 0n) return { from: 0n, to: -1n };
	const offset = index * baseLength + (index < remainder ? index : remainder);
	const splitFrom = from + offset;
	return { from: splitFrom, to: splitFrom + length - 1n };
}

function createSequenceSourceCheckpoint(
	range: SequenceSourceRange,
	nextValue: bigint,
	completed: readonly SequenceCompletedInterval[],
): SequenceSourceCheckpoint {
	return {
		version: 1,
		splitFrom: range.from,
		splitTo: range.to,
		nextValue,
		completed,
	};
}

function readSequenceSourceCheckpoint(
	value: unknown,
	from: bigint,
	to: bigint,
	range: SequenceSourceRange,
): SequenceSourceCheckpoint {
	if (value === undefined) {
		return createSequenceSourceCheckpoint(range, range.from, []);
	}
	if (!value || typeof value !== "object") {
		throw new Error("Invalid restored sequence source checkpoint");
	}
	const snapshot = value as Partial<SequenceSourceCheckpoint>;
	const maximumNextValue = range.from <= range.to ? range.to + 1n : range.from;
	if (
		snapshot.version !== 1 ||
		snapshot.splitFrom !== range.from ||
		snapshot.splitTo !== range.to ||
		typeof snapshot.nextValue !== "bigint" ||
		snapshot.nextValue < range.from ||
		snapshot.nextValue > maximumNextValue ||
		!Array.isArray(snapshot.completed)
	) {
		throw new Error("Invalid restored sequence source checkpoint");
	}
	return createSequenceSourceCheckpoint(
		range,
		snapshot.nextValue,
		normalizeSequenceIntervals(snapshot.completed, from, to),
	);
}

function normalizeSequenceIntervals(
	intervals: readonly SequenceCompletedInterval[],
	from: bigint,
	to: bigint,
): SequenceCompletedInterval[] {
	const ordered = intervals
		.map((interval) => {
			if (
				!interval ||
				typeof interval !== "object" ||
				typeof interval.from !== "bigint" ||
				typeof interval.to !== "bigint" ||
				interval.from < from ||
				interval.to > to ||
				interval.from > interval.to
			) {
				throw new Error("Invalid completed sequence source range");
			}
			return { from: interval.from, to: interval.to };
		})
		.sort((left, right) =>
			left.from < right.from ? -1 : left.from > right.from ? 1 : 0,
		);
	const result: SequenceCompletedInterval[] = [];
	for (const interval of ordered) {
		const previous = result.at(-1);
		if (previous && interval.from <= previous.to + 1n) {
			result[result.length - 1] = {
				from: previous.from,
				// biome-ignore lint/complexity/useMathMinMax: Math.max rejects bigint values.
				to: interval.to > previous.to ? interval.to : previous.to,
			};
		} else {
			result.push(interval);
		}
	}
	return result;
}

function sameSequenceIntervals(
	left: readonly SequenceCompletedInterval[],
	right: readonly SequenceCompletedInterval[],
): boolean {
	return (
		left.length === right.length &&
		left.every(
			(interval, index) =>
				interval.from === right[index]?.from &&
				interval.to === right[index]?.to,
		)
	);
}

function sequenceValueCompleted(
	value: bigint,
	intervals: readonly SequenceCompletedInterval[],
): boolean {
	return intervals.some(
		(interval) => value >= interval.from && value <= interval.to,
	);
}

function sequenceSourceReaderIndex(
	subtaskIndex: number | undefined,
	parallelism: number,
): number {
	const readerIndex = subtaskIndex ?? 0;
	if (
		!Number.isSafeInteger(readerIndex) ||
		readerIndex < 0 ||
		readerIndex >= parallelism ||
		(parallelism > 1 && subtaskIndex === undefined)
	) {
		throw new Error("Sequence source state contains an invalid reader index");
	}
	return readerIndex;
}

function validateSequenceBounds(from: bigint, to: bigint): void {
	if (typeof from !== "bigint" || typeof to !== "bigint") {
		throw new TypeError("Sequence source bounds must be bigints");
	}
	if (
		from < minimumSequenceValue ||
		from > maximumSequenceValue ||
		to < minimumSequenceValue ||
		to > maximumSequenceValue
	) {
		throw new RangeError(
			"Sequence source bounds must fit in a signed 64-bit integer",
		);
	}
	if (from > to) throw new RangeError("Sequence source 'from' must be <= 'to'");
}

/**
 * Adapts an async iterable for `fromAsyncIterable()`. A repeatable iterable
 * opens a fresh iterator for every execution attempt. A one-shot iterable,
 * such as an async generator object, can be read by a single attempt; a later
 * attempt fails instead of reporting success after reading nothing.
 */
export function asyncIterableSource<T>(
	iterable: AsyncIterable<T>,
): () => AsyncIterable<T> {
	const openedIterators = new WeakSet<object>();
	return () => {
		const iterator = iterable[Symbol.asyncIterator]();
		if (openedIterators.has(iterator)) {
			throw new Error(
				"fromAsyncIterable() cannot restart a one-shot async iterable that an " +
					"earlier execution attempt already read; pass a factory to " +
					"fromAsyncIterable to allow restarts, for example " +
					"fromAsyncIterable(() => createIterable())",
			);
		}
		openedIterators.add(iterator);
		return { [Symbol.asyncIterator]: () => iterator };
	};
}

/**
 * Lets a one-shot iterable be read once. A second read means an execution
 * attempt would silently see no input, so it fails with the fix instead.
 */
function singleReadIterable<T>(values: Iterable<T>): Iterable<T> {
	let read = false;
	return {
		[Symbol.iterator]() {
			if (read) {
				throw new Error(
					"fromCollection() cannot restart a one-shot iterable that an " +
						"earlier execution attempt already read; pass an array or " +
						"another repeatable iterable to allow restarts",
				);
			}
			read = true;
			return values[Symbol.iterator]();
		},
	};
}

export function collectionSource<T>(
	input: Iterable<T>,
	supportsRestoreOverride?: boolean,
): ParallelCheckpointableStreamSource<T> {
	const supportsRestore =
		supportsRestoreOverride ?? (input[Symbol.iterator]() as unknown) !== input;
	const values = supportsRestore ? input : singleReadIterable(input);
	return {
		...collectionSourceReader(values, undefined, supportsRestore),
		async rescaleSubtaskStates(oldParallelism, newParallelism, states) {
			validateParallelism(oldParallelism);
			validateParallelism(newParallelism);
			if (!supportsRestore) {
				throw new Error(
					"Collection source rescaling requires a repeatable iterable",
				);
			}
			if (states.size !== oldParallelism) {
				throw new Error(
					"Collection source rescaling requires state from every reader",
				);
			}
			const positions = new Array<number | undefined>(oldParallelism);
			const models = new Map<string, CollectionSourceProgressModel>();
			for (const [subtaskIndex, state] of states) {
				const readerIndex = collectionSourceReaderIndex(
					subtaskIndex,
					oldParallelism,
				);
				const snapshot = readCollectionSourceCheckpoint(state);
				positions[readerIndex] = snapshot.position;
				for (const model of snapshot.completed) {
					models.set(collectionSourceModelKey(model), model);
				}
			}
			const currentProgress = {
				parallelism: oldParallelism,
				positions: positions as number[],
			};
			const completedModels = normalizeCollectionSourceModels([
				...models.values(),
				currentProgress,
			]);
			return new Map(
				Array.from({ length: newParallelism }, (_, index) => [
					newParallelism === 1 ? undefined : index,
					{
						version: 2 as const,
						position: 0,
						completed: completedModels,
					} satisfies CollectionSourceCheckpoint,
				]),
			);
		},
		async createSubtaskSources(parallelism) {
			validateParallelism(parallelism);
			const partitions = Array.from({ length: parallelism }, () => [] as T[]);
			const partitionGlobalIndices = Array.from(
				{ length: parallelism },
				() => [] as number[],
			);
			let index = 0;
			for (const value of values) {
				if (!Number.isSafeInteger(index)) {
					throw new RangeError(
						"Collection source exceeds safe integer indexing",
					);
				}
				const owner = index % parallelism;
				partitions[owner]?.push(value);
				partitionGlobalIndices[owner]?.push(index);
				index += 1;
			}
			return partitions.map((partition, subtaskIndex) =>
				collectionSourceReader(
					partition,
					partitionGlobalIndices[subtaskIndex]!,
					supportsRestore,
				),
			);
		},
	};
}

function collectionSourceReader<T>(
	values: Iterable<T>,
	globalIndices: readonly number[] | undefined,
	supportsRestore: boolean,
): CheckpointableStreamSource<T> {
	let position = 0;
	let completed: CollectionSourceProgressModel[] = [];
	return {
		supportsRestore,
		open(context) {
			if (!context.checkpointingEnabled) {
				position = 0;
				completed = [];
			}
			const start = position;
			return (function* () {
				let index = 0;
				for (const value of values) {
					const currentIndex = index;
					if (!Number.isSafeInteger(currentIndex)) {
						throw new RangeError(
							"Collection source exceeds safe integer indexing",
						);
					}
					const globalIndex = globalIndices?.[currentIndex] ?? currentIndex;
					index += 1;
					position = currentIndex + 1;
					if (
						currentIndex < start ||
						collectionSourceIndexCompleted(globalIndex as number, completed)
					) {
						continue;
					}
					yield value;
				}
			})();
		},
		snapshotState() {
			return {
				version: 2,
				position,
				completed: normalizeCollectionSourceModels(completed),
			} satisfies CollectionSourceCheckpoint;
		},
		restoreState(state) {
			const snapshot = readCollectionSourceCheckpoint(state);
			position = snapshot.position;
			completed = [...snapshot.completed];
		},
	};
}

function readCollectionSourceCheckpoint(
	value: unknown,
): CollectionSourceCheckpoint {
	if (value === undefined) {
		return { version: 2, position: 0, completed: [] };
	}
	if (typeof value === "number") {
		if (!Number.isSafeInteger(value) || value < 0) {
			throw new Error("Invalid restored collection source position");
		}
		return { version: 2, position: value, completed: [] };
	}
	if (!value || typeof value !== "object") {
		throw new Error("Invalid restored collection source checkpoint");
	}
	const snapshot = value as Partial<CollectionSourceCheckpoint>;
	if (
		snapshot.version !== 2 ||
		!Number.isSafeInteger(snapshot.position) ||
		snapshot.position! < 0 ||
		!Array.isArray(snapshot.completed)
	) {
		throw new Error("Invalid restored collection source checkpoint");
	}
	return {
		version: 2,
		position: snapshot.position!,
		completed: normalizeCollectionSourceModels(snapshot.completed),
	};
}

function normalizeCollectionSourceModels(
	models: readonly CollectionSourceProgressModel[],
): CollectionSourceProgressModel[] {
	const merged = new Map<number, number[]>();
	for (const model of models) {
		if (!model || typeof model !== "object") {
			throw new Error("Invalid collection source progress model");
		}
		const parallelism = validateParallelism(model.parallelism);
		if (
			!Array.isArray(model.positions) ||
			model.positions.length !== parallelism
		) {
			throw new Error("Invalid collection source reader positions");
		}
		let positions = merged.get(parallelism);
		if (!positions) {
			positions = new Array<number>(parallelism).fill(0);
			merged.set(parallelism, positions);
		}
		for (let index = 0; index < parallelism; index += 1) {
			const position = model.positions[index];
			if (!Number.isSafeInteger(position) || position! < 0) {
				throw new Error("Invalid collection source reader position");
			}
			positions[index] = Math.max(positions[index]!, position!);
		}
	}
	return [...merged.entries()]
		.sort(([left], [right]) => left - right)
		.map(([parallelism, positions]) => ({ parallelism, positions }));
}

function collectionSourceModelKey(
	model: CollectionSourceProgressModel,
): string {
	return JSON.stringify([model.parallelism, model.positions]);
}

function collectionSourceReaderIndex(
	subtaskIndex: number | undefined,
	parallelism: number,
): number {
	if (parallelism === 1 && subtaskIndex === undefined) {
		return 0;
	}
	if (
		subtaskIndex === undefined ||
		!Number.isSafeInteger(subtaskIndex) ||
		subtaskIndex < 0 ||
		subtaskIndex >= parallelism
	) {
		throw new Error("Collection source state contains an invalid reader index");
	}
	return subtaskIndex;
}

function collectionSourceIndexCompleted(
	globalIndex: number,
	models: readonly CollectionSourceProgressModel[],
): boolean {
	return models.some((model) => {
		const owner = globalIndex % model.parallelism;
		const localIndex = Math.floor(globalIndex / model.parallelism);
		return localIndex < model.positions[owner]!;
	});
}
