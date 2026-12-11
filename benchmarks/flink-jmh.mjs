import { StreamExecutionEnvironment, collectSink } from "../dist/index.js";
import {
	STREAM_FAST_NEXT_ABORT_NEUTRAL,
	STREAM_FAST_NEXT,
	STREAM_FAST_NEXT_DONE,
	STREAM_FAST_NEXT_NO_FALLBACK,
} from "../dist/stream/async-iterable.js";

const env = runtimeEnvironment();
const inputRecords = positiveInteger(
	env.FLINK_TS_JMH_RECORDS,
	100_000,
	"FLINK_TS_JMH_RECORDS",
);
const tupleRecords = positiveInteger(
	env.FLINK_TS_JMH_TUPLE_KEYBY_RECORDS,
	inputRecords,
	"FLINK_TS_JMH_TUPLE_KEYBY_RECORDS",
);
const arrayRecords = positiveInteger(
	env.FLINK_TS_JMH_ARRAY_KEYBY_RECORDS,
	inputRecords,
	"FLINK_TS_JMH_ARRAY_KEYBY_RECORDS",
);
const warmups = nonNegativeInteger(
	env.FLINK_TS_JMH_WARMUPS,
	1,
	"FLINK_TS_JMH_WARMUPS",
);
const samples = positiveInteger(
	env.FLINK_TS_JMH_SAMPLES,
	5,
	"FLINK_TS_JMH_SAMPLES",
);
const filter = env.FLINK_TS_JMH_FILTER?.toLowerCase() ?? "";

const workloads = [
	["mapFilterKeyByReduce", inputRecords],
	["globalWindow", inputRecords],
	["tumblingWindow", inputRecords],
	["slidingWindow", inputRecords],
	["sessionWindow", inputRecords],
	["tupleKeyBy", tupleRecords],
	["arrayKeyBy", arrayRecords],
	["checkpointedSource", inputRecords],
].filter(([name]) => name.toLowerCase().includes(filter));

if (workloads.length === 0) {
	throw new Error(`No Flink JMH workloads match ${filter}`);
}

for (const [name, recordCount] of workloads) {
	const validationCount = Math.min(recordCount, 10_000);
	const sourceParallelism = name.endsWith("KeyBy") ? 4 : 1;
	const validation = await runOnce(name, validationCount, true);
	const expected = expectedSummary(name, validationCount, sourceParallelism);
	assertSummary(name, validation.summary, expected);

	for (let index = 0; index < warmups; index += 1) {
		await runOnce(name, recordCount, false);
	}

	const elapsedSamplesMs = [];
	for (let index = 0; index < samples; index += 1) {
		const result = await runOnce(name, recordCount, false);
		elapsedSamplesMs.push(result.elapsedMs);
	}
	elapsedSamplesMs.sort((left, right) => left - right);
	const medianMs = elapsedSamplesMs[Math.floor(elapsedSamplesMs.length / 2)];
	console.log(
		JSON.stringify({
			workload: name,
			recordsPerSourceSubtask: recordCount,
			totalInputRecords: recordCount * sourceParallelism,
			samplesMs: elapsedSamplesMs.map((value) => Number(value.toFixed(2))),
			medianMs: Number(medianMs.toFixed(2)),
			jmhEquivalentOperationsPerSecond: Math.round(
				(recordCount / medianMs) * 1_000,
			),
			actualRowsPerSecond: Math.round(
				((recordCount * sourceParallelism) / medianMs) * 1_000,
			),
			validation,
			runtime: runtimeName(),
		}),
	);
}

async function runOnce(name, recordCount, validate) {
	const environment = new StreamExecutionEnvironment();
	const sink =
		validate && !name.endsWith("KeyBy")
			? collectSink()
			: benchmarkParallelSink(validate);
	const output = buildWorkload(environment, name, recordCount);
	output.sinkTo(sink, `Benchmark ${name} Sink`);
	const startedAt = performance.now();
	const result = await environment.execute(`flink-jmh-${name}`);
	const elapsedMs = performance.now() - startedAt;
	if (result.sinks.length !== 1) {
		throw new Error(`${name} produced ${result.sinks.length} sinks`);
	}
	return {
		elapsedMs,
		...(validate && {
			summary: summarize(name, result.sinks[0].value, result.metrics),
		}),
	};
}

function buildWorkload(environment, name, recordCount) {
	if (name === "mapFilterKeyByReduce") {
		const mapped = environment
			.fromSource(
				generatedParallelSource(recordCount, (index) => ({
					key: index % 1_000,
					value: index,
				})),
				"Map Filter KeyBy Reduce Source",
			)
			.mapSync((record) => ({ key: record.key, value: record.value + 1 }));
		const keyed = filterSyncIfAvailable(
			mapped,
			(record) => record.value % 2 === 0,
		).keyBySync((record) => record.key);
		return reduceSyncIfAvailable(keyed, sumRecords, "Keyed Reduce");
	}

	if (name === "checkpointedSource") {
		const mapped = environment
			.enableCheckpointing(5)
			.fromSource(checkpointedRangeSource(recordCount), "Checkpointed Source")
			.mapSync((record) => ({ key: record.key, value: record.value + 1 }));
		return filterSyncIfAvailable(mapped, (record) => record.value % 2 === 0);
	}

	if (name === "tupleKeyBy") {
		return environment
			.fromSource(
				generatedParallelSource(recordCount, undefined, 10, "tuple"),
				"Tuple Source",
			)
			.setParallelism(4)
			.keyBySync((record) => record.f0)
			.setParallelism(4);
	}

	if (name === "arrayKeyBy") {
		return environment
			.fromSource(
				generatedParallelSource(recordCount, undefined, 10, "array"),
				"Array Source",
			)
			.setParallelism(4)
			.keyBySync((record) => record[0])
			.setParallelism(4);
	}

	const keyed = environment
		.fromSource(
			generatedParallelSource(recordCount, (index) => ({
				key: index % 1_000,
				value: index,
				timestamp: index,
			})),
			"Window Source",
		)
		.assignTimestampsSync((record) => record.timestamp)
		.mapSync((record) => ({ key: record.key, value: record.value * 2 }))
		.keyBySync((record) => record.key);

	if (name === "globalWindow") {
		return keyed.windowGlobal().reduceSync(sumRecords, "Global Window");
	}
	if (name === "tumblingWindow") {
		return keyed
			.windowTumbling(10_000_000)
			.reduceSync(sumRecords, "Tumbling Window");
	}
	if (name === "slidingWindow") {
		return keyed
			.windowSliding(10_000_000, 1_000_000)
			.reduceSync(sumRecords, "Sliding Window");
	}
	if (name === "sessionWindow") {
		return keyed
			.windowSession(500_000)
			.reduceSync(sumRecords, "Session Window");
	}
	throw new Error(`Unknown Flink JMH workload ${name}`);
}

// A synchronous source whose checkpoint state is its read position.
function checkpointedRangeSource(recordCount) {
	let position = 0;
	return {
		supportsRestore: true,
		open() {
			const iterator = {
				next() {
					if (position >= recordCount) return { value: undefined, done: true };
					const index = position;
					position += 1;
					return { value: { key: index % 1_000, value: index }, done: false };
				},
			};
			return { [Symbol.iterator]: () => iterator };
		},
		snapshotState() {
			return { position };
		},
		restoreState(state) {
			position = state?.position ?? 0;
		},
	};
}

function generatedParallelSource(recordCount, createValue, keyCount, keyShape) {
	return {
		open(_context) {
			return createRangeSource(0, recordCount, createValue, keyCount, keyShape);
		},
		snapshotState() {
			return null;
		},
		restoreState() {},
		createSubtaskSources(parallelism) {
			return Array.from({ length: parallelism }, () => {
				return {
					open(_context) {
						return createRangeSource(
							0,
							recordCount,
							createValue,
							keyCount,
							keyShape,
						);
					},
					snapshotState() {
						return 0;
					},
					restoreState() {},
				};
			});
		},
	};
}

function createRangeSource(start, end, createValue, keyCount, keyShape) {
	if (keyCount === undefined) {
		return createIndexRangeSource(start, end, createValue);
	}
	if (keyShape === "tuple") {
		return createTupleKeyRangeSource(start, end, keyCount);
	}
	if (keyShape === "array") {
		return createArrayKeyRangeSource(start, end, keyCount);
	}
	throw new Error(`Unsupported key source shape ${keyShape}`);
}

function createIndexRangeSource(start, end, createValue) {
	let index = start;
	let finished = false;
	const iterator = {
		[STREAM_FAST_NEXT_ABORT_NEUTRAL]: true,
		[STREAM_FAST_NEXT_NO_FALLBACK]: true,
		next() {
			if (finished || index >= end) {
				finished = true;
				return { value: undefined, done: true };
			}
			const value = createValue(index);
			index += 1;
			return { value, done: false };
		},
		[STREAM_FAST_NEXT]() {
			if (finished || index >= end) {
				finished = true;
				return STREAM_FAST_NEXT_DONE;
			}
			const value = createValue(index);
			index += 1;
			return value;
		},
	};
	return { [Symbol.iterator]: () => iterator };
}

function createTupleKeyRangeSource(start, end, keyCount) {
	let index = start;
	let key = start;
	let finished = false;
	const iterator = {
		[STREAM_FAST_NEXT_ABORT_NEUTRAL]: true,
		[STREAM_FAST_NEXT_NO_FALLBACK]: true,
		next() {
			if (finished || index >= end) {
				finished = true;
				return { value: undefined, done: true };
			}
			const value = { f0: key, f1: 1 };
			index += 1;
			key += 1;
			if (key === keyCount) key = 0;
			return { value, done: false };
		},
		[STREAM_FAST_NEXT]() {
			if (finished || index >= end) {
				finished = true;
				return STREAM_FAST_NEXT_DONE;
			}
			const value = { f0: key, f1: 1 };
			index += 1;
			key += 1;
			if (key === keyCount) key = 0;
			return value;
		},
	};
	return { [Symbol.iterator]: () => iterator };
}

function createArrayKeyRangeSource(start, end, keyCount) {
	let index = start;
	let key = start;
	let finished = false;
	const iterator = {
		[STREAM_FAST_NEXT_ABORT_NEUTRAL]: true,
		[STREAM_FAST_NEXT_NO_FALLBACK]: true,
		next() {
			if (finished || index >= end) {
				finished = true;
				return { value: undefined, done: true };
			}
			const value = [key, 1];
			index += 1;
			key += 1;
			if (key === keyCount) key = 0;
			return { value, done: false };
		},
		[STREAM_FAST_NEXT]() {
			if (finished || index >= end) {
				finished = true;
				return STREAM_FAST_NEXT_DONE;
			}
			const value = [key, 1];
			index += 1;
			key += 1;
			if (key === keyCount) key = 0;
			return value;
		},
	};
	return { [Symbol.iterator]: () => iterator };
}

function sumRecords(previous, current) {
	return { key: previous.key, value: previous.value + current.value };
}

function filterSyncIfAvailable(stream, predicate) {
	return typeof stream.filterSync === "function"
		? stream.filterSync(predicate)
		: stream.filter(predicate);
}

function reduceSyncIfAvailable(stream, reducer, name) {
	return typeof stream.reduceSync === "function"
		? stream.reduceSync(reducer, name)
		: stream.reduce(reducer, name);
}

function benchmarkParallelSink(collect) {
	return {
		name: collect ? "Benchmark Collect Sink" : "Benchmark Discarding Sink",
		createWriter() {
			if (collect) {
				const collected = [];
				return {
					async write(records) {
						const iterator = records[Symbol.asyncIterator]();
						while (true) {
							const next = iterator.next();
							const result = isPromiseLike(next) ? await next : next;
							if (result.done) break;
							collected.push(result.value);
						}
						return collected;
					},
				};
			}
			return {
				async write(records) {
					const iterator = records[Symbol.asyncIterator]();
					const fastNext = iterator[STREAM_FAST_NEXT];
					while (true) {
						const element = fastNext?.();
						if (element === STREAM_FAST_NEXT_DONE) break;
						if (element !== undefined) continue;
						const next = iterator.next();
						const result = isPromiseLike(next) ? await next : next;
						if (result.done) break;
					}
					return undefined;
				},
			};
		},
	};
}

function summarize(name, records, metrics) {
	if (!Array.isArray(records)) {
		throw new Error(`${name} validation sink did not collect an array`);
	}
	if (
		(name === "tupleKeyBy" || name === "arrayKeyBy") &&
		records.every(Array.isArray)
	) {
		const ownerByKey = new Map();
		for (const [writerIndex, writerRecords] of records.entries()) {
			for (const record of writerRecords) {
				const key = name === "tupleKeyBy" ? record.value.f0 : record.value[0];
				const previousOwner = ownerByKey.get(key);
				if (previousOwner !== undefined && previousOwner !== writerIndex) {
					throw new Error(`${name} key ${key} was split across sink subtasks`);
				}
				ownerByKey.set(key, writerIndex);
			}
		}
		records = records.flat();
	}
	let keySum = 0;
	let valueSum = 0;
	for (const record of records) {
		if (name === "mapFilterKeyByReduce") {
			keySum += record.value.key;
			valueSum += record.value.value;
		} else if (name === "tupleKeyBy") {
			keySum += record.value.f0;
			valueSum += record.value.f1;
		} else if (name === "arrayKeyBy") {
			keySum += record.value[0];
			valueSum += record.value[1];
		} else {
			const result = record.value;
			keySum += result.key ?? 0;
			valueSum += result.value;
		}
	}
	return {
		outputRecords: records.length,
		keySum,
		valueSum,
		windowStartSum: 0,
		windowEndSum: 0,
		...(name === "globalWindow" && {
			inputRecords: sumOperatorInputRecords(metrics, "Global Window"),
		}),
	};
}

function sumOperatorInputRecords(metrics, operatorName) {
	let count = 0;
	for (const group of metrics) {
		if (!decodeURIComponent(group.scope).includes(operatorName)) continue;
		count += group.metrics.numRecordsIn?.value ?? 0;
	}
	return count;
}

function expectedSummary(name, count, sourceParallelism) {
	if (name === "mapFilterKeyByReduce") {
		const runningTotals = new Map();
		let outputRecords = 0;
		let keySum = 0;
		let valueSum = 0;
		for (let index = 0; index < count; index += 1) {
			const value = index + 1;
			if (value % 2 !== 0) continue;
			const key = index % 1_000;
			const total = (runningTotals.get(key) ?? 0) + value;
			runningTotals.set(key, total);
			outputRecords += 1;
			keySum += key;
			valueSum += total;
		}
		return {
			outputRecords,
			keySum,
			valueSum,
			windowStartSum: 0,
			windowEndSum: 0,
		};
	}
	if (name === "checkpointedSource") {
		const summary = emptySummary();
		for (let index = 1; index < count; index += 2) {
			summary.outputRecords += 1;
			summary.keySum += index % 1_000;
			summary.valueSum += index + 1;
		}
		return summary;
	}
	if (name === "globalWindow") {
		return { ...emptySummary(), inputRecords: count };
	}
	if (name === "tupleKeyBy" || name === "arrayKeyBy") {
		return {
			outputRecords: count * sourceParallelism,
			keySum: sumModulo(count, 10) * sourceParallelism,
			valueSum: count * sourceParallelism,
			windowStartSum: 0,
			windowEndSum: 0,
		};
	}

	const activeKeys = Math.min(count, 1_000);
	const keySum = (activeKeys * (activeKeys - 1)) / 2;
	const valueSum = count * (count - 1);
	if (name === "tumblingWindow") {
		return {
			outputRecords: activeKeys,
			keySum,
			valueSum,
			windowStartSum: 0,
			windowEndSum: 0,
		};
	}
	if (name === "slidingWindow") {
		return {
			outputRecords: activeKeys * 10,
			keySum: keySum * 10,
			valueSum: valueSum * 10,
			windowStartSum: 0,
			windowEndSum: 0,
		};
	}

	return {
		outputRecords: activeKeys,
		keySum,
		valueSum,
		windowStartSum: 0,
		windowEndSum: 0,
	};
}

function sumModulo(count, modulus) {
	const fullCycles = Math.floor(count / modulus);
	const remainder = count % modulus;
	return (
		(fullCycles * modulus * (modulus - 1)) / 2 +
		(remainder * (remainder - 1)) / 2
	);
}

function emptySummary() {
	return {
		outputRecords: 0,
		keySum: 0,
		valueSum: 0,
		windowStartSum: 0,
		windowEndSum: 0,
	};
}

function assertSummary(name, actual, expected) {
	for (const [field, expectedValue] of Object.entries(expected)) {
		if (actual[field] !== expectedValue) {
			throw new Error(
				`${name} ${field} was ${actual[field]}; expected ${expectedValue}`,
			);
		}
	}
}

function positiveInteger(value, fallback, name) {
	const parsed = value === undefined ? fallback : Number(value);
	if (!Number.isSafeInteger(parsed) || parsed <= 0) {
		throw new RangeError(`${name} must be a positive safe integer`);
	}
	return parsed;
}

function nonNegativeInteger(value, fallback, name) {
	const parsed = value === undefined ? fallback : Number(value);
	if (!Number.isSafeInteger(parsed) || parsed < 0) {
		throw new RangeError(`${name} must be a non-negative safe integer`);
	}
	return parsed;
}

function runtimeEnvironment() {
	if (typeof process !== "undefined") return process.env;
	if (typeof Deno !== "undefined") return Deno.env.toObject();
	return {};
}

function runtimeName() {
	if (typeof Bun !== "undefined") return `bun ${Bun.version}`;
	if (typeof Deno !== "undefined") return `deno ${Deno.version.deno}`;
	return `node ${process.version}`;
}

function isPromiseLike(value) {
	return (
		value !== null &&
		typeof value === "object" &&
		typeof value.then === "function"
	);
}
