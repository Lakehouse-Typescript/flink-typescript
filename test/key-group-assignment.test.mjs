import assert from "node:assert/strict";
import test from "node:test";
import { collectSink, StreamExecutionEnvironment } from "../dist/index.js";
import {
	keyedShuffle,
	keyPartitionForToken,
} from "../dist/stream/local-exchange.js";
import { keyedValueToken } from "../dist/stream/managed-state.js";

// Pinned key-to-key-group and key-to-subtask assignments.
//
// Keyed state in checkpoints and savepoints is split by key group, so the
// assignment is part of the state format: changing it sends restored keys to
// subtasks that do not hold their state. These values were computed once from
// the build and are hard-coded on purpose. Do not regenerate them to make this
// test pass; a change here needs a state migration.
//
// The key group of a key is murmur(hashCode(key)) % maxParallelism, where
// hashCode follows Java's hashCode for the matching Java type, and the subtask
// is floor(keyGroup * parallelism / maxParallelism), as in Flink's
// KeyGroupRangeAssignment. With parallelism equal to max parallelism the
// subtask is the key group itself.
//
// Columns: name, key, key group at max parallelism 128, key group at 32768,
// then subtask at (parallelism, max parallelism) (2, 128), (3, 128), (5, 256)
// and (7, 1000).
const assignments = [
	["ascii", "a", 81, 19409, 1, 1, 4, 1],
	["ascii-word", "customer-42", 95, 28511, 1, 2, 1, 5],
	["empty-string", "", 94, 31198, 1, 2, 4, 0],
	["latin1", "café", 54, 19638, 0, 1, 3, 1],
	["cjk", "日本語", 27, 6683, 0, 0, 0, 4],
	["astral", "😀", 54, 7350, 0, 1, 3, 0],
	["zero", 0, 94, 31198, 1, 2, 4, 0],
	["one", 1, 86, 16342, 1, 2, 4, 3],
	["minus-one", -1, 80, 15184, 1, 1, 1, 4],
	["small", 42, 29, 28189, 0, 0, 0, 3],
	// The keyed exchange caches the subtasks of integers 0 to 4095.
	["cache-edge", 4095, 98, 6370, 1, 2, 4, 4],
	["past-cache", 4096, 97, 30433, 1, 2, 4, 0],
	["int-max", 2147483647, 62, 19646, 0, 1, 3, 3],
	["int-min", -2147483648, 108, 10348, 1, 2, 2, 5],
	// Integers outside the 32-bit range hash as doubles.
	["past-int", 2147483648, 28, 19100, 0, 0, 3, 5],
	["max-safe", Number.MAX_SAFE_INTEGER, 75, 21579, 1, 1, 1, 0],
	["float", 1.5, 65, 833, 1, 1, 1, 1],
	["neg-float", -0.25, 74, 1354, 1, 1, 1, 4],
	["tenth", 0.1, 97, 25953, 1, 2, 1, 3],
	// -0 hashes as a double, like Java's Double.hashCode(-0.0), not as 0.
	["neg-zero", -0, 108, 10348, 1, 2, 2, 5],
	["nan", Number.NaN, 41, 12713, 0, 0, 3, 0],
	["inf", Number.POSITIVE_INFINITY, 122, 8442, 1, 2, 4, 2],
	["neg-inf", Number.NEGATIVE_INFINITY, 78, 1614, 1, 1, 1, 5],
	["true", true, 77, 11725, 1, 1, 4, 5],
	["false", false, 3, 32003, 0, 0, 0, 6],
	["bigint", 7n, 113, 4337, 1, 2, 4, 2],
	["neg-bigint", -7n, 18, 19602, 0, 0, 2, 1],
	["bigint-long-max", 9223372036854775807n, 108, 10348, 1, 2, 2, 5],
	["bigint-huge", 2n ** 80n + 3n, 116, 27252, 1, 2, 2, 0],
	["null", null, 72, 9032, 1, 1, 1, 3],
	["undefined", undefined, 22, 12182, 0, 0, 2, 4],
	["tuple", ["eu", 7], 38, 8486, 0, 0, 0, 1],
	["nested-array", ["a", ["b", 1n]], 15, 4367, 0, 0, 0, 4],
	["object", { id: 7, region: "eu" }, 127, 25983, 1, 2, 2, 2],
	["date", new Date(Date.UTC(2024, 0, 2, 3, 4, 5)), 23, 30359, 0, 0, 2, 4],
];

const keyGroupColumns = [
	[2, 128],
	[3, 32768],
];

const subtaskColumns = [
	[4, 2, 128],
	[5, 3, 128],
	[6, 5, 256],
	[7, 7, 1000],
];

function expectedAt(column) {
	return Object.fromEntries(assignments.map((row) => [row[0], row[column]]));
}

async function* keyedRecords() {
	for (const [name, key] of assignments) {
		yield { value: { name, key }, timestamp: 0 };
	}
}

async function shuffleSubtasks(parallelism, maxParallelism) {
	const outputs = keyedShuffle(
		keyedRecords(),
		parallelism,
		(value) => value.key,
		new AbortController().signal,
		maxParallelism,
	);
	const subtasks = {};
	await Promise.all(
		outputs.map(async (output, subtask) => {
			for await (const element of output) {
				if ("value" in element) subtasks[element.value.name] = subtask;
			}
		}),
	);
	return subtasks;
}

function tokenSubtasks(parallelism, maxParallelism) {
	return Object.fromEntries(
		assignments.map(([name, key]) => [
			name,
			keyPartitionForToken(keyedValueToken(key), parallelism, maxParallelism),
		]),
	);
}

async function jobSubtasks(parallelism, maxParallelism) {
	const environment = new StreamExecutionEnvironment();
	const keyed = environment
		.fromCollection(assignments.map(([name, key]) => ({ name, key })))
		.keyBy((value) => value.key)
		.setParallelism(parallelism)
		.mapRich(() => {
			let subtask;
			return {
				open(context) {
					subtask = context.subtaskIndex;
				},
				map(value) {
					return [value.name, subtask];
				},
			};
		});
	if (maxParallelism !== undefined) keyed.setMaxParallelism(maxParallelism);
	keyed.sinkTo(collectSink());
	const result = await environment.execute("key-group-assignment");
	return Object.fromEntries(result.sinks[0].value.map(({ value }) => value));
}

test("key groups of representative keys stay pinned", async () => {
	for (const [column, maxParallelism] of keyGroupColumns) {
		const expected = expectedAt(column);
		assert.deepEqual(
			tokenSubtasks(maxParallelism, maxParallelism),
			expected,
			`token key groups at max parallelism ${maxParallelism}`,
		);
		assert.deepEqual(
			await shuffleSubtasks(maxParallelism, maxParallelism),
			expected,
			`routed key groups at max parallelism ${maxParallelism}`,
		);
	}
});

test("keyed exchanges route representative keys to pinned subtasks", async () => {
	for (const [column, parallelism, maxParallelism] of subtaskColumns) {
		const expected = expectedAt(column);
		const label = `parallelism ${parallelism}, max parallelism ${maxParallelism}`;
		assert.deepEqual(
			await shuffleSubtasks(parallelism, maxParallelism),
			expected,
			`routed subtasks at ${label}`,
		);
		// Rescaling state from a checkpoint assigns keys from their stored
		// tokens, so it must agree with routing the live key.
		assert.deepEqual(
			tokenSubtasks(parallelism, maxParallelism),
			expected,
			`token subtasks at ${label}`,
		);
	}
});

test("keyed operators in a job see the pinned subtasks", async () => {
	// Parallelism 2 keeps the default max parallelism of 128.
	assert.deepEqual(await jobSubtasks(2), expectedAt(4));
	assert.deepEqual(await jobSubtasks(7, 1000), expectedAt(7));
});
