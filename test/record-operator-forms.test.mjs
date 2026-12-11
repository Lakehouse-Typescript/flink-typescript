// The record operators of DataStream and KeyedStream run in up to four forms:
// unfused over their input, one element at a time, one record at a time in
// place, and fused into a chain. Each form has its own code, so this test runs
// every form an operator has on the same input and checks that they agree.

import assert from "node:assert/strict";
import test from "node:test";
import { StreamExecutionEnvironment } from "../dist/index.js";
import { MetricRegistry } from "../dist/stream/metrics.js";
import { FusedRecordStream } from "../dist/stream/operator-fusion.js";

const metricGroup = new MetricRegistry().rootGroup;

function createContext() {
	return {
		executionId: "record-operator-forms-1",
		jobName: "record-operator-forms",
		signal: new AbortController().signal,
		restoredState: new Map(),
		metricGroup,
		getMetricGroup: () => metricGroup,
	};
}

/** A new copy of the input each time, since the in-place form changes records. */
function inputElements() {
	return [
		{ value: 1, timestamp: 5 },
		{ value: 2, timestamp: undefined },
		{ kind: "watermark", timestamp: 5 },
		{ value: 3, timestamp: 7, sourceSplitId: "split-0" },
		{ kind: "watermark-status", status: "idle" },
		{ kind: "checkpoint", checkpointId: 1n, states: new Map() },
		{ value: 4, timestamp: 9 },
		{ kind: "watermark-status", status: "active" },
		{ value: 5, timestamp: 11 },
		{ kind: "watermark", timestamp: Number.POSITIVE_INFINITY },
	];
}

/** The output expected when `apply` maps each record to its output records. */
function expectedElements(apply) {
	return inputElements().flatMap((element) =>
		"kind" in element ? [element] : apply(element),
	);
}

async function* asAsyncIterable(elements) {
	yield* elements;
}

async function collect(stream) {
	const elements = [];
	for await (const element of stream) elements.push(element);
	return elements;
}

/**
 * The graph nodes `build` adds after a source, in order. Each is named
 * "Under Test" so it can be told apart from the source.
 */
function operatorNodes(build) {
	const environment = new StreamExecutionEnvironment();
	build(environment.fromElements(0)).forEach(() => {});
	return environment.graph
		.executionGraph()
		.nodes.filter(({ name }) => name === "Under Test");
}

/** The forms that `node` has. */
function formsOf(node) {
	return [
		"unfused",
		...(node.processElement ? ["per-element", "fused"] : []),
		...(node.processRecordSync ? ["record-sync"] : []),
		...(node.processElementInPlace ? ["in-place"] : []),
	];
}

/** Runs `node` in `form` on the input. */
async function runForm(node, form) {
	const context = createContext();
	const input = inputElements();
	switch (form) {
		case "unfused":
			return collect(node.create([asAsyncIterable(input)], context));
		case "fused":
			return collect(
				new FusedRecordStream(asAsyncIterable(input), [node], context),
			);
		case "per-element": {
			const output = [];
			for (const element of input) {
				const processed = await node.processElement(element, context);
				if (processed !== undefined) output.push(processed);
			}
			return output;
		}
		case "record-sync": {
			const output = [];
			for (const element of input) {
				if ("kind" in element) {
					output.push(element);
					continue;
				}
				const processed = node.processRecordSync(element, context);
				if (processed !== undefined) output.push(processed);
			}
			return output;
		}
		case "in-place": {
			const output = [];
			for (const element of input) {
				if ("kind" in element) {
					output.push(await node.processElement(element, context));
					continue;
				}
				const processed = node.processElementInPlace(element, context);
				if (node.processElementInPlaceSync) {
					assert.equal(processed, undefined, "in-place form is synchronous");
				}
				await processed;
				output.push(element);
			}
			return output;
		}
		default:
			throw new Error(`unknown form ${form}`);
	}
}

const ELEMENT_FORMS = ["unfused", "per-element", "fused", "in-place"];

const cases = [
	{
		name: "map with a synchronous mapper",
		build: (stream) => stream.map((value) => value * 10, "Under Test"),
		forms: ELEMENT_FORMS,
		apply: (record) => [{ ...record, value: record.value * 10 }],
	},
	{
		name: "map with an asynchronous mapper",
		build: (stream) => stream.map(async (value) => `v${value}`, "Under Test"),
		forms: ELEMENT_FORMS,
		apply: (record) => [{ ...record, value: `v${record.value}` }],
	},
	{
		name: "mapSync",
		build: (stream) =>
			stream.mapSync((value) => ({ doubled: value * 2 }), "Under Test"),
		forms: ELEMENT_FORMS,
		inPlaceSync: true,
		apply: (record) => [{ ...record, value: { doubled: record.value * 2 } }],
	},
	{
		name: "assignTimestamps with a synchronous assigner",
		build: (stream) =>
			stream.assignTimestamps(
				(value, previous) => (previous ?? 100) + value,
				"Under Test",
			),
		forms: ELEMENT_FORMS,
		apply: (record) => [
			{ ...record, timestamp: (record.timestamp ?? 100) + record.value },
		],
	},
	{
		name: "assignTimestamps with an asynchronous assigner of dates",
		build: (stream) =>
			stream.assignTimestamps(
				async (value) => new Date(value * 1000),
				"Under Test",
			),
		forms: ELEMENT_FORMS,
		apply: (record) => [{ ...record, timestamp: record.value * 1000 }],
	},
	{
		name: "assignTimestampsSync",
		build: (stream) =>
			stream.assignTimestampsSync((value) => value * 3, "Under Test"),
		forms: ELEMENT_FORMS,
		inPlaceSync: true,
		apply: (record) => [{ ...record, timestamp: record.value * 3 }],
	},
	{
		name: "filter with a synchronous predicate",
		build: (stream) => stream.filter((value) => value % 2 === 1, "Under Test"),
		forms: ["unfused", "per-element", "fused"],
		apply: (record) => (record.value % 2 === 1 ? [record] : []),
	},
	{
		name: "filter with an asynchronous predicate",
		build: (stream) => stream.filter(async (value) => value > 2, "Under Test"),
		forms: ["unfused", "per-element", "fused"],
		apply: (record) => (record.value > 2 ? [record] : []),
	},
	{
		name: "filterSync",
		build: (stream) =>
			stream.filterSync((value) => value % 2 === 1, "Under Test"),
		forms: ["unfused", "per-element", "fused", "record-sync"],
		apply: (record) => (record.value % 2 === 1 ? [record] : []),
	},
	{
		name: "flatMap to an array",
		build: (stream) =>
			stream.flatMap((value) => [value, value + 100], "Under Test"),
		forms: ["unfused"],
		apply: (record) => [record, { ...record, value: record.value + 100 }],
	},
	{
		name: "flatMap to an array of promises",
		build: (stream) =>
			stream.flatMap(
				(value) => (value === 2 ? [] : [Promise.resolve(-value)]),
				"Under Test",
			),
		forms: ["unfused"],
		apply: (record) =>
			record.value === 2 ? [] : [{ ...record, value: -record.value }],
	},
	{
		name: "flatMap to an iterable",
		build: (stream) =>
			stream.flatMap(function* (value) {
				for (let index = 0; index < value % 3; index += 1) yield index;
			}, "Under Test"),
		forms: ["unfused"],
		apply: (record) =>
			Array.from({ length: record.value % 3 }, (_, index) => ({
				...record,
				value: index,
			})),
	},
	{
		name: "flatMap to an async iterable",
		build: (stream) =>
			stream.flatMap(async function* (value) {
				yield `${value}a`;
				yield `${value}b`;
			}, "Under Test"),
		forms: ["unfused"],
		apply: (record) => [
			{ ...record, value: `${record.value}a` },
			{ ...record, value: `${record.value}b` },
		],
	},
];

for (const { name, build, forms, inPlaceSync = false, apply } of cases) {
	const expected = expectedElements(apply);
	test(`${name} gives the same output in every form`, async () => {
		const [node] = operatorNodes(build);
		assert.ok(node);
		assert.deepEqual(formsOf(node), forms);
		assert.equal(node.processElementInPlaceSync === true, inPlaceSync);
		for (const form of forms) {
			assert.deepEqual(await runForm(node, form), expected, form);
		}
	});
}

// KeyedStream has no element forms: its operators run per subtask after the
// records are partitioned by key, so they cannot be fused. At parallelism 1
// they keep the input order, and must match the DataStream operators.
const keyedCases = cases
	.filter(({ name }) => !name.includes("Sync"))
	.map(({ name, build, apply }) => ({
		name: `keyed ${name}`,
		build: (stream) => build(stream.keyBy((value) => value % 2)),
		apply,
	}));

for (const { name, build, apply } of keyedCases) {
	test(`${name} matches the DataStream operator`, async () => {
		const [node] = operatorNodes(build);
		assert.ok(node);
		assert.deepEqual(formsOf(node), ["unfused"]);
		assert.deepEqual(await runForm(node, "unfused"), expectedElements(apply));
	});
}

test("fused chains of record operators match the operators run one by one", async () => {
	for (const build of [
		// Both stages update records synchronously in place.
		(stream) =>
			stream
				.mapSync((value) => value + 1, "Under Test")
				.assignTimestampsSync((value) => value * 2, "Under Test"),
		// Both stages update records in place, the first asynchronously.
		(stream) =>
			stream
				.map(async (value) => value * 10, "Under Test")
				.mapSync((value) => `${value}!`, "Under Test"),
		// Three stages, so the general path runs them.
		(stream) =>
			stream
				.assignTimestamps((value) => value, "Under Test")
				.map((value) => value * 3, "Under Test")
				.mapSync((value) => [value], "Under Test"),
	]) {
		const nodes = operatorNodes(build);
		assert.ok(nodes.length >= 2);
		const unfused = nodes.reduce(
			(stream, node) => node.create([stream], createContext()),
			asAsyncIterable(inputElements()),
		);
		assert.deepEqual(
			await collect(
				new FusedRecordStream(
					asAsyncIterable(inputElements()),
					nodes,
					createContext(),
				),
			),
			await collect(unfused),
		);
	}
});
