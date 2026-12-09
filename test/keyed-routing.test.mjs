import assert from "node:assert/strict";
import test from "node:test";
import {
	collectSink,
	MapStateDescriptor,
	StreamExecutionEnvironment,
	TumblingEventTimeWindows,
	ValueStateDescriptor,
	WatermarkStrategy,
} from "../dist/index.js";

// Both orders belong to customer c1, but each has its own id. Keying the
// orders by id first, then by customer, used to leave the id routed key on
// the records at parallelism 1, and the second keyed operator trusted it.
const orders = [
	{ id: "o1", customer: "c1", t: 1 },
	{ id: "o2", customer: "c1", t: 2 },
];
const customers = [{ customer: "c1", t: 1 }];
const watermarks = WatermarkStrategy.forBoundedOutOfOrderness(1_000);

/** The orders after a keyed filter, which passes each record on unchanged. */
function filteredOrders(environment) {
	return environment
		.fromCollection(orders)
		.assignTimestampsAndWatermarks((order) => order.t, watermarks)
		.keyBy((order) => order.id)
		.filter(() => true);
}

function customerStream(environment) {
	return environment
		.fromCollection(customers)
		.assignTimestampsAndWatermarks((customer) => customer.t, watermarks);
}

async function sortedValues(environment, stream) {
	const sink = stream.sinkTo(collectSink());
	const result = await environment.execute("keyed-routing");
	return sink
		.valueFrom(result)
		.map((record) => record.value)
		.sort();
}

/**
 * Counts the records of each key in keyed state, across both inputs of a
 * two-input function, and emits `key#count` for each.
 */
function countPerKey() {
	const descriptor = new ValueStateDescriptor("records-per-key", 0);
	let count;
	const emit = (context, output) => {
		count.update(count.value() + 1);
		// A keyed process function's context has `key`, the others getCurrentKey().
		const key = context.getCurrentKey?.() ?? context.key;
		output.collect(`${key}#${count.value()}`);
	};
	return {
		open(state) {
			count = state.getState(descriptor);
		},
		processElement1: (_value, context, output) => emit(context, output),
		processElement2: (_value, context, output) => emit(context, output),
		processElement: (_value, context, output) => emit(context, output),
		processBroadcastElement() {},
	};
}

for (const parallelism of [1, 2]) {
	test(`an interval join keys records by its own selector after a keyed filter at parallelism ${parallelism}`, async () => {
		const environment = new StreamExecutionEnvironment();
		const joined = filteredOrders(environment)
			.keyBy((order) => order.customer)
			.intervalJoin(
				customerStream(environment).keyBy((customer) => customer.customer),
			)
			.between(-10, 10)
			.process(() => ({
				processElement(order, customer, _context, output) {
					output.collect(`${order.id}-${customer.customer}`);
				},
			}))
			.setParallelism(parallelism);
		assert.deepEqual(await sortedValues(environment, joined), [
			"o1-c1",
			"o2-c1",
		]);
	});
}

test("a window join keys records by its own selector after a keyed filter", async () => {
	const environment = new StreamExecutionEnvironment();
	const joined = filteredOrders(environment)
		.join(customerStream(environment))
		.where((order) => order.customer)
		.equalTo((customer) => customer.customer)
		.window(TumblingEventTimeWindows.of(10))
		.apply({ join: (order, customer) => `${order.id}-${customer.customer}` });
	assert.deepEqual(await sortedValues(environment, joined), ["o1-c1", "o2-c1"]);
});

test("a window co-group keys records by its own selector after a keyed filter", async () => {
	const environment = new StreamExecutionEnvironment();
	const grouped = filteredOrders(environment)
		.coGroup(customerStream(environment))
		.where((order) => order.customer)
		.equalTo((customer) => customer.customer)
		.window(TumblingEventTimeWindows.of(10))
		.apply({
			coGroup(orderGroup, customerGroup, output) {
				const ids = [...orderGroup].map((order) => order.id).sort();
				output.collect(`${ids.join("+")}/${[...customerGroup].length}`);
			},
		});
	assert.deepEqual(await sortedValues(environment, grouped), ["o1+o2/1"]);
});

test("a keyed co-process function keys records by its own selectors after a keyed filter", async () => {
	const environment = new StreamExecutionEnvironment();
	const counted = filteredOrders(environment)
		.connect(customerStream(environment))
		.keyBy(
			(order) => order.customer,
			(customer) => customer.customer,
		)
		.process(countPerKey());
	// All three records share key c1 and its state.
	assert.deepEqual(await sortedValues(environment, counted), [
		"c1#1",
		"c1#2",
		"c1#3",
	]);
});

test("a keyed broadcast process function keys records by its own selector after a keyed filter", async () => {
	const environment = new StreamExecutionEnvironment();
	const rules = new MapStateDescriptor("rules");
	const counted = filteredOrders(environment)
		.keyBy((order) => order.customer)
		.connect(environment.fromElements({ rule: 1 }).broadcast(rules))
		.process(countPerKey());
	assert.deepEqual(await sortedValues(environment, counted), ["c1#1", "c1#2"]);
});

test("single-input keyed operators key records by their own selector after a keyed filter", async () => {
	const environment = new StreamExecutionEnvironment();
	const byCustomer = () => filteredOrders(environment).keyBy((o) => o.customer);
	const processed = byCustomer().process(countPerKey());
	const reduced = byCustomer().reduce((total, order) => ({
		...order,
		id: `${total.id}+${order.id}`,
	}));
	const windowed = byCustomer()
		.windowTumbling(10)
		.process({
			process(key, _context, elements, output) {
				output.collect(`${key}:${[...elements].length}`);
			},
		});
	const sinks = [processed, reduced, windowed].map((stream) =>
		stream.sinkTo(collectSink()),
	);
	const result = await environment.execute("keyed-routing-single-input");
	const [processedValues, reducedValues, windowedValues] = sinks.map((sink) =>
		sink.valueFrom(result).map((record) => record.value),
	);
	assert.deepEqual(processedValues.sort(), ["c1#1", "c1#2"]);
	assert.deepEqual(
		reducedValues.map((order) => order.id),
		["o1", "o1+o2"],
	);
	assert.deepEqual(windowedValues, ["c1:2"]);
});
