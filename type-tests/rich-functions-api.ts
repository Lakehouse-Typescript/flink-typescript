import {
	ListStateDescriptor,
	MapStateDescriptor,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
	WatermarkStrategy,
	type KeyedRichMapFunction,
	type KeyedRuntimeContext,
	type OperatorRuntimeContext,
	type RichMapFunction,
	type TimestampAssigner,
	type ValueState,
} from "../src/index.js";

type Order = { readonly customerId: string; readonly amount: number };

const environment = new StreamExecutionEnvironment();
const orders = environment.fromElements<Order>({ customerId: "a", amount: 1 });
const total = new ValueStateDescriptor<number>("total", 0);
const audit = new ListStateDescriptor<string>("audit");

// Keyed rich functions receive keyed state scoped to the current key.
orders
	.keyBy((order) => order.customerId)
	.mapRich(() => {
		let sum: ValueState<number> | undefined;
		return {
			open(context) {
				const keyed: KeyedRuntimeContext<string> = context;
				sum = keyed.getState(total);
				keyed.getListState(audit).add(keyed.operatorName);
				// @ts-expect-error Union list state is operator state only.
				keyed.getUnionListState(audit);
			},
			map(order) {
				const next = (sum?.value() ?? 0) + order.amount;
				sum?.update(next);
				return next;
			},
		};
	});

const keyedMapper: () => KeyedRichMapFunction<string, Order, string> = () => ({
	map: (order) => order.customerId,
});
orders.keyBy((order) => order.customerId).mapRich(keyedMapper);

// An operator-state rich function stays usable on a keyed stream.
const operatorMapper: () => RichMapFunction<Order, number> = () => ({
	map: (order) => order.amount,
});
orders.keyBy((order) => order.customerId).mapRich(operatorMapper);

// Unkeyed rich functions keep operator state, including union list state.
orders.mapRich(() => ({
	open(context) {
		const operator: OperatorRuntimeContext = context;
		operator.getUnionListState(audit);
	},
	map: (order) => order.amount,
}));

orders
	.keyBy((order) => order.customerId)
	.filterRich(() => ({
		open(context) {
			context.getMapState(new MapStateDescriptor<string, number>("seen"));
		},
		filter: () => true,
	}));

// Timestamp assigners receive the timestamp the record already carries.
const assigner: TimestampAssigner<Order> = (order, previousTimestamp) =>
	previousTimestamp ?? order.amount;
orders.assignTimestamps(assigner);
environment.fromSource(
	() => [{ customerId: "b", amount: 2 }],
	WatermarkStrategy.forMonotonousTimestamps().withTimestampAssigner(
		(order: Order, previousTimestamp) => previousTimestamp ?? order.amount,
	),
);
