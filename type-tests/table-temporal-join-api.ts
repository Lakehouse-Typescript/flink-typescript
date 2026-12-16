import {
	StreamExecutionEnvironment,
	TableEnvironment,
	type Table,
	type TableLeftTemporalJoinOptions,
	type TableTemporalJoinOptions,
} from "../src/index.js";

interface Order {
	readonly id: number;
	readonly currency: string;
	readonly time: Date;
}

interface Rate {
	readonly currency: string;
	readonly rate: number;
	readonly time: number;
}

const env = new StreamExecutionEnvironment();
const tables = TableEnvironment.create(env);
const orders = tables.fromDataStream(
	env.fromElements<Order>({ id: 1, currency: "EUR", time: new Date(1) }),
);
const rates = tables.fromDataStream(
	env.fromElements<Rate>({ currency: "EUR", rate: 2, time: 1 }),
);

const inner: TableTemporalJoinOptions<
	Order,
	Rate,
	{ id: number; rate: number }
> = {
	leftKey: (order) => order.currency,
	rightKey: (rate) => rate.currency,
	leftTime: (order) => order.time,
	rightTime: (rate) => rate.time,
	select: (order, rate) => ({ id: order.id, rate: rate.rate }),
	uid: "rates",
	parallelism: 2,
};
const _joined: Table<{ id: number; rate: number }> = orders.temporalJoin(
	rates,
	inner,
);

const outer: TableLeftTemporalJoinOptions<
	Order,
	Rate,
	{ id: number; rate: number | null }
> = {
	...inner,
	select: (order, rate) => {
		// @ts-expect-error The version can be absent in a left temporal join.
		const _required: number = rate.rate;
		return { id: order.id, rate: rate?.rate ?? null };
	},
};
const _leftJoined: Table<{ id: number; rate: number | null }> =
	orders.leftTemporalJoin(rates, outer);

orders.temporalJoin(rates, {
	...inner,
	// @ts-expect-error Event times must be numbers or dates.
	leftTime: (order) => order.currency,
});
