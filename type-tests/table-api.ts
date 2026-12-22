import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	type Table,
	type TableSetOptions,
} from "../src/index.js";

interface Purchase {
	readonly customerId: string;
	readonly amount: number;
	readonly active: boolean;
}

const environment = new StreamExecutionEnvironment();
const tableEnvironment = TableEnvironment.create(environment);
const purchases = tableEnvironment.fromDataStream(
	environment.fromElements<Purchase>({
		customerId: "a",
		amount: 12,
		active: true,
	}),
);

const selected = purchases
	.where((purchase) => purchase.active && purchase.amount > 0)
	.select((purchase) => ({ customer: purchase.customerId }));
const columns = purchases.selectColumns("customerId", "amount");
const _ordered: Table<Purchase> = purchases.orderBy({
	by: [{ column: "amount", direction: "desc" }, { column: "customerId" }],
	offset: 1,
	fetch: 3,
	uid: "purchase-order",
});
// @ts-expect-error Ordering keys must be columns of the table.
purchases.orderBy({ by: [{ column: "missing" }] });
const nested = tableEnvironment.fromDataStream(
	environment.fromElements({ id: 1, detail: { name: "a" } }),
);
// @ts-expect-error Objects are not scalar ordering keys.
nested.orderBy({ by: [{ column: "detail" }] });
// @ts-expect-error Direction must be asc or desc.
purchases.orderBy({ by: [{ column: "amount", direction: "up" }] });
const table: Table<{ customerId: string; amount: number }> = columns;
const setOptions: TableSetOptions = { uid: "purchase-set", parallelism: 2 };
const _combined: Table<Purchase> = purchases
	.union(purchases, setOptions)
	.unionAll(purchases)
	.intersect(purchases)
	.intersectAll(purchases)
	.minus(purchases)
	.minusAll(purchases);
const incompatible = tableEnvironment.fromDataStream(
	environment.fromElements({ id: 1 }),
);
// @ts-expect-error Set operands must have compatible row types.
purchases.union(incompatible);
tableEnvironment.sqlQuery(
	"SELECT DISTINCT amount FROM purchases UNION ALL SELECT amount FROM purchases",
	{
		set: { parallelism: 2, left: { distinct: { uid: "left" } } },
	},
);
const sqlResult: Table<Record<string, unknown>> = tableEnvironment.sqlQuery(
	"SELECT customerId, amount FROM purchases WHERE amount >= 10",
);

tableEnvironment.createTemporaryView("purchases", purchases, {
	columns: ["customerId", "amount", "active"],
});
tableEnvironment.createTemporaryView("rawPurchases", purchases.toDataStream());
tableEnvironment.createTemporaryView("livePurchases", purchases, {
	columns: ["customerId", "amount", "active"],
	processingTimeColumn: "procTime",
});
tableEnvironment.createTemporaryView("eventPurchases", purchases, {
	columns: ["customerId", "amount", "active"],
	eventTimeColumn: "amount",
});
tableEnvironment.createTemporaryView("orderedPurchases", purchases, {
	columns: ["customerId", "amount", "active"],
	orderedColumn: "amount",
});
tableEnvironment.sqlQuery(
	"SELECT SUM(amount) OVER (PARTITION BY customerId ORDER BY amount ROWS 1 PRECEDING) AS total FROM orderedPurchases",
	{ over: { uid: "purchase-over", parallelism: 2 } },
);
tableEnvironment.createTemporaryView("invalidOrder", purchases, {
	// @ts-expect-error Ordered columns are named with strings.
	orderedColumn: 42,
});
tableEnvironment.sqlQuery("SELECT amount FROM eventPurchases ORDER BY amount", {
	order: { uid: "purchase-order", parallelism: 1 },
});
tableEnvironment.createTemporaryView("invalidTime", purchases, {
	// @ts-expect-error Event time columns are named with strings.
	eventTimeColumn: 42,
});
tableEnvironment.sqlQuery(
	"SELECT customerId, window_start FROM TUMBLE(TABLE livePurchases, DESCRIPTOR(procTime), INTERVAL '1' MINUTE)",
	{ window: { uid: "purchase-windows", parallelism: 2 } },
);
tableEnvironment
	.sqlQuery(
		"SELECT customerId, ROW_NUMBER() OVER (PARTITION BY active ORDER BY amount DESC) AS rn FROM purchases QUALIFY rn <= 3",
		{ rank: { uid: "purchase-ranking", parallelism: 2 } },
	)
	.toChangelogStream()
	.sinkTo(collectSink());

selected.toDataStream().sinkTo(collectSink());
table.toDataStream().sinkTo(collectSink());
sqlResult.toDataStream().sinkTo(collectSink());

const totals = purchases.aggregate({
	groupBy: ["customerId"],
	aggregates: [
		{ function: "count", as: "orders" },
		{ function: "sum", column: "amount", as: "total" },
		{ function: "avg", column: "amount", as: "average" },
		{ function: "min", column: "amount", as: "minimum" },
	],
});
totals.select((row) => {
	const customer: string = row.customerId;
	const orders: number = row.orders;
	const total: number | null = row.total;
	const average: number | null = row.average;
	const minimum: number | null = row.minimum;
	// @ts-expect-error aggregate results do not include ungrouped columns.
	row.active;
	// @ts-expect-error nullable sums require a null check.
	const required: number = row.total;
	return { customer, orders, total, average, minimum, required };
});
totals.toChangelogStream().sinkTo(collectSink());

// @ts-expect-error grouping columns must belong to the input row.
purchases.aggregate({ groupBy: ["missing"], aggregates: [] });

const literals = tableEnvironment.fromDataStream(
	environment.fromElements({ amount: 12 as const, units: 2n as const }),
);
literals
	.aggregate({
		groupBy: [],
		aggregates: [
			{ function: "sum", column: "amount", as: "amount" },
			{ function: "sum", column: "units", as: "units" },
		],
	})
	.select((row) => {
		const amount: number | null = row.amount;
		const units: bigint | null = row.units;
		// @ts-expect-error sums can exceed the input literal value.
		const literal: 12 | null = row.amount;
		return { amount, units, literal };
	});

const customers = tableEnvironment.fromDataStream(
	environment.fromElements({ id: "a", name: "User01" }),
);
purchases
	.join(customers, {
		leftKey: (purchase) => purchase.customerId,
		rightKey: (customer) => customer.id,
		matches: (purchase, customer) =>
			purchase.amount > 0 && customer.name.length > 0,
		select: (purchase, customer) => ({
			amount: purchase.amount,
			name: customer.name,
		}),
	})
	.toChangelogStream()
	.sinkTo(collectSink());
purchases.leftJoin(customers, {
	leftKey: (purchase) => purchase.customerId,
	rightKey: (customer) => customer.id,
	select: (purchase, customer) => {
		// @ts-expect-error the right row can be null in a left join.
		const name: string = customer.name;
		return {
			amount: purchase.amount,
			name: customer?.name ?? null,
			checked: name,
		};
	},
});
purchases.rightJoin(customers, {
	leftKey: (purchase) => purchase.customerId,
	rightKey: (customer) => customer.id,
	select: (purchase, customer) => {
		// @ts-expect-error the left row can be null in a right join.
		const amount: number = purchase.amount;
		return { amount, name: customer.name };
	},
});
purchases.fullJoin(customers, {
	leftKey: (purchase) => purchase.customerId,
	rightKey: (customer) => customer.id,
	select: (purchase, customer) => ({
		amount: purchase?.amount ?? null,
		name: customer?.name ?? null,
	}),
});

// @ts-expect-error unknown columns are rejected by the typed Table API.
purchases.selectColumns("missingColumn");
