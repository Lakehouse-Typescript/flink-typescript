import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	type Table,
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
const table: Table<{ customerId: string; amount: number }> = columns;
const sqlResult: Table<Record<string, unknown>> = tableEnvironment.sqlQuery(
	"SELECT customerId, amount FROM purchases WHERE amount >= 10",
);

tableEnvironment.createTemporaryView("purchases", purchases, {
	columns: ["customerId", "amount", "active"],
});
tableEnvironment.createTemporaryView("rawPurchases", purchases.toDataStream());

selected.toDataStream().sinkTo(collectSink());
table.toDataStream().sinkTo(collectSink());
sqlResult.toDataStream().sinkTo(collectSink());

// @ts-expect-error unknown columns are rejected by the typed Table API.
purchases.selectColumns("missingColumn");
