import {
	StreamExecutionEnvironment,
	WatermarkStrategy,
	type StreamSource,
	type WatermarkGenerator,
} from "../src/index.js";

type Purchase = { readonly customerId: string; readonly occurredAt: number };
type Refund = { readonly refundId: string; readonly issuedAt: Date };
type GiftPurchase = Purchase & { readonly recipient: string };

const environment = new StreamExecutionEnvironment();
const purchases = environment.fromElements<Purchase>({
	customerId: "a",
	occurredAt: 1,
});
const refunds = environment.fromElements<Refund>({
	refundId: "r",
	issuedAt: new Date(1),
});
const gifts = environment.fromElements<GiftPurchase>({
	customerId: "b",
	occurredAt: 2,
	recipient: "c",
});

// A timestamp assigner gives the strategy its element type.
const purchaseWatermarks: WatermarkStrategy<Purchase> =
	WatermarkStrategy.forBoundedOutOfOrderness(1_000).withTimestampAssigner(
		(purchase: Purchase) => purchase.occurredAt,
	);
purchases.assignTimestampsAndWatermarks(
	(purchase) => purchase.occurredAt,
	purchaseWatermarks,
);
purchases.withWatermarks(purchaseWatermarks);
purchases
	.keyBy((purchase) => purchase.customerId)
	.assignTimestampsAndWatermarks(
		(purchase) => purchase.occurredAt,
		purchaseWatermarks,
	);
environment.fromSource(
	() => [{ customerId: "a", occurredAt: 1 }],
	purchaseWatermarks,
);

// A strategy for a type also fits a stream of a subtype.
gifts.assignTimestampsAndWatermarks(
	(gift) => gift.occurredAt,
	purchaseWatermarks,
);

// @ts-expect-error A purchase strategy does not fit a refund stream.
refunds.assignTimestampsAndWatermarks(() => 0, purchaseWatermarks);
// @ts-expect-error The watermark generator checks the strategy too.
refunds.withWatermarks(purchaseWatermarks);
refunds
	.keyBy((refund) => refund.refundId)
	// @ts-expect-error So does the keyed stream.
	.withWatermarks(purchaseWatermarks);
const refundSource: StreamSource<Refund> = () => [
	{ refundId: "r", issuedAt: new Date(1) },
];
environment.fromSource(refundSource, WatermarkStrategy.noWatermarks());
// @ts-expect-error A source checks the strategy against its records.
environment.fromSource(refundSource, purchaseWatermarks);
// @ts-expect-error An inline assigner for purchases does not fit refunds.
environment.fromSource(
	refundSource,
	WatermarkStrategy.forMonotonousTimestamps().withTimestampAssigner(
		(purchase: Purchase) => purchase.occurredAt,
	),
);

purchases.withWatermarks(
	// @ts-expect-error A gift strategy needs fields that purchases lack.
	WatermarkStrategy.forMonotonousTimestamps().withTimestampAssigner(
		(gift: GiftPurchase) => gift.occurredAt,
	),
);

// A strategy without an assigner or generator fits any stream.
const shared =
	WatermarkStrategy.forBoundedOutOfOrderness(500).withIdleness(1_000);
purchases.assignTimestampsAndWatermarks(
	(purchase) => purchase.occurredAt,
	shared,
);
refunds.assignTimestampsAndWatermarks((refund) => refund.issuedAt, shared);
const untyped: WatermarkStrategy = WatermarkStrategy.noWatermarks();
refunds.withWatermarks(untyped);

// An inline strategy takes the stream's type from context.
purchases.assignTimestampsAndWatermarks(
	(purchase) => purchase.occurredAt,
	WatermarkStrategy.forBoundedOutOfOrderness(100),
);

// A custom generator types its events, and later options keep the type.
const purchaseGenerator: WatermarkGenerator<Purchase> = {
	onEvent(purchase, _timestamp, output) {
		output.emitWatermark(purchase.occurredAt);
	},
	onPeriodicEmit() {},
};
const generated = WatermarkStrategy.forGenerator(() => purchaseGenerator)
	.withIdleness(1_000)
	.withWatermarkAlignment("purchases", 100);
purchases.withWatermarks(generated);
// @ts-expect-error The generator reads purchases.
refunds.withWatermarks(generated);
const generatorAssigned = generated.withTimestampAssigner(
	(purchase) => purchase.occurredAt,
);
purchases.withWatermarks(generatorAssigned);
const generatorStream: WatermarkGenerator<Purchase> | undefined =
	generatorAssigned.createWatermarkGenerator();
void generatorStream;

// A strategy typed for one stream does not widen to an untyped annotation.
// @ts-expect-error Annotate it as WatermarkStrategy<Purchase> instead.
const widened: WatermarkStrategy = purchaseWatermarks;
void widened;
