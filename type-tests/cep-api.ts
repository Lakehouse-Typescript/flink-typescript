import {
	Pattern,
	StreamExecutionEnvironment,
	type PatternMatch,
} from "../src/index.js";

interface AccountEvent {
	readonly accountId: string;
	readonly kind: "purchase" | "view";
	readonly amount: number;
	readonly timestamp: number;
}

const input = new StreamExecutionEnvironment().fromElements<AccountEvent>({
	accountId: "a",
	kind: "purchase",
	amount: 10,
	timestamp: 1,
});
const pattern = Pattern.begin<AccountEvent>("first")
	.where((event) => event.kind === "purchase")
	.followedBy("larger")
	.where(
		(event, match) =>
			event.amount > (match.first?.[0]?.amount ?? Number.POSITIVE_INFINITY),
	)
	.within(5_000);

const selected: PatternMatch<AccountEvent> = {};
input
	.keyBy((event) => event.accountId)
	.match(pattern)
	.select((match) => ({
		accountId: match.first?.[0]?.accountId,
		amount: match.larger?.[0]?.amount,
	}));
input.match(pattern).select((match) => match.first?.[0]);
void selected;
