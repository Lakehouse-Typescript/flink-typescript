import {
	AfterMatchSkipStrategy,
	OutputTag,
	Pattern,
	StreamExecutionEnvironment,
	type PatternMatch,
	type AfterMatchSkipKind,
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
input
	.match(Pattern.begin<AccountEvent>("first").inEventTime())
	.select((match) => match.first?.[0]);
const skipKind: AfterMatchSkipKind = AfterMatchSkipStrategy.skipToNext().kind;
input.match(
	Pattern.begin<AccountEvent>(
		"first",
		AfterMatchSkipStrategy.skipToLast("last").throwExceptionOnMiss(),
	).followedBy("last"),
);
const late = new OutputTag<AccountEvent>("late");
input
	.match(pattern)
	.sideOutputLateData(late)
	.select((match) => match.first?.[0])
	.getSideOutput(late);
const timedOut = new OutputTag<PatternMatch<AccountEvent>>("timed-out");
input
	.match(pattern)
	.sideOutputTimedOut(timedOut)
	.select((match) => match.first?.[0])
	.getSideOutput(timedOut);
// @ts-expect-error The timeout output carries a partial match.
input.match(pattern).sideOutputTimedOut(late);
// @ts-expect-error The late output must carry the input event type.
input.match(pattern).sideOutputLateData(new OutputTag<string>("wrong"));
// @ts-expect-error A strategy is required as the second argument.
Pattern.begin<AccountEvent>("first", "skip-to-next");
input.match(
	Pattern.begin<AccountEvent>("first")
		.times(3)
		.consecutive()
		.followedByAny("last")
		.times(2)
		.allowCombinations(),
);
input.match(
	Pattern.begin<AccountEvent>("activity")
		.where((event) => event.kind === "purchase")
		.or((event) => event.kind === "view")
		.timesOrMore(2)
		.until((event, matched) => event.amount > (matched.activity?.length ?? 0))
		.greedy()
		.followedBy("end")
		.times(0, 3),
);
input.match(Pattern.begin<AccountEvent>("first").optional().followedBy("last"));
input.match(
	Pattern.begin<AccountEvent>("first")
		.notNext("immediate")
		.where((event, match) => event.amount < (match.first?.[0]?.amount ?? 0))
		.notFollowedBy("intervening")
		.where((event) => event.kind === "view")
		.followedBy("last")
		.within(5_000),
);
void skipKind;
void selected;
