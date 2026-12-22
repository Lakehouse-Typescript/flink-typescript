// Exact checks of the types the stream API infers. Assignments alone pass
// when a method returns `DataStream<any>`; `Equal` does not.
import {
	MapStateDescriptor,
	OutputTag,
	StreamExecutionEnvironment,
	TumblingEventTimeWindows,
	type AggregateFunction,
	type BroadcastConnectedStreams,
	type BroadcastProcessFunction,
	type BroadcastStream,
	type CoProcessFunction,
	type ConnectedStreams,
	type CountWindowedStream,
	type DataStream,
	type DataStreamSink,
	type KeyedBroadcastConnectedStreams,
	type KeyedBroadcastProcessFunction,
	type KeyedProcessFunction,
	type KeyedRuntimeContext,
	type KeyedStateContext,
	type KeyedStream,
	type ProcessJoinFunction,
	type ProcessWindowFunction,
	type SinkFactoryValue,
	type StreamExecutionResult,
	type TimeWindowedStream,
} from "../src/index.js";

type Equal<A, B> =
	(<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
		? true
		: false;
function expectType<T extends true>(_value?: T): void {}

type Click = { readonly kind: "click"; readonly user: string; x: number };
type View = { readonly kind: "view"; readonly user: string; page: string };
type Event = Click | View;
type Count = { readonly user: string; readonly count: number };
type Rule = { readonly name: string; readonly limit: number };

const environment = new StreamExecutionEnvironment();
const events = environment.fromElements<Event>({
	kind: "click",
	user: "a",
	x: 1,
});
expectType<Equal<typeof events, DataStream<Event>>>();

// map, mapSync, and flatMap infer the output type, also from promises.
const users = events.map((event) => event.user);
expectType<Equal<typeof users, DataStream<string>>>();
const lengths = events.map(async (event) => event.user.length);
expectType<Equal<typeof lengths, DataStream<number>>>();
const usersSync = events.mapSync((event) => event.user);
expectType<Equal<typeof usersSync, DataStream<string>>>();
const pages = events.flatMap((event) =>
	event.kind === "view" ? [event.page] : [],
);
expectType<Equal<typeof pages, DataStream<string>>>();
const asyncPages = events.flatMap(async function* (event) {
	if (event.kind === "view") yield event.page;
});
expectType<Equal<typeof asyncPages, DataStream<string>>>();

// filter keeps the type, unless the predicate is a type guard.
const named = events.filter((event) => event.user !== "");
expectType<Equal<typeof named, DataStream<Event>>>();
const namedAsync = events.filter(async (event) => event.user !== "");
expectType<Equal<typeof namedAsync, DataStream<Event>>>();
const clicks = events.filter((event): event is Click => event.kind === "click");
expectType<Equal<typeof clicks, DataStream<Click>>>();
const views = events.filter((event) => event.kind === "view");
expectType<Equal<typeof views, DataStream<View>>>();
const present = environment
	.fromElements<number | undefined>(1, undefined)
	.filter((value) => value !== undefined);
expectType<Equal<typeof present, DataStream<number>>>();
const richClicks = events.filterRich(() => ({
	filter: (event): event is Click => event.kind === "click",
}));
expectType<Equal<typeof richClicks, DataStream<Click>>>();
const richNamed = events.filterRich(() => ({
	open() {},
	filter: async (event) => event.user !== "",
}));
expectType<Equal<typeof richNamed, DataStream<Event>>>();

// keyBy infers the key type, also from promises.
const byUser = events.keyBy((event) => event.user);
expectType<Equal<typeof byUser, KeyedStream<string, Event>>>();
const byUserAsync = events.keyBy(async (event) => event.user.length);
expectType<Equal<typeof byUserAsync, KeyedStream<number, Event>>>();
const byUserSync = events.keyBySync((event) => event.user);
expectType<Equal<typeof byUserSync, KeyedStream<string, Event>>>();

// Keyed streams: setParallelism returns a new stream with the parallelism
// in its type; the stream it was called on keeps its own.
const parallelByUser = byUser.setParallelism(4);
expectType<Equal<typeof parallelByUser, KeyedStream<string, Event, 4>>>();
expectType<Equal<typeof byUser, KeyedStream<string, Event, 1>>>();
const rekeyed = parallelByUser.keyBy((event) => event.user.length);
expectType<Equal<typeof rekeyed, KeyedStream<number, Event, 4>>>();
const keyedClicks = byUser.filter(
	(event): event is Click => event.kind === "click",
);
expectType<Equal<typeof keyedClicks, DataStream<Click>>>();
const keyedNamed = byUser.filter((event) => event.user.length > 1);
expectType<Equal<typeof keyedNamed, DataStream<Event>>>();
const keyedRichClicks = byUser.filterRich(() => ({
	open(context) {
		expectType<Equal<typeof context, KeyedRuntimeContext<string>>>();
	},
	filter: (event): event is Click => event.kind === "click",
}));
expectType<Equal<typeof keyedRichClicks, DataStream<Click>>>();
const keyedUsers = byUser.map((event) => event.user);
expectType<Equal<typeof keyedUsers, DataStream<string>>>();
const keyedProcessor: KeyedProcessFunction<string, Event, Count> = {
	processElement(event, _context, output) {
		output.collect({ user: event.user, count: 1 });
	},
};
const keyedProcessed = byUser.process(keyedProcessor);
expectType<Equal<typeof keyedProcessed, DataStream<Count>>>();

// reduce keeps the record type.
const counts = events.mapSync(
	(event): Count => ({ user: event.user, count: 1 }),
);
const countsByUser = counts.keyBy((count) => count.user);
const totals = countsByUser.reduce((total, current) => ({
	user: total.user,
	count: total.count + current.count,
}));
expectType<Equal<typeof totals, DataStream<Count>>>();
const summed = countsByUser.sum(
	(count) => count.count,
	(count, total) => ({ ...count, count: total }),
);
expectType<Equal<typeof summed, DataStream<Count>>>();
const numbersByParity = environment
	.fromElements(1, 2, 3)
	.keyBy((value) => value % 2);
const numberTotals = numbersByParity.sum();
expectType<Equal<typeof numberTotals, DataStream<number>>>();
// The numeric aggregations accept a keyed stream at any parallelism.
const parallelNumbersByParity = numbersByParity.setParallelism(2);
const parallelNumberTotals = parallelNumbersByParity.sum();
expectType<Equal<typeof parallelNumberTotals, DataStream<number>>>();
const parallelMinimum = parallelNumbersByParity.min();
expectType<Equal<typeof parallelMinimum, DataStream<number>>>();
const parallelMaximum = parallelNumbersByParity.max();
expectType<Equal<typeof parallelMaximum, DataStream<number>>>();
// @ts-expect-error Records must be numbers to sum without a selector.
countsByUser.sum();
// @ts-expect-error Records must be comparable to take a minimum.
countsByUser.setParallelism(2).min();

// Time windows: reduce, aggregate, and process.
const addCounts = (left: Count, right: Count): Count => ({
	user: left.user,
	count: left.count + right.count,
});
const countTotal: AggregateFunction<Count, number, number> = {
	createAccumulator: () => 0,
	add: (count, total) => total + count.count,
	merge: (left, right) => left + right,
	getResult: (total) => total,
};
const describeCounts: ProcessWindowFunction<Count, string, string> = {
	process(user, _context, values, output) {
		output.collect(`${user}: ${[...values].length}`);
	},
};
const describeTotal: ProcessWindowFunction<number, string, string> = {
	process(user, _context, totals, output) {
		output.collect(`${user}: ${[...totals].join()}`);
	},
};
const window = countsByUser.windowTumbling(1_000);
expectType<Equal<typeof window, TimeWindowedStream<string, Count, 1>>>();
const windowReduced = window.reduce(addCounts);
expectType<Equal<typeof windowReduced, DataStream<Count>>>();
const windowReducedSync = window.reduceSync(addCounts);
expectType<Equal<typeof windowReducedSync, DataStream<Count>>>();
const windowReducedProcessed = window.reduce(addCounts, describeCounts);
expectType<Equal<typeof windowReducedProcessed, DataStream<string>>>();
const windowAggregated = window.aggregate(countTotal);
expectType<Equal<typeof windowAggregated, DataStream<number>>>();
const windowAggregatedProcessed = window.aggregate(countTotal, describeTotal);
expectType<Equal<typeof windowAggregatedProcessed, DataStream<string>>>();
const windowProcessed = window.process(describeCounts);
expectType<Equal<typeof windowProcessed, DataStream<string>>>();
const parallelWindow = window.setParallelism(2);
expectType<
	Equal<typeof parallelWindow, TimeWindowedStream<string, Count, 2>>
>();
const parallelWindowProcessed = parallelWindow.process(() => describeCounts);
expectType<Equal<typeof parallelWindowProcessed, DataStream<string>>>();
const parallelKeyedWindow = countsByUser.setParallelism(3).windowSliding(10, 5);
expectType<
	Equal<typeof parallelKeyedWindow, TimeWindowedStream<string, Count, 3>>
>();

// Count windows.
const countWindow = countsByUser.countWindow(10);
expectType<Equal<typeof countWindow, CountWindowedStream<string, Count>>>();
const parallelCountWindow = countWindow.setParallelism(2);
expectType<
	Equal<typeof parallelCountWindow, CountWindowedStream<string, Count>>
>();
const countWindowReduced = parallelCountWindow.reduce(addCounts);
expectType<Equal<typeof countWindowReduced, DataStream<Count>>>();
const countWindowAggregated = countWindow.aggregate(countTotal);
expectType<Equal<typeof countWindowAggregated, DataStream<number>>>();

// Window joins and interval joins.
const viewStream = events.filter(
	(event): event is View => event.kind === "view",
);
const joined = clicks
	.join(viewStream)
	.where((click) => click.user)
	.equalTo((view) => view.user)
	.window(TumblingEventTimeWindows.of(1_000))
	.apply({ join: (click, view) => ({ x: click.x, page: view.page }) });
expectType<Equal<typeof joined, DataStream<{ x: number; page: string }>>>();
const clickViews: ProcessJoinFunction<Click, View, string> = {
	processElement(click, view, _context, output) {
		output.collect(`${click.x}:${view.page}`);
	},
};
const lateClicks = new OutputTag<Click>("late-clicks");
const lateViews = new OutputTag<View>("late-views");
const intervalWindow = clicks
	.keyBy((click) => click.user)
	.intervalJoin(viewStream.keyBy((view) => view.user))
	.between(-1_000, 1_000)
	.sideOutputLeftLateData(lateClicks)
	.sideOutputRightLateData(lateViews);
// @ts-expect-error Left-side tags must carry the left input type.
intervalWindow.sideOutputLeftLateData(lateViews);
// @ts-expect-error Right-side tags must carry the right input type.
intervalWindow.sideOutputRightLateData(lateClicks);
const intervalJoined = intervalWindow.process(clickViews);
expectType<Equal<typeof intervalJoined, DataStream<string>>>();
const lateClickStream = intervalJoined.getSideOutput(lateClicks);
const lateViewStream = intervalJoined.getSideOutput(lateViews);
expectType<Equal<typeof lateClickStream, DataStream<Click>>>();
expectType<Equal<typeof lateViewStream, DataStream<View>>>();

// Connected streams.
const connected = clicks.connect(viewStream);
expectType<Equal<typeof connected, ConnectedStreams<Click, View>>>();
const coMapped = connected.map({
	map1: (click) => click.x,
	map2: (view) => view.page.length,
});
expectType<Equal<typeof coMapped, DataStream<number>>>();
const coProcessor: CoProcessFunction<Click, View, Count> = {
	processElement1(click, _context, output) {
		output.collect({ user: click.user, count: click.x });
	},
	processElement2(view, _context, output) {
		output.collect({ user: view.user, count: 0 });
	},
};
const coProcessed = connected.process(coProcessor);
expectType<Equal<typeof coProcessed, DataStream<Count>>>();

// Broadcast streams and broadcast state.
const limits = new MapStateDescriptor<string, number>("limits");
const rules = environment.fromElements<Rule>({ name: "a", limit: 1 });
const broadcastRules = rules.broadcast(limits);
expectType<Equal<typeof broadcastRules, BroadcastStream<Rule>>>();
const broadcastPartitioned = rules.broadcast();
expectType<Equal<typeof broadcastPartitioned, DataStream<Rule>>>();
const clicksWithRules = clicks.connect(broadcastRules);
expectType<
	Equal<typeof clicksWithRules, BroadcastConnectedStreams<Click, Rule>>
>();
const applyRules: BroadcastProcessFunction<Click, Rule, string> = {
	processElement(click, context, output) {
		const limit = context.getBroadcastState(limits).get(click.user);
		output.collect(`${click.user}:${limit ?? 0}`);
	},
	processBroadcastElement(rule, context) {
		context.getBroadcastState(limits).put(rule.name, rule.limit);
	},
};
const ruled = clicksWithRules.process(applyRules);
expectType<Equal<typeof ruled, DataStream<string>>>();
const keyedClicksWithRules = clicks
	.keyBy((click) => click.user)
	.connect(broadcastRules);
expectType<
	Equal<
		typeof keyedClicksWithRules,
		KeyedBroadcastConnectedStreams<string, Click, Rule>
	>
>();
const applyKeyedRules: KeyedBroadcastProcessFunction<
	string,
	Click,
	Rule,
	number
> = {
	processElement(click, _context, output) {
		output.collect(click.x);
	},
	processBroadcastElement(rule, context) {
		context.getBroadcastState(limits).put(rule.name, rule.limit);
	},
};
const keyedRuled = keyedClicksWithRules.process(applyKeyedRules);
expectType<Equal<typeof keyedRuled, DataStream<number>>>();

// forEach sinks are typed by the records they write and their value: a
// count, or one count per writer for a keyed sink.
const printed = events.forEach(() => {});
expectType<Equal<typeof printed, DataStreamSink<Event, number>>>();
const keyedPrinted = byUser.forEach(() => {});
expectType<
	Equal<typeof keyedPrinted, DataStreamSink<Event, SinkFactoryValue<number>>>
>();
declare const result: StreamExecutionResult;
const printedCount = printed.valueFrom(result);
expectType<Equal<typeof printedCount, number>>();
const keyedPrintedCounts = keyedPrinted.valueFrom(result);
expectType<Equal<typeof keyedPrintedCounts, number | readonly number[]>>();

// A sink handle is covariant in its record type, and a keyed state context
// in its key type; unrelated types do not mix.
declare const eventSink: DataStreamSink<Event>;
declare const clickSink: DataStreamSink<Click>;
const anySink: DataStreamSink = eventSink;
const widerSink: DataStreamSink<Event | string> = eventSink;
const clicksAsEvents: DataStreamSink<Event> = clickSink;
// @ts-expect-error A sink of events is not a sink of numbers.
const numberSink: DataStreamSink<number> = eventSink;
// @ts-expect-error A sink of events is not a sink of clicks only.
const narrowSink: DataStreamSink<Click> = eventSink;
void [anySink, widerSink, clicksAsEvents, numberSink, narrowSink];

declare const userContext: KeyedStateContext<string>;
const unknownKeyContext: KeyedStateContext<unknown> = userContext;
// @ts-expect-error A context for string keys is not one for number keys.
const numberKeyContext: KeyedStateContext<number> = userContext;
declare const userRuntimeContext: KeyedRuntimeContext<string>;
// @ts-expect-error A runtime context for string keys is not one for numbers.
const numberRuntimeContext: KeyedRuntimeContext<number> = userRuntimeContext;
void [unknownKeyContext, numberKeyContext, numberRuntimeContext];
