import {
	type AnyListStateDescriptor,
	type AnyMapStateDescriptor,
	type KeyedBroadcastProcessFunction,
	type ListState,
	ListStateDescriptor,
	type ManagedStateDescriptor,
	MapStateDescriptor,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
} from "../src/index.js";

type Event = { user: string; ruleId: string };
type Rule = { id: string; label: string };

const rules = new MapStateDescriptor<string, Rule>("rules");
const seen = new ListStateDescriptor<string>("seen");
const counts = new ValueStateDescriptor<number>("count", 0);
const labels = new MapStateDescriptor<string, number>("labels");

const environment = new StreamExecutionEnvironment();
const events = environment.fromElements<Event>({ user: "a", ruleId: "r" });
const ruleUpdates = environment.fromElements<Rule>({ id: "r", label: "x" });

// Typed map descriptors are accepted as broadcast state.
const broadcastRules = ruleUpdates.broadcast(rules, labels);

let seenRules: ListState<string> | undefined;
const labeler: KeyedBroadcastProcessFunction<string, Event, Rule, string> = {
	open(runtimeContext) {
		seenRules = runtimeContext.getListState(seen);
	},
	processElement(event, context, output) {
		seenRules?.add(event.ruleId);
		const rule = context.getBroadcastState(rules).get(event.ruleId);
		if (rule) output.collect(rule.label);
	},
	async processBroadcastElement(rule, context) {
		context.getBroadcastState(rules).put(rule.id, rule);
		// Typed list, value, and map descriptors can visit every key.
		await context.applyToKeyedState(seen, (_user, state) => {
			const values: Iterable<string> = state.get();
			void values;
		});
		await context.applyToKeyedState(counts, (_user, state) => {
			state.update((state.value() ?? 0) + 1);
		});
		await context.applyToKeyedState(labels, (_user, state) => {
			state.put(rule.label, 1);
		});
	},
};

events
	.keyBy((event) => event.user)
	.connect(broadcastRules)
	.process(() => labeler);

// @ts-expect-error broadcast state is map state only.
ruleUpdates.broadcast(seen);

// Value, list, and map descriptors are invariant in their state types, so a typed
// state handle can neither write values of another type nor read its values
// as a narrower type.
// @ts-expect-error a number value state does not hold strings.
const widenedCounts: ValueStateDescriptor<number | string> = counts;
// @ts-expect-error a number value state can hold numbers other than 0.
const narrowedCounts: ValueStateDescriptor<0> = counts;
// @ts-expect-error a string list state does not hold numbers.
const widenedSeen: ListStateDescriptor<string | number> = seen;
// @ts-expect-error a string list state can hold other strings.
const narrowedSeen: ListStateDescriptor<"r"> = seen;
// @ts-expect-error a number map state can hold numbers other than 0.
const narrowedLabels: MapStateDescriptor<string, 0> = labels;
// @ts-expect-error a number map state does not hold strings.
const widenedLabels: MapStateDescriptor<string, number | string> = labels;
// @ts-expect-error a string-keyed map state does not take number keys.
const widenedKeys: MapStateDescriptor<string | number, number> = labels;
// @ts-expect-error a string-keyed map state can hold other keys.
const narrowedKeys: MapStateDescriptor<"a", number> = labels;
void widenedLabels;
void widenedKeys;
void narrowedKeys;
void widenedCounts;
void narrowedCounts;
void widenedSeen;
void narrowedSeen;
void narrowedLabels;

// The descriptor unions still accept every typed descriptor.
const managed: ManagedStateDescriptor[] = [
	counts,
	new ValueStateDescriptor<Rule | undefined>("latest"),
	new ValueStateDescriptor<readonly string[]>("history", []),
	seen,
	rules,
	labels,
];
const lists: AnyListStateDescriptor[] = [
	seen,
	new ListStateDescriptor<Rule>("r"),
];
const maps: AnyMapStateDescriptor[] = [rules, labels];
void managed;
void lists;
void maps;
// @ts-expect-error a value descriptor is not a list descriptor.
const notList: AnyListStateDescriptor = counts;
void notList;
