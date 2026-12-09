import {
	type KeyedBroadcastProcessFunction,
	type ListState,
	ListStateDescriptor,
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
