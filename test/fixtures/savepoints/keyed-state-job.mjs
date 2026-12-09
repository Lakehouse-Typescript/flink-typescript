// The job behind keyed-state-p2.savepoint, shared by its generator and by
// test/savepoint-compatibility.test.mjs.
//
// The committed savepoint guards compatibility with savepoints written by
// earlier builds. Keep the uids, state names and state types below as they
// are: the fixture was written with them, and a restore matches its state to
// the graph by uid and to state handles by descriptor name.

import {
	collectSink,
	ListStateDescriptor,
	MapStateDescriptor,
	MemoryCheckpointStorage,
	StreamExecutionEnvironment,
	ValueStateDescriptor,
} from "../../../dist/index.js";

export const jobName = "savepoint-compatibility";

/** The parallelism the fixture was written at. */
export const fixtureParallelism = 2;

/** The records the job read before the savepoint was taken. */
export const savedEvents = [
	{ id: "e1", user: "alice", kind: "view", amount: 3 },
	{ id: "e2", user: "bob", kind: "buy", amount: 10 },
	{ id: "e3", user: "alice", kind: "buy", amount: 7 },
	{ id: "e4", user: "carol", kind: "view", amount: 1 },
	{ id: "e5", user: "bob", kind: "view", amount: 2 },
	{ id: "e6", user: "dave", kind: "buy", amount: 5 },
	{ id: "e7", user: "alice", kind: "view", amount: 4 },
	{ id: "e8", user: "erin", kind: "buy", amount: 8 },
];

const visits = new ValueStateDescriptor("visits", 0);
const amountByKind = new MapStateDescriptor("amount-by-kind");
const amounts = new ListStateDescriptor("amounts");
const seenIds = new ListStateDescriptor("seen-ids");

/**
 * Keyed ValueState, MapState and ListState in a keyed process function. Each
 * output shows the key's state after the record.
 */
function userProfile() {
	let visitCount;
	let byKind;
	let history;
	return {
		open(context) {
			visitCount = context.getState(visits);
			byKind = context.getMapState(amountByKind);
			history = context.getListState(amounts);
		},
		processElement(event, _context, output) {
			visitCount.update((visitCount.value() ?? 0) + 1);
			byKind.put(event.kind, (byKind.get(event.kind) ?? 0) + event.amount);
			history.add(event.amount);
			output.collect({
				user: event.user,
				visits: visitCount.value(),
				byKind: Object.fromEntries(
					[...byKind.entries()].sort(([a], [b]) => a.localeCompare(b)),
				),
				amounts: [...history.get()],
			});
		},
	};
}

/**
 * Operator list state in an unkeyed rich map. The first record each subtask
 * sees after it opens reports the IDs the subtask restored.
 */
function seenEvents() {
	let seen;
	let first = true;
	return {
		open(context) {
			seen = context.getListState(seenIds);
		},
		map(event) {
			const restored = first ? [...seen.get()] : undefined;
			first = false;
			seen.add(event.id);
			return { id: event.id, restored };
		},
	};
}

/**
 * Builds the job at `parallelism`, reading `savedEvents` followed by
 * `laterEvents`. A restored run skips the records the savepoint consumed.
 */
export function buildJob(parallelism, laterEvents = []) {
	const environment = new StreamExecutionEnvironment();
	environment.enableCheckpointing(60_000, {
		storage: new MemoryCheckpointStorage(),
	});
	const events = environment
		.fromCollection([...savedEvents, ...laterEvents])
		.uid("events");
	events
		.keyBy((event) => event.user)
		.setParallelism(parallelism)
		.process(userProfile, "User Profile")
		.uid("user-profile")
		.sinkTo(collectSink(), "profiles");
	events
		.keyBy((event) => event.user)
		.setParallelism(parallelism)
		.reduce(
			(total, event) => ({ ...event, amount: total.amount + event.amount }),
			"User Totals",
		)
		.uid("user-totals")
		.sinkTo(collectSink(), "totals");
	events
		.mapRich(seenEvents, "Seen Events")
		.setParallelism(parallelism)
		.uid("seen-events")
		.sinkTo(collectSink(), "seen");
	return environment;
}

/** Returns the values each sink collected, by sink name. */
export function sinkValues(result) {
	return Object.fromEntries(
		result.sinks.map((sink) => [
			sink.name,
			sink.value.map(({ value }) => value),
		]),
	);
}
