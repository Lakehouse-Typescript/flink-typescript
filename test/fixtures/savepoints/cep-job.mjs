// The job behind cep-p1.savepoint, shared by its generator and by
// test/savepoint-compatibility.test.mjs.
//
// The committed savepoint guards compatibility of CEP state with savepoints
// written by earlier builds: it holds partial matches, and records that
// wait for the watermark, in the layout of builds up to c7c52b6, which kept
// both in one value state per key.
// Keep the job below as it is. A restore matches state to operators by uid,
// and the CEP operators have generated uids, so the operators must be
// created in the same order. The patterns' stage names also name their
// state.

import {
	collectSink,
	MemoryCheckpointStorage,
	Pattern,
	StreamExecutionEnvironment,
} from "../../../dist/index.js";

export const jobName = "cep-savepoint-compatibility";

function record(key, id, type, timestamp) {
	return { kind: "record", value: { key, id, type }, timestamp };
}

/**
 * What the source emitted before the savepoint. The watermark lets the
 * bounded pattern match the records at or before 101; the records after it
 * still wait for the watermark when the savepoint is taken.
 */
export const savedEvents = [
	record("x", "x-start-1", "start", 100),
	record("x", "x-middle-1", "middle", 101),
	record("y", "y-start-1", "start", 90),
	record("y", "y-middle-1", "middle", 95),
	{ kind: "watermark", timestamp: 101 },
	record("x", "x-start-2", "start", 110),
	record("y", "y-start-2", "start", 102),
	record("z", "z-start", "start", 104),
	record("z", "z-middle", "middle", 106),
	record("z", "z-end", "end", 108),
];

/** What the source emits after a restore, before its input ends. */
export const laterEvents = [
	// Matches after x-start-2, which has the same timestamp and was read
	// first.
	record("x", "x-middle-2", "middle", 110),
	record("y", "y-middle-2", "middle", 103),
	record("x", "x-end-1", "end", 130),
	// Too late for y-start-1, whose match expires at 140.
	record("y", "y-end-1", "end", 145),
	record("x", "x-end-2", "end", 170),
];

const isType = (type) => (event) => event.type === type;

/**
 * Emits `events`. With `holdOpen`, it then resolves `opened` and stays open
 * until the job is cancelled, so that a savepoint can be taken.
 */
function eventSource(events, holdOpen) {
	let resolveOpened;
	const opened = new Promise((resolve) => {
		resolveOpened = resolve;
	});
	const source = {
		checkpointMode: "request",
		restoreState() {},
		snapshotState() {
			return { emitted: true };
		},
		openWithCheckpoints(context) {
			return (async function* () {
				yield* events;
				if (!holdOpen) return;
				resolveOpened();
				await new Promise((resolve) => {
					context.signal.addEventListener("abort", resolve, { once: true });
				});
				context.signal.throwIfAborted();
			})();
		},
	};
	return { source, opened };
}

/**
 * Builds the job reading `events`: a bounded pattern, which matches in
 * event time, and an unbounded one, which matches in arrival order.
 */
export function buildJob(events, { holdOpen = false } = {}) {
	const environment = new StreamExecutionEnvironment();
	// A savepoint is written from the next checkpoint, so check often.
	environment.enableCheckpointing(20, {
		storage: new MemoryCheckpointStorage(),
	});
	const { source, opened } = eventSource(events, holdOpen);
	const input = environment
		.fromSource(source, "CEP Events")
		.uid("cep-events")
		.keyBy((event) => event.key);
	input
		.match(
			Pattern.begin("start")
				.where(isType("start"))
				.next("middle")
				.where(isType("middle"))
				.followedBy("end")
				.where(isType("end"))
				.within(50),
		)
		.select((match) =>
			[match.start, match.middle, match.end].map(([event]) => event.id),
		)
		.sinkTo(collectSink(), "bounded");
	input
		.match(
			Pattern.begin("start")
				.where(isType("start"))
				.followedBy("end")
				.where(isType("end")),
		)
		.select((match) => [match.start, match.end].map(([event]) => event.id))
		.sinkTo(collectSink(), "unbounded");
	return { environment, opened };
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
