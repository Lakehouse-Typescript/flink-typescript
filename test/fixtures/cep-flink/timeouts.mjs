import { createHash } from "node:crypto";
import { Pattern, OutputTag } from "../../../dist/index.js";
import { createPatternProcessFunction } from "../../../dist/stream/cep.js";
import { KeyedStateBackend } from "../../../dist/stream/managed-state.js";
import { referenceCases } from "./cases.mjs";
import { namedMatch, strategyFor } from "./run.mjs";

export function timeoutPattern(shape, skip) {
	const kind = (expected) => (event) => event.kind === expected;
	const skipStage =
		shape === "nf-repeat" ? "middle" : shape.endsWith("tail") ? "start" : "end";
	const start = Pattern.begin("start", strategyFor(skip, skipStage)).where(
		kind("a"),
	);
	const b = kind("b");
	const n = kind("n");
	let pattern;
	switch (shape) {
		case "follow":
			pattern = start.followedBy("end").where(b);
			break;
		case "any":
			pattern = start.followedByAny("end").where(b);
			break;
		case "next":
			pattern = start.next("end").where(b);
			break;
		case "three":
			pattern = start.followedBy("middle").where(b).followedBy("end").where(n);
			break;
		case "three-any":
			pattern = start
				.followedByAny("middle")
				.where(b)
				.followedByAny("end")
				.where(n);
			break;
		case "optional":
			pattern = start
				.followedByAny("middle")
				.where(b)
				.optional()
				.followedByAny("end")
				.where(n);
			break;
		case "repeat":
			pattern = start
				.followedByAny("middle")
				.where(b)
				.times(2, 4)
				.followedByAny("end")
				.where(n);
			break;
		case "loop":
			pattern = start
				.followedByAny("middle")
				.where(b)
				.oneOrMore()
				.followedByAny("end")
				.where(n);
			break;
		case "greedy":
			pattern = start
				.followedByAny("middle")
				.where(b)
				.oneOrMore()
				.greedy()
				.followedByAny("end")
				.where(n);
			break;
		case "nf":
			pattern = start
				.notFollowedBy("no")
				.where(n)
				.followedByAny("end")
				.where(b);
			break;
		case "nx":
			pattern = start.notNext("no").where(n).followedByAny("end").where(b);
			break;
		case "nf-tail":
			pattern = start.notFollowedBy("no").where(n);
			break;
		case "nx-tail":
			pattern = start.notNext("no").where(n);
			break;
		case "nf-repeat":
			pattern = start
				.followedByAny("middle")
				.where(b)
				.times(2, 4)
				.notFollowedBy("no")
				.where(n);
			break;
		default:
			throw new Error(`Unknown timeout shape ${shape}`);
	}
	return pattern.within(20);
}

export async function timeoutHash(shape, skip, timeScale = 1) {
	const tag = new OutputTag("timeout");
	const definition = timeoutPattern(shape, skip).compile();
	const operator = createPatternProcessFunction(definition, undefined, tag);
	const backend = new KeyedStateBackend();
	operator.open(backend);
	const hash = createHash("sha256");
	const cases = referenceCases().toSorted((a, b) =>
		String(a[0].id) < String(b[0].id) ? -1 : 1,
	);
	for (const events of cases) {
		const id = events[0].id;
		backend.setCurrentKey(id);
		const timers = new Set();
		const matches = [];
		const context = (timestamp, currentWatermark) => ({
			key: id,
			timestamp,
			currentWatermark,
			timeDomain: "event-time",
			timerService: () => ({
				registerEventTimeTimer: (time) => timers.add(time),
				deleteEventTimeTimer: (time) => timers.delete(time),
			}),
			output: (outputTag, match, time) => {
				if (outputTag !== tag) throw new Error("Unexpected side output");
				matches.push(`${time - id * 100}:${namedMatch(match)}`);
			},
		});
		const output = { collect() {} };
		for (const event of events) {
			await operator.processElement(
				event,
				context(id * 100 + event.index * timeScale, -Infinity),
				output,
			);
		}
		while (timers.size > 0) {
			const time = Math.min(...timers);
			timers.delete(time);
			await operator.onTimer(time, context(time, Infinity), output);
		}
		if (matches.length > 0) hash.update(`${id}|${matches.sort().join(" ")}\n`);
	}
	return hash.digest("hex");
}
