import { Pattern } from "../../../dist/index.js";
import { strategyFor } from "./run.mjs";
export { negativeShapes } from "./cases.mjs";

export function negativePattern(shape, skip) {
	const tail = shape.endsWith("tail");
	const start = Pattern.begin(
		"start",
		strategyFor(
			tail && skip === "last" ? "start" : skip,
			tail ? "start" : "end",
		),
	).where((event) => event.kind === "a");
	const n = (event) => event.kind === "n";
	const b = (event) => event.kind === "b";
	const a = (event) => event.kind === "a";
	const groupN = (event, match) =>
		n(event) && event.group === match.start[0].group;
	const nx = (p, condition = n) => p.notNext("no").where(condition);
	const nf = (p, condition = n) => p.notFollowedBy("no").where(condition);
	const end = (p, method = "followedByAny") => p[method]("end").where(b);
	let pattern;
	switch (shape) {
		case "nx-next":
			pattern = end(nx(start), "next");
			break;
		case "nx-follow":
			pattern = end(nx(start), "followedBy");
			break;
		case "nx-any":
			pattern = end(nx(start));
			break;
		case "nf-next":
			pattern = end(nf(start), "next");
			break;
		case "nf-follow":
			pattern = end(nf(start), "followedBy");
			break;
		case "nf-any":
			pattern = end(nf(start));
			break;
		case "nx-tail":
			pattern = nx(start);
			break;
		case "nf-tail":
			pattern = nf(start);
			break;
		case "nf-opt":
			pattern = end(nf(start).followedByAny("middle").where(b).optional());
			break;
		case "nf-opt-next":
			pattern = end(
				nf(start).followedByAny("middle").where(b).optional(),
				"next",
			);
			break;
		case "nf-opt-tail":
			pattern = nf(start).followedByAny("end").where(b).optional();
			break;
		case "nx-nf":
			pattern = end(nx(start).notFollowedBy("no2").where(n));
			break;
		case "nf-nx":
			pattern = end(nf(start).notNext("no2").where(n));
			break;
		case "nf-nf":
			pattern = end(nf(start).notFollowedBy("no2").where(a));
			break;
		case "nf-overlap":
			pattern = end(nf(start, b));
			break;
		case "nx-overlap":
			pattern = end(nx(start, b));
			break;
		case "nf-context":
			pattern = end(nf(start, groupN));
			break;
		case "nx-context":
			pattern = end(nx(start, groupN));
			break;
		case "mid-nf":
			pattern = end(
				start.followedByAny("middle").where(b).notFollowedBy("no").where(n),
			);
			break;
		case "mid-nx":
			pattern = end(
				start.followedByAny("middle").where(b).notNext("no").where(n),
			);
			break;
		case "loop-nf":
			pattern = end(
				start
					.followedByAny("middle")
					.where(b)
					.oneOrMore()
					.notFollowedBy("no")
					.where(n),
			);
			break;
		case "loop-nx":
			pattern = end(
				start
					.followedByAny("middle")
					.where(b)
					.oneOrMore()
					.notNext("no")
					.where(n),
			);
			break;
		case "loop-nf-tail":
			pattern = start
				.followedByAny("middle")
				.where(b)
				.oneOrMore()
				.notFollowedBy("no")
				.where(n);
			break;
		case "loop-nx-tail":
			pattern = start
				.followedByAny("middle")
				.where(b)
				.oneOrMore()
				.notNext("no")
				.where(n);
			break;
		case "loop-nf-overlap":
			pattern = end(nf(start.followedByAny("middle").where(b).oneOrMore(), b));
			break;
		case "loop-nx-overlap":
			pattern = end(nx(start.followedByAny("middle").where(b).oneOrMore(), b));
			break;
		case "loop-nf-greedy":
			pattern = end(
				nf(start.followedByAny("middle").where(b).oneOrMore().greedy()),
			);
			break;
		case "loop-nx-greedy":
			pattern = end(
				nx(start.followedByAny("middle").where(b).oneOrMore().greedy()),
			);
			break;
		case "nx-opt-tail":
			pattern = nx(start).followedByAny("end").where(b).optional();
			break;
		case "nx-opt":
			pattern = end(nx(start).followedByAny("middle").where(b).optional());
			break;
		case "nx-opt-next":
			pattern = end(
				nx(start).followedByAny("middle").where(b).optional(),
				"next",
			);
			break;
		case "nf-opt-loop":
			pattern = end(
				nf(start).followedByAny("middle").where(b).oneOrMore().optional(),
			);
			break;
		case "nf-loop":
			pattern = end(nf(start).followedByAny("middle").where(b).oneOrMore());
			break;
		case "nf-overlap-mid":
			pattern = end(nf(start, b).followedByAny("middle").where(b));
			break;
		case "nf-overlap-opt":
			pattern = end(nf(start, b).followedByAny("middle").where(b).optional());
			break;
		case "nf-repeat-tail":
			pattern = start
				.followedByAny("middle")
				.where(b)
				.times(1, 3)
				.notFollowedBy("no")
				.where(n);
			break;
		case "nf-repeat-min-tail":
			pattern = nf(start.followedByAny("middle").where(b).times(2, 4));
			break;
		case "nf-repeat-exact-tail":
			pattern = nf(start.followedByAny("middle").where(b).times(3));
			break;
		case "nf-repeat-any-tail":
			pattern = nf(
				start.followedByAny("middle").where(b).times(2, 4).allowCombinations(),
			);
			break;
		case "nf-repeat-strict-tail":
			pattern = nf(
				start.followedByAny("middle").where(b).times(2, 4).consecutive(),
			);
			break;
		case "nf-repeat-loop-tail":
			pattern = nf(start.followedByAny("middle").where(b).timesOrMore(2));
			break;
		case "nx-repeat-tail":
			pattern = nx(start.followedByAny("middle").where(b).times(1, 3));
			break;
		case "nf-repeat-mid":
			pattern = end(nf(start.followedByAny("middle").where(b).times(2, 4)));
			break;
		case "nx-repeat-mid":
			pattern = end(nx(start.followedByAny("middle").where(b).times(2, 4)));
			break;
		case "nf-repeat-greedy-tail":
			pattern = nf(start.followedByAny("middle").where(b).times(2, 4).greedy());
			break;
		case "nf-nf-tail":
			pattern = nf(start).notFollowedBy("no2").where(a);
			break;
		case "nx-nx-tail":
			pattern = nx(start).notNext("no2").where(a);
			break;
		case "nf-nx-tail":
			pattern = nf(start).notNext("no2").where(a);
			break;
		case "nx-nf-tail":
			pattern = nx(start).notFollowedBy("no2").where(a);
			break;
		case "start-nf-tail":
			pattern = nf(start.oneOrMore());
			break;
		case "start-nx-tail":
			pattern = nx(start.oneOrMore());
			break;
		default:
			throw new Error(`Unknown negative shape ${shape}`);
	}
	return pattern.within(20);
}
