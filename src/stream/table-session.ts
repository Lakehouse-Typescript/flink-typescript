import type { DataStream } from "./data-stream.js";
import type { StreamCollector } from "./keyed-process-function.js";
import type { KeyedStream } from "./keyed-stream.js";
import {
	keyedValueToken,
	MapStateDescriptor,
	ValueStateDescriptor,
	type MapState,
	type ValueState,
} from "./managed-state.js";
import type { TableChange } from "./table-aggregation.js";
import { TableQueryError } from "./table-sql.js";
import type { TimeWindow } from "./types.js";
import { checkedWindowEnd, sessionsConnect } from "./window-runtime.js";

export interface WindowEvent {
	readonly change: TableChange<Record<string, unknown>>;
	readonly timestamp: number;
	readonly bounds?: TimeWindow;
}

interface SessionRow {
	readonly event: WindowEvent;
	readonly count: number;
}

interface Sessions {
	readonly gap: number;
	readonly windows: readonly TimeWindow[];
}

/** Materializes updating sessions, including splits caused by retractions. */
export function updatingSessions(
	input: KeyedStream<unknown[], WindowEvent, number>,
	gap: number,
	processingTime = false,
): DataStream<WindowEvent> {
	const rowsDescriptor = new MapStateDescriptor<string, SessionRow>(
		"session-rows",
	);
	const sessionsDescriptor = new ValueStateDescriptor<Sessions>(
		"session-windows",
	);
	return input.process<WindowEvent>(() => {
		let rows: MapState<string, SessionRow>;
		let sessions: ValueState<Sessions>;
		return {
			open(context) {
				rows = context.getMapState(rowsDescriptor);
				sessions = context.getState(sessionsDescriptor);
			},
			processElement(event, context, output) {
				const saved = sessions.value();
				if (saved && saved.gap !== gap)
					throw new TableQueryError("Restored session has a different gap");
				const windows = saved?.windows ?? [];
				const positive =
					event.change.kind === "insert" ||
					event.change.kind === "update-after";
				let token = keyedValueToken(
					processingTime
						? [event.change.row, event.timestamp]
						: event.change.row,
				);
				let entry = rows.get(token);
				if (processingTime && !positive) {
					const row = keyedValueToken(event.change.row);
					for (const [candidate, saved] of rows.entries()) {
						if (
							keyedValueToken(saved.event.change.row) === row &&
							(!entry || saved.event.timestamp < entry.event.timestamp)
						) {
							token = candidate;
							entry = saved;
						}
					}
				}
				const end = checkedWindowEnd(event.timestamp, gap);
				if (!positive && !entry) {
					if (processingTime) return;
					if (end - 1 <= context.currentWatermark) return;
					throw new TableQueryError("Cannot retract a missing session row");
				}
				let next: readonly TimeWindow[];
				if (positive) {
					next = addSession(windows, { start: event.timestamp, end });
					const merged = next.find(
						(window) =>
							window.start <= event.timestamp && event.timestamp < window.end,
					)!;
					if (merged.end - 1 <= context.currentWatermark) return;
					rows.put(token, { event, count: (entry?.count ?? 0) + 1 });
				} else if (entry!.count > 1) {
					rows.put(token, { ...entry!, count: entry!.count - 1 });
					return;
				} else {
					rows.remove(token);
					next = rebuildSessions(rows, gap);
				}
				const open: TimeWindow[] = [];
				for (const window of next) {
					// A retraction can split a session into windows already due.
					if (window.end - 1 <= context.currentWatermark)
						emitSession(rows, window, output);
					else open.push(window);
				}
				updateTimers(windows, open, context.timerService());
				if (open.length) sessions.update({ gap, windows: open });
				else sessions.clear();
			},
			onTimer(timestamp, _context, output) {
				const saved = sessions.value();
				if (!saved) return;
				if (saved.gap !== gap)
					throw new TableQueryError("Restored session has a different gap");
				const window = saved.windows.find(({ end }) => end - 1 === timestamp);
				if (!window) return;
				emitSession(rows, window, output);
				const remaining = saved.windows.filter(
					(item) => item.end !== window.end,
				);
				if (remaining.length) sessions.update({ gap, windows: remaining });
				else sessions.clear();
			},
		};
	}, "Updating SQL Session Assignments");
}

function emitSession(
	rows: MapState<string, SessionRow>,
	window: TimeWindow,
	output: StreamCollector<WindowEvent>,
): void {
	for (const [token, entry] of rows.entries()) {
		if (
			entry.event.timestamp < window.start ||
			entry.event.timestamp >= window.end
		)
			continue;
		rows.remove(token);
		for (let index = 0; index < entry.count; index++)
			output.collect({
				...entry.event,
				change: { kind: "insert", row: entry.event.change.row },
				bounds: window,
			});
	}
}

function addSession(
	windows: readonly TimeWindow[],
	incoming: TimeWindow,
): TimeWindow[] {
	let merged = incoming;
	const remaining: TimeWindow[] = [];
	for (const window of windows) {
		if (sessionsConnect(merged.start, merged.end, window.start, window.end)) {
			merged = {
				start: Math.min(merged.start, window.start),
				end: Math.max(merged.end, window.end),
			};
		} else remaining.push(window);
	}
	return [...remaining, merged].sort((left, right) => left.start - right.start);
}

function rebuildSessions(
	rows: MapState<string, SessionRow>,
	gap: number,
): TimeWindow[] {
	const timestamps = [...rows.entries()]
		.map(([, entry]) => entry.event.timestamp)
		.sort((left, right) => left - right);
	const windows: TimeWindow[] = [];
	for (const start of timestamps) {
		const previous = windows.at(-1);
		const end = checkedWindowEnd(start, gap);
		if (previous && start <= previous.end)
			windows[windows.length - 1] = {
				start: previous.start,
				end: Math.max(previous.end, end),
			};
		else windows.push({ start, end });
	}
	return windows;
}

function updateTimers(
	previous: readonly TimeWindow[],
	next: readonly TimeWindow[],
	timers: {
		deleteEventTimeTimer(timestamp: number): void;
		registerEventTimeTimer(timestamp: number): void;
	},
): void {
	const oldEnds = new Set(previous.map(({ end }) => end));
	const newEnds = new Set(next.map(({ end }) => end));
	for (const end of oldEnds)
		if (!newEnds.has(end)) timers.deleteEventTimeTimer(end - 1);
	for (const end of newEnds)
		if (!oldEnds.has(end)) timers.registerEventTimeTimer(end - 1);
}
