import {
	checkpointStateKey,
	withCheckpointState,
} from "./checkpoint-storage.js";
import type { DataStream } from "./data-stream.js";
import { ListStateDescriptor, type ListState } from "./managed-state.js";
import { parallelismStateRescaler } from "./state-rescaling.js";
import { ProcessingTimeTimerScheduler } from "./processing-time.js";
import { assertTableChange, type TableChange } from "./table-aggregation.js";
import { TableQueryError } from "./table-sql.js";
import type { WindowEvent } from "./table-session.js";
import type { ParsedSqlWindow } from "./table-sql.js";
import {
	isStreamCheckpointBarrier,
	isStreamWatermark,
	isStreamWatermarkStatus,
	type StreamElement,
} from "./types.js";
import {
	checkedWindowEnd,
	isProcessingTimeTick,
	processingTimeWindowInput,
	tumblingWindowStart,
} from "./window-runtime.js";

type Change = TableChange<Record<string, unknown>>;

interface ClockState {
	readonly deadlines: readonly number[];
	readonly watermark: number;
}

/** Supplies processing-time watermarks to the SQL window operators. */
export function processingTimeEvents(
	input: DataStream<Change>,
	spec: ParsedSqlWindow,
	parallelism = 1,
	drainOnEnd: boolean | (() => boolean) = true,
): DataStream<WindowEvent> {
	let nodeId = 0;
	nodeId = input.environment.addTransform<Change, WindowEvent>(
		input.nodeId,
		"SQL Processing Time",
		async function* (source, context) {
			const key = checkpointStateKey("operator", nodeId, context.subtaskIndex);
			const restored = context.restoredState.get(key) as ClockState | undefined;
			const deadlines = [...(restored?.deadlines ?? [])];
			let head = 0;
			let watermark = restored?.watermark ?? Number.NEGATIVE_INFINITY;
			const scheduler = new ProcessingTimeTimerScheduler(
				() => deadlines[head] ?? Number.POSITIVE_INFINITY,
			);
			let idle = deadlines.length === 0;
			if (idle) yield { kind: "watermark-status", status: "idle" };
			async function* clockInput(): AsyncGenerator<StreamElement<Change>> {
				for await (const element of source) {
					if (isStreamWatermark(element) || isStreamWatermarkStatus(element))
						continue;
					yield element;
				}
			}
			function advance(): number | undefined {
				const now = Date.now();
				while (head < deadlines.length && deadlines[head]! <= now) head++;
				if (head >= 1024 && head * 2 >= deadlines.length) {
					deadlines.splice(0, head);
					head = 0;
				}
				scheduler.update();
				const next = now - 1;
				if (next <= watermark) return undefined;
				watermark = next;
				return next;
			}
			for await (const element of processingTimeWindowInput(
				clockInput(),
				context.signal,
				scheduler,
				() =>
					(typeof drainOnEnd === "function" ? drainOnEnd() : drainOnEnd) &&
					head < deadlines.length,
			)) {
				if (isStreamWatermark(element) && isProcessingTimeTick(element)) {
					const timestamp = advance();
					if (timestamp !== undefined) yield { kind: "watermark", timestamp };
					if (head === deadlines.length && !idle) {
						idle = true;
						yield { kind: "watermark-status", status: "idle" };
					}
				} else if (isStreamCheckpointBarrier(element)) {
					yield withCheckpointState(element, key, {
						deadlines: deadlines.slice(head),
						watermark,
					} satisfies ClockState);
				} else if ("kind" in element) {
					yield element;
				} else {
					// A busy input can win the timer race repeatedly.
					if (deadlines[head] !== undefined && deadlines[head]! <= Date.now()) {
						const tick = advance();
						if (tick !== undefined)
							yield { kind: "watermark", timestamp: tick };
						if (head === deadlines.length && !idle) {
							idle = true;
							yield { kind: "watermark-status", status: "idle" };
						}
					}
					const change = element.value;
					assertTableChange(change);
					for (const column of ["window_start", "window_end", "window_time"])
						if (Object.hasOwn(change.row, column))
							throw new TableQueryError(`Duplicate window column ${column}`);
					const timestamp = Math.max(Date.now(), watermark + 1);
					if (change.kind === "insert" || change.kind === "update-after") {
						const ends = windowDeadlines(timestamp, spec);
						if (ends.length === 0) continue;
						if (idle) {
							idle = false;
							yield { kind: "watermark-status", status: "active" };
						}
						for (const deadline of ends)
							insertDeadline(deadlines, deadline, head);
						scheduler.update();
					}
					yield { value: { change, timestamp }, timestamp };
				}
			}
		},
		{
			parallelism,
			parallelizable: true,
			rescaleState: parallelismStateRescaler((states, _old, parallelism) => {
				const deadlines = new Set<number>();
				let watermark = Number.POSITIVE_INFINITY;
				for (const value of states.values()) {
					const state = value as ClockState;
					for (const deadline of state.deadlines) deadlines.add(deadline);
					watermark = Math.min(watermark, state.watermark);
				}
				const state: ClockState = {
					deadlines: [...deadlines].sort((a, b) => a - b),
					watermark,
				};
				return new Map(
					Array.from({ length: parallelism }, (_, index) => [
						parallelism === 1 ? undefined : index,
						state,
					]),
				);
			}),
		},
	);
	return input.environment.stream<WindowEvent>(nodeId);
}

/** The closing boundaries of the windows containing a timestamp. */
export function windowDeadlines(
	timestamp: number,
	spec: ParsedSqlWindow,
): number[] {
	if (spec.kind === "session")
		return [checkedWindowEnd(timestamp, spec.sizeMs)];
	if (spec.kind === "tumble" || spec.kind === "cumulate") {
		const start = tumblingWindowStart(timestamp, spec.sizeMs, spec.offsetMs);
		const limit = checkedWindowEnd(start, spec.sizeMs);
		if (spec.kind === "tumble") return [limit];
		let end = checkedWindowEnd(
			tumblingWindowStart(timestamp, spec.stepMs, start),
			spec.stepMs,
		);
		const ends: number[] = [];
		while (end <= limit) {
			ends.push(end);
			if (end === limit) break;
			end = checkedWindowEnd(end, spec.stepMs);
		}
		return ends;
	}
	let start = tumblingWindowStart(timestamp, spec.stepMs, spec.offsetMs);
	const ends: number[] = [];
	for (let index = 0; index < Math.ceil(spec.sizeMs / spec.stepMs); index++) {
		const end = checkedWindowEnd(start, spec.sizeMs);
		if (end <= timestamp) break;
		ends.push(end);
		start -= spec.stepMs;
		if (!Number.isSafeInteger(start)) break;
	}
	return ends;
}

/** Keeps the insertion time for each still-open row so retractions find it. */
export function normalizeProcessingChanges(
	input: DataStream<WindowEvent>,
	spec?: ParsedSqlWindow,
	parallelism = 1,
): DataStream<WindowEvent> {
	const descriptor = new ListStateDescriptor<WindowEvent>(
		"processing-time-rows",
	);
	return input
		.keyBySync((event) => event.change.row)
		.setParallelism(parallelism)
		.process<WindowEvent>(() => {
			let rows: ListState<WindowEvent>;
			return {
				open(context) {
					rows = context.getListState(descriptor);
				},
				processElement(event, context, output) {
					const positive =
						event.change.kind === "insert" ||
						event.change.kind === "update-after";
					if (positive) {
						const ends = spec
							? windowDeadlines(event.timestamp, spec)
							: undefined;
						if (ends?.length === 0) return;
						rows.add(event);
						if (ends)
							context
								.timerService()
								.registerEventTimeTimer(
									ends.reduce((latest, end) => Math.max(latest, end)) - 1,
								);
						output.collect(event);
					} else {
						const saved = [...rows.get()];
						const original = saved.shift();
						if (!original) return;
						rows.update(saved);
						output.collect({ ...event, timestamp: original.timestamp });
					}
				},
				onTimer(timestamp) {
					if (!spec) return;
					rows.update(
						rows.get().filter((event) => {
							const ends = windowDeadlines(event.timestamp, spec);
							return (
								ends.reduce((latest, end) => Math.max(latest, end), -Infinity) -
									1 !==
								timestamp
							);
						}),
					);
				},
			};
		}, "SQL Processing Time Changes");
}

/** Adds the virtual time column after a row's original time is known. */
export function materializeProcessingTime(
	input: DataStream<WindowEvent>,
	column: string,
): DataStream<WindowEvent> {
	return input.mapSync((event) => {
		return {
			...event,
			change: {
				...event.change,
				row: processingTimeRow(event.change.row, column, event.timestamp),
			},
		};
	}, "SQL Processing Time Column");
}

/** Adds a virtual processing-time column to a row. */
export function processingTimeRow(
	row: Record<string, unknown>,
	column: string,
	timestamp: number,
): Record<string, unknown> {
	if (Object.hasOwn(row, column))
		throw new Error(
			`Processing time column ${column} already exists in the row`,
		);
	return { ...row, [column]: timestamp };
}

function insertDeadline(
	deadlines: number[],
	deadline: number,
	head: number,
): void {
	let low = head;
	let high = deadlines.length;
	while (low < high) {
		const middle = Math.floor((low + high) / 2);
		if (deadlines[middle]! < deadline) low = middle + 1;
		else high = middle;
	}
	if (deadlines[low] !== deadline) deadlines.splice(low, 0, deadline);
}
