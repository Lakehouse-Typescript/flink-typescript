import { cloneCheckpointState } from "./checkpoint-values.js";
import type { DataStream } from "./data-stream.js";
import {
	ownedValueState,
	ValueStateDescriptor,
	type ValueState,
} from "./managed-state.js";
import {
	assertTableChange,
	normalizeNumeric,
	type TableChange,
} from "./table-aggregation.js";
import { eventOrderTime } from "./table-over.js";
import { compareRows } from "./table-rank.js";
import {
	readSqlColumn,
	TableQueryError,
	type SqlOverNavigation,
} from "./table-sql.js";

type Row = Record<string, unknown>;
type Mode = "event" | "processing" | "ordered" | "bounded";
interface Entry {
	readonly row: Row;
	readonly timestamp: number | undefined;
	readonly ordinal: number;
}
interface NavigationState {
	readonly definition: string;
	pending: Entry[];
	history: Row[];
	nextOrdinal: number;
	lastOrder?: Row;
	timeKind?: "number" | "date";
}

const endTimer = Number.MAX_SAFE_INTEGER;

/** Evaluates relative-row expressions within each ordered partition. */
export function navigationTable(
	input: DataStream<TableChange<Row>>,
	projections: readonly SqlOverNavigation[],
	mode: Mode,
	options: { readonly uid?: string; readonly parallelism?: number } = {},
): DataStream<TableChange<Row>> {
	const window = projections[0]!.window;
	if (!window.partitionBy.length && (options.parallelism ?? 1) !== 1)
		throw new RangeError("Global OVER requires parallelism 1");
	if (mode !== "bounded" && window.orderBy.descending)
		throw new TableQueryError("Time-attribute OVER requires ascending order");
	const orderBy = [window.orderBy, ...(window.thenBy ?? [])];
	const spec = { orderBy };
	const definition = JSON.stringify([
		window,
		projections.map(({ column, navigation }) => [
			column,
			navigation.distance,
			navigation.definition,
		]),
		mode,
	]);
	const maxLag = Math.max(
		0,
		...projections.map(({ navigation }) => -navigation.distance),
	);
	if (
		mode !== "bounded" &&
		projections.some(({ navigation }) => navigation.distance > 0)
	)
		throw new TableQueryError("Future navigation requires bounded input");
	const flush = createNavigationFlusher(projections, mode, maxLag);
	if (mode !== "event") input = navigationClockBoundary(input);
	const keyed = input
		.keyBySync((change) => {
			assertTableChange(change);
			return window.partitionBy.map((column) =>
				normalizeNumeric(readSqlColumn(change.row, column) ?? null),
			);
		})
		.setParallelism(options.parallelism ?? 1);
	const descriptor = new ValueStateDescriptor<NavigationState>(
		"sql-navigation",
	);
	const result = keyed.process<TableChange<Row>>(() => {
		let state: ValueState<NavigationState>;
		function restore(): NavigationState {
			const current = state.value() ?? {
				definition,
				pending: [],
				history: [],
				nextOrdinal: 0,
			};
			if (current.definition !== definition)
				throw new TableQueryError("Restored OVER has a different definition");
			return current;
		}

		return {
			open(context) {
				state = ownedValueState(context, descriptor);
			},
			processElement(change, context, output) {
				if (change.kind !== "insert")
					throw new TableQueryError("OVER requires append-only input");
				for (const { column } of projections)
					if (Object.hasOwn(change.row, column))
						throw new TableQueryError(
							"An OVER result column conflicts with an input column",
						);
				const current = restore();
				const timers = context.timerService();
				if (mode === "ordered") {
					compareRows(change.row, change.row, spec);
					if (
						current.lastOrder &&
						compareRows(current.lastOrder, change.row, spec) > 0
					)
						throw new TableQueryError("Declared OVER order decreased");
					current.lastOrder = Object.fromEntries(
						orderBy.map(({ column }) => [
							column,
							cloneCheckpointState(readSqlColumn(change.row, column)),
						]),
					);
					timers.registerEventTimeTimer(endTimer);
				} else if (mode === "bounded") {
					compareRows(change.row, change.row, spec);
					timers.registerEventTimeTimer(endTimer);
				} else {
					const { time, kind } = eventOrderTime(change.row, window);
					if (current.timeKind && current.timeKind !== kind)
						throw new TableQueryError(
							"OVER time values must have matching types",
						);
					current.timeKind = kind;
					if (mode === "event") {
						if (time <= context.currentWatermark) return;
						timers.registerEventTimeTimer(time);
					} else {
						if (!Number.isSafeInteger(time + 1))
							throw new TableQueryError("OVER time is out of range");
						timers.registerProcessingTimeTimer(time + 1);
						timers.registerEventTimeTimer(endTimer);
					}
				}
				if (!Number.isSafeInteger(current.nextOrdinal))
					throw new TableQueryError("OVER sequence exhausted");
				current.pending.push({
					row: cloneCheckpointState(change.row),
					timestamp: context.timestamp,
					ordinal: current.nextOrdinal++,
				});
				if (mode === "ordered")
					flush(current, Infinity, (row, ts) =>
						output.collect({ kind: "insert", row }, ts),
					);
				state.update(current);
			},
			onTimer(timestamp, context, output) {
				const current = state.value();
				if (!current) return;
				if (current.definition !== definition)
					throw new TableQueryError("Restored OVER has a different definition");
				const terminal =
					timestamp === endTimer && context.timeDomain === "event-time";
				const emit = (row: Row, ts: number | undefined) =>
					output.collect({ kind: "insert" as const, row }, ts);
				if (terminal) {
					flush(current, Infinity, emit);
					state.clear();
				} else if (
					(mode === "event") ===
					(context.timeDomain === "event-time")
				) {
					flush(
						current,
						mode === "processing" ? timestamp - 1 : timestamp,
						emit,
					);
					state.update(current);
				}
			},
		};
	}, "SQL Navigation");
	return options.uid === undefined ? result : result.uid(options.uid);
}

function navigationClockBoundary(
	input: DataStream<TableChange<Row>>,
): DataStream<TableChange<Row>> {
	const environment = input.environment;
	const boundary = environment.addTransform<TableChange<Row>, TableChange<Row>>(
		input.nodeId,
		"SQL Navigation Clock Boundary",
		async function* (source) {
			for await (const element of source) {
				if (
					"kind" in element &&
					(element.kind === "watermark" || element.kind === "watermark-status")
				)
					continue;
				yield element;
			}
		},
	);
	return environment.stream<TableChange<Row>>(boundary);
}

function createNavigationFlusher(
	projections: readonly SqlOverNavigation[],
	mode: Mode,
	maxLag: number,
) {
	const window = projections[0]!.window;
	const spec = { orderBy: [window.orderBy, ...(window.thenBy ?? [])] };
	return function flush(
		current: NavigationState,
		cutoff: number,
		emit: (row: Row, timestamp: number | undefined) => void,
	): void {
		const ready: Entry[] = [];
		const pending: Entry[] = [];
		for (const entry of current.pending) {
			if (
				mode === "bounded" ||
				mode === "ordered" ||
				eventOrderTime(entry.row, window).time <= cutoff
			)
				ready.push(entry);
			else pending.push(entry);
		}
		current.pending = pending;
		ready.sort(
			(a, b) => compareRows(a.row, b.row, spec) || a.ordinal - b.ordinal,
		);
		for (const [index, entry] of ready.entries()) {
			const values: Row = {};
			for (const { column, navigation } of projections) {
				const distance = navigation.distance;
				const target =
					mode === "bounded"
						? ready[index + distance]?.row
						: distance === 0
							? entry.row
							: current.history[current.history.length + distance];
				values[column] = target
					? navigation.value(target)
					: navigation.fallback(entry.row);
			}
			// Nested values may also belong to history or another result in this flush.
			emit(
				cloneCheckpointState({ ...entry.row, ...values }),
				mode === "event"
					? eventOrderTime(entry.row, window).time
					: entry.timestamp,
			);
			if (mode !== "bounded" && maxLag) {
				current.history.push(entry.row);
				if (current.history.length > maxLag) current.history.shift();
			}
		}
	};
}
