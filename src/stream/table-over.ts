import type {
	KeyedProcessFunction,
	KeyedTimerService,
} from "./keyed-process-function.js";
import {
	ownedValueState,
	ValueStateDescriptor,
	type ValueState,
} from "./managed-state.js";
import { cloneCheckpointState } from "./checkpoint-values.js";
import type { DataStream } from "./data-stream.js";
import {
	compareDecimalDifference,
	isSqlDecimal,
	type SqlDecimal,
} from "./sql-decimal.js";
import {
	createOverAccumulator,
	assertTableChange,
	normalizeNumeric,
	overAccumulatorResult,
	percentileFrequencySignature,
	tableAggregateProjections,
	updateOverAccumulator,
	type OverAccumulator,
	type TableAggregate,
	type TableChange,
} from "./table-aggregation.js";
import { compareRows } from "./table-rank.js";
import type { SqlColumnTypes } from "./table-sql-number.js";
import {
	readSqlColumn,
	TableQueryError,
	type SqlOverAggregate,
	type SqlOverWindow,
} from "./table-sql.js";

type Row = Record<string, unknown>;
type TimeMode = "event" | "processing" | "ordered" | "bounded";

interface Entry {
	readonly row: Row;
	readonly timestamp: number | undefined;
	readonly ordinal: number;
}

interface OverState {
	readonly definition: string;
	readonly accumulator: OverAccumulator;
	pending: Entry[];
	history: Entry[];
	nextOrdinal: number;
	timeKind?: "number" | "date";
	lastOrderRow?: Row;
}

const endTimer = Number.MAX_SAFE_INTEGER;

/** Evaluates ordered aggregate frames on append-only input. */
export function overTable(
	input: DataStream<TableChange<Row>>,
	projections: readonly SqlOverAggregate[],
	mode: TimeMode,
	options: { readonly uid?: string; readonly parallelism?: number } = {},
	types?: SqlColumnTypes,
): DataStream<TableChange<Row>> {
	const window = projections[0]!.window;
	if (
		!window.partitionBy.length &&
		options.parallelism !== undefined &&
		options.parallelism !== 1
	)
		throw new RangeError("Global OVER requires parallelism 1");
	if (mode !== "bounded" && window.orderBy.descending)
		throw new TableQueryError("Time-attribute OVER requires ascending order");
	const aggregates = tableAggregateProjections(
		projections.map(({ aggregate, column }) => ({
			...aggregate,
			alias: column,
		})),
		types,
	);
	const definition = JSON.stringify([
		window,
		aggregates.map((a) => [
			a.function,
			a.column,
			a.separator,
			a.separatorColumn,
			a.columns,
			a.distinct,
			a.ignoreNulls,
			a.expression?.definition,
			a.separatorExpression?.definition,
			...(a.filter ? [{ filter: a.filter.definition }] : []),
			a.as,
			...(a.function === "percentile"
				? [
						{
							percentage: a.percentage ?? null,
							percentageColumn: a.percentageColumn ?? null,
							frequency: percentileFrequencySignature(a.frequency),
							frequencyColumn: a.frequencyColumn ?? null,
							percentageExpression: a.percentageExpression?.definition ?? null,
							frequencyExpression: a.frequencyExpression?.definition ?? null,
						},
					]
				: []),
		]),
		mode,
	]);
	const environment = input.environment;
	// A bounded sort can emit records only when its input ends. Processing-time
	// frames use the local clock, so input watermarks do not describe their progress.
	if (mode !== "event") {
		const node = environment.addTransform<TableChange<Row>, TableChange<Row>>(
			input.nodeId,
			"SQL OVER Clock Boundary",
			async function* (source) {
				for await (const element of source) {
					if (
						"kind" in element &&
						(element.kind === "watermark" ||
							element.kind === "watermark-status")
					)
						continue;
					yield element;
				}
			},
		);
		input = environment.stream<TableChange<Row>>(node);
	}
	const keyed = input
		.keyBySync((change) => {
			assertTableChange(change);
			return window.partitionBy.map((column) =>
				normalizeNumeric(readSqlColumn(change.row, column) ?? null),
			);
		})
		.setParallelism(options.parallelism ?? 1);
	const result = keyed.process<TableChange<Row>>(
		() =>
			createOverProcessor(window, mode, aggregates, definition, projections),
		"SQL OVER",
	);
	return options.uid === undefined ? result : result.uid(options.uid);
}

function createOverProcessor(
	window: SqlOverWindow,
	mode: TimeMode,
	aggregates: readonly TableAggregate[],
	definition: string,
	projections: readonly SqlOverAggregate[],
): KeyedProcessFunction<unknown[], TableChange<Row>, TableChange<Row>> {
	const descriptor = new ValueStateDescriptor<OverState>("sql-over");
	let state: ValueState<OverState>;
	const spec = {
		partitionBy: [],
		orderBy: [window.orderBy, ...(window.thenBy ?? [])],
		limit: endTimer,
	};
	function restore(): OverState {
		const current = state.value() ?? {
			definition,
			accumulator: createOverAccumulator(aggregates),
			pending: [],
			history: [],
			nextOrdinal: 0,
		};
		if (current.definition !== definition)
			throw new TableQueryError("Restored OVER has a different definition");
		return current;
	}
	const flush = createOverFlusher(window, mode, aggregates, spec);
	function expire(current: OverState, cutoff: number): void {
		const frame = window.frame;
		if (
			frame.kind !== "range" ||
			frame.preceding === undefined ||
			mode === "bounded"
		)
			return;
		while (
			current.history.length &&
			orderTime(current.history[0]!.row, window) < cutoff - frame.preceding
		) {
			const entry = current.history.shift()!;
			updateOverAccumulator(
				current.accumulator,
				aggregates,
				entry.row,
				false,
				true,
			);
		}
	}
	return {
		open(context) {
			state = ownedValueState(context, descriptor);
		},
		processElement(change, context, output) {
			validateOverInput(change, projections);
			const current = restore();
			const timers = context.timerService();
			if (mode === "ordered") {
				compareRows(change.row, change.row, spec);
				if (current.lastOrderRow) {
					const comparison = compareRows(
						current.lastOrderRow,
						change.row,
						spec,
					);
					if (comparison > 0)
						throw new TableQueryError("Declared OVER order decreased");
					if (comparison < 0 && window.frame.kind === "range")
						flush(current, Infinity, timers, (row, ts) =>
							output.collect({ kind: "insert", row }, ts),
						);
				}
				current.lastOrderRow = {
					[window.orderBy.column]: cloneCheckpointState(
						readSqlColumn(change.row, window.orderBy.column),
					),
				};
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
			if (mode === "ordered" && window.frame.kind === "rows")
				flush(current, Infinity, timers, (row, ts) =>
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
			if (
				mode === "bounded" ||
				mode === "ordered" ||
				(mode === "processing" && terminal)
			) {
				if (!terminal) return;
				flush(current, Infinity, context.timerService(), (row, ts) =>
					output.collect({ kind: "insert", row }, ts),
				);
				state.clear();
				return;
			}
			if ((mode === "event") !== (context.timeDomain === "event-time")) return;
			const cutoff = mode === "processing" ? timestamp - 1 : timestamp;
			flush(current, cutoff, context.timerService(), (row, ts) =>
				output.collect({ kind: "insert", row }, ts),
			);
			expire(current, cutoff);
			if (
				!current.pending.length &&
				!current.history.length &&
				window.frame.preceding !== undefined
			)
				state.clear();
			else state.update(current);
		},
	};
}

function validateOverInput(
	change: TableChange<Row>,
	projections: readonly SqlOverAggregate[],
): void {
	if (change.kind !== "insert")
		throw new TableQueryError("OVER requires append-only input");
	for (const projection of projections)
		if (Object.hasOwn(change.row, projection.column))
			throw new TableQueryError(
				"An OVER result column conflicts with an input column",
			);
}

function createOverFlusher(
	window: SqlOverWindow,
	mode: TimeMode,
	aggregates: readonly TableAggregate[],
	spec: Parameters<typeof compareRows>[2],
) {
	return function flush(
		current: OverState,
		cutoff: number,
		timers: KeyedTimerService,
		emit: (row: Row, timestamp: number | undefined) => void,
	): void {
		const ready = current.pending.filter(
			(entry) =>
				mode === "bounded" ||
				mode === "ordered" ||
				orderTime(entry.row, window) <= cutoff,
		);
		current.pending = current.pending.filter(
			(entry) =>
				mode !== "bounded" &&
				mode !== "ordered" &&
				orderTime(entry.row, window) > cutoff,
		);
		ready.sort(
			(a, b) => compareRows(a.row, b.row, spec) || a.ordinal - b.ordinal,
		);
		const frame = window.frame;
		function add(entry: Entry): void {
			updateOverAccumulator(
				current.accumulator,
				aggregates,
				entry.row,
				true,
				frame.preceding !== undefined,
			);
			if (frame.preceding !== undefined) current.history.push(entry);
		}
		function remove(): void {
			const entry = current.history.shift()!;
			updateOverAccumulator(
				current.accumulator,
				aggregates,
				entry.row,
				false,
				true,
			);
		}
		function emitEntry(entry: Entry): void {
			const values = overAccumulatorResult(current.accumulator, aggregates);
			const row = { ...cloneCheckpointState(entry.row), ...values };
			const timestamp =
				mode === "event" ? orderTime(entry.row, window) : entry.timestamp;
			emit(row, timestamp);
		}
		for (let index = 0; index < ready.length; ) {
			const first = ready[index]!;
			if (frame.kind === "rows") {
				add(first);
				if (
					frame.preceding !== undefined &&
					current.history.length > frame.preceding + 1
				)
					remove();
				emitEntry(first);
				index++;
				continue;
			}
			let end = index + 1;
			while (
				end < ready.length &&
				compareRows(first.row, ready[end]!.row, spec) === 0
			)
				end++;
			if (frame.preceding !== undefined) {
				inRange(first.row, first.row, window);
				while (
					current.history.length &&
					!inRange(current.history[0]!.row, first.row, window)
				)
					remove();
			}
			for (let i = index; i < end; i++) add(ready[i]!);
			for (let i = index; i < end; i++) emitEntry(ready[i]!);
			index = end;
		}
		if (
			ready.length &&
			(mode === "event" || mode === "processing") &&
			frame.kind === "range" &&
			frame.preceding !== undefined &&
			current.history.length
		) {
			const last = orderTime(current.history.at(-1)!.row, window);
			const expiry =
				Math.floor(last + frame.preceding) + (mode === "processing" ? 2 : 1);
			if (Number.isSafeInteger(expiry) && expiry < endTimer) {
				if (mode === "event") timers.registerEventTimeTimer(expiry);
				else timers.registerProcessingTimeTimer(expiry);
			}
		}
	};
}

export function eventOrderTime(
	row: Row,
	window: SqlOverWindow,
): { time: number; kind: "number" | "date" } {
	const value = readSqlColumn(row, window.orderBy.column);
	const kind = value instanceof Date ? "date" : "number";
	const time = value instanceof Date ? value.getTime() : value;
	if (
		typeof time !== "number" ||
		!Number.isSafeInteger(time) ||
		time >= endTimer
	)
		throw new TableQueryError(
			"OVER time must be a date or safe integer milliseconds",
		);
	return { time, kind };
}

function orderTime(row: Row, window: SqlOverWindow): number {
	return eventOrderTime(row, window).time;
}

function inRange(previous: Row, current: Row, window: SqlOverWindow): boolean {
	const a = readSqlColumn(previous, window.orderBy.column);
	const b = readSqlColumn(current, window.orderBy.column);
	if (a == null || b == null) return a == null && b == null;
	const offset = window.frame.preceding!;
	if (offset === 0 && !window.frame.interval)
		return (
			compareRows(previous, current, {
				orderBy: [window.orderBy, ...(window.thenBy ?? [])],
			}) === 0
		);
	if (a instanceof Date && b instanceof Date) {
		if (!window.frame.interval && offset !== 0)
			throw new TableQueryError("Date RANGE requires an interval");
		return Math.abs(b.getTime() - a.getTime()) <= offset;
	}
	if (
		window.frame.interval &&
		!(typeof a === "number" && typeof b === "number")
	)
		throw new TableQueryError("Interval RANGE requires time values");
	if (isSqlDecimal(a) || isSqlDecimal(b)) {
		const numeric = (value: unknown): value is number | bigint | SqlDecimal =>
			isSqlDecimal(value) ||
			typeof value === "bigint" ||
			(typeof value === "number" && Number.isFinite(value));
		if (!numeric(a) || !numeric(b))
			throw new TableQueryError(
				"Bounded RANGE requires numeric or time values",
			);
		return window.orderBy.descending
			? compareDecimalDifference(a, b, offset) <= 0
			: compareDecimalDifference(b, a, offset) <= 0;
	}
	if (
		(typeof a !== "number" && typeof a !== "bigint") ||
		(typeof b !== "number" && typeof b !== "bigint")
	)
		throw new TableQueryError("Bounded RANGE requires numeric or time values");
	if (typeof a === "bigint" || typeof b === "bigint") {
		const split = (value: number | bigint): [bigint, number] => {
			if (typeof value === "bigint") return [value, 0];
			const whole = Math.floor(value);
			return [BigInt(whole), value - whole];
		};
		const [high, low] = window.orderBy.descending
			? [split(a), split(b)]
			: [split(b), split(a)];
		let whole = high[0] - low[0];
		let fraction = high[1] - low[1];
		if (fraction < 0) {
			whole--;
			fraction++;
		}
		const limit = Math.floor(offset);
		return (
			whole < BigInt(limit) ||
			(whole === BigInt(limit) && fraction <= offset - limit)
		);
	}
	const distance = window.orderBy.descending
		? Number(a) - Number(b)
		: Number(b) - Number(a);
	return distance <= offset;
}
