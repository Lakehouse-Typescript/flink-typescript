import type { DataStream } from "./data-stream.js";
import type { KeyedStream } from "./keyed-stream.js";
import { ListStateDescriptor, type ListState } from "./managed-state.js";
import {
	aggregateWindowChanges,
	appendWindowResult,
	appendWindowRow,
	assertTableChange,
	normalizeNumeric,
	tableAggregateProjection,
	type AppendWindowState,
	type TableAggregate,
	type TableChange,
} from "./table-aggregation.js";
import {
	readSqlColumn,
	readSqlProjection,
	sqlAggregationColumns,
	sqlHasAggregate,
	TableQueryError,
	type ParsedSelectQuery,
	type ParsedSqlWindow,
	type SqlColumnProjection,
} from "./table-sql.js";
import { updatingSessions, type WindowEvent } from "./table-session.js";
import {
	materializeProcessingTime,
	normalizeProcessingChanges,
	processingTimeEvents,
	windowDeadlines,
} from "./table-processing-time.js";
import type { TimeWindow } from "./types.js";
import {
	checkedWindowEnd,
	timestampMilliseconds,
	tumblingWindowStart,
} from "./window-runtime.js";

type Row = Record<string, unknown>;
type Change = TableChange<Row>;
type WindowOptions = { readonly uid?: string; readonly parallelism?: number };
const windowColumns = new Set(["window_start", "window_end", "window_time"]);

/** Whether the query projects the window relation without grouping it. */
export function isWindowProjection(query: ParsedSelectQuery): boolean {
	return (
		Boolean(query.window) &&
		!query.groupBy &&
		!query.having &&
		(query.projections === "*" ||
			query.projections.every((item) => !sqlHasAggregate(item)))
	);
}

/** Whether a query groups by the complete window identity. */
export function hasWindowBounds(query: ParsedSelectQuery): boolean {
	return Boolean(
		query.groupBy?.includes("window_start") &&
			query.groupBy.includes("window_end") &&
			(!query.groupingSets ||
				query.groupingSets.sets.every(
					(set) => set.includes("window_start") && set.includes("window_end"),
				)),
	);
}

/** Assigns windows to rows and projects the resulting relation. */
export function planSqlWindowRows(
	input: DataStream<Change>,
	query: ParsedSelectQuery,
	options: WindowOptions | undefined,
	updating: boolean,
	processingTimeColumn: string | undefined,
	drainOnEnd: boolean | (() => boolean) = false,
): DataStream<Change> {
	const prefix = `${query.viewAlias}.`;
	const qualified = [
		...new Set(query.columnReferences.map(({ column }) => column)),
	].filter((column) => column.startsWith(prefix));
	return planSqlWindowRelation(
		input,
		query.window!,
		options,
		updating,
		processingTimeColumn,
		drainOnEnd,
	).flatMap<Change>(function* (change) {
		const row = qualifiedWindowRow(change.row, qualified, prefix);
		if (query.predicate && !query.predicate(row)) return;
		if (query.projections === "*") {
			yield change;
			return;
		}
		const projected: Row = {};
		for (const projection of query.projections) {
			if ("aggregate" in projection)
				throw new TableQueryError("Unexpected window aggregate");
			Object.defineProperty(projected, projection.alias, {
				value: readSqlProjection(row, projection),
				enumerable: true,
				writable: true,
				configurable: true,
			});
		}
		yield { kind: change.kind, row: projected };
	}, "SQL Window Projection");
}

function qualifiedWindowRow(
	row: Row,
	columns: readonly string[],
	prefix: string,
): Row {
	if (!columns.length) return row;
	const result = { ...row };
	for (const column of columns) {
		if (Object.hasOwn(row, column)) continue;
		Object.defineProperty(result, column, {
			value: readSqlColumn(row, column.slice(prefix.length)),
			enumerable: true,
			configurable: true,
			writable: true,
		});
	}
	return result;
}

/** Builds the windowed relation for projection or ordinary aggregation. */
export function planSqlWindowRelation(
	input: DataStream<Change>,
	spec: ParsedSqlWindow,
	options: WindowOptions | undefined,
	updating: boolean,
	processingTimeColumn: string | undefined,
	drainOnEnd: boolean | (() => boolean) = false,
): DataStream<Change> {
	let assigned: DataStream<Change>;
	if (spec.kind === "session") {
		const { events, processingSession } = prepareWindowEvents(
			input,
			spec,
			options,
			updating,
			processingTimeColumn,
		);
		const keyed = events
			.assignTimestampsSync((event) => event.timestamp, "SQL Window Timestamp")
			.keyBySync((event) =>
				spec.partitionBy.map((column) =>
					normalizeNumeric(readSqlColumn(event.change.row, column)),
				),
			)
			.setParallelism(options?.parallelism ?? 1);
		assigned = assignSqlSessions(
			keyed,
			spec,
			updating,
			processingSession,
			processingTimeColumn,
			options,
		).mapSync<Change>((event) => ({
			kind: "insert",
			row: windowRow(event.change.row, event.bounds!),
		}));
	} else {
		let events: DataStream<WindowEvent>;
		if (processingTimeColumn === undefined) {
			events = eventTimeEvents(input, spec);
		} else {
			events = processingTimeEvents(
				input,
				spec,
				options?.parallelism,
				drainOnEnd,
			);
			if (options?.uid !== undefined)
				events.uid(`${options.uid}/processing-time`);
			if (updating) {
				events = normalizeProcessingChanges(
					events,
					undefined,
					options?.parallelism,
				);
				if (options?.uid !== undefined)
					events.uid(`${options.uid}/processing-changes`);
			}
			events = materializeProcessingTime(events, processingTimeColumn);
		}
		assigned = events.flatMap<Change>(function* (event) {
			const cycleStart =
				spec.kind === "cumulate"
					? tumblingWindowStart(event.timestamp, spec.sizeMs, spec.offsetMs)
					: undefined;
			for (const end of windowDeadlines(event.timestamp, spec)) {
				const start = cycleStart ?? end - spec.sizeMs;
				yield {
					kind: event.change.kind,
					row: windowRow(event.change.row, { start, end }),
				};
			}
		}, "SQL Window Assignments");
	}
	return assigned.assignTimestampsSync(
		(change) => change.row.window_time as number,
		"SQL Window Timestamp",
	);
}

function windowRow(row: Row, bounds: TimeWindow): Row {
	for (const column of windowColumns)
		if (Object.hasOwn(row, column))
			throw new TableQueryError(`Duplicate window column ${column}`);
	return { ...row, ...windowMetadata(bounds) };
}

/** Plans a window TVF followed by a grouped SQL aggregation. */
export function planSqlWindow(
	input: DataStream<Change>,
	query: ParsedSelectQuery,
	options: WindowOptions | undefined,
	updating: boolean,
	processingTimeColumn?: string,
): DataStream<Row> {
	const spec = query.window!;
	const groupBy = query.groupBy;
	if (!hasWindowBounds(query) || !groupBy)
		throw new TableQueryError(
			"Window aggregation requires window_start and window_end in GROUP BY",
		);
	if (query.projections === "*")
		throw new TableQueryError("Window aggregation requires named projections");
	const groups = groupBy.filter((column) => !windowColumns.has(column));
	const { aggregates, projections } = windowProjections(query, groups);
	const keyedColumns =
		spec.kind === "session"
			? spec.partitionBy
			: query.groupingSets
				? []
				: groups;
	const { events, processingSession } = prepareWindowEvents(
		input,
		spec,
		options,
		updating,
		processingTimeColumn,
	);
	let source = events;
	if (spec.kind === "cumulate") {
		source = events.flatMap<WindowEvent>(function* (event) {
			const start = tumblingWindowStart(
				event.timestamp,
				spec.sizeMs,
				spec.offsetMs,
			);
			const limit = checkedWindowEnd(start, spec.sizeMs);
			const first = tumblingWindowStart(event.timestamp, spec.stepMs, start);
			for (let end = checkedWindowEnd(first, spec.stepMs); end <= limit; ) {
				yield { ...event, timestamp: end - 1, bounds: { start, end } };
				if (end === limit) break;
				end = checkedWindowEnd(end, spec.stepMs);
			}
		}, "Cumulating Window Assignments");
	}
	const timed = source.assignTimestampsSync(
		(event) => event.timestamp,
		"SQL Window Timestamp",
	);
	const keyed = timed.keyBySync((event) => [
		...keyedColumns.map((column) =>
			normalizeNumeric(readSqlColumn(event.change.row, column)),
		),
		...(event.bounds ? [event.bounds.start, event.bounds.end] : []),
	]);
	const partitioned =
		options?.parallelism === undefined
			? keyed
			: keyed.setParallelism(options.parallelism);
	// Session windows are partitioned before SQL grouping. Emit their final bounds
	// first so groups with equal bounds can be combined across partitions.
	if (spec.kind === "session") {
		const assigned = assignSqlSessions(
			partitioned,
			spec,
			updating,
			processingSession,
			processingTimeColumn,
			options,
		);
		const regrouped = assigned.keyBySync((event) => [
			...(query.groupingSets ? [] : groups).map((column) =>
				normalizeNumeric(readSqlColumn(event.change.row, column)),
			),
			event.bounds!.start,
			event.bounds!.end,
		]);
		const finalKeys =
			options?.parallelism === undefined
				? regrouped
				: regrouped.setParallelism(options.parallelism);
		const result = aggregateSessions(
			finalKeys,
			query,
			groups,
			aggregates,
			projections,
		);
		return options?.uid === undefined ? result : result.uid(options.uid);
	}
	const windows = sqlWindows(partitioned, spec);
	if (
		!query.groupingSets &&
		!updating &&
		!query.predicate &&
		aggregates.every(
			({ column, distinct, expression, filter }) =>
				!distinct &&
				!expression &&
				(!filter ||
					filter.columns.every(
						(name) => !name.includes(".") && !windowColumns.has(name),
					)) &&
				(column === undefined || !windowColumns.has(column)),
		)
	) {
		const result = windows.aggregate<AppendWindowState, Row, Row>(
			{
				createAccumulator: () => undefined,
				add: (event, state) =>
					appendWindowRow(state, event.change.row, groups, aggregates),
				getResult: (state) => appendWindowResult(state, groups, aggregates),
				merge: () => {
					throw new Error("Fixed windows cannot merge");
				},
			},
			() => ({
				process(key, context, rows, output) {
					const bounds =
						spec.kind === "cumulate"
							? { start: key.at(-2) as number, end: key.at(-1) as number }
							: context.window();
					for (const row of rows)
						emitWindowRow(row, bounds, query, projections, output);
				},
			}),
			"SQL Window Aggregate",
		);
		return options?.uid === undefined ? result : result.uid(options.uid);
	}
	const result = windows.process(
		() => windowProcessor(query, groups, aggregates, projections),
		"SQL Window Aggregate",
	);
	return options?.uid === undefined ? result : result.uid(options.uid);
}

function prepareWindowEvents(
	input: DataStream<Change>,
	spec: ParsedSqlWindow,
	options: WindowOptions | undefined,
	updating: boolean,
	processingTimeColumn: string | undefined,
): { events: DataStream<WindowEvent>; processingSession: boolean } {
	const processingSession =
		processingTimeColumn !== undefined &&
		updating &&
		spec.kind === "session" &&
		!spec.partitionBy.includes(processingTimeColumn);
	let events =
		processingTimeColumn !== undefined
			? processingTimeEvents(input, spec, options?.parallelism)
			: eventTimeEvents(input, spec);
	if (processingTimeColumn !== undefined) {
		if (options?.uid !== undefined)
			events.uid(`${options.uid}/processing-time`);
		if (updating && !processingSession) {
			events = normalizeProcessingChanges(events, spec, options?.parallelism);
			if (options?.uid !== undefined)
				events.uid(`${options.uid}/processing-changes`);
		}
		if (!processingSession)
			events = materializeProcessingTime(events, processingTimeColumn);
	}
	return { events, processingSession };
}

function assignSqlSessions(
	input: KeyedStream<unknown[], WindowEvent, number>,
	spec: ParsedSqlWindow,
	updating: boolean,
	processingSession: boolean,
	processingTimeColumn: string | undefined,
	options: WindowOptions | undefined,
): DataStream<WindowEvent> {
	let assigned = updating
		? updatingSessions(input, spec.sizeMs, processingSession)
		: input.windowSession(spec.sizeMs).process<WindowEvent>(
				() => ({
					process(_key, context, elements, output) {
						const bounds = context.window();
						for (const event of elements) output.collect({ ...event, bounds });
					},
				}),
				"SQL Session Assignments",
			);
	if (options?.uid !== undefined) assigned.uid(`${options.uid}/sessions`);
	if (processingSession)
		assigned = materializeProcessingTime(assigned, processingTimeColumn!);
	return assigned;
}

function sqlWindows(
	input: KeyedStream<unknown[], WindowEvent, number>,
	spec: ParsedSqlWindow,
) {
	if (spec.kind === "session") return input.windowSession(spec.sizeMs);
	if (spec.kind === "hop")
		return input.windowSliding(spec.sizeMs, spec.stepMs, spec.offsetMs);
	return input.windowTumbling(
		spec.kind === "cumulate" ? 1 : spec.sizeMs,
		spec.kind === "cumulate" ? 0 : spec.offsetMs,
	);
}

function eventTimeEvents(
	input: DataStream<Change>,
	spec: ParsedSqlWindow,
): DataStream<WindowEvent> {
	return input
		.filter((change) => {
			assertTableChange(change);
			return readSqlColumn(change.row, spec.timeColumn) != null;
		}, "Window Time Filter")
		.mapSync<WindowEvent>((change) => {
			const value = readSqlColumn(change.row, spec.timeColumn);
			if (typeof value !== "number" && !(value instanceof Date))
				throw new TableQueryError(
					"Window time must be a Date or epoch milliseconds",
				);
			for (const column of windowColumns)
				if (Object.hasOwn(change.row, column))
					throw new TableQueryError(`Duplicate window column ${column}`);
			return { change, timestamp: timestampMilliseconds(value) };
		}, "Window Time");
}

function aggregateSessions(
	input: KeyedStream<unknown[], WindowEvent, number>,
	query: ParsedSelectQuery,
	groups: readonly string[],
	aggregates: readonly TableAggregate[],
	projections: readonly SqlColumnProjection[],
): DataStream<Row> {
	const descriptor = new ListStateDescriptor<WindowEvent>("assigned-session");
	return input.process<Row>(() => {
		let events: ListState<WindowEvent>;
		return {
			open(context) {
				events = context.getListState(descriptor);
			},
			processElement(event, context) {
				if (events.isEmpty()) {
					const deadline = event.bounds!.end - 1;
					const timer =
						deadline <= context.currentWatermark
							? checkedWindowEnd(context.currentWatermark, 1)
							: deadline;
					context.timerService().registerEventTimeTimer(timer);
				}
				events.add(event);
			},
			onTimer(_timestamp, _context, output) {
				const assigned = events.get();
				const bounds = assigned[0]!.bounds!;
				windowProcessor(query, groups, aggregates, projections).process(
					[],
					{ window: () => bounds },
					assigned,
					{ collect: (row) => output.collect(row, bounds.end - 1) },
				);
				events.clear();
			},
		};
	}, "SQL Session Aggregate");
}

function windowProjections(
	query: ParsedSelectQuery,
	groups: readonly string[],
): {
	aggregates: TableAggregate[];
	projections: SqlColumnProjection[];
} {
	if (query.projections === "*")
		throw new TableQueryError("Window aggregation requires named projections");
	const { aggregates, columns } = sqlAggregationColumns(
		query.projections,
		[...groups, ...windowColumns],
		query.having?.aggregates ?? [],
		"__window_aggregate_",
	);
	return {
		aggregates: aggregates.map((projection) =>
			tableAggregateProjection(projection, projection.alias),
		),
		projections: [...columns],
	};
}

function windowProcessor(
	query: ParsedSelectQuery,
	groups: readonly string[],
	aggregates: readonly TableAggregate[],
	projections: readonly SqlColumnProjection[],
) {
	const prefix = `${query.viewAlias}.`;
	const qualified = [
		...new Set(query.columnReferences.map(({ column }) => column)),
	].filter((column) => column.startsWith(prefix));
	return {
		process(
			_key: unknown[],
			context: { window(): TimeWindow },
			elements: Iterable<WindowEvent>,
			output: { collect(row: Row): void },
		) {
			const iterator = elements[Symbol.iterator]();
			const first = iterator.next();
			if (first.done) return;
			const bounds = first.value.bounds ?? context.window();
			const metadata = windowMetadata(bounds);
			function* changes(): Iterable<Change> {
				let event: IteratorResult<WindowEvent> = first;
				while (!event.done) {
					const row = qualifiedWindowRow(
						{ ...event.value.change.row, ...metadata },
						qualified,
						prefix,
					);
					if (!query.predicate || query.predicate(row))
						yield { kind: event.value.change.kind, row };
					event = iterator.next();
				}
			}
			for (const group of aggregateWindowChanges(
				changes(),
				groups,
				aggregates,
				false,
				query.groupingSets,
			)) {
				emitWindowRow(group, bounds, query, projections, output);
			}
		},
	};
}

function windowMetadata(bounds: TimeWindow): Row {
	return {
		window_start: bounds.start,
		window_end: bounds.end,
		window_time: bounds.end - 1,
	};
}

function emitWindowRow(
	group: Row,
	bounds: TimeWindow,
	query: ParsedSelectQuery,
	projections: readonly SqlColumnProjection[],
	output: { collect(row: Row): void },
): void {
	const row = { ...group, ...windowMetadata(bounds) };
	if (query.groupingSets) {
		const index = group[query.groupingSets.marker];
		const set =
			typeof index === "number" ? query.groupingSets.sets[index] : undefined;
		if (!set) throw new TableQueryError("Missing grouping set identity");
		for (const column of query.groupBy ?? [])
			if (windowColumns.has(column) && !set.includes(column))
				row[column] = null;
	}
	if (query.having && !query.having.predicate(row)) return;
	const result: Row = {};
	for (const projection of projections)
		Object.defineProperty(result, projection.alias, {
			value: readSqlProjection(row, projection),
			enumerable: true,
			writable: true,
			configurable: true,
		});
	output.collect(result);
}

/** Checks names against a declared input schema and the three window columns. */
export function validateWindowColumns(
	query: ParsedSelectQuery,
	columns: ReadonlySet<string> | undefined,
): void {
	const spec = query.window!;
	for (const column of windowColumns)
		if (columns?.has(column))
			throw new TableQueryError(`Duplicate window column ${column}`);
	for (const column of [spec.timeColumn, ...spec.partitionBy]) {
		if (windowColumns.has(column) || (columns && !columns.has(column)))
			throw new TableQueryError(`Unknown window input column ${column}`);
	}
	if (new Set(spec.partitionBy).size !== spec.partitionBy.length)
		throw new TableQueryError("Duplicate session partition column");
	for (const { column, position } of query.columnReferences) {
		const local = column.startsWith(`${query.viewAlias}.`)
			? column.slice(query.viewAlias.length + 1)
			: column;
		if (!windowColumns.has(local) && columns && !columns.has(local))
			throw new TableQueryError(`Unknown column ${column}`, position);
	}
}
