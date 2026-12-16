import { isDeepStrictEqual } from "node:util";
import type { DataStream } from "./data-stream.js";
import {
	keyedValueToken,
	MapStateDescriptor,
	ValueStateDescriptor,
	type MapState,
	type ValueState,
} from "./managed-state.js";
import { assertTableChange, type TableChange } from "./table-aggregation.js";
import { joinKey, type TableJoinKey } from "./table-join.js";
import { TableQueryError } from "./table-sql.js";

type Row = Record<string, unknown>;
type Mark = unknown;

interface Entry<T extends object> {
	readonly row: T;
	readonly count: number;
}

interface MarkedEntry<T extends object> extends Entry<T> {
	readonly mark: Mark;
	readonly definition: string;
}

interface MarkJoinOptions<Left extends object> {
	readonly leftKey: (row: Left) => TableJoinKey;
	readonly rightKey: (row: Row) => TableJoinKey;
	readonly nullSafeKeys?: readonly boolean[];
	readonly evaluate: (left: Left, right: Iterable<Row>) => Mark;
	readonly select: (left: Left, mark: Mark) => Left;
	readonly definition: string;
	readonly window?: {
		readonly leftBounds: (row: Left) => readonly [number, number];
		readonly rightBounds: (row: Row) => readonly [number, number];
	};
	readonly parallelism?: number;
	readonly uid?: string;
}

type Input<Left extends object> =
	| { readonly side: "left"; readonly change: TableChange<Left> }
	| { readonly side: "right"; readonly change: TableChange<Row> };

/** Maintains SQL subquery results for each left row, including UNKNOWN marks. */
export function markJoinTable<Left extends object>(
	left: DataStream<TableChange<Left>>,
	right: DataStream<TableChange<Row>>,
	options: MarkJoinOptions<Left>,
): DataStream<TableChange<Left>> {
	const tagged = left
		.mapSync<Input<Left>>((change) => ({ side: "left", change }))
		.union(right.mapSync<Input<Left>>((change) => ({ side: "right", change })));
	const keyed = tagged.keyBySync((input) => {
		assertTableChange<object>(input.change);
		const key =
			input.side === "left"
				? options.leftKey(input.change.row)
				: options.rightKey(input.change.row);
		const bounds = options.window
			? input.side === "left"
				? options.window.leftBounds(input.change.row)
				: options.window.rightBounds(input.change.row)
			: [];
		return [...bounds, ...joinKey(key, input.side, options.nullSafeKeys)];
	});
	const partitioned =
		options.parallelism === undefined
			? keyed
			: keyed.setParallelism(options.parallelism);
	const leftDescriptor = new MapStateDescriptor<string, Entry<Left>>(
		"subquery-left",
	);
	const rightDescriptor = new MapStateDescriptor<string, Entry<Row>>(
		"subquery-right",
	);
	const definitionDescriptor = new ValueStateDescriptor<string>(
		"subquery-definition",
	);
	const result = partitioned.process<TableChange<Left>>(() => {
		let leftRows: MapState<string, Entry<Left>>;
		let rightRows: MapState<string, Entry<Row>>;
		let definition: ValueState<string>;
		const evaluate = (row: Left) => options.evaluate(row, rowsOf(rightRows));
		return {
			open(context) {
				leftRows = context.getMapState(leftDescriptor);
				rightRows = context.getMapState(rightDescriptor);
				definition = context.getState(definitionDescriptor);
			},
			processElement(input, context, output) {
				if (options.window) {
					const [, end] =
						input.side === "left"
							? options.window.leftBounds(input.change.row)
							: options.window.rightBounds(input.change.row);
					if (end - 1 <= context.currentWatermark) return;
					context.timerService().registerEventTimeTimer(end - 1);
				}
				const previous = definition.value();
				if (previous !== undefined && previous !== options.definition)
					throw new TableQueryError(
						"Subquery definition changed for restored state",
					);
				if (previous === undefined) definition.update(options.definition);
				if (input.side === "left") {
					const { row, kind } = input.change;
					const positive = kind === "insert" || kind === "update-after";
					changeEntry(leftRows, row, positive);
					if (!options.window)
						output.collect({
							kind: positive ? "insert" : "delete",
							row: options.select(row, evaluate(row)),
						});
				} else {
					const before = options.window
						? []
						: [...leftRows.entries()].map(([, entry]) => ({
								entry,
								mark: evaluate(entry.row),
							}));
					const { row, kind } = input.change;
					changeEntry(
						rightRows,
						row,
						kind === "insert" || kind === "update-after",
					);
					for (const { entry, mark } of before) {
						const next = evaluate(entry.row);
						if (isDeepStrictEqual(next, mark)) continue;
						for (let i = 0; i < entry.count; i++) {
							output.collect({
								kind: "delete",
								row: options.select(entry.row, mark),
							});
							output.collect({
								kind: "insert",
								row: options.select(entry.row, next),
							});
						}
					}
				}
				if (
					!options.window &&
					!leftRows.entries()[Symbol.iterator]().next().value &&
					!rightRows.entries()[Symbol.iterator]().next().value
				)
					definition.clear();
			},
			onTimer(timestamp, _context, output) {
				if (definition.value() !== options.definition)
					throw new TableQueryError(
						"Subquery definition changed for restored state",
					);
				for (const [, entry] of leftRows.entries()) {
					const row = options.select(entry.row, evaluate(entry.row));
					for (let i = 0; i < entry.count; i++)
						output.collect({ kind: "insert", row }, timestamp);
				}
				leftRows.clear();
				rightRows.clear();
				definition.clear();
			},
		};
	}, "SQL Subquery Mark");
	return options.uid === undefined ? result : result.uid(options.uid);
}

type BroadcastMarkOptions<Left extends object> = Pick<
	MarkJoinOptions<Left>,
	"select" | "definition" | "parallelism" | "uid"
> & {
	readonly prepare: (right: Iterable<Row>) => (left: Left) => Mark;
};

/** Partitions left rows while every subtask tracks changes from all inner scopes. */
export function broadcastMarkJoinTable<Left extends object>(
	left: DataStream<TableChange<Left>>,
	right: DataStream<TableChange<Row>>,
	options: BroadcastMarkOptions<Left>,
): DataStream<TableChange<Left>> {
	const leftDescriptor = new ValueStateDescriptor<MarkedEntry<Left>>(
		"broadcast-subquery-left",
	);
	const rightDescriptor = new MapStateDescriptor<string, Entry<Row>>(
		"broadcast-subquery-right",
	);
	const definitionDescriptor = new MapStateDescriptor<string, string>(
		"broadcast-subquery-definition",
	);
	const keyed = left
		.keyBySync((change) => {
			assertTableChange(change);
			return keyedValueToken(change.row);
		})
		.setParallelism(options.parallelism ?? 1);
	const result = keyed
		.connect(right.broadcast(rightDescriptor, definitionDescriptor))
		.process<TableChange<Left>>(() => {
			let leftState: ValueState<MarkedEntry<Left>>;
			let evaluate: ((left: Left) => Mark) | undefined;
			const evaluator = (
				right: Pick<MapState<string, Entry<Row>>, "entries">,
			) => (evaluate ??= options.prepare(rowsOf(right)));
			return {
				open(context) {
					leftState = context.getState(leftDescriptor);
				},
				processElement(change, context, output) {
					assertTableChange(change);
					const rightState = context.getBroadcastState(rightDescriptor);
					const definition = context
						.getBroadcastState(definitionDescriptor)
						.get("definition");
					checkMarkDefinition(definition, options.definition);
					const entry = leftState.value();
					checkMarkDefinition(entry?.definition, options.definition);
					const positive =
						change.kind === "insert" || change.kind === "update-after";
					if (!positive && !entry)
						throw new TableQueryError("Cannot retract a missing subquery row");
					const row = entry?.row ?? change.row;
					const mark = entry ? entry.mark : evaluator(rightState)(row);
					const count = (entry?.count ?? 0) + (positive ? 1 : -1);
					if (count === 0) leftState.clear();
					else
						leftState.update({
							row,
							count,
							mark,
							definition: options.definition,
						});
					output.collect({
						kind: positive ? "insert" : "delete",
						row: options.select(row, mark),
					});
				},
				async processBroadcastElement(change, context, output) {
					assertTableChange(change);
					const definition = context.getBroadcastState(definitionDescriptor);
					checkMarkDefinition(definition.get("definition"), options.definition);
					definition.put("definition", options.definition);
					const rightState = context.getBroadcastState(rightDescriptor);
					changeEntry(
						rightState,
						change.row,
						change.kind === "insert" || change.kind === "update-after",
					);
					evaluate = undefined;
					const evaluateRow = evaluator(rightState);
					await context.applyToKeyedState(leftDescriptor, (_key, state) => {
						const entry = state.value();
						if (!entry) return;
						checkMarkDefinition(entry.definition, options.definition);
						const mark = evaluateRow(entry.row);
						if (isDeepStrictEqual(mark, entry.mark)) return;
						state.update({ ...entry, mark });
						for (let index = 0; index < entry.count; index++) {
							output.collect({
								kind: "delete",
								row: options.select(entry.row, entry.mark),
							});
							output.collect({
								kind: "insert",
								row: options.select(entry.row, mark),
							});
						}
					});
				},
			};
		}, "SQL Broadcast Subquery Mark");
	return options.uid === undefined ? result : result.uid(options.uid);
}

function checkMarkDefinition(
	previous: string | undefined,
	current: string,
): void {
	if (previous !== undefined && previous !== current)
		throw new TableQueryError("Subquery definition changed for restored state");
}

function* rowsOf<T extends object>(
	state: Pick<MapState<string, Entry<T>>, "entries">,
): Iterable<T> {
	for (const [, entry] of state.entries())
		for (let index = 0; index < entry.count; index++) yield entry.row;
}

function changeEntry<T extends object>(
	state: Pick<MapState<string, Entry<T>>, "get" | "put" | "remove">,
	row: T,
	positive: boolean,
): void {
	const token = keyedValueToken(row);
	const entry = state.get(token);
	if (!positive && !entry)
		throw new TableQueryError("Cannot retract a missing subquery row");
	const count = (entry?.count ?? 0) + (positive ? 1 : -1);
	if (count === 0) state.remove(token);
	else state.put(token, { row: entry?.row ?? row, count });
}
