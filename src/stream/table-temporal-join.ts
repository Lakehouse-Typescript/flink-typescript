import type { DataStream } from "./data-stream.js";
import {
	setTerminalEventTimeTimer,
	type KeyedTimerService,
} from "./keyed-process-function.js";
import type {
	KeyedOnTimerContext,
	StreamCollector,
} from "./keyed-process-function.js";
import {
	MapStateDescriptor,
	ValueStateDescriptor,
	type MapState,
	type ValueState,
} from "./managed-state.js";
import { assertTableChange, type TableChange } from "./table-aggregation.js";
import {
	joinKey,
	validateNullSafeKeys,
	type TableJoinOptions,
	type TableLeftJoinOptions,
} from "./table-join.js";
import { TableQueryError } from "./table-query-error.js";

/** An event-time timestamp in milliseconds or as a Date. */
export type TableEventTime = number | Date;

/** Keys, timestamps and projection for an event-time temporal join. */
export interface TableTemporalJoinOptions<
	Left extends object,
	Right extends object,
	Result extends object,
> extends TableJoinOptions<Left, Right, Result> {
	readonly leftTime: (row: Left) => TableEventTime;
	readonly rightTime: (row: Right) => TableEventTime;
}

/** Options for a left event-time temporal join. */
export interface TableLeftTemporalJoinOptions<
	Left extends object,
	Right extends object,
	Result extends object,
> extends TableLeftJoinOptions<Left, Right, Result> {
	readonly leftTime: (row: Left) => TableEventTime;
	readonly rightTime: (row: Right) => TableEventTime;
}

interface Probe<Row extends object> {
	readonly time: number;
	readonly change: TableChange<Row>;
}

interface Version<Row extends object> {
	readonly change: TableChange<Row>;
}

type Input<Left extends object, Right extends object> =
	| { readonly side: "left"; readonly change: TableChange<Left> }
	| { readonly side: "right"; readonly change: TableChange<Right> };

interface TemporalState<
	Left extends object,
	Right extends object,
	Result extends object,
> {
	readonly probes: MapState<number, Probe<Left>>;
	readonly versions: MapState<number, Version<Right>>;
	readonly sequence: ValueState<number>;
	readonly timer: ValueState<number>;
	readonly savedDefinition: ValueState<string>;
	readonly definition: string;
	readonly select: (left: Left, right: Right | null) => Result;
	readonly matches: ((left: Left, right: Right) => boolean) | undefined;
	readonly outer: boolean;
}

function eventTime(value: TableEventTime): number {
	const time = value instanceof Date ? value.getTime() : value;
	if (typeof time !== "number" || !Number.isSafeInteger(time))
		throw new TableQueryError(
			"Temporal join requires safe integer event times",
		);
	return time;
}

/** Join each probe to the latest version at or before its event time. */
export function temporalJoinTables<
	Left extends object,
	Right extends object,
	Result extends object,
>(
	left: DataStream<TableChange<Left>>,
	right: DataStream<TableChange<Right>>,
	options:
		| TableTemporalJoinOptions<Left, Right, Result>
		| TableLeftTemporalJoinOptions<Left, Right, Result>,
	outer: boolean,
	queryDefinition?: string,
	nullableProbeTime = false,
): DataStream<TableChange<Result>> {
	if (
		!options ||
		typeof options.leftKey !== "function" ||
		typeof options.rightKey !== "function" ||
		typeof options.leftTime !== "function" ||
		typeof options.rightTime !== "function" ||
		typeof options.select !== "function" ||
		(options.matches !== undefined && typeof options.matches !== "function")
	)
		throw new TypeError("Temporal joins require keys, times and a projection");
	const { leftKey, rightKey, leftTime, rightTime, nullSafeKeys, matches } =
		options;
	validateNullSafeKeys(nullSafeKeys);
	const select = options.select as (left: Left, right: Right | null) => Result;
	const definition = JSON.stringify([
		1,
		outer,
		nullSafeKeys ?? null,
		Boolean(matches),
		queryDefinition,
	]);
	const tagged = left
		.mapSync<Input<Left, Right>>(
			(change) => ({ side: "left", change }),
			"Temporal Join Probes",
		)
		.union(
			right.mapSync<Input<Left, Right>>(
				(change) => ({ side: "right", change }),
				"Temporal Join Versions",
			),
		);
	const keyed = tagged.keyBySync((input) => {
		assertTableChange<object>(input.change);
		return input.side === "left"
			? joinKey(leftKey(input.change.row), "left", nullSafeKeys)
			: joinKey(rightKey(input.change.row), "right", nullSafeKeys);
	});
	const partitioned =
		options.parallelism === undefined
			? keyed
			: keyed.setParallelism(options.parallelism);
	const result = partitioned.process<TableChange<Result>>(() => {
		let probes: MapState<number, Probe<Left>>;
		let versions: MapState<number, Version<Right>>;
		let sequence: ValueState<number>;
		let timer: ValueState<number>;
		let savedDefinition: ValueState<string>;
		return {
			open(context) {
				probes = context.getMapState(
					new MapStateDescriptor<number, Probe<Left>>("temporal-probes"),
				);
				versions = context.getMapState(
					new MapStateDescriptor<number, Version<Right>>("temporal-versions"),
				);
				sequence = context.getState(
					new ValueStateDescriptor<number>("temporal-sequence"),
				);
				timer = context.getState(
					new ValueStateDescriptor<number>("temporal-timer"),
				);
				savedDefinition = context.getState(
					new ValueStateDescriptor<string>("temporal-definition"),
				);
			},
			processElement(input, context, output) {
				const previous = savedDefinition.value();
				if (previous !== undefined && previous !== definition)
					throw new TableQueryError(
						"Restored temporal join has a different definition",
					);
				const value =
					input.side === "left"
						? leftTime(input.change.row)
						: rightTime(input.change.row);
				if (input.side === "left" && nullableProbeTime && value == null) {
					if (outer)
						output.collect({
							kind: input.change.kind,
							row: select(input.change.row, null),
						});
					return;
				}
				const time = eventTime(value);
				if (previous === undefined) savedDefinition.update(definition);
				if (input.side === "left") {
					const index = sequence.value() ?? 0;
					if (!Number.isSafeInteger(index + 1))
						throw new TableQueryError(
							"Temporal join probe sequence is too large",
						);
					sequence.update(index + 1);
					probes.put(index, { time, change: input.change });
				} else versions.put(time, { change: input.change });
				// Keep late records until the next watermark advances. Keyed timers
				// at or before the current watermark fire immediately.
				const deadline =
					time <= context.currentWatermark
						? context.currentWatermark >= Number.MAX_SAFE_INTEGER
							? Number.POSITIVE_INFINITY
							: context.currentWatermark + 1
						: time;
				const scheduled = timer.value();
				if (scheduled === undefined || deadline < scheduled) {
					if (scheduled !== undefined)
						setTemporalTimer(context.timerService(), scheduled, false);
					setTemporalTimer(context.timerService(), deadline, true);
					timer.update(deadline);
				}
			},
			onTimer(_timestamp, context, output) {
				flushTemporalJoin(
					{
						probes,
						versions,
						sequence,
						timer,
						savedDefinition,
						definition,
						select,
						matches,
						outer,
					},
					context,
					output,
				);
			},
		};
	}, "Temporal Table Join");
	return options.uid === undefined ? result : result.uid(options.uid);
}

function setTemporalTimer(
	service: KeyedTimerService,
	timestamp: number,
	enabled: boolean,
): void {
	if (timestamp === Number.POSITIVE_INFINITY)
		setTerminalEventTimeTimer(service, enabled);
	else if (enabled) service.registerEventTimeTimer(timestamp);
	else service.deleteEventTimeTimer(timestamp);
}

function flushTemporalJoin<
	Left extends object,
	Right extends object,
	Result extends object,
>(
	state: TemporalState<Left, Right, Result>,
	context: Pick<
		KeyedOnTimerContext<unknown>,
		"currentWatermark" | "timerService"
	>,
	output: StreamCollector<TableChange<Result>>,
): void {
	const {
		probes,
		versions,
		sequence,
		timer,
		savedDefinition,
		definition,
		select,
		matches,
		outer,
	} = state;
	if (savedDefinition.value() !== definition)
		throw new TableQueryError(
			"Restored temporal join has a different definition",
		);
	timer.clear();
	const watermark = context.currentWatermark;
	const ordered = [...versions.entries()].sort(([a], [b]) => a - b);
	const pending = [...probes.entries()].sort(([a], [b]) => a - b);
	let next: number | undefined;
	const schedule = (time: number) => {
		next = next === undefined ? time : Math.min(next, time);
	};
	for (const [index, probe] of pending) {
		if (probe.time > watermark) {
			schedule(probe.time);
			continue;
		}
		const version = latestVersion(ordered, probe.time);
		const row =
			version &&
			(version.change.kind === "insert" ||
				version.change.kind === "update-after")
				? version.change.row
				: null;
		if (row && (!matches || matches(probe.change.row, row)))
			output.collect(
				{ kind: probe.change.kind, row: select(probe.change.row, row) },
				probe.time,
			);
		else if (outer)
			output.collect(
				{ kind: probe.change.kind, row: select(probe.change.row, null) },
				probe.time,
			);
		probes.remove(index);
	}
	let anchor = -1;
	for (let index = 0; index < ordered.length; index++) {
		const [time] = ordered[index]!;
		if (time <= watermark) anchor = index;
		else schedule(time);
	}
	for (let index = 0; index < anchor; index++)
		versions.remove(ordered[index]![0]);
	if (next !== undefined) {
		context.timerService().registerEventTimeTimer(next);
		timer.update(next);
	} else if (!ordered.length) {
		sequence.clear();
		savedDefinition.clear();
	}
}

function latestVersion<Row extends object>(
	versions: readonly (readonly [number, Version<Row>])[],
	time: number,
): Version<Row> | undefined {
	let low = 0;
	let high = versions.length;
	while (low < high) {
		const middle = (low + high) >>> 1;
		if (versions[middle]![0] <= time) low = middle + 1;
		else high = middle;
	}
	return low ? versions[low - 1]![1] : undefined;
}
