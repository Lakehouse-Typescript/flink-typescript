import type { DataStream } from "./data-stream.js";
import {
	keyedValueToken,
	ValueStateDescriptor,
	type ValueState,
} from "./managed-state.js";
import {
	assertTableChange,
	normalizeNumeric,
	type TableChange,
} from "./table-aggregation.js";
import { TableQueryError } from "./table-sql.js";

/** Settings for the stateful distinct operator. */
export interface TableDistinctOptions {
	readonly parallelism?: number;
	/** Stable operator ID for checkpoint and savepoint restoration. */
	readonly uid?: string;
}

interface DistinctRow<Row extends object> {
	readonly row: Row;
	readonly count: number;
}

/** Emits a row on its first insertion and a delete on its last retraction. */
export function distinctTable<Row extends object>(
	input: DataStream<TableChange<Row>>,
	options: TableDistinctOptions,
): DataStream<TableChange<Row>> {
	if (!options || typeof options !== "object")
		throw new TypeError("Distinct options must be an object");
	const keyed = input.keyBySync((change) => {
		assertTableChange(change);
		const fields = Object.entries(change.row)
			.filter(([, value]) => value != null)
			.map(([name, value]) => [name, normalizeNumeric(value)] as const);
		return keyedValueToken(Object.fromEntries(fields));
	});
	const partitioned =
		options.parallelism === undefined
			? keyed
			: keyed.setParallelism(options.parallelism);
	const descriptor = new ValueStateDescriptor<DistinctRow<Row>>(
		"table-distinct",
	);
	const result = partitioned.process<TableChange<Row>>(() => {
		let state: ValueState<DistinctRow<Row>>;
		return {
			open(context) {
				state = context.getState(descriptor);
			},
			processElement(change, _context, output) {
				const previous = state.value();
				const positive =
					change.kind === "insert" || change.kind === "update-after";
				if (positive) {
					if (previous)
						state.update({ ...previous, count: previous.count + 1 });
					else {
						state.update({ row: change.row, count: 1 });
						output.collect({ kind: "insert", row: change.row });
					}
				} else {
					if (!previous)
						throw new TableQueryError("Cannot retract a missing distinct row");
					if (previous.count > 1)
						state.update({ ...previous, count: previous.count - 1 });
					else {
						state.clear();
						output.collect({ kind: "delete", row: previous.row });
					}
				}
			},
		};
	}, "Table Distinct");
	return options.uid === undefined ? result : result.uid(options.uid);
}
