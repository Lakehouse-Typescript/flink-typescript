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

export type TableSetOperation = "union" | "intersect" | "except";

/** Settings for a table set operation. */
export interface TableSetOptions {
	readonly parallelism?: number;
	/** Stable operator ID for checkpoint and savepoint restoration. */
	readonly uid?: string;
}

interface SetState<Row extends object> {
	readonly operation: TableSetOperation;
	readonly all: boolean;
	readonly left: number;
	readonly right: number;
	readonly leftRow?: Row;
	readonly rightRow?: Row;
	readonly outputRow?: Row;
}

type SetInput<Row extends object> = {
	readonly side: "left" | "right";
	readonly change: TableChange<Row>;
};

export function setMultiplicity(
	operation: TableSetOperation,
	all: boolean,
	left: number,
	right: number,
): number {
	switch (operation) {
		case "union":
			return all ? left + right : Number(left + right > 0);
		case "intersect":
			return all ? Math.min(left, right) : Number(left > 0 && right > 0);
		case "except":
			return all ? Math.max(left - right, 0) : Number(left > 0 && right === 0);
	}
}

/** Maintains the multiplicity of each row as either input changes. */
export function setOperationTable<Row extends object>(
	left: DataStream<TableChange<Row>>,
	right: DataStream<TableChange<Row>>,
	operation: TableSetOperation,
	all: boolean,
	options: TableSetOptions = {},
): DataStream<TableChange<Row>> {
	if (!options || typeof options !== "object")
		throw new TypeError("Set operation options must be an object");
	const tagged = left
		.mapSync<SetInput<Row>>((change) => ({ side: "left", change }))
		.union(
			right.mapSync<SetInput<Row>>((change) => ({ side: "right", change })),
		);
	if (operation === "union" && all) {
		let result = tagged.mapSync(({ change }) => {
			assertTableChange(change);
			return change;
		}, "Table Union All");
		if (options.parallelism !== undefined)
			result = result.setParallelism(options.parallelism);
		return options.uid === undefined ? result : result.uid(options.uid);
	}
	const keyed = tagged.keyBySync(({ change }) => {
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
	const descriptor = new ValueStateDescriptor<SetState<Row>>(
		"table-set-operation",
	);
	const result = partitioned.process<TableChange<Row>>(() => {
		let state: ValueState<SetState<Row>>;
		return {
			open(context) {
				state = context.getState(descriptor);
			},
			processElement({ side, change }, _context, output) {
				const previous = state.value() ?? { operation, all, left: 0, right: 0 };
				if (previous.operation !== operation || previous.all !== all)
					throw new TableQueryError("Set operation changed for restored state");
				const positive =
					change.kind === "insert" || change.kind === "update-after";
				if (!positive && previous[side] === 0)
					throw new TableQueryError(
						"Cannot retract a missing set operation row",
					);
				const count = previous[side] + (positive ? 1 : -1);
				const leftCount = side === "left" ? count : previous.left;
				const rightCount = side === "right" ? count : previous.right;
				const before = setMultiplicity(
					operation,
					all,
					previous.left,
					previous.right,
				);
				const after = setMultiplicity(operation, all, leftCount, rightCount);
				const leftRow =
					side === "left" && count > 0
						? (previous.leftRow ?? change.row)
						: previous.leftRow;
				const rightRow =
					side === "right" && count > 0
						? (previous.rightRow ?? change.row)
						: previous.rightRow;
				const row = previous.outputRow ?? leftRow ?? rightRow ?? change.row;
				if (leftCount === 0 && rightCount === 0) state.clear();
				else
					state.update({
						operation,
						all,
						left: leftCount,
						right: rightCount,
						...(leftCount > 0 && { leftRow: leftRow! }),
						...(rightCount > 0 && { rightRow: rightRow! }),
						...(after > 0 && { outputRow: row }),
					});
				for (let index = after; index < before; index++)
					output.collect({ kind: "delete", row });
				for (let index = before; index < after; index++)
					output.collect({ kind: "insert", row });
			},
		};
	}, "Table Set Operation");
	return options.uid === undefined ? result : result.uid(options.uid);
}
