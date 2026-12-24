import type { DataStream } from "./data-stream.js";
import { keyedValueToken } from "./managed-state.js";
import {
	assertTableChange,
	normalizeNumeric,
	type TableChange,
} from "./table-aggregation.js";
import { TableQueryError } from "./table-query-error.js";

export interface MaterializedViewOptions<Row extends object> {
	/** Stable name used for checkpoint and savepoint recovery. */
	readonly name: string;
	/** Ordered output columns identifying a row. Use [] for a singleton aggregate. */
	readonly primaryKey: readonly (keyof Row & string)[];
	/** Optional ceiling on the number of live keys. */
	readonly maxRows?: number;
}

/** Live, process-local projection of a table's changelog. Reads return independent copies. */
export interface MaterializedView<Row extends object> {
	readonly size: number;
	/** Pass the key values in primary key column order. */
	lookup(...key: readonly unknown[]): Row | undefined;
	snapshot(): readonly Row[];
}

interface ViewState<Row> {
	readonly version: 1;
	readonly primaryKey: readonly string[];
	readonly rows: readonly Row[];
}

/** @internal */
export function materialize<Row extends object>(
	stream: DataStream<TableChange<Row>>,
	options: MaterializedViewOptions<Row>,
): MaterializedView<Row> {
	const { name, maxRows } = options;
	if (typeof name !== "string" || !name.trim())
		throw new TableQueryError("A materialized view needs a stable name");
	if (
		!Array.isArray(options.primaryKey) ||
		options.primaryKey.some((key) => typeof key !== "string" || !key.length) ||
		new Set(options.primaryKey).size !== options.primaryKey.length
	) {
		throw new TableQueryError(
			"Materialized view keys must be distinct column names",
		);
	}
	if (
		maxRows !== undefined &&
		(!Number.isSafeInteger(maxRows) || maxRows < 0)
	) {
		throw new TableQueryError(
			"Materialized view maxRows must be a non-negative safe integer",
		);
	}
	const primaryKey: readonly (keyof Row & string)[] = [...options.primaryKey];
	const stateKey = `materialized-view:${name}`;
	let rows = new Map<string, Row>();

	function token(values: readonly unknown[]): string {
		if (values.length !== primaryKey.length || values.includes(undefined)) {
			throw new TableQueryError(
				`Expected ${primaryKey.length} defined key values for view ${name}`,
			);
		}
		return keyedValueToken(values.map(normalizeNumeric));
	}
	function rowKey(row: Row): string {
		return token(
			primaryKey.map((column) => {
				if (!Object.hasOwn(row, column))
					throw new TableQueryError(
						`Missing key column ${column} in view ${name}`,
					);
				return row[column];
			}),
		);
	}
	function put(target: Map<string, Row>, row: Row, replace: boolean) {
		const key = rowKey(row);
		if (target.has(key)) {
			if (!replace)
				throw new TableQueryError(`Duplicate primary key in view ${name}`);
		} else if (maxRows !== undefined && target.size >= maxRows) {
			throw new TableQueryError(
				`Materialized view ${name} exceeds maxRows ${maxRows}`,
			);
		}
		target.set(key, structuredClone(row));
	}
	function restore(value: unknown) {
		const next = new Map<string, Row>();
		if (value !== undefined) {
			const state = value as Partial<ViewState<Row>> | null;
			if (
				state?.version !== 1 ||
				!Array.isArray(state.primaryKey) ||
				state.primaryKey.length !== primaryKey.length ||
				primaryKey.some(
					(column, index) => state.primaryKey![index] !== column,
				) ||
				!Array.isArray(state.rows)
			) {
				throw new TableQueryError(
					`Incompatible checkpoint for materialized view ${name}`,
				);
			}
			for (const row of state.rows) {
				assertTableChange({ kind: "insert", row });
				put(next, row, false);
			}
		}
		rows = next;
	}
	const snapshot = () => structuredClone([...rows.values()]);
	stream.sinkTo({
		name: `Materialized View ${name}`,
		stateKey,
		deliveryGuarantee: "at-least-once",
		restoreState(context) {
			restore(context.restoredState.get(stateKey));
		},
		prepareCheckpoint(): ViewState<Row> {
			return { version: 1, primaryKey, rows: snapshot() };
		},
		commitCheckpoint(_barrier, state, context) {
			if (context.hasPendingCheckpointCommit) restore(state);
			return state;
		},
		async write(records, context) {
			for await (const { value } of records) {
				context.signal.throwIfAborted();
				assertTableChange(value);
				if (value.kind === "insert" || value.kind === "update-after") {
					put(rows, value.row, value.kind === "update-after");
				} else if (!rows.delete(rowKey(value.row))) {
					throw new TableQueryError(
						`Missing key for ${value.kind} in view ${name}`,
					);
				}
			}
			return rows.size;
		},
	});
	return {
		get size() {
			return rows.size;
		},
		lookup(...values) {
			return structuredClone(rows.get(token(values)));
		},
		snapshot,
	};
}
