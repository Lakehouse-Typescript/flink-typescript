import {
	CheckpointStorageError,
	type CheckpointStorageOperation,
} from "./stream/checkpoint-storage.js";

export { CheckpointStorageError } from "./stream/checkpoint-storage.js";
export type {
	CheckpointStorageErrorOptions,
	CheckpointStorageOperation,
	CheckpointStoragePhase,
} from "./stream/checkpoint-storage.js";

export { UnsupportedOperatorStateRedistributionError } from "./stream/managed-state.js";
export {
	CheckpointExpiredError,
	IncompleteIcebergSinkCheckpointHistoryError,
	InvalidCheckpointFileError,
	TableQueryError,
} from "./error-definitions.js";
export { ElasticsearchBulkSinkError } from "./stream/elasticsearch-sink.js";

/** Match a checkpoint failure and narrow the operation when supplied. */
export function isCheckpointStorageError<
	Operation extends CheckpointStorageOperation,
>(
	error: unknown,
	operation: Operation,
	...others: Operation[]
): error is CheckpointStorageError & { readonly operation: Operation };
export function isCheckpointStorageError(
	error: unknown,
	...operations: CheckpointStorageOperation[]
): error is CheckpointStorageError;
export function isCheckpointStorageError(
	error: unknown,
	...operations: CheckpointStorageOperation[]
): error is CheckpointStorageError {
	return (
		error instanceof CheckpointStorageError &&
		(operations.length === 0 || operations.includes(error.operation))
	);
}
