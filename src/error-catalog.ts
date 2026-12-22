export { CheckpointStorageError } from "./stream/checkpoint-storage.js";
export type { CheckpointStorageErrorOptions } from "./stream/checkpoint-storage.js";

export { UnsupportedOperatorStateRedistributionError } from "./stream/managed-state.js";
export {
	CheckpointExpiredError,
	IncompleteIcebergSinkCheckpointHistoryError,
	InvalidCheckpointFileError,
	TableQueryError,
} from "./error-definitions.js";
export { ElasticsearchBulkSinkError } from "./stream/elasticsearch-sink.js";
