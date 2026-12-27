/** A checkpoint that did not complete within `checkpointTimeoutMs`. */
export class CheckpointExpiredError extends Error {
	/** Create the error; the message names the checkpoint and the timeout. */
	constructor(
		/** ID of the checkpoint that expired. */
		readonly checkpointId: bigint,
		/** The checkpoint timeout in milliseconds. */
		readonly timeoutMs: number,
	) {
		super(
			`Checkpoint ${checkpointId} expired before completing within ${timeoutMs} ms`,
		);
		this.name = "CheckpointExpiredError";
	}
}

/**
 * Thrown when a branch's retained ancestry ends at an expired snapshot
 * before it shows any progress of a sink, so the sink cannot tell what it
 * published before. Restore the matching job checkpoint, or set
 * `allowFreshStartWithIncompleteHistory` to start a new sink identity.
 */
export class IncompleteIcebergSinkCheckpointHistoryError extends Error {
	/** Create the error for the sink with these job and sink IDs. */
	constructor(
		readonly jobId: string,
		readonly sinkId: string,
	) {
		super(
			`Iceberg checkpoint history for job ${jobId} and sink ${sinkId} ` +
				"is incomplete; restore a matching graph checkpoint or mark a new " +
				"sink identity as a fresh start",
		);
		this.name = "IncompleteIcebergSinkCheckpointHistoryError";
	}
}

/**
 * A stored checkpoint file that cannot be read or fails validation. `cause`
 * holds the underlying error when there is one, such as a failed read or
 * deserialization. A failed check, such as a chunk whose digest does not
 * match, can leave `cause` undefined.
 */
export class InvalidCheckpointFileError extends Error {
	/** Create the error; the message names the job. */
	constructor(
		/** Name of the job whose checkpoint could not be loaded. */
		readonly jobName: string,
		cause?: unknown,
	) {
		super(`Invalid checkpoint file for job ${jobName}`, { cause });
		this.name = "InvalidCheckpointFileError";
	}
}

/** An error in a SQL query or its evaluation. */
export class TableQueryError extends Error {
	/** The optional position is a zero-based character offset in the query. */
	constructor(
		message: string,
		readonly position?: number,
	) {
		super(
			position === undefined ? message : `${message} at position ${position}`,
		);
		this.name = "TableQueryError";
	}
}
