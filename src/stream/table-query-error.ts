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
