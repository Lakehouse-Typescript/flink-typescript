import type { SinkContext, StreamSinkFactory } from "./types.js";

export interface ElasticsearchBulkIndexOperation {
	index: {
		_index: string;
		_id: string;
	};
}

export type ElasticsearchBulkOperation<T extends object> =
	| ElasticsearchBulkIndexOperation
	| T;

/** A bulk client with the `bulk({ operations })` shape used by the JS client. */
export interface ElasticsearchBulkClient<T extends object> {
	bulk(request: {
		operations: ElasticsearchBulkOperation<T>[];
		refresh?: boolean | "wait_for";
	}): Promise<unknown>;
	close?(): Promise<void>;
}

export interface ElasticsearchSinkOptions<T extends object> {
	client: ElasticsearchBulkClient<T>;
	index: string;
	documentId(value: T, context: SinkContext): string | Promise<string>;
	batchSize?: number;
	refresh?: boolean | "wait_for";
	name?: string;
}

/**
 * A bulk sink that declares at-least-once transport with idempotent upserts.
 * Every record must resolve to a stable document ID so replay overwrites the
 * same document.
 */
export interface ElasticsearchSink<T extends object>
	extends StreamSinkFactory<T, number> {
	readonly deliveryGuarantee: "at-least-once";
	readonly idempotent: true;
}

/** The first failed item reported by an Elasticsearch bulk response. */
export interface ElasticsearchBulkItemFailure {
	readonly item: number;
	readonly status?: number;
	readonly reason: string;
}

export class ElasticsearchBulkSinkError extends Error {
	readonly failedItems: number;
	readonly batchSize: number;
	readonly firstFailure?: ElasticsearchBulkItemFailure;

	constructor(
		failedItems: number,
		batchSize: number,
		firstFailure?: ElasticsearchBulkItemFailure,
	) {
		super(
			firstFailure
				? `Elasticsearch bulk indexing failed for ${failedItems} of ${batchSize} items; item ${firstFailure.item} returned ${firstFailure.status ?? "an error"}: ${firstFailure.reason}`
				: `Elasticsearch bulk indexing failed for ${failedItems} of ${batchSize} items`,
		);
		this.name = "ElasticsearchBulkSinkError";
		this.failedItems = failedItems;
		this.batchSize = batchSize;
		if (firstFailure) this.firstFailure = firstFailure;
	}
}

/**
 * Writes stream records with Elasticsearch bulk `index` actions. A stable
 * `documentId` makes replay replace the same document after a restart.
 */
export function elasticsearchSink<T extends object>(
	options: ElasticsearchSinkOptions<T>,
): ElasticsearchSink<T> {
	if (options.index.trim().length === 0) {
		throw new RangeError("Elasticsearch sink index must not be empty");
	}
	const batchSize = options.batchSize ?? 500;
	if (!Number.isSafeInteger(batchSize) || batchSize < 1) {
		throw new RangeError(
			"Elasticsearch sink batchSize must be a positive safe integer",
		);
	}

	return {
		name: options.name ?? `Elasticsearch ${options.index} Sink`,
		deliveryGuarantee: "at-least-once",
		idempotent: true,
		createWriter() {
			let pending = 0;
			let operations: ElasticsearchBulkOperation<T>[] = [];

			const flush = async (): Promise<void> => {
				if (pending === 0) return;
				const batch = operations;
				const expectedItems = pending;
				operations = [];
				pending = 0;
				const response = await options.client.bulk({
					operations: batch,
					...(options.refresh === undefined
						? {}
						: { refresh: options.refresh }),
				});
				assertSuccessfulBulkResponse(response, expectedItems);
			};

			return {
				// A checkpoint completes only after the records before its
				// barrier are indexed, so a restart from it loses none.
				async prepareCheckpoint() {
					await flush();
				},
				async write(records, context) {
					let count = 0;
					for await (const record of records) {
						context.signal.throwIfAborted();
						const documentId = await options.documentId(record.value, context);
						if (typeof documentId !== "string" || documentId.length === 0) {
							throw new TypeError(
								"Elasticsearch sink documentId must return a non-empty string",
							);
						}
						operations.push(
							{ index: { _index: options.index, _id: documentId } },
							record.value,
						);
						pending += 1;
						count += 1;
						if (pending === batchSize) await flush();
					}

					await flush();
					return count;
				},
			};
		},
	};
}

function assertSuccessfulBulkResponse(
	response: unknown,
	expectedItems: number,
): void {
	const outer = asRecord(response);
	const body = asRecord(outer?.body) ?? outer;
	if (!body || typeof body.errors !== "boolean" || !Array.isArray(body.items)) {
		throw new Error(
			"Elasticsearch bulk client returned an incomplete response",
		);
	}
	if (body.items.length !== expectedItems) {
		throw new Error(
			`Elasticsearch bulk client returned ${body.items.length} items for ${expectedItems} documents`,
		);
	}

	const failures = body.items.flatMap((rawItem, itemIndex) => {
		const item = asRecord(rawItem);
		const operation = item
			? Object.values(item)
					.map(asRecord)
					.find((value) => value !== undefined)
			: undefined;
		if (!operation) {
			return [{ item: itemIndex, reason: "bulk item response is incomplete" }];
		}
		const status =
			typeof operation.status === "number" ? operation.status : undefined;
		if (operation.error === undefined && status !== undefined && status < 300) {
			return [];
		}
		return [
			{
				item: itemIndex,
				...(status === undefined ? {} : { status }),
				reason:
					operation.error === undefined
						? status === undefined
							? "bulk item response is missing a status"
							: `HTTP status ${status}`
						: describeError(operation.error),
			},
		];
	});
	if (failures.length > 0 || body.errors) {
		throw new ElasticsearchBulkSinkError(
			failures.length || 1,
			expectedItems,
			failures[0],
		);
	}
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

function describeError(error: unknown): string {
	const record = asRecord(error);
	const reason = record?.reason;
	if (typeof reason === "string") return reason;
	try {
		return JSON.stringify(error) ?? String(error);
	} catch {
		return String(error);
	}
}
