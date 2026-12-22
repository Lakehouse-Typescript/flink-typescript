import assert from "node:assert/strict";
import test from "node:test";

import {
	ElasticsearchBulkSinkError,
	elasticsearchSink,
} from "../dist/stream/elasticsearch-sink.js";

function itemResults(count, status = 201) {
	return Array.from({ length: count }, () => ({ index: { status } }));
}

async function* values(records) {
	for (const value of records) yield { value, timestamp: undefined };
}

function sinkContext() {
	return { signal: new AbortController().signal };
}

test("Elasticsearch sink batches idempotent upserts and replays to the same IDs", async () => {
	const requests = [];
	const documents = new Map();
	const client = {
		async bulk(request) {
			requests.push(request);
			for (let index = 0; index < request.operations.length; index += 2) {
				const action = request.operations[index].index;
				const document = request.operations[index + 1];
				documents.set(`${action._index}/${action._id}`, document);
			}
			return {
				errors: false,
				items: itemResults(request.operations.length / 2),
			};
		},
	};
	const records = [
		{ id: "order-1", total: 12 },
		{ id: "order-2", total: 25 },
		{ id: "order-3", total: 37 },
	];
	const sink = elasticsearchSink({
		client,
		index: "orders",
		documentId: (record) => record.id,
		batchSize: 2,
		refresh: "wait_for",
	});
	const writer = sink.createWriter(sinkContext());

	assert.equal(sink.deliveryGuarantee, "at-least-once");
	assert.equal(sink.idempotent, true);
	assert.equal(await writer.write(values(records), sinkContext()), 3);
	assert.equal(await writer.write(values(records), sinkContext()), 3);
	assert.deepEqual(
		requests.map((request) => request.operations.length / 2),
		[2, 1, 2, 1],
	);
	assert.equal(requests[0].refresh, "wait_for");
	assert.deepEqual(requests[0].operations.slice(0, 2), [
		{ index: { _index: "orders", _id: "order-1" } },
		records[0],
	]);
	assert.equal(documents.size, 3);
	assert.deepEqual(documents.get("orders/order-3"), records[2]);
});

test("Elasticsearch sink reports partial bulk item failures", async () => {
	const sink = elasticsearchSink({
		client: {
			async bulk() {
				return {
					errors: true,
					items: [
						{ index: { status: 201 } },
						{
							index: {
								status: 429,
								error: {
									type: "es_rejected_execution_exception",
									reason: "write queue is full",
								},
							},
						},
					],
				};
			},
		},
		index: "orders",
		documentId: (record) => record.id,
		batchSize: 2,
	});
	const writer = sink.createWriter(sinkContext());

	await assert.rejects(
		writer.write(values([{ id: "order-1" }, { id: "order-2" }]), sinkContext()),
		(error) =>
			error instanceof ElasticsearchBulkSinkError &&
			error.failedItems === 1 &&
			error.firstFailure?.status === 429 &&
			error.message.includes("write queue is full"),
	);
});

test("Elasticsearch sink validates stable IDs and batch size", () => {
	assert.throws(
		() =>
			elasticsearchSink({
				client: {
					async bulk() {
						return { errors: false, items: [] };
					},
				},
				index: "orders",
				documentId: () => "order-1",
				batchSize: 0,
			}),
		/batchSize must be a positive safe integer/u,
	);

	const sink = elasticsearchSink({
		client: {
			async bulk() {
				return { errors: false, items: [] };
			},
		},
		index: "orders",
		documentId: () => "",
	});
	const writer = sink.createWriter(sinkContext());
	return assert.rejects(
		writer.write(values([{ id: "order-1" }]), sinkContext()),
		/documentId must return a non-empty string/u,
	);
});

test("Elasticsearch sink rejects incomplete bulk item responses", async () => {
	const sink = elasticsearchSink({
		client: {
			async bulk() {
				return { errors: false, items: [{ index: {} }] };
			},
		},
		index: "orders",
		documentId: (record) => record.id,
	});
	const writer = sink.createWriter(sinkContext());

	await assert.rejects(
		writer.write(values([{ id: "order-1" }]), sinkContext()),
		(error) =>
			error instanceof ElasticsearchBulkSinkError &&
			error.firstFailure?.reason === "bulk item response is missing a status",
	);
});
