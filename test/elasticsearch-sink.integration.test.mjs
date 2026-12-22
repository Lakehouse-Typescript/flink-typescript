import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

import {
	elasticsearchSink,
	StreamExecutionEnvironment,
} from "../dist/index.js";

const defaultElasticsearchRoot = resolve(
	dirname(fileURLToPath(import.meta.url)),
	"../../elasticsearch-typescript",
);
const elasticsearchRoot = resolve(
	process.env.ELASTICSEARCH_TS_ROOT ?? defaultElasticsearchRoot,
);
const elasticsearchEntry = join(elasticsearchRoot, "dist/index.js");

test("Elasticsearch sink replays idempotent upserts against the real server", {
	skip: existsSync(elasticsearchEntry)
		? false
		: `build elasticsearch-typescript at ${elasticsearchEntry} to run this integration test`,
	timeout: 30_000,
}, async () => {
	const { listenElasticsearchServer } = await import(
		pathToFileURL(elasticsearchEntry).href
	);
	const dataPath = await mkdtemp(join(tmpdir(), "flink-elasticsearch-sink-"));
	const server = await listenElasticsearchServer({
		dataPath,
		host: "127.0.0.1",
		port: 0,
		transportHost: "127.0.0.1",
		transportPort: 0,
		securityEnabled: false,
		httpTls: false,
		transportTls: false,
	});
	try {
		const address = server.address();
		assert.ok(address && typeof address !== "string");
		const baseUrl = `http://127.0.0.1:${address.port}`;
		const requests = [];
		const client = {
			async bulk(request) {
				requests.push(request);
				const response = await fetch(`${baseUrl}/_bulk?refresh=wait_for`, {
					method: "POST",
					headers: { "content-type": "application/x-ndjson" },
					body: `${request.operations.map((operation) => JSON.stringify(operation)).join("\n")}\n`,
				});
				const body = await response.json();
				assert.equal(response.status, 200);
				return body;
			},
		};
		const sink = elasticsearchSink({
			client,
			index: "flink-integration",
			documentId: (record) => record.id,
			batchSize: 2,
			refresh: "wait_for",
		});
		const records = [
			{ id: "account-a", total: 37 },
			{ id: "account-b", total: 52 },
		];
		const run = async () => {
			const environment = new StreamExecutionEnvironment();
			environment
				.fromElements(...records)
				.sinkTo(sink, "Elasticsearch upserts");
			await environment.execute("elasticsearch-sink-integration");
		};

		assert.equal(sink.deliveryGuarantee, "at-least-once");
		assert.equal(sink.idempotent, true);
		await run();
		await run();
		assert.equal(requests.length, 2);
		assert.deepEqual(
			requests.map((request) => request.operations.length / 2),
			[2, 2],
		);

		const search = await fetch(`${baseUrl}/flink-integration/_search?size=10`);
		assert.equal(search.status, 200);
		const body = await search.json();
		const hits = body.hits.hits;
		assert.equal(hits.length, records.length);
		assert.deepEqual(
			new Map(hits.map((hit) => [hit._id, hit._source.total])),
			new Map(records.map((record) => [record.id, record.total])),
		);
	} finally {
		await new Promise((resolve, reject) => {
			server.close((error) => (error ? reject(error) : resolve()));
		});
		await rm(dataPath, { recursive: true, force: true });
	}
});
