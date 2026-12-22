import assert from "node:assert/strict";
import test from "node:test";
import { icebergCheckpointedAppendSink } from "../dist/iceberg/index.js";
import {
	collectSink,
	elasticsearchSink,
	kafkaSink,
	StreamExecutionEnvironment,
} from "../dist/index.js";

test("built-in sinks declare their delivery capabilities", () => {
	assert.equal(collectSink().deliveryGuarantee, "at-least-once");
	assert.equal(
		kafkaSink({
			createProducer: () => ({
				connect: async () => {},
				disconnect: async () => {},
				send: async () => {},
			}),
			topic: "orders",
			serialize: () => ({ value: "{}" }),
		}).deliveryGuarantee,
		"at-least-once",
	);
	assert.equal(
		elasticsearchSink({
			client: { bulk: async () => ({ errors: false, items: [] }) },
			index: "orders",
			documentId: () => "order-1",
		}).deliveryGuarantee,
		"at-least-once",
	);
	assert.equal(
		icebergCheckpointedAppendSink({}, { jobId: "job", sinkId: "orders" })
			.deliveryGuarantee,
		"exactly-once",
	);
});

test("sink plans expose declared and requested delivery guarantees", async () => {
	const environment = new StreamExecutionEnvironment();
	const sink = environment.fromElements(1, 2).sinkTo(collectSink(), {
		name: "collected records",
		deliveryGuarantee: "at-least-once",
	});

	assert.deepEqual(environment.executionPlan().sinks, [
		{
			id: sink.id,
			name: "collected records",
			input: sink.nodeId,
			parallelism: 1,
			deliveryGuarantee: "at-least-once",
			requestedDeliveryGuarantee: "at-least-once",
		},
	]);

	const result = await environment.execute("declared-delivery");
	assert.equal(sink.valueFrom(result).length, 2);
});

test("parallel sink factories expose their shared delivery capability", () => {
	const environment = new StreamExecutionEnvironment();
	const sink = environment
		.fromElements(1)
		.keyBy((value) => value)
		.sinkTo(
			{
				deliveryGuarantee: "at-least-once",
				createWriter() {
					return {
						async write(records) {
							for await (const _record of records) {
							}
						},
					};
				},
			},
			{ deliveryGuarantee: "at-least-once" },
		);

	assert.equal(
		environment.executionPlan().sinks[0]?.deliveryGuarantee,
		"at-least-once",
	);
	assert.equal(
		environment.executionPlan().sinks[0]?.requestedDeliveryGuarantee,
		"at-least-once",
	);
	assert.equal(sink.name, "Keyed Sink");
});

test("an unsupported delivery request fails before opening a source", async () => {
	let sourceOpens = 0;
	const environment = new StreamExecutionEnvironment();
	environment
		.fromSource(() => {
			sourceOpens += 1;
			return [1];
		}, "deferred source")
		.sinkTo(
			{
				async write(records) {
					for await (const _record of records) {
					}
				},
			},
			{ deliveryGuarantee: "at-least-once" },
		);

	await assert.rejects(
		environment.execute("unsupported-delivery"),
		/Sink Sink does not declare support for the requested at-least-once delivery guarantee/u,
	);
	assert.equal(sourceOpens, 0);
});

test("exactly-once requests require checkpointing and commit with it", async () => {
	let sourceOpens = 0;
	const unsupported = new StreamExecutionEnvironment();
	unsupported
		.fromSource(() => {
			sourceOpens += 1;
			return [1];
		}, "deferred source")
		.sinkTo(
			{
				deliveryGuarantee: "exactly-once",
				async write(records) {
					for await (const _record of records) {
					}
				},
			},
			{ deliveryGuarantee: "exactly-once" },
		);
	await assert.rejects(
		unsupported.execute("missing-checkpoints"),
		/requires checkpointing for the requested exactly-once delivery guarantee/u,
	);
	assert.equal(sourceOpens, 0);

	const committed = [];
	const checkpointed = new StreamExecutionEnvironment().enableCheckpointing(
		60_000,
	);
	checkpointed.fromElements(1, 2).sinkTo(
		{
			deliveryGuarantee: "exactly-once",
			async write(records) {
				for await (const _record of records) {
				}
			},
			prepareCheckpoint(barrier) {
				return { checkpointId: barrier.checkpointId };
			},
			commitCheckpoint(barrier, committable) {
				assert.equal(committable.checkpointId, barrier.checkpointId);
				committed.push(barrier.checkpointId);
			},
		},
		{ deliveryGuarantee: "exactly-once" },
	);

	await checkpointed.execute("checkpointed-exactly-once");
	assert.equal(committed.length, 1);
	assert.ok(committed[0] > 0n);
});
