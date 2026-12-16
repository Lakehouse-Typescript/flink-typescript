import assert from "node:assert/strict";
import test from "node:test";
import { initializeKafkaOffsets } from "../dist/stream/kafka-offset-initializer.js";

function admin(bounds, committed = []) {
	const calls = [];
	return {
		calls,
		async connect() {
			calls.push("connect");
		},
		async disconnect() {
			calls.push("disconnect");
		},
		async fetchOffsets(options) {
			calls.push(options);
			return committed;
		},
		async fetchTopicOffsets(topic) {
			calls.push(topic);
			return bounds;
		},
	};
}

test("Kafka initial offsets preserve committed, earliest, and latest positions", async () => {
	const bounds = [
		{ partition: 0, low: "3", high: "9007199254740999" },
		{ partition: 1, low: "4", high: "10" },
		{ partition: 2, low: "5", high: "12" },
		{ partition: 3, low: "0", high: "8" },
	];
	const client = admin(bounds, [
		{
			topic: "orders",
			partitions: [
				{ partition: 0, offset: "9007199254740998" },
				{ partition: 1, offset: "-1" },
				{ partition: 2, offset: "2" },
			],
		},
	]);
	assert.deepEqual(
		await initializeKafkaOffsets(
			client,
			"group",
			["orders"],
			false,
			false,
			(_, p) => p !== 3,
		),
		[
			{ topic: "orders", partition: 0, offset: "9007199254740998" },
			{ topic: "orders", partition: 1, offset: "10" },
			{ topic: "orders", partition: 2, offset: "12" },
		],
	);
	assert.deepEqual(client.calls, [
		"connect",
		{ groupId: "group", topics: ["orders"] },
		"orders",
		"disconnect",
	]);
	for (const restoring of [false, true]) {
		const fresh = admin(bounds);
		const offsets = await initializeKafkaOffsets(
			fresh,
			"group",
			["orders"],
			!restoring,
			restoring,
			() => true,
		);
		assert.deepEqual(
			offsets.map((o) => o.offset),
			bounds.map((b) => b.low),
		);
		if (restoring)
			assert.deepEqual(fresh.calls, ["connect", "orders", "disconnect"]);
	}
});

test("Kafka initial offset resolution closes the admin on invalid metadata", async () => {
	for (const bounds of [
		[{ partition: -1, low: "0", high: "1" }],
		[{ partition: 0, low: "2", high: "1" }],
		[{ partition: 0, low: "bad", high: "1" }],
	]) {
		const client = admin(bounds);
		await assert.rejects(
			initializeKafkaOffsets(
				client,
				"group",
				["orders"],
				true,
				true,
				() => true,
			),
			/Kafka/u,
		);
		assert.equal(client.calls.at(-1), "disconnect");
	}
});
