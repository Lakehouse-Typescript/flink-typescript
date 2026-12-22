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

async function flushPromises() {
	for (let i = 0; i < 12; i++) await Promise.resolve();
}

test("Kafka initial offsets retry coordinator changes before resolving", async (t) => {
	t.mock.timers.enable({ apis: ["setTimeout"] });
	const client = admin([{ partition: 0, low: "0", high: "10" }]);
	const errors = [
		"GROUP_LOAD_IN_PROGRESS",
		"GROUP_COORDINATOR_NOT_AVAILABLE",
		"NOT_COORDINATOR_FOR_GROUP",
	];
	let attempts = 0;
	client.fetchOffsets = async () => {
		const type = errors[attempts++];
		if (type) throw Object.assign(new Error(type), { type });
		return [{ topic: "orders", partitions: [{ partition: 0, offset: "4" }] }];
	};
	const result = initializeKafkaOffsets(
		client,
		"group",
		["orders"],
		false,
		false,
		() => true,
	);
	await flushPromises();
	assert.equal(attempts, 1);
	for (const [delay, expected] of [
		[100, 2],
		[200, 3],
		[400, 4],
	]) {
		t.mock.timers.tick(delay - 1);
		await flushPromises();
		assert.equal(attempts, expected - 1);
		t.mock.timers.tick(1);
		await flushPromises();
		assert.equal(attempts, expected);
	}
	assert.deepEqual(await result, [
		{ topic: "orders", partition: 0, offset: "4" },
	]);
	assert.equal(client.calls.at(-1), "disconnect");
});

test("Kafka initial offsets stop retrying after the limit or a permanent error", async (t) => {
	t.mock.timers.enable({ apis: ["setTimeout"] });
	for (const type of [
		"NOT_COORDINATOR_FOR_GROUP",
		"GROUP_AUTHORIZATION_FAILED",
	]) {
		const client = admin([]);
		const error = Object.assign(new Error(type), { type });
		let attempts = 0;
		client.fetchOffsets = async () => {
			attempts++;
			throw error;
		};
		const result = initializeKafkaOffsets(
			client,
			"group",
			["orders"],
			false,
			false,
			() => true,
		);
		const rejected = assert.rejects(result, (actual) => actual === error);
		await flushPromises();
		if (type === "NOT_COORDINATOR_FOR_GROUP") {
			for (const delay of [100, 200, 400, 800, 1600, 3200]) {
				t.mock.timers.tick(delay);
				await flushPromises();
			}
		}
		await rejected;
		assert.equal(attempts, type === "NOT_COORDINATOR_FOR_GROUP" ? 7 : 1);
		assert.equal(client.calls.at(-1), "disconnect");
	}
});

test("Kafka initial offset retries stop on cancellation", async (t) => {
	t.mock.timers.enable({ apis: ["setTimeout"] });
	const client = admin([]);
	const controller = new AbortController();
	const reason = new Error("stop startup");
	let attempts = 0;
	client.fetchOffsets = async () => {
		attempts++;
		throw Object.assign(new Error("loading"), {
			type: "GROUP_LOAD_IN_PROGRESS",
		});
	};
	const result = initializeKafkaOffsets(
		client,
		"group",
		["orders"],
		false,
		false,
		() => true,
		controller.signal,
	);
	const rejected = assert.rejects(result, (actual) => actual === reason);
	await flushPromises();
	controller.abort(reason);
	await rejected;
	t.mock.timers.tick(10_000);
	await flushPromises();
	assert.equal(attempts, 1);
	assert.equal(client.calls.at(-1), "disconnect");
});
