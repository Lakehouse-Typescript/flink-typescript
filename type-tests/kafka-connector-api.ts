import { Kafka } from "kafkajs";
import {
	type KafkaConsumerClient,
	kafkaSink,
	kafkaSource,
} from "../src/index.js";

const kafka = new Kafka({ brokers: ["localhost:9092"] });

kafkaSource({
	createConsumer: () => kafka.consumer({ groupId: "type-contract" }),
	topics: ["events"],
	deserialize: ({ message }) => message.value?.toString() ?? "",
});

kafkaSource({
	createConsumer: () => kafka.consumer({ groupId: "type-contract" }),
	topics: ["events"],
	deserialize: ({ message }) => message.value?.toString() ?? "",
	onCommitError(error, { checkpointId, offsets }) {
		const id: bigint = checkpointId;
		const partitions: readonly number[] = offsets.map(
			(offset) => offset.partition,
		);
		void [error, id, partitions];
	},
});

// Consumers other than KafkaJS can report crashes through `on`.
const customConsumer: KafkaConsumerClient = {
	connect() {},
	subscribe() {},
	run() {},
	commitOffsets() {},
	seek() {},
	stop() {},
	disconnect() {},
	on(eventName, listener) {
		const name: "consumer.crash" = eventName;
		listener({ payload: { error: new Error(name), restart: false } });
		return () => {};
	},
};
kafkaSource({
	createConsumer: () => customConsumer,
	topics: ["events"],
	deserialize: ({ message }) => String(message.value),
});

kafkaSink({
	createProducer: () => kafka.producer(),
	topic: "events",
	serialize: (value) => ({ value: JSON.stringify(value) }),
});
