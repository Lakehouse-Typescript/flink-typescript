import { Kafka } from "kafkajs";
import { kafkaSink, kafkaSource } from "../src/index.js";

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

kafkaSink({
	createProducer: () => kafka.producer(),
	topic: "events",
	serialize: (value) => ({ value: JSON.stringify(value) }),
});
