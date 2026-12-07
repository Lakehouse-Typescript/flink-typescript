import { Kafka } from "kafkajs";
import { kafkaSink, kafkaSource } from "../src/index.js";

const kafka = new Kafka({ brokers: ["localhost:9092"] });

kafkaSource({
	createConsumer: () => kafka.consumer({ groupId: "type-contract" }),
	topics: ["events"],
	deserialize: ({ message }) => message.value?.toString() ?? "",
});

kafkaSink({
	createProducer: () => kafka.producer(),
	topic: "events",
	serialize: (value) => ({ value: JSON.stringify(value) }),
});
