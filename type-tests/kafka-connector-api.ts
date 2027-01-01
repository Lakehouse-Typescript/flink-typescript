import { Kafka } from "kafkajs";
import {
	type KafkaBatch,
	type KafkaConsumerClient,
	type KafkaConsumerRunOptions,
	type KafkaEachBatchPayload,
	kafkaParallelSource,
	kafkaSink,
	kafkaSource,
} from "../src/index.js";

const kafka = new Kafka({ brokers: ["localhost:9092"] });

kafkaParallelSource({
	groupId: "parallel-type-contract",
	createAdmin: () => kafka.admin(),
	createConsumer: (_context, partitionAssigner) =>
		kafka.consumer({
			groupId: "parallel-type-contract",
			partitionAssigners: [partitionAssigner],
		}),
	topics: ["events"],
	deserialize: ({ message }) => message.value?.toString() ?? "",
});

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

// Consumers other than KafkaJS can report crashes and rebalances through `on`.
const customConsumer: KafkaConsumerClient = {
	connect() {},
	subscribe() {},
	run(options: KafkaConsumerRunOptions) {
		const forward = (payload: KafkaEachBatchPayload) => {
			const batch: KafkaBatch = payload.batch;
			void batch;
			return options.eachBatch(payload);
		};
		const autoCommit: false = options.autoCommit;
		void [forward, autoCommit];
	},
	commitOffsets() {},
	seek() {},
	stop() {},
	disconnect() {},
	on(eventName, listener) {
		if (eventName === "consumer.crash") {
			listener({ payload: { error: new Error(eventName), restart: false } });
		} else {
			const name: "consumer.group_join" = eventName;
			listener({ payload: {} });
			void name;
		}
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
