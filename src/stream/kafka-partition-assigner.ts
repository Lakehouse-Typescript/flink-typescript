import { validateParallelism } from "./local-exchange.js";

/** KafkaJS partition assigner supplied to a parallel Kafka source's consumer factory. */
export type KafkaPartitionAssigner = (config: {
	readonly cluster: {
		findTopicPartitionMetadata(
			topic: string,
		): readonly { partitionId: number }[];
	};
}) => {
	readonly name: string;
	readonly version: number;
	assign(group: {
		readonly members: readonly { memberId: string; memberMetadata: Buffer }[];
		readonly topics: readonly string[];
	}): Promise<Array<{ memberId: string; memberAssignment: Buffer }>>;
	protocol(subscription: { readonly topics: readonly string[] }): {
		name: string;
		metadata: Buffer;
	};
};

export const KAFKA_PARTITION_PROTOCOL = "FlinkTypeScriptPartitionAssignment";

/** Matches Flink's KafkaSourceEnumerator topic-based round-robin assignment. */
export function kafkaPartitionOwner(
	topic: string,
	partition: number,
	parallelism: number,
): number {
	let hash = 0;
	for (let index = 0; index < topic.length; index++)
		hash = (Math.imul(hash, 31) + topic.charCodeAt(index)) | 0;
	const start = (Math.imul(hash, 31) & 0x7fffffff) % parallelism;
	return (start + partition) % parallelism;
}

/** Each partition stays with its subtask index until the source is rescaled. */
export async function loadKafkaPartitionAssigner(
	index: number,
	parallelism: number,
): Promise<KafkaPartitionAssigner> {
	validateParallelism(parallelism);
	if (!Number.isSafeInteger(index) || index < 0 || index >= parallelism)
		throw new RangeError("Kafka source subtask index is out of range");
	const { AssignerProtocol } = await import("kafkajs");
	const { MemberMetadata, MemberAssignment } = AssignerProtocol;
	return ({ cluster }) => ({
		name: KAFKA_PARTITION_PROTOCOL,
		version: 0,
		protocol({ topics }) {
			return {
				name: KAFKA_PARTITION_PROTOCOL,
				metadata: MemberMetadata.encode({
					version: 0,
					topics: [...topics],
					userData: Buffer.from(JSON.stringify({ index, parallelism })),
				}),
			};
		},
		async assign({ members, topics }) {
			const owners = new Map<number, string>();
			for (const member of members) {
				const metadata = MemberMetadata.decode(member.memberMetadata);
				if (!metadata?.userData)
					throw new Error("Kafka group member has no source subtask metadata");
				const owner = readKafkaOwner(metadata.userData);
				if (owner.parallelism !== parallelism || owners.has(owner.index))
					throw new Error("Kafka group has conflicting source subtasks");
				if (
					topics.some((topic) => !metadata.topics.includes(topic)) ||
					metadata.topics.some((topic) => !topics.includes(topic))
				)
					throw new Error(
						"Kafka group members must subscribe to the same topics",
					);
				owners.set(owner.index, member.memberId);
			}
			const assignments = new Map(
				members.map(({ memberId }) => [
					memberId,
					Object.create(null) as Record<string, number[]>,
				]),
			);
			for (const topic of topics) {
				for (const { partitionId } of cluster.findTopicPartitionMetadata(
					topic,
				)) {
					if (!Number.isSafeInteger(partitionId) || partitionId < 0)
						throw new Error("Kafka metadata contains an invalid partition");
					const member = owners.get(
						kafkaPartitionOwner(topic, partitionId, parallelism),
					);
					if (!member) continue;
					const assignment = assignments.get(member)!;
					assignment[topic] ??= [];
					assignment[topic].push(partitionId);
				}
			}
			return members.map(({ memberId }) => ({
				memberId,
				memberAssignment: MemberAssignment.encode({
					version: 0,
					assignment: assignments.get(memberId)!,
					userData: Buffer.alloc(0),
				}),
			}));
		},
	});
}

function readKafkaOwner(data: Buffer): { index: number; parallelism: number } {
	const owner: unknown = JSON.parse(data.toString("utf8"));
	if (
		!owner ||
		typeof owner !== "object" ||
		!("index" in owner) ||
		!("parallelism" in owner) ||
		typeof owner.index !== "number" ||
		typeof owner.parallelism !== "number" ||
		!Number.isSafeInteger(owner.index) ||
		!Number.isSafeInteger(owner.parallelism) ||
		owner.index < 0 ||
		owner.index >= owner.parallelism
	)
		throw new Error("Kafka group member has invalid source subtask metadata");
	validateParallelism(owner.parallelism);
	return { index: owner.index, parallelism: owner.parallelism };
}
