/** KafkaJS admin operations used to resolve a parallel source's starting offsets. */
export interface KafkaOffsetAdmin {
	connect(): void | Promise<void>;
	disconnect(): void | Promise<void>;
	fetchOffsets(options: { groupId: string; topics: string[] }): Promise<
		Array<{
			topic: string;
			partitions: Array<{ partition: number; offset: string }>;
		}>
	>;
	fetchTopicOffsets(topic: string): Promise<
		Array<{
			partition: number;
			high: string;
			low: string;
		}>
	>;
}

/** Resolve concrete positions before a reader starts, including idle partitions. */
export async function initializeKafkaOffsets(
	admin: KafkaOffsetAdmin,
	groupId: string,
	topics: readonly string[],
	fromBeginning: boolean | undefined,
	restoring: boolean,
	owns: (topic: string, partition: number) => boolean,
): Promise<Array<{ topic: string; partition: number; offset: string }>> {
	await admin.connect();
	try {
		const committed = restoring
			? []
			: await admin.fetchOffsets({ groupId, topics: [...topics] });
		const positions = new Map(
			committed.map(({ topic, partitions }) => [
				topic,
				new Map(partitions.map(({ partition, offset }) => [partition, offset])),
			]),
		);
		const offsets = [];
		for (const topic of topics) {
			const partitions = await admin.fetchTopicOffsets(topic);
			for (const { partition, low, high } of partitions) {
				if (!Number.isSafeInteger(partition) || partition < 0)
					throw new Error("Kafka metadata contains an invalid partition");
				if (!owns(topic, partition)) continue;
				const lower = parseOffset(low);
				const upper = parseOffset(high);
				if (lower < 0n || lower > upper)
					throw new Error("Kafka partition has invalid offset bounds");
				const saved = positions.get(topic)?.get(partition);
				const position = saved === undefined ? -1n : parseOffset(saved);
				const offset =
					position >= lower && position <= upper
						? position
						: restoring || fromBeginning
							? lower
							: upper;
				offsets.push({ topic, partition, offset: offset.toString() });
			}
		}
		return offsets;
	} finally {
		await admin.disconnect();
	}
}

function parseOffset(offset: string): bigint {
	if (!/^-?\d+$/u.test(offset))
		throw new Error("Kafka metadata contains an invalid offset");
	return BigInt(offset);
}
