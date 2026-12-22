const coordinatorErrors = new Set([
	"GROUP_LOAD_IN_PROGRESS",
	"GROUP_COORDINATOR_NOT_AVAILABLE",
	"NOT_COORDINATOR_FOR_GROUP",
]);
const coordinatorRetries = 6;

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
	signal?: AbortSignal,
): Promise<Array<{ topic: string; partition: number; offset: string }>> {
	signal?.throwIfAborted();
	await admin.connect();
	try {
		signal?.throwIfAborted();
		const committed = restoring
			? []
			: await fetchCommittedOffsets(admin, groupId, topics, signal);
		const positions = new Map(
			committed.map(({ topic, partitions }) => [
				topic,
				new Map(partitions.map(({ partition, offset }) => [partition, offset])),
			]),
		);
		const offsets = [];
		for (const topic of topics) {
			signal?.throwIfAborted();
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

async function fetchCommittedOffsets(
	admin: KafkaOffsetAdmin,
	groupId: string,
	topics: readonly string[],
	signal?: AbortSignal,
): ReturnType<KafkaOffsetAdmin["fetchOffsets"]> {
	for (let retry = 0; ; retry++) {
		signal?.throwIfAborted();
		try {
			return await admin.fetchOffsets({ groupId, topics: [...topics] });
		} catch (error) {
			signal?.throwIfAborted();
			if (
				retry >= coordinatorRetries ||
				typeof error !== "object" ||
				error === null ||
				!("type" in error) ||
				typeof error.type !== "string" ||
				!coordinatorErrors.has(error.type)
			)
				throw error;
			await waitForCoordinator(100 * 2 ** retry, signal);
		}
	}
}

function waitForCoordinator(
	delayMs: number,
	signal?: AbortSignal,
): Promise<void> {
	signal?.throwIfAborted();
	return new Promise((resolve, reject) => {
		const timer = setTimeout(() => {
			signal?.removeEventListener("abort", abort);
			resolve();
		}, delayMs);
		const abort = () => {
			clearTimeout(timer);
			signal?.removeEventListener("abort", abort);
			reject(signal?.reason);
		};
		signal?.addEventListener("abort", abort, { once: true });
		if (signal?.aborted) abort();
	});
}

function parseOffset(offset: string): bigint {
	if (!/^-?\d+$/u.test(offset))
		throw new Error("Kafka metadata contains an invalid offset");
	return BigInt(offset);
}
