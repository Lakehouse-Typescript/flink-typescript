import {
	type CheckpointOptions,
	FileCheckpointStorage,
	type FileCheckpointStorageOptions,
	FileSpillStateBackend,
	StreamExecutionEnvironment,
	type StateBackend,
	type StateValueStorage,
} from "../src/index.js";

const backend: StateBackend = new FileSpillStateBackend({
	directory: "./state-spill",
});
const environment = new StreamExecutionEnvironment().setStateBackend(backend);
const storage: StateValueStorage = backend.createStateStorage({
	jobName: "state-api",
	executionId: "state-api-1",
	operatorId: 1,
	storeName: "keyed",
});
storage.write("key-token", "state-name", { count: 2 });
const snapshot: unknown = storage.read("key-token", "state-name");
storage.delete("key-token", "state-name");
backend.cleanupExecution?.("state-api-1");

const checkpointOptions: CheckpointOptions = {
	intervalMs: 1_000,
	storage: new FileCheckpointStorage("./checkpoints", {
		segmentLargeStates: true,
		streamSpillStates: true,
	} satisfies FileCheckpointStorageOptions),
	checkpointTimeoutMs: 60_000,
	tolerableCheckpointFailures: 2,
};
const invalidStorage = new FileCheckpointStorage("./checkpoints", {
	// @ts-expect-error Segmentation is enabled with a boolean.
	segmentLargeStates: "yes",
});
const invalidStreaming = new FileCheckpointStorage("./checkpoints", {
	// @ts-expect-error Spill streaming is enabled with a boolean.
	streamSpillStates: "yes",
});
environment.enableCheckpointing(checkpointOptions);
const invalidTimeout: CheckpointOptions = {
	intervalMs: 1,
	// @ts-expect-error The checkpoint timeout is a number of milliseconds.
	checkpointTimeoutMs: "1m",
};

void environment;
void snapshot;
void invalidTimeout;
void invalidStorage;
void invalidStreaming;

import {
	ListStateDescriptor,
	MapStateDescriptor,
	ValueStateDescriptor,
	type StateTtlConfig,
} from "../src/index.js";

const ttl: StateTtlConfig = {
	ttlMs: 60_000,
	updateOnRead: true,
	visibility: "never-return-expired",
};
const ttlValue: ValueStateDescriptor<number> = new ValueStateDescriptor<number>(
	"count",
).enableTimeToLive(ttl);
new ListStateDescriptor<string>("events").enableTimeToLive(ttl);
new MapStateDescriptor<string, number>("totals").enableTimeToLive(ttl);
// @ts-expect-error TTL is measured in milliseconds.
ttlValue.enableTimeToLive({ ttlMs: "1m" });
// @ts-expect-error Visibility must be a supported policy.
ttlValue.enableTimeToLive({ ttlMs: 1, visibility: "always" });
