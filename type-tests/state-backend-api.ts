import {
	type CheckpointOptions,
	FileCheckpointStorage,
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
	storage: new FileCheckpointStorage("./checkpoints"),
	checkpointTimeoutMs: 60_000,
	tolerableCheckpointFailures: 2,
};
environment.enableCheckpointing(checkpointOptions);
const invalidTimeout: CheckpointOptions = {
	intervalMs: 1,
	// @ts-expect-error The checkpoint timeout is a number of milliseconds.
	checkpointTimeoutMs: "1m",
};

void environment;
void snapshot;
void invalidTimeout;
