import {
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

void environment;
void snapshot;
