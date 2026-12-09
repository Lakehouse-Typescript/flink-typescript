// Smoke tests of the `flink-typescript/iceberg` and `flink-typescript/worker`
// entry points: each import resolves, and their functions take and return
// the root entry point's stream types.
import {
	icebergAppendSink,
	icebergTableSource,
	type IcebergCheckpointedAppendOptions,
} from "../src/iceberg/index.js";
import {
	type DataStream,
	type DataStreamSink,
	StreamExecutionEnvironment,
	type StreamExecutionResult,
} from "../src/index.js";
import {
	type RunningRemoteWorkerGroup,
	type RunningWorkerGroup,
	scheduleExecutionPlan,
	startRemoteWorkerGroup,
	type StreamTaskSchedule,
	submitWorkerGroup,
	type WorkerGroupExecutionResult,
	type WorkerRuntimeContext,
} from "../src/worker.js";

type Equal<A, B> =
	(<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
		? true
		: false;
function expectType<T extends true>(_value?: T): void {}

type Row = { readonly id: number; readonly name: string };
type Receipt = { readonly snapshotId: bigint };

// Iceberg: a table source yields the table's rows, and an append sink's
// value is the result of the table's append().
const environment = new StreamExecutionEnvironment();
const rows = environment.fromSource(
	icebergTableSource({
		async *scan() {
			yield { id: 1, name: "a" } satisfies Row;
		},
	}),
);
expectType<Equal<typeof rows, DataStream<{ id: number; name: string }>>>();
const appended = rows.sinkTo(
	icebergAppendSink({
		async append(appendedRows): Promise<Receipt> {
			for await (const row of appendedRows) void row.id;
			return { snapshotId: 1n };
		},
	}),
);
expectType<
	Equal<typeof appended, DataStreamSink<{ id: number; name: string }, Receipt>>
>();
declare const result: StreamExecutionResult;
const receipt = appended.valueFrom(result);
expectType<Equal<typeof receipt, Receipt>>();
const checkpointedOptions: IcebergCheckpointedAppendOptions<{
	readonly signal?: AbortSignal;
	readonly snapshotSummary?: Readonly<Record<string, string>>;
}> = { jobId: "job", sinkId: "sink" };
void checkpointedOptions;

// Worker: schedules come from the root entry point's execution plans, and
// worker groups resolve with each worker's StreamExecutionResult.
const workers = [{ id: "local", slots: 2 }] as const;
const schedule = scheduleExecutionPlan(environment.executionPlan(), workers);
expectType<Equal<typeof schedule, StreamTaskSchedule>>();
const group = submitWorkerGroup(new URL("./job.mjs", import.meta.url), workers);
expectType<Equal<typeof group, RunningWorkerGroup>>();
expectType<
	Equal<typeof group.completion, Promise<WorkerGroupExecutionResult>>
>();
const groupResults: readonly StreamExecutionResult[] = (
	await group.completion
).workers.map((worker) => worker.result);
void groupResults;
const relay = startRemoteWorkerGroup(workers, { port: 0 });
expectType<Equal<typeof relay, Promise<RunningRemoteWorkerGroup>>>();
const workerIndex = (runtime: WorkerRuntimeContext): number =>
	runtime.workerIndex;
void workerIndex;
