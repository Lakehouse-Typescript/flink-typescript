import { pathToFileURL } from "node:url";
import { serialize } from "node:v8";
import { Worker } from "node:worker_threads";
import type {
	RunningStreamJob,
	StreamExecutionEnvironment,
} from "./execution-environment.js";
import { WorkerExchangeClient } from "./worker-exchange.js";
import type {
	WorkerExchangeMessage,
	WorkerRuntimeContext,
} from "./worker-exchange.js";
import type { StreamTaskSchedule } from "./worker-scheduler.js";
import type { StreamCheckpointSnapshot } from "./checkpoint-storage.js";
import type { TransferredCheckpointState } from "./checkpoint-stream-spool.js";
import {
	WorkerCheckpointClient,
	isWorkerCheckpointMessage,
} from "./worker-checkpoint.js";
import {
	describeWorkerError,
	WORKER_SETTINGS_ENV,
	type WorkerProcessSettings,
} from "./worker-protocol.js";

type JobModuleExports = {
	readonly createStreamExecutionEnvironment?: (
		workerRuntime: WorkerRuntimeContext,
	) => unknown;
	readonly default?: unknown;
};

type WorkerControlMessage =
	| { readonly type: "cancel"; readonly reason: string }
	| {
			readonly type: "savepoint";
			readonly requestId: string;
			readonly path: string;
	  };

type WorkerScheduleMessage = {
	readonly type: "schedule";
	readonly schedule: StreamTaskSchedule;
	readonly recoverySnapshot?: StreamCheckpointSnapshot;
	readonly recoveryFileDigest?: string;
	readonly recoveryStreamedStates?: ReadonlyMap<
		string,
		TransferredCheckpointState
	>;
	readonly lastCheckpointId?: bigint;
};

let runningJob: RunningStreamJob | undefined;
let parentDisconnected = false;
let jobSucceeded = false;
let workerFailure: Error | undefined;
const queuedControls: WorkerControlMessage[] = [];
const settings = readWorkerSettings(process.env[WORKER_SETTINGS_ENV]);
// The watchdog runs on a separate event loop so it can stop a worker whose
// job is blocking this one after its parent exits.
if (settings.parentProcessId !== undefined) {
	const watchdog = new Worker(
		new URL("./worker-parent-watchdog.js", import.meta.url),
		{
			workerData: {
				parentProcessId: settings.parentProcessId,
				timeoutMs: settings.orphanTimeoutMs,
			},
		},
	);
	watchdog.on("error", failWorker);
	watchdog.unref();
}
const workerIndex = readWorkerIndex(process.argv[4], 0, "Worker index");
const workerCount = readWorkerIndex(process.argv[5], 1, "Worker count");
const workerId = process.argv[6] ?? `worker-${workerIndex}`;
const scheduledWorkerGroup = process.argv[6] !== undefined;
const exchange = new WorkerExchangeClient(
	workerIndex,
	workerCount,
	{ send: sendMessage },
	{ requestTimeoutMs: settings.requestTimeoutMs },
);
const checkpoints = new WorkerCheckpointClient(
	workerIndex,
	workerCount,
	{ send: sendMessage },
	{
		requestTimeoutMs: settings.requestTimeoutMs,
		...(settings.spoolDirectory && { spoolDirectory: settings.spoolDirectory }),
	},
);
let taskSchedule: StreamTaskSchedule | undefined;
let recoverySnapshot: StreamCheckpointSnapshot | undefined;
let recoveryFileDigest: string | undefined;
let lastCheckpointId: bigint | undefined;
let resolveSchedule!: (schedule: StreamTaskSchedule) => void;
let rejectSchedule!: (error: Error) => void;
let scheduleSettled = false;
const scheduleReceived = new Promise<StreamTaskSchedule>((resolve, reject) => {
	resolveSchedule = resolve;
	rejectSchedule = reject;
});
void scheduleReceived.catch(() => {});
const workerRuntime: WorkerRuntimeContext = {
	workerIndex,
	workerCount,
	workerId,
	get schedule() {
		return taskSchedule;
	},
	get recoverySnapshot() {
		return recoverySnapshot;
	},
	get recoveryFileDigest() {
		return recoveryFileDigest;
	},
	get lastCheckpointId() {
		return lastCheckpointId;
	},
	exchange,
	checkpoints,
};

process.on("message", (message: unknown) => {
	if (isWorkerCheckpointMessage(message)) {
		void checkpoints.handleMessage(message).catch(failWorker);
		return;
	}
	if (isWorkerExchangeMessage(message)) {
		try {
			exchange.handleMessage(message);
		} catch (error) {
			failWorker(error);
		}
		return;
	}
	if (isWorkerScheduleMessage(message)) {
		if (scheduleSettled || taskSchedule) {
			void sendMessage({
				type: "failed",
				error: describeWorkerError(
					new Error("Worker received its task schedule twice"),
				),
			}).catch(() => {});
			return;
		}
		taskSchedule = message.schedule;
		recoveryFileDigest = message.recoveryFileDigest;
		lastCheckpointId = message.lastCheckpointId;
		scheduleSettled = true;
		void checkpoints
			.restoreRecoverySnapshot(
				message.recoverySnapshot,
				message.recoveryStreamedStates,
			)
			.then(
				(snapshot) => {
					recoverySnapshot = snapshot;
					resolveSchedule(message.schedule);
				},
				(error) => {
					rejectSchedule(error);
					failWorker(error);
				},
			);
		return;
	}
	if (!isWorkerControlMessage(message)) return;
	if (!runningJob) {
		queuedControls.push(message);
		return;
	}
	handleControl(message);
});

function handleParentDisconnect(): void {
	if (parentDisconnected) return;
	parentDisconnected = true;
	// A job that ignores cancellation must not outlive its parent forever.
	setTimeout(
		() => process.exit(jobSucceeded ? 0 : 1),
		settings.orphanTimeoutMs,
	).unref();
	const error = new Error("Worker parent disconnected");
	if (!scheduleSettled && scheduledWorkerGroup) {
		scheduleSettled = true;
		rejectSchedule(error);
	}
	exchange.close(error);
	checkpoints.close(error);
	runningJob?.cancel(error);
}

process.on("disconnect", handleParentDisconnect);
// IPC can close while the worker's modules are still loading.
if (process.connected === false) {
	handleParentDisconnect();
	process.exitCode = 1;
}

// Through sendMessage, so a parent that already closed the channel ends
// this worker through the disconnect handler instead of an unhandled IPC
// error. Any other send failure also fails the job's own reports, which
// end the worker, and the parent's registration timeout covers the rest.
if (!parentDisconnected) {
	void sendMessage({ type: "ready" }).catch(() => {});
	if (scheduledWorkerGroup && settings.heartbeatIntervalMs) {
		const heartbeat = setInterval(() => {
			void sendMessage({ type: "heartbeat" }).catch(() => {});
		}, settings.heartbeatIntervalMs);
		heartbeat.unref();
		process.once("disconnect", () => clearInterval(heartbeat));
	}
	void runWorkerJob();
}

async function runWorkerJob(): Promise<void> {
	const [moduleFile, jobName] = process.argv.slice(2);
	try {
		if (!moduleFile || !jobName) {
			throw new Error("Worker requires a job module path and job name");
		}
		const jobModule = (await import(
			pathToFileURL(moduleFile).href
		)) as JobModuleExports;
		const factory =
			jobModule.createStreamExecutionEnvironment ?? jobModule.default;
		const environment =
			typeof factory === "function"
				? await (factory as (workerRuntime: WorkerRuntimeContext) => unknown)(
						workerRuntime,
					)
				: factory;
		if (
			!environment ||
			typeof (environment as { readonly submit?: unknown }).submit !==
				"function"
		) {
			throw new TypeError(
				"Job module must export a StreamExecutionEnvironment factory or instance",
			);
		}
		if (scheduledWorkerGroup) {
			await sendMessage({
				type: "plan",
				plan: (environment as StreamExecutionEnvironment).executionPlan(),
				checkpointIntervalMs: (environment as StreamExecutionEnvironment)
					.checkpointIntervalMs,
				...((environment as StreamExecutionEnvironment)
					.configuredRestartStrategy && {
					restartStrategy: (environment as StreamExecutionEnvironment)
						.configuredRestartStrategy,
				}),
			});
			await scheduleReceived;
		}
		runningJob = (environment as StreamExecutionEnvironment).submit(jobName, {
			workerRuntime,
		});
		if (parentDisconnected) {
			runningJob.cancel(new Error("Worker parent disconnected"));
		}
		if (workerFailure) runningJob.cancel(workerFailure);
		for (const control of queuedControls.splice(0)) handleControl(control);
		const result = await runningJob.completion;
		if (workerFailure) throw workerFailure;
		await sendMessage({ type: "completed", payload: serialize(result) });
		jobSucceeded = true;
	} catch (error) {
		process.exitCode = 1;
		try {
			await sendMessage({ type: "failed", error: describeWorkerError(error) });
		} catch {
			// The parent may have closed its IPC channel after cancelling the job.
		}
	} finally {
		exchange.close(new Error("Worker job completed"));
		checkpoints.close(new Error("Worker job completed"));
		if (process.connected) process.disconnect();
	}
}

/**
 * Fail this worker for a local protocol or coordination error: report it to
 * the parent first so the group sees the real cause, then cancel the job.
 */
function failWorker(error: unknown): void {
	if (workerFailure) return;
	workerFailure = error instanceof Error ? error : new Error(String(error));
	void sendMessage({
		type: "failed",
		error: describeWorkerError(workerFailure),
	}).catch(() => {});
	runningJob?.cancel(workerFailure);
}

function handleControl(message: WorkerControlMessage): void {
	const job = runningJob!;
	if (message.type === "cancel") {
		job.cancel(new Error(message.reason));
		return;
	}
	void job
		.triggerSavepoint(message.path)
		.then(
			(path) =>
				sendMessage({
					type: "savepoint-completed",
					requestId: message.requestId,
					path,
				}),
			(error) =>
				sendMessage({
					type: "savepoint-failed",
					requestId: message.requestId,
					error: describeWorkerError(error),
				}),
		)
		.catch(() => {});
}

function sendMessage(message: unknown): Promise<void> {
	if (!process.connected || !process.send) return Promise.resolve();
	return new Promise<void>((resolve, reject) => {
		const settle = (error?: Error | null) => {
			if (!error || !process.connected || isClosedIpcError(error)) resolve();
			else reject(error);
		};
		try {
			process.send!(message, settle);
		} catch (error) {
			if (!process.connected || isClosedIpcError(error)) resolve();
			else reject(error);
		}
	});
}

function isClosedIpcError(error: unknown): boolean {
	if (!error || typeof error !== "object" || !("code" in error)) return false;
	return (
		error.code === "EPIPE" ||
		error.code === "ERR_IPC_CHANNEL_CLOSED" ||
		error.code === "ERR_IPC_DISCONNECTED"
	);
}

function isWorkerExchangeMessage(
	value: unknown,
): value is WorkerExchangeMessage {
	if (!value || typeof value !== "object" || !("type" in value)) return false;
	return (
		typeof value.type === "string" &&
		(value.type.startsWith("exchange-") || value.type.startsWith("source-"))
	);
}

function isWorkerScheduleMessage(
	value: unknown,
): value is WorkerScheduleMessage {
	return (
		!!value &&
		typeof value === "object" &&
		"type" in value &&
		value.type === "schedule" &&
		"schedule" in value
	);
}

function isWorkerControlMessage(value: unknown): value is WorkerControlMessage {
	if (!value || typeof value !== "object" || !("type" in value)) return false;
	return value.type === "cancel" || value.type === "savepoint";
}

function readWorkerSettings(value: string | undefined): WorkerProcessSettings {
	const defaults: WorkerProcessSettings = {
		requestTimeoutMs: 300_000,
		orphanTimeoutMs: 15_000,
	};
	if (value === undefined) return defaults;
	const parsed = JSON.parse(value) as Partial<WorkerProcessSettings>;
	return {
		requestTimeoutMs: positiveOr(
			parsed.requestTimeoutMs,
			defaults.requestTimeoutMs,
		),
		orphanTimeoutMs: positiveOr(
			parsed.orphanTimeoutMs,
			defaults.orphanTimeoutMs,
		),
		...(parsed.parentProcessId && {
			parentProcessId: positiveOr(parsed.parentProcessId, process.ppid),
		}),
		...(parsed.heartbeatIntervalMs && {
			heartbeatIntervalMs: positiveOr(parsed.heartbeatIntervalMs, 5_000),
		}),
		...(typeof parsed.spoolDirectory === "string" && {
			spoolDirectory: parsed.spoolDirectory,
		}),
	};
}

function positiveOr(value: unknown, fallback: number): number {
	return Number.isSafeInteger(value) && (value as number) > 0
		? (value as number)
		: fallback;
}

function readWorkerIndex(
	value: string | undefined,
	fallback: number,
	label: string,
): number {
	if (value === undefined) return fallback;
	const index = Number(value);
	if (!Number.isSafeInteger(index) || index < 0) {
		throw new RangeError(`${label} must be a non-negative safe integer`);
	}
	return index;
}
