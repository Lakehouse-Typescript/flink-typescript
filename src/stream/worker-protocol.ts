import type { StreamExecutionPlan } from "./graph.js";
import type { WorkerCheckpointMessage } from "./worker-checkpoint.js";
import type { WorkerExchangeMessage } from "./worker-exchange.js";
import type { StreamTaskSchedule } from "./worker-scheduler.js";

export interface WorkerError {
	readonly name: string;
	readonly message: string;
	readonly stack?: string;
}

export type WorkerMessage =
	| WorkerExchangeMessage
	| WorkerCheckpointMessage
	| { readonly type: "ready" }
	| {
			readonly type: "plan";
			readonly plan: StreamExecutionPlan;
			readonly checkpointIntervalMs?: number;
	  }
	| { readonly type: "completed"; readonly payload: Uint8Array }
	| { readonly type: "failed"; readonly error: WorkerError }
	| {
			readonly type: "savepoint-completed";
			readonly requestId: string;
			readonly path: string;
	  }
	| {
			readonly type: "savepoint-failed";
			readonly requestId: string;
			readonly error: WorkerError;
	  };

export type WorkerControlMessage =
	| { readonly type: "cancel"; readonly reason: string }
	| {
			readonly type: "savepoint";
			readonly requestId: string;
			readonly path: string;
	  };

export type WorkerGroupControlMessage =
	| WorkerControlMessage
	| WorkerCheckpointMessage
	| {
			readonly type: "schedule";
			readonly schedule: StreamTaskSchedule;
	  };

export type WorkerGroupOutboundMessage =
	| WorkerExchangeMessage
	| WorkerGroupControlMessage;

/** Messages exchanged as JSON before a remote worker is authenticated. */
export type WorkerRegistrationEnvelope =
	| {
			readonly type: "remote-register";
			readonly protocolVersion: number;
			readonly workerId: string;
			readonly token: string;
	  }
	| {
			readonly type: "remote-assigned";
			readonly workerIndex: number;
			readonly workerCount: number;
			readonly jobName: string;
	  }
	| { readonly type: "remote-rejected"; readonly reason: string };

export type WorkerNetworkEnvelope =
	| WorkerMessage
	| WorkerGroupControlMessage
	| WorkerRegistrationEnvelope;

/** Environment variable that carries {@link WorkerProcessSettings} to a child. */
export const WORKER_SETTINGS_ENV = "FLINK_TYPESCRIPT_WORKER_SETTINGS";

/** Settings a local worker child reads from {@link WORKER_SETTINGS_ENV}. */
export interface WorkerProcessSettings {
	readonly requestTimeoutMs: number;
	/** Exit this long after the parent disconnects if the job has not stopped. */
	readonly orphanTimeoutMs: number;
}

/** Resolve an optional timeout setting to a positive safe integer of milliseconds. */
export function resolveTimeoutMs(
	value: number | undefined,
	fallback: number,
	label: string,
): number {
	const timeoutMs = value ?? fallback;
	if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1) {
		throw new RangeError(`${label} must be a positive safe integer`);
	}
	return timeoutMs;
}

/** Start an unreferenced timer, or none when no timeout is configured. */
export function startTimeout(
	timeoutMs: number | undefined,
	onTimeout: () => void,
): NodeJS.Timeout | undefined {
	if (timeoutMs === undefined) return undefined;
	const timer = setTimeout(onTimeout, timeoutMs);
	timer.unref();
	return timer;
}
