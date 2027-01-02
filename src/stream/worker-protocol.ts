import { serialize } from "node:v8";
import type { StreamExecutionPlan } from "./graph.js";
import type {
	WorkerCheckpointError,
	WorkerCheckpointMessage,
} from "./worker-checkpoint.js";
import type { WorkerExchangeMessage } from "./worker-exchange.js";
import type { StreamTaskSchedule } from "./worker-scheduler.js";
import type { FixedDelayRestartStrategyOptions } from "./execution-environment.js";
import type { StreamCheckpointSnapshot } from "./checkpoint-storage.js";
import type { TransferredCheckpointState } from "./checkpoint-stream-spool.js";

/** An error sent between processes; see {@link describeWorkerError}. */
export type WorkerError = WorkerCheckpointError;

/** Causes nested deeper than this are left out of a described error. */
const maxDescribedCauseDepth = 16;
/** Fields of a described error that are not copied from its properties. */
const describedErrorFields = new Set(["name", "message", "stack", "cause"]);

/**
 * Describe an error for another process. Class identity cannot cross, but
 * the name, message, and stack do, and so does the `cause` chain: an error
 * cause is described in turn, and any other cause crosses as a structured
 * clone. Own enumerable properties, such as `code`, cross when they are
 * structured-cloneable; others are left out.
 */
export function describeWorkerError(error: unknown): WorkerError {
	return describeError(error, 0, new Set());
}

function describeError(
	error: unknown,
	depth: number,
	described: Set<unknown>,
): WorkerError {
	if (!(error instanceof Error)) {
		return { name: "Error", message: String(error) };
	}
	described.add(error);
	const stack = error.stack;
	const cause = describeCause(error, depth, described);
	const properties = cloneableProperties(error);
	return {
		name: String(error.name),
		message: String(error.message),
		...(typeof stack === "string" && stack && { stack }),
		...(cause && { cause }),
		...(properties && { properties }),
	};
}

function describeCause(
	error: Error,
	depth: number,
	described: Set<unknown>,
): WorkerError["cause"] {
	const cause: unknown = error.cause;
	if (
		cause === undefined ||
		depth >= maxDescribedCauseDepth ||
		described.has(cause)
	) {
		return undefined;
	}
	if (cause instanceof Error) {
		return { error: describeError(cause, depth + 1, described) };
	}
	return isStructuredCloneable(cause) ? { value: cause } : undefined;
}

function cloneableProperties(
	error: Error,
): Record<string, unknown> | undefined {
	let properties: Record<string, unknown> | undefined;
	for (const key of Object.keys(error)) {
		if (describedErrorFields.has(key)) continue;
		let value: unknown;
		try {
			value = (error as unknown as Record<string, unknown>)[key];
		} catch {
			continue;
		}
		if (!isStructuredCloneable(value)) continue;
		properties ??= Object.create(null) as Record<string, unknown>;
		properties[key] = value;
	}
	return properties;
}

function isStructuredCloneable(value: unknown): boolean {
	if (typeof value === "function" || typeof value === "symbol") return false;
	if (typeof value !== "object" || value === null) return true;
	try {
		serialize(value);
		return true;
	} catch {
		return false;
	}
}

/**
 * Rebuild an error that {@link describeWorkerError} described in another
 * process. The result is an `Error` with the original name, message,
 * stack, `cause` chain, and properties.
 */
export function restoreWorkerError(value: WorkerError): Error {
	return restoreError(value, 0);
}

function restoreError(value: unknown, depth: number): Error {
	if (!isObject(value)) return new Error(String(value));
	const described = value as Partial<WorkerError>;
	const cause =
		depth < maxDescribedCauseDepth && restoreCause(described.cause, depth);
	const error = new Error(
		String(described.message),
		cause ? { cause: cause.value } : undefined,
	);
	Object.defineProperty(error, "name", {
		value: String(described.name ?? "Error"),
		writable: true,
		configurable: true,
	});
	if (typeof described.stack === "string") error.stack = described.stack;
	if (isObject(described.properties)) {
		for (const [key, item] of Object.entries(described.properties)) {
			if (describedErrorFields.has(key)) continue;
			Object.defineProperty(error, key, {
				value: item,
				writable: true,
				enumerable: true,
				configurable: true,
			});
		}
	}
	return error;
}

function restoreCause(
	cause: unknown,
	depth: number,
): { readonly value: unknown } | undefined {
	if (!isObject(cause)) return undefined;
	if ("error" in cause) return { value: restoreError(cause.error, depth + 1) };
	if ("value" in cause) return { value: cause.value };
	return undefined;
}

function isObject(value: unknown): value is object {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Smaller descriptions of `error` to send when the full one does not fit a
 * message frame: first without its cause and properties, then without its
 * stack as well.
 */
export function reducedWorkerErrors(error: WorkerError): WorkerError[] {
	const reduced: WorkerError[] = [];
	if (error.cause !== undefined || error.properties !== undefined) {
		reduced.push({
			name: error.name,
			message: error.message,
			...(error.stack !== undefined && { stack: error.stack }),
		});
	}
	if (error.stack !== undefined) {
		reduced.push({ name: error.name, message: error.message });
	}
	return reduced;
}

export type WorkerMessage =
	| WorkerExchangeMessage
	| WorkerCheckpointMessage
	| { readonly type: "ready" }
	| { readonly type: "heartbeat" }
	| {
			readonly type: "plan";
			readonly plan: StreamExecutionPlan;
			readonly checkpointIntervalMs?: number;
			readonly restartStrategy?: FixedDelayRestartStrategyOptions;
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
			readonly type: "restart";
			readonly reason: string;
			readonly delayMs: number;
	  }
	| { readonly type: "group-completed" }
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
			readonly recoverySnapshot?: StreamCheckpointSnapshot;
			readonly recoveryFileDigest?: string;
			readonly recoveryStreamedStates?: ReadonlyMap<
				string,
				TransferredCheckpointState
			>;
			readonly lastCheckpointId?: bigint;
			readonly confirmCompletion?: boolean;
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
			readonly restartStrategy?: FixedDelayRestartStrategyOptions;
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
	/** Parent process that owns this worker. */
	readonly parentProcessId?: number;
	readonly heartbeatIntervalMs?: number;
	/**
	 * Directory for checkpoint state in transfer. The parent removes it once
	 * the worker has exited, which a killed worker cannot do itself.
	 */
	readonly spoolDirectory?: string;
}

/** The outgoing IPC channel has closed, possibly with incoming messages queued. */
export function isClosedIpcError(error: unknown): boolean {
	if (!error || typeof error !== "object" || !("code" in error)) return false;
	return (
		error.code === "EPIPE" ||
		error.code === "ERR_IPC_CHANNEL_CLOSED" ||
		error.code === "ERR_IPC_DISCONNECTED"
	);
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
