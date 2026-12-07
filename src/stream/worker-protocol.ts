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

export type WorkerNetworkEnvelope =
	| WorkerMessage
	| WorkerGroupControlMessage
	| {
			readonly type: "remote-register";
			readonly protocolVersion: 1;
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
