import { fork } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { resolve } from "node:path";
import { deserialize } from "node:v8";
import { fileURLToPath } from "node:url";
import type {
	StreamExecutionOptions,
	StreamExecutionResult,
} from "./execution-environment.js";
import type { WorkerSlotPoolEntry } from "./worker-scheduler.js";
import type {
	WorkerControlMessage,
	WorkerError,
	WorkerGroupOutboundMessage,
	WorkerMessage,
} from "./worker-protocol.js";
import { WorkerGroupCoordinator } from "./worker-group-coordinator.js";
import type { WorkerGroupExecutionResult as GroupExecutionResult } from "./worker-group-coordinator.js";
export type { WorkerGroupExecutionResult } from "./worker-group-coordinator.js";
import {
	isWorkerExchangeMessage,
	WorkerExchangeCoordinator,
} from "./worker-exchange.js";
interface PendingSavepoint {
	readonly resolve: (path: string) => void;
	readonly reject: (error: Error) => void;
}

/** A submitted job running in a local child process. */
export class RunningWorkerJob {
	readonly completion: Promise<StreamExecutionResult>;
	private ready = false;
	private settled = false;
	private sequence = 0;
	private readonly queuedMessages: WorkerControlMessage[] = [];
	private readonly pendingSavepoints = new Map<string, PendingSavepoint>();
	private readonly abortListener: (() => void) | undefined = undefined;
	private readonly resolveCompletion: (result: StreamExecutionResult) => void;
	private readonly rejectCompletion: (error: Error) => void;
	private readonly exchangeCoordinator: WorkerExchangeCoordinator;

	constructor(
		private readonly child: ChildProcess,
		signal?: AbortSignal,
	) {
		this.exchangeCoordinator = new WorkerExchangeCoordinator(
			1,
			(workerIndex, message) => {
				return sendWorkerMessage(child, message);
			},
		);
		let resolveCompletion!: (result: StreamExecutionResult) => void;
		let rejectCompletion!: (error: Error) => void;
		this.completion = new Promise<StreamExecutionResult>((resolve, reject) => {
			resolveCompletion = resolve;
			rejectCompletion = reject;
		});
		this.resolveCompletion = resolveCompletion;
		this.rejectCompletion = rejectCompletion;

		child.on("message", (message: WorkerMessage) => this.receive(message));
		child.on("error", (error) => this.finish(error));
		child.on("exit", (code, signalName) => {
			if (!this.settled) {
				this.finish(
					new Error(
						`Worker exited before completing the job (code ${code}, signal ${signalName ?? "none"})`,
					),
				);
			}
		});

		if (signal) {
			const abort = () => this.cancel(signal.reason);
			this.abortListener = () => signal.removeEventListener("abort", abort);
			if (signal.aborted) abort();
			else signal.addEventListener("abort", abort, { once: true });
		}
	}

	cancel(reason: unknown = new Error("Stream execution cancelled")): void {
		if (this.settled) return;
		this.exchangeCoordinator.close(asError(reason));
		this.send({ type: "cancel", reason: describeReason(reason) });
	}

	triggerSavepoint(path: string): Promise<string> {
		if (!path.trim()) {
			return Promise.reject(new TypeError("Savepoint path must not be empty"));
		}
		if (this.settled) {
			return Promise.reject(new Error("The worker job has already completed"));
		}
		const requestId = `${++this.sequence}`;
		return new Promise<string>((resolve, reject) => {
			this.pendingSavepoints.set(requestId, { resolve, reject });
			this.send({ type: "savepoint", requestId, path });
		});
	}

	private send(message: WorkerControlMessage): void {
		if (!this.ready) {
			this.queuedMessages.push(message);
			return;
		}
		if (!this.child.connected) {
			if (message.type === "savepoint") {
				this.rejectSavepoint(
					message.requestId,
					new Error("The worker process is disconnected"),
				);
			}
			return;
		}
		this.child.send(message, (error) => {
			if (error && message.type === "savepoint") {
				this.rejectSavepoint(message.requestId, error);
			}
		});
	}

	private receive(message: WorkerMessage): void {
		if (!message || typeof message !== "object" || !("type" in message)) {
			this.finish(new Error("Worker sent an invalid message"));
			return;
		}
		if (isWorkerExchangeMessage(message)) {
			void this.exchangeCoordinator
				.handleMessage(0, message)
				.catch((error) => this.finish(asError(error)));
			return;
		}
		if (message.type === "ready") {
			this.ready = true;
			for (const queued of this.queuedMessages.splice(0)) {
				this.send(queued);
			}
			return;
		}
		if (message.type === "completed") {
			try {
				this.finish(
					undefined,
					deserialize(Buffer.from(message.payload)) as StreamExecutionResult,
				);
			} catch (error) {
				this.finish(asError(error));
			}
			return;
		}
		if (message.type === "failed") {
			this.finish(toError(message.error));
			return;
		}
		if (message.type === "savepoint-completed") {
			this.pendingSavepoints.get(message.requestId)?.resolve(message.path);
			this.pendingSavepoints.delete(message.requestId);
			return;
		}
		if (message.type === "savepoint-failed") {
			this.rejectSavepoint(message.requestId, toError(message.error));
		}
	}

	private rejectSavepoint(requestId: string, error: Error): void {
		this.pendingSavepoints.get(requestId)?.reject(error);
		this.pendingSavepoints.delete(requestId);
	}

	private finish(error?: Error, result?: StreamExecutionResult): void {
		if (this.settled) return;
		this.settled = true;
		this.abortListener?.();
		this.exchangeCoordinator.close(error ?? new Error("Worker job completed"));
		for (const pending of this.pendingSavepoints.values()) {
			pending.reject(error ?? new Error("The worker job completed"));
		}
		this.pendingSavepoints.clear();
		if (error) this.rejectCompletion(error);
		else this.resolveCompletion(result!);
		if (this.child.connected) this.child.disconnect();
	}
}

/** A local group of worker processes running one job module. */
export class RunningWorkerGroup {
	readonly completion: Promise<GroupExecutionResult>;
	private readonly coordinator: WorkerGroupCoordinator;

	constructor(
		children: readonly ChildProcess[],
		workers: readonly WorkerSlotPoolEntry[],
		signal?: AbortSignal,
	) {
		if (children.length === 0) {
			throw new RangeError("A worker group must contain at least one process");
		}
		this.coordinator = new WorkerGroupCoordinator(workers, signal);
		this.completion = this.coordinator.completion;
		const completedWorkers = new Set<number>();
		for (const [workerIndex, child] of children.entries()) {
			this.coordinator.attachWorker(workerIndex, {
				send: (message) => sendWorkerMessage(child, message),
				close: () => {
					if (child.connected) child.disconnect();
				},
			});
			child.on("message", (message: WorkerMessage) => {
				if (message?.type === "completed") completedWorkers.add(workerIndex);
				this.coordinator.receive(workerIndex, message);
			});
			child.on("error", (error) =>
				this.coordinator.failWorker(workerIndex, error),
			);
			child.on("exit", (code, signalName) => {
				if (completedWorkers.has(workerIndex)) return;
				this.coordinator.failWorker(
					workerIndex,
					new Error(
						`Worker ${workerIndex} exited before completing the job ` +
							`(code ${code}, signal ${signalName ?? "none"})`,
					),
				);
			});
		}
	}

	cancel(reason: unknown = new Error("Stream execution cancelled")): void {
		this.coordinator.cancel(reason);
	}

	/** Request a savepoint through the group's leader worker. */
	triggerSavepoint(path: string): Promise<string> {
		return this.coordinator.triggerSavepoint(path);
	}
}

/** Start a job module in an isolated local worker process. */
export function submitJobModule(
	modulePath: string | URL,
	jobName = "typescript-flink-job",
	options: Pick<StreamExecutionOptions, "signal"> = {},
): RunningWorkerJob {
	options.signal?.throwIfAborted();
	if (!jobName.trim()) {
		throw new TypeError("Job name must not be empty");
	}
	if (typeof modulePath === "string" && !modulePath.trim()) {
		throw new TypeError("Job module path must not be empty");
	}
	const moduleFile =
		typeof modulePath === "string"
			? modulePath.startsWith("file:")
				? fileURLToPath(modulePath)
				: resolve(modulePath)
			: fileURLToPath(modulePath);
	const entryFile = fileURLToPath(
		new URL("./worker-entry.js", import.meta.url),
	);
	const child = fork(entryFile, [moduleFile, jobName, "0", "1"], {
		execArgv: process.execArgv.filter(
			(argument) =>
				!argument.startsWith("--input-type") && !argument.startsWith("--test"),
		),
		serialization: "advanced",
		stdio: ["inherit", "inherit", "inherit", "ipc"],
	});
	return new RunningWorkerJob(child, options.signal);
}

/** Start one copy of a job module in each local worker process. */
export function submitWorkerGroup(
	modulePath: string | URL,
	workers: readonly WorkerSlotPoolEntry[],
	jobName = "typescript-flink-job",
	options: Pick<StreamExecutionOptions, "signal"> = {},
): RunningWorkerGroup {
	options.signal?.throwIfAborted();
	validateWorkers(workers);
	const workerTopology = workers.map(({ id, slots }) => ({ id, slots }));
	if (!jobName.trim()) {
		throw new TypeError("Job name must not be empty");
	}
	if (typeof modulePath === "string" && !modulePath.trim()) {
		throw new TypeError("Job module path must not be empty");
	}
	const moduleFile =
		typeof modulePath === "string"
			? modulePath.startsWith("file:")
				? fileURLToPath(modulePath)
				: resolve(modulePath)
			: fileURLToPath(modulePath);
	const entryFile = fileURLToPath(
		new URL("./worker-entry.js", import.meta.url),
	);
	const children: ChildProcess[] = [];
	try {
		for (
			let workerIndex = 0;
			workerIndex < workerTopology.length;
			workerIndex += 1
		) {
			const worker = workerTopology[workerIndex]!;
			children.push(
				fork(
					entryFile,
					[
						moduleFile,
						jobName,
						`${workerIndex}`,
						`${workerTopology.length}`,
						worker.id,
					],
					{
						execArgv: process.execArgv.filter(
							(argument) =>
								!argument.startsWith("--input-type") &&
								!argument.startsWith("--test"),
						),
						serialization: "advanced",
						stdio: ["inherit", "inherit", "inherit", "ipc"],
					},
				),
			);
		}
	} catch (error) {
		for (const child of children) {
			if (child.connected) child.disconnect();
			child.kill();
		}
		throw error;
	}
	return new RunningWorkerGroup(children, workerTopology, options.signal);
}

function sendWorkerMessage(
	child: ChildProcess,
	message: WorkerGroupOutboundMessage,
): Promise<void> {
	if (!child.connected) {
		return Promise.reject(new Error("The worker process is disconnected"));
	}
	return new Promise<void>((resolve, reject) => {
		child.send(message, (error) => (error ? reject(error) : resolve()));
	});
}

function validateWorkers(workers: readonly WorkerSlotPoolEntry[]): void {
	if (!Array.isArray(workers) || workers.length === 0) {
		throw new RangeError("At least one worker is required");
	}
	const ids = new Set<string>();
	for (const worker of workers) {
		if (
			!worker ||
			typeof worker.id !== "string" ||
			worker.id.trim().length === 0
		) {
			throw new TypeError("Worker IDs must be non-empty strings");
		}
		if (ids.has(worker.id))
			throw new Error(`Worker ID ${worker.id} is duplicated`);
		ids.add(worker.id);
		if (!Number.isSafeInteger(worker.slots) || worker.slots < 1) {
			throw new RangeError(
				`Worker ${worker.id} slot count must be a positive safe integer`,
			);
		}
	}
}

function describeReason(reason: unknown): string {
	if (reason instanceof Error) return reason.message;
	if (typeof reason === "string") return reason;
	return "Stream execution cancelled";
}

function asError(error: unknown): Error {
	return error instanceof Error ? error : new Error(String(error));
}

function toError(value: WorkerError): Error {
	const error = new Error(value.message);
	error.name = value.name;
	if (value.stack) error.stack = value.stack;
	return error;
}
