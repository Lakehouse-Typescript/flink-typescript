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
import {
	WORKER_SETTINGS_ENV,
	type WorkerProcessSettings,
	resolveTimeoutMs,
	startTimeout,
} from "./worker-protocol.js";
import {
	DEFAULT_WORKER_CANCEL_TIMEOUT_MS,
	WorkerGroupCoordinator,
} from "./worker-group-coordinator.js";
import type { WorkerGroupExecutionResult as GroupExecutionResult } from "./worker-group-coordinator.js";
export type { WorkerGroupExecutionResult } from "./worker-group-coordinator.js";
import {
	DEFAULT_WORKER_REQUEST_TIMEOUT_MS,
	isWorkerExchangeMessage,
	WorkerExchangeCoordinator,
} from "./worker-exchange.js";

/** Default time between SIGTERM and SIGKILL for a worker that will not stop. */
export const DEFAULT_WORKER_KILL_TIMEOUT_MS = 5_000;

export interface WorkerProcessOptions
	extends Pick<StreamExecutionOptions, "signal"> {
	/**
	 * Time a worker may take to stop after cancellation or a group failure
	 * before it receives SIGTERM. Defaults to 10 seconds.
	 */
	readonly cancelTimeoutMs?: number;
	/** Time between SIGTERM and SIGKILL. Defaults to 5 seconds. */
	readonly killTimeoutMs?: number;
	/**
	 * Reply deadline for request/reply calls between workers, such as sink
	 * commits and source split requests. Defaults to five minutes.
	 */
	readonly requestTimeoutMs?: number;
}

interface ResolvedWorkerProcessOptions {
	readonly cancelTimeoutMs: number;
	readonly killTimeoutMs: number;
	readonly requestTimeoutMs: number;
}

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
	private readonly termination: ChildTermination;

	constructor(
		private readonly child: ChildProcess,
		signal?: AbortSignal,
		options: Omit<WorkerProcessOptions, "signal"> = {},
	) {
		const settings = resolveWorkerProcessOptions(options);
		this.termination = new ChildTermination(child, settings);
		this.exchangeCoordinator = new WorkerExchangeCoordinator(
			1,
			(_workerIndex, message) => sendWorkerMessage(child, message),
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
		// "close" follows the last IPC message, unlike "exit".
		child.on("close", (code, signalName) => {
			if (!this.settled) {
				this.finish(this.termination.describeExit("Worker", code, signalName));
			}
		});

		if (signal) {
			const abort = () => this.cancel(signal.reason);
			this.abortListener = () => signal.removeEventListener("abort", abort);
			if (signal.aborted) abort();
			else signal.addEventListener("abort", abort, { once: true });
		}
	}

	/**
	 * Ask the job to stop. A worker that has not exited within the cancel
	 * timeout receives SIGTERM, then SIGKILL after the kill timeout.
	 */
	cancel(reason: unknown = new Error("Stream execution cancelled")): void {
		if (this.settled) return;
		this.exchangeCoordinator.close(asError(reason));
		this.send({ type: "cancel", reason: describeReason(reason) });
		this.termination.schedule(describeReason(reason));
	}

	/** Fail the job immediately and kill its process. */
	close(reason: unknown = new Error("Worker job closed")): void {
		this.finish(asError(reason));
		this.termination.kill();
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
		switch (message.type) {
			case "ready":
				this.ready = true;
				for (const queued of this.queuedMessages.splice(0)) {
					this.send(queued);
				}
				return;
			case "completed":
				try {
					this.finish(
						undefined,
						deserialize(Buffer.from(message.payload)) as StreamExecutionResult,
					);
				} catch (error) {
					this.finish(asError(error));
				}
				return;
			case "failed":
				this.finish(toError(message.error));
				return;
			case "savepoint-completed":
				this.pendingSavepoints.get(message.requestId)?.resolve(message.path);
				this.pendingSavepoints.delete(message.requestId);
				return;
			case "savepoint-failed":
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
		this.termination.schedule(error?.message);
	}
}

/** A local group of worker processes running one job module. */
export class RunningWorkerGroup {
	readonly completion: Promise<GroupExecutionResult>;
	private readonly coordinator: WorkerGroupCoordinator;
	private readonly children: readonly ChildProcess[];
	private readonly terminations: readonly ChildTermination[];

	constructor(
		children: readonly ChildProcess[],
		workers: readonly WorkerSlotPoolEntry[],
		signal?: AbortSignal,
		options: Omit<WorkerProcessOptions, "signal"> = {},
	) {
		if (children.length === 0) {
			throw new RangeError("A worker group must contain at least one process");
		}
		const settings = resolveWorkerProcessOptions(options);
		this.children = children;
		this.coordinator = new WorkerGroupCoordinator(workers, undefined, {
			cancelTimeoutMs: settings.cancelTimeoutMs,
		});
		this.completion = this.coordinator.completion;
		this.terminations = children.map(
			(child) => new ChildTermination(child, settings),
		);
		for (const [workerIndex, child] of children.entries()) {
			this.attachChild(workerIndex, child, this.terminations[workerIndex]!);
		}
		if (signal) {
			const abort = () => this.cancel(signal.reason);
			if (signal.aborted) abort();
			else {
				signal.addEventListener("abort", abort, { once: true });
				const removeAbort = () => signal.removeEventListener("abort", abort);
				void this.completion.then(removeAbort, removeAbort);
			}
		}
	}

	/**
	 * Ask every worker to stop. Workers still running after the cancel
	 * timeout receive SIGTERM, then SIGKILL after the kill timeout.
	 */
	cancel(reason: unknown = new Error("Stream execution cancelled")): void {
		this.coordinator.cancel(reason);
		for (const termination of this.terminations) {
			termination.schedule(describeReason(reason));
		}
	}

	/** Fail the group immediately and kill every worker process. */
	close(reason: unknown = new Error("Worker group closed")): void {
		this.coordinator.close(reason);
		for (const termination of this.terminations) termination.kill();
	}

	/** Request a savepoint through the group's leader worker. */
	triggerSavepoint(path: string): Promise<string> {
		return this.coordinator.triggerSavepoint(path);
	}

	private attachChild(
		workerIndex: number,
		child: ChildProcess,
		termination: ChildTermination,
	): void {
		let completed = false;
		this.coordinator.attachWorker(workerIndex, {
			send: (message) => sendWorkerMessage(child, message),
			close: (error) => {
				if (child.connected) child.disconnect();
				termination.schedule(
					error === undefined ? undefined : describeReason(error),
				);
			},
		});
		child.on("message", (message: WorkerMessage) => {
			if (message?.type === "completed") completed = true;
			this.coordinator.receive(workerIndex, message);
		});
		child.on("error", (error) =>
			this.coordinator.failWorker(workerIndex, error),
		);
		// "close" follows the last IPC message, unlike "exit".
		child.on("close", (code, signalName) => {
			if (completed) return;
			this.coordinator.failWorker(
				workerIndex,
				termination.describeExit(`Worker ${workerIndex}`, code, signalName),
			);
		});
	}
}

/** Start a job module in an isolated local worker process. */
export function submitJobModule(
	modulePath: string | URL,
	jobName = "typescript-flink-job",
	options: WorkerProcessOptions = {},
): RunningWorkerJob {
	options.signal?.throwIfAborted();
	const settings = resolveWorkerProcessOptions(options);
	if (!jobName.trim()) {
		throw new TypeError("Job name must not be empty");
	}
	const moduleFile = resolveModuleFile(modulePath);
	const child = forkWorker([moduleFile, jobName, "0", "1"], settings);
	return new RunningWorkerJob(child, options.signal, settings);
}

/** Start one copy of a job module in each local worker process. */
export function submitWorkerGroup(
	modulePath: string | URL,
	workers: readonly WorkerSlotPoolEntry[],
	jobName = "typescript-flink-job",
	options: WorkerProcessOptions = {},
): RunningWorkerGroup {
	options.signal?.throwIfAborted();
	validateWorkers(workers);
	const settings = resolveWorkerProcessOptions(options);
	const workerTopology = workers.map(({ id, slots }) => ({ id, slots }));
	if (!jobName.trim()) {
		throw new TypeError("Job name must not be empty");
	}
	const moduleFile = resolveModuleFile(modulePath);
	const children: ChildProcess[] = [];
	try {
		for (const [workerIndex, worker] of workerTopology.entries()) {
			children.push(
				forkWorker(
					[
						moduleFile,
						jobName,
						`${workerIndex}`,
						`${workerTopology.length}`,
						worker.id,
					],
					settings,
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
	return new RunningWorkerGroup(
		children,
		workerTopology,
		options.signal,
		settings,
	);
}

/**
 * Escalates the shutdown of one worker process: a grace period, then
 * SIGTERM, then SIGKILL. The process is also killed if the parent exits.
 */
class ChildTermination {
	private exited = false;
	private graceTimer: NodeJS.Timeout | undefined;
	private killTimer: NodeJS.Timeout | undefined;
	private signalSent: NodeJS.Signals | undefined;
	private terminated = false;
	private reason: string | undefined;

	constructor(
		private readonly child: ChildProcess,
		private readonly settings: ResolvedWorkerProcessOptions,
	) {
		superviseChild(child);
		child.once("exit", () => {
			this.exited = true;
			clearTimeout(this.graceTimer);
			clearTimeout(this.killTimer);
		});
	}

	/** Start the grace period once; later calls keep the first deadline. */
	schedule(reason?: string): void {
		if (this.exited || this.graceTimer || this.signalSent) return;
		this.reason = reason;
		this.graceTimer = startTimeout(this.settings.cancelTimeoutMs, () => {
			this.terminated = true;
			this.signal("SIGTERM");
			this.killTimer = startTimeout(this.settings.killTimeoutMs, () =>
				this.signal("SIGKILL"),
			);
		});
	}

	kill(): void {
		clearTimeout(this.graceTimer);
		clearTimeout(this.killTimer);
		if (!this.exited) this.signal("SIGKILL");
	}

	describeExit(
		label: string,
		code: number | null,
		signalName: NodeJS.Signals | null,
	): Error {
		if (this.terminated) {
			return new Error(
				`${label} did not stop within ${this.settings.cancelTimeoutMs} ms` +
					`${this.reason ? ` after "${this.reason}"` : ""} and was terminated ` +
					`(signal ${signalName ?? this.signalSent})`,
			);
		}
		return new Error(
			`${label} exited before completing the job ` +
				`(code ${code}, signal ${signalName ?? "none"})`,
		);
	}

	private signal(name: NodeJS.Signals): void {
		if (this.exited) return;
		this.signalSent = name;
		try {
			this.child.kill(name);
		} catch {
			// The process may already be gone.
		}
	}
}

const liveChildren = new Set<ChildProcess>();

function killLiveChildren(): void {
	for (const child of liveChildren) {
		try {
			child.kill("SIGKILL");
		} catch {
			// The process may already be gone.
		}
	}
}

/** Kill a worker process when this process exits before the worker does. */
function superviseChild(child: ChildProcess): void {
	if (liveChildren.size === 0) process.on("exit", killLiveChildren);
	liveChildren.add(child);
	child.once("exit", () => {
		liveChildren.delete(child);
		if (liveChildren.size === 0) process.off("exit", killLiveChildren);
	});
}

function forkWorker(
	args: readonly string[],
	settings: ResolvedWorkerProcessOptions,
): ChildProcess {
	const entryFile = fileURLToPath(
		new URL("./worker-entry.js", import.meta.url),
	);
	const childSettings: WorkerProcessSettings = {
		requestTimeoutMs: settings.requestTimeoutMs,
		orphanTimeoutMs: settings.cancelTimeoutMs + settings.killTimeoutMs,
	};
	return fork(entryFile, [...args], {
		execArgv: process.execArgv.filter(
			(argument) =>
				!argument.startsWith("--input-type") && !argument.startsWith("--test"),
		),
		env: {
			...process.env,
			[WORKER_SETTINGS_ENV]: JSON.stringify(childSettings),
		},
		serialization: "advanced",
		stdio: ["inherit", "inherit", "inherit", "ipc"],
	});
}

function resolveWorkerProcessOptions(
	options: Omit<WorkerProcessOptions, "signal">,
): ResolvedWorkerProcessOptions {
	return {
		cancelTimeoutMs: resolveTimeoutMs(
			options.cancelTimeoutMs,
			DEFAULT_WORKER_CANCEL_TIMEOUT_MS,
			"Worker cancel timeout",
		),
		killTimeoutMs: resolveTimeoutMs(
			options.killTimeoutMs,
			DEFAULT_WORKER_KILL_TIMEOUT_MS,
			"Worker kill timeout",
		),
		requestTimeoutMs: resolveTimeoutMs(
			options.requestTimeoutMs,
			DEFAULT_WORKER_REQUEST_TIMEOUT_MS,
			"Worker request timeout",
		),
	};
}

function resolveModuleFile(modulePath: string | URL): string {
	if (typeof modulePath === "string" && !modulePath.trim()) {
		throw new TypeError("Job module path must not be empty");
	}
	return typeof modulePath === "string"
		? modulePath.startsWith("file:")
			? fileURLToPath(modulePath)
			: resolve(modulePath)
		: fileURLToPath(modulePath);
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
