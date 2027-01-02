import { fork } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { deserialize } from "node:v8";
import { fileURLToPath } from "node:url";
import type {
	StreamExecutionOptions,
	StreamExecutionResult,
} from "./execution-environment.js";
import { checkpointStreamDirectoryPrefix } from "./checkpoint-stream-spool.js";
import type { WorkerGroupCoordinatorOptions } from "./worker-group-coordinator.js";
import { WorkerRecoveryStore } from "./worker-recovery-store.js";
import type { WorkerSlotPoolEntry } from "./worker-scheduler.js";
import type {
	WorkerControlMessage,
	WorkerGroupOutboundMessage,
	WorkerMessage,
} from "./worker-protocol.js";
import {
	WORKER_SETTINGS_ENV,
	type WorkerProcessSettings,
	isClosedIpcError,
	resolveTimeoutMs,
	restoreWorkerError,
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
const defaultHeartbeatIntervalMs = 5_000;
const defaultHeartbeatTimeoutMs = 30_000;
const finalWorkerReportTimeoutMs = 1_000;

/**
 * Options for {@link submitJobModule} and {@link submitWorkerGroup}.
 * Aborting `signal` cancels the job, as `cancel()` does.
 */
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
	/** Local group heartbeat interval in milliseconds. Defaults to 5 seconds. */
	readonly heartbeatIntervalMs?: number;
	/** Maximum silence for a local group worker. Defaults to 30 seconds. */
	readonly heartbeatTimeoutMs?: number;
}

interface ResolvedWorkerProcessOptions {
	readonly cancelTimeoutMs: number;
	readonly killTimeoutMs: number;
	readonly requestTimeoutMs: number;
	readonly heartbeatIntervalMs: number;
	readonly heartbeatTimeoutMs: number;
}

interface PendingSavepoint {
	readonly resolve: (path: string) => void;
	readonly reject: (error: Error) => void;
}

/** A submitted job running in a local child process. */
export class RunningWorkerJob {
	/**
	 * Resolves with the job's result from the worker. Rejects when the job
	 * fails, is cancelled or closed, or the worker process exits before it
	 * reports a result.
	 */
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

	/**
	 * Track a worker child process that runs one job. Use
	 * {@link submitJobModule}, which starts the process and creates this
	 * handle.
	 */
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
			const abort = () => {
				void this.cancel(signal.reason);
			};
			this.abortListener = () => signal.removeEventListener("abort", abort);
			if (signal.aborted) abort();
			else signal.addEventListener("abort", abort, { once: true });
		}
	}

	/**
	 * Ask the job to stop. A worker that has not exited within the cancel
	 * timeout receives SIGTERM, then SIGKILL after the kill timeout.
	 */
	cancel(
		reason: unknown = new Error("Stream execution cancelled"),
	): Promise<void> {
		void this.completion.catch(() => {});
		if (this.settled) return waitForChildExit(this.child);
		this.exchangeCoordinator.close(asError(reason));
		this.send({ type: "cancel", reason: describeReason(reason) });
		this.termination.schedule(describeReason(reason));
		return waitForChildExit(this.child);
	}

	/** Fail the job immediately and kill its process. */
	close(reason: unknown = new Error("Worker job closed")): void {
		this.finish(asError(reason));
		this.termination.kill();
	}

	/**
	 * Ask the worker to write a savepoint of the running job to `path`, and
	 * resolve with the path the worker reports. Rejects with a `TypeError`
	 * for an empty path, and with an error if the job has completed, fails,
	 * or cannot write the savepoint.
	 */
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
				this.finish(restoreWorkerError(message.error));
				return;
			case "savepoint-completed":
				this.pendingSavepoints.get(message.requestId)?.resolve(message.path);
				this.pendingSavepoints.delete(message.requestId);
				return;
			case "savepoint-failed":
				this.rejectSavepoint(
					message.requestId,
					restoreWorkerError(message.error),
				);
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

/** One attempt of a local worker group. */
class WorkerGroupAttempt {
	/**
	 * Resolves with every worker's result once all workers complete. Rejects
	 * with the first worker failure, early exit, or lost connection, and
	 * when the group is cancelled or closed.
	 */
	readonly completion: Promise<GroupExecutionResult>;
	private readonly coordinator: WorkerGroupCoordinator;
	private readonly terminations: readonly ChildTermination[];

	/**
	 * Coordinate worker child processes, one per entry of `workers`. Use
	 * {@link submitWorkerGroup}, which starts the processes and creates this
	 * handle.
	 */
	constructor(
		children: readonly ChildProcess[],
		workers: readonly WorkerSlotPoolEntry[],
		signal?: AbortSignal,
		options: Omit<WorkerProcessOptions, "signal"> = {},
		recovery: Pick<
			WorkerGroupCoordinatorOptions,
			"recoveryStore" | "lastCheckpointId" | "previousRestartStrategy"
		> = {},
	) {
		if (children.length === 0) {
			throw new RangeError("A worker group must contain at least one process");
		}
		const settings = resolveWorkerProcessOptions(options);
		this.coordinator = new WorkerGroupCoordinator(workers, undefined, {
			cancelTimeoutMs: settings.cancelTimeoutMs,
			...recovery,
		});
		this.completion = this.coordinator.completion;
		this.terminations = children.map(
			(child) => new ChildTermination(child, settings),
		);
		for (const [workerIndex, child] of children.entries()) {
			this.attachChild(
				workerIndex,
				child,
				this.terminations[workerIndex]!,
				settings,
			);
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

	get restartStrategy() {
		return this.coordinator.configuredRestartStrategy;
	}
	get cancellationTimedOut() {
		return this.coordinator.cancellationTimedOut;
	}
	get lastCheckpointId() {
		return this.coordinator.lastCheckpointId;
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
		settings: ResolvedWorkerProcessOptions,
	): void {
		let finished = false;
		let ready = false;
		let pipeError: Error | undefined;
		let reportTimer: NodeJS.Timeout | undefined;
		let pendingReport: Promise<void> | undefined;
		let releaseSends: (() => void) | undefined;
		let lastMessageAt = Date.now();
		const heartbeat = setInterval(() => {
			if (
				ready &&
				!finished &&
				Date.now() - lastMessageAt >= settings.heartbeatTimeoutMs
			) {
				clearInterval(heartbeat);
				this.coordinator.failWorker(
					workerIndex,
					new Error(
						`Worker ${workerIndex} sent no heartbeat or messages for ${settings.heartbeatTimeoutMs} ms`,
					),
				);
			}
		}, settings.heartbeatIntervalMs);
		heartbeat.unref();
		const stopMonitoring = () => {
			finished = true;
			clearInterval(heartbeat);
			clearTimeout(reportTimer);
			releaseSends?.();
		};
		void this.completion.then(stopMonitoring, stopMonitoring);
		// A checkpoint broadcast can hit a closed pipe while the worker's
		// final report is still in transit. Keep the first error until close
		// and bound the wait for a worker that stays alive without IPC.
		const waitForReport = (error: Error) => {
			if (finished) return;
			if (pendingReport) return pendingReport;
			pipeError = error;
			clearInterval(heartbeat);
			reportTimer = setTimeout(
				() => this.coordinator.failWorker(workerIndex, error),
				Math.min(settings.cancelTimeoutMs, finalWorkerReportTimeoutMs),
			);
			pendingReport = new Promise<void>((resolve) => {
				releaseSends = resolve;
			});
			return pendingReport;
		};
		this.coordinator.attachWorker(workerIndex, {
			send: (message) =>
				pendingReport ?? sendWorkerMessage(child, message, waitForReport),
			close: (error) => {
				if (child.connected) child.disconnect();
				termination.schedule(
					error === undefined ? undefined : describeReason(error),
				);
			},
		});
		child.on("message", (message: WorkerMessage) => {
			lastMessageAt = Date.now();
			if (message?.type === "ready") ready = true;
			if (message?.type === "completed" || message?.type === "failed")
				stopMonitoring();
			this.coordinator.receive(workerIndex, message);
		});
		child.on("error", (error) => {
			if (isClosedIpcError(error)) void waitForReport(error);
			else this.coordinator.failWorker(workerIndex, error);
		});
		// "close" follows the last IPC message, unlike "exit".
		child.on("close", (code, signalName) => {
			if (finished) return;
			stopMonitoring();
			this.coordinator.failWorker(
				workerIndex,
				pipeError ??
					termination.describeExit(`Worker ${workerIndex}`, code, signalName),
			);
		});
	}
}

/** A local group of worker processes running one job module. */
export class RunningWorkerGroup {
	readonly completion: Promise<GroupExecutionResult>;
	private attempt: WorkerGroupAttempt;
	private stopped = false;
	private readonly stopping = new AbortController();
	private readonly recoveryStore = new WorkerRecoveryStore();
	private children: readonly ChildProcess[];

	/** @internal Use submitWorkerGroup to enable process relaunches. */
	constructor(
		children: readonly ChildProcess[],
		private readonly workers: readonly WorkerSlotPoolEntry[],
		private readonly signal?: AbortSignal,
		private readonly options: Omit<WorkerProcessOptions, "signal"> = {},
		private readonly spawn?: () => readonly ChildProcess[],
	) {
		this.children = children;
		this.attempt = new WorkerGroupAttempt(children, workers, signal, options, {
			recoveryStore: this.recoveryStore,
		});
		this.completion = this.run(children).finally(() =>
			this.recoveryStore.close(),
		);
	}

	cancel(
		reason: unknown = new Error("Stream execution cancelled"),
	): Promise<void> {
		this.stopped = true;
		this.stopping.abort(reason);
		this.attempt.cancel(reason);
		void this.completion.catch(() => {});
		return Promise.all(this.children.map(waitForChildExit)).then(() => {});
	}

	close(reason: unknown = new Error("Worker group closed")): void {
		this.stopped = true;
		this.stopping.abort(reason);
		this.attempt.close(reason);
	}

	triggerSavepoint(path: string): Promise<string> {
		return this.attempt.triggerSavepoint(path);
	}

	private async run(
		children: readonly ChildProcess[],
	): Promise<GroupExecutionResult> {
		let restarts = 0;
		while (true) {
			try {
				return await this.attempt.completion;
			} catch (error) {
				if (this.stopped && !this.attempt.cancellationTimedOut) {
					throw asError(this.stopping.signal.reason);
				}
				const strategy = this.attempt.restartStrategy;
				if (
					this.stopped ||
					this.signal?.aborted ||
					!this.spawn ||
					!strategy ||
					restarts >= strategy.maxAttempts
				)
					throw error;
				restarts += 1;
				const lastCheckpointId = this.attempt.lastCheckpointId;
				// No old worker may commit or publish after the next attempt starts.
				this.attempt.close(error);
				await Promise.all(children.map(waitForChildExit));
				await waitForGroupRetry(
					strategy.delayMs,
					this.signal
						? AbortSignal.any([this.signal, this.stopping.signal])
						: this.stopping.signal,
				);
				if (this.stopped) throw error;
				children = this.spawn();
				this.children = children;
				this.attempt = new WorkerGroupAttempt(
					children,
					this.workers,
					this.signal,
					this.options,
					{
						recoveryStore: this.recoveryStore,
						lastCheckpointId,
						previousRestartStrategy: strategy,
					},
				);
			}
		}
	}
}

function waitForChildExit(child: ChildProcess): Promise<void> {
	if (
		child.exitCode != null ||
		child.signalCode != null ||
		child.pid === undefined
	)
		return Promise.resolve();
	// The process has stopped at "exit". IPC may already have been closed by
	// the coordinator, so waiting for "close" can miss the final event.
	return new Promise((resolve) => child.once("exit", () => resolve()));
}

function waitForGroupRetry(
	delayMs: number,
	signal?: AbortSignal,
): Promise<void> {
	signal?.throwIfAborted();
	return new Promise((resolve, reject) => {
		const timer = setTimeout(() => {
			signal?.removeEventListener("abort", abort);
			resolve();
		}, delayMs);
		const abort = () => {
			clearTimeout(timer);
			signal?.removeEventListener("abort", abort);
			reject(signal?.reason);
		};
		signal?.addEventListener("abort", abort, { once: true });
		if (signal?.aborted) abort();
	});
}

/**
 * Start a job module in an isolated local worker process.
 *
 * The worker imports the module and calls its
 * `createStreamExecutionEnvironment` export, or else its default export,
 * with a `WorkerRuntimeContext`; the export may also be an
 * environment instance. The worker then submits that environment's job as
 * `jobName`, which defaults to `"typescript-flink-job"`. It inherits this
 * process's standard streams, environment variables, and Node.js flags, and
 * is killed if this process exits.
 *
 * @throws The signal's reason if `options.signal` is already aborted.
 * @throws TypeError if `jobName` or `modulePath` is empty.
 * @throws RangeError if a timeout option is not a positive safe integer.
 */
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

/**
 * Start one copy of a job module in each local worker process.
 *
 * Each entry of `workers` starts one process with that worker ID and slot
 * count. Every worker builds the job from the module as in
 * {@link submitJobModule}; the group checks that they built the same plan,
 * schedules its subtasks across the worker slots, and runs it as one job.
 * When one worker fails or exits early, the group fails and the other
 * workers are cancelled.
 *
 * @throws The signal's reason if `options.signal` is already aborted.
 * @throws RangeError if `workers` is empty, a slot count is not a positive
 * safe integer, or a timeout option is not a positive safe integer.
 * @throws TypeError if a worker ID, `jobName`, or `modulePath` is empty.
 * @throws Error if two workers share an ID.
 * @example
 * ```ts
 * const job = submitWorkerGroup(
 *   new URL('./orders-job.mjs', import.meta.url),
 *   [{ id: 'worker-a', slots: 1 }, { id: 'worker-b', slots: 1 }],
 *   'orders',
 * );
 * const { workers } = await job.completion;
 * ```
 */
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
	const spawn = () =>
		forkWorkerGroup(moduleFile, jobName, workerTopology, settings);
	return new RunningWorkerGroup(
		spawn(),
		workerTopology,
		options.signal,
		settings,
		spawn,
	);
}

function forkWorkerGroup(
	moduleFile: string,
	jobName: string,
	workerTopology: readonly WorkerSlotPoolEntry[],
	settings: ResolvedWorkerProcessOptions,
): ChildProcess[] {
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
	return children;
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
	const spoolDirectory = join(
		tmpdir(),
		`${checkpointStreamDirectoryPrefix}${randomUUID()}`,
	);
	const childSettings: WorkerProcessSettings = {
		spoolDirectory,
		requestTimeoutMs: settings.requestTimeoutMs,
		orphanTimeoutMs: settings.cancelTimeoutMs + settings.killTimeoutMs,
		parentProcessId: process.pid,
		heartbeatIntervalMs: settings.heartbeatIntervalMs,
	};
	const env: NodeJS.ProcessEnv = {
		...process.env,
		[WORKER_SETTINGS_ENV]: JSON.stringify(childSettings),
	};
	delete env.WATCH_REPORT_DEPENDENCIES;
	const child = fork(entryFile, [...args], {
		execArgv: workerExecArguments(process.execArgv),
		env,
		serialization: "advanced",
		stdio: ["inherit", "inherit", "inherit", "ipc"],
	});
	// The worker creates the directory only when it receives streamed state.
	child.once("exit", () => {
		rm(spoolDirectory, { recursive: true, force: true }).catch(() => {});
	});
	return child;
}

/** Remove entry-point and watch flags that would change the worker process. */
function workerExecArguments(args: readonly string[]): string[] {
	const result: string[] = [];
	for (let index = 0; index < args.length; index += 1) {
		const argument = args[index]!;
		if (
			[
				"-e",
				"--eval",
				"-p",
				"--print",
				"--input-type",
				"--watch-path",
				"--test-reporter",
				"--test-reporter-destination",
				"--test-name-pattern",
				"--test-skip-pattern",
				"--test-concurrency",
				"--test-timeout",
				"--test-shard",
				"--test-isolation",
				"--test-coverage-include",
				"--test-coverage-exclude",
				"--test-coverage-lines",
				"--test-coverage-functions",
				"--test-coverage-branches",
			].includes(argument)
		) {
			index += 1;
			continue;
		}
		if (
			/^(?:--(?:eval|print|input-type|test|watch)(?:[=-]|$)|-e.+|-p.+)/u.test(
				argument,
			)
		) {
			continue;
		}
		result.push(argument);
	}
	return result;
}

function resolveWorkerProcessOptions(
	options: Omit<WorkerProcessOptions, "signal">,
): ResolvedWorkerProcessOptions {
	const heartbeatIntervalMs = resolveTimeoutMs(
		options.heartbeatIntervalMs,
		defaultHeartbeatIntervalMs,
		"Worker heartbeat interval",
	);
	const heartbeatTimeoutMs = resolveTimeoutMs(
		options.heartbeatTimeoutMs,
		Math.max(defaultHeartbeatTimeoutMs, heartbeatIntervalMs * 2),
		"Worker heartbeat timeout",
	);
	if (heartbeatTimeoutMs <= heartbeatIntervalMs)
		throw new RangeError("Worker heartbeat timeout must exceed its interval");
	return {
		heartbeatIntervalMs,
		heartbeatTimeoutMs,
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
	onClosed?: (error: Error) => Promise<void> | undefined,
): Promise<void> {
	if (!child.connected) {
		const error = new Error("The worker process is disconnected");
		return onClosed ? Promise.resolve(onClosed(error)) : Promise.reject(error);
	}
	return new Promise<void>((resolve, reject) => {
		const settle = (error: Error | null) => {
			if (!error) resolve();
			else if (onClosed && isClosedIpcError(error)) resolve(onClosed(error));
			else reject(error);
		};
		try {
			child.send(message, settle);
		} catch (error) {
			settle(asError(error));
		}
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
