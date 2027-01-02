import type { WatermarkAlignmentConfig } from "./watermarks.js";

export interface WatermarkAlignmentRegistration {
	readonly nodeId: number;
	readonly parallelism: number;
	readonly config: WatermarkAlignmentConfig;
}

/**
 * Coordinates watermark alignment. Each participant, one subtask in an
 * alignment group, pauses its input while its watermark is more than the
 * group's allowed drift ahead of the lowest watermark of the group's active
 * participants.
 */
export interface WatermarkAlignmentRuntime {
	/** Report a participant's watermark; one that does not advance is ignored. */
	reportWatermark(
		participantId: string,
		watermark: number,
	): void | Promise<void>;
	/** Report whether a participant is active or idle; idle ones do not hold the group back. */
	reportStatus(
		participantId: string,
		status: "active" | "idle",
	): void | Promise<void>;
	/** Report that a participant finished; it no longer holds the group back. */
	finish(participantId: string): void | Promise<void>;
	/**
	 * Resolve once the participant's watermark is within the allowed drift of
	 * the group's aligned watermark. Rejects when `signal` aborts.
	 */
	waitUntilAllowed(participantId: string, signal: AbortSignal): Promise<void>;
	/** Return the group's aligned watermark and allowed drift for a participant. */
	getAlignmentState(
		participantId: string,
		signal?: AbortSignal,
	): Promise<WatermarkAlignmentState>;
}

/** The alignment state of a participant's group. */
export interface WatermarkAlignmentState {
	/**
	 * The lowest watermark of the group's active participants, `undefined`
	 * until each has reported one, or `Infinity` when none is active.
	 */
	readonly alignedWatermark: number | undefined;
	/** How far, in milliseconds, a participant may run ahead of it. */
	readonly maxAllowedDriftMs: number;
}

interface ParticipantState {
	watermark: number;
	hasWatermark: boolean;
	status: "active" | "idle";
	finished: boolean;
}

interface AlignmentGroup {
	readonly config: WatermarkAlignmentConfig;
	readonly participants: Map<string, ParticipantState>;
	readonly waiters: Set<() => void>;
	alignedWatermark: number | undefined;
	timer: ReturnType<typeof setTimeout> | undefined;
}

export function watermarkAlignmentParticipantId(
	nodeId: number,
	subtaskIndex: number | undefined,
): string {
	return `${nodeId}:${subtaskIndex ?? 0}`;
}

export class WatermarkAlignmentCoordinator
	implements WatermarkAlignmentRuntime
{
	private readonly groups = new Map<string, AlignmentGroup>();
	private readonly groupByNode = new Map<string, AlignmentGroup>();
	private closed = false;

	constructor(registrations: readonly WatermarkAlignmentRegistration[]) {
		for (const registration of registrations) {
			validateRegistration(registration);
			let group = this.groups.get(registration.config.group);
			if (!group) {
				group = {
					config: registration.config,
					participants: new Map(),
					waiters: new Set(),
					alignedWatermark: undefined,
					timer: undefined,
				};
				this.groups.set(registration.config.group, group);
			} else if (!sameConfig(group.config, registration.config)) {
				throw new Error(
					`Watermark alignment group ${registration.config.group} has ` +
						"inconsistent drift or update interval settings",
				);
			}
			const nodeId = String(registration.nodeId);
			if (this.groupByNode.has(nodeId)) {
				throw new Error(
					`Duplicate watermark alignment participant ${nodeId}:0`,
				);
			}
			this.groupByNode.set(nodeId, group);
			for (
				let subtaskIndex = 0;
				subtaskIndex < registration.parallelism;
				subtaskIndex++
			) {
				const participantId = watermarkAlignmentParticipantId(
					registration.nodeId,
					subtaskIndex,
				);
				group.participants.set(participantId, {
					watermark: Number.NEGATIVE_INFINITY,
					hasWatermark: false,
					status: "active",
					finished: false,
				});
			}
		}
	}

	reportWatermark(participantId: string, watermark: number): void {
		const { group, participant } = this.getParticipant(participantId);
		if (participant.finished || watermark <= participant.watermark) return;
		participant.watermark = watermark;
		participant.hasWatermark = true;
		participant.status = "active";
		this.scheduleUpdate(group);
	}

	reportStatus(participantId: string, status: "active" | "idle"): void {
		const { group, participant } = this.getParticipant(participantId);
		if (participant.finished || participant.status === status) return;
		participant.status = status;
		this.scheduleUpdate(group);
	}

	finish(participantId: string): void {
		const { group, participant } = this.getParticipant(participantId);
		if (participant.finished) return;
		participant.finished = true;
		participant.status = "idle";
		this.scheduleUpdate(group);
	}

	async waitUntilAllowed(
		participantId: string,
		signal: AbortSignal,
	): Promise<void> {
		const { group, participant } = this.getParticipant(participantId);
		while (
			!this.closed &&
			!signal.aborted &&
			this.isAhead(group, participant)
		) {
			await new Promise<void>((resolve, reject) => {
				let settled = false;
				const cleanup = () => {
					group.waiters.delete(onUpdate);
					signal.removeEventListener("abort", onAbort);
				};
				const onUpdate = () => {
					settled = true;
					cleanup();
					resolve();
				};
				const onAbort = () => {
					if (settled) return;
					settled = true;
					cleanup();
					reject(signal.reason ?? new Error("Stream execution aborted"));
				};
				group.waiters.add(onUpdate);
				signal.addEventListener("abort", onAbort, { once: true });
				if (signal.aborted) onAbort();
				else this.scheduleUpdate(group);
			});
		}
		signal.throwIfAborted();
	}

	async getAlignmentState(
		participantId: string,
	): Promise<WatermarkAlignmentState> {
		const { group } = this.getParticipant(participantId);
		return {
			alignedWatermark: group.alignedWatermark,
			maxAllowedDriftMs: group.config.maxAllowedDriftMs,
		};
	}

	close(): void {
		this.closed = true;
		for (const group of this.groups.values()) {
			if (group.timer !== undefined) clearTimeout(group.timer);
			group.timer = undefined;
			for (const waiter of group.waiters) waiter();
			group.waiters.clear();
		}
	}

	private getParticipant(participantId: string): {
		readonly group: AlignmentGroup;
		readonly participant: ParticipantState;
	} {
		const separator = participantId.indexOf(":");
		if (separator <= 0) {
			throw new Error(
				`Invalid watermark alignment participant ${participantId}`,
			);
		}
		const nodeId = participantId.slice(0, separator);
		const group = this.groupByNode.get(nodeId);
		const participant = group?.participants.get(participantId);
		if (group && participant) return { group, participant };
		throw new Error(
			`Unknown watermark alignment participant ${participantId} for node ${nodeId}`,
		);
	}

	private isAhead(
		group: AlignmentGroup,
		participant: ParticipantState,
	): boolean {
		const floor = group.alignedWatermark;
		if (
			participant.finished ||
			!participant.hasWatermark ||
			participant.watermark === Number.POSITIVE_INFINITY ||
			floor === undefined ||
			floor === Number.POSITIVE_INFINITY
		) {
			return false;
		}
		return (
			BigInt(participant.watermark) - BigInt(floor) >
			BigInt(group.config.maxAllowedDriftMs)
		);
	}

	private scheduleUpdate(group: AlignmentGroup): void {
		if (this.closed || group.timer !== undefined) return;
		group.timer = setTimeout(() => {
			group.timer = undefined;
			group.alignedWatermark = alignedWatermark(group.participants);
			const waiters = [...group.waiters];
			group.waiters.clear();
			for (const waiter of waiters) waiter();
		}, group.config.updateIntervalMs);
	}
}

function alignedWatermark(
	participants: ReadonlyMap<string, ParticipantState>,
): number | undefined {
	let minimum = Number.POSITIVE_INFINITY;
	for (const participant of participants.values()) {
		if (participant.finished || participant.status !== "active") continue;
		if (!participant.hasWatermark) return undefined;
		minimum = Math.min(minimum, participant.watermark);
	}
	return minimum;
}

function validateRegistration(
	registration: WatermarkAlignmentRegistration,
): void {
	if (
		!Number.isSafeInteger(registration.nodeId) ||
		registration.nodeId < 1 ||
		!Number.isSafeInteger(registration.parallelism) ||
		registration.parallelism < 1 ||
		typeof registration.config.group !== "string" ||
		registration.config.group.trim().length === 0 ||
		!Number.isSafeInteger(registration.config.maxAllowedDriftMs) ||
		registration.config.maxAllowedDriftMs < 0 ||
		!Number.isSafeInteger(registration.config.updateIntervalMs) ||
		registration.config.updateIntervalMs < 1
	) {
		throw new TypeError("Invalid watermark alignment registration");
	}
}

function sameConfig(
	left: WatermarkAlignmentConfig,
	right: WatermarkAlignmentConfig,
): boolean {
	return (
		left.maxAllowedDriftMs === right.maxAllowedDriftMs &&
		left.updateIntervalMs === right.updateIntervalMs
	);
}
