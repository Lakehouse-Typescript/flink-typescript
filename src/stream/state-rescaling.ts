import { cloneCheckpointState } from "./checkpoint-values.js";
import { keyedValueToken, type KeyedStateSnapshot } from "./managed-state.js";
import {
	enabledTtlConfigurations,
	mergeStateTtlConfigurations,
	type ResolvedStateTtlConfig,
} from "./state-ttl.js";
import {
	FLINK_KEY_GROUP_HASH_ALGORITHM,
	keyPartitionForToken,
	validateParallelism,
} from "./local-exchange.js";
import type { KeyGroupHashAlgorithm } from "./local-exchange.js";
import type { StateRescaleRequest, StateRescaler } from "./graph.js";
import { rescaleKeyedProcessState } from "./keyed-process-function.js";
import { rescaleKeyedBroadcastProcessState } from "./keyed-broadcast-process-function.js";
import type { MaybePromise } from "./types.js";
import {
	cloneWindows,
	windowCheckpoint,
	windowStateOwnerKey,
} from "./window-runtime.js";
import type { KeyedWindowState, WindowStateKey } from "./window-runtime.js";

/**
 * Adapts a rescale function that needs only the saved states and both
 * parallelisms to a node's state rescaler.
 */
export function parallelismStateRescaler(
	rescale: (
		states: ReadonlyMap<number | undefined, unknown>,
		oldParallelism: number,
		newParallelism: number,
	) => MaybePromise<ReadonlyMap<number | undefined, unknown>>,
): StateRescaler {
	return ({ states, oldParallelism, newParallelism }) =>
		rescale(states, oldParallelism, newParallelism);
}

/** Rescales keyed process snapshots, keyed state and timers, by key group. */
export function rescaleKeyedProcessNodeState({
	states,
	oldParallelism,
	newParallelism,
	oldMaxParallelism = oldParallelism,
	newMaxParallelism = newParallelism,
	oldKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
	newKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
}: StateRescaleRequest): ReadonlyMap<number | undefined, unknown> {
	return rescaleKeyedProcessState(
		states,
		oldParallelism,
		newParallelism,
		undefined,
		oldMaxParallelism,
		newMaxParallelism,
		oldKeyGroupHashAlgorithm,
		newKeyGroupHashAlgorithm,
	);
}

/**
 * Rescales keyed broadcast process snapshots: keyed state and timers by key
 * group, and the rest, such as broadcast state, as operator state.
 */
export function rescaleKeyedBroadcastNodeState({
	states,
	oldParallelism,
	newParallelism,
	oldMaxParallelism = oldParallelism,
	newMaxParallelism = newParallelism,
	oldKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
	newKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
}: StateRescaleRequest): ReadonlyMap<number | undefined, unknown> {
	return rescaleKeyedBroadcastProcessState(
		states,
		oldParallelism,
		newParallelism,
		oldMaxParallelism,
		newMaxParallelism,
		oldKeyGroupHashAlgorithm,
		newKeyGroupHashAlgorithm,
	);
}

export interface CountWindowAccumulator<K, T> {
	readonly key: K;
	count: bigint;
	nextWindowEnd: bigint;
	readonly values: T[];
}

export function rescaleKeyedCountWindowState<K, T>({
	states,
	oldParallelism,
	newParallelism,
	oldMaxParallelism = oldParallelism,
	newMaxParallelism = newParallelism,
	oldKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
	newKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
}: StateRescaleRequest): ReadonlyMap<number | undefined, unknown> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error(
			"Count window rescaling requires state from every saved subtask",
		);
	}
	const merged = new Map<string, CountWindowAccumulator<K, T>>();
	for (const [subtaskIndex, value] of states) {
		validateSavedKeyedSubtaskIndex(subtaskIndex, oldParallelism);
		if (!(value instanceof Map)) {
			throw new Error("Count window rescaling requires map state");
		}
		for (const [token, entry] of value as Map<
			string,
			CountWindowAccumulator<K, T>
		>) {
			if (
				typeof token !== "string" ||
				!isCountWindowAccumulator(entry) ||
				keyedValueToken(entry.key) !== token
			) {
				throw new Error("Count window state contains an invalid key entry");
			}
			validateKeyedStateOwner(
				token,
				subtaskIndex,
				oldParallelism,
				oldMaxParallelism,
				oldKeyGroupHashAlgorithm,
			);
			merged.set(token, cloneCheckpointState(entry));
		}
	}

	const buckets = Array.from(
		{ length: newParallelism },
		() => new Map<string, CountWindowAccumulator<K, T>>(),
	);
	for (const [token, entry] of merged) {
		buckets[
			keyPartitionForToken(
				token,
				newParallelism,
				newMaxParallelism,
				newKeyGroupHashAlgorithm,
			)
		]?.set(token, entry);
	}
	return mapSubtaskStates(buckets, newParallelism);
}

function isCountWindowAccumulator<K, T>(
	value: unknown,
): value is CountWindowAccumulator<K, T> {
	if (!value || typeof value !== "object") return false;
	const accumulator = value as Partial<CountWindowAccumulator<K, T>>;
	return (
		typeof accumulator.count === "bigint" &&
		accumulator.count >= 1n &&
		typeof accumulator.nextWindowEnd === "bigint" &&
		accumulator.nextWindowEnd > accumulator.count &&
		Array.isArray(accumulator.values) &&
		accumulator.values.length > 0
	);
}

export function rescaleKeyedReduceState<K, T>({
	states,
	oldParallelism,
	newParallelism,
	oldMaxParallelism = oldParallelism,
	newMaxParallelism = newParallelism,
	oldKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
	newKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
}: StateRescaleRequest): ReadonlyMap<number | undefined, unknown> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error(
			"Keyed reduce rescaling requires state from every saved subtask",
		);
	}
	const merged = new Map<string, { key: K; value: T }>();
	for (const [subtaskIndex, value] of states) {
		validateSavedKeyedSubtaskIndex(subtaskIndex, oldParallelism);
		if (!(value instanceof Map)) {
			throw new Error("Keyed reduce rescaling requires map state");
		}
		for (const [token, entry] of value as Map<string, { key: K; value: T }>) {
			if (
				typeof token !== "string" ||
				!entry ||
				typeof entry !== "object" ||
				keyedValueToken(entry.key) !== token
			) {
				throw new Error("Keyed reduce state contains an invalid key entry");
			}
			validateKeyedStateOwner(
				token,
				subtaskIndex,
				oldParallelism,
				oldMaxParallelism,
				oldKeyGroupHashAlgorithm,
			);
			merged.set(token, cloneCheckpointState(entry));
		}
	}

	const buckets = Array.from(
		{ length: newParallelism },
		() => new Map<string, { key: K; value: T }>(),
	);
	for (const [token, entry] of merged) {
		buckets[
			keyPartitionForToken(
				token,
				newParallelism,
				newMaxParallelism,
				newKeyGroupHashAlgorithm,
			)
		]?.set(token, entry);
	}
	return mapSubtaskStates(buckets, newParallelism);
}

/**
 * Event-time windows need a common firing watermark to move their state.
 * Processing-time windows use a separate clock for firing, so the minimum
 * saved upstream watermark is safe to forward across the new subtasks.
 */
export function rescaleWindowState<K, T>(
	{
		states,
		oldParallelism,
		newParallelism,
		oldMaxParallelism = oldParallelism,
		newMaxParallelism = newParallelism,
		oldKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
		newKeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
	}: StateRescaleRequest,
	processingTime = false,
): ReadonlyMap<number | undefined, unknown> {
	validateParallelism(oldParallelism);
	validateParallelism(newParallelism);
	if (states.size !== oldParallelism) {
		throw new Error(
			"Event-time window rescaling requires state from every saved subtask",
		);
	}
	const merged = new Map<string, KeyedWindowState<K, T>>();
	const globalSnapshots = new Map<number | undefined, unknown>();
	const windowSnapshots = new Map<number | undefined, unknown>();
	let currentWatermark: number | undefined;
	let hasFunctionState: boolean | undefined;
	for (const [subtaskIndex, value] of states) {
		validateSavedKeyedSubtaskIndex(subtaskIndex, oldParallelism);
		const checkpoint = windowCheckpoint<K, T>(value);
		const checkpointHasFunctionState = checkpoint.globalState !== undefined;
		if (hasFunctionState === undefined) {
			hasFunctionState = checkpointHasFunctionState;
		} else if (hasFunctionState !== checkpointHasFunctionState) {
			throw new Error(
				"Event-time window subtasks have inconsistent function state",
			);
		}
		if (checkpointHasFunctionState) {
			globalSnapshots.set(subtaskIndex, checkpoint.globalState);
			windowSnapshots.set(subtaskIndex, checkpoint.windowState);
		}
		if (currentWatermark === undefined) {
			currentWatermark = checkpoint.currentWatermark;
		} else if (processingTime) {
			currentWatermark = Math.min(
				currentWatermark,
				checkpoint.currentWatermark,
			);
		} else if (!Object.is(currentWatermark, checkpoint.currentWatermark)) {
			throw new Error(
				"Event-time window subtasks have different saved watermarks",
			);
		}
		for (const [token, entry] of cloneWindows(checkpoint.windows)) {
			validateKeyedStateOwner(
				token,
				subtaskIndex,
				oldParallelism,
				oldMaxParallelism,
				oldKeyGroupHashAlgorithm,
			);
			merged.set(token, entry);
		}
	}

	const buckets = Array.from(
		{ length: newParallelism },
		() => new Map<string, KeyedWindowState<K, T>>(),
	);
	for (const [token, entry] of merged) {
		buckets[
			keyPartitionForToken(
				token,
				newParallelism,
				newMaxParallelism,
				newKeyGroupHashAlgorithm,
			)
		]?.set(token, entry);
	}
	const rescaledGlobalState = hasFunctionState
		? rescaleWindowManagedState<K | undefined>(
				globalSnapshots,
				oldParallelism,
				newParallelism,
				oldMaxParallelism,
				newMaxParallelism,
				oldKeyGroupHashAlgorithm,
				newKeyGroupHashAlgorithm,
				(key) => key,
			)
		: undefined;
	const rescaledWindowState = hasFunctionState
		? rescaleWindowManagedState<WindowStateKey<K>>(
				windowSnapshots,
				oldParallelism,
				newParallelism,
				oldMaxParallelism,
				newMaxParallelism,
				oldKeyGroupHashAlgorithm,
				newKeyGroupHashAlgorithm,
				windowStateOwnerKey,
			)
		: undefined;
	if (currentWatermark === undefined) {
		throw new Error("Event-time window state has no saved watermark");
	}
	return mapSubtaskStates(
		buckets.map((windows, index) => {
			const subtaskIndex = newParallelism === 1 ? undefined : index;
			const globalState = rescaledGlobalState?.get(subtaskIndex) as
				| KeyedStateSnapshot<K | undefined>
				| undefined;
			const windowState = rescaledWindowState?.get(subtaskIndex) as
				| KeyedStateSnapshot<WindowStateKey<K>>
				| undefined;
			return {
				version: 2 as const,
				windows,
				currentWatermark,
				...(globalState && { globalState }),
				...(windowState && { windowState }),
			};
		}),
		newParallelism,
	);
}

function rescaleWindowManagedState<K>(
	states: ReadonlyMap<number | undefined, unknown>,
	oldParallelism: number,
	newParallelism: number,
	oldMaxParallelism: number,
	newMaxParallelism: number,
	oldKeyGroupHashAlgorithm: KeyGroupHashAlgorithm,
	newKeyGroupHashAlgorithm: KeyGroupHashAlgorithm,
	getOwnerKey: (key: K) => unknown,
): ReadonlyMap<number | undefined, unknown> {
	const entries = new Map<
		string,
		KeyedStateSnapshot<K>["entries"] extends ReadonlyMap<string, infer Entry>
			? Entry
			: never
	>();
	const descriptorKinds = new Map<
		string,
		KeyedStateSnapshot<K>["descriptorKinds"] extends ReadonlyMap<
			string,
			infer Kind
		>
			? Kind
			: never
	>();
	const ttlConfigurations = new Map<
		string,
		ResolvedStateTtlConfig | undefined
	>();
	for (const [subtaskIndex, value] of states) {
		validateSavedKeyedSubtaskIndex(subtaskIndex, oldParallelism);
		const snapshot = value as KeyedStateSnapshot<K>;
		mergeStateTtlConfigurations(ttlConfigurations, snapshot);
		for (const [name, kind] of snapshot.descriptorKinds) {
			const existing = descriptorKinds.get(name);
			if (existing !== undefined && existing !== kind) {
				throw new Error(
					`Window state ${name} has inconsistent descriptor kinds`,
				);
			}
			descriptorKinds.set(name, kind);
		}
		for (const [token, entry] of snapshot.entries) {
			const ownerToken = keyedValueToken(getOwnerKey(entry.key));
			const expectedSubtask =
				oldParallelism === 1
					? undefined
					: keyPartitionForToken(
							ownerToken,
							oldParallelism,
							oldMaxParallelism,
							oldKeyGroupHashAlgorithm,
						);
			if (subtaskIndex !== expectedSubtask) {
				throw new Error(
					`Window state key ${token} is saved under the wrong subtask`,
				);
			}
			entries.set(token, cloneCheckpointState(entry));
		}
	}

	const buckets = Array.from(
		{ length: newParallelism },
		() =>
			new Map<
				string,
				KeyedStateSnapshot<K>["entries"] extends ReadonlyMap<
					string,
					infer Entry
				>
					? Entry
					: never
			>(),
	);
	for (const [token, entry] of entries) {
		const ownerToken = keyedValueToken(getOwnerKey(entry.key));
		buckets[
			keyPartitionForToken(
				ownerToken,
				newParallelism,
				newMaxParallelism,
				newKeyGroupHashAlgorithm,
			)
		]?.set(token, entry);
	}
	const enabledTtl = enabledTtlConfigurations(ttlConfigurations);
	return mapSubtaskStates(
		buckets.map((bucket) => ({
			version: 1 as const,
			entries: bucket,
			descriptorKinds: new Map(descriptorKinds),
			...(enabledTtl.size > 0 && { ttlConfigurations: new Map(enabledTtl) }),
		})),
		newParallelism,
	);
}

function validateSavedKeyedSubtaskIndex(
	subtaskIndex: number | undefined,
	parallelism: number,
): void {
	if (
		(parallelism === 1 && subtaskIndex !== undefined) ||
		(parallelism > 1 &&
			(subtaskIndex === undefined ||
				!Number.isSafeInteger(subtaskIndex) ||
				subtaskIndex < 0 ||
				subtaskIndex >= parallelism))
	) {
		throw new Error("Keyed state snapshot has an invalid saved subtask index");
	}
}

function validateKeyedStateOwner(
	token: string,
	subtaskIndex: number | undefined,
	parallelism: number,
	maxParallelism = parallelism,
	keyGroupHashAlgorithm: KeyGroupHashAlgorithm = FLINK_KEY_GROUP_HASH_ALGORITHM,
): void {
	const expected =
		parallelism === 1
			? undefined
			: keyPartitionForToken(
					token,
					parallelism,
					maxParallelism,
					keyGroupHashAlgorithm,
				);
	if (subtaskIndex !== expected) {
		throw new Error(
			`Keyed state token ${token} is saved under the wrong subtask`,
		);
	}
}

function mapSubtaskStates(
	buckets: readonly unknown[],
	parallelism: number,
): ReadonlyMap<number | undefined, unknown> {
	return new Map(
		buckets.map((state, index) => [
			parallelism === 1 ? undefined : index,
			state,
		]),
	);
}
