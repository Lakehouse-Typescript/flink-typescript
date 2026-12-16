import type { CheckpointStreamPlan } from "./checkpoint-pending.js";
import {
	checkpointStateHeader,
	deferredCheckpointEntries,
} from "./checkpoint-deferred.js";

/** Creates a read-only stream over the keyed collections in a restored state. */
export function checkpointStreamView(
	state: unknown,
): CheckpointStreamPlan<unknown> | undefined {
	const sections: CheckpointStreamPlan<unknown>["sections"][number][] = [];
	const seen = new Set<Map<string, unknown>>();
	let duplicate = false;
	function visit(value: unknown, depth: number): unknown {
		if (!value || typeof value !== "object" || depth > 4) return value;
		const record = checkpointStateHeader(value) as Record<string, unknown>;
		let copy: Record<string, unknown> | undefined;
		if (
			record.version === 1 &&
			record.descriptorKinds instanceof Map &&
			record.entries instanceof Map
		) {
			const source = record.entries as Map<string, unknown>;
			const deferred = deferredCheckpointEntries(value);
			if (seen.has(source)) duplicate = true;
			seen.add(source);
			const entries = new Map<string, unknown>();
			copy = { ...record, entries };
			sections.push({
				entries,
				async *read() {
					yield* deferred ?? source;
				},
				close() {},
			});
		}
		for (const key of ["state", "globalState", "windowState"]) {
			if (!Object.hasOwn(record, key)) continue;
			const child = visit(record[key], depth + 1);
			if (child !== record[key]) {
				copy ??= { ...record };
				copy[key] = child;
			}
		}
		return copy ?? value;
	}
	const template = visit(state, 0);
	return sections.length && !duplicate ? { template, sections } : undefined;
}
